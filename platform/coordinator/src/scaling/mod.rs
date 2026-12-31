//! Stateless capacity management. Inputs are immutable views of the queue,
//! resource ledgers, lifecycle and controller facts. The module has no RPC,
//! storage, worker or cloud client. Its only durable inputs belong to callers.
use crate::{Node, Placement};
use adx_core::{observation::now_millis, EnvironmentSpec, Error, Resources, Result};
use adx_protocol::control as pb;
use pb::{
    CloudUpdate, Drain, DrainPhase, NodeIdentity, PlanAction, ScalingPlan, ScalingScope,
    ScalingTarget,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

mod balance;
pub(crate) use balance::Balance;
mod cloud;
mod config;
mod gate;
mod history;
mod index;
mod metrics;
mod overlay;
pub(crate) use metrics::Gauges;
pub(crate) use overlay::Overlay;
pub(crate) mod planner;
#[cfg(test)]
mod tests;
mod wait;

pub(crate) use cloud::same_decision;
pub use config::{Limits, Mode, PoolConfig, Prediction};
use gate::Room;
pub(crate) use gate::{CandidateRank, Gate};
pub(crate) use wait::{QueueBudget, QueueDeadline};
fn point(cpu: u64, memory: u64) -> Resources {
    Resources {
        cpu_millis: cpu,
        memory_bytes: memory,
        disk_bytes: 0,
    }
}
fn sum(a: Resources, b: Resources) -> Resources {
    Resources {
        cpu_millis: a.cpu_millis.saturating_add(b.cpu_millis),
        memory_bytes: a.memory_bytes.saturating_add(b.memory_bytes),
        disk_bytes: a.disk_bytes.saturating_add(b.disk_bytes),
    }
}
fn multiply(a: Resources, n: u64) -> Resources {
    point(
        a.cpu_millis.saturating_mul(n),
        a.memory_bytes.saturating_mul(n),
    )
}

fn percent(value: u64, p: u64) -> u64 {
    value / 100 * p + value % 100 * p / 100
}

#[derive(Default)]
pub(crate) struct Scaling {
    pub(crate) heartbeat_timeout: Duration,
    pub(crate) pools: BTreeMap<String, Pool>,
}
// A resume operation ID is scoped to one lifetime of an environment.
pub(crate) type WakeKey = (String, u64, String);

pub(crate) struct Pool {
    index: index::Index,
    pub(crate) changes: tokio::sync::watch::Sender<()>,
    pub(crate) config: Arc<PoolConfig>,
    pub(crate) facts: Option<Arc<CloudUpdate>>,
    pub(crate) need_full: bool,
    pub(crate) last_full: u64,
    pub(crate) revision: u64,
    pub(crate) sample_revision: u64,
    executor_epoch: u64,
    sequence: u64,
    last: Option<ScalingPlan>,
    baseline: Option<Arc<CloudUpdate>>,
    pub(crate) history: BTreeMap<String, Arc<history::History>>,
    pub(crate) resumed: BTreeSet<(String, u64)>,
    pub(crate) ready: BTreeSet<String>,
    // A durable wake may predate its scheduling ticket. Age it only while it remains actionable.
    pub(crate) intent_start: BTreeMap<WakeKey, u64>,
    pub(crate) empty: BTreeMap<String, pb::EmptyEvidence>,
}

fn submitted(d: &Drain) -> bool {
    d.cloud_intent_at_ms != 0 && !d.cloud_rejected && !d.withdrawn_before_send
}
fn valid_id(id: &NodeIdentity) -> bool {
    [
        &id.node_id,
        &id.session_id,
        &id.node_uid,
        &id.provider_id,
        &id.instance_id,
    ]
    .iter()
    .all(|s| !s.trim().is_empty() && s.len() <= 256)
}

impl Scaling {
    /// Only membership or the current binding can select a pool. Return any
    /// conflicting owner first so binding validation keeps admission closed.
    pub(crate) fn placement_pool(&self, node: &Node) -> Option<&Pool> {
        let label = node.labels.get("ADX_SCALING_POOL");
        let same_machine = |id: &NodeIdentity| {
            node.labels.get("ADX_INSTANCE_ID") == Some(&id.instance_id)
                || node.labels.get("ADX_NODE_UID") == Some(&id.node_uid)
        };
        self.pools
            .values()
            .find(|p| {
                p.config.mode == Mode::Coordinator
                    && Some(&p.config.pool_id) != label
                    && (p.member(&node.id).is_some()
                        || p.facts
                            .as_ref()
                            .and_then(|f| f.operations.as_ref())
                            .is_some_and(|ops| {
                                ops.down
                                    .iter()
                                    .filter_map(|d| d.identity.as_ref())
                                    .any(|id| id.node_id == node.id || same_machine(id))
                                    || ops.retired.iter().any(same_machine)
                            }))
            })
            .or_else(|| {
                self.pools
                    .get(label?)
                    .filter(|p| p.config.mode == Mode::Coordinator)
            })
    }

    pub(crate) fn new(configs: Vec<PoolConfig>, heartbeat_timeout: Duration) -> Result<Self> {
        let mut pools = BTreeMap::new();
        for config in configs {
            config.validate()?;
            let id = config.pool_id.clone();
            if pools.contains_key(&id) {
                return Err(Error::Invalid("duplicate scaling pool".into()));
            }
            pools.insert(
                id,
                Pool {
                    config: Arc::new(config),
                    facts: None,
                    index: index::Index::default(),
                    changes: tokio::sync::watch::channel(()).0,
                    need_full: true,
                    last_full: 0,
                    revision: 0,
                    sample_revision: 0,
                    executor_epoch: 0,
                    sequence: 0,
                    last: None,
                    baseline: None,
                    history: Default::default(),
                    resumed: Default::default(),
                    ready: Default::default(),
                    empty: Default::default(),
                    intent_start: Default::default(),
                },
            );
        }

        Ok(Self {
            pools,
            heartbeat_timeout,
        })
    }
}
