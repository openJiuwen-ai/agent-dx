//! Adapters between Coordinator state, worker observations and ScalingService.
//! All placement simulation and policy decisions live in crate::scaling.
use super::*;
use crate::scaling::{planner, same_decision, Gate, Mode, Pool, PoolConfig, Scaling};
use adx_core::observation::now_millis;
use pb::{CloudUpdate, NodeIdentity, ScalingPlan, ScalingScope, ScalingTarget};

mod capture;
mod service;
fn identity(node: &StoredNode) -> Option<NodeIdentity> {
    let labels = &node.node.labels;
    Some(NodeIdentity {
        node_id: node.node.id.clone(),
        session_id: node.session.as_ref()?.id.clone(),
        node_uid: labels.get("ADX_NODE_UID")?.clone(),
        provider_id: labels.get("ADX_PROVIDER_ID")?.clone(),
        instance_id: labels.get("ADX_INSTANCE_ID")?.clone(),
    })
}

impl State {
    fn scale_pool(&self, node: &Node) -> Option<&Pool> {
        let label = node.labels.get("ADX_SCALING_POOL");
        self.scaling.pools.values().find(|p| {
            p.config.mode == Mode::Coordinator
                && (Some(&p.config.pool_id) == label
                    || p.history.contains_key(&node.id)
                    || p.facts.as_ref().is_some_and(|f| {
                        f.members
                            .iter()
                            .any(|m| m.identity.as_ref().is_some_and(|i| i.node_id == node.id))
                    }))
        })
    }

    pub(super) fn scale_open(&self, id: &str) -> bool {
        self.scheduler.scale_gate(id).is_none_or(Gate::open)
    }

    pub(super) fn scaling_heartbeat(&mut self, id: &str) {
        if self.scaling.pools.is_empty() {
            return;
        }
        let Some(node) = self.nodes.get(id) else {
            return;
        };
        let Some(live) = self.live.get(id) else {
            return;
        };
        if let Some(pool) = node
            .node
            .labels
            .get("ADX_SCALING_POOL")
            .and_then(|key| self.scaling.pools.get_mut(key))
        {
            let uid = node
                .node
                .labels
                .get("ADX_NODE_UID")
                .map_or("", String::as_str);
            pool.observe(
                id,
                &live.session,
                uid,
                live.report.resource_usage.as_ref(),
                now_millis().unwrap_or_default(),
            );
        }
        if self.scheduler.scaling.managed() {
            self.refresh_scale_gate(id);
        }
    }

    fn refresh_scale_gate(&mut self, id: &str) {
        let Some(node) = self.nodes.get(id) else {
            return;
        };
        let Some(pool) = self.scale_pool(&node.node) else {
            self.scheduler.set_scale_gate(id, None);
            return;
        };
        let binding = identity(node).filter(|_| {
            node.node.labels.get("ADX_SCALING_POOL") == Some(&pool.config.pool_id)
                && node
                    .node
                    .runtime_classes
                    .contains(&pool.config.runtime_class)
        });
        let heartbeat_until = self
            .live
            .get(id)
            .filter(|l| l.confirms_admission(node, self.scaling.heartbeat_timeout))
            .and_then(|l| l.last_seen.checked_add(self.scaling.heartbeat_timeout));
        let gate = pool.gate(
            binding.as_ref(),
            self.scheduler.shards[node.shard_id].held_resources(id),
            heartbeat_until,
            now_millis().unwrap_or_default(),
            self.scheduler.scale_gate(id),
        );
        let ready = gate.open() && node.node.available;
        let pool_id = pool.config.pool_id.clone();
        self.scheduler.set_scale_gate(id, Some(gate));
        if ready {
            if let Some((pool, identity)) = self.scaling.pools.get_mut(&pool_id).zip(binding) {
                if pool.ready.insert(identity.instance_id) {
                    self.scheduler.delivery_ready(id);
                }
            }
        }
    }

    pub(super) fn rebuild_scale_gates(&mut self) {
        if !self.scheduler.scaling.managed() {
            return;
        }
        for id in self.nodes.keys().cloned().collect::<Vec<_>>() {
            self.refresh_scale_gate(&id);
        }
    }
}

impl CoordinatorRpc {
    pub(super) async fn scale_source_open(&self, id: &str) -> bool {
        self.0.scaling_runtimes.get().is_none_or(|r| r.is_empty())
            || self.0.state.lock().await.scale_open(id)
    }

    /// Install at startup, before accepting worker or SC traffic. An empty list is legacy mode.
    pub async fn configure_scaling(&self, configs: Vec<PoolConfig>) -> Result<()> {
        if configs.is_empty() {
            return Ok(());
        }
        let scaling = Scaling::new(configs, self.0.heartbeat_timeout)?;
        let mut state = self.0.state.lock().await;
        let runtimes = Arc::new(scaling.managed_runtimes());
        self.0
            .scaling_runtimes
            .set(runtimes.clone())
            .map_err(|_| Error::Conflict)?;
        state.scheduler.scaling.runtimes = Some(runtimes);
        for (key, pool) in &scaling.pools {
            self.0
                .metrics
                .scaling
                .insert(key.clone(), pool.gauges(Default::default()));
        }
        state.scaling = scaling;
        state.rebuild_scale_gates();
        Ok(())
    }
}
impl State {
    pub(super) fn extend_matches(
        &mut self,
        matched: &BTreeMap<String, u64>,
        max_wait: Duration,
    ) -> bool {
        let mut changed = false;
        for (id, eta) in matched {
            if self.claims_in_flight.contains_key(id)
                || self.lifecycle.environments.contains_key(id)
                || !self.scheduler.requests.contains_key(id)
            {
                continue;
            }
            if let (Some(ticket), Ok(when)) = (
                self.scheduling_deadlines.get_mut(id),
                adx_transport::deadline::Deadline::from_unix_millis(*eta),
            ) {
                changed |= ticket.extend(when.instant(), max_wait, tokio::time::Instant::now());
            }
        }
        changed
    }
}
