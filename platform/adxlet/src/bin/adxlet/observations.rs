//! Background observations and the latest values used by node reports.
use adx_core::{volumes::StorageMount, Error, Result};
use adx_protocol::control as pb;
use adxlet::{
    resources::{Observation, SandboxMemory},
    Adxlet,
};
use std::path::{Path, PathBuf};
use std::{collections::BTreeMap, future::Future, time::Duration};
use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior};

#[derive(Clone)]
pub struct Snapshot {
    pub capacity: Observation,
    pub storage_mounts: BTreeMap<String, StorageMount>,
    pub runtime_classes: Vec<String>,
    pub selective_egress: Vec<String>,
}
impl Snapshot {
    pub fn new(capacity: Observation) -> Self {
        Self {
            capacity,
            storage_mounts: BTreeMap::new(),
            runtime_classes: vec![],
            selective_egress: vec![],
        }
    }
    pub fn apply(&self, report: &mut pb::RegisterNodeRequest) {
        use adx_core::scheduling::{
            NODE_EGRESS_ACCESS_LABEL, NODE_INLINE_ACCESS_LABEL, NODE_INLINE_ACCESS_V1,
        };
        // This node build does not implement policy configuration application,
        // so it must never forward a node-supplied policy capability label.
        for label in [NODE_INLINE_ACCESS_LABEL, NODE_EGRESS_ACCESS_LABEL] {
            report.labels.remove(label);
        }
        let classes: Vec<_> = self
            .runtime_classes
            .iter()
            .filter(|class| {
                !class.is_empty() && !class.contains(',') && self.selective_egress.contains(class)
            })
            .map(String::as_str)
            .collect();
        if !classes.is_empty() {
            report.labels.insert(
                NODE_INLINE_ACCESS_LABEL.into(),
                format!("{NODE_INLINE_ACCESS_V1}:{}", classes.join(",")),
            );
        }
        report.capacity = Some(self.capacity.capacity.into());
        report.devices = self
            .capacity
            .devices
            .iter()
            .cloned()
            .map(Into::into)
            .collect();
        report.storage_mounts = self
            .storage_mounts
            .iter()
            .map(|(id, mount)| (id.clone(), mount.clone().into()))
            .collect();
        report.runtime_classes.clone_from(&self.runtime_classes);
    }
}

/// Publish the runtime inventory and verified storage roots used by admission.
pub fn publish_capabilities(
    manager: &Adxlet,
    observed: &watch::Sender<Snapshot>,
    mounts: BTreeMap<String, StorageMount>,
    classes: Result<Vec<String>>,
) -> Result<()> {
    let classes = match classes {
        Ok(classes) => {
            manager.update_runtime_classes(classes.clone())?;
            Some(classes)
        }
        Err(error) => {
            adx_observability::warn!(%error, "runtime capability observation failed; keeping the last successful inventory");
            None
        }
    };
    observed.send_modify(|snapshot| {
        snapshot.storage_mounts = mounts;
        if let Some(classes) = classes {
            snapshot.runtime_classes = classes;
        }
    });
    Ok(())
}

/// Close sandboxd admission after both the failure count and duration are met.
pub struct SandboxdHealth {
    failure_threshold: u32,
    failure_duration: Duration,
    consecutive_failures: u32,
    failing_since: Option<Instant>,
}

impl SandboxdHealth {
    pub fn new(failure_threshold: u32, failure_duration: Duration) -> Result<Self> {
        if failure_threshold == 0 || failure_duration.is_zero() {
            return Err(Error::Invalid(
                "sandboxd health failure threshold and duration must be positive".into(),
            ));
        }
        Ok(Self {
            failure_threshold,
            failure_duration,
            consecutive_failures: 0,
            failing_since: None,
        })
    }

    pub fn update(&mut self, manager: &Adxlet, healthy: bool) -> Result<()> {
        if healthy {
            self.consecutive_failures = 0;
            self.failing_since = None;
            manager.set_sandboxd_healthy(true)
        } else {
            self.consecutive_failures = self.consecutive_failures.saturating_add(1);
            let since = self.failing_since.get_or_insert_with(Instant::now);
            manager.set_sandboxd_healthy(
                self.consecutive_failures < self.failure_threshold
                    || since.elapsed() < self.failure_duration,
            )
        }
    }
}

/// A watch notification requests a sample. Only a change of parent or a
/// health interruption invalidates a read already in flight.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct SandboxParent<'a> {
    path: Option<&'a Path>,
    generation: u64,
}

pub fn publish_sandbox_parent<'a>(
    manager: &Adxlet,
    parents: &watch::Sender<SandboxParent<'a>>,
    path: Option<&'a Path>,
) {
    let mut next = *parents.borrow();
    if next.path != path {
        next.path = path;
        next.generation = next.generation.wrapping_add(1);
        manager.clear_sandbox_memory();
    }
    parents.send_replace(next);
}

pub async fn observe_sandbox_memory<F: Future<Output = Result<SandboxMemory>>>(
    manager: &Adxlet,
    mut parents: watch::Receiver<SandboxParent<'_>>,
    period: Duration,
    mut read: impl FnMut(PathBuf) -> F,
) -> Result<()> {
    while parents.changed().await.is_ok() {
        let parent = *parents.borrow_and_update();
        let Some(path) = parent.path else {
            continue;
        };
        let result = read(path.to_owned()).await;
        if *parents.borrow() != parent {
            continue;
        }
        let sample = match result {
            Ok(sample) => Some(sample),
            Err(error) => {
                adx_observability::debug!(%error, "sandbox memory sample unavailable");
                None
            }
        };
        manager.set_sandbox_memory(sample, period);
    }
    Ok(())
}

/// Keep one sample in flight, publishing each completed round before the next.
pub async fn observe<T, F, S, P>(period: Duration, mut sample: S, mut publish: P) -> Result<()>
where
    F: Future<Output = T>,
    S: FnMut() -> F,
    P: FnMut(T) -> Result<()>,
{
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        publish(sample().await)?;
    }
}

/// Poll observations alongside services, including throughout Relay drain.
pub async fn serve<E>(
    services: impl Future<Output = std::result::Result<(), E>>,
    observations: impl Future<Output = std::result::Result<(), E>>,
) -> std::result::Result<(), E> {
    tokio::select! {
        result = services => result,
        result = observations => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::scheduling::{NODE_EGRESS_ACCESS_LABEL, NODE_INLINE_ACCESS_LABEL};

    #[test]
    fn this_node_clears_reserved_access_labels_and_reports_only_inline_capability() {
        let mut snapshot = Snapshot::new(Observation {
            capacity: Default::default(),
            devices: vec![],
        });
        snapshot.runtime_classes = vec!["runc".into()];
        snapshot.selective_egress = vec!["runc".into()];
        let mut report = pb::RegisterNodeRequest::default();
        report
            .labels
            .insert(NODE_INLINE_ACCESS_LABEL.into(), "v0".into());
        report
            .labels
            .insert(NODE_EGRESS_ACCESS_LABEL.into(), "v1:runc".into());
        snapshot.apply(&mut report);
        assert_eq!(
            report
                .labels
                .get(NODE_INLINE_ACCESS_LABEL)
                .map(String::as_str),
            Some("v1:runc")
        );
        assert!(
            !report.labels.contains_key(NODE_EGRESS_ACCESS_LABEL),
            "this node build must not advertise policy access execution"
        );

        snapshot.selective_egress.clear();
        let mut report = pb::RegisterNodeRequest::default();
        report
            .labels
            .insert(NODE_INLINE_ACCESS_LABEL.into(), "spoof".into());
        report
            .labels
            .insert(NODE_EGRESS_ACCESS_LABEL.into(), "spoof".into());
        snapshot.apply(&mut report);
        assert!(!report.labels.contains_key(NODE_INLINE_ACCESS_LABEL));
        assert!(!report.labels.contains_key(NODE_EGRESS_ACCESS_LABEL));
    }
}
