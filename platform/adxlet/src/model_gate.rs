//! Optional node-local model broker. Both files live next to the private writer
//! journal, outside the runtime mounts. Only a live, exact assignment can be parked.
use adx_core::admission::ReliefAction;
use adx_protocol::control as pb;
use serde::Deserialize;
use std::path::Path;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Signal {
    observed_ms: u64,
    node_session: String,
    backlog_ms: u64,
    saturated: bool,
    restoring: bool,
    next_restore_bytes: u64,
    waiters: Vec<(String, u64, String)>,
}
impl Signal {
    fn valid(&self, now: u64, session: &str) -> bool {
        !session.is_empty()
            && self.node_session == session
            && now
                .checked_sub(self.observed_ms)
                .is_some_and(|age| age < 1000)
    }
    pub(super) async fn read(state: &Path, now: u64, session: &str) -> Option<Self> {
        let file = state.with_file_name("model-signal.json");
        let info = tokio::fs::symlink_metadata(&file).await.ok()?;
        if !info.is_file() || info.len() > 262144 {
            return None;
        }
        let value: Self = serde_json::from_slice(&tokio::fs::read(file).await.ok()?).ok()?;
        value.valid(now, session).then_some(value)
    }
    pub(super) fn matches(&self, r: &pb::MemoryReportItem) -> bool {
        r.node_session == self.node_session
            && !r.assignment_id.is_empty()
            && self.waiters.iter().any(|(id, g, a)| {
                id == &r.environment_id && *g == r.generation && a == &r.assignment_id
            })
    }
    pub(super) fn hold(&self, used: u64, capacity: u64) -> bool {
        self.restoring
            || (self.saturated && self.backlog_ms >= 250)
            || (self.next_restore_bytes != 0
                && used.saturating_add(self.next_restore_bytes) > capacity - capacity / 100 * 15)
    }
}

pub(super) async fn publish(
    state: &Path,
    session: &str,
    now: u64,
    reports: &[pb::MemoryReportItem],
    action: ReliefAction,
    held: bool,
) -> std::io::Result<()> {
    let assignments: Vec<_> = reports
        .iter()
        .map(|r| {
            (
                &r.environment_id,
                r.generation,
                &r.assignment_id,
                r.usage_bytes,
            )
        })
        .collect();
    let msg = serde_json::json!({"observed_ms":now,"node_session":session,"action":format!("{action:?}"),"held":held,"assignments":assignments});
    let temp = state.with_file_name("model-sample.tmp");
    tokio::fs::write(&temp, msg.to_string()).await?;
    tokio::fs::rename(temp, state.with_file_name("model-sample.json")).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fresh_model_signal_is_node_and_generation_fenced() {
        let mut hint = Signal {
            observed_ms: 1001,
            node_session: "s".into(),
            backlog_ms: 0,
            saturated: false,
            restoring: false,
            next_restore_bytes: 0,
            waiters: vec![("e".into(), 2, "a".into())],
        };
        let report = pb::MemoryReportItem {
            environment_id: "e".into(),
            generation: 2,
            assignment_id: "a".into(),
            node_session: "s".into(),
            usage_bytes: 128,
            ..Default::default()
        };
        assert!(hint.valid(1001, "s"));
        assert!(!hint.valid(1000, "s"));
        assert!(!hint.valid(2201, "s"));
        assert!(!hint.valid(1002, "t"));
        assert!(hint.matches(&report));
        hint.waiters[0].1 = 1;
        assert!(!hint.matches(&report));
    }
    #[test]
    fn restore_space_and_backlog_do_not_double_count() {
        let mut hint = Signal {
            next_restore_bytes: 200,
            ..Default::default()
        };
        assert!(hint.hold(670, 1000));
        assert!(!hint.hold(600, 1000));
        hint.next_restore_bytes = 0;
        hint.saturated = true;
        hint.backlog_ms = 250;
        assert!(hint.hold(600, 1000));
        hint.saturated = false;
        assert!(!hint.hold(600, 1000));
        hint.restoring = true;
        assert!(hint.hold(1, 1000));
    }
}
