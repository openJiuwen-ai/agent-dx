//! Aggregate status for one tenant's shared alias.
use crate::{AgentState, Result, ServiceMemberPhase};
use adx_agent_core::activator::AliasRequest;
use serde_json::{json, Value};
use std::collections::BTreeMap;
impl AgentState {
    pub async fn query_service_pool(&self, request: &AliasRequest) -> Result<Option<Value>> {
        let Some(pool) = self
            .service_pool(&request.tenant, &request.template, &request.alias)
            .await?
        else {
            return Ok(None);
        };
        let mut states = BTreeMap::<String, BTreeMap<ServiceMemberPhase, u32>>::new();
        let mut serving = 0u64;
        let mut cleanup = 0u64;
        let mut sessions = 0_u64;
        let mut in_flight = 0_u64;
        for member in self.observed_members(&pool).await? {
            let version = member.binding.template_ref.name();
            *states
                .entry(version.into())
                .or_default()
                .entry(member.phase)
                .or_default() += 1;
            serving += u64::from(member.ready_for_admission() || member.draining_ready);
            cleanup += u64::from(member.phase == ServiceMemberPhase::Deleting);
            sessions += u64::from(member.sessions);
            in_flight += u64::from(member.running_requests);
        }
        let (unbound, pinned) = self.waiting_counts(&pool).await?;
        let version = &pool.version;
        let ready = states
            .get(version)
            .and_then(|counts| counts.get(&ServiceMemberPhase::Ready))
            .copied()
            .unwrap_or_default();
        let missing = json!({(version):pool.target.saturating_sub(ready)});
        // Keep versioned status at the HTTP boundary only.
        let mut status = json!(&pool);
        status["target_by_version"] = json!({(version):pool.target});
        Ok(Some(
            json!({ "pool": status, "committed_slots": pool.committed_slots(), "serving_members": serving, "cleanup_pending":cleanup, "states": states,
                    "ready_shortfall": missing, "sessions": sessions, "in_flight": in_flight, "waiting_sessions":unbound,"pinned_waiters":pinned }),
        ))
    }
}
