//! Scoped administration for the durable alias pool and its sessions.
use crate::{session::receipt_key, AgentState, Error, Result, ServiceMemberPhase};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolQuery, PoolQueryKind},
    session::{Receipt, SessionScope},
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

fn keys(scope: &AliasRequest) -> Result<[&str; 3]> {
    for (value, label) in [(&scope.tenant, "tenant"), (&scope.template, "template")] {
        adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
    }
    adx_agent_core::alias_name(&scope.alias).map_err(Error::Invalid)?;
    Ok([&scope.tenant, &scope.template, &scope.alias])
}

fn scoped_session(scope: &AliasRequest, session: &str) -> Result<SessionScope> {
    let scope = SessionScope {
        tenant: scope.tenant.clone(),
        template: scope.template.clone(),
        alias: scope.alias.clone(),
        session: session.into(),
    };
    scope.validate().map_err(Error::Invalid)?;
    Ok(scope)
}

impl AgentState {
    pub async fn query_service_pool(&self, request: &PoolQuery) -> Result<Option<Value>> {
        let [tenant, template, alias] = keys(&request.scope)?;
        let Some(pool) = self.service_pool(tenant, template, alias).await? else {
            return Ok(None);
        };
        let value = match &request.query {
            PoolQueryKind::Status => {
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
                let missing: BTreeMap<_, _> = pool
                    .target_by_version
                    .iter()
                    .map(|(version, target)| {
                        let ready = states
                            .get(version)
                            .and_then(|counts| counts.get(&ServiceMemberPhase::Ready))
                            .copied()
                            .unwrap_or(0);
                        (version, target.saturating_sub(ready))
                    })
                    .collect();
                json!({ "pool": pool, "committed_slots": pool.committed_slots(), "serving_members": serving, "cleanup_pending":cleanup, "states": states,
                    "ready_shortfall": missing, "sessions": sessions, "in_flight": in_flight, "waiting_sessions":unbound,"pinned_waiters":pinned })
            }
            PoolQueryKind::Members {
                page_size,
                page_token,
            } => {
                if !(1..=adx_agent_core::limits::BINDING_PAGE_SIZE).contains(page_size)
                    || page_token.as_ref().is_some_and(|token| token.len() > 16384)
                {
                    return Err(Error::Invalid("invalid member page size or token".into()));
                }
                let mut page = self
                    .service_members(&pool.config, page_token.as_deref(), page_size + 1)
                    .await?;
                let next = (page.len() > *page_size).then(|| page[*page_size - 1].0.clone());
                page.truncate(*page_size);
                json!({ "members": page.into_iter().map(|(_, member)| member).collect::<Vec<_>>(), "next_page_token": next })
            }
            PoolQueryKind::Session { session_id } => {
                let scope = scoped_session(&request.scope, session_id)?;
                let Some(session) = self.session(&scope).await? else {
                    return Ok(None);
                };
                json!({ "session": session })
            }
            PoolQueryKind::Receipt {
                session_id,
                request_id,
            } => {
                let scope = scoped_session(&request.scope, session_id)?;
                adx_agent_core::identifier(request_id, "request ID").map_err(Error::Invalid)?;
                let key = receipt_key(&scope, request_id)?;
                let Some((_, receipt)) = self.load::<Receipt>(&key).await? else {
                    return Ok(None);
                };
                json!({ "admission_id": receipt.admission_id, "request_id": request_id, "phase": receipt.phase,"attempt":receipt.attempt,"unsent":receipt.unsent,
                    "mapping_revision": receipt.mapping.revision, "updated_unix_ms": receipt.updated_unix_ms })
            }
        };
        Ok(Some(value))
    }
}
