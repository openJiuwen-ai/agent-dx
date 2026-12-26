//! Scoped administration for the durable alias pool and its affinities.
use crate::{affinity::receipt_key, AgentState, Error, Result, ServiceMemberPhase};
use adx_agent_core::{
    activator::AliasRequest,
    affinity::{AffinityScope, Receipt},
    service_pool::{PoolQuery, PoolQueryKind},
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const MAX_PAGE_TOKEN_LEN: usize = 16384;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberPageCursor {
    scope: [String; 3],
    after: String,
}

fn encode_member_cursor(scope: [&str; 3], after: &str) -> Result<String> {
    let bytes = serde_json::to_vec(&MemberPageCursor {
        scope: scope.map(str::to_owned),
        after: after.into(),
    })
    .map_err(|error| Error::Invalid(error.to_string()))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn decode_member_cursor(token: &str, scope: [&str; 3]) -> Result<String> {
    if token.len() > MAX_PAGE_TOKEN_LEN {
        return Err(Error::Invalid("invalid page token".into()));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Error::Invalid("invalid page token".into()))?;
    let cursor: MemberPageCursor =
        serde_json::from_slice(&bytes).map_err(|_| Error::Invalid("invalid page token".into()))?;
    if cursor.scope != scope.map(str::to_owned) {
        return Err(Error::Invalid(
            "page token does not match query scope".into(),
        ));
    }
    Ok(cursor.after)
}

fn keys(scope: &AliasRequest) -> Result<[&str; 3]> {
    for (value, label) in [(&scope.tenant, "tenant"), (&scope.template, "template")] {
        adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
    }
    adx_agent_core::alias_name(&scope.alias).map_err(Error::Invalid)?;
    Ok([&scope.tenant, &scope.template, &scope.alias])
}

fn scoped_affinity(scope: &AliasRequest, affinity: &str) -> Result<AffinityScope> {
    let scope = AffinityScope {
        tenant: scope.tenant.clone(),
        template: scope.template.clone(),
        alias: scope.alias.clone(),
        affinity: affinity.into(),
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
                let mut affinities = 0_u64;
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
                    affinities += u64::from(member.affinities);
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
                json!({ "pool": status, "committed_slots": pool.committed_slots(), "serving_members": serving, "cleanup_pending":cleanup, "states": states,
                    "ready_shortfall": missing, "affinities": affinities, "in_flight": in_flight, "waiting_affinities":unbound,"pinned_waiters":pinned })
            }
            PoolQueryKind::Members {
                page_size,
                page_token,
            } => {
                if !(1..=adx_agent_core::limits::BINDING_PAGE_SIZE).contains(page_size) {
                    return Err(Error::Invalid("invalid member page size".into()));
                }
                let after = page_token
                    .as_deref()
                    .map(|token| decode_member_cursor(token, [tenant, template, alias]))
                    .transpose()?;
                let mut page = self
                    .service_members(&pool.config, after.as_deref(), page_size + 1)
                    .await?;
                let next = if page.len() > *page_size {
                    Some(encode_member_cursor(
                        [tenant, template, alias],
                        &page[*page_size - 1].0,
                    )?)
                } else {
                    None
                };
                page.truncate(*page_size);
                json!({ "members": page.into_iter().map(|(_, member)| member).collect::<Vec<_>>(), "next_page_token": next })
            }
            PoolQueryKind::Affinity { affinity_id } => {
                let scope = scoped_affinity(&request.scope, affinity_id)?;
                let Some(affinity) = self.affinity(&scope).await? else {
                    return Ok(None);
                };
                json!({ "affinity": affinity })
            }
            PoolQueryKind::Receipt {
                affinity_id,
                request_id,
            } => {
                let scope = scoped_affinity(&request.scope, affinity_id)?;
                adx_agent_core::identifier(request_id, "request ID").map_err(Error::Invalid)?;
                let key = receipt_key(&scope, request_id)?;
                let Some((_, receipt)) = self.load::<Receipt>(&key).await? else {
                    return Ok(None);
                };
                json!({ "admission_id": receipt.admission_id, "request_id": request_id, "phase": receipt.phase,
                    "forwarding_unix_ms": receipt.forwarding_unix_ms,
                    "mapping_revision": receipt.mapping.revision, "updated_unix_ms": receipt.updated_unix_ms })
            }
        };
        Ok(Some(value))
    }
}
