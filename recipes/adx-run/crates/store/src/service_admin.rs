//! Scoped administration for the durable alias pool and its scale operations.
use crate::{
    state::{check, put},
    AgentState, Check, Error, Key, PoolIntent, Record, Result, Revision, ServiceMemberPhase,
    Transaction,
};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolCommand, PoolOperation, PoolQuery},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
struct SavedCommand {
    input: PoolCommand,
    operation: PoolOperation,
}

fn keys(scope: &AliasRequest) -> Result<[&str; 3]> {
    for (value, label) in [(&scope.tenant, "tenant"), (&scope.template, "template")] {
        adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
    }
    adx_agent_core::alias_name(&scope.alias).map_err(Error::Invalid)?;
    Ok([&scope.tenant, &scope.template, &scope.alias])
}

fn operation_key(scope: &AliasRequest, id: &str) -> Result<Key> {
    let [tenant, template, alias] = keys(scope)?;
    adx_agent_core::identifier(id, "operation ID").map_err(Error::Invalid)?;
    Key::new("service-pool-operation", &[tenant, template, alias, id])
}

impl AgentState {
    pub async fn query_service_pool(&self, query: &PoolQuery) -> Result<Option<Value>> {
        let request = &query.scope;
        let Some(pool) = self
            .service_pool(&request.tenant, &request.template, &request.alias)
            .await?
        else {
            return Ok(None);
        };
        if let Some(id) = &query.operation_id {
            let key = operation_key(request, id)?;
            let Some(record) = self.store.get(&key).await? else {
                return Ok(None);
            };
            if let Some(snapshot) = record.value.get("snapshot") {
                return Ok(Some(
                    json!({"operation_id":id,"status":"committed","snapshot":snapshot}),
                ));
            }
            let mut op = record.decode::<SavedCommand>()?.operation;
            if op.revision != pool.scale_revision {
                op.status = "superseded".into();
            } else if pool.committed_slots() == u64::from(pool.target) {
                let members = self.observed_members(&pool).await?;
                let live: Vec<_> = members
                    .iter()
                    .filter(|m| m.phase != ServiceMemberPhase::Deleting)
                    .collect();
                if live.len() == pool.target as usize
                    && live.iter().all(|m| {
                        m.ready_for_admission() && m.binding.template_ref.name() == pool.version
                    })
                {
                    op.status = "complete".into();
                }
            }
            return Ok(Some(json!({"operation":op})));
        }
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

    pub async fn command_service_pool(&self, input: &PoolCommand) -> Result<PoolOperation> {
        let op_key = operation_key(&input.scope, &input.operation_id)?;
        let fingerprint =
            serde_json::to_value(input).map_err(|error| Error::Invalid(error.to_string()))?;
        let pool_key = Key::new("service-pool", &keys(&input.scope)?)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            if let Some(record) = self.store.get(&op_key).await? {
                return read_command(record, &fingerprint);
            }
            let (pool_record, mut pool) = self
                .load::<PoolIntent>(&pool_key)
                .await?
                .ok_or_else(|| Error::Invalid("service pool does not exist".into()))?;
            let operation = PoolOperation {
                operation_id: input.operation_id.clone(),
                revision: Revision::new().as_str().into(),
                status: "accepted".into(),
            };
            let checks = vec![
                check(&pool_key, &pool_record),
                Check {
                    key: op_key.clone(),
                    expected: None,
                },
            ];
            if pool.scale_revision != input.expected_revision {
                return Err(Error::Conflict("service pool revision changed".into()));
            }
            pool.control.manual_target = input.target;
            pool.reset_targets()?;
            pool.scale_revision = operation.revision.clone();
            let mut writes = vec![put(&pool_key, &pool)?];
            writes.push(put(
                &op_key,
                &SavedCommand {
                    input: input.clone(),
                    operation: operation.clone(),
                },
            )?);
            let tx = Transaction::new(checks, writes)?;
            match self.store.commit(&tx).await {
                Ok(true) => return Ok(operation),
                Ok(false) => {}
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&op_key).await {
                        Ok(Some(record)) => read_command(record, &fingerprint),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("service pool operation contention".into()))
    }
}

fn read_command(record: Record, input: &Value) -> Result<PoolOperation> {
    if record.value.get("input") != Some(input) {
        return Err(Error::Conflict(
            "operation ID was already used with different parameters".into(),
        ));
    }
    Ok(record.decode::<SavedCommand>()?.operation)
}
