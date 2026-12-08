use super::*;
use crate::{
    members::member_key,
    pools::pool_key,
    sessions::scoped_key,
    state::{check, put},
};
use adx_agent_core::harness::HarnessState;
use adx_agent_core::service_pool::{
    PoolMode, PoolScope, PoolView, ScaleCommand, SessionChange, SessionCommand, SessionMapping,
};

fn operation_key(scope: &PoolScope, id: &str) -> Result<Key> {
    adx_agent_core::identifier(id, "operation_id").map_err(Error::Invalid)?;
    Key::new(
        "management-operation",
        &[&scope.tenant, &scope.template, &scope.alias, id],
    )
}
#[derive(Serialize, Deserialize)]
struct Operation {
    input: Value,
    result: Value,
}

#[derive(Deserialize)]
struct HarnessObservation {
    state: HarnessState,
}
impl AgentState {
    pub async fn pool_operation(&self, scope: &PoolScope, id: &str) -> Result<Option<Value>> {
        if let Some(r) = self.store.get(&operation_key(scope, id)?).await? {
            let mut result = r.decode::<Operation>()?.result;
            if result.get("desired").is_some() {
                let members = self.pool_members(scope).await?;
                let ready = members
                    .iter()
                    .filter(|m| m.state == MemberState::Ready)
                    .count();
                let expected = result["desired"].as_u64().unwrap_or_default();
                let complete = ready as u64 == expected && members.len() == ready;
                result["ready"] = serde_json::json!(ready);
                result["remaining_members"] = serde_json::json!(members.len());
                result["status"] =
                    serde_json::json!(if complete { "completed" } else { "in_progress" });
            } else if result["status"] == "closing" {
                if let Some(id) = result["session_id"].as_str() {
                    if self
                        .pool_session(scope, id)
                        .await?
                        .is_some_and(|m| m.closed_at.is_some())
                    {
                        result["status"] = serde_json::json!("completed");
                    }
                }
            }
            return Ok(Some(result));
        }
        let key = Key::new(
            "pool-operation",
            &[&scope.tenant, &scope.template, &scope.alias, id],
        )?;
        Ok(self
            .store
            .get(&key)
            .await?
            .and_then(|r| r.value.get(1).cloned()))
    }
    pub async fn scale_pool(&self, scope: &PoolScope, command: &ScaleCommand) -> Result<Value> {
        let key = pool_key(scope)?;
        let op = operation_key(scope, &command.operation_id)?;
        let input = serde_json::json!(command);
        if let Some(r) = self.store.get(&op).await? {
            return replay(r, &input);
        }
        let saved = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Invalid("pool not configured".into()))?;
        let mut view: PoolView = saved.decode()?;
        if command.expected_revision != view.revision || view.mode == PoolMode::Retiring {
            return Err(Error::Conflict(
                "pool revision changed or pool is retiring".into(),
            ));
        }
        view.desired = match (command.mode, command.desired) {
            (PoolMode::Manual, Some(n))
                if (view.policy.floor()..=view.policy.max_replicas).contains(&n) =>
            {
                n
            }
            (PoolMode::Auto, None) => view.desired,
            (PoolMode::Retiring, None) => 0,
            _ => {
                return Err(Error::Invalid(
                    "invalid scale mode or desired capacity".into(),
                ))
            }
        };
        view.mode = command.mode;
        let revision = Revision::new();
        view.revision = revision.as_str().into();
        let result = serde_json::json!({"operation_id":command.operation_id,"desired":view.desired,"mode":view.mode,"revision":view.revision,"status":"accepted"});
        let mut write = put(&key, &view)?;
        write.record.revision = revision;
        self.commit_operation(vec![check(&key, &saved)], vec![write], op, input, result)
            .await
    }
    pub async fn change_session(
        &self,
        pool: &PoolScope,
        id: &str,
        kind: SessionChange,
        cmd: &SessionCommand,
        now: u64,
    ) -> Result<Value> {
        let key = scoped_key("pool-session", pool, id)?;
        let op = operation_key(pool, &cmd.operation_id)?;
        let input = serde_json::json!([id, kind, cmd]);
        if let Some(r) = self.store.get(&op).await? {
            return replay(r, &input);
        }
        let saved = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Invalid("session missing".into()))?;
        let mut m: SessionMapping = saved.decode()?;
        if m.mapping_revision != cmd.expected_revision || m.closed_at.is_some() {
            return Err(Error::Conflict("session revision or state changed".into()));
        }
        let old_key = member_key(pool, &m.binding_id)?;
        let old = self
            .store
            .get(&old_key)
            .await?
            .ok_or_else(|| Error::Conflict("original member missing".into()))?;
        let mut member: PoolMember = old.decode()?;
        let mut checks = vec![check(&key, &saved), check(&old_key, &old)];
        let mut writes = Vec::new();
        match kind {
            SessionChange::Close => {
                m.closing = true;
                if m.in_flight == 0 {
                    m.idle_deadline = Some(now);
                }
            }
            SessionChange::Recover => {
                if m.closing
                    || !matches!(
                        member.state,
                        MemberState::Ready | MemberState::Draining | MemberState::Failed
                    )
                    || member.runtime_id.as_ref() != Some(&m.runtime_id)
                {
                    return Err(Error::Conflict("original runtime not ready".into()));
                }
                if member.state == MemberState::Failed {
                    member.state = MemberState::Ready;
                    writes.push(put(&old_key, &member)?);
                }
            }
            SessionChange::Rebuild => {
                if !cmd.accept_state_loss || m.in_flight != 0 || m.closing {
                    return Err(Error::Conflict(
                        "rebuild needs confirmed state loss and no live or unknown requests".into(),
                    ));
                }
                let next = self
                    .pool_members(pool)
                    .await?
                    .into_iter()
                    .find(|candidate| {
                        candidate.binding_id != m.binding_id
                            && candidate.version == m.version
                            && candidate.state == MemberState::Ready
                    })
                    .ok_or_else(|| Error::Conflict("no ready replacement member".into()))?;
                let new_key = member_key(pool, &next.binding_id)?;
                let new_record = self
                    .store
                    .get(&new_key)
                    .await?
                    .ok_or_else(|| Error::Conflict("replacement disappeared".into()))?;
                let mut dest: PoolMember = new_record.decode()?;
                if dest.state != MemberState::Ready {
                    return Err(Error::Conflict("replacement is no longer ready".into()));
                }
                m.runtime_id = dest
                    .runtime_id
                    .clone()
                    .ok_or_else(|| Error::Conflict("replacement runtime missing".into()))?;
                m.binding_id = dest.binding_id.clone();
                member.active_sessions = member
                    .active_sessions
                    .checked_sub(1)
                    .ok_or_else(|| Error::Corrupt("invalid original session count".into()))?;
                dest.active_sessions = dest
                    .active_sessions
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("replacement session count overflow".into()))?;
                checks.push(check(&new_key, &new_record));
                writes.push(put(&new_key, &dest)?);
                writes.push(put(&old_key, &member)?);
            }
        }
        m.mapping_revision = Revision::new().as_str().into();
        let result = serde_json::json!({"operation_id":cmd.operation_id,"mapping_revision":m.mapping_revision,"session_id":id,"status":if m.closing{"closing"}else{"completed"}});
        writes.push(put(&key, &m)?);
        self.commit_operation(checks, writes, op, input, result)
            .await
    }
    async fn commit_operation(
        &self,
        mut checks: Vec<Check>,
        mut writes: Vec<Put>,
        key: Key,
        input: Value,
        result: Value,
    ) -> Result<Value> {
        checks.push(Check {
            key: key.clone(),
            expected: None,
        });
        writes.push(put(
            &key,
            &Operation {
                input: input.clone(),
                result: result.clone(),
            },
        )?);
        if self
            .store
            .commit(&Transaction::new(checks, writes)?)
            .await?
        {
            return Ok(result);
        }
        if let Some(r) = self.store.get(&key).await? {
            return replay(r, &input);
        }
        Err(Error::Conflict(
            "state changed before operation committed".into(),
        ))
    }
    pub async fn request_status(
        &self,
        scope: &PoolScope,
        target: &adx_agent_core::TemplateRef,
        session: &str,
        request: &str,
    ) -> Result<Option<Value>> {
        let parts = [
            scope.tenant.as_str(),
            &scope.template,
            target.kind(),
            target.name(),
            session,
            request,
        ];
        if let Some(r) = self.store.get(&Key::new("request-id", &parts)?).await? {
            let attempt: String = r.decode()?;
            return self.admitted_request_status(scope, &attempt, request).await;
        }
        let Some(r) = self.store.get(&Key::new("queue-request", &parts)?).await? else {
            return Ok(None);
        };
        let w: crate::Waiting = r.decode()?;
        if &w.scope != scope {
            return Ok(None);
        }
        match self.assignment(&w).await {
            Ok(Some(grant)) => {
                // Distribution can commit after the request-id lookup.
                return self
                    .admitted_request_status(scope, &grant.admission_id, request)
                    .await;
            }
            Ok(None) => {}
            Err(Error::Conflict(message)) => {
                return Ok(Some(
                    serde_json::json!({"state":"rejected","reason":message}),
                ));
            }
            Err(error) => return Err(error),
        }
        let state = if w.deadline <= adx_agent_core::unix_time_millis() {
            "timed_out"
        } else {
            "waiting"
        };
        Ok(Some(
            serde_json::json!({"state":state,"wait_deadline":w.deadline}),
        ))
    }

    async fn admitted_request_status(
        &self,
        scope: &PoolScope,
        attempt: &str,
        request: &str,
    ) -> Result<Option<Value>> {
        let Some(record) = self
            .store
            .get(&scoped_key("admission", scope, attempt)?)
            .await?
        else {
            return Ok(None);
        };
        let value = record.value;
        let runtime = value["grant"]["runtime_id"]
            .as_str()
            .ok_or_else(|| Error::Corrupt("receipt missing runtime".into()))?;
        let ledger = Key::new("harness-admission", &[&scope.tenant, runtime, attempt])?;
        let state = self
            .store
            .get(&ledger)
            .await?
            .map(|r| r.decode::<HarnessObservation>())
            .transpose()?
            .map(|entry| entry.state);
        let stage = if value["released"] == true {
            match state {
                Some(HarnessState::Completed) => "completed",
                Some(HarnessState::Cancelled) => "cancelled",
                Some(HarnessState::BlockedBeforeStart) => "not_started",
                // Runtime isolation can release capacity without a terminal Harness record.
                Some(HarnessState::Running) | None => "unknown",
            }
        } else if value["transport_closed"] == true {
            "suspect"
        } else if value["claimed"] == true {
            "forwarding"
        } else {
            "reserved"
        };
        Ok(Some(
            serde_json::json!({"state":stage,"harness_state":state,"admission_id":attempt,"request_id":request,"version":value["grant"]["version"]}),
        ))
    }
}
fn replay(record: Record, expected: &Value) -> Result<Value> {
    let op: Operation = record.decode()?;
    if &op.input == expected {
        Ok(op.result)
    } else {
        Err(Error::Conflict("operation ID reused".into()))
    }
}
