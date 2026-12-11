//! Exact teardown proofs for tracked runtimes and failed initial executions.
use super::*;

impl Session {
    pub(crate) async fn confirm_failed_creation_cleanup(
        &self,
        tenant: &str,
        id: &str,
        request: &str,
    ) -> Result<bool> {
        let Some(receipt) = self.request_receipt(tenant, request).await? else {
            return Ok(false);
        };
        let Some(failed) = receipt
            .result
            .filter(|record| record.state == EnvironmentState::Failed)
        else {
            return Ok(false);
        };
        if failed.spec.id != id || failed.spec.tenant_id != tenant {
            return Ok(false);
        }
        match self.get(id).await {
            Ok(_) => Ok(false),
            Err(Error::NotFound) => {
                self.has_initial_runtime_cleanup(tenant, id, &failed.runtime.id)
                    .await
            }
            Err(error) => Err(error),
        }
    }

    fn initial_runtime_cleanup_key(&self, tenant: &str, id: &str, runtime: &str) -> Result<String> {
        let identity = encode(&(tenant, id, runtime))?;
        Ok(format!(
            "{}:initial-runtime-cleanup:{:x}",
            self.store.key,
            Sha256::digest(identity)
        ))
    }

    /// Record a failed initial execution without publishing a live Environment.
    /// Preserve the exact owner so a later cleanup report can finish the receipt.
    pub(crate) async fn retire_failed_initial(
        &self,
        failed: &EnvironmentRecord,
        original: &StoredEnvironment,
        node_session: &str,
        stopped: bool,
    ) -> Result<()> {
        validate_result(failed)?;
        if failed.state != EnvironmentState::Failed
            || failed.restart_pending
            || original.invalidated
            || original.result.is_some()
            || original.assignment != failed.assignment
            || original.spec != failed.spec
            || (stopped && failed.resources_held)
        {
            return Err(Error::Conflict);
        }

        let field = format!("environment:{}", failed.spec.id);
        let [header, old] = self.store.fields([HEADER.into(), field.clone()]).await?;
        self.header(&header)?;
        if let Some(old) = old.as_deref() {
            let saved: StoredEnvironment = decode(old)?;
            if saved.invalidated
                || saved.result.is_some()
                || saved.assignment != original.assignment
                || saved.spec != original.spec
            {
                return Err(Error::Conflict);
            }
        }
        let tenant = &failed.spec.tenant_id;
        let cleanup_key =
            self.initial_runtime_cleanup_key(tenant, &failed.spec.id, &failed.runtime.id)?;
        let request_id = original
            .creation
            .as_ref()
            .map_or("", |creation| creation.request_id.as_str());
        let request_key = self.receipt_key(tenant, request_id)?;
        let mut terminal = original.clone();
        terminal.result = Some(failed.clone());
        terminal.validate()?;
        let hints = if request_id.is_empty() {
            vec![]
        } else {
            vec![self.receipt_hint_key(tenant, request_id)?]
        };
        let receipt_write = self.create_receipts.begin_write(hints);
        let script = r#"
if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
if (redis.call('HGET',KEYS[1],ARGV[4]) or '') ~= ARGV[5] then return 0 end
redis.call('SET',KEYS[2],ARGV[6],'EX',ARGV[7],'NX')
if ARGV[8] ~= '' then redis.call('SET',KEYS[3],ARGV[8],'EX',ARGV[7],'NX') end
redis.call('HDEL',KEYS[1],ARGV[4])
return 1
"#;
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(3)
            .arg(&self.store.key)
            .arg(cleanup_key)
            .arg(request_key)
            .arg(self.epoch.to_string())
            .arg(format!("node-session:{}", failed.assignment.node_id))
            .arg(node_session)
            .arg(&field)
            .arg(old.as_deref().unwrap_or(""))
            .arg(initial_cleanup_owner(&failed.assignment.node_id, stopped))
            .arg(DELETED_RECEIPT_TTL.as_secs())
            .arg(if request_id.is_empty() {
                String::new()
            } else {
                encode(&terminal)?
            });
        let values = RedisStore::publication_values([(field.as_str(), None)])?;
        let write = self.store.publication_write(self.epoch, vec![field]).await;
        let applied = self.store.query::<u8>(command).await? == 1;
        write.finish(applied, values);
        receipt_write.finish(applied);
        if applied {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }

    pub(crate) async fn finish_initial_runtime_cleanup(
        &self,
        failed: &EnvironmentRecord,
        node_session: &str,
    ) -> Result<bool> {
        validate_result(failed)?;
        let key = self.initial_runtime_cleanup_key(
            &failed.spec.tenant_id,
            &failed.spec.id,
            &failed.runtime.id,
        )?;
        let node = &failed.assignment.node_id;
        let script = r#"
if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 2 end
if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 2 end
local value = redis.call('GET',KEYS[2])
if value == ARGV[5] then return 1 end
if value ~= ARGV[4] then return 0 end
redis.call('SET',KEYS[2],ARGV[5],'KEEPTTL')
return 1
"#;
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(2)
            .arg(&self.store.key)
            .arg(key)
            .arg(self.epoch.to_string())
            .arg(format!("node-session:{node}"))
            .arg(node_session)
            .arg(initial_cleanup_owner(node, false))
            .arg(initial_cleanup_owner(node, true));
        match self.store.query::<u8>(command).await? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Conflict),
        }
    }

    pub(super) async fn has_initial_runtime_cleanup(
        &self,
        tenant: &str,
        id: &str,
        runtime: &str,
    ) -> Result<bool> {
        let mut command = redis::cmd("GET");
        command.arg(self.initial_runtime_cleanup_key(tenant, id, runtime)?);
        Ok(self
            .store
            .query::<Option<String>>(command)
            .await?
            .is_some_and(|value| value.starts_with("stopped:")))
    }

    fn runtime_deletion_key(&self, tenant: &str, id: &str, runtime: &str) -> Result<String> {
        let identity = encode(&(tenant, id, runtime))?;
        Ok(format!(
            "{}:runtime-deletion:{:x}",
            self.store.key,
            Sha256::digest(identity)
        ))
    }

    pub(crate) async fn retain_runtime_deletion(
        &self,
        tenant: &str,
        id: &str,
        runtime: &str,
    ) -> Result<()> {
        let field = format!("environment:{id}");
        let [header, value] = self.store.fields([HEADER.into(), field.clone()]).await?;
        self.header(&header)?;
        let value = value.as_deref().ok_or(Error::NotFound)?;
        let current: StoredEnvironment = decode(value)?;
        current.validate()?;
        if current.spec.tenant_id != tenant {
            return Err(Error::NotFound);
        }
        if !current.result.as_ref().is_some_and(|record| {
            record.state == EnvironmentState::Running
                && record.resources_held
                && record.runtime.id == runtime
                && !current.invalidated
        }) {
            return Err(Error::Conflict);
        }
        let script = r#"
if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
redis.call('SET', KEYS[2], 'pending', 'NX')
return 1
"#;
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(2)
            .arg(&self.store.key)
            .arg(self.runtime_deletion_key(tenant, id, runtime)?)
            .arg(self.epoch.to_string())
            .arg(field)
            .arg(value);
        if self.store.query::<u8>(command).await? == 1 {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }

    pub(crate) async fn release_runtime_deletion(
        &self,
        tenant: &str,
        id: &str,
        runtime: &str,
    ) -> Result<()> {
        let mut command = redis::cmd("DEL");
        command.arg(self.runtime_deletion_key(tenant, id, runtime)?);
        self.store.query::<u64>(command).await?;
        Ok(())
    }

    pub(super) async fn has_retained_runtime_deletion(
        &self,
        tenant: &str,
        id: &str,
        runtime: &str,
    ) -> Result<bool> {
        Ok(self
            .runtime_deletion_status(tenant, id, runtime)
            .await?
            .as_deref()
            == Some("confirmed"))
    }

    pub(crate) async fn has_pending_runtime_deletion(
        &self,
        environment: &StoredEnvironment,
    ) -> Result<bool> {
        let Some(record) = &environment.result else {
            return Ok(false);
        };
        Ok(self
            .runtime_deletion_status(
                &environment.spec.tenant_id,
                &environment.spec.id,
                &record.runtime.id,
            )
            .await?
            .as_deref()
            == Some("pending"))
    }

    async fn runtime_deletion_status(
        &self,
        tenant: &str,
        id: &str,
        runtime: &str,
    ) -> Result<Option<String>> {
        let mut command = redis::cmd("GET");
        command.arg(self.runtime_deletion_key(tenant, id, runtime)?);
        self.store.query(command).await
    }

    pub(super) async fn confirm_retained_runtime_deletions<'a>(
        &self,
        tenant: &str,
        id: &str,
        runtimes: impl IntoIterator<Item = &'a str>,
    ) -> Result<()> {
        let keys: Vec<_> = runtimes
            .into_iter()
            .map(|rt| self.runtime_deletion_key(tenant, id, rt))
            .collect::<Result<_>>()?;
        let script = r#"
if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
for i=2,#KEYS do redis.call('SET', KEYS[i], 'confirmed', 'XX') end
return 1
"#;
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(1 + keys.len())
            .arg(&self.store.key)
            .arg(keys)
            .arg(self.epoch.to_string());
        if self.store.query::<u8>(command).await? == 1 {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }
}

fn initial_cleanup_owner(node: &str, stopped: bool) -> String {
    let state = if stopped { "stopped" } else { "pending" };
    format!("{state}:{node}")
}
