//! Exact, opt-in teardown proofs retained until the consumer releases them.
use super::*;

impl Session {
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
        let current = self.get(id).await?;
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
redis.call('SET', KEYS[2], 'pending', 'NX')
return 1
"#;
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(2)
            .arg(&self.store.key)
            .arg(self.runtime_deletion_key(tenant, id, runtime)?)
            .arg(self.epoch.to_string());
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
        let mut command = redis::cmd("GET");
        command.arg(self.runtime_deletion_key(tenant, id, runtime)?);
        Ok(self
            .store
            .query::<Option<String>>(command)
            .await?
            .as_deref()
            == Some("confirmed"))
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
