use crate::{state::put, AgentState, Check, Error, Key, Result, Transaction};
use adx_agent_core::service_pool::{PoolSettings, SettingsRequest};
use serde_json::{json, Value};

impl AgentState {
    pub(crate) async fn settings_snapshot(&self) -> Result<(Check, PoolSettings)> {
        let key = Key::new("pool-settings", &["platform"])?;
        let record = self.store.get(&key).await?;
        let effective = record
            .as_ref()
            .map(|r| r.decode())
            .transpose()?
            .unwrap_or_default();
        Ok((
            Check {
                key,
                expected: record.map(|r| r.revision),
            },
            effective,
        ))
    }
    pub async fn pool_settings(&self, request: &SettingsRequest) -> Result<Value> {
        adx_agent_core::identifier(&request.actor, "authenticated tenant")
            .map_err(Error::Invalid)?;
        let (check, mut effective) = self.settings_snapshot().await?;
        let mut revision = check
            .expected
            .as_ref()
            .map_or("defaults", |rev| rev.as_str())
            .to_owned();
        if let Some(patch) = &request.patch {
            if patch.expected_revision != revision {
                return Err(Error::Conflict(
                    "settings revision changed, read settings again".into(),
                ));
            }
            let next = effective.patch(&patch.changes).map_err(Error::Invalid)?;
            let write = put(&check.key, &next)?;
            let audit_key = Key::new("pool-settings-audit", &[write.record.revision.as_str()])?;
            let audit = put(
                &audit_key,
                &json!({"actor":request.actor,"at_ms":self.store.time_ms().await?,"previous_revision":revision,"before":effective,"after":next}),
            )?;
            revision = write.record.revision.as_str().into();
            if !self
                .store
                .commit(&Transaction::new(
                    vec![
                        check,
                        Check {
                            key: audit_key,
                            expected: None,
                        },
                    ],
                    vec![write, audit],
                )?)
                .await?
            {
                return Err(Error::Conflict(
                    "settings revision changed, read settings again".into(),
                ));
            }
            effective = next;
        }
        Ok(json!({"revision":revision,"effective":effective,"defaults":PoolSettings::default()}))
    }
    pub async fn effective_pool_settings(&self) -> Result<PoolSettings> {
        Ok(self.settings_snapshot().await?.1)
    }
}
