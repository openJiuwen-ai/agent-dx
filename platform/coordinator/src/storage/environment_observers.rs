//! Opaque client observations outlive live Environment records and short replay receipts.
use super::*;
use adx_core::environment_lifecycle::{Availability, EnvironmentLifecycle};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Observation {
    owner: String,
    view: EnvironmentLifecycle,
}

impl RedisStore {
    pub(super) fn validate_allocation_observation(
        tenant: &str,
        id: &str,
        owner: Option<&str>,
        raw: Option<&str>,
    ) -> Result<()> {
        let Some(owner) = owner else {
            return if raw.is_none() {
                Ok(())
            } else {
                Err(Error::Conflict)
            };
        };
        let observation: Observation = decode(raw.ok_or(Error::Conflict)?)?;
        if observation.owner != owner
            || observation.view.tenant_id != tenant
            || observation.view.environment_id != id
            || observation.view.availability == Availability::Retired
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) fn observation_key(&self, id: &str) -> String {
        format!("{}:observation:{id}", self.key)
    }

    async fn observation(&self, id: &str) -> Result<Option<String>> {
        let mut command = redis::cmd("GET");
        command.arg(self.observation_key(id));
        self.query(command).await
    }

    pub(super) async fn retired_observation(
        &self,
        receipt: &DeletedReceipt,
    ) -> Result<(String, String)> {
        let Some(previous) = self.observation(&receipt.environment_id).await? else {
            return Ok((String::new(), String::new()));
        };
        let mut observation: Observation = decode(&previous)?;
        observation.view.availability = Availability::Retired;
        observation.view.generation = receipt.generation;
        observation.view.revision = receipt.revision;
        observation.view.pause_retention_expired = receipt.pause_retention_expired;
        Ok((previous, encode(&observation)?))
    }
}

impl Session {
    /// Retain/query/release one tenant-scoped observation. Missing state is never retirement.
    pub async fn observe_environment(
        &self,
        tenant: &str,
        id: &str,
        owner: &str,
        operation: i32,
        allow_pending: bool,
    ) -> Result<EnvironmentLifecycle> {
        use adx_protocol::control::observe_environment_request::Operation;
        // IDs are used as Redis key suffixes, never as trusted ownership evidence.
        if [tenant, id, owner]
            .iter()
            .any(|v| v.is_empty() || v.len() > 1024 || v.chars().any(char::is_control))
        {
            return Err(Error::Invalid(
                "invalid Environment observation identity".into(),
            ));
        }
        let operation = Operation::try_from(operation)
            .map_err(|_| Error::Invalid("invalid Environment observation operation".into()))?;
        let field = format!("environment:{id}");
        for _ in 0..ATTEMPTS {
            let [header, raw] = self.store.fields([HEADER.into(), field.clone()]).await?;
            self.header(&header)?;
            let previous = self.store.observation(id).await?;
            let observation = previous.as_deref().map(decode::<Observation>).transpose()?;
            if observation
                .as_ref()
                .is_some_and(|v| v.owner != owner || v.view.tenant_id != tenant)
            {
                return Err(Error::NotFound);
            }
            let live = raw
                .as_deref()
                .map(decode::<StoredEnvironment>)
                .transpose()?;
            if live.as_ref().is_some_and(|v| v.spec.tenant_id != tenant) {
                return Err(Error::NotFound);
            }
            if operation == Operation::Query {
                let mut view = observation.ok_or(Error::NotFound)?.view;
                if let Some(live) = &live {
                    view.availability = if live.expiring_checkpoint.is_some() {
                        Availability::Retiring
                    } else {
                        Availability::Live
                    };
                    view.generation = live.assignment.generation;
                    view.revision = live.result.as_ref().map_or(0, |r| r.revision);
                }
                return Ok(view);
            }
            if operation == Operation::Retain
                && observation
                    .as_ref()
                    .is_some_and(|o| o.view.availability == Availability::Retired)
            {
                return Ok(observation.ok_or(Error::NotFound)?.view);
            }
            if observation.is_none()
                && operation == Operation::Retain
                && live.is_none()
                && !allow_pending
            {
                return Err(Error::NotFound);
            }
            if operation == Operation::Release && live.is_some() {
                return Err(Error::Conflict);
            }
            let mut observation = observation.unwrap_or_else(|| Observation {
                owner: owner.into(),
                view: EnvironmentLifecycle {
                    tenant_id: tenant.into(),
                    environment_id: id.into(),
                    availability: Availability::Pending,
                    generation: 0,
                    revision: 0,
                    pause_retention_expired: false,
                },
            });
            if operation == Operation::Release {
                observation.view.availability = Availability::Retired;
            }
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1]
                    or (redis.call('HGET',KEYS[1],ARGV[2]) or '') ~= ARGV[3]
                    or (redis.call('GET',KEYS[2]) or '') ~= ARGV[4] then return 0 end
                redis.call('SET',KEYS[2],ARGV[5])
                if ARGV[6] == 'release' then
                    redis.call('HSET',KEYS[3],ARGV[8],ARGV[5])
                    redis.call('PEXPIRE',KEYS[2],ARGV[7])
                end
                return 1
            "#,
                )
                .arg(3)
                .arg(&self.store.key)
                .arg(self.store.observation_key(id))
                .arg(format!("{}:retired-allocations", self.store.key))
                .arg(self.epoch.to_string())
                .arg(&field)
                .arg(raw.unwrap_or_default())
                .arg(previous.unwrap_or_default())
                .arg(encode(&observation)?)
                .arg(if operation == Operation::Release {
                    "release"
                } else {
                    "retain"
                })
                .arg(DELETED_RECEIPT_TTL.as_millis() as u64)
                .arg(id);
            if self.store.query::<u8>(command).await? == 1 {
                return Ok(observation.view);
            }
        }
        Err(Error::Unavailable(
            "Environment observation contention".into(),
        ))
    }
}

impl Session {
    /// Drop only released observation fences after both replay windows end.
    pub(crate) async fn collect_retired_observations(&self, cursor: u64) -> Result<u64> {
        let key = format!("{}:retired-allocations", self.store.key);
        let mut scan = redis::cmd("HSCAN");
        scan.arg(&key).arg(cursor).arg("COUNT").arg(64);
        let (next, entries): (u64, Vec<(String, String)>) = self.store.query(scan).await?;
        for (id, value) in entries {
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1]
                    or redis.call('HEXISTS',KEYS[1],ARGV[2]) ~= 0
                    or redis.call('EXISTS',KEYS[3]) ~= 0
                    or redis.call('EXISTS',KEYS[4]) ~= 0
                    or redis.call('HGET',KEYS[2],ARGV[3]) ~= ARGV[4] then return 0 end
                redis.call('HDEL',KEYS[2],ARGV[3]); return 1
            "#,
                )
                .arg(4)
                .arg(&self.store.key)
                .arg(&key)
                .arg(self.store.observation_key(&id))
                .arg(self.store.deleted_receipt_key(&id))
                .arg(self.epoch.to_string())
                .arg(format!("environment:{id}"))
                .arg(id)
                .arg(value);
            self.store.query::<u8>(command).await?;
        }
        Ok(next)
    }
}

impl RedisStore {
    /// The exact retained bytes participate in allocation CAS. A released or
    /// expired observation can never authorize a late managed CREATE.
    pub(super) async fn allocation_observation(
        &self,
        spec: &EnvironmentSpec,
    ) -> Result<Option<(String, String)>> {
        let Some(owner) = &spec.allocation_owner else {
            return Ok(None);
        };
        let raw = self.observation(&spec.id).await?.ok_or(Error::Conflict)?;
        Self::validate_allocation_observation(&spec.tenant_id, &spec.id, Some(owner), Some(&raw))?;
        Ok(Some((self.observation_key(&spec.id), raw)))
    }
}
