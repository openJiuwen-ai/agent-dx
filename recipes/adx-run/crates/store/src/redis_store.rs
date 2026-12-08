use crate::*;
use redis::aio::MultiplexedConnection;
use std::time::Duration;

fn read_tls_file(name: &str) -> redis::RedisResult<Vec<u8>> {
    let path = std::env::var(name).map_err(|_| {
        redis::RedisError::from((
            redis::ErrorKind::InvalidClientConfig,
            "Redis mTLS requires ADX_REDIS_TLS_CA, ADX_REDIS_TLS_CERT and ADX_REDIS_TLS_KEY",
        ))
    })?;
    std::fs::read(&path).map_err(|_| {
        redis::RedisError::from((
            redis::ErrorKind::InvalidClientConfig,
            "cannot read Redis TLS material",
        ))
    })
}

/// `rediss://` uses the AgentOS CA and ADX internal client identity.
fn uses_tls(url: &str) -> bool {
    url.get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("rediss:"))
}

fn tls_material_configured() -> bool {
    [
        "ADX_REDIS_TLS_CA",
        "ADX_REDIS_TLS_CERT",
        "ADX_REDIS_TLS_KEY",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.as_os_str().is_empty()))
}

fn redis_client(url: &str) -> redis::RedisResult<redis::Client> {
    if !uses_tls(url) && tls_material_configured() {
        return Err(redis::RedisError::from((
            redis::ErrorKind::InvalidClientConfig,
            "Redis TLS material is configured but redis_url is not rediss://",
        )));
    }
    if uses_tls(url) {
        let root_cert = read_tls_file("ADX_REDIS_TLS_CA")?;
        let client_cert = read_tls_file("ADX_REDIS_TLS_CERT")?;
        let client_key = read_tls_file("ADX_REDIS_TLS_KEY")?;
        // Do not surface the third-party error here: redis-rs may echo the
        // connection string (which can carry a password) in its Display.
        redis::Client::build_with_tls(
            url,
            redis::TlsCertificates {
                client_tls: Some(redis::ClientTlsConfig {
                    client_cert,
                    client_key,
                }),
                root_cert: Some(root_cert),
            },
        )
        .map_err(|_| {
            redis::RedisError::from((
                redis::ErrorKind::InvalidClientConfig,
                "invalid Redis mTLS configuration for rediss://",
            ))
        })
    } else {
        redis::Client::open(url).map_err(|_| {
            redis::RedisError::from((redis::ErrorKind::InvalidClientConfig, "invalid Redis URL"))
        })
    }
}

// Validate all preconditions before mutation. Values remain opaque JSON strings;
// only the revision string is decoded, so application u64 fields never pass through Lua numbers.
const CAS: &str = r#"
local count = tonumber(ARGV[1])
for i = count + 1, #KEYS do
  local kind = redis.call('TYPE', KEYS[i]).ok
  if kind ~= 'none' and kind ~= 'zset' then return redis.error_reply('invalid index type') end
end
for i = 1, count do
  local key = KEYS[i]
  local current = redis.call('GET', key)
  local expected = ARGV[(i-1)*3+2]
  if expected == '' then
    if current then return 0 end
  else
    if not current then return 0 end
    local decoded = cjson.decode(current)
    if decoded.revision ~= expected then return 0 end
  end
end
for i = 1, count do
  local key = KEYS[i]
  local replacement = ARGV[(i-1)*3+3]
  local indexes = cjson.decode(ARGV[(i-1)*3+4])
  if replacement == '#delete' then
    redis.call('DEL', key)
    for _, index in ipairs(indexes) do redis.call('ZREM', KEYS[index], key) end
  elseif replacement ~= '' then
    redis.call('SET', key, replacement)
    for _, index in ipairs(indexes) do redis.call('ZADD', KEYS[index], 0, key) end
  end
end
return 1
"#;

const PAGE: &str = r#"
local members = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], '+', 'LIMIT', 0, ARGV[2])
local result = {}
for _, key in ipairs(members) do
  local value = redis.call('GET', key)
  if not value then return redis.error_reply('missing AgentBinding index member') end
  table.insert(result, key)
  table.insert(result, value)
end
return result
"#;

struct ConnectionState {
    generation: u64,
    connection: Option<MultiplexedConnection>,
}

#[derive(Clone)]
pub struct RedisRepository {
    pub(crate) client: redis::Client,
    connection: std::sync::Arc<tokio::sync::Mutex<ConnectionState>>,
    budget: std::sync::Arc<tokio::sync::Semaphore>,
    pool_authority: Option<(String, String)>,
    pub(crate) prefix: String,
    pub(crate) timeout: Duration,
}
impl RedisRepository {
    /// Pool writes are valid only on the externally pinned Redis primary.
    /// Pin rotation is an operator action after the old runtimes are fenced.
    pub async fn pin_pool_authority(&mut self, id: &str, replid: &str) -> Result<()> {
        if [id, replid]
            .iter()
            .any(|v| v.len() != 40 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(Error::Invalid(
                "invalid Redis process or replication identity".into(),
            ));
        }
        for (name, expected) in [
            ("appendonly", "yes"),
            ("appendfsync", "always"),
            ("no-appendfsync-on-rewrite", "no"),
            ("maxmemory-policy", "noeviction"),
        ] {
            let mut cmd = redis::cmd("CONFIG");
            cmd.arg("GET").arg(name);
            let config: Vec<String> = self.execute(cmd, false).await?;
            if config.get(1).map(String::as_str) != Some(expected) {
                return Err(Error::Invalid(format!(
                    "shared admission requires Redis {name} {expected}"
                )));
            }
        }
        self.pool_authority = Some((id.to_ascii_lowercase(), replid.to_ascii_lowercase()));
        Ok(())
    }
    pub async fn connect(url: &str, namespace: &str, timeout: Duration) -> Result<Self> {
        Self::connect_with_budget(url, namespace, timeout, 64).await
    }
    pub async fn connect_with_budget(
        url: &str,
        namespace: &str,
        timeout: Duration,
        inflight: usize,
    ) -> Result<Self> {
        let repository = Self::lazy(url, namespace, timeout, inflight)?;
        repository.check_schema().await?;
        Ok(repository)
    }
    /// Discovery uses a separate lazy connection without touching product schema or metadata.
    pub(crate) fn lazy(
        url: &str,
        namespace: &str,
        timeout: Duration,
        inflight: usize,
    ) -> Result<Self> {
        if namespace.is_empty()
            || namespace.len() > 128
            || timeout.is_zero()
            || !(1..=adx_agent_core::limits::REDIS_MAX_INFLIGHT).contains(&inflight)
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(Error::Invalid(
                "invalid namespace, timeout or Redis concurrency budget".into(),
            ));
        }
        let client = redis_client(url)
            .map_err(|error| Error::Invalid(format!("invalid Redis URL: {error}")))?;
        Ok(Self {
            pool_authority: None,
            client,
            connection: std::sync::Arc::new(tokio::sync::Mutex::new(ConnectionState {
                generation: 0,
                connection: None,
            })),
            budget: std::sync::Arc::new(tokio::sync::Semaphore::new(inflight)),
            prefix: format!("adx:v2:{namespace}:"),
            timeout,
        })
    }
    async fn check_schema(&self) -> Result<()> {
        const SCHEMA: &str = "binding-numbered-versions-v3";
        let key = format!("{}schema", self.prefix);
        let mut set = redis::cmd("SET");
        set.arg(&key).arg(SCHEMA).arg("NX");
        let _: Option<String> = self.execute(set, true).await?;
        let mut get = redis::cmd("GET");
        get.arg(key);
        let current: Option<String> = self.execute(get, false).await?;
        if current.as_deref() != Some(SCHEMA) {
            return Err(Error::Invalid(
                "Agent state schema initialization conflict".into(),
            ));
        }
        Ok(())
    }
    fn key(&self, key: &Key) -> String {
        format!("{}{}", self.prefix, key.as_str())
    }

    /// Reconnect for a subsequent call, but NEVER replay a command whose result is unknown.
    pub(crate) async fn execute<T: redis::FromRedisValue>(
        &self,
        command: redis::Cmd,
        write: bool,
    ) -> Result<T> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let _permit = tokio::time::timeout_at(deadline, self.budget.acquire())
            .await
            .map_err(|_| Error::Unavailable("Redis admission timed out".into()))?
            .map_err(|_| Error::Unavailable("Redis admission closed".into()))?;
        let (generation, mut connection) = tokio::time::timeout_at(deadline, async {
            let mut state = self.connection.lock().await;
            if state.connection.is_none() {
                let connection = self
                    .client
                    .get_multiplexed_async_connection()
                    .await
                    .map_err(|_| Error::Unavailable("Redis reconnect failed".into()))?;
                state.generation = state.generation.wrapping_add(1);
                state.connection = Some(connection);
            }
            Ok::<_, Error>((
                state.generation,
                state.connection.as_ref().expect("connected").clone(),
            ))
        })
        .await
        .map_err(|_| Error::Unavailable("Redis reconnect timed out".into()))??;
        let result =
            tokio::time::timeout_at(deadline, command.query_async::<T>(&mut connection)).await;
        match result {
            Ok(Ok(value)) => Ok(value),
            _ => {
                let mut state = self.connection.lock().await;
                if state.generation == generation {
                    state.connection = None;
                }
                if write {
                    Err(Error::OutcomeUnknown(
                        "Redis write outcome unknown; read original identities before retry".into(),
                    ))
                } else {
                    Err(Error::Unavailable("Redis read failed or timed out".into()))
                }
            }
        }
    }
}

impl RedisRepository {
    /// Dedicated pub/sub connection for membership-change notifications.
    /// Separate from the multiplexed command connection so subscriptions do
    /// not block command traffic.
    pub async fn pubsub(&self) -> Result<redis::aio::PubSub> {
        self.client
            .get_async_pubsub()
            .await
            .map_err(|_| Error::Unavailable("Redis pubsub connect failed".into()))
    }
}

#[async_trait]
impl Repository for RedisRepository {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let mut command = redis::cmd("GET");
        command.arg(self.key(key));
        let result: Option<String> = self.execute(command, false).await?;
        result
            .map(|raw| serde_json::from_str(&raw).map_err(|e| Error::Corrupt(e.to_string())))
            .transpose()
    }
    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        let indexes: Vec<_> = tx
            .checks
            .iter()
            .flat_map(|c| c.key.1.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut command = redis::cmd("EVAL");
        // A weight edit writes only the alias. Its assertion on the existing
        // pool revision ties that write to the pinned Redis authority.
        let guarded = tx.puts.iter().any(|put| pool_record(&put.key))
            || tx.deletes.iter().any(pool_record)
            || tx.checks.iter().any(|check| {
                check.expected.is_some() && check.key.as_str().starts_with("service-pool:")
            });
        let script = if guarded {
            let (id, replid) = self.pool_authority.as_ref().ok_or_else(|| {
                Error::Unavailable("shared pool Redis authority is not configured".into())
            })?;
            // The expected run_id is validated as hex when the configuration is loaded.
            format!(
                r#"local s=redis.call('INFO','server')
local r=redis.call('INFO','replication')
if not string.find(s,'run_id:{id}\r\n',1,true) or not string.find(r,'role:master\r\n',1,true) or not string.find(r,'master_replid:{replid}\r\n',1,true) then
    return redis.error_reply('pool authority changed')
end
{CAS}"#
            )
        } else {
            CAS.to_owned()
        };
        command.arg(script).arg(tx.checks.len() + indexes.len());
        for check in &tx.checks {
            command.arg(self.key(&check.key));
        }
        for index in &indexes {
            command.arg(format!("{}{}", self.prefix, index.0));
        }
        command.arg(tx.checks.len());
        for check in &tx.checks {
            command.arg(check.expected.as_ref().map_or("", Revision::as_str));
            match tx.puts.iter().find(|put| put.key == check.key) {
                Some(put) => command.arg(
                    serde_json::to_string(&put.record)
                        .map_err(|e| Error::Invalid(e.to_string()))?,
                ),
                None => command.arg(if tx.deletes.contains(&check.key) {
                    "#delete"
                } else {
                    ""
                }),
            };
            let positions: Vec<_> = check
                .key
                .1
                .iter()
                .filter_map(|index| {
                    indexes
                        .iter()
                        .position(|i| i == index)
                        .map(|i| tx.checks.len() + i + 1)
                })
                .collect();
            command
                .arg(serde_json::to_string(&positions).map_err(|e| Error::Invalid(e.to_string()))?);
        }
        let result: i64 = self.execute(command, true).await?;
        match result {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::OutcomeUnknown(
                "unexpected transaction result".into(),
            )),
        }
    }
    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(PAGE)
            .arg(1)
            .arg(format!("{}{}", self.prefix, index.0))
            .arg(after.map_or_else(|| "-".to_owned(), |v| format!("({}{v}", self.prefix)))
            .arg(limit);
        let values: Vec<String> = self.execute(command, false).await?;
        if !values.len().is_multiple_of(2) {
            return Err(Error::Corrupt("invalid AgentBinding page response".into()));
        }
        values
            .chunks_exact(2)
            .map(|pair| {
                let key = pair[0]
                    .strip_prefix(&self.prefix)
                    .ok_or_else(|| Error::Corrupt("invalid AgentBinding index member".into()))?;
                let record =
                    serde_json::from_str(&pair[1]).map_err(|e| Error::Corrupt(e.to_string()))?;
                Ok((key.to_owned(), record))
            })
            .collect()
    }
}

fn pool_record(key: &Key) -> bool {
    matches!(
        key.as_str().split_once(':').map(|(kind, _)| kind),
        Some(
            "service-pool"
                | "version-owner"
                | "pool-operation"
                | "management-operation"
                | "pool-counter"
                | "queue-request"
                | "assignment"
                | "waiter"
                | "pool-session"
                | "admission"
                | "request-id"
                | "pool-member"
                | "binding-pool"
                | "pool-roster"
                | "scale-window"
                | "harness-admission"
                | "retired-runtime"
        )
    )
}
