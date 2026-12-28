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
-- Each record and index uses two arguments, followed by the time bounds and TTLs.
local tail = 2 * #KEYS
local after = tonumber(ARGV[tail+2])
local before = tonumber(ARGV[tail+3])
local expirations = cjson.decode(ARGV[tail+4])
if after or before then
  local time = redis.call('TIME')
  local now = tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
  if (after and now < after) or (before and now >= before) then return 0 end
end
for i = count + 1, #KEYS do
  local kind = redis.call('TYPE', KEYS[i]).ok
  local op = ARGV[2*count + 2*(i-count)]
  local expected = string.sub(op,1,1) == 'Z' and 'zset' or 'set'
  if kind ~= 'none' and kind ~= expected then return redis.error_reply('ADXINDEXTYPE invalid index type') end
end
for i = 1, count do
  local key = KEYS[i]
  local current = redis.call('GET', key)
  local expected = ARGV[(i-1)*2+2]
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
  local replacement = ARGV[(i-1)*2+3]
  if replacement == '#delete' then
    redis.call('DEL', key)
  elseif replacement ~= '' then
    local expiration = expirations[tostring(i)]
    if expiration then
      redis.call('SET', key, replacement, 'PX', expiration)
    else
      redis.call('SET', key, replacement)
    end
  end
end
for i = count + 1, #KEYS do
  local offset = 2*count + 2*(i-count)
  local op, member = ARGV[offset], ARGV[offset+1]
  if op == 'ZADD' then redis.call(op, KEYS[i], 0, member)
  else redis.call(op, KEYS[i], member) end
end
return 1
"#;

// A nil MGET entry is either missing or the wrong type. Check only
// ambiguous entries, in one bounded round trip, preserving WRONGTYPE.
const CHECK_MISSING: &str = r#"
local result = {}
for i, key in ipairs(KEYS) do
  result[i] = redis.call('GET', key) or false
end
return result
"#;

const PAGE: &str = r#"
local members = redis.call('ZRANGEBYLEX', KEYS[1], ARGV[1], '+', 'LIMIT', 0, ARGV[2])
if #members == 0 then return {} end
local values = redis.call('MGET', unpack(members))
local result = {}
for i, key in ipairs(members) do
  table.insert(result, key)
  table.insert(result, values[i] or false)
end
return result
"#;

type IndexEntry = (Vec<u8>, Option<Vec<u8>>);

// Only names cross the Lua boundary. Fetch the selected bodies together outside the script.
const PROBE: &str = r#"
local remaining = tonumber(ARGV[4])
local result = {}
for i, key in ipairs(KEYS) do
  local start = i == 1 and ARGV[1] or ARGV[2]
  local rows = redis.call('ZRANGEBYLEX',key,start,ARGV[3],'LIMIT',0,remaining)
  for _, member in ipairs(rows) do
    table.insert(result,i-1)
    table.insert(result,member)
  end
  remaining = remaining - #rows
  if remaining == 0 then break end
end
return result
"#;

// A delete or recreation may race the probed names. Check both keys in one snapshot.
const RECHECK: &str = r#"
if not redis.call('ZSCORE', KEYS[1], KEYS[2]) then return false end
local value = redis.call('GET', KEYS[2])
if not value then return redis.error_reply('ADXORPHAN orphan Binding index member') end
return value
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
    scan_connection: std::sync::Arc<tokio::sync::Mutex<ConnectionState>>,
    scan_budget: std::sync::Arc<tokio::sync::Semaphore>,
    pub(crate) prefix: String,
    pub(crate) timeout: Duration,
}
impl RedisRepository {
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
        repository
            .execute::<String>(redis::cmd("PING"), false)
            .await?;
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
            client,
            connection: std::sync::Arc::new(tokio::sync::Mutex::new(ConnectionState {
                generation: 0,
                connection: None,
            })),
            budget: std::sync::Arc::new(tokio::sync::Semaphore::new(inflight)),
            scan_connection: std::sync::Arc::new(tokio::sync::Mutex::new(ConnectionState {
                generation: 0,
                connection: None,
            })),
            scan_budget: std::sync::Arc::new(tokio::sync::Semaphore::new(inflight.clamp(1, 16))),
            prefix: format!("adx:v2:{namespace}:"),
            timeout,
        })
    }
    /// Scans and management lists never queue on the latency-sensitive resolve connection.
    pub fn background(&self) -> Self {
        Self {
            connection: self.scan_connection.clone(),
            budget: self.scan_budget.clone(),
            ..self.clone()
        }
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
                    .get_multiplexed_async_connection_with_config(
                        &redis::AsyncConnectionConfig::new()
                            .set_connection_timeout(Some(self.timeout))
                            .set_response_timeout(Some(self.timeout)),
                    )
                    .await
                    .map_err(|error| {
                        tracing::warn!(
                            endpoint = %self.client.get_connection_info().addr(),
                            kind = ?error.kind(),
                            timeout = error.is_timeout(),
                            refused = error.is_connection_refusal(),
                            "Redis reconnect failed"
                        );
                        Error::Unavailable("Redis reconnect failed".into())
                    })?;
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
            // CAS rejects wrong index types before mutating any record. Other write
            // failures may have side effects and must retain the unknown-outcome path.
            Ok(Err(error)) if error.code() == Some("ADXINDEXTYPE") => {
                Err(Error::Corrupt("invalid index type".into()))
            }
            Ok(Err(error)) if !write && error.code() == Some("ADXORPHAN") => {
                Err(Error::Corrupt("orphan Binding index member".into()))
            }
            Ok(Err(error)) if !write && error.code() == Some("WRONGTYPE") => {
                Err(Error::Corrupt("unexpected Redis key type".into()))
            }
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
    async fn time_ms(&self) -> Result<u64> {
        let (seconds, micros): (u64, u64) = self.execute(redis::cmd("TIME"), false).await?;
        seconds
            .checked_mul(1_000)
            .and_then(|value| value.checked_add(micros / 1_000))
            .ok_or_else(|| Error::Corrupt("Redis clock outside the supported range".into()))
    }
    async fn catalog_keys(
        &self,
        kind: &str,
        parts: &[&str],
        last: Option<&str>,
    ) -> Result<Vec<String>> {
        let prefix = format!("{}{}", self.prefix, Key::prefix(kind, parts)?);
        let suffix = Key::suffix(last)?;
        let pattern = format!("{prefix}*{suffix}");
        let reader = self.background();
        let enumeration = async {
            let mut cursor = 0u64;
            let mut unique = std::collections::BTreeSet::new();
            let mut key_bytes = 0usize;
            loop {
                let mut command = redis::cmd("SCAN");
                command
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .arg("COUNT")
                    .arg(256);
                let (next, keys): (u64, Vec<String>) = reader.execute(command, false).await?;
                for key in keys {
                    if !key.starts_with(&prefix) || !key.ends_with(&suffix) {
                        return Err(Error::Corrupt("catalog key mismatch".into()));
                    }
                    let key = &key[self.prefix.len()..];
                    if unique.insert(key.to_owned()) {
                        key_bytes = key_bytes.saturating_add(key.len());
                    }
                    if unique.len() > 100_000 || key_bytes > 32 * 1024 * 1024 {
                        return Err(Error::Invalid("catalog too large, narrow the query".into()));
                    }
                }
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
            Ok(unique.into_iter().collect())
        };
        // Each command still uses the configured connection timeout.
        tokio::time::timeout(self.timeout.max(Duration::from_secs(10)), enumeration)
            .await
            .map_err(|_| Error::Unavailable("catalog enumeration timed out".into()))?
    }
    async fn catalog_records(&self, keys: &[String]) -> Result<Vec<(String, Record)>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        if keys.len() > adx_agent_core::limits::BINDING_PAGE_SIZE {
            return Err(Error::Invalid("catalog batch too large".into()));
        }
        let reader = self.background();
        let batch: Vec<_> = keys
            .iter()
            .map(|key| format!("{}{key}", self.prefix))
            .collect();
        let mut records = Vec::with_capacity(batch.len());
        let mut command = redis::cmd("MGET");
        command.arg(&batch);
        let mut values: Vec<Option<Vec<u8>>> = reader.execute(command, false).await?;
        if values.len() != batch.len() {
            return Err(Error::Corrupt("invalid catalog read length".into()));
        }
        let missing: Vec<_> = values
            .iter()
            .enumerate()
            .filter_map(|(i, v)| v.is_none().then_some(i))
            .collect();
        if !missing.is_empty() {
            let mut check = redis::cmd("EVAL");
            check.arg(CHECK_MISSING).arg(missing.len());
            for &i in &missing {
                check.arg(&batch[i]);
            }
            let replacements: Vec<Option<Vec<u8>>> = reader.execute(check, false).await?;
            if replacements.len() != missing.len() {
                return Err(Error::Corrupt("invalid catalog recheck length".into()));
            }
            for (i, value) in missing.into_iter().zip(replacements) {
                values[i] = value;
            }
        }
        for (key, raw) in batch.iter().zip(values) {
            let Some(raw) = raw else { continue };
            let value = adx_agent_core::compat::from_slice(&raw)
                .map_err(|e| Error::Corrupt(e.to_string()))?;
            records.push((key[self.prefix.len()..].to_owned(), value));
        }

        Ok(records)
    }
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let mut command = redis::cmd("GET");
        command.arg(self.key(key));
        let result: Option<Vec<u8>> = self.execute(command, false).await?;
        result
            .map(|raw| {
                adx_agent_core::compat::from_slice(&raw).map_err(|e| Error::Corrupt(e.to_string()))
            })
            .transpose()
    }
    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        let mut command = redis::cmd("EVAL");
        command.arg(CAS).arg(tx.checks.len() + tx.indexes.len());
        for check in &tx.checks {
            command.arg(self.key(&check.key));
        }
        for edit in &tx.indexes {
            command.arg(format!("{}{}", self.prefix, edit.index.0));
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
        }
        for edit in &tx.indexes {
            let op = match (edit.ordered, edit.add) {
                (true, true) => "ZADD",
                (true, false) => "ZREM",
                (false, true) => "SADD",
                (false, false) => "SREM",
            };
            command.arg(op);
            if edit.ordered {
                command.arg(format!("{}{}", self.prefix, edit.member));
            } else {
                command.arg(&edit.member);
            }
        }
        command
            .arg(
                tx.not_before_unix_ms
                    .map(|value| value.to_string())
                    .unwrap_or_default(),
            )
            .arg(
                tx.before_unix_ms
                    .map(|value| value.to_string())
                    .unwrap_or_default(),
            );
        let expirations: std::collections::BTreeMap<_, _> = tx
            .checks
            .iter()
            .enumerate()
            .filter_map(|(index, check)| {
                let ttl = tx.expirations.get(&check.key)?;
                Some(((index + 1).to_string(), ttl.to_string()))
            })
            .collect();
        command.arg(
            serde_json::to_string(&expirations)
                .map_err(|error| Error::Invalid(error.to_string()))?,
        );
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
        let after = after.map(|key| {
            self.prefix
                .as_bytes()
                .iter()
                .chain(key.as_bytes())
                .copied()
                .collect::<Vec<_>>()
        });
        self.index_entries(index, after.as_deref(), limit)
            .await?
            .into_iter()
            .map(|(key, value)| self.decode_index_entry(&key, value))
            .collect()
    }
    async fn scan_index_page(
        &self,
        index: &Index,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<IndexScanPage> {
        let entries = self.background().index_entries(index, after, limit).await?;
        let next = if entries.len() == limit {
            entries.last().map(|(key, _)| key.clone())
        } else {
            None
        };
        let records = entries
            .into_iter()
            .filter_map(|(key, value)| match self.decode_index_entry(&key, value) {
                Ok(record) => Some(record),
                Err(_) => {
                    tracing::warn!(index = %index.0, "Skipping corrupt Redis index member or record");
                    None
                }
            })
            .collect();
        Ok(IndexScanPage { records, next })
    }
    async fn binding_page(
        &self,
        range: &BindingRange,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(usize, String, Record)>> {
        let reader = self.background();
        let mut out = Vec::new();
        let mut shard = range.shards.start;
        let mut cursor = after.map(|key| key.as_bytes().to_vec());
        while shard < range.shards.end && out.len() < limit {
            let names = reader
                .binding_members(range, &mut shard, &mut cursor, limit - out.len())
                .await?;
            if names.is_empty() {
                break;
            }
            if names.len() + out.len() == limit {
                if let Some((n, full)) = names.last() {
                    shard = *n;
                    cursor = Some(full[self.prefix.len()..].to_vec());
                }
            }
            let values = reader.binding_values(&names).await?;
            for ((n, full), value) in names.into_iter().zip(values) {
                let full = String::from_utf8(full)
                    .map_err(|_| Error::Corrupt("Binding index member is not UTF-8".into()))?;
                if let Some(record) = reader.binding_record(n, &full, value).await? {
                    out.push((n, full[self.prefix.len()..].to_owned(), record));
                }
            }
        }
        Ok(out)
    }
}

/// A recovery scan may advance even if some or all records in the page are invalid.
pub struct BindingScanPage {
    pub records: Vec<(String, Result<adx_agent_core::AgentBinding>)>,
    /// Last raw index member with the repository namespace stripped.
    pub next: Option<Vec<u8>>,
}

impl RedisRepository {
    async fn index_entries(
        &self,
        index: &Index,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<IndexEntry>> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(PAGE)
            .arg(1)
            .arg(format!("{}{}", self.prefix, index.0));
        command
            .arg(after.map_or_else(|| b"-".to_vec(), |key| [b"(", key].concat()))
            .arg(limit);
        self.execute(command, false).await
    }

    fn decode_index_entry(&self, key: &[u8], value: Option<Vec<u8>>) -> Result<(String, Record)> {
        let key = key
            .strip_prefix(self.prefix.as_bytes())
            .and_then(|key| std::str::from_utf8(key).ok())
            .filter(|key| !key.is_empty())
            .ok_or_else(|| Error::Corrupt("invalid Redis index member".into()))?;
        let value =
            value.ok_or_else(|| Error::Corrupt("missing or invalid Redis index record".into()))?;
        let record = adx_agent_core::compat::from_slice(&value)
            .map_err(|_| Error::Corrupt("invalid Redis index record JSON".into()))?;
        Ok((key.into(), record))
    }

    async fn binding_members(
        &self,
        range: &BindingRange,
        shard: &mut usize,
        cursor: &mut Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<(usize, Vec<u8>)>> {
        let mut names = Vec::new();
        while *shard < range.shards.end && names.len() < limit {
            let last = (*shard + 32).min(range.shards.end);
            let mut command = redis::cmd("EVAL");
            command.arg(PROBE).arg(last - *shard);
            for n in *shard..last {
                command.arg(format!("{}{}", self.prefix, Index::shard(n).0));
            }
            let start = format!("[{}{}", self.prefix, range.start);
            command
                .arg(cursor.take().map_or_else(
                    || start.as_bytes().to_vec(),
                    |key| {
                        let mut bound = format!("({}", self.prefix).into_bytes();
                        bound.extend(key);
                        bound
                    },
                ))
                .arg(start)
                .arg(format!("({}{}", self.prefix, range.end))
                .arg(limit - names.len());
            let keys: Vec<(usize, Vec<u8>)> = self.execute(command, false).await?;
            for (offset, full) in keys {
                let key = full
                    .strip_prefix(self.prefix.as_bytes())
                    .ok_or_else(|| Error::Corrupt("index namespace mismatch".into()))?;
                if key < range.start.as_bytes()
                    || key >= range.end.as_bytes()
                    || offset >= last - *shard
                {
                    return Err(Error::Corrupt("invalid Binding range member".into()));
                }
                names.push((*shard + offset, full));
            }
            *shard = last;
        }
        Ok(names)
    }

    async fn binding_values(&self, names: &[(usize, Vec<u8>)]) -> Result<Vec<Option<Vec<u8>>>> {
        let mut cmd = redis::cmd("MGET");
        for (_, full) in names {
            cmd.arg(full);
        }
        self.execute(cmd, false).await
    }

    async fn binding_record(
        &self,
        shard: usize,
        full: &str,
        raw: Option<Vec<u8>>,
    ) -> Result<Option<Record>> {
        let raw = match raw {
            Some(raw) => raw,
            None => {
                let mut cmd = redis::cmd("EVAL");
                cmd.arg(RECHECK)
                    .arg(2)
                    .arg(format!("{}{}", self.prefix, Index::shard(shard).0))
                    .arg(full);
                let Some(raw) = self.execute::<Option<Vec<u8>>>(cmd, false).await? else {
                    return Ok(None);
                };
                raw
            }
        };
        adx_agent_core::compat::from_slice(&raw)
            .map(Some)
            .map_err(|_| Error::Corrupt("invalid Binding record JSON".into()))
    }

    pub async fn scan_bindings(
        &self,
        shard: usize,
        bounds: Option<(String, String)>,
        after: Option<&[u8]>,
    ) -> Result<BindingScanPage> {
        if shard >= adx_agent_core::alias::SHARDS {
            return Err(Error::Invalid("invalid shard".into()));
        }
        let range = BindingRange::new(
            shard..shard + 1,
            bounds.unwrap_or_else(|| ("binding:".into(), "binding;".into())),
        )?;
        let reader = self.background();
        let mut start = shard;
        let mut cursor = after.map(<[u8]>::to_vec);
        let names = reader
            .binding_members(&range, &mut start, &mut cursor, 128)
            .await?;
        let next = if names.len() == 128 {
            names
                .last()
                .map(|(_, full)| full[self.prefix.len()..].to_vec())
        } else {
            None
        };
        let mut records = Vec::with_capacity(names.len());
        if !names.is_empty() {
            let values = reader.binding_values(&names).await?;
            for ((n, full), value) in names.into_iter().zip(values) {
                let Ok(full) = String::from_utf8(full) else {
                    records.push((
                        format!("binding-index:{n}"),
                        Err(Error::Corrupt("Binding index member is not UTF-8".into())),
                    ));
                    continue;
                };
                let key = full[self.prefix.len()..].to_owned();
                let decoded = match reader.binding_record(n, &full, value).await {
                    Ok(None) => continue,
                    Ok(Some(record)) => {
                        record
                            .decode()
                            .and_then(|binding: adx_agent_core::AgentBinding| {
                                if state::binding_key(&binding.scope)?.as_str() != key {
                                    return Err(Error::Corrupt("Binding scope mismatch".into()));
                                }
                                Ok(binding)
                            })
                    }
                    Err(err @ Error::Corrupt(_)) => Err(err),
                    Err(err) => return Err(err),
                };
                records.push((key, decoded));
            }
        }
        Ok(BindingScanPage { records, next })
    }
    pub async fn scan_bucket(
        &self,
        config: &adx_agent_core::alias::AliasConfig,
        bucket: usize,
        cursor: u64,
    ) -> Result<(u64, Vec<Vec<u8>>)> {
        if bucket >= adx_agent_core::alias::BUCKETS {
            return Err(Error::Invalid("invalid bucket".into()));
        }
        let index = Index::bucket(&config.tenant, &config.template, &config.alias, bucket);
        let mut cmd = redis::cmd("SSCAN");
        cmd.arg(format!("{}{}", self.prefix, index.0))
            .arg(cursor)
            .arg("COUNT")
            .arg(128);
        self.background().execute(cmd, false).await
    }
}
