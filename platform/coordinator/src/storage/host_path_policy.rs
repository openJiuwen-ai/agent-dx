//! Denied host path policy storage. The Coordinator is the single authority: an
//! API Server only forwards administrator calls and caches published frames, so
//! every mutation here is fenced by the primary's epoch and atomically bumps the
//! one revision that all readers share.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

/// Entries are bounded because every change is published as one complete frame.
pub const DENIED_HOST_PATH_LIMIT: usize = 4096;
const POLICY_SUFFIX: &str = ":host-path-policy:v1";
const ENTRY_PREFIX: &str = "entry:";
/// Creation time lives in its own field, set once with HSETNX, so an overwrite
/// keeps the moment the path first became denied without decoding the entry in
/// Lua (`storage.rs` keeps Lua on opaque bytes and atomic writes only).
const CREATED_PREFIX: &str = "created:";
const REVISION_FIELD: &str = "revision";
const COUNT_FIELD: &str = "count";
/// Canonical absolute paths are bounded by mount validation; the bound here keeps
/// one entry far below the size of a Redis value.
const MAX_PATH_BYTES: usize = 4096;
const MAX_TEXT_BYTES: usize = 256;
/// Lua compares counters as doubles; beyond this point they stop being exact, so
/// a policy that reached it is reported as corrupt instead of silently drifting.
const EXACT_DOUBLE_LIMIT: u64 = 1 << 53;

/// A fenced write must not create an entry: subscribers already replaced their
/// cache with the new primary's state, so a late write would be invisible to them.
const ADD: &str = r#"
if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return {-1, '', ''} end
local revision = tonumber(redis.call('HGET', KEYS[2], 'revision') or '0')
local count = tonumber(redis.call('HGET', KEYS[2], 'count') or '0')
if not revision or not count or revision >= tonumber(ARGV[5]) or count >= tonumber(ARGV[5]) then return {-3, '', ''} end
local created = 1
if redis.call('HEXISTS', KEYS[2], ARGV[2]) == 1 then
  created = 0
else
  if count >= tonumber(ARGV[6]) then return {-2, '', ''} end
  count = count + 1
  redis.call('HSET', KEYS[2], 'count', tostring(count))
end
redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
redis.call('HSETNX', KEYS[2], ARGV[4], ARGV[7])
revision = revision + 1
redis.call('HSET', KEYS[2], 'revision', tostring(revision))
return {created, tostring(revision), redis.call('HGET', KEYS[2], ARGV[4])}
"#;
/// Removing an absent path is a no-op, so it must not bump the revision either:
/// otherwise a retried delete would wake every subscriber without new state.
const REMOVE: &str = r#"
if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return {-1, ''} end
local revision = tonumber(redis.call('HGET', KEYS[2], 'revision') or '0')
if not revision or revision >= tonumber(ARGV[4]) then return {-3, ''} end
if redis.call('HEXISTS', KEYS[2], ARGV[2]) == 0 then return {0, tostring(revision)} end
redis.call('HDEL', KEYS[2], ARGV[2])
redis.call('HDEL', KEYS[2], ARGV[3])
local count = tonumber(redis.call('HGET', KEYS[2], 'count') or '0')
if not count then return {-3, ''} end
if count > 0 then redis.call('HSET', KEYS[2], 'count', tostring(count - 1)) end
revision = revision + 1
redis.call('HSET', KEYS[2], 'revision', tostring(revision))
return {1, tostring(revision)}
"#;

/// One denied host path. `path` denies itself and every component-level
/// descendant at create admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeniedHostPath {
    pub path: String,
    pub reason: String,
    pub comment: String,
    pub created_at_unix_millis: u64,
}

/// Administrator input for one entry. The creation time is assigned by the
/// Coordinator, so a caller cannot backdate an entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeniedHostPathInput {
    pub path: String,
    pub reason: String,
    pub comment: String,
}

/// The mutable part of one entry. Splitting it from the creation time is what
/// lets Lua overwrite an entry without reading the stored value.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEntry {
    reason: String,
    comment: String,
}

impl DeniedHostPathInput {
    /// Defensive re-validation of the authoritative API Server checks: a stored
    /// entry must be a path a mount could match, and one whose prefix comparison
    /// cannot be mistaken for a wildcard.
    pub fn validate(&self) -> Result<()> {
        validate_path(&self.path)?;
        validate_text(&self.reason)?;
        validate_text(&self.comment)
    }
}

fn corrupt() -> Error {
    Error::Unavailable("corrupt host path policy".into())
}

fn validate_path(path: &str) -> Result<()> {
    let components_valid = path
        .split('/')
        .skip(1)
        .all(|component| !component.is_empty() && component != "." && component != "..");
    if !path.starts_with('/')
        || path.len() > MAX_PATH_BYTES
        || path.chars().any(char::is_control)
        || path.contains('*')
        || !components_valid
    {
        return Err(Error::Invalid("invalid denied host path".into()));
    }
    Ok(())
}

fn validate_text(value: &str) -> Result<()> {
    if value.len() > MAX_TEXT_BYTES {
        return Err(Error::Invalid("denied host path text is too long".into()));
    }
    Ok(())
}

fn decimal(fields: &BTreeMap<String, String>, name: &str) -> Result<u64> {
    match fields.get(name) {
        None => Ok(0),
        Some(value) => value.parse().map_err(|_| corrupt()),
    }
}

impl Session {
    fn host_path_policy_key(&self) -> String {
        format!("{}{POLICY_SUFFIX}", self.store.key)
    }

    /// Read the complete policy. The revision, the entries and their creation
    /// times come from one HGETALL, so a frame built from them is one consistent
    /// snapshot.
    pub async fn denied_host_paths(&self) -> Result<(u64, Vec<DeniedHostPath>)> {
        let mut command = redis::cmd("HGETALL");
        command.arg(self.host_path_policy_key());
        let stored: BTreeMap<String, String> = self.store.query(command).await?;
        let mut entries = BTreeMap::new();
        let mut created = BTreeMap::new();
        for (field, value) in &stored {
            if field == REVISION_FIELD || field == COUNT_FIELD {
                continue;
            }
            if let Some(path) = field.strip_prefix(ENTRY_PREFIX) {
                let entry: StoredEntry = serde_json::from_str(value).map_err(|_| corrupt())?;
                validate_path(path).map_err(|_| corrupt())?;
                validate_text(&entry.reason).map_err(|_| corrupt())?;
                validate_text(&entry.comment).map_err(|_| corrupt())?;
                entries.insert(path.to_owned(), entry);
            } else if let Some(path) = field.strip_prefix(CREATED_PREFIX) {
                created.insert(path.to_owned(), value.parse().map_err(|_| corrupt())?);
            } else {
                return Err(corrupt());
            }
        }
        // An entry without its creation time is a half-written policy; refusing it
        // keeps the published frame from advertising an invented timestamp.
        if entries.len() != created.len() {
            return Err(corrupt());
        }
        let entries = entries
            .into_iter()
            .map(|(path, entry)| {
                created.get(&path).map(|created_at| DeniedHostPath {
                    path,
                    reason: entry.reason,
                    comment: entry.comment,
                    created_at_unix_millis: *created_at,
                })
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(corrupt)?;
        Ok((decimal(&stored, REVISION_FIELD)?, entries))
    }

    /// Insert or overwrite one entry atomically. Returns the stored entry, the
    /// revision that now covers it, and whether the path was newly denied.
    pub async fn add_denied_host_path(
        &self,
        input: DeniedHostPathInput,
    ) -> Result<(DeniedHostPath, u64, bool)> {
        input.validate()?;
        // The Coordinator clock is the only clock every API Server agrees on, so
        // creation times stay comparable across administrators.
        let created_at_unix_millis = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Unavailable("clock unavailable".into()))?
                .as_millis(),
        )
        .map_err(|_| Error::Unavailable("clock unavailable".into()))?;
        let stored = StoredEntry {
            reason: input.reason,
            comment: input.comment,
        };
        let mut command = redis::cmd("EVAL");
        command
            .arg(ADD)
            .arg(2)
            .arg(&self.store.key)
            .arg(self.host_path_policy_key())
            .arg(self.epoch.to_string())
            .arg(format!("{ENTRY_PREFIX}{}", input.path))
            .arg(encode(&stored)?)
            .arg(format!("{CREATED_PREFIX}{}", input.path))
            .arg(EXACT_DOUBLE_LIMIT.to_string())
            .arg(DENIED_HOST_PATH_LIMIT.to_string())
            .arg(created_at_unix_millis.to_string());
        let (outcome, revision, created_at): (i64, String, String) =
            self.store.query(command).await?;
        match outcome {
            -1 => Err(Error::Unavailable(
                "host path policy is fenced by another Coordinator epoch".into(),
            )),
            -2 => Err(Error::Conflict),
            -3 => Err(corrupt()),
            created => Ok((
                DeniedHostPath {
                    path: input.path,
                    reason: stored.reason,
                    comment: stored.comment,
                    created_at_unix_millis: created_at.parse().map_err(|_| corrupt())?,
                },
                revision.parse().map_err(|_| corrupt())?,
                created == 1,
            )),
        }
    }

    /// Remove one entry atomically. Removing an absent path succeeds without
    /// bumping the revision, so retries are free of side effects.
    pub async fn remove_denied_host_path(&self, path: &str) -> Result<(u64, bool)> {
        validate_path(path)?;
        let mut command = redis::cmd("EVAL");
        command
            .arg(REMOVE)
            .arg(2)
            .arg(&self.store.key)
            .arg(self.host_path_policy_key())
            .arg(self.epoch.to_string())
            .arg(format!("{ENTRY_PREFIX}{path}"))
            .arg(format!("{CREATED_PREFIX}{path}"))
            .arg(EXACT_DOUBLE_LIMIT.to_string());
        let (outcome, revision): (i64, String) = self.store.query(command).await?;
        match outcome {
            -1 => Err(Error::Unavailable(
                "host path policy is fenced by another Coordinator epoch".into(),
            )),
            -3 => Err(corrupt()),
            removed => Ok((revision.parse().map_err(|_| corrupt())?, removed == 1)),
        }
    }
}
