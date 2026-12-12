//! Fixed-dimension cumulative summary maintained in the lifecycle object CAS.
//! Reconciliation copies bounded pages while writers mirror changed records,
//! then sums the frozen copy and includes increments committed during summing.
use super::observability::BusinessCounters;
use super::*;

// A cancelled/failed auditor must not retain ownership or temporary records.
// Only auditor progress renews this lease; writers inherit its remaining TTL.
const AUDIT_LEASE_MILLIS: u64 = 60_000;

#[cfg(test)]
mod tests;

// Decimal strings preserve full u64 precision, unlike Lua numbers or HINCRBY.
// The record copy, delta buffer and ownership are temporary computation state;
// suppress their AOF/replication traffic and restore REPL_ALL before durable
// object/summary writes. The pending copy stays durable because INSTALL renames
// it into the authoritative pending index. RDB may still capture temporary keys,
// so Redis process identity also fences restart. See redis.set_repl in Redis Lua API.
pub(super) const APPLY: &str = r#"
local function decimal_add(a,b)
  local carry=0; local out=''; local i=#a; local j=#b
  while i>0 or j>0 or carry>0 do
    local x=i>0 and tonumber(string.sub(a,i,i)) or 0
    local y=j>0 and tonumber(string.sub(b,j,j)) or 0
    local n=x+y+carry; out=tostring(n%10)..out; carry=math.floor(n/10); i=i-1; j=j-1
  end
  if #out>20 or (#out==20 and out>'18446744073709551615') then return nil end
  return out
end
local function business_add(key,deltas)
  local writes={}
  for _,delta in ipairs(deltas) do
    local next=decimal_add(redis.call('HGET',key,delta[1]) or '0',delta[2])
    if not next then return false end
    table.insert(writes,{delta[1],next})
  end
  for _,value in ipairs(writes) do redis.call('HSET',key,value[1],value[2]) end
  return true
end
local function business_audit(key)
  local marker=key..':audit'
  local owner=redis.call('HGET',marker,'id')
  if not owner then return nil end
  local ttl=redis.call('PTTL',marker)
  if ttl<=0 then return nil end
  local prefix=marker..':'..owner
  return {phase=redis.call('HGET',marker,'phase'),ttl=ttl,records=prefix..':records',pending=prefix..':pending',deltas=prefix..':deltas'}
end
local function business_record(audit,field,value)
  if not audit then return end
  if audit.phase=='copy' then
    redis.set_repl(redis.REPL_NONE)
    if value then redis.call('HSET',audit.records,field,value)
    else redis.call('HDEL',audit.records,field) end
    redis.call('PEXPIRE',audit.records,audit.ttl)
    redis.set_repl(redis.REPL_ALL)
  end
  if string.sub(field,1,16)=='retired-pending:' then
    if value then redis.call('HSET',audit.pending,field,value)
    else redis.call('HDEL',audit.pending,field) end
    redis.call('PEXPIRE',audit.pending,audit.ttl)
  end
end
local function business_apply(key,facts)
  if facts[1]=='' then return end
  local summary=key..':summary'
  if not business_add(summary,facts[7]) then redis.call('HSET',summary,'ready','0') end
  redis.call('HINCRBY',summary,'revision',1)
  local audit=business_audit(key)
  if audit and audit.phase=='sum' and #facts[7]~=0 then
    redis.set_repl(redis.REPL_NONE)
    if not business_add(audit.deltas,facts[7]) then redis.call('HSET',audit.deltas,'overflow','1') end
    redis.call('PEXPIRE',audit.deltas,audit.ttl)
    redis.set_repl(redis.REPL_ALL)
  end
  if facts[4] and facts[4]~='' then
    business_record(audit,facts[1],nil)
    business_record(audit,facts[4],facts[6])
  else
    business_record(audit,facts[1],facts[3])
  end
  if facts[4] and string.sub(facts[4],1,16)=='retired-pending:' then
    redis.call('HSET',key..':pending',facts[4],facts[6])
  end
end
"#;

// All scripts fence the epoch and the unique auditor. No lifecycle writer waits
// for the auditor. Page copies and write mirroring use the same Redis ordering.
// Redis process identity fences cursors across restart; a connection change alone
// does not invalidate a live server's cursor. INFO SERVER is already required by
// the existing transport lease and runs only in auditor scripts.
const BEGIN: &str = r#"
redis.set_repl(redis.REPL_NONE)
if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return {-1,''} end
local server=string.match(redis.call('INFO','SERVER'),'run_id:(%w+)')
if redis.call('HGET',KEYS[4],'epoch')==ARGV[1] and redis.call('HGET',KEYS[4],'server')==server then return {0,''} end
redis.call('HSET',KEYS[4],'id',ARGV[2],'epoch',ARGV[1],'phase','copy','server',server)
redis.call('PEXPIRE',KEYS[4],ARGV[3])
return {1,redis.call('HGET',KEYS[1],'header')}
"#;
const PAGE: &str = r#"
redis.set_repl(redis.REPL_NONE)
if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return {-1,'0',{}} end
if redis.call('HGET',KEYS[4],'id')~=ARGV[2] or redis.call('HGET',KEYS[4],'phase')~=ARGV[4]
  or redis.call('HGET',KEYS[4],'server')~=string.match(redis.call('INFO','SERVER'),'run_id:(%w+)') then return {0,'0',{}} end
local source=ARGV[4]=='copy' and KEYS[2] or KEYS[5]
local page=redis.call('HSCAN',source,ARGV[5],'COUNT',512)
local values={}
if ARGV[4]=='copy' then
  for i=1,#page[2],2 do
    redis.call('HSET',KEYS[5],page[2][i],page[2][i+1])
    if string.sub(page[2][i],1,16)=='retired-pending:' then
      redis.set_repl(redis.REPL_ALL)
      redis.call('HSET',KEYS[6],page[2][i],page[2][i+1])
      redis.set_repl(redis.REPL_NONE)
    end
  end
else values=page[2] end
for i=4,7 do if i~=6 then redis.call('PEXPIRE',KEYS[i],ARGV[3]) end end
redis.set_repl(redis.REPL_ALL)
redis.call('PEXPIRE',KEYS[6],ARGV[3])
return {1,page[1],values}
"#;
const FREEZE: &str = r#"
redis.set_repl(redis.REPL_NONE)
if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return -1 end
if redis.call('HGET',KEYS[4],'id')~=ARGV[2] or redis.call('HGET',KEYS[4],'phase')~='copy'
  or redis.call('HGET',KEYS[4],'server')~=string.match(redis.call('INFO','SERVER'),'run_id:(%w+)') then return 0 end
redis.call('HSET',KEYS[4],'phase','sum')
for i=4,7 do if i~=6 then redis.call('PEXPIRE',KEYS[i],ARGV[3]) end end
redis.set_repl(redis.REPL_ALL)
redis.call('PEXPIRE',KEYS[6],ARGV[3])
return 1
"#;
const INSTALL: &str = r#"
if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return {-1,{}} end
if redis.call('HGET',KEYS[4],'id')~=ARGV[2] or redis.call('HGET',KEYS[4],'phase')~='sum'
  or redis.call('HGET',KEYS[4],'server')~=string.match(redis.call('INFO','SERVER'),'run_id:(%w+)') then return {-3,{}} end
if ARGV[6]~='' and redis.call('HGET',KEYS[1],'header')~=ARGV[6] then return {0,{}} end
if redis.call('HGET',KEYS[7],'overflow')=='1' then return {-2,{}} end
local values={}
for i,value in ipairs(cjson.decode(ARGV[4])) do
  local next=decimal_add(value,redis.call('HGET',KEYS[7],tostring(i-1)) or '0')
  if not next then return {-2,{}} end
  values[i]=next
end
for i,value in ipairs(values) do redis.call('HSET',KEYS[3],tostring(i-1),value) end
redis.call('HSET',KEYS[3],'ready','1','started',ARGV[5],'epoch',ARGV[1])
redis.call('HSETNX',KEYS[3],'revision','0')
if ARGV[6]~='' then redis.call('HSET',KEYS[1],'header',ARGV[7]) end
-- The pending copy stays live during summing; its rename includes every move.
redis.call('UNLINK',KEYS[8])
if redis.call('EXISTS',KEYS[6])==1 then
  redis.call('RENAME',KEYS[6],KEYS[8]); redis.call('PERSIST',KEYS[8])
end
redis.call('UNLINK',KEYS[4],KEYS[5],KEYS[7])
return {1,values}
"#;
const RELEASE: &str = r#"
if redis.call('HGET',KEYS[4],'id')==ARGV[2] then redis.call('UNLINK',KEYS[4]) end
redis.call('UNLINK',KEYS[5],KEYS[6],KEYS[7])
return 1
"#;

struct Audit {
    epoch: u64,
    id: String,
    keys: [String; 8],
}
impl Audit {
    fn new(session: &Session) -> Self {
        let business = format!("{}:business", session.store.key);
        let marker = format!("{business}:audit");
        let id = uuid::Uuid::new_v4().to_string();
        let prefix = format!("{marker}:{id}");
        Self {
            epoch: session.epoch,
            id,
            keys: [
                session.store.key.clone(),
                business.clone(),
                format!("{business}:summary"),
                marker,
                format!("{prefix}:records"),
                format!("{prefix}:pending"),
                format!("{prefix}:deltas"),
                format!("{business}:pending"),
            ],
        }
    }
    fn command(&self, script: &str) -> redis::Cmd {
        let mut command = redis::cmd("EVAL");
        command
            .arg(script)
            .arg(self.keys.len())
            .arg(&self.keys)
            .arg(self.epoch.to_string())
            .arg(&self.id)
            .arg(AUDIT_LEASE_MILLIS);
        command
    }
    fn check(status: i8) -> Result<()> {
        match status {
            1 => Ok(()),
            -1 => Err(Error::Conflict),
            _ => Err(Error::Unavailable(
                "business reconciliation ownership expired".into(),
            )),
        }
    }
    async fn page(
        &self,
        session: &Session,
        phase: &str,
        cursor: u64,
    ) -> Result<(u64, BTreeMap<String, String>)> {
        let mut command = self.command(PAGE);
        command.arg(phase).arg(cursor);
        let (status, next, page): (i8, u64, BTreeMap<String, String>) =
            session.store.query(command).await?;
        Self::check(status)?;
        Ok((next, page))
    }
}
impl BusinessCounters {
    pub(super) fn scalars(&self) -> impl Iterator<Item = u64> + '_ {
        self.creations
            .iter()
            .chain(self.interruptions.iter().flatten())
            .chain(std::iter::once(&self.worker_incidents))
            .chain(&self.recoveries)
            .copied()
    }
    fn from_scalars(values: Vec<u64>, started: u64) -> Result<Self> {
        let mut result = Self::default();
        let expected = result.scalars().count();
        if values.len() != expected {
            return Err(Error::Unavailable("incomplete business summary".into()));
        }
        let mut values = values.into_iter();
        for slot in result
            .creations
            .iter_mut()
            .chain(result.interruptions.iter_mut().flatten())
            .chain(std::iter::once(&mut result.worker_incidents))
            .chain(result.recoveries.iter_mut())
        {
            *slot = values.next().ok_or(Error::Conflict)?;
        }
        result.started_at_unix_millis = started;
        Ok(result)
    }
}

impl Session {
    /// Check the existing write revision before starting a periodic copy.
    /// Remember the pre-copy revision so a concurrent write cannot be skipped.
    pub(crate) async fn audit_business_changes(&self, last: &mut Option<u64>) -> Result<bool> {
        let mut cmd = redis::cmd("HGET");
        cmd.arg(format!("{}:business:summary", self.store.key))
            .arg("revision");
        let revision = self
            .store
            .query::<Option<String>>(cmd)
            .await?
            .and_then(|v| v.parse().ok());
        if revision.is_some() && revision == *last {
            return Ok(false);
        }
        self.reconcile_business_counters().await?;
        // INSTALL initializes a missing revision to zero. A racing first
        // increment remains visible to the following check.
        *last = Some(revision.unwrap_or_default());
        Ok(true)
    }

    /// Copy and sum each business hash once, with concurrent changes included.
    /// Another live auditor returns Unavailable; an obsolete epoch returns Conflict.
    pub async fn reconcile_business_counters(&self) -> Result<BusinessCounters> {
        let audit = Audit::new(self);
        let (status, header): (i8, String) = self.store.query(audit.command(BEGIN)).await?;
        if status == 0 {
            return Err(Error::Unavailable(
                "business reconciliation already running".into(),
            ));
        }
        Audit::check(status)?;
        let result = match self.header(&Some(header)) {
            Ok(header) => self.reconcile_business_copy(&audit, header).await,
            Err(error) => Err(error),
        };
        // The lease also recovers cancellation or a failed cleanup connection.
        let _ = self.store.query::<u8>(audit.command(RELEASE)).await;
        result
    }

    async fn reconcile_business_copy(
        &self,
        audit: &Audit,
        header: Header,
    ) -> Result<BusinessCounters> {
        let mut cursor = 0;
        loop {
            cursor = audit.page(self, "copy", cursor).await?.0;
            if cursor == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        Audit::check(self.store.query(audit.command(FREEZE)).await?)?;
        self.sum_business_copy(audit, header).await
    }

    async fn sum_business_copy(&self, audit: &Audit, header: Header) -> Result<BusinessCounters> {
        let mut cursor = 0;
        let mut fields = BTreeMap::new();
        loop {
            let (next, page) = audit.page(self, "sum", cursor).await?;
            fields.extend(page); // Deduplicate HSCAN repeats before exact summation.
            cursor = next;
            if cursor == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let initialize_coverage = header.observability.started_at_unix_millis == 0;
        let mut total = tokio::task::spawn_blocking(move || -> Result<BusinessCounters> {
            let mut total = header.observability;
            for value in fields.into_values() {
                total
                    .add(&decode::<BusinessCounters>(&value)?)
                    .map_err(|_| {
                        Error::Unavailable("business cumulative counters exceed u64".into())
                    })?;
            }
            if total.started_at_unix_millis == 0 {
                total.started_at_unix_millis = adx_core::observation::now_millis()?;
            }
            Ok(total)
        })
        .await
        .map_err(|_| Error::Unavailable("business reconciliation task failed".into()))??;
        let values: Vec<_> = total.scalars().map(|v| v.to_string()).collect();
        // Only first-time coverage initialization needs a header CAS. A racing
        // metadata change retries this small install, never the directory scan.
        for _ in 0..ATTEMPTS {
            let mut expected = String::new();
            let mut next = String::new();
            if initialize_coverage {
                let [encoded] = self.store.fields([HEADER.into()]).await?;
                let mut current = self.header(&encoded)?;
                if current.observability.started_at_unix_millis == 0 {
                    current.observability.started_at_unix_millis = total.started_at_unix_millis;
                    current.advance().map_err(|_| {
                        Error::Unavailable("business coverage revision exhausted".into())
                    })?;
                    expected = encoded.ok_or(Error::Conflict)?;
                    next = encode(&current)?;
                } else {
                    total.started_at_unix_millis = current.observability.started_at_unix_millis;
                }
            }
            let mut install = audit.command(&format!("{APPLY}{INSTALL}"));
            install
                .arg(encode(&values)?)
                .arg(total.started_at_unix_millis.to_string())
                .arg(expected)
                .arg(next);
            let (status, values): (i8, Vec<String>) = self.store.query(install).await?;
            match status {
                1 => {
                    return BusinessCounters::from_scalars(
                        values
                            .into_iter()
                            .map(|value| {
                                value.parse::<u64>().map_err(|_| {
                                    Error::Unavailable("invalid business summary".into())
                                })
                            })
                            .collect::<Result<_>>()?,
                        total.started_at_unix_millis,
                    )
                }
                0 => (),
                -2 => {
                    return Err(Error::Unavailable(
                        "business cumulative counters exceed u64".into(),
                    ))
                }
                _ => Audit::check(status)?,
            }
        }
        Err(Error::Unavailable(
            "business coverage initialization changed; retry".into(),
        ))
    }
    pub async fn business_counters(&self) -> Result<BusinessCounters> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return nil end
            return {redis.call('HGET',KEYS[1],'header'),redis.call('HGETALL',KEYS[2])}
        "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:business:summary", self.store.key))
            .arg(self.epoch.to_string());
        let (header, values): (String, BTreeMap<String, String>) = self
            .store
            .query::<Option<_>>(command)
            .await?
            .ok_or(Error::Conflict)?;
        let header = self.header(&Some(header))?;
        if values.get("ready").map(String::as_str) != Some("1")
            || values.get("epoch") != Some(&self.epoch.to_string())
            || header.observability.started_at_unix_millis == 0
        {
            return self.reconcile_business_counters().await;
        }
        let width = BusinessCounters::default().scalars().count();
        let parse = |key: &str| {
            values
                .get(key)
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| Error::Unavailable("invalid business summary".into()))
        };
        BusinessCounters::from_scalars(
            (0..width)
                .map(|i| parse(&i.to_string()))
                .collect::<Result<_>>()?,
            parse("started")?,
        )
    }
}
