//! Fixed-dimension cumulative summary. Lifecycle Lua scripts apply exact decimal
//! deltas with the object CAS; no extra round trip or summary CAS on writers.
use super::observability::BusinessCounters;
use super::*;

// Decimal strings preserve the full u64 range (Lua numbers lose precision above
// 2^53, Redis HINCRBY is signed). Compute all values before performing any writes.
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
local function business_apply(key,facts)
  if facts[1]=='' then return end
  local summary=key..':summary'; local writes={}; local valid=true
  for _,delta in ipairs(facts[7]) do
    local old=redis.call('HGET',summary,delta[1]) or '0'
    local next=decimal_add(old,delta[2])
    if not next then valid=false; break end
    table.insert(writes,{delta[1],next})
  end
  if valid then
    for _,value in ipairs(writes) do redis.call('HSET',summary,value[1],value[2]) end
  else
    redis.call('HSET',summary,'ready','0')
  end
  redis.call('HINCRBY',summary,'revision',1)
  if facts[4] and string.sub(facts[4],1,16)=='retired-pending:' then
    redis.call('HSET',key..':pending',facts[4],facts[6])
  end
end
"#;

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
    /// Explicit authoritative reconciliation, used on startup and infrequently
    /// thereafter. A revision fence prevents overwriting intervening commits.
    pub async fn reconcile_business_counters(&self) -> Result<BusinessCounters> {
        let business = format!("{}:business", self.store.key);
        let summary = format!("{business}:summary");
        for _ in 0..ATTEMPTS {
            let mut read = redis::cmd("EVAL");
            read.arg(r#"
                if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return nil end
                return {redis.call('HGET',KEYS[1],'header'),redis.call('HGET',KEYS[3],'revision') or '0'}
            "#).arg(3).arg(&self.store.key).arg(&business).arg(&summary).arg(self.epoch.to_string());
            let (header, revision): (String, String) = self
                .store
                .query::<Option<_>>(read)
                .await?
                .ok_or(Error::Conflict)?;
            let mut fields = BTreeMap::new();
            let mut cursor = 0u64;
            loop {
                let mut scan = redis::cmd("HSCAN");
                scan.arg(&business).arg(cursor).arg("COUNT").arg(512);
                let (next, page): (u64, BTreeMap<String, String>) = self.store.query(scan).await?;
                fields.extend(page); // HSCAN may repeat entries, even without mutations.
                cursor = next;
                if cursor == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let mut header_value = self.header(&Some(header.clone()))?;
            let (header_value, total, pending) =
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let mut total = header_value.observability.clone();
                    let mut pending = BTreeMap::new();
                    for (field, value) in fields {
                        total
                            .add(&decode::<BusinessCounters>(&value)?)
                            .map_err(|_| {
                                Error::Unavailable("business cumulative counters exceed u64".into())
                            })?;
                        if field.starts_with("retired-pending:") {
                            pending.insert(field, value);
                        }
                    }
                    if total.started_at_unix_millis == 0 {
                        total.started_at_unix_millis = adx_core::observation::now_millis()?;
                    }
                    // Header retains only historical base facts and coverage start.
                    if header_value.observability.started_at_unix_millis == 0 {
                        header_value.observability.started_at_unix_millis =
                            total.started_at_unix_millis;
                        header_value.advance().map_err(|_| {
                            Error::Unavailable("business coverage revision exhausted".into())
                        })?;
                    }
                    Ok((header_value, total, pending))
                })
                .await
                .map_err(|_| Error::Unavailable("business reconciliation task failed".into()))??;
            let values: Vec<_> = total
                .scalars()
                .enumerate()
                .map(|(i, v)| (i.to_string(), v.to_string()))
                .collect();
            let mut install = redis::cmd("EVAL");
            install.arg(r#"
                if redis.call('HGET',KEYS[1],'epoch')~=ARGV[1] then return -1 end
                if redis.call('HGET',KEYS[1],'header')~=ARGV[2] or (redis.call('HGET',KEYS[3],'revision') or '0')~=ARGV[3] then return 0 end
                for _,v in ipairs(cjson.decode(ARGV[4])) do redis.call('HSET',KEYS[3],v[1],v[2]) end
                redis.call('HSET',KEYS[3],'ready','1','started',ARGV[5],'epoch',ARGV[1])
                redis.call('HSET',KEYS[1],'header',ARGV[6])
                redis.call('DEL',KEYS[4])
                for k,v in pairs(cjson.decode(ARGV[7])) do redis.call('HSET',KEYS[4],k,v) end
                return 1
            "#).arg(4).arg(&self.store.key).arg(&business).arg(&summary).arg(format!("{business}:pending"))
                .arg(self.epoch.to_string()).arg(&header).arg(revision).arg(encode(&values)?)
                .arg(total.started_at_unix_millis.to_string()).arg(encode(&header_value)?).arg(encode(&pending)?);
            match self.store.query::<i8>(install).await? {
                1 => return Ok(total),
                -1 => return Err(Error::Conflict),
                _ => (),
            }
        }
        Err(Error::Unavailable(
            "business summary reconciliation changed; retry".into(),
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
