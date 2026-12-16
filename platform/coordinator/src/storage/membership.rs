//! Durable membership belongs to the same Lua commit as its authoritative record.
//! Scores are always zero: lexicographic pages stay bounded on skewed nodes.
use super::*;

pub(super) const LUA: &str = r#"
local function effective_owner_node(raw)
  if not raw or raw == '' then return false end
  local decoded=cjson.decode(raw)
  if decoded.detached_storage ~= nil and decoded.detached_storage ~= cjson.null then return false end
  return decoded.assignment.node_id
end
local function environment_member(field, value, add)
  if string.sub(field,1,12) ~= 'environment:' or not value or value == '' then return end
  local node=effective_owner_node(value)
  if not node then return end
  local key=KEYS[1] .. ':node-members:' .. node
  local id=string.sub(field,13)
  if add then
    redis.call('ZADD',key,0,id)
    redis.call('SADD',KEYS[1] .. ':member-nodes',node)
  else
    redis.call('ZREM',key,id)
  end
end
local function environment_put(field,value)
  if string.sub(field,1,12) == 'environment:' then
    local old=redis.call('HGET',KEYS[1],field)
    local previous=effective_owner_node(old)
    local next=effective_owner_node(value)
    if previous ~= next then
      environment_member(field,old,false)
      environment_member(field,value,true)
      if previous then
        redis.call('HINCRBY',KEYS[1],'node-ownership:' .. previous,1)
        redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. previous,1)
      end
      if next then
        redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. next,1)
      end
    elseif next then
      redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. next,1)
    end
  end
  redis.call('HSET',KEYS[1],field,value)
end
local function environment_remove(field)
  if string.sub(field,1,12) == 'environment:' then
    local old=redis.call('HGET',KEYS[1],field)
    local previous=effective_owner_node(old)
    environment_member(field,old,false)
    if previous then
      redis.call('HINCRBY',KEYS[1],'node-ownership:' .. previous,1)
      redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. previous,1)
    end
  end
  redis.call('HDEL',KEYS[1],field)
end
"#;

pub(super) fn script(body: &str) -> String {
    format!("{}{LUA}{body}", maintenance::LUA)
}

impl Session {
    /// Read at most 256 retained Environment IDs assigned to this node. An empty
    /// page ends the scan. Revalidate records and the node session before writes;
    /// membership itself is neither routing permission nor execution ownership.
    pub async fn node_member_page(
        &self,
        node: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid(
                "node member page limit must be 1..=256".into(),
            ));
        }
        let mut cmd = redis::cmd("ZRANGEBYLEX");
        cmd.arg(format!("{}:node-members:{node}", self.store.key))
            .arg(after.map_or_else(|| "-".into(), |id| format!("({id}")))
            .arg("+")
            .arg("LIMIT")
            .arg(0)
            .arg(limit);
        self.store.query(cmd).await
    }

    /// Startup only, after taking the epoch and before exposing the Session.
    /// Reconnects keep the atomic index; they do not rebuild from a stale cache.
    pub(super) async fn rebuild_node_members(&self, raw: &BTreeMap<String, String>) -> Result<()> {
        let mut reset = redis::cmd("EVAL");
        reset
            .arg(
                r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            for _,node in ipairs(redis.call('SMEMBERS',KEYS[1] .. ':member-nodes')) do
                redis.call('DEL',KEYS[1] .. ':node-members:' .. node)
            end
            redis.call('DEL',KEYS[1] .. ':member-nodes'); return 1
        "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string());
        if self.store.query::<u8>(reset).await? != 1 {
            return Err(Error::Conflict);
        }
        let records: Vec<_> = raw
            .iter()
            .filter(|(key, _)| key.starts_with("environment:"))
            .collect();
        for batch in records.chunks(256) {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for i=2,#ARGV,2 do environment_member(ARGV[i],ARGV[i+1],true) end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string());
            for (field, value) in batch {
                cmd.arg(field).arg(value);
            }
            if self.store.query::<u8>(cmd).await? != 1 {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }
}
