//! Durable membership belongs to the same Lua commit as its authoritative record.
//! Scores are always zero: lexicographic pages stay bounded on skewed nodes.
use super::*;

pub(super) const NODE_MEM_PREFIX: &str = "mem:node:";
pub(super) const ENV_ACTIVE_MIG_PREFIX: &str = "elasticity-env-mig:";
pub(super) const META_SCHEMA_VERSION_FIELD: &str = "meta-schema-version";
pub(super) const CURRENT_META_SCHEMA_VERSION: u64 = 3;

pub(crate) fn node_mem_field(node_id: &str) -> String {
    format!("{NODE_MEM_PREFIX}{node_id}")
}

pub(crate) fn env_active_mig_field(env_id: &str) -> String {
    format!("{ENV_ACTIVE_MIG_PREFIX}{env_id}")
}

pub(super) const LUA: &str = r#"
local function is_non_null(v)
  return v ~= nil and v ~= cjson.null
end
local function effective_owner_node(raw)
  if not raw or raw == '' then return false end
  local decoded=cjson.decode(raw)
  if is_non_null(decoded.detached_storage) then return false end
  return decoded.assignment.node_id
end
local function env_resources_held(d)
  local inv = (d.invalidated == true)
  if not inv and is_non_null(d.volume_execution) then
    local ve = d.volume_execution
    if not ve.released then
      if not is_non_null(d.result) or not is_non_null(d.result.runtime) or d.result.runtime.id ~= ve.runtime_id then
        return true
      end
    end
  end
  if not inv and is_non_null(d.recovery) and d.recovery.pending == true then
    return true
  end
  if not is_non_null(d.result) then
    return true
  end
  return d.result.resources_held == true
end
local function env_booked_memory(d)
  if is_non_null(d.memory) then
    local c = tonumber(d.memory.confirmed_limit_bytes) or 0
    local p = 0
    if is_non_null(d.memory.pending) then
      p = tonumber(d.memory.pending.target_limit_bytes) or 0
    end
    if p > c then return p else return c end
  end
  if not is_non_null(d.spec) or not is_non_null(d.spec.resources) then
    return 0
  end

  if is_non_null(d.recovery) and d.recovery.pending == true and not
    (is_non_null(d.spec.execution) and d.spec.execution.demand_admission == true and
     not is_non_null(d.spec.execution.birth_memory_bytes) and not is_non_null(d.spec.execution.floor_memory_bytes)) then
    return tonumber(d.spec.resources.memory_bytes) or 0
  end
  if is_non_null(d.spec.execution) and is_non_null(d.spec.execution.birth_memory_bytes) then
    return tonumber(d.spec.execution.birth_memory_bytes) or 0
  end
  -- Match StoredEnvironment::booked_resources and the restart rebuild.
  -- Recovery, saved elastic bounds and explicit memory grants take precedence.
  local exec = d.spec.execution
  if is_non_null(exec) and exec.demand_admission == true and not is_non_null(exec.floor_memory_bytes) then
    return 0
  end
  return tonumber(d.spec.resources.memory_bytes) or 0
end
local function env_held_memory(raw)
  if not raw or raw == '' then return false, 0 end
  local d = cjson.decode(raw)
  if is_non_null(d.detached_storage) then return false, 0 end
  if not env_resources_held(d) then return false, 0 end
  return d.assignment.node_id, env_booked_memory(d)
end
local function mig_held_memory(raw)
  if not raw or raw == '' then return false, 0 end
  local d = cjson.decode(raw)
  local stage = d.stage
  if stage == 'settled' or stage == 'aborted' then return false, 0 end
  local exec_m = 0
  if d.target_exec_held == true and (stage == 'reserved' or stage == 'dispatch_intent' or stage == 'sealed' or stage == 'checkpoint_published' or stage == 'source_retired' or stage == 'restoring' or stage == 'unknown') then
    exec_m = tonumber(d.grant.exec_reservation.memory_bytes) or 0
  end
  local peak_m = 0
  if d.target_peak_held == true and (stage == 'reserved' or stage == 'dispatch_intent' or stage == 'sealed' or stage == 'checkpoint_published' or stage == 'source_retired' or stage == 'restoring' or stage == 'running_bound' or stage == 'unknown') then
    peak_m = tonumber(d.grant.restore_peak_reservation.memory_bytes) or 0
  end
  local total = exec_m + peak_m
  if total <= 0 then return false, 0 end
  return d.grant.target_identity.node_id, total
end
local function add_delta(deltas, node, delta)
  if not node or node == '' or delta == 0 then return end
  deltas[node] = (deltas[node] or 0) + delta
end
local function check_node_mem_deltas(deltas)
  for node, delta in pairs(deltas) do
    if node and node ~= '' and delta < 0 then
      local cur = tonumber(redis.call('HGET', KEYS[1], 'mem:node:' .. node) or '0') or 0
      if cur + delta < 0 then
        return false, node, cur, delta
      end
    end
  end
  return true, nil, 0, 0
end
local function assert_node_mem_deltas(deltas)
  local ok, bad_node, cur, delta = check_node_mem_deltas(deltas)
  if not ok then
    error('LEDGER_UNDERFLOW:' .. tostring(bad_node) .. ':' .. tostring(cur) .. ':' .. tostring(delta))
  end
end
local function apply_node_mem_deltas(deltas)
  assert_node_mem_deltas(deltas)
  for node, delta in pairs(deltas) do
    if node and node ~= '' and delta ~= 0 then
      redis.call('HINCRBY', KEYS[1], 'mem:node:' .. node, delta)
    end
  end
end
local function precheck_env_batch_mem(updates)
  local deltas = {}
  for i=1,#updates,2 do
    local field = updates[i]
    local value = updates[i+1]
    if string.sub(field,1,12) == 'environment:' then
      local old = redis.call('HGET', KEYS[1], field)
      local old_node, old_mem = env_held_memory(old)
      local new_node, new_mem = env_held_memory(value)
      if old_node == new_node then
        if new_node then add_delta(deltas, new_node, new_mem - old_mem) end
      else
        if old_node then add_delta(deltas, old_node, -old_mem) end
        if new_node then add_delta(deltas, new_node, new_mem) end
      end
    end
  end
  assert_node_mem_deltas(deltas)
end
local function precheck_env_and_mig_mem(env_field, env_value, mig_field, mig_value)
  local deltas = {}
  if env_field and env_field ~= '' and string.sub(env_field,1,12) == 'environment:' then
    local old = redis.call('HGET', KEYS[1], env_field)
    local old_node, old_mem = env_held_memory(old)
    local new_node, new_mem = env_held_memory(env_value)
    if old_node == new_node then
      if new_node then add_delta(deltas, new_node, new_mem - old_mem) end
    else
      if old_node then add_delta(deltas, old_node, -old_mem) end
      if new_node then add_delta(deltas, new_node, new_mem) end
    end
  end
  if mig_field and mig_field ~= '' then
    local old = redis.call('HGET', KEYS[1], mig_field)
    local old_node, old_mem = mig_held_memory(old)
    local new_node, new_mem = mig_held_memory(mig_value)
    if old_node == new_node then
      if new_node then add_delta(deltas, new_node, new_mem - old_mem) end
    else
      if old_node then add_delta(deltas, old_node, -old_mem) end
      if new_node then add_delta(deltas, new_node, new_mem) end
    end
  end
  assert_node_mem_deltas(deltas)
end
local function node_mem_fits(node, add_bytes, limit_bytes)
  if add_bytes <= 0 then return true end
  local cur = tonumber(redis.call('HGET', KEYS[1], 'mem:node:' .. node) or '0') or 0
  return add_bytes <= limit_bytes and cur <= (limit_bytes - add_bytes)
end
local function node_gross_mem_cap(node)
  if not node or node == '' then return 0 end
  local raw = redis.call('HGET', KEYS[1], 'node:' .. node)
  if not raw or raw == '' then return 0 end
  local d = cjson.decode(raw)
  if is_non_null(d) and is_non_null(d.node) and is_non_null(d.node.capacity) then
    return tonumber(d.node.capacity.memory_bytes) or 0
  end
  return 0
end
local function env_put_mem_delta(field, value)
  if string.sub(field,1,12) ~= 'environment:' then return false, 0 end
  local old = redis.call('HGET', KEYS[1], field)
  local old_node, old_mem = env_held_memory(old)
  local new_node, new_mem = env_held_memory(value)
  if not new_node then return false, 0 end
  if old_node == new_node then
    return new_node, new_mem - old_mem
  else
    return new_node, new_mem
  end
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
local function environment_put_opts(field,value,bump_occ_on_same_node)
  if string.sub(field,1,12) == 'environment:' then
    local old=redis.call('HGET',KEYS[1],field)
    local previous=effective_owner_node(old)
    local next=effective_owner_node(value)
    local old_mem_node, old_mem = env_held_memory(old)
    local new_mem_node, new_mem = env_held_memory(value)
    local deltas = {}
    if old_mem_node == new_mem_node then
      if new_mem_node then add_delta(deltas, new_mem_node, new_mem - old_mem) end
    else
      if old_mem_node then add_delta(deltas, old_mem_node, -old_mem) end
      if new_mem_node then add_delta(deltas, new_mem_node, new_mem) end
    end
    -- Validate ALL affected node ledgers BEFORE performing ANY Redis mutation!
    apply_node_mem_deltas(deltas)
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
    elseif next and bump_occ_on_same_node then
      redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. next,1)
    end
  end
  redis.call('HSET',KEYS[1],field,value)
end
local function environment_put(field,value)
  environment_put_opts(field,value,true)
end
local function environment_put_memory(field,value,bump_occ)
  environment_put_opts(field,value,bump_occ)
end
local function environment_remove(field)
  if string.sub(field,1,12) == 'environment:' then
    local old=redis.call('HGET',KEYS[1],field)
    local previous=effective_owner_node(old)
    local old_mem_node, old_mem = env_held_memory(old)
    local deltas = {}
    if old_mem_node then add_delta(deltas, old_mem_node, -old_mem) end
    apply_node_mem_deltas(deltas)
    environment_member(field,old,false)
    if previous then
      redis.call('HINCRBY',KEYS[1],'node-ownership:' .. previous,1)
      redis.call('HINCRBY',KEYS[1],'elasticity-occupancy-seq:' .. previous,1)
    end
  end
  redis.call('HDEL',KEYS[1],field)
end
local function migration_put(field,value)
  local old=redis.call('HGET',KEYS[1],field)
  local old_node, old_mem = mig_held_memory(old)
  local new_node, new_mem = mig_held_memory(value)
  local deltas = {}
  if old_node == new_node then
    if new_node then add_delta(deltas, new_node, new_mem - old_mem) end
  else
    if old_node then add_delta(deltas, old_node, -old_mem) end
    if new_node then add_delta(deltas, new_node, new_mem) end
  end
  apply_node_mem_deltas(deltas)
  local d = cjson.decode(value)
  if is_non_null(d) and is_non_null(d.environment_id) and d.environment_id ~= '' then
    local idx_key = 'elasticity-env-mig:' .. d.environment_id
    if d.stage == 'settled' or d.stage == 'aborted' or d.stage == 'parked' then
      if redis.call('HGET', KEYS[1], idx_key) == d.op_id then
        redis.call('HDEL', KEYS[1], idx_key)
      end
    else
      redis.call('HSET', KEYS[1], idx_key, d.op_id)
    end
  end
  redis.call('HSET',KEYS[1],field,value)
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
        self.rebuild_node_memory_ledger(raw).await?;
        Ok(())
    }

    /// Recompute authoritative `mem:node:<id>` decimal-string counters from all
    /// persisted `environment:*` and `elasticity-migration:*` records after epoch
    /// fencing (handles historical backfill, metadata version upgrade, and restart calibration).
    pub(super) async fn rebuild_node_memory_ledger(
        &self,
        raw: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut totals: BTreeMap<String, u64> = BTreeMap::new();
        let mut active_env_migs: BTreeMap<String, String> = BTreeMap::new();
        let mut existing_mem_fields: Vec<String> = Vec::new();
        let mut existing_env_mig_fields: Vec<String> = Vec::new();
        for (key, value) in raw {
            if key.starts_with(NODE_MEM_PREFIX) {
                existing_mem_fields.push(key.clone());
            } else if key.starts_with(ENV_ACTIVE_MIG_PREFIX) {
                existing_env_mig_fields.push(key.clone());
            } else if key.starts_with("environment:") {
                let env: StoredEnvironment = decode(value)?;
                if let Some(node_id) = env.effective_physical_owner() {
                    if env.resources_held() {
                        let mem = env.booked_resources().memory_bytes;
                        let entry = totals.entry(node_id.to_owned()).or_insert(0);
                        *entry = entry.saturating_add(mem);
                    }
                }
            } else if key.starts_with(super::elasticity::MIGRATION_PREFIX) {
                let mig: crate::elasticity::MigrationRecord = decode(value)?;
                if mig.holds_target_ref() || mig.holds_source_ref() {
                    active_env_migs.insert(mig.environment_id.clone(), mig.op_id.clone());
                }
                let held = mig
                    .target_exec_reserved()
                    .memory_bytes
                    .saturating_add(mig.transient_peak_held().memory_bytes);
                if held > 0 {
                    let entry = totals
                        .entry(mig.grant.target_identity.node_id.clone())
                        .or_insert(0);
                    *entry = entry.saturating_add(held);
                }
            } else if let Some(node_id) = key.strip_prefix("node:") {
                totals.entry(node_id.to_owned()).or_insert(0);
            }
        }

        let mut stale_fields: Vec<String> = existing_mem_fields
            .into_iter()
            .filter(|f| {
                f.strip_prefix(NODE_MEM_PREFIX)
                    .is_some_and(|id| !totals.contains_key(id))
            })
            .chain(existing_env_mig_fields.into_iter().filter(|f| {
                f.strip_prefix(ENV_ACTIVE_MIG_PREFIX)
                    .is_some_and(|id| !active_env_migs.contains_key(id))
            }))
            .collect();
        stale_fields.sort();

        let mut cmd = redis::cmd("EVAL");
        cmd.arg(
            r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            redis.call('HSET',KEYS[1],ARGV[2],ARGV[3])
            local stale_count = tonumber(ARGV[4])
            local cursor = 5
            for _=1,stale_count do
                redis.call('HDEL',KEYS[1],ARGV[cursor])
                cursor = cursor + 1
            end
            while cursor <= #ARGV do
                redis.call('HSET',KEYS[1],ARGV[cursor],ARGV[cursor+1])
                cursor = cursor + 2
            end
            return 1
        "#,
        )
        .arg(1)
        .arg(&self.store.key)
        .arg(self.epoch.to_string())
        .arg(META_SCHEMA_VERSION_FIELD)
        .arg(CURRENT_META_SCHEMA_VERSION.to_string())
        .arg(stale_fields.len().to_string());
        for f in &stale_fields {
            cmd.arg(f);
        }
        for (node_id, total) in &totals {
            cmd.arg(node_mem_field(node_id)).arg(total.to_string());
        }
        for (env_id, op_id) in &active_env_migs {
            cmd.arg(env_active_mig_field(env_id)).arg(op_id);
        }
        if self.store.query::<u8>(cmd).await? != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
