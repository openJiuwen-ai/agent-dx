//! Retire empty offline registrations, retaining only registration fencing/policy.
use super::*;

pub(super) fn departure_field(id: &str, session: &str) -> String {
    let digest = Sha256::digest(format!("{}:{id}{session}", id.len()).as_bytes());
    format!("node-departed:{digest:x}")
}

impl UpgradeTask {
    pub(super) fn fences_retired_registration(&self, id: &str) -> bool {
        self.active()
            && (self.retired_nodes.contains_key(id)
                || self
                    .nodes
                    .get(id)
                    .is_some_and(|node| node.v1 && node.phase == "retired"))
    }
}

#[derive(Serialize, Deserialize)]
struct RetiredNode {
    shard_id: usize,
    session: Option<NodeSession>,
    scheduling_paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_uuid: Option<String>,
    unregistered: bool,
    #[serde(default)]
    upgrade_pause: Option<UpgradePause>,
}
impl Session {
    pub async fn departed_node_sessions(
        &self,
    ) -> Result<std::collections::BTreeSet<(String, String)>> {
        let raw = self.store.raw().await?;
        self.header(&raw.get(HEADER).cloned())?;
        raw.iter()
            .filter(|(key, _)| key.starts_with("node-departed:"))
            .map(|(_, value)| decode(value))
            .collect()
    }

    /// Nodes referenced by retained Environments remain until those objects retire.
    /// The membership version and object CAS fence a concurrent assignment/registration.
    pub async fn retire_expired_node(
        &self,
        id: &str,
        session_id: &str,
        now: u64,
        retention: u64,
    ) -> Result<bool> {
        let field = format!("node:{id}");
        let membership = format!("node-ownership:{id}");
        for _ in 0..ATTEMPTS {
            let fields = [
                HEADER.into(),
                UPGRADE.into(),
                field.clone(),
                membership.clone(),
            ];
            let values = self.store.fields(fields.clone()).await?;
            let raw: BTreeMap<_, _> = fields
                .into_iter()
                .zip(values)
                .filter_map(|(k, v)| v.map(|v| (k, v)))
                .collect();
            let header = self.header(&raw.get(HEADER).cloned())?;
            let upgrade = raw
                .get(UPGRADE)
                .map(|value| decode::<UpgradeTask>(value))
                .transpose()?;
            let Some(value) = raw.get(&field) else {
                return Ok(false);
            };
            let node: StoredNode = decode(value)?;
            if upgrade
                .as_ref()
                .is_some_and(|task| task.retains_offline_worker(&node))
            {
                return Ok(false);
            }
            let Some(retirement) = node.retirement.as_ref() else {
                return Ok(false);
            };
            if node
                .session
                .as_ref()
                .is_none_or(|s| s.id != session_id || s.routable)
                || node.node.available
                || node.process_maintenance.is_some()
                || (!retirement.unregistered
                    && now.saturating_sub(retirement.since_unix_seconds) < retention)
            {
                return Ok(false);
            }
            if !self.node_member_page(id, None, 1).await?.is_empty() {
                return Ok(false);
            }
            let tombstone = RetiredNode {
                shard_id: node.shard_id,
                session: node.session.clone(),
                scheduling_paused: node.scheduling_paused,
                host_uuid: node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                unregistered: retirement.unregistered,
                upgrade_pause: node.upgrade_pause.clone(),
            };
            let mut counters = CounterUpdate::load(&self.store, field.clone()).await?;
            counters.prepare_retirement(&self.store).await?;
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(format!(
                "{}{}",
                business_summary::APPLY,
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
                if (redis.call('HGET',KEYS[1],ARGV[4]) or '') ~= ARGV[5] then return 0 end
                if (redis.call('HGET',KEYS[1],'node-upgrade') or '') ~= ARGV[9] then return 0 end
                if redis.call('ZCARD',KEYS[1] .. ':node-members:' .. ARGV[6]) ~= 0 then return 0 end
                local facts=cjson.decode(ARGV[8])
                if (redis.call('HGET',KEYS[2],facts[1]) or '') ~= facts[2] then return 0 end
                if (redis.call('HGET',KEYS[2],facts[4]) or '') ~= facts[5] then return 0 end
                business_apply(KEYS[2],facts)
                redis.call('HSET',KEYS[2],facts[4],facts[6]); redis.call('HDEL',KEYS[2],facts[1])
                redis.call('HDEL',KEYS[1],ARGV[2],ARGV[4],'node-session:' .. ARGV[6])
                redis.call('SREM',KEYS[1] .. ':member-nodes',ARGV[6])
                redis.call('HSET',KEYS[1],'retired-node:' .. ARGV[6],ARGV[7]); return 1
            "#
            ))
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:business", self.store.key))
            .arg(header.epoch.to_string())
            .arg(&field)
            .arg(value)
            .arg(&membership)
            .arg(raw.get(&membership).map_or("", String::as_str))
            .arg(id)
            .arg(encode(&tombstone)?)
            .arg(counters.argument()?)
            .arg(raw.get(UPGRADE).map_or("", String::as_str));
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![PublicationValue::Node(id.into(), None)]);
            if applied {
                return Ok(true);
            }
        }
        Err(Error::Unavailable("node retirement changed; retry".into()))
    }

    /// A GC tombstone proves there were no remaining Environment owners. Its
    /// membership counter and live registration must still be absent when retiring it.
    pub(crate) async fn withdraw_retired_worker(
        &self,
        task: &UpgradeTask,
        id: &str,
        receipt: ScopedRetirement,
    ) -> Result<(UpgradeTask, String)> {
        if !task.may_retire_scoped_member(id, &receipt.node_session_id) {
            return Err(Error::Conflict);
        }
        let target = &receipt.target_node_id;
        let binding = task.nodes.get(target).ok_or(Error::Conflict)?;
        let mut next = task.clone();
        next.nodes.remove(id).ok_or(Error::Conflict)?;
        next.retired_nodes.insert(id.into(), receipt.clone());
        next.revision = task.revision.checked_add(1).ok_or(Error::Conflict)?;
        next.validate()?;
        let tombstone_key = format!("retired-node:{id}");
        let departed_key = departure_field(id, &receipt.node_session_id);
        let fields = [
            HEADER.into(),
            UPGRADE.into(),
            tombstone_key.clone(),
            format!("node:{id}"),
            format!("node-session:{id}"),
            format!("node-ownership:{id}"),
            departed_key.clone(),
            format!("node:{target}"),
            format!("node-session:{target}"),
        ];
        for _ in 0..ATTEMPTS {
            let values = self.store.fields(fields.clone()).await?;
            let [raw_header, journal, tombstone, live, session, ownership, departure, destination, token] =
                &values;
            let mut header = self.header(raw_header)?;
            if decode::<UpgradeTask>(journal.as_deref().ok_or(Error::Conflict)?)? != *task {
                return Err(Error::Conflict);
            }
            let mut retired: RetiredNode = decode(tombstone.as_deref().ok_or(Error::Conflict)?)?;
            let worker: StoredNode = decode(destination.as_deref().ok_or(Error::Conflict)?)?;
            let departed = encode(&(id, &receipt.node_session_id))?;
            let offline_session = retired
                .session
                .as_ref()
                .filter(|session| !session.routable)
                .ok_or(Error::Conflict)?
                .id
                .clone();
            let successor_lost = offline_session != receipt.node_session_id;
            if live.is_some()
                || session.is_some()
                || ownership.is_some()
                || departure.as_ref().is_some_and(|old| old != &departed)
                || token.as_deref() != Some(binding.node_session_id.as_str())
                || worker
                    .session
                    .as_ref()
                    .is_none_or(|s| !s.routable || s.id != binding.node_session_id)
                || worker.upgrade_pause.is_some()
                || worker.scheduling_paused
                || !worker.node.available
            {
                return Err(Error::Conflict);
            }
            match retired.upgrade_pause.take() {
                Some(pause) if pause.task_id == task.task_id && pause.epoch == task.epoch => {
                    if successor_lost && !retired.scheduling_paused {
                        return Err(Error::Conflict);
                    }
                    retired.scheduling_paused = pause.original_paused;
                }
                None if !successor_lost => {}
                _ => return Err(Error::Conflict),
            }
            // The successor's same-task pause survived collection in the tombstone.
            // Fence both sessions in the receipt write, even after that tombstone is reused.
            let successor_departure = if successor_lost {
                let field = departure_field(id, &offline_session);
                let value = encode(&(id, &offline_session))?;
                let [previous] = self.store.fields([field.clone()]).await?;
                if previous.as_ref().is_some_and(|old| old != &value) {
                    return Err(Error::Conflict);
                }
                Some((field, value, previous))
            } else {
                None
            };
            retired.unregistered = true;
            header.advance()?;
            let mut checks: BTreeMap<_, _> = fields
                .iter()
                .zip(&values)
                .map(|(field, value)| (field.as_str(), value.as_deref().unwrap_or("")))
                .collect();
            if let Some((field, _, previous)) = &successor_departure {
                checks.insert(field.as_str(), previous.as_deref().unwrap_or(""));
            }
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                for field,expected in pairs(cjson.decode(ARGV[1])) do
                  if (redis.call('HGET',KEYS[1],field) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[2],'node-upgrade',ARGV[3],ARGV[4],ARGV[5])
                redis.call('HINCRBY',KEYS[1],'node-upgrade-version',1)
                for i=6,#ARGV,2 do redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+1]) end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(encode(&next)?)
            .arg(&tombstone_key)
            .arg(encode(&retired)?)
            .arg(&departed_key)
            .arg(departed);
            if let Some((field, value, _)) = &successor_departure {
                cmd.arg(field).arg(value);
            }
            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok((next, offline_session));
            }
        }
        Err(Error::Unavailable(
            "concurrent worker retirement; retry request".into(),
        ))
    }

    pub async fn is_unregistered_node(&self, id: &str, session_id: &str) -> Result<bool> {
        let [header, value] = self
            .store
            .fields([HEADER.into(), format!("retired-node:{id}")])
            .await?;
        self.header(&header)?;
        let retired = value.as_deref().map(decode::<RetiredNode>).transpose()?;
        Ok(retired.is_some_and(|r| {
            r.unregistered && r.session.as_ref().is_some_and(|s| s.id == session_id)
        }))
    }

    pub(super) async fn register_retired_node(
        &self,
        node: &Node,
        address: &str,
        proxy: &str,
        session: Option<&NodeSession>,
        checkpoint_scopes: &BTreeSet<String>,
        expected: &str,
    ) -> Result<Option<StoredNode>> {
        let retired: RetiredNode = decode(expected)?;
        if let Some((old, new)) = retired.session.as_ref().zip(session) {
            if old.id == new.id && (retired.unregistered || new.sequence <= old.sequence) {
                return Err(Error::Conflict);
            }
        }
        let [header, upgrade_value, tombstone_value] = self
            .store
            .fields([
                HEADER.into(),
                UPGRADE.into(),
                elasticity::tombstone_field(&node.id),
            ])
            .await?;
        if tombstone_value.is_some() {
            return Err(Error::Conflict);
        }
        let mut next_header = self.header(&header)?;
        next_header.advance()?;
        let upgrade = upgrade_value
            .as_deref()
            .map(decode::<UpgradeTask>)
            .transpose()?;
        if upgrade
            .as_ref()
            .is_some_and(|task| task.fences_retired_registration(&node.id))
        {
            return Err(Error::Conflict);
        }
        let mut upgrade_pause = match upgrade
            .as_ref()
            .filter(|task| task.isolates_registration(&node.id))
        {
            Some(task) => Some(UpgradePause {
                task_id: task.task_id.clone(),
                epoch: task.epoch,
                original_paused: retired
                    .upgrade_pause
                    .as_ref()
                    .map_or(retired.scheduling_paused, |owner| owner.original_paused),
            }),
            None => retired.upgrade_pause.clone(),
        };
        let mut node = node.clone();
        if retired.session.as_ref().map(|s| &s.id) == session.map(|s| &s.id) {
            preserve_registered_host_uuid(&mut node, retired.host_uuid.as_ref());
        }
        let host_replaced = replacement_host(
            retired.host_uuid.as_ref(),
            retired.session.as_ref(),
            &node,
            session,
        );
        if let Some(owner) = &mut upgrade_pause {
            owner.original_paused &= !host_replaced;
        }
        let scheduling_paused =
            upgrade_pause.is_some() || (retired.scheduling_paused && !host_replaced);
        node.available &= !scheduling_paused;
        let record = StoredNode {
            process_maintenance: None,
            retirement: None,
            last_incident_id: None,
            node,
            shard_id: retired.shard_id,
            address: address.into(),
            proxy_address: proxy.into(),
            session: session.cloned(),
            scheduling_paused,
            upgrade_pause,
            checkpoint_scopes: checkpoint_scopes.clone(),
            // Retirement follows ownership invalidation. A returning node remains
            // fenced until this authenticated process finishes reconciliation.
            checkpoint_gc_fenced: !session.is_some_and(|session| session.routable),
            emergency_headroom_bps: None,
            memory_pressure_blocked: false,
        };
        let id = &record.node.id;
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(
            r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            if (redis.call('HGET',KEYS[1],'node-upgrade') or '') ~= ARGV[6] then return 0 end
            if redis.call('HGET',KEYS[1],'header') ~= ARGV[7] then return 0 end
            if redis.call('HEXISTS',KEYS[1],'node:' .. ARGV[2]) ~= 0 then return 0 end
            if redis.call('HEXISTS',KEYS[1],'elasticity-tombstone:' .. ARGV[2]) ~= 0 then return 0 end
            if redis.call('HGET',KEYS[1],'retired-node:' .. ARGV[2]) ~= ARGV[3] then return 0 end
            redis.call('HSET',KEYS[1],'node:' .. ARGV[2],ARGV[4])
            redis.call('HDEL',KEYS[1],'retired-node:' .. ARGV[2])
            redis.call('HSET',KEYS[1],'header',ARGV[8])
            if ARGV[5] ~= '' then redis.call('HSET',KEYS[1],'node-session:' .. ARGV[2],ARGV[5]) end
            return 1
        "#,
        )
        .arg(1)
        .arg(&self.store.key)
        .arg(self.epoch.to_string())
        .arg(id)
        .arg(expected)
        .arg(encode(&record)?)
        .arg(session.map_or("", |s| s.id.as_str()))
        .arg(upgrade_value.as_deref().unwrap_or(""))
        .arg(header.as_deref().ok_or(Error::Conflict)?)
        .arg(encode(&next_header)?);
        let write = self
            .store
            .publication_write(self.epoch, vec![format!("node:{id}")])
            .await;
        let applied = self.store.query::<u8>(cmd).await? == 1;
        write.finish(
            applied,
            vec![PublicationValue::Node(
                id.into(),
                Some(Arc::new(record.clone())),
            )],
        );
        if applied {
            log_retained_scheduling_pause(
                &record,
                retired.host_uuid.as_ref(),
                retired.session.as_ref(),
            );
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }
}
