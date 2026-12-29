//! Close admission before reading bounded durable member pages.
use super::*;

#[derive(Clone, Copy)]
pub(crate) enum NodeLoss<'a> {
    Heartbeat,
    Unregistered,
    PodReplacement { maintenance_owner: &'a str },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeFailure {
    pub node: StoredNode,
    pub environments: BTreeMap<String, StoredEnvironment>,
    pub revision: u64,
    pub generation: u64,
    pub after: Option<String>,
}

impl Session {
    /// Close old-session admission before enumerating members. The node bytes
    /// and session token are compared and changed in one atomic commit.
    pub async fn close_node_session(
        &self,
        id: &str,
        session_id: &str,
        unregistered: bool,
    ) -> Result<StoredNode> {
        let loss = if unregistered {
            NodeLoss::Unregistered
        } else {
            NodeLoss::Heartbeat
        };
        self.close_node_session_for(id, session_id, loss).await
    }

    /// Close admission under the loss that caused it. A live process
    /// maintenance absorbs heartbeat loss; otherwise the loss selects the
    /// durable maintenance abort reason and persists its receipt in the same
    /// epoch-fenced commit as the retired node.
    pub(crate) async fn close_node_session_for(
        &self,
        id: &str,
        session_id: &str,
        loss: NodeLoss<'_>,
    ) -> Result<StoredNode> {
        let unregistered = matches!(loss, NodeLoss::Unregistered);
        let field = format!("node:{id}");
        let observed_sequence = self
            .get_node(id)
            .await?
            .session
            .as_ref()
            .map_or(0, |session| session.sequence);
        for _ in 0..ATTEMPTS {
            let [raw_header, old, token] = self
                .store
                .fields([HEADER.into(), field.clone(), format!("node-session:{id}")])
                .await?;
            let header = self.header(&raw_header)?;
            let old = old.ok_or(Error::NotFound)?;
            let mut node: StoredNode = decode(&old)?;
            if node.session.as_ref().is_none_or(|s| s.id != session_id) {
                return Err(Error::Conflict);
            }
            if node
                .retirement
                .as_ref()
                .is_some_and(|r| !unregistered || r.unregistered)
                && token.is_none()
            {
                return Ok(node);
            }
            let now = adx_core::observation::now_millis()?;
            let abort_reason = match loss {
                NodeLoss::Unregistered => MaintenanceAbortReason::NodeUnregistered,
                NodeLoss::PodReplacement { maintenance_owner } => {
                    if node
                        .process_maintenance
                        .as_ref()
                        .is_none_or(|maintenance| maintenance.owner != maintenance_owner)
                    {
                        return Err(Error::Conflict);
                    }
                    MaintenanceAbortReason::PodReplaced
                }
                NodeLoss::Heartbeat => {
                    // A live process maintenance owns this node: heartbeat loss
                    // is not evidence until its budget elapses.
                    if node
                        .process_maintenance
                        .as_ref()
                        .is_some_and(|maintenance| !maintenance.expired_at(now))
                    {
                        return Ok(node);
                    }
                    MaintenanceAbortReason::Expired
                }
            };
            let mut counters = CounterUpdate::load(&self.store, field.clone()).await?;
            if node.last_incident_id.is_none() {
                node.last_incident_id = Some(format!(
                    "node:{id}:{session_id}:{}",
                    self.next_generation()?
                ));
                if !unregistered {
                    counters.value.worker_incidents = counters
                        .value
                        .worker_incidents
                        .checked_add(1)
                        .ok_or(Error::Conflict)?;
                }
            }
            node.retirement = Some(NodeRetirement {
                since_unix_seconds: node
                    .retirement
                    .as_ref()
                    .map_or_else(collection::now, |r| Ok(r.since_unix_seconds))?,
                unregistered: unregistered
                    || node.retirement.as_ref().is_some_and(|r| r.unregistered),
            });
            node.node.available = false;
            let session = node.session.as_mut().ok_or(Error::Conflict)?;
            session.routable = false;
            session.sequence = session.sequence.max(observed_sequence);
            node.checkpoint_gc_fenced = true;
            // Capture the receipt after retirement so it records the post-loss
            // routability and allocation state.
            let receipt = node
                .process_maintenance
                .take()
                .map(|maintenance| {
                    ProcessMaintenanceReceipt::new(maintenance, &node, now, Some(abort_reason))
                })
                .transpose()?;
            counters.prepare_retirement(&self.store).await?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(format!(
                    "{}{}",
                    business_summary::APPLY,
                    r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
                if (redis.call('HGET',KEYS[1],ARGV[5]) or '') ~= ARGV[6] then return 0 end
                local facts=cjson.decode(ARGV[7])
                if (redis.call('HGET',KEYS[2],facts[1]) or '') ~= facts[2] then return 0 end
                if (redis.call('HGET',KEYS[2],facts[4]) or '') ~= facts[5] then return 0 end
                business_apply(KEYS[2],facts)
                redis.call('HSET',KEYS[2],facts[4],facts[6])
                redis.call('HDEL',KEYS[2],facts[1])
                redis.call('HSET',KEYS[1],ARGV[2],ARGV[4])
                redis.call('HDEL',KEYS[1],ARGV[5])
                if ARGV[8] ~= '' then redis.call('HSET',KEYS[1],ARGV[8],ARGV[9]) end
                if ARGV[10] ~= '' then
                    redis.call('HSETNX',KEYS[3],ARGV[10],ARGV[11])
                    redis.call('HDEL',KEYS[4],ARGV[10])
                end
                return 1
            "#
                ))
                .arg(4)
                .arg(&self.store.key)
                .arg(format!("{}:business", self.store.key))
                .arg(self.maintenance_receipts_key())
                .arg(self.maintenance_owners_key())
                .arg(header.epoch.to_string())
                .arg(&field)
                .arg(&old)
                .arg(encode(&node)?)
                .arg(format!("node-session:{id}"))
                .arg(token.as_deref().unwrap_or(""))
                .arg(counters.argument()?)
                // A heartbeat loss keeps the session resumable; a planned
                // departure or Pod replacement retires it durably.
                .arg(if matches!(loss, NodeLoss::Heartbeat) {
                    String::new()
                } else {
                    node_retirement::departure_field(id, session_id)
                })
                .arg(encode(&(id, session_id))?);
            if let Some(receipt) = receipt {
                command.arg(&receipt.owner).arg(encode(&receipt)?);
            } else {
                command.arg("").arg("");
            }
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    id.into(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied {
                return Ok(node);
            }
        }
        Err(Error::Unavailable("node admission changed; retry".into()))
    }

    pub async fn invalidate_node(&self, id: &str, session_id: &str) -> Result<NodeFailure> {
        self.invalidate_node_with_departure(id, session_id, false)
            .await
    }
    pub async fn invalidate_node_with_departure(
        &self,
        id: &str,
        session_id: &str,
        unregistered: bool,
    ) -> Result<NodeFailure> {
        let closed = self
            .close_node_session(id, session_id, unregistered)
            .await?;
        if closed.retirement.is_none() {
            // A live process maintenance absorbed the heartbeat loss: report
            // the unchanged node without touching its members.
            return Ok(NodeFailure {
                node: closed,
                environments: BTreeMap::new(),
                revision: self
                    .store
                    .connection
                    .publication_sequence
                    .load(Ordering::Acquire),
                generation: 0,
                after: None,
            });
        }
        let mut result = self.invalidate_node_page(id, session_id, None).await?;
        while let Some(after) = result.after.take() {
            let page = self
                .invalidate_node_page(id, session_id, Some(&after))
                .await?;
            result.environments.extend(page.environments);
            result.node = page.node;
            result.revision = page.revision;
            result.generation = result.generation.max(page.generation);
            result.after = page.after;
        }
        Ok(result)
    }

    /// Invalidate at most 128 members, returning only this page's confirmed records.
    /// Call close_node_session first. Unknown commits leave publication dirty and
    /// must be resolved through the existing authoritative recovery path.
    pub async fn invalidate_node_page(
        &self,
        id: &str,
        session_id: &str,
        after: Option<&str>,
    ) -> Result<NodeFailure> {
        let ids = self.node_member_page(id, after, 128).await?;
        let next = ids.last().cloned();
        for _ in 0..ATTEMPTS {
            let fields: Vec<_> = [
                HEADER.into(),
                format!("node:{id}"),
                format!("node-session:{id}"),
            ]
            .into_iter()
            .chain(ids.iter().map(|id| format!("environment:{id}")))
            .collect();
            let values = self.store.fields_vec(&fields).await?;
            let raw: BTreeMap<_, _> = fields
                .into_iter()
                .zip(values)
                .filter_map(|(f, v)| v.map(|v| (f, v)))
                .collect();
            let header = self.header(&raw.get(HEADER).cloned())?;
            if raw.contains_key(&format!("node-session:{id}")) {
                return Err(Error::Conflict);
            }
            let mut counters = CounterUpdate::load(&self.store, format!("node:{id}")).await?;
            let node: StoredNode = decode(raw.get(&format!("node:{id}")).ok_or(Error::NotFound)?)?;
            if node.session.as_ref().is_none_or(|s| s.id != session_id) || node.retirement.is_none()
            {
                return Err(Error::Conflict);
            }
            let environments = ids
                .iter()
                .filter_map(|id| {
                    raw.get(&format!("environment:{id}"))
                        .map(|raw| decode::<StoredEnvironment>(raw))
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .filter(|e| e.assignment.node_id == id)
                .map(|e| (e.spec.id.clone(), e))
                .collect();
            let mut saved = NodeFailure {
                node,
                environments,
                revision: self
                    .store
                    .connection
                    .publication_sequence
                    .load(Ordering::Acquire),
                generation: header.generation,
                after: next.clone(),
            };
            let affected: Vec<_> = saved
                .environments
                .values()
                .filter(|record| !record.invalidated && volumes::has_volumes(&record.spec))
                .map(|record| &record.spec)
                .collect();
            let mut catalog = if affected.is_empty() {
                None
            } else {
                let mut catalog = self.volume_slice(affected, []).await?;
                if raw.get(HEADER) != Some(&catalog.header_value) {
                    continue;
                }
                catalog.control = raw.clone();
                Some(catalog)
            };
            let node = &saved.node;
            let incident_id = node.last_incident_id.clone().ok_or(Error::Conflict)?;
            let unregistered = node
                .retirement
                .as_ref()
                .ok_or(Error::Conflict)?
                .unregistered;
            let mut holds = Vec::new();
            let mut writes = vec![(format!("node:{id}"), encode(node)?)];
            for (environment_id, environment) in &mut saved.environments {
                if environment.invalidated
                    || environment
                        .result
                        .as_ref()
                        .is_some_and(|r| r.state == EnvironmentState::Deleted)
                {
                    continue;
                }
                environment.observe_node_loss(&incident_id, unregistered, &mut counters.value)?;
                if volumes::has_volumes(&environment.spec) {
                    catalog
                        .as_mut()
                        .ok_or(Error::Conflict)?
                        .invalidate_execution(environment, session_id)?;
                }
                // A new attempt may have been authorized after the last observed
                // result. Retire that attempt so returning-node cleanup sees it.
                let mut result = environment.effective_record();
                if let Some(execution) = &mut environment.volume_execution {
                    execution.released = true;
                }
                let mut inputs = result.execution_artifacts.clone();
                if result.resources_held {
                    if let Some(snapshot_id) = &environment.spec.snapshot_id {
                        // A detached clone keeps the ID even after a new capture
                        // reuses it. Only a live Restore pin implies a borrowed input.
                        let pin = adx_core::snapshots::Reference::Restore {
                            environment_id: environment_id.clone(),
                        };
                        match self.get_snapshot(snapshot_id).await {
                            Ok(snapshot) if snapshot.references.contains(&pin) => {
                                if !inputs.contains(&snapshot.artifact) {
                                    inputs.push(snapshot.artifact);
                                }
                            }
                            // Match retained_snapshots: absent/deleted catalog
                            // entries cannot add a hold or block node retirement.
                            Ok(_) | Err(Error::NotFound) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    for point in result
                        .checkpoint
                        .iter()
                        .chain(result.snapshot_source.iter())
                    {
                        if !inputs.contains(&point.artifact) {
                            inputs.push(point.artifact.clone());
                        }
                    }
                }
                if !inputs.is_empty() {
                    holds.push((
                        artifacts::hold_key(&environment.assignment),
                        encode(&artifacts::ExecutionHold {
                            assignment: environment.assignment.clone(),
                            artifacts: inputs,
                        })?,
                    ));
                }
                // Losing a node retires execution ownership, not the user's
                // dormancy intent. A paused restore point is awakened on demand.
                let autonomous_recovery = environment.resume.is_none()
                    && environment.recovery.as_ref().is_some_and(|r| r.pending);
                if result.state != EnvironmentState::Paused || autonomous_recovery {
                    result.state = EnvironmentState::Failed;
                }
                result.revision = result.revision.checked_add(1).ok_or(Error::Conflict)?;
                result.resources_held = false;
                result.runtime.ip = None;
                result.restart_pending = false;
                result.last_operation = None;
                if let Some(observation) = result.observation.as_mut() {
                    observation.interruption = None;
                }
                environment.invalidated = true;
                environment.observe_result(&result, &mut counters.value)?;
                environment.result = Some(result);
                environment.track_failure(super::collection::now()?);
                environment.clear_stale_access_observation();
                environment.validate()?;
                writes.push((
                    format!("environment:{environment_id}"),
                    encode(environment)?,
                ));
            }
            if writes
                .iter()
                .all(|(field, value)| raw.get(field) == Some(value))
            {
                return Ok(saved);
            }
            saved.generation = saved
                .environments
                .values()
                .map(|e| e.assignment.generation)
                .max()
                .unwrap_or(header.generation);

            // Validate/encode all data before the script. No fallible decoding or
            // floating point version comparisons occur between its writes.
            let mut expected: BTreeMap<_, _> = writes
                .iter()
                .map(|(field, _)| (field.clone(), raw.get(field).cloned().unwrap_or_default()))
                .collect();
            expected.insert(format!("node-session:{id}"), String::new());
            // Exact node/session and per-record CAS fence this page. A node-wide
            // membership version would also reject unrelated migrations or GC.
            counters.prepare_retirement(&self.store).await?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    format!("{}{}{}", membership::LUA, business_summary::APPLY, r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                local tail=tonumber(ARGV[5])
                if ARGV[6] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[6] then return 0 end
                local expected = cjson.decode(ARGV[2])
                for field,value in pairs(expected) do if (redis.call('HGET',KEYS[1],field) or '') ~= value then return 0 end end
                local facts=cjson.decode(ARGV[3])
                if (redis.call('HGET',KEYS[3],facts[1]) or '') ~= facts[2] then return 0 end
                if (redis.call('HGET',KEYS[3],facts[4]) or '') ~= facts[5] then return 0 end
                business_apply(KEYS[3],facts)
                redis.call('HSET',KEYS[3],facts[4],facts[6])
                redis.call('HDEL',KEYS[3],facts[1])
                local count=tonumber(ARGV[4]); for i=8,7+count*2,2 do environment_put(ARGV[i],ARGV[i+1]) end
                for i=8+count*2,7+(count+tail)*2,2 do redis.call('HSET',KEYS[2],ARGV[i],ARGV[i+1]) end
                local cursor=8+(count+tail)*2
                local volumes=tonumber(ARGV[cursor]); cursor=cursor+1
                for _=1,volumes do
                  if ARGV[cursor+1] == '' then redis.call('HDEL',KEYS[4],ARGV[cursor])
                  else redis.call('HSET',KEYS[4],ARGV[cursor],ARGV[cursor+1]) end
                  cursor=cursor+2
                end
                if ARGV[6] ~= '' then redis.call('HSET',KEYS[1],'header',ARGV[7]) end
                redis.call('HDEL',KEYS[1],ARGV[cursor]); return 1
            "#),
                )
                .arg(4)
                .arg(&self.store.key)
                .arg(format!("{}:input-holds",self.store.key))
                .arg(format!("{}:business",self.store.key))
                .arg(self.volumes_key())
                .arg(self.epoch.to_string())
                .arg(encode(&expected)?)
                .arg(counters.argument()?)
                .arg(writes.len()).arg(holds.len());
            if let Some(catalog) = &catalog {
                command
                    .arg(&catalog.header_value)
                    .arg(encode(&catalog.advanced_header()?)?);
            } else {
                command.arg("").arg("");
            }
            let values = RedisStore::publication_values(
                writes.iter().map(|(f, v)| (f.as_str(), Some(v.as_str()))),
            )?;
            let fields = writes.iter().map(|(f, _)| f.clone()).collect();
            for (field, value) in writes {
                command.arg(field).arg(value);
            }
            let cached_holds = holds
                .iter()
                .map(|(field, value)| {
                    Ok((field.clone(), decode::<artifacts::ExecutionHold>(value)?))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;
            for (field, value) in holds {
                command.arg(field).arg(value);
            }
            let protected = cached_holds
                .values()
                .flat_map(|hold| hold.artifacts.clone())
                .collect::<Vec<_>>();
            let _access = self.store.lock_artifacts(&protected)?;
            if let Some(catalog) = &catalog {
                catalog.append_writes(&mut command)?;
            } else {
                command.arg(0);
            }
            command.arg(format!("node-session:{id}"));
            let write = self.store.publication_write(self.epoch, fields).await;
            let mut inventory_write = self.inspection.begin(format!("holds:{id}")).await;
            inventory_write.begin_write();
            let applied = self.store.query::<u8>(command).await?;
            if applied == 1 {
                inventory_write
                    .finish_holds(id, |inventory| {
                        cached_holds
                            .into_iter()
                            .filter_map(|(id, hold)| inventory.put_hold(id, hold))
                            .collect::<Vec<_>>()
                    })
                    .await;

                write.finish_with_fields(
                    applied == 1,
                    values,
                    catalog
                        .iter()
                        .flat_map(volumes::Catalog::change_fields)
                        .collect(),
                );
                saved.revision = self
                    .store
                    .connection
                    .publication_sequence
                    .load(Ordering::Acquire);
                for (id, env) in &saved.environments {
                    let previous = raw
                        .get(&format!("environment:{id}"))
                        .and_then(|value| decode::<StoredEnvironment>(value).ok());
                    env.log_observation_change(
                        previous
                            .as_ref()
                            .and_then(|env| env.last_interruption.as_ref()),
                    );
                }
                return Ok(saved);
            }
            write.finish_with_fields(false, values, vec![]);
            inventory_write.finish(false, |_| {}).await;
        }
        Err(Error::Unavailable(
            "concurrent node invalidation; retry request".into(),
        ))
    }
}
