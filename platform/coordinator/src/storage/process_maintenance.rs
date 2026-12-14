use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessMaintenance {
    pub owner: String,
    pub node_id: String,
    pub pod_uid: String,
    pub old_session_id: String,
    pub started_at_unix_ms: u64,
}

impl ProcessMaintenance {
    pub(crate) fn expired_at(&self, now: u64) -> bool {
        now.saturating_sub(self.started_at_unix_ms) >= 30 * 60 * 1000
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn process_maintenance_redis_receipts_restart_and_admin_pause() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let proxy =
            crate::rpc::node_failure_tests::redis_proxy::Proxy::all_connections(&redis.url).await;
        let store = RedisStore::connect(&proxy.url, "maintenance", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        let node: Node = serde_json::from_value(serde_json::json!({
            "id":"node", "capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},
            "available":true,"labels":{},"devices":[],"runtime_classes":["runsc"]
        }))
        .unwrap();
        session
            .register_session(
                node.clone(),
                "localhost:1".into(),
                "localhost:2".into(),
                Some(NodeSession {
                    id: "old".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .prepare_process_maintenance(
                    "owner".into(),
                    "node".into(),
                    "pod".into(),
                    Some("wrong")
                )
                .await
                .unwrap_err(),
            Error::Conflict
        );
        let disconnect = async || {
            tokio::time::timeout(Duration::from_secs(2), proxy.gate.reached.notified())
                .await
                .unwrap();
            for task in proxy.tasks.lock().unwrap().drain(..) {
                task.abort();
            }
            proxy.release();
        };
        proxy.hold_matching_response(b"local owner_node=");
        let _ = tokio::join!(
            session.prepare_process_maintenance(
                "owner".into(),
                "node".into(),
                "pod".into(),
                Some("old")
            ),
            disconnect()
        );
        let restored = session.recovered_publication_snapshot().await.unwrap();
        let active = session
            .prepare_process_maintenance("owner".into(), "node".into(), "pod".into(), Some("old"))
            .await
            .unwrap();
        assert_eq!(restored.nodes["node"], active);
        assert_eq!(session.get_node("node").await.unwrap(), active);
        assert!(!active.scheduling_paused && !active.node.available);
        let task = UpgradeTask {
            protocol_version: 3,
            task_id: "pod-upgrade".into(),
            epoch: 1,
            namespace: "test".into(),
            daemonset_uid: "daemonset".into(),
            target_image: format!("image@sha256:{}", "a".repeat(64)),
            phase: "Active".into(),
            nodes: [(
                "node".into(),
                UpgradeNode {
                    node_id: "node".into(),
                    pod_uid: "pod".into(),
                    node_session_id: "old".into(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        assert_eq!(
            session.save_upgrade(task.clone(), None).await.unwrap_err(),
            Error::Conflict
        );
        assert_eq!(
            session
                .prepare_process_maintenance("owner".into(), "node".into(), "pod".into(), None)
                .await
                .unwrap(),
            active
        );
        assert_eq!(
            session
                .prepare_process_maintenance("other".into(), "node".into(), "pod".into(), None)
                .await
                .unwrap_err(),
            Error::Conflict
        );
        let saved = session.invalidate_node("node", "old").await.unwrap();
        assert!(saved.node.session.as_ref().unwrap().routable);
        let session = store.begin(1).await.unwrap();
        assert_eq!(
            session.get_node("node").await.unwrap().process_maintenance,
            active.process_maintenance
        );
        assert_eq!(
            session.save_upgrade(task.clone(), None).await.unwrap_err(),
            Error::Conflict
        );
        session
            .set_node_scheduling("node", true, false)
            .await
            .unwrap();
        session
            .register_session(
                node,
                "localhost:1".into(),
                "localhost:2".into(),
                Some(NodeSession {
                    id: "new".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let registered = session.get_node("node").await.unwrap();
        let heartbeat = registered.session.as_ref().map(|session| (session, true));
        proxy.hold_matching_response(b"redis.call('HDEL',KEYS[3],ARGV[6])");
        let _ = tokio::join!(
            session.finish_process_maintenance(
                "owner",
                "node",
                MaintenanceEnd::Release("new"),
                heartbeat
            ),
            disconnect()
        );
        let restored = session.recovered_publication_snapshot().await.unwrap();
        let (receipt, _) = session
            .finish_process_maintenance("owner", "node", MaintenanceEnd::Release("new"), heartbeat)
            .await
            .unwrap();
        assert_eq!(
            session
                .finish_process_maintenance("owner", "node", MaintenanceEnd::Release("new"), None)
                .await
                .unwrap(),
            (receipt, None)
        );
        assert_eq!(
            session
                .finish_process_maintenance("owner", "node", MaintenanceEnd::Release("wrong"), None)
                .await
                .unwrap_err(),
            Error::Conflict
        );
        let released = session.get_node("node").await.unwrap();
        assert_eq!(restored.nodes["node"], released);
        assert!(released.scheduling_paused && released.process_maintenance.is_none());
        session.snapshot().await.unwrap();
        session.save_upgrade(task, None).await.unwrap();
        assert_eq!(
            session
                .prepare_process_maintenance("new-owner".into(), "node".into(), "pod".into(), None)
                .await
                .unwrap_err(),
            Error::Conflict
        );
        assert_eq!(
            session
                .prepare_process_maintenance("owner".into(), "node".into(), "pod".into(), None)
                .await
                .unwrap_err(),
            Error::Conflict
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessMaintenanceReceipt {
    pub owner: String,
    pub node_id: String,
    pub pod_uid: String,
    pub old_session_id: String,
    pub released_session_id: String,
    pub released_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) abort_reason: Option<MaintenanceAbortReason>,
    #[serde(default)]
    pub(crate) accepting_allocations: bool,
    #[serde(default)]
    pub(crate) admin_scheduling_paused: bool,
    #[serde(default)]
    pub(crate) session_routable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MaintenanceAbortReason {
    Operator,
    Expired,
    PodReplaced,
    NodeUnregistered,
}

impl ProcessMaintenanceReceipt {
    pub(super) fn new(
        maintenance: ProcessMaintenance,
        node: &StoredNode,
        now: u64,
        abort_reason: Option<MaintenanceAbortReason>,
    ) -> Result<Self> {
        let session = node.session.as_ref().ok_or(Error::Conflict)?;
        Ok(Self {
            owner: maintenance.owner,
            node_id: maintenance.node_id,
            pod_uid: maintenance.pod_uid,
            old_session_id: maintenance.old_session_id,
            released_session_id: session.id.clone(),
            released_at_unix_ms: now,
            abort_reason,
            accepting_allocations: node.node.available,
            admin_scheduling_paused: node.scheduling_paused,
            session_routable: session.routable,
        })
    }
}

pub(crate) enum MaintenanceEnd<'a> {
    Release(&'a str),
    Abort(Option<&'a str>),
    Expire,
}

impl Session {
    pub(super) fn maintenance_receipts_key(&self) -> String {
        format!("{}:process_maintenance_receipts", self.store.key)
    }

    pub(super) fn maintenance_owners_key(&self) -> String {
        format!("{}:process_maintenance_owners", self.store.key)
    }

    pub(super) async fn rebuild_maintenance_owners(
        &self,
        nodes: &BTreeMap<String, StoredNode>,
    ) -> Result<()> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                redis.call('DEL',KEYS[2])
                for i=2,#ARGV,2 do redis.call('HSET',KEYS[2],ARGV[i],ARGV[i+1]) end
                return 1
            "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(self.maintenance_owners_key())
            .arg(self.epoch.to_string());
        for node in nodes.values() {
            if let Some(maintenance) = &node.process_maintenance {
                command.arg(&maintenance.owner).arg(&node.node.id);
            }
        }
        if self.store.query::<u8>(command).await? != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) fn node_with_heartbeat(&self, stored: StoredNode) -> StoredNode {
        self.observed_node(&stored.node.id)
            .filter(|live| {
                live.process_maintenance == stored.process_maintenance
                    && live.scheduling_paused == stored.scheduling_paused
                    && live.retirement == stored.retirement
                    && live
                        .session
                        .as_ref()
                        .zip(stored.session.as_ref())
                        .is_some_and(|(live, stored)| {
                            live.id == stored.id && live.sequence >= stored.sequence
                        })
            })
            .unwrap_or(stored)
    }

    async fn maintenance_control(
        &self,
        owner: &str,
        node_field: &str,
    ) -> Result<(
        String,
        Header,
        Option<ProcessMaintenanceReceipt>,
        Option<String>,
    )> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
                return {redis.call('HGET',KEYS[1],'header'),
                        redis.call('HGET',KEYS[2],ARGV[1]),
                        redis.call('HGET',KEYS[1],ARGV[2])}
            "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(self.maintenance_receipts_key())
            .arg(owner)
            .arg(node_field);
        let (raw, receipt, node): (Option<String>, Option<String>, Option<String>) =
            self.store.query(command).await?;
        let header = self.header(&raw)?;
        Ok((
            raw.ok_or(Error::Conflict)?,
            header,
            receipt.as_deref().map(decode).transpose()?,
            node,
        ))
    }

    pub async fn process_maintenance_receipt(
        &self,
        owner: &str,
    ) -> Result<Option<ProcessMaintenanceReceipt>> {
        let (_, _, receipt, _) = self.maintenance_control(owner, "").await?;
        Ok(receipt)
    }

    pub async fn prepare_process_maintenance(
        &self,
        owner: String,
        node_id: String,
        pod_uid: String,
        expected_session_id: Option<&str>,
    ) -> Result<StoredNode> {
        if owner.trim().is_empty() || node_id.trim().is_empty() || pod_uid.trim().is_empty() {
            return Err(Error::Invalid("maintenance identity required".into()));
        }
        if self.process_maintenance_receipt(&owner).await?.is_some() {
            return Err(Error::Conflict);
        }
        let field = format!("node:{node_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, node_value, upgrade_value] = self
                .store
                .fields([HEADER.into(), field.clone(), UPGRADE.into()])
                .await?;
            let header = self.header(&header_value)?;
            let mut node =
                self.node_with_heartbeat(decode(node_value.as_deref().ok_or(Error::NotFound)?)?);
            if let Some(existing) = &node.process_maintenance {
                if existing.owner == owner
                    && existing.pod_uid == pod_uid
                    && expected_session_id
                        .is_none_or(|expected| expected == existing.old_session_id)
                    && !existing.expired_at(adx_core::observation::now_millis()?)
                {
                    return Ok(node);
                }
                return Err(Error::Conflict);
            }
            let session = node.session.as_ref().ok_or(Error::Conflict)?;
            if expected_session_id.is_some_and(|expected| expected != session.id) {
                return Err(Error::Conflict);
            }
            if session.id.is_empty() || !session.routable || node.retirement.is_some() {
                return Err(Error::Conflict);
            }
            if upgrade_value
                .as_deref()
                .map(decode::<UpgradeTask>)
                .transpose()?
                .is_some_and(|task| task.active())
                || node.upgrade_pause.is_some()
            {
                return Err(Error::Conflict);
            }
            node.process_maintenance = Some(ProcessMaintenance {
                owner: owner.clone(),
                node_id: node_id.clone(),
                pod_uid: pod_uid.clone(),
                old_session_id: session.id.clone(),
                started_at_unix_ms: adx_core::observation::now_millis()?,
            });
            node.node.available = false;
            let mut next_header = header.clone();
            next_header.advance()?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[3]) ~= ARGV[4] then return 0 end
                if (redis.call('HGET',KEYS[1],'node-upgrade') or '') ~= ARGV[6] then return 0 end
                if redis.call('HEXISTS',KEYS[2],ARGV[7]) ~= 0 then return 2 end
                local owner_node=redis.call('HGET',KEYS[3],ARGV[7])
                if owner_node and owner_node ~= ARGV[8] then return 2 end
                redis.call('HINCRBY',KEYS[1],'claim-fence',1)
                redis.call('HSET',KEYS[1],'header',ARGV[2],ARGV[3],ARGV[5])
                redis.call('HSET',KEYS[3],ARGV[7],ARGV[8])
                return 1
            "#,
                )
                .arg(3)
                .arg(&self.store.key)
                .arg(self.maintenance_receipts_key())
                .arg(self.maintenance_owners_key())
                .arg(header_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&next_header)?)
                .arg(&field)
                .arg(node_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&node)?)
                .arg(upgrade_value.as_deref().unwrap_or(""))
                .arg(&owner)
                .arg(&node_id);
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await?;
            write.finish(
                applied == 1,
                vec![PublicationValue::Node(
                    node_id.clone(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied == 2 {
                return Err(Error::Conflict);
            }
            if applied == 1 {
                return Ok(node);
            }
        }
        Err(Error::Unavailable(
            "maintenance registration changed; retry".into(),
        ))
    }

    pub(crate) async fn finish_process_maintenance(
        &self,
        owner: &str,
        node_id: &str,
        end: MaintenanceEnd<'_>,
        heartbeat: Option<(&NodeSession, bool)>,
    ) -> Result<(ProcessMaintenanceReceipt, Option<StoredNode>)> {
        let (expected, abort_reason) = match end {
            MaintenanceEnd::Release(session) => (Some(session), None),
            MaintenanceEnd::Abort(session) => (session, Some(MaintenanceAbortReason::Operator)),
            MaintenanceEnd::Expire => (None, Some(MaintenanceAbortReason::Expired)),
        };
        if owner.trim().is_empty() || node_id.trim().is_empty() || expected == Some("") {
            return Err(Error::Invalid("maintenance identity required".into()));
        }
        let field = format!("node:{node_id}");
        for _ in 0..ATTEMPTS {
            let (header_value, mut header, receipt, node_value) =
                self.maintenance_control(owner, &field).await?;
            if let Some(receipt) = receipt {
                if receipt.node_id == node_id
                    && expected.is_none_or(|session| session == receipt.released_session_id)
                    && (matches!(end, MaintenanceEnd::Expire)
                        || abort_reason.is_some() == receipt.abort_reason.is_some())
                {
                    return Ok((receipt, None));
                }
                return Err(Error::Conflict);
            }
            let node_value = node_value.ok_or(Error::NotFound)?;
            let stored: StoredNode = decode(&node_value)?;
            let mut node = self.node_with_heartbeat(stored);
            let maintenance = node.process_maintenance.take().ok_or(Error::Conflict)?;
            let session = node.session.as_ref().ok_or(Error::Conflict)?;
            let now = adx_core::observation::now_millis()?;
            let confirmed = heartbeat.filter(|(observed, _)| {
                observed.id == session.id
                    && observed.routable
                    && session.routable
                    && observed.sequence <= session.sequence
            });
            if maintenance.owner != owner || expected.is_some_and(|expected| expected != session.id)
            {
                return Err(Error::Conflict);
            }
            match end {
                MaintenanceEnd::Release(_)
                    if confirmed.is_none()
                        || maintenance.old_session_id == session.id
                        || maintenance.expired_at(now) =>
                {
                    return Err(Error::Conflict)
                }
                MaintenanceEnd::Expire if !maintenance.expired_at(now) => {
                    return Err(Error::Conflict)
                }
                _ => {}
            }
            node.node.available = !node.scheduling_paused
                && node.retirement.is_none()
                && confirmed.is_some_and(|(_, accepting)| accepting);
            let receipt = ProcessMaintenanceReceipt::new(maintenance, &node, now, abort_reason)?;
            header.advance()?;
            // The receipt and removal are one commit, fenced against registration and admin writes.
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[3]) ~= ARGV[4] then return 0 end
                if redis.call('HEXISTS',KEYS[2],ARGV[6]) ~= 0 then return 0 end
                redis.call('HSET',KEYS[1],'header',ARGV[2],ARGV[3],ARGV[5])
                redis.call('HSET',KEYS[2],ARGV[6],ARGV[7])
                redis.call('HDEL',KEYS[3],ARGV[6])
                return 1
            "#,
                )
                .arg(3)
                .arg(&self.store.key)
                .arg(self.maintenance_receipts_key())
                .arg(self.maintenance_owners_key())
                .arg(header_value)
                .arg(encode(&header)?)
                .arg(&field)
                .arg(node_value)
                .arg(encode(&node)?)
                .arg(owner)
                .arg(encode(&receipt)?);
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    node_id.into(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied {
                return Ok((receipt, Some(node)));
            }
        }
        Err(Error::Unavailable("maintenance changed; retry".into()))
    }
}
