use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessMaintenance {
    pub owner: String,
    pub node_id: String,
    pub pod_uid: String,
    pub old_session_id: String,
    pub started_at_unix_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn process_maintenance_redis_receipts_restart_and_admin_pause() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = RedisStore::connect(&redis.url, "maintenance", Duration::from_secs(5))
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
        let active = session
            .prepare_process_maintenance("owner".into(), "node".into(), "pod".into(), Some("old"))
            .await
            .unwrap();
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
        assert!(saved.nodes["node"].session.as_ref().unwrap().routable);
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
        let receipt = session
            .release_process_maintenance("owner", "node", "new")
            .await
            .unwrap();
        assert_eq!(
            session
                .release_process_maintenance("owner", "node", "new")
                .await
                .unwrap(),
            receipt
        );
        assert_eq!(
            session
                .release_process_maintenance("owner", "node", "wrong")
                .await
                .unwrap_err(),
            Error::Conflict
        );
        let released = session.get_node("node").await.unwrap();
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
}

const RECEIPTS: &str = "process_maintenance_receipts";

fn unix_ms() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis().try_into().map_err(|_| Error::Conflict))
        .map_err(|_| Error::Conflict)?
}

impl Session {
    pub async fn process_maintenance_receipt(
        &self,
        owner: &str,
    ) -> Result<Option<ProcessMaintenanceReceipt>> {
        let key = format!("{}:{RECEIPTS}", self.store.key);
        let mut command = redis::cmd("HGET");
        command.arg(key).arg(owner);
        let value: Option<String> = self.store.query(command).await?;
        value.map(|raw| decode(&raw)).transpose()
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
            let values = self.store.raw().await?;
            let [header_value, node_value, upgrade_value] = self
                .store
                .fields([HEADER.into(), field.clone(), UPGRADE.into()])
                .await?;
            let header = self.header(&header_value)?;
            if values.get(HEADER) != header_value.as_ref() {
                continue;
            }
            for (key, value) in &values {
                if key.starts_with("node:") && key != &field {
                    let other: StoredNode = decode(value)?;
                    if other
                        .process_maintenance
                        .is_some_and(|pm| pm.owner == owner)
                    {
                        return Err(Error::Conflict);
                    }
                }
            }
            node_value.as_deref().ok_or(Error::NotFound)?;
            let mut node = self.get_node(&node_id).await?;
            if let Some(existing) = &node.process_maintenance {
                if existing.owner == owner && existing.pod_uid == pod_uid {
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
                started_at_unix_ms: unix_ms()?,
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
                redis.call('HSET',KEYS[1],'header',ARGV[2],ARGV[3],ARGV[5])
                return 1
            "#,
                )
                .arg(2)
                .arg(&self.store.key)
                .arg(format!("{}:{RECEIPTS}", self.store.key))
                .arg(header_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&next_header)?)
                .arg(&field)
                .arg(node_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&node)?)
                .arg(upgrade_value.as_deref().unwrap_or(""))
                .arg(&owner);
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

    pub async fn release_process_maintenance(
        &self,
        owner: &str,
        node_id: &str,
        expected_session_id: &str,
    ) -> Result<ProcessMaintenanceReceipt> {
        if let Some(receipt) = self.process_maintenance_receipt(owner).await? {
            if receipt.node_id == node_id && receipt.released_session_id == expected_session_id {
                return Ok(receipt);
            }
            return Err(Error::Conflict);
        }
        let field = format!("node:{node_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, node_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let header = self.header(&header_value)?;
            node_value.as_deref().ok_or(Error::NotFound)?;
            let mut node = self.get_node(node_id).await?;
            let maintenance = node.process_maintenance.clone().ok_or(Error::Conflict)?;
            if maintenance.owner != owner
                || maintenance.old_session_id == expected_session_id
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != expected_session_id || !s.routable)
            {
                return Err(Error::Conflict);
            }
            node.process_maintenance = None;
            node.node.available = !node.scheduling_paused;
            let receipt = ProcessMaintenanceReceipt {
                owner: owner.into(),
                node_id: node_id.into(),
                pod_uid: maintenance.pod_uid,
                old_session_id: maintenance.old_session_id,
                released_session_id: expected_session_id.into(),
                released_at_unix_ms: unix_ms()?,
            };
            let mut next_header = header.clone();
            next_header.advance()?;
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
                return 1
            "#,
                )
                .arg(2)
                .arg(&self.store.key)
                .arg(format!("{}:{RECEIPTS}", self.store.key))
                .arg(header_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&next_header)?)
                .arg(&field)
                .arg(node_value.as_deref().ok_or(Error::Conflict)?)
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
                vec![PublicationValue::Node(node_id.into(), Some(Arc::new(node)))],
            );
            if applied {
                return Ok(receipt);
            }
            if let Some(receipt) = self.process_maintenance_receipt(owner).await? {
                if receipt.node_id == node_id && receipt.released_session_id == expected_session_id
                {
                    return Ok(receipt);
                }
                return Err(Error::Conflict);
            }
        }
        Err(Error::Unavailable(
            "maintenance release changed; retry".into(),
        ))
    }
}
