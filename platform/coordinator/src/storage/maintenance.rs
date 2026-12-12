//! Lexicographic IDs belong to the same commit as each maintenance record.
//! These are discovery indexes only; the existing object CAS/deletion guards
//! remain authoritative. Scores are zero, so LIMIT is a hard row bound.
use super::*;

pub(super) const LUA: &str = r#"
local function maintenance_put(key,field,value)
  redis.call('HSET',key,field,value)
  redis.call('ZADD',key .. ':maintenance-ids',0,field)
end
local function maintenance_remove(key,field)
  redis.call('HDEL',key,field)
  redis.call('ZREM',key .. ':maintenance-ids',field)
end
"#;

pub(super) fn script(body: &str) -> String {
    format!("{LUA}{body}")
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Work {
    Artifacts,
    CheckpointCleanups,
    SnapshotPreparations,
    VolumeReferences,
}

type Page = Vec<(Vec<u8>, Option<Vec<u8>>)>;

impl Work {
    pub(crate) const ALL: [Self; 4] = [
        Self::Artifacts,
        Self::CheckpointCleanups,
        Self::SnapshotPreparations,
        Self::VolumeReferences,
    ];
    pub(crate) fn index(self) -> usize {
        self as usize
    }
    fn suffix(self) -> &'static str {
        match self {
            Self::Artifacts => "artifacts",
            Self::CheckpointCleanups => "checkpoint-cleanups",
            Self::SnapshotPreparations => "snapshot-templates",
            Self::VolumeReferences => "volume-references",
        }
    }
}

impl Session {
    #[cfg(test)]
    pub(crate) async fn seed_maintenance_record_for_test(
        &self,
        work: Work,
        id: &str,
        raw: &str,
    ) -> Result<()> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(script("maintenance_put(KEYS[1],ARGV[1],ARGV[2]); return 1"))
            .arg(1)
            .arg(format!("{}:{}", self.store.key, work.suffix()))
            .arg(id)
            .arg(raw);
        let _: u8 = self.store.query(command).await?;
        Ok(())
    }

    /// At most sixteen IDs and values, including stale IDs. An empty page wraps
    /// the caller's cursor. No HSCAN COUNT assumption or discarded page tail.
    pub(crate) async fn maintenance_page(&self, work: Work, after: Option<&[u8]>) -> Result<Page> {
        let mut command = redis::cmd("EVAL");
        command.arg(r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return {0,{}} end
            local ids=redis.call('ZRANGEBYLEX',KEYS[2] .. ':maintenance-ids',ARGV[2],'+','LIMIT',0,16)
            local rows={}
            for _,id in ipairs(ids) do
                local value=redis.call('HGET',KEYS[2],id)
                table.insert(rows,{id,value})
                if not value then redis.call('ZREM',KEYS[2] .. ':maintenance-ids',id) end
            end
            return {1,rows}
        "#).arg(2).arg(&self.store.key).arg(format!("{}:{}",self.store.key,work.suffix()))
            .arg(self.epoch.to_string()).arg(after.map_or_else(|| b"-".to_vec(), |id| [b"(".as_slice(),id].concat()));
        let (active, rows): (u8, Page) = self.store.query(command).await?;
        if active != 1 {
            return Err(Error::Conflict);
        }
        Ok(rows)
    }

    /// Startup only, fenced before the Session is exposed. The hashes remain
    /// authority after a crash/unknown write; reconnects retain atomic indexes.
    pub(super) async fn rebuild_maintenance_indexes(&self) -> Result<()> {
        for work in Work::ALL {
            let key = format!("{}:{}", self.store.key, work.suffix());
            let mut read = redis::cmd("HKEYS");
            read.arg(&key);
            let ids: Vec<Vec<u8>> = self.store.query(read).await?;
            let mut reset = redis::cmd("EVAL");
            reset.arg("if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end; redis.call('DEL',KEYS[2] .. ':maintenance-ids'); return 1")
                .arg(2).arg(&self.store.key).arg(&key).arg(self.epoch.to_string());
            if self.store.query::<u8>(reset).await? != 1 {
                return Err(Error::Conflict);
            }
            for batch in ids.chunks(256) {
                let mut add = redis::cmd("EVAL");
                add.arg("if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end; for i=2,#ARGV do redis.call('ZADD',KEYS[2] .. ':maintenance-ids',0,ARGV[i]) end; return 1")
                    .arg(2).arg(&self.store.key).arg(&key).arg(self.epoch.to_string()).arg(batch);
                if self.store.query::<u8>(add).await? != 1 {
                    return Err(Error::Conflict);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated real Redis; author scale acceptance"]
    async fn maintenance_redis_pages_are_strict_and_rebuild_after_restart_and_epoch_change() {
        let mut rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let session = store.begin(1).await.unwrap();
        for work in Work::ALL {
            let key = format!("{}:{}", store.key, work.suffix());
            for start in (0..100_000).step_by(256) {
                let mut seed = redis::cmd("EVAL");
                seed.arg(script(
                    r#"
                    for i=tonumber(ARGV[1]),tonumber(ARGV[2]) do
                        maintenance_put(KEYS[1],string.format('item-%06d',i),'{}')
                    end
                    return 1
                "#,
                ))
                .arg(1)
                .arg(&key)
                .arg(start)
                .arg((start + 255).min(99_999));
                assert_eq!(store.query::<u8>(seed).await.unwrap(), 1);
            }
            // Same query used by the previous registry/outbox collectors.
            let before_start = std::time::Instant::now();
            let mut before_read = redis::cmd("HVALS");
            before_read.arg(&key);
            let before: Vec<String> = store.query(before_read).await.unwrap();
            assert_eq!(before.len(), 100_000);
            let before_us = before_start.elapsed().as_micros();
            let page_start = std::time::Instant::now();
            let first = session.maintenance_page(work, None).await.unwrap();
            let page_us = page_start.elapsed().as_micros();
            assert_eq!(first.len(), 16);
            println!("maintenance_redis_compare domain={work:?} before_rows={} before_payload_bytes={} before_us={before_us} after_rows={} after_payload_bytes={} after_us={page_us}",before.len(),before.iter().map(String::len).sum::<usize>(),first.len(),first.iter().map(|(id,value)|id.len()+value.as_ref().map_or(0,Vec::len)).sum::<usize>());
            let start = std::time::Instant::now();
            let mut after = None;
            let mut examined = 0;
            let mut reads = 0;
            loop {
                let page = session
                    .maintenance_page(work, after.as_deref())
                    .await
                    .unwrap();
                reads += 1;
                assert!(page.len() <= 16);
                if page.is_empty() {
                    break;
                }
                if let Some(after) = &after {
                    assert!(page[0].0 > *after);
                }
                examined += page.len();
                after = page.last().map(|(id, _)| id.clone());
            }
            assert_eq!(examined, 100_000);
            println!("maintenance_redis domain={work:?} records=100000 max_examined=16 max_selected=16 completed=0 retained=100000 reads={reads} reads_per_round=1 elapsed_us={}", start.elapsed().as_micros());
        }
        // Simulate a restart in the middle of rebuilding discovery indexes.
        let key = format!("{}:artifacts:maintenance-ids", store.key);
        let mut remove = redis::cmd("DEL");
        remove.arg(&key);
        store.query::<u8>(remove).await.unwrap();
        rig.crash();
        rig.start().await;
        let restarted = rig.store().await.begin(1).await.unwrap();
        assert_eq!(
            restarted
                .maintenance_page(Work::Artifacts, None)
                .await
                .unwrap()
                .len(),
            16
        );
        assert!(
            session
                .maintenance_page(Work::Artifacts, None)
                .await
                .is_err(),
            "transport uncertainty or obsolete epoch must not return a page"
        );
        // Atomic removal has no stale ID after a successful task acknowledgement.
        let mut remove = redis::cmd("EVAL");
        remove
            .arg(script("maintenance_remove(KEYS[1],ARGV[1]); return 1"))
            .arg(1)
            .arg(format!("{}:artifacts", store.key))
            .arg("item-000000");
        restarted.store.query::<u8>(remove).await.unwrap();
        assert_eq!(
            restarted
                .maintenance_page(Work::Artifacts, None)
                .await
                .unwrap()[0]
                .0,
            b"item-000001"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn maintenance_binary_cursor_survives_rebuild_and_missing_rows() {
        let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let session = store.begin(1).await.unwrap();
        let key = format!("{}:artifacts", store.key);
        let mut seed = redis::cmd("HSET");
        seed.arg(&key)
            .arg(b"a\xff".as_slice())
            .arg("broken")
            .arg("b")
            .arg("{}");
        store.query::<u8>(seed).await.unwrap();
        session.rebuild_maintenance_indexes().await.unwrap();
        let mut add = redis::cmd("ZADD");
        add.arg(format!("{key}:maintenance-ids")).arg(0).arg("a");
        store.query::<u8>(add).await.unwrap();
        let rows = session
            .maintenance_page(Work::Artifacts, None)
            .await
            .unwrap();
        assert_eq!(rows[0], (b"a".to_vec(), None));
        assert_eq!(rows[1].0, b"a\xff");
        assert_eq!(
            session
                .maintenance_page(Work::Artifacts, Some(&rows[1].0))
                .await
                .unwrap(),
            vec![(b"b".to_vec(), Some(b"{}".to_vec()))]
        );
        assert_eq!(
            session
                .maintenance_page(Work::Artifacts, None)
                .await
                .unwrap()
                .len(),
            2
        );
    }

    async fn dormant(session: &Session, id: &str) -> StoredEnvironment {
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":id,"tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        session
            .register_session(
                Node {
                    id: "node".into(),
                    capacity: spec.resources,
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                    runtime_classes: vec!["runsc".into()],
                },
                "127.0.0.1:9000".into(),
                "127.0.0.1:9001".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let assignment = Assignment {
            environment_id: id.into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: session.next_generation().unwrap(),
            devices: vec![],
        };
        let stored = session.reserve(spec, assignment).await.unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Running;
        record.runtime.ip = Some("10.0.0.2".parse().unwrap());
        record.resources_held = true;
        record.revision = 2;
        session.commit(record.clone()).await.unwrap();
        record.state = EnvironmentState::Paused;
        record.revision = 3;
        record.runtime.ip = None;
        record.resources_held = false;
        record.checkpoint = Some(adx_core::RestorePoint {
            origin: None,
            recovery_profile: Default::default(),
            id: "pause".into(),
            artifact: adx_core::CheckpointArtifact {
                storage: "local".into(),
                scope: String::new(),
                location: format!("/checkpoints/{id}"),
                size_bytes: 1,
            },
            expires_at_unix_seconds: Some(collection::now().unwrap() + 3600),
            source_runtime_id: record.runtime.id.clone(),
        });
        session.commit(record).await.unwrap();
        session.invalidate_node("node", "boot").await.unwrap();
        session.get(id).await.unwrap()
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn maintenance_resume_rechecks_upgrade_version_before_committing() {
        let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let session = store.begin(1).await.unwrap();
        dormant(&session, "paused").await;
        // Pause the write after the resume decision and before its Redis CAS.
        let pending = store
            .publication_prepare(session.epoch(), vec!["environment:paused".into()])
            .await;
        let caller = session.clone();
        let demand = tokio::spawn(async move {
            caller
                .admit_resume("paused", collection::now().unwrap(), "", None)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while session
                .upgrade_index
                .lock()
                .await
                .as_ref()
                .is_none_or(|cache| !cache.index.initialized())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let task = UpgradeTask {
            protocol_version: 3,
            task_id: "upgrade".into(),
            epoch: 1,
            namespace: "test".into(),
            daemonset_uid: "ds".into(),
            target_image: format!("image@sha256:{}", "a".repeat(64)),
            phase: "Active".into(),
            nodes: [(
                "node".into(),
                UpgradeNode {
                    node_id: "node".into(),
                    node_session_id: "boot".into(),
                    pod_uid: "pod".into(),
                    phase: "evacuating".into(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        session.save_upgrade(task, None).await.unwrap();
        drop(pending);
        assert!(matches!(
            demand.await.unwrap().unwrap(),
            ResumeAdmission::Upgrading
        ));
        assert!(session.get("paused").await.unwrap().resume.is_none());
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn maintenance_retirement_rejects_resume_and_renewal_even_without_a_new_result_revision()
    {
        for resume in [true, false] {
            let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
            let store = rig.store().await;
            let session = store.begin(1).await.unwrap();
            let candidate = dormant(&session, "paused").await;
            let mut retired = candidate.result.clone().unwrap();
            retired.state = EnvironmentState::Deleted;
            retired.revision += 1;
            retired.checkpoint = None;
            if resume {
                session
                    .request_resume("paused", collection::now().unwrap())
                    .await
                    .unwrap();
            } else {
                let field = "environment:paused";
                let [raw_header, raw] = store.fields([HEADER.into(), field.into()]).await.unwrap();
                let mut renewed = candidate.clone();
                *renewed
                    .result
                    .as_mut()
                    .unwrap()
                    .checkpoint
                    .as_mut()
                    .unwrap()
                    .expires_at_unix_seconds
                    .as_mut()
                    .unwrap() += 3600;
                assert!(store
                    .object_cas(
                        raw_header.as_deref().unwrap(),
                        &session.header(&raw_header).unwrap(),
                        Some((field, raw.as_deref(), encode(&renewed).unwrap()))
                    )
                    .await
                    .unwrap());
            }
            let current = session.get("paused").await.unwrap();
            assert_eq!(
                candidate.result.as_ref().unwrap().revision,
                current.result.as_ref().unwrap().revision
            );
            assert!(matches!(
                session
                    .commit_expected_retirement(retired, &candidate)
                    .await,
                Err(Error::Conflict)
            ));
            assert_eq!(session.get("paused").await.unwrap(), current);
            assert_eq!(
                session.node_member_page("node", None, 256).await.unwrap(),
                ["paused"]
            );
            assert!(session.checkpoint_cleanups().await.unwrap().is_empty());
        }
    }
}
