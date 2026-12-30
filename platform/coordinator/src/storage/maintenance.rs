//! Index records in insertion order. A page ends at a fixed sequence even
//! when new IDs sort before existing ones. Object CAS remains authoritative.
use super::*;
use std::{collections::VecDeque, sync::Mutex as StdMutex};

/// Each live ID belongs to exactly one set. Arrivals and visited IDs wait
/// for the next pass. Publication removes IDs immediately from either set.
/// Persistent sets let a rebuild capture the unvisited IDs under a short
/// lock. The live index never walks removed keys.
pub(crate) struct PendingIds<K> {
    current: im::OrdSet<K>,
    next: im::OrdSet<K>,
}
impl<K> Default for PendingIds<K> {
    fn default() -> Self {
        Self {
            current: im::OrdSet::new(),
            next: im::OrdSet::new(),
        }
    }
}
impl<K: Ord + Clone> PendingIds<K> {
    pub(crate) fn insert(&mut self, key: K) {
        if !self.current.contains(&key) {
            self.next.insert(key);
        }
    }
    pub(crate) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q)
    where
        K: std::borrow::Borrow<Q>,
    {
        if self.current.remove(key).is_none() {
            self.next.remove(key);
        }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.current.is_empty() && self.next.is_empty()
    }
    pub(crate) fn unvisited(&self) -> im::OrdSet<K> {
        self.current.clone()
    }

    // Run on the private, rebuilt index. Only a still-pending ID from
    // the interrupted pass can precede new arrivals, regardless of sort order.
    pub(crate) fn resume_pass(&mut self, unvisited: &im::OrdSet<K>) {
        for key in unvisited {
            if self.next.is_empty() {
                break;
            }
            if let Some(live) = self.next.remove(key) {
                self.current.insert(live);
            }
        }
    }

    pub(crate) fn begin_pass(&mut self) {
        if self.current.is_empty() {
            std::mem::swap(&mut self.current, &mut self.next);
        }
    }
    pub(crate) fn visit(&mut self) -> Option<K> {
        let key = self.current.remove_min()?;
        self.next.insert(key.clone());
        Some(key)
    }
    pub(crate) fn finished(&self) -> bool {
        self.current.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn reset(&mut self) {
        self.next.extend(std::mem::take(&mut self.current));
    }
}

// Keep a full 16-row reconciliation page even during sustained releases.
// At most 15 priority keys leave at least one deletion attempt for the scan.
const PRIORITY: usize = 15;
const RETRY_DELAY: Duration = Duration::from_secs(5);
// Bound memory during a prolonged backend outage. Excess keys stay in the
// durable registry and are still visited by the rotating scan.
const MAX_PENDING: usize = 131_072;
const MAX_KEY_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
pub(super) struct ReleasedArtifacts {
    // Reuse the fenced startup read until both reference views are ready.
    initial: Vec<Vec<u8>>,
    ready: Arc<tokio::sync::Notify>,
    order: VecDeque<(Arc<str>, tokio::time::Instant)>,
    retry: VecDeque<(Arc<str>, tokio::time::Instant)>,
    catch_up: u8,
    overflow: u64,
    pending: BTreeSet<Arc<str>>,
    bytes: usize,
}

impl ReleasedArtifacts {
    pub(super) fn enqueue(&mut self, key: Arc<str>) {
        self.push(key, false);
    }

    fn push(&mut self, key: Arc<str>, retry: bool) {
        if self.pending.contains(&key) {
            return;
        }
        if self.pending.len() >= MAX_PENDING || self.bytes + key.len() > MAX_KEY_BYTES {
            // Finish this partial pass and a complete one. The missed row
            // may already be behind the cursor. No unbounded spill buffer.
            self.catch_up = 2;
            self.overflow += 1;
            self.ready.notify_one();
            return;
        }
        self.pending.insert(key.clone());
        self.bytes += key.len();
        let entry = (key, tokio::time::Instant::now());
        if retry {
            if self.retry.is_empty() {
                self.ready.notify_one();
            }
            self.retry.push_back(entry);
        } else {
            self.order.push_back(entry);
            self.ready.notify_one();
        }
    }
}

pub(super) type Releases = Arc<StdMutex<ReleasedArtifacts>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReleaseMode {
    Notified,
    Periodic,
    // Explicit collection retries immediately and reports partial failures.
    Manual,
}

/// Return busy or unconfirmed work to the tail, even when the RPC is cancelled.
pub(crate) struct ReleaseBatch {
    scan: bool,
    queue: Releases,
    keys: Vec<Arc<str>>,
}
impl ReleaseBatch {
    /// After the read, cover the whole page. A cancelled fallback row has
    /// already advanced the cursor and would otherwise wait for a full pass.
    pub(crate) fn track_page(&mut self, rows: &mut Vec<(String, String)>, mode: ReleaseMode) {
        if self.scan && mode != ReleaseMode::Manual {
            // The registry may return a queued ID that was not taken for
            // this batch. In particular it cannot bypass a retry deadline.
            let queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            rows.retain(|(key, _)| !queue.pending.contains(key.as_str()));
        }
        self.keys.clear();
        self.keys
            .extend(rows.iter().map(|(key, _)| Arc::<str>::from(key.as_str())));
    }

    pub(crate) fn complete(&mut self, key: &str) {
        self.keys.retain(|k| k.as_ref() != key);
    }
}
impl Drop for ReleaseBatch {
    fn drop(&mut self) {
        if !self.keys.is_empty() {
            let mut queue = self.queue.lock().expect("artifact releases poisoned");
            for key in self.keys.drain(..) {
                queue.push(key, true);
            }
        }
    }
}

impl Session {
    pub(crate) fn enqueue_release(&self, key: Arc<str>) {
        self.releases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .enqueue(key);
    }

    pub(crate) async fn wait_for_releases(&self) {
        loop {
            let (ready, deadline) = {
                let queue = self
                    .releases
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !queue.order.is_empty() || queue.catch_up > 0 {
                    return;
                }
                (
                    queue.ready.clone(),
                    queue.retry.front().map(|(_, at)| *at + RETRY_DELAY),
                )
            };
            if let Some(deadline) = deadline {
                if deadline <= tokio::time::Instant::now() {
                    return;
                }
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => return,
                    _ = ready.notified() => {}
                }
            } else {
                ready.notified().await;
            }
        }
    }

    pub(crate) fn take_releases(&self, mode: ReleaseMode) -> ReleaseBatch {
        let mut queue = self
            .releases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scan = mode != ReleaseMode::Notified || queue.catch_up > 0;
        let limit = if scan { PRIORITY } else { PRIORITY + 1 };
        let mut keys = Vec::with_capacity(PRIORITY + 16);
        // Alternate when both queues have work so neither can starve.
        let now = tokio::time::Instant::now();
        while keys.len() < limit {
            let due = queue
                .retry
                .front()
                .is_some_and(|(_, at)| mode == ReleaseMode::Manual || now >= *at + RETRY_DELAY);
            let entry = if due && (queue.order.is_empty() || keys.len().is_multiple_of(2)) {
                queue.retry.pop_front()
            } else {
                queue.order.pop_front()
            };
            let Some((key, _)) = entry else {
                break;
            };
            queue.pending.remove(&key);
            queue.bytes -= key.len();
            keys.push(key);
        }
        let oldest_ms = queue
            .order
            .front()
            .into_iter()
            .chain(queue.retry.front())
            .map(|(_, time)| time.elapsed().as_millis() as u64)
            .max()
            .unwrap_or_default();
        let pending = queue.pending.len();
        let retry = queue.retry.len();
        let overflow = queue.overflow;
        drop(queue);
        adx_observability::debug!(
            pending,
            retry,
            overflow,
            oldest_ms,
            "artifact release queue"
        );
        ReleaseBatch {
            scan,
            queue: self.releases.clone(),
            keys,
        }
    }
}

pub(super) const LUA: &str = r#"
local function maintenance_index(key,field,idle)
  local index=key .. ':maintenance-ids'
  if idle then
    redis.call('ZREM',index,field)
  elseif not redis.call('ZSCORE',index,field) then
    redis.call('ZADD',index,redis.call('INCR',index .. ':next'),field)
  end
end
local function maintenance_put(key,field,value,idle)
  redis.call('HSET',key,field,value)
  maintenance_index(key,field,idle)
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

/// Both sequence numbers survive removal of the corresponding rows.
#[derive(Clone)]
pub(crate) struct PageCursor {
    pub(super) after: u64,
    pub(super) end: u64,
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

    #[cfg(test)]
    pub(crate) async fn maintenance_page(
        &self,
        work: Work,
        cursor: &mut Option<PageCursor>,
    ) -> Result<Page> {
        self.maintenance_rows(work, cursor, None).await
    }

    /// Read 16 released keys or 15 plus 16 registry rows. Only the
    /// insertion-order page advances the cursor, including any overlapping IDs.
    pub(crate) async fn maintenance_rows(
        &self,
        work: Work,
        cursor: &mut Option<PageCursor>,
        releases: Option<&ReleaseBatch>,
    ) -> Result<Page> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return {0,{},false,false} end
            local index=KEYS[2] .. ':maintenance-ids'
            local rows,seen={},{}
            local function visit(id)
                if seen[id] then return end
                seen[id]=true
                local value=redis.call('HGET',KEYS[2],id)
                table.insert(rows,{id,value})
                if not value then redis.call('ZREM',index,id) end
            end
            for i=4,#ARGV do visit(ARGV[i]) end
            local last=ARGV[3]
            if ARGV[2]=='' then return {1,rows,false,false} end
            if ARGV[2]=='-inf' then last=redis.call('ZREVRANGE',index,0,0,'WITHSCORES')[2] end
            if not last then return {1,rows,false,false} end
            local page=redis.call('ZRANGEBYSCORE',index,ARGV[2],last,'WITHSCORES','LIMIT',0,16)
            for i=1,#page,2 do visit(page[i]) end
            return {1,rows,last,page[#page] or false}
        "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:{}", self.store.key, work.suffix()))
            .arg(self.epoch.to_string());
        let scan = releases.is_none_or(|batch| batch.scan);
        if !scan {
            command.arg("").arg("");
        } else if let Some(position) = cursor {
            command
                .arg(format!("({}", position.after))
                .arg(position.end);
        } else {
            command.arg("-inf").arg("");
        }
        if let Some(releases) = releases {
            for key in &releases.keys {
                command.arg(key.as_ref());
            }
        }
        type Reply = (u8, Page, Option<u64>, Option<u64>);
        let (active, rows, end, after): Reply = self.store.query(command).await?;
        if active != 1 {
            return Err(Error::Conflict);
        }
        if scan {
            *cursor = after.zip(end).map(|(after, end)| PageCursor { after, end });
            if cursor.is_none() && releases.is_some() {
                let mut queue = self
                    .releases
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.catch_up = queue.catch_up.saturating_sub(1);
            }
        }
        Ok(rows)
    }

    /// A new primary has no release notifications from the previous process.
    /// Take persistent reference views once, then rebuild outside both locks.
    pub(crate) async fn recover_artifact_releases(&self) -> Result<()> {
        let ids = std::mem::take(
            &mut self
                .releases
                .lock()
                .expect("artifact releases poisoned")
                .initial,
        );
        if ids.is_empty() {
            return Ok(());
        }
        let views = self.inspection_reference_views(None).await?;
        let releases = self.releases.clone();
        tokio::task::spawn_blocking(move || {
            for raw in ids {
                let Ok(key) = String::from_utf8(raw) else {
                    continue;
                };
                let Some(identity) = artifacts::Identity::from_redis_key(&key) else {
                    continue;
                };
                if !views.environments.artifacts.contains_key(&identity)
                    && !views.inventory.artifacts.contains_key(&identity)
                {
                    releases
                        .lock()
                        .expect("artifact releases poisoned")
                        .enqueue(key.into());
                }
            }
        })
        .await
        .map_err(|_| Error::Unavailable("artifact release recovery failed".into()))?;
        Ok(())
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
            reset.arg("if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end; redis.call('DEL',KEYS[2] .. ':maintenance-ids',KEYS[2] .. ':maintenance-ids:next'); return 1")
                .arg(2).arg(&self.store.key).arg(&key).arg(self.epoch.to_string());
            if self.store.query::<u8>(reset).await? != 1 {
                return Err(Error::Conflict);
            }
            // Redis iteration order is sufficient. The assigned sequence
            // defines this primary's scan order, independently of key names.
            for batch in ids.chunks(if matches!(work, Work::SnapshotPreparations) {
                16
            } else {
                256
            }) {
                let active;
                let batch = if matches!(work, Work::SnapshotPreparations) {
                    let mut read = redis::cmd("HMGET");
                    read.arg(&key).arg(batch);
                    let templates: Vec<Option<Vec<u8>>> = self.store.query(read).await?;
                    active = batch
                        .iter()
                        .zip(templates)
                        .filter_map(|(id, raw)| {
                            let idle = raw
                                .as_deref()
                                .and_then(|v| std::str::from_utf8(v).ok())
                                .and_then(|v| {
                                    decode::<adx_core::snapshot_preparation::SnapshotTemplate>(v)
                                        .ok()
                                })
                                .is_some_and(|t| {
                                    t.id.as_bytes() == id && snapshot_preparation::idle_template(&t)
                                });
                            (!idle).then(|| id.clone())
                        })
                        .collect::<Vec<_>>();
                    if active.is_empty() {
                        continue;
                    }
                    active.as_slice()
                } else {
                    batch
                };
                let mut add = redis::cmd("EVAL");
                add.arg(script(
                    r#"
                    if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                    for i=3,#ARGV do
                        local idle=false
                        if ARGV[2]=='volume-references' then
                            local ok,refs=pcall(cjson.decode,redis.call('HGET',KEYS[2],ARGV[i]))
                            idle=ok and type(refs)=='table' and refs.active==true
                        end
                        maintenance_index(KEYS[2],ARGV[i],idle)
                    end
                    return 1
                "#,
                ))
                .arg(2)
                .arg(&self.store.key)
                .arg(&key)
                .arg(self.epoch.to_string())
                .arg(work.suffix())
                .arg(batch);
                if self.store.query::<u8>(add).await? != 1 {
                    return Err(Error::Conflict);
                }
            }
            if matches!(work, Work::Artifacts) {
                self.releases
                    .lock()
                    .expect("artifact releases poisoned")
                    .initial = ids;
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
            let first = session.maintenance_page(work, &mut None).await.unwrap();
            let page_us = page_start.elapsed().as_micros();
            assert_eq!(first.len(), 16);
            println!("maintenance_redis_compare domain={work:?} before_rows={} before_payload_bytes={} before_us={before_us} after_rows={} after_payload_bytes={} after_us={page_us}",before.len(),before.iter().map(String::len).sum::<usize>(),first.len(),first.iter().map(|(id,value)|id.len()+value.as_ref().map_or(0,Vec::len)).sum::<usize>());
            let start = std::time::Instant::now();
            let mut cursor = None;
            let mut after = None;
            let mut examined = 0;
            let mut reads = 0;
            loop {
                let page = session.maintenance_page(work, &mut cursor).await.unwrap();
                reads += 1;
                assert!(page.len() <= 16);
                if page.is_empty() {
                    assert!(cursor.is_none());
                    break;
                }
                if let Some(after) = &after {
                    assert!(page[0].0 > *after);
                }
                examined += page.len();
                after = page.last().map(|(id, _)| id.clone());
            }
            assert_eq!(examined, 100_000);
            assert_eq!(reads, 6251);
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
                .maintenance_page(Work::Artifacts, &mut None)
                .await
                .unwrap()
                .len(),
            16
        );
        assert!(
            session
                .maintenance_page(Work::Artifacts, &mut None)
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
        let mut score = redis::cmd("ZSCORE");
        score.arg(&key).arg("item-000000");
        assert_eq!(
            restarted.store.query::<Option<u64>>(score).await.unwrap(),
            None
        );
        assert_eq!(
            restarted
                .maintenance_page(Work::Artifacts, &mut None)
                .await
                .unwrap()
                .len(),
            16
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
            .maintenance_page(Work::Artifacts, &mut None)
            .await
            .unwrap();
        assert_eq!(rows[0], (b"a".to_vec(), None));
        assert!(rows.iter().any(|(id, _)| id == b"a\xff"));
        assert_eq!(
            session
                .maintenance_page(Work::Artifacts, &mut Some(PageCursor { after: 1, end: 2 }))
                .await
                .unwrap(),
            rows[2..].to_vec()
        );
        assert_eq!(
            session
                .maintenance_page(Work::Artifacts, &mut None)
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
        record.runtime.control_token_hash = Some([1; 32]);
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

#[cfg(test)]
mod release_tests {
    use super::*;
    use adx_core::snapshots::Snapshot;

    #[tokio::test]
    #[ignore = "requires isolated Redis"]
    async fn ownerfs_priority_release_and_restart_use_physical_registry_keys() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let scope = "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-3333-4333-8333-aaaaaaaaaaaa";
        let released = adx_core::CheckpointArtifact {
            storage: "old-alias".into(),
            scope: scope.into(),
            location: "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa".into(),
            size_bytes: 1,
        };
        let mut live = released.clone();
        live.scope = "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-4444-4444-8444-aaaaaaaaaaaa".into();
        for a in [&released, &live] {
            session
                .seed_maintenance_record_for_test(
                    Work::Artifacts,
                    &artifact_key(a),
                    &encode(a).unwrap(),
                )
                .await
                .unwrap();
        }

        let mut references = inspection::references::References::tracking(session.releases.clone());
        let mut renamed_release = released.clone();
        renamed_release.storage = "new-alias".into();
        references.replace([], [renamed_release.clone()]);
        references.replace([renamed_release], []);
        let mut batch = session.take_releases(ReleaseMode::Notified);
        assert!(!batch.scan);
        let rows = session
            .maintenance_rows(Work::Artifacts, &mut None, Some(&batch))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, artifact_key(&released).as_bytes());
        assert_eq!(
            rows[0].1.as_deref(),
            Some(encode(&released).unwrap().as_bytes())
        );
        batch.keys.clear();

        // A new process has only the registry and durable snapshot. The live
        // artifact matches by scope even though its snapshot uses a new alias.
        let mut renamed_live = live.clone();
        renamed_live.storage = "new-alias".into();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"source", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
            "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        session
            .publish_snapshot(
                Snapshot::new(
                    "live".into(),
                    vec![],
                    spec,
                    "node".into(),
                    "source-1".into(),
                    renamed_live,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let next = redis.store().await.begin(1).await.unwrap();
        next.refresh_inspection_inventory().await.unwrap();
        next.recover_artifact_releases().await.unwrap();
        let batch = next.take_releases(ReleaseMode::Notified);
        assert!(!batch.scan);
        assert_eq!(
            batch.keys.as_slice(),
            &[Arc::<str>::from(artifact_key(&released))]
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis"]
    async fn maintenance_due_retries_share_a_batch_with_new_releases() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        tokio::time::pause();
        {
            let mut queue = session.releases.lock().unwrap();
            for i in 0..16 {
                queue.push(format!("retry-{i}").into(), true);
            }
        }
        assert!(session.take_releases(ReleaseMode::Notified).keys.is_empty());
        tokio::time::advance(RETRY_DELAY).await;
        for i in 0..16 {
            session.enqueue_release(format!("new-{i}").into());
        }
        for _ in 0..2 {
            let mut batch = session.take_releases(ReleaseMode::Notified);
            assert_eq!(
                batch.keys.iter().filter(|k| k.starts_with("new-")).count(),
                8
            );
            assert_eq!(
                batch
                    .keys
                    .iter()
                    .filter(|k| k.starts_with("retry-"))
                    .count(),
                8
            );
            batch.keys.clear();
        }
        assert!(session.take_releases(ReleaseMode::Notified).keys.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis"]
    async fn maintenance_overflow_accelerates_complete_pass_and_respects_limits() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let mut cursor = None;
        for i in 0..32 {
            session
                .seed_maintenance_record_for_test(Work::Artifacts, &format!("a-{i:02}"), "{}")
                .await
                .unwrap();
        }
        session
            .maintenance_page(Work::Artifacts, &mut cursor)
            .await
            .unwrap();
        {
            let mut queue = session.releases.lock().unwrap();
            for i in 0..MAX_KEY_BYTES / 512 {
                queue.enqueue(format!("{i:0512}").into());
            }
            assert_eq!(queue.bytes, MAX_KEY_BYTES);
            queue.enqueue("a-00".into());
            assert_eq!(queue.overflow, 1);
            assert_eq!(queue.pending.len(), 65536);
        }
        let mut found = false;
        for _ in 0..5 {
            let mut batch = session.take_releases(ReleaseMode::Notified);
            assert!(batch.scan);
            let rows = session
                .maintenance_rows(Work::Artifacts, &mut cursor, Some(&batch))
                .await
                .unwrap();
            assert!(rows.len() <= 31);
            found |= rows.iter().any(|(key, _)| key == b"a-00");
            batch.keys.clear();
        }
        assert!(found);
        assert!(!session.take_releases(ReleaseMode::Notified).scan);
    }
}
