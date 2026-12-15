//! Deployment-owned Execd trees. A checkpoint can select a digest, never a host path.
use adx_checkpoint_storage::{
    cache::usage,
    execd::{Policy, HEADER, MAX_ELF},
    CheckpointAccess,
};
use adx_core::{runtime_profile::Bootstrap, Error, Result};
use futures_util::future::{BoxFuture, FutureExt, WeakShared};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

pub(crate) const PREPARATION_TTL: Duration = Duration::from_secs(60);

/// Identity of the ELF verified for this capture or restore.
#[derive(Clone)]
pub struct VerifiedTree {
    digest: String,
    identity: String,
}

impl VerifiedTree {
    pub(crate) fn recheck(&self, bind: &Bootstrap) -> Result<String> {
        let path = crate::sandboxd::recovery::execd_path(bind)?;
        if Some(self.digest.as_str()) != bind.execd_digest()
            || file_id(&path.metadata().map_err(io)?) != self.identity
        {
            return Err(invalid());
        }
        Ok(self.digest.clone())
    }
}

type Flight = WeakShared<BoxFuture<'static, Result<Option<VerifiedTree>>>>;
type Flights = Mutex<BTreeMap<(String, String, bool), Flight>>;

pub struct History {
    root: PathBuf,
    current: Bootstrap,
    policy: Arc<Policy>,
    flights: Flights,
    slots: Semaphore,
    #[cfg(test)]
    operations: std::sync::atomic::AtomicUsize,
    cache: Cache,
    // A reusable local snapshot can outlive its creating controller.
    snapshots: Mutex<BTreeMap<String, Arc<()>>>,
}

#[derive(Default)]
struct Entry {
    pin: Arc<()>,
    bytes: u64,
    // Count all historical bytes. Only our own installations become evictable
    // after reconciliation has accounted for the previous process's mounts.
    awaiting_inventory: bool,
    last_use: Option<Instant>,
    protected: bool,
    evicting: bool,
    last_sweep: Option<Instant>,
    receipts: BTreeMap<(String, u64), (Instant, VerifiedTree)>,
}

impl Entry {
    fn eligible_use(&self, now: Instant) -> Option<Instant> {
        self.last_use.filter(|at| {
            self.bytes > 0
                && Arc::strong_count(&self.pin) == 1
                && !self.protected
                && !self.awaiting_inventory
                && !self.evicting
                && now.duration_since(*at) >= PREPARATION_TTL
        })
    }
}

type Cache = Arc<Mutex<BTreeMap<String, Entry>>>;

fn quarantine(root: &Path, cache: &Cache, victim: &str) -> Result<PathBuf> {
    let quarantine = root
        .join("execd")
        .join(format!(".remove-{}", uuid::Uuid::new_v4()));
    let moved = fs::rename(root.join("execd").join(victim), &quarantine);
    // Retire the old marker before another installation can claim this digest.
    if moved.is_ok() {
        let _ = fs::remove_file(marker(root, victim));
    }
    let mut entries = cache.lock().map_err(io)?;
    let entry = entries.get_mut(victim).ok_or_else(invalid)?;
    entry.evicting = false;
    if moved.is_ok() {
        entry.bytes = 0;
    }
    moved.map_err(io)?;
    Ok(quarantine)
}

// Reserve space and quarantine victims on a blocking thread. No filesystem
// operation runs under the shared metadata lock.
fn cache_install(
    root: &Path,
    cache: &Cache,
    budget: u64,
    digest: &str,
    data: &[u8],
) -> Result<Option<VerifiedTree>> {
    let size = (data.len() - HEADER) as u64;
    if size > budget {
        return Err(io("artifact exceeds cache budget"));
    }
    let limit = budget - size;
    let mut goal = limit;
    loop {
        let victim = {
            let mut entries = cache.lock().map_err(io)?;
            let now = Instant::now();
            let used = usage(
                entries
                    .iter()
                    .map(|(id, e)| (id.as_str(), e.bytes, e.eligible_use(now))),
            );
            if used.bytes <= goal || (used.oldest.is_none() && used.bytes <= limit) {
                entries.entry(digest.into()).or_default().bytes = size;
                break;
            }
            goal = limit.saturating_sub(budget / 5);
            let (id, _) = used
                .oldest
                .ok_or_else(|| io("Execd cache pinned or full"))?;
            let key = id.to_owned();
            entries.get_mut(&key).ok_or_else(invalid)?.evicting = true;
            key
        };
        fs::remove_dir_all(quarantine(root, cache, &victim)?).map_err(io)?;
    }
    let result = install(
        &root.join("execd").join(digest),
        &root.join("execd-headers").join(digest),
        digest,
        data,
    );
    if result.is_err() {
        cache
            .lock()
            .map_err(io)?
            .entry(digest.into())
            .or_default()
            .bytes = 0;
    }
    result
}

// The marker lives outside the guest tree. Replacing a downloaded file with a
// deployment changes its inode, so it can no longer be reclaimed as a download.
fn marker(root: &Path, digest: &str) -> PathBuf {
    root.join("execd-headers").join(format!("{digest}.cached"))
}

fn file_id(info: &fs::Metadata) -> String {
    format!(
        "{}:{}:{}:{}",
        info.dev(),
        info.ino(),
        info.ctime(),
        info.ctime_nsec()
    )
}

fn inventory(root: &Path, current: &str) -> Result<Cache> {
    let mut entries = BTreeMap::new();
    for entry in fs::read_dir(root.join("execd")).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .filter(|s| *s != current && adx_core::checkpoint::is_sha256(s))
        else {
            continue;
        };
        trusted(&entry.path(), true)?;
        let elf = entry.path().join("usr/local/bin/adx-execd");
        trusted(&elf, false)?;
        let info = elf.metadata().map_err(io)?;
        let owned = read_file(&marker(root, id), 128).is_ok_and(|s| s == file_id(&info).as_bytes());
        entries.insert(
            id.into(),
            Entry {
                bytes: info.len(),
                protected: !owned,
                awaiting_inventory: true,
                last_use: Some(Instant::now()),
                ..Default::default()
            },
        );
    }
    Ok(Arc::new(Mutex::new(entries)))
}

fn io(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("Execd history: {e}"))
}
fn invalid() -> Error {
    Error::Invalid("invalid deployment Execd history or bind identity".into())
}

fn trusted(path: &Path, dir: bool) -> Result<()> {
    let m = path.symlink_metadata().map_err(io)?;
    if m.uid() != 0
        || m.mode() & 0o022 != 0
        || (if dir { !m.is_dir() } else { !m.is_file() })
        || path.canonicalize().map_err(io)? != path
    {
        return Err(invalid());
    }
    Ok(())
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    trusted(path, false)?;
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(io)?
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() > limit {
        return Err(invalid());
    }
    Ok(bytes)
}

impl History {
    pub(crate) fn open(bind: &Bootstrap) -> Result<Option<Arc<Self>>> {
        let root = bind.runtime_dir().ok_or_else(invalid)?;
        let config = root.join("execd-history.json");
        if !config.try_exists().map_err(io)? {
            return Ok(None);
        }
        trusted(root, true)?;
        trusted(&root.join("execd"), true)?;
        trusted(&root.join("execd-headers"), true)?;
        let policy = Policy::parse(&read_file(&config, 65536)?)?;
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        let header = read_file(&root.join("execd-headers").join(digest), HEADER)?;
        let size = fs::metadata(Path::new(&bind.root).join("usr/local/bin/adx-execd"))
            .map_err(io)?
            .len();
        policy.verify_header(&header, digest, size as usize)?;
        Ok(Some(Arc::new(Self {
            root: root.to_owned(),
            current: bind.clone(),
            policy: Arc::new(policy),
            flights: Mutex::default(),
            slots: Semaphore::new(2),
            #[cfg(test)]
            operations: Default::default(),
            cache: inventory(root, digest)?,
            snapshots: Mutex::default(),
        })))
    }

    pub(crate) fn bind(&self, digest: &str) -> Result<Bootstrap> {
        self.policy.check(digest)?;
        let mut bind = self.current.clone();
        bind.root = self.root.join("execd").join(digest).display().to_string();
        Ok(bind)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn validate<'a>(&self, bind: &'a Bootstrap) -> Result<&'a str> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        self.policy.check(digest)?;
        if self.root.join("execd").join(digest) != Path::new(&bind.root) {
            return Err(invalid());
        }
        Ok(digest)
    }

    pub(crate) fn pin(&self, bind: &Bootstrap) -> Option<Arc<()>> {
        let digest = bind.execd_digest()?;
        if Some(digest) == self.current.execd_digest() {
            return None;
        }
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let entry = entries.entry(digest.into()).or_default();
        entry.last_use = Some(Instant::now());
        Some(entry.pin.clone())
    }

    pub(crate) fn prepared_until(
        &self,
        id: &str,
        generation: u64,
        tree: VerifiedTree,
    ) -> Result<u64> {
        let expiry = adx_checkpoint_storage::now()? + PREPARATION_TTL.as_secs();
        let now = Instant::now();
        let mut entries = self.cache.lock().map_err(io)?;
        let entry = entries.entry(tree.digest.clone()).or_default();
        entry.last_use = Some(now);
        if entry
            .last_sweep
            .is_none_or(|at| now.duration_since(at) >= PREPARATION_TTL)
        {
            entry.receipts.retain(|_, (until, _)| *until > now);
            entry.last_sweep = Some(now);
        }
        entry
            .receipts
            .insert((id.into(), generation), (now + PREPARATION_TTL, tree));
        Ok(expiry)
    }

    pub(crate) fn take_receipt(
        &self,
        digest: &str,
        assignment: &adx_core::Assignment,
    ) -> Option<VerifiedTree> {
        let mut entries = self.cache.lock().ok()?;
        let (until, tree) = entries
            .get_mut(digest)?
            .receipts
            .remove(&(assignment.environment_id.clone(), assignment.generation))?;
        (until > Instant::now()).then_some(tree)
    }

    pub(crate) fn retain_uncertain(&self, bind: &Bootstrap) -> Result<()> {
        let digest = self.validate(bind)?;
        self.cache
            .lock()
            .map_err(io)?
            .entry(digest.into())
            .or_default()
            .protected = true;
        Ok(())
    }

    pub(crate) fn retain_snapshot(&self, snapshot: &adx_core::snapshots::Snapshot) {
        if snapshot.artifact.storage == "local" {
            if let Some(pin) = snapshot
                .template
                .execd_bind()
                .and_then(|bind| self.pin(bind))
            {
                self.snapshots
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(snapshot.artifact.location.clone(), pin);
            }
        }
    }

    pub(crate) fn release_snapshot(&self, location: &str) {
        self.snapshots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(location);
    }

    pub(crate) fn inventory_ready(&self) {
        for entry in self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values_mut()
        {
            entry.awaiting_inventory = false;
        }
    }

    async fn measure(&self, bind: &Bootstrap, digest: &str) -> Result<VerifiedTree> {
        let bind = bind.clone();
        let header = self.root.join("execd-headers").join(digest);
        let digest = digest.to_owned();
        let policy = self.policy.clone();
        tokio::task::spawn_blocking(move || {
            let elf = Path::new(&bind.root).join("usr/local/bin/adx-execd");
            let size = fs::metadata(elf).map_err(io)?.len() as usize;
            policy.verify_header(&read_file(&header, HEADER)?, &digest, size)?;
            // Record the file we hashed. The restore rechecks its identity at use.
            let (digest, info) = crate::sandboxd::recovery::measure_execd(&bind)?;
            Ok(VerifiedTree {
                digest,
                identity: file_id(&info),
            })
        })
        .await
        .map_err(io)?
    }

    pub(crate) async fn prepare_restore(
        self: &Arc<Self>,
        services: &crate::Services,
        bind: &Bootstrap,
        storage: &str,
        scope: &str,
        assignment: Option<&adx_core::Assignment>,
    ) -> Result<VerifiedTree> {
        let store = if storage == "local" || (assignment.is_some() && scope.is_empty()) {
            None
        } else {
            let store = &services.checkpoint.as_ref().ok_or(Error::Conflict)?.store;
            if store.storage_alias() != storage || store.shared_scope() != Some(scope) {
                return Err(Error::Conflict);
            }
            Some(store)
        };
        if let Some(assignment) = assignment {
            if let Some(tree) = self.take_receipt(self.validate(bind)?, assignment) {
                return Ok(tree);
            }
        }
        tokio::time::timeout(services.operation_timeout, self.prepare(store, bind, true))
            .await
            .map_err(|_| Error::Unavailable("Execd preparation timed out".into()))??
            .ok_or(Error::Conflict)
    }

    pub(crate) async fn prepare(
        self: &Arc<Self>,
        store: Option<&Arc<dyn CheckpointAccess>>,
        bind: &Bootstrap,
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = self.validate(bind)?;
        let scope = match store {
            Some(store) => store
                .shared_scope()
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)?,
            None => "",
        };
        let key = (scope.to_string(), digest.to_string(), restore);
        let flight = {
            let mut tasks = self.flights.lock().map_err(io)?;
            // All waiters own the same future. Dropping the first caller does
            // not restart the transfer, and the last cancellation releases it.
            tasks.retain(|_, f| f.upgrade().is_some());
            if let Some(f) = tasks.get(&key).and_then(WeakShared::upgrade) {
                f
            } else {
                let history = self.clone();
                let bind = bind.clone();
                let store = store.cloned();
                let f = async move { history.prepare_once(store, &bind, restore).await }
                    .boxed()
                    .shared();
                tasks.insert(key, f.downgrade().ok_or_else(invalid)?);
                f
            }
        };
        flight.await
    }

    async fn prepare_once(
        &self,
        store: Option<Arc<dyn CheckpointAccess>>,
        bind: &Bootstrap,
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        let pin = self.pin(bind);
        if self
            .cache
            .lock()
            .map_err(io)?
            .get(digest)
            .is_some_and(|e| e.evicting)
        {
            return Err(io("Execd cache entry being removed"));
        }
        let _permit = self.slots.acquire().await.map_err(io)?;
        #[cfg(test)]
        self.operations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if restore && (store.is_none() || tokio::fs::try_exists(&bind.root).await.map_err(io)?) {
            return self.measure(bind, digest).await.map(Some);
        }
        // A filesystem store checks the mount and namespace before use.
        let store = store.ok_or_else(invalid)?;
        let store = tokio::task::spawn_blocking(move || store.execd_store())
            .await
            .map_err(io)??;
        if restore {
            let data = store.read(&self.policy, digest).await?;
            let root = self.root.clone();
            let cache = self.cache.clone();
            let key = digest.to_owned();
            let budget = self.policy.cache_bytes;
            let installed = tokio::task::spawn_blocking(move || {
                let _pin = pin;
                cache_install(&root, &cache, budget, &key, &data)
            })
            .await
            .map_err(io)??;
            match installed {
                Some(proof) => Ok(Some(proof)),
                None => self.measure(bind, digest).await.map(Some),
            }
        } else {
            let elf = Path::new(&bind.root).join("usr/local/bin/adx-execd");
            let size = tokio::fs::metadata(&elf).await.map_err(io)?.len() as usize;
            if store.present(&self.policy, digest, size).await? {
                return Ok(None);
            }
            let header = self.root.join("execd-headers").join(digest);
            let bind = bind.clone();
            // Store::create verifies the exact bytes we read. Reuse their file
            // identity during capture instead of reading and hashing the ELF again.
            let (bytes, identity) = tokio::task::spawn_blocking(move || {
                let mut bytes = read_file(&header, HEADER)?;
                if bytes.len() != HEADER {
                    return Err(invalid());
                }
                let file = File::open(crate::sandboxd::recovery::execd_path(&bind)?).map_err(io)?;
                let identity = file_id(&file.metadata().map_err(io)?);
                file.take(MAX_ELF as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                adx_core::checkpoint::verify_elf(&bytes[HEADER..], std::env::consts::ARCH)?;
                Ok((bytes, identity))
            })
            .await
            .map_err(io)??;
            store.create(&self.policy, digest, bytes).await?;
            Ok(Some(VerifiedTree {
                digest: digest.into(),
                identity,
            }))
        }
    }
}

fn write_private(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    let mut file = File::create_new(path).map_err(io)?;
    file.write_all(data).map_err(io)?;
    file.set_permissions(fs::Permissions::from_mode(mode))
        .map_err(io)?;
    file.sync_all().map_err(io)
}

/// Install the signed header outside the guest-visible tree so that a restored
/// instance can publish the same digest into a different authorized scope.
fn install(tree: &Path, header: &Path, digest: &str, data: &[u8]) -> Result<Option<VerifiedTree>> {
    adx_core::checkpoint::verify_elf(&data[HEADER..], std::env::consts::ARCH)?;
    let parent = tree.parent().ok_or_else(invalid)?;
    trusted(parent, true)?;
    trusted(header.parent().ok_or_else(invalid)?, true)?;
    let tmp = parent.join(format!(".prepare-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&tmp).map_err(io)?;
    let result = (|| {
        let staged = tmp.join("tree");
        let bin = staged.join("usr/local/bin");
        fs::create_dir_all(&bin).map_err(io)?;
        write_private(&bin.join("adx-execd"), &data[HEADER..], 0o555)?;
        for part in ["usr/local/bin", "usr/local", "usr", ""] {
            let dir = staged.join(part);
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).map_err(io)?;
            File::open(&dir).and_then(|d| d.sync_all()).map_err(io)?;
        }
        let sidecar = tmp.join("header");
        write_private(&sidecar, &data[..HEADER], 0o444)?;
        match fs::hard_link(&sidecar, header) {
            Ok(()) => File::open(header.parent().ok_or_else(invalid)?)
                .and_then(|d| d.sync_all())
                .map_err(io)?,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if read_file(header, HEADER)? != data[..HEADER] {
                    return Err(invalid());
                }
            }
            Err(e) => return Err(io(e)),
        }
        // rename cannot replace a populated directory. A concurrent winner
        // must still pass the same restore-time shape and digest checks.
        let measurement = match fs::rename(&staged, tree) {
            Ok(()) => {
                let info = tree
                    .join("usr/local/bin/adx-execd")
                    .metadata()
                    .map_err(io)?;
                // A missing marker makes the next process keep this tree.
                let identity = file_id(&info);
                let _ = write_private(&header.with_extension("cached"), identity.as_bytes(), 0o444);
                Some(VerifiedTree {
                    digest: digest.to_owned(),
                    identity,
                })
            }
            Err(_) if tree.is_dir() => None,
            Err(e) => return Err(io(e)),
        };
        File::open(parent).and_then(|d| d.sync_all()).map_err(io)?;
        Ok(measurement)
    })();
    let _ = fs::remove_dir_all(tmp);
    result
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use adx_checkpoint_storage::ObjectCheckpointStore;
    use object_store::memory::InMemory;

    #[test]
    fn eviction_allows_reinstall_before_quarantine_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let id = "a".repeat(64);
        let tree = root.join("execd").join(&id);
        let marker = marker(root, &id);
        fs::create_dir_all(&tree).unwrap();
        fs::create_dir(root.join("execd-headers")).unwrap();
        fs::write(&marker, "old").unwrap();
        let cache = Cache::default();
        cache
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_default()
            .evicting = true;
        let old = quarantine(root, &cache, &id).unwrap();
        // Interleave a new install as soon as the digest is available again.
        assert!(!cache.lock().unwrap()[&id].evicting);
        fs::create_dir(&tree).unwrap();
        write_private(&marker, b"new", 0o444).unwrap();
        fs::remove_dir_all(old).unwrap();
        assert_eq!(fs::read(marker).unwrap(), b"new");
    }

    #[tokio::test]
    #[ignore = "requires root and ADX_SIGNED_FIXTURE with offline release headers"]
    async fn cold_restore_and_recapture() {
        let root = PathBuf::from(std::env::var("ADX_SIGNED_FIXTURE").unwrap());
        let fixture = |name: &str| {
            let path = root.join(name);
            let digest = fs::read_to_string(path.join("digest")).unwrap();
            Bootstrap {
                r#type: "bind".into(),
                root: path.join("execd").join(digest).display().to_string(),
                target: "/__adx".into(),
                image: String::new(),
                entrypoint: vec![adx_core::runtime_profile::INIT_ENTRY.into()],
                image_process_config: adx_core::runtime_profile::DEFAULT_IMAGE_PROCESS_CONFIG
                    .into(),
            }
        };
        let a = fixture("A");
        let digest = a.execd_digest().unwrap();
        let source = History::open(&a).unwrap().unwrap();
        let b = fixture("B");
        let target = History::open(&b).unwrap().unwrap();
        let cold = target.bind(digest).unwrap();
        assert!(target.validate(&a).is_err());
        let store: Arc<dyn CheckpointAccess> = Arc::new(
            ObjectCheckpointStore::new_scoped(
                "remote".into(),
                "scope".into(),
                Arc::new(InMemory::new()),
                "checkpoints".into(),
                root.join("store"),
                1 << 20,
            )
            .unwrap(),
        );
        assert!(target.prepare(Some(&store), &cold, true).await.is_err());
        let upload = source
            .prepare(Some(&store), &a, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upload.recheck(&a).unwrap(), digest);
        assert!(source
            .prepare(Some(&store), &a, false)
            .await
            .unwrap()
            .is_none());
        assert!(!Path::new(&cold.root).exists());
        let results = futures_util::future::join_all(
            (0..100).map(|_| target.prepare(Some(&store), &cold, true)),
        )
        .await;
        // One miss before publication plus one download for all 100 clients.
        assert_eq!(
            target.operations.load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        let assignment = adx_core::Assignment {
            environment_id: "env".into(),
            generation: 9,
            node_id: "target".into(),
            shard_id: 0,
            devices: vec![],
        };
        for (i, result) in results.into_iter().enumerate() {
            target
                .prepared_until("env", i as u64, result.unwrap().unwrap())
                .unwrap();
        }
        let proof = target.take_receipt(digest, &assignment).unwrap();
        assert!(target.take_receipt(digest, &assignment).is_none());
        assert_eq!(proof.recheck(&cold).unwrap(), digest);
        assert!(proof.recheck(&b).is_err());
        assert_eq!(
            crate::sandboxd::recovery::verify_execd(&cold).unwrap(),
            digest
        );
        assert_eq!(
            crate::sandboxd::recovery::verify_execd(&b).unwrap(),
            b.execd_digest().unwrap()
        );
        let second: Arc<dyn CheckpointAccess> = Arc::new(
            ObjectCheckpointStore::new_scoped(
                "remote".into(),
                "other".into(),
                Arc::new(InMemory::new()),
                "checkpoints".into(),
                root.join("second"),
                1 << 20,
            )
            .unwrap(),
        );
        target.prepare(Some(&second), &cold, false).await.unwrap();
        let c = History::open(&fixture("C")).unwrap().unwrap();
        let next = c.bind(digest).unwrap();
        // Cancel the caller that started the download while another is waiting.
        let mut leader = Box::pin(c.prepare(Some(&second), &next, true));
        let mut waiter = Box::pin(c.prepare(Some(&second), &next, true));
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert!(futures_util::poll!(&mut waiter).is_pending());
        drop(leader);
        waiter.await.unwrap();
        assert_eq!(c.operations.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            crate::sandboxd::recovery::verify_execd(&next).unwrap(),
            digest
        );
        let elf = Path::new(&cold.root).join("usr/local/bin/adx-execd");
        let replacement = elf.with_extension("replacement");
        fs::copy(&elf, &replacement).unwrap();
        fs::rename(replacement, &elf).unwrap();
        assert!(
            proof.recheck(&cold).is_err(),
            "replaced inode cannot reuse a measurement"
        );
        assert!(target.prepare(None, &cold, true).await.is_ok());
        // Under pressure the active pin and local recovery each independently
        // prohibit eviction. Once neither applies, an idle download is reusable space.
        let key = b.execd_digest().unwrap();
        let data = store
            .execd_store()
            .unwrap()
            .read(&source.policy, digest)
            .await
            .unwrap();
        let size = (data.len() - HEADER) as u64;
        let budget = size.max(fs::metadata(root.join("B.elf")).unwrap().len());
        // Restart must account for an earlier download before admitting new bytes.
        let restarted = History::open(&fixture("C")).unwrap().unwrap();
        assert!(cache_install(&restarted.root, &restarted.cache, budget, key, &data).is_err());
        restarted.inventory_ready();
        let previous = restarted.cache.lock().unwrap();
        assert!(!previous[digest].protected && !previous[digest].awaiting_inventory);
        assert_eq!(previous[digest].bytes, size);
        drop(previous);
        let pin = c.pin(&next);
        let expire = || {
            let mut entries = c.cache.lock().unwrap();
            entries.get_mut(digest).unwrap().last_use =
                Some(Instant::now() - Duration::from_secs(61));
        };
        expire();
        assert!(cache_install(&c.root, &c.cache, budget, key, &data).is_err());
        drop(pin);
        let snapshot = adx_core::snapshots::Snapshot::new(
            "local-test".into(), vec![], serde_json::from_value(serde_json::json!({
            "id":"env","tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},
            "runtime_profile":{"rootfs":{"runtime_class":"runsc","type":"local","path":"/root.img"},"bootstrap":next}
            })).unwrap(), "node".into(), "env-1".into(), adx_core::CheckpointArtifact {
            storage: "local".into(), scope:String::new(),location:"local".into(),size_bytes:1
        }).unwrap();
        c.retain_snapshot(&snapshot);
        assert!(cache_install(&c.root, &c.cache, budget, key, &data).is_err());
        assert!(Path::new(&next.root).exists());
        let header = root.join("C/execd-headers").join(digest);
        fs::write(header, b"invalid").unwrap();
        assert!(c.prepare(Some(&second), &next, true).await.is_err());
        c.release_snapshot(&snapshot.artifact.location);
        expire();
        let mut data = fs::read(root.join("B/execd-headers").join(key)).unwrap();
        data.extend(fs::read(root.join("B.elf")).unwrap());
        cache_install(&c.root, &c.cache, budget, key, &data).unwrap();
        assert!(!Path::new(&next.root).exists());
        assert_eq!(
            crate::sandboxd::recovery::verify_execd(&c.bind(key).unwrap()).unwrap(),
            key
        );
    }
}
