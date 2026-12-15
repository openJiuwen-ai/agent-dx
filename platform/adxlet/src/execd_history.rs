//! Deployment-owned Execd trees. A checkpoint can select a digest, never a host path.
use crate::sandboxd::recovery;
use adx_checkpoint_storage::{
    cache::usage,
    execd::{Config, MAX_ELF},
    CheckpointAccess,
};
use adx_core::{runtime_profile::Bootstrap, Error, Result};
use futures_util::future::{BoxFuture, FutureExt, WeakShared};
use hashlink::LinkedHashMap;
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
        let (_, info) = recovery::execd_file(bind)?;
        if Some(self.digest.as_str()) != bind.execd_digest() || file_id(&info) != self.identity {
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
    config: Config,
    flights: Flights,
    slots: Semaphore,
    #[cfg(test)]
    operations: std::sync::atomic::AtomicUsize,
    cache: Cache,
    // A reusable local snapshot can outlive its creating controller.
    snapshots: Mutex<BTreeMap<String, Arc<()>>>,
}

#[derive(Default, PartialEq)]
enum Retention {
    #[default]
    Managed,
    PendingInventory,
    Protected,
}

#[derive(Default)]
struct Entry {
    pin: Arc<()>,
    bytes: u64,
    retention: Retention,
    evicting: bool,
    last_use: Option<Instant>,
    receipts: LinkedHashMap<(String, u64), (Instant, VerifiedTree)>,
}

impl Entry {
    fn unpinned(&self) -> bool {
        self.retention == Retention::Managed && Arc::strong_count(&self.pin) == 1
    }

    fn eligible_use(&self, now: Instant) -> Option<Instant> {
        self.last_use.filter(|at| {
            self.bytes > 0
                && !self.evicting
                && self.unpinned()
                && now.duration_since(*at) >= PREPARATION_TTL
        })
    }
}

type Cache = Mutex<BTreeMap<String, Entry>>;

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
    moved.map_err(io)?;
    entry.bytes = 0;
    // A new controller may have pinned this digest while rename ran unlocked.
    if entry.unpinned() {
        let retired = entries.remove(victim);
        drop(entries);
        drop(retired);
    }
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
    let size = data.len() as u64;
    let limit = budget
        .checked_sub(size)
        .ok_or_else(|| io("artifact exceeds cache budget"))?;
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
    let result = install(root, digest, data);
    if result.is_err() {
        let mut entries = cache.lock().map_err(io)?;
        entries.get_mut(digest).ok_or_else(invalid)?.bytes = 0;
    }
    result
}

// The marker lives outside the guest tree. Replacing a downloaded file with a
// deployment changes its inode, so it can no longer be reclaimed as a download.
fn marker(root: &Path, digest: &str) -> PathBuf {
    root.join("execd").join(format!(".{digest}.cached"))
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
        let info = trusted(&elf, false)?;
        let owned = read_file(&marker(root, id), 128).is_ok_and(|s| s == file_id(&info).as_bytes());
        entries.insert(
            id.into(),
            Entry {
                bytes: info.len(),
                retention: if owned {
                    Retention::PendingInventory
                } else {
                    Retention::Protected
                },
                last_use: Some(Instant::now()),
                ..Default::default()
            },
        );
    }
    Ok(Mutex::new(entries))
}

fn io(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("Execd history: {e}"))
}
fn invalid() -> Error {
    Error::Invalid("invalid deployment Execd history or bind identity".into())
}

fn trusted(path: &Path, dir: bool) -> Result<fs::Metadata> {
    let m = path.symlink_metadata().map_err(io)?;
    if m.uid() != 0
        || m.mode() & 0o022 != 0
        || (if dir { !m.is_dir() } else { !m.is_file() })
        || path.canonicalize().map_err(io)? != path
    {
        return Err(invalid());
    }
    Ok(m)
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
        let path = root.join("execd-history.json");
        if !path.try_exists().map_err(io)? {
            return Ok(None);
        }
        trusted(root, true)?;
        trusted(&root.join("execd"), true)?;
        let config = Config::parse(&read_file(&path, 65536)?)?;
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        Ok(Some(Arc::new(Self {
            root: root.to_owned(),
            current: bind.clone(),
            config,
            flights: Mutex::default(),
            slots: Semaphore::new(2),
            #[cfg(test)]
            operations: Default::default(),
            cache: inventory(root, digest)?,
            snapshots: Mutex::default(),
        })))
    }

    pub(crate) fn bind(&self, digest: &str) -> Result<Bootstrap> {
        if !adx_core::checkpoint::is_sha256(digest) {
            return Err(invalid());
        }
        let mut bind = self.current.clone();
        bind.root = self.root.join("execd").join(digest).display().to_string();
        Ok(bind)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn validate<'a>(&self, bind: &'a Bootstrap) -> Result<&'a str> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        if self.root.join("execd").join(digest) != Path::new(&bind.root) {
            return Err(invalid());
        }
        Ok(digest)
    }

    pub(crate) fn pin(&self, bind: &Bootstrap) -> Option<Arc<()>> {
        self.pin_digest(bind.execd_digest()?).0
    }

    // Preserve a controller's pin across a concurrent eviction. Preparation
    // must retry after the old tree and marker have both been retired.
    fn pin_digest(&self, digest: &str) -> (Option<Arc<()>>, bool) {
        if Some(digest) == self.current.execd_digest() {
            return (None, false);
        }
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let entry = entries.entry(digest.into()).or_default();
        entry.last_use = Some(Instant::now());
        (Some(entry.pin.clone()), entry.evicting)
    }

    pub(crate) fn prepared_until(
        &self,
        id: &str,
        generation: u64,
        tree: VerifiedTree,
    ) -> Result<u64> {
        let expiry = adx_checkpoint_storage::now()? + PREPARATION_TTL.as_secs();
        let mut entries = self.cache.lock().map_err(io)?;
        let entry = entries.entry(tree.digest.clone()).or_default();
        let now = Instant::now();
        entry.last_use = Some(now);
        let receipts = &mut entry.receipts;
        // Fixed TTL preserves insertion order. Drain faster than we insert
        // without scanning every environment while holding the cache lock.
        for _ in 0..2 {
            if receipts.front().is_none_or(|(_, (until, _))| *until > now) {
                break;
            }
            receipts.pop_front();
        }
        receipts.insert((id.into(), generation), (now + PREPARATION_TTL, tree));
        Ok(expiry)
    }

    fn take_receipt(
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
        let mut entries = self.cache.lock().map_err(io)?;
        entries.entry(digest.into()).or_default().retention = Retention::Protected;
        Ok(())
    }

    pub(crate) fn retain_snapshot(&self, snapshot: &adx_core::snapshots::Snapshot) {
        if snapshot.artifact.storage != "local" {
            return;
        }
        if let Some(pin) = snapshot.template.execd_bind().and_then(|b| self.pin(b)) {
            let mut snapshots = self.snapshots.lock().unwrap_or_else(|e| e.into_inner());
            snapshots.insert(snapshot.artifact.location.clone(), pin);
        }
    }

    pub(crate) fn release_snapshot(&self, location: &str) {
        let mut snapshots = self.snapshots.lock().unwrap_or_else(|e| e.into_inner());
        snapshots.remove(location);
    }

    pub(crate) fn inventory_ready(&self) {
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        for entry in entries.values_mut() {
            if entry.retention == Retention::PendingInventory {
                entry.retention = Retention::Managed;
            }
        }
    }

    async fn measure(bind: &Bootstrap) -> Result<VerifiedTree> {
        let bind = bind.clone();
        tokio::task::spawn_blocking(move || {
            // Record the file we hashed. The restore rechecks its identity at use.
            let (digest, info) = recovery::measure_execd(&bind)?;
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
                let f = self
                    .clone()
                    .prepare_once(store.cloned(), bind.clone(), restore)
                    .boxed()
                    .shared();
                tasks.insert(key, f.downgrade().ok_or_else(invalid)?);
                f
            }
        };
        flight.await
    }

    async fn prepare_once(
        self: Arc<Self>,
        store: Option<Arc<dyn CheckpointAccess>>,
        bind: Bootstrap,
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        let (pin, evicting) = self.pin_digest(digest);
        if evicting {
            return Err(io("Execd cache entry being removed"));
        }
        let _permit = self.slots.acquire().await.map_err(io)?;
        #[cfg(test)]
        self.operations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if restore && (store.is_none() || tokio::fs::try_exists(&bind.root).await.map_err(io)?) {
            return Self::measure(&bind).await.map(Some);
        }
        // A filesystem store checks the mount and namespace before use.
        let store = store.ok_or_else(invalid)?;
        let store = tokio::task::spawn_blocking(move || store.execd_store())
            .await
            .map_err(io)??;
        if restore {
            let data = store.read(&self.config, digest).await?;
            let history = self.clone();
            let key = digest.to_owned();
            let budget = self.config.cache_bytes;
            let installed = tokio::task::spawn_blocking(move || {
                let _pin = pin;
                cache_install(&history.root, &history.cache, budget, &key, &data)
            })
            .await
            .map_err(io)??;
            match installed {
                Some(proof) => Ok(Some(proof)),
                None => Self::measure(&bind).await.map(Some),
            }
        } else {
            let elf = Path::new(&bind.root).join("usr/local/bin/adx-execd");
            let size = tokio::fs::metadata(&elf).await.map_err(io)?.len() as usize;
            if store.present(&self.config, digest, size).await? {
                return Ok(None);
            }
            let bind = bind.clone();
            // Store::create verifies the exact bytes we read. Reuse their file
            // identity during capture instead of reading and hashing the ELF again.
            let (bytes, identity) = tokio::task::spawn_blocking(move || {
                let mut bytes = Vec::with_capacity(size.min(MAX_ELF));
                let file = File::open(recovery::execd_file(&bind)?.0).map_err(io)?;
                let identity = file_id(&file.metadata().map_err(io)?);
                file.take(MAX_ELF as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(io)?;
                adx_core::checkpoint::verify_elf(&bytes, std::env::consts::ARCH)?;
                Ok((bytes, identity))
            })
            .await
            .map_err(io)??;
            store.create(&self.config, digest, bytes).await?;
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

fn install(root: &Path, digest: &str, data: &[u8]) -> Result<Option<VerifiedTree>> {
    adx_core::checkpoint::verify_elf(data, std::env::consts::ARCH)?;
    let parent = root.join("execd");
    trusted(&parent, true)?;
    let tree = parent.join(digest);
    let tmp = parent.join(format!(".prepare-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&tmp).map_err(io)?;
    let result = (|| {
        let staged = tmp.join("tree");
        let bin = staged.join("usr/local/bin");
        fs::create_dir_all(&bin).map_err(io)?;
        write_private(&bin.join("adx-execd"), data, 0o555)?;
        for part in ["usr/local/bin", "usr/local", "usr", ""] {
            let dir = staged.join(part);
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).map_err(io)?;
            File::open(&dir).and_then(|d| d.sync_all()).map_err(io)?;
        }
        // rename cannot replace a populated directory. A concurrent winner
        // must still pass the same restore-time shape and digest checks.
        let measurement = match fs::rename(&staged, &tree) {
            Ok(()) => {
                let info = tree
                    .join("usr/local/bin/adx-execd")
                    .metadata()
                    .map_err(io)?;
                // A missing marker makes the next process keep this tree.
                let identity = file_id(&info);
                let _ = write_private(&marker(root, digest), identity.as_bytes(), 0o444);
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
        assert!(!cache.lock().unwrap().contains_key(&id));
        fs::create_dir(&tree).unwrap();
        write_private(&marker, b"new", 0o444).unwrap();
        fs::remove_dir_all(old).unwrap();
        assert_eq!(fs::read(marker).unwrap(), b"new");

        // A pin acquired between victim selection and rename follows the reinstall.
        let entry = Entry {
            evicting: true,
            bytes: 3,
            ..Default::default()
        };
        let pin = entry.pin.clone();
        cache.lock().unwrap().insert(id.clone(), entry);
        quarantine(root, &cache, &id).unwrap();
        let entries = cache.lock().unwrap();
        assert!(Arc::ptr_eq(&pin, &entries[&id].pin));
        assert!(!entries[&id].evicting);
        assert_eq!(entries[&id].bytes, 0);
    }

    #[tokio::test]
    #[ignore = "requires root and ADX_EXECD_FIXTURE"]
    async fn cold_restore_and_recapture() {
        let root = PathBuf::from(std::env::var("ADX_EXECD_FIXTURE").unwrap());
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
        let backend = |scope: &str| -> Arc<dyn CheckpointAccess> {
            Arc::new(
                ObjectCheckpointStore::new_scoped(
                    "remote".into(),
                    scope.into(),
                    Arc::new(InMemory::new()),
                    "checkpoints".into(),
                    root.join(scope),
                    1 << 20,
                )
                .unwrap(),
            )
        };
        let store = backend("scope");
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
        let mut assignment = adx_core::Assignment {
            environment_id: "env".into(),
            generation: 0,
            node_id: "target".into(),
            shard_id: 0,
            devices: vec![],
        };
        for (i, result) in results.into_iter().enumerate() {
            target
                .prepared_until("env", i as u64, result.unwrap().unwrap())
                .unwrap();
        }
        // An expired receipt is never consumed, even before the next preparation.
        {
            let mut entries = target.cache.lock().unwrap();
            let receipts = &mut entries.get_mut(digest).unwrap().receipts;
            for generation in [0, 1] {
                receipts.get_mut(&("env".into(), generation)).unwrap().0 = Instant::now();
            }
        }
        assert!(target.take_receipt(digest, &assignment).is_none());
        assignment.generation = 9;
        let proof = target.take_receipt(digest, &assignment).unwrap();
        target.prepared_until("env", 100, proof.clone()).unwrap();
        assert_eq!(target.cache.lock().unwrap()[digest].receipts.len(), 98);
        assert!(target.take_receipt(digest, &assignment).is_none());
        assert_eq!(proof.recheck(&cold).unwrap(), digest);
        assert!(proof.recheck(&b).is_err());
        assert_eq!(recovery::verify_execd(&cold).unwrap(), digest);
        assert_eq!(
            recovery::verify_execd(&b).unwrap(),
            b.execd_digest().unwrap()
        );
        let second = backend("other");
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
        assert_eq!(recovery::verify_execd(&next).unwrap(), digest);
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
            .read(&source.config, digest)
            .await
            .unwrap();
        let size = data.len() as u64;
        let budget = size.max(fs::metadata(root.join("B.elf")).unwrap().len());
        // Restart must account for an earlier download before admitting new bytes.
        let restarted = History::open(&fixture("C")).unwrap().unwrap();
        assert!(cache_install(&restarted.root, &restarted.cache, budget, key, &data).is_err());
        restarted.inventory_ready();
        let previous = restarted.cache.lock().unwrap();
        assert!(previous[digest].retention == Retention::Managed);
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
        let cached = Path::new(&next.root).join("usr/local/bin/adx-execd");
        let mut corrupt = data;
        *corrupt.last_mut().unwrap() ^= 1;
        fs::write(cached, corrupt).unwrap();
        assert!(c.prepare(Some(&second), &next, true).await.is_err());
        c.release_snapshot(&snapshot.artifact.location);
        expire();
        let data = fs::read(root.join("B.elf")).unwrap();
        cache_install(&c.root, &c.cache, budget, key, &data).unwrap();
        assert!(!Path::new(&next.root).exists());
        assert_eq!(recovery::verify_execd(&c.bind(key).unwrap()).unwrap(), key);
    }
}
