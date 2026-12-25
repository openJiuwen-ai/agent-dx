//! Deployment-owned Execd trees. A checkpoint can select a digest, never a host path.
use crate::sandboxd::recovery;
use adx_checkpoint_storage::{
    cache::{Budget, Resident},
    execd::{read_file, Store},
    CheckpointAccess,
};
use adx_core::{runtime_profile::Bootstrap, Error, Result};
use futures_util::future::{BoxFuture, FutureExt, WeakShared};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::{futures::OwnedNotified, Notify, Semaphore};

// Holding the digest's install lock also keeps its cache entry pinned.
pub(crate) type Pin = Arc<tokio::sync::Mutex<()>>;
const ELF: &str = "usr/local/bin/adx-execd";

/// Identity of the ELF verified for this capture or restore.
#[derive(Clone)]
pub struct VerifiedTree {
    pub(crate) digest: String,
    identity: (u64, u64, i64, i64),
}

impl VerifiedTree {
    pub(crate) fn new(digest: String, file: &fs::Metadata) -> Self {
        Self {
            digest,
            identity: file_id(file),
        }
    }

    pub(crate) async fn recheck_restart(&self, bind: &Bootstrap) -> Result<()> {
        let (tree, bind) = (self.clone(), bind.clone());
        blocking(move || tree.recheck(&bind).map(drop)).await
    }

    pub(crate) fn recheck(&self, bind: &Bootstrap) -> Result<String> {
        let (_, info) = recovery::execd_file(bind)?;
        if Some(self.digest.as_str()) != bind.execd_digest() || file_id(&info) != self.identity {
            return Err(invalid());
        }
        Ok(self.digest.clone())
    }
}

type Flight = WeakShared<BoxFuture<'static, Result<Option<VerifiedTree>>>>;
type FlightKey = (String, String, bool);
type Flights = Mutex<BTreeMap<FlightKey, Flight>>;

#[cfg(test)]
type Pause = Mutex<
    Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
>;

#[cfg(test)]
fn pause(hook: &Pause) {
    let pending = hook.lock().unwrap().take();
    if let Some((ready, resume)) = pending {
        ready.send(()).unwrap();
        resume.blocking_recv().unwrap();
    }
}

pub struct History {
    pub(crate) root: PathBuf,
    current: String,
    cache_bytes: u64,
    flights: Flights,
    slots: Arc<Semaphore>,
    maintenance: Mutex<()>,
    #[cfg(test)]
    operations: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    before_retire: Pause,
    #[cfg(test)]
    before_cleanup: Pause,
    cache: Cache,
    // A reusable local snapshot can outlive its creating controller.
    snapshots: Mutex<BTreeMap<String, Pin>>,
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
    resident: Resident<tokio::sync::Mutex<()>>,
    retention: Retention,
    evicting: Option<Arc<Notify>>,
    last_use: Option<Instant>,
}

type Cache = Mutex<BTreeMap<String, Entry>>;

fn quarantine(root: &Path, cache: &Cache, victim: &str) -> Result<Option<PathBuf>> {
    let parent = root.join("execd");
    let old = parent.join(format!(".remove-{}", uuid::Uuid::new_v4()));
    let moved = match fs::rename(parent.join(victim), &old) {
        Ok(()) => Ok(Some(old)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && parent.is_dir() => Ok(None),
        Err(e) => Err(io(e)),
    };
    let mut entries = cache.lock().map_err(io)?;
    let entry = entries.get_mut(victim).ok_or_else(invalid)?;
    // Wake only this victim's waiters, including when the rename failed.
    if let Some(done) = entry.evicting.take() {
        done.notify_waiters();
    }
    let path = moved?;
    entry.resident.bytes = 0;
    // A pin acquired during rename must follow the next installation.
    if entry.retention == Retention::Managed && entry.resident.idle() {
        entries.remove(victim);
    }
    Ok(path)
}

fn file_id(info: &fs::Metadata) -> (u64, u64, i64, i64) {
    (info.dev(), info.ino(), info.ctime(), info.ctime_nsec())
}

fn inventory(root: &Path, current: &str) -> Result<Cache> {
    let mut entries = BTreeMap::<String, Entry>::new();
    for entry in fs::read_dir(root.join("execd")).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name();
        let Some(id) = name.to_str() else { continue };
        let path = entry.path();
        if let Some((".prepare" | ".remove", suffix)) = id.split_once('-') {
            if uuid::Uuid::try_parse(suffix).is_ok() && trusted(&path, true).is_ok() {
                if let Err(error) = fs::remove_dir_all(&path) {
                    adx_observability::warn!(%error, %id, "cannot clean interrupted Execd installation");
                }
            }
            continue;
        }
        if id == current || !adx_core::checkpoint::is_sha256(id) {
            continue;
        }
        let info = match trusted(&path, true).and_then(|_| trusted(&path.join(ELF), false)) {
            Ok(info) => info,
            Err(error) => {
                adx_observability::warn!(%id, %error, "skipping invalid historical Execd tree");
                continue;
            }
        };
        let entry = entries.entry(id.into()).or_default();
        entry.resident.bytes = info.len();
        entry.retention = Retention::PendingInventory;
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

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(io)?
}

impl History {
    pub(crate) fn open(bind: &Bootstrap, cache_bytes: u64) -> Result<Option<Arc<Self>>> {
        if cache_bytes == 0 {
            return Ok(None);
        }
        let root = bind.runtime_dir().ok_or_else(invalid)?;
        trusted(root, true)?;
        trusted(&root.join("execd"), true)?;
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        Ok(Some(Arc::new(Self {
            root: root.to_owned(),
            current: digest.to_owned(),
            cache_bytes,
            flights: Mutex::default(),
            slots: Arc::new(Semaphore::new(2)),
            maintenance: Mutex::default(),
            #[cfg(test)]
            operations: Default::default(),
            #[cfg(test)]
            before_retire: Default::default(),
            #[cfg(test)]
            before_cleanup: Default::default(),
            cache: inventory(root, digest)?,
            snapshots: Mutex::default(),
        })))
    }

    pub(crate) fn validate<'a>(&self, bind: &'a Bootstrap) -> Result<&'a str> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        if self.root.join("execd").join(digest) != Path::new(&bind.root) {
            return Err(invalid());
        }
        Ok(digest)
    }

    pub(crate) fn pin(&self, bind: &Bootstrap) -> Option<Pin> {
        self.pin_digest(bind.execd_digest()?).0
    }

    // Preserve a controller's pin until an in-flight eviction completes.
    fn pin_digest(&self, digest: &str) -> (Option<Pin>, Option<OwnedNotified>) {
        if digest == self.current {
            return (None, None);
        }
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let entry = entries.entry(digest.into()).or_default();
        entry.last_use = Some(Instant::now());
        // Subscribe under the metadata lock so quarantine cannot race registration.
        let wait = entry.evicting.clone().map(Notify::notified_owned);
        (Some(entry.resident.pin()), wait)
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

    // Only after the complete controller and local snapshot inventory can we
    // retire old releases. New downloads are managed by the normal budget.
    pub(crate) fn inventory_ready(&self) {
        let maintenance = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
        let mut victims = Vec::new();
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|id, entry| {
            if entry.retention == Retention::PendingInventory {
                entry.retention = Retention::Managed;
                if entry.resident.idle() {
                    entry.evicting = Some(Arc::default());
                    victims.push(id.clone());
                }
            }
            // Forget unused pins for failed or cancelled fetches.
            entry.evicting.is_some()
                || entry.retention == Retention::Protected
                || entry.resident.bytes > 0
                || !entry.resident.idle()
        });
        drop(entries);
        let mut retired = Vec::new();
        for id in victims {
            match quarantine(&self.root, &self.cache, &id) {
                Ok(path) => retired.extend(path),
                Err(error) => {
                    adx_observability::warn!(%error, %id, "cannot quarantine unused Execd tree")
                }
            }
        }
        drop(maintenance);
        if let Err(error) = self.cleanup(retired) {
            adx_observability::warn!(%error, "cannot remove unused Execd tree");
        }
    }

    // Only unique quarantine paths are removed, so a reinstall can proceed.
    fn cleanup(&self, retired: Vec<PathBuf>) -> Result<()> {
        let mut result = Ok(());
        for old in retired {
            #[cfg(test)]
            pause(&self.before_cleanup);
            if let Err(error) = fs::remove_dir_all(old) {
                result = Err(io(error));
            }
        }
        result
    }

    fn reserve(&self, digest: &str, size: u64, retired: &mut Vec<PathBuf>) -> Result<()> {
        let limit = self
            .cache_bytes
            .checked_sub(size)
            .ok_or_else(|| Error::Invalid("Execd artifact exceeds cache budget".into()))?;
        // Like Checkpoint trim, finish accounting for a victim before another
        // reservation can charge its bytes again. Downloads and writes overlap.
        let _maintenance = self.maintenance.lock().map_err(io)?;
        loop {
            let victim = {
                let mut entries = self.cache.lock().map_err(io)?;
                let candidate =
                    Budget::Total(limit).victim(entries.iter().filter_map(|(id, e)| {
                        let used = e.last_use.filter(|_| {
                            e.resident.bytes > 0
                                && e.evicting.is_none()
                                && e.retention == Retention::Managed
                        });
                        (id != digest).then_some((id.as_str(), &e.resident, used))
                    }))?;
                let Some((id, _)) = candidate else {
                    entries.entry(digest.into()).or_default().resident.bytes = size;
                    return Ok(());
                };
                let key = id.to_owned();
                entries.get_mut(&key).ok_or_else(invalid)?.evicting = Some(Arc::default());
                key
            };
            #[cfg(test)]
            pause(&self.before_retire);
            retired.extend(quarantine(&self.root, &self.cache, &victim)?);
        }
    }

    fn cache_install(&self, digest: &str, data: &[u8]) -> Result<VerifiedTree> {
        let mut retired = Vec::new();
        let reservation = self.reserve(digest, data.len() as u64, &mut retired);
        // Even a failed reservation may have already quarantined some victims.
        let cleanup = self.cleanup(retired);
        if let (Err(_), Err(error)) = (&reservation, &cleanup) {
            adx_observability::warn!(%error, %digest, "cannot remove unused Execd tree");
        }
        reservation?;
        let result = cleanup.and_then(|()| install(&self.root, digest, data));
        if result.is_err() {
            // The rename may already have committed before a directory sync failed.
            let tree = self.root.join("execd").join(digest);
            let bytes = tree.join(ELF).symlink_metadata().map_or(0, |m| m.len());
            let mut entries = self.cache.lock().map_err(io)?;
            entries.get_mut(digest).ok_or_else(invalid)?.resident.bytes = bytes;
        }
        result
    }

    async fn measure(bind: &Bootstrap) -> Result<VerifiedTree> {
        let bind = bind.clone();
        blocking(move || recovery::measure_execd(&bind)).await
    }

    // A cold restart may outlive the checkpoint. Its controller still pins
    // the captured digest, even if the local tree needs to be fetched again.
    pub(crate) async fn prepare_restart(
        self: &Arc<Self>,
        services: &crate::Services,
        bind: &Bootstrap,
    ) -> Result<VerifiedTree> {
        match &services.checkpoint {
            Some(cp) if cp.store.shared_scope().is_some() => self
                .prepare(&cp.store, bind, true)
                .await?
                .ok_or(Error::Conflict),
            _ => {
                self.validate(bind)?;
                Self::measure(bind).await
            }
        }
    }

    pub(crate) async fn prepare_restore(
        self: &Arc<Self>,
        services: &crate::Services,
        bind: &Bootstrap,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<VerifiedTree> {
        let store = &services.checkpoint.as_ref().ok_or(Error::Conflict)?.store;
        if store.storage_alias() != artifact.storage
            || store.shared_scope() != Some(artifact.scope.as_str())
        {
            return Err(Error::Conflict);
        }
        tokio::time::timeout(services.operation_timeout, self.prepare(store, bind, true))
            .await
            .map_err(|_| Error::Unavailable("Execd preparation timed out".into()))??
            .ok_or(Error::Conflict)
    }

    pub(crate) async fn prepare(
        self: &Arc<Self>,
        store: &Arc<dyn CheckpointAccess>,
        bind: &Bootstrap,
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = self.validate(bind)?;
        let scope = store.shared_scope().ok_or_else(invalid)?;
        let key = (scope.to_owned(), digest.to_owned(), restore);
        let flight = {
            let mut tasks = self.flights.lock().map_err(io)?;
            // Waiters share admission. The last cancellation drops queued work.
            tasks.retain(|_, f| f.upgrade().is_some());
            if let Some(f) = tasks.get(&key).and_then(WeakShared::upgrade) {
                f
            } else {
                let f = self
                    .clone()
                    .prepare_once(store.clone(), bind.clone(), key.clone())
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
        store: Arc<dyn CheckpointAccess>,
        bind: Bootstrap,
        key: FlightKey,
    ) -> Result<Option<VerifiedTree>> {
        let (_, ref digest, restore) = key;
        let (pin, evicting) = self.pin_digest(digest);
        if let Some(wait) = evicting {
            wait.await;
        }
        let install = match pin.as_ref() {
            Some(lock) if restore => Some(lock.clone().lock_owned().await),
            _ => None,
        };
        let permit = self.slots.clone().acquire_owned().await.map_err(io)?;
        // Once admitted, the worker keeps the flight joinable even if all callers cancel.
        let flight = self
            .flights
            .lock()
            .map_err(io)?
            .get(&key)
            .and_then(WeakShared::upgrade);
        tokio::spawn(async move {
            let _guards = (permit, install, pin, flight);
            self.transfer(store, bind, restore).await
        })
        .await
        .map_err(io)?
    }

    async fn transfer(
        self: Arc<Self>,
        store: Arc<dyn CheckpointAccess>,
        bind: Bootstrap,
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        #[cfg(test)]
        self.operations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Filesystem backends check their mount and namespace on access.
        let archive = blocking(move || store.execd_store());
        if !restore {
            return Self::ensure_archived(archive.await?, bind).await;
        }
        if digest == self.current {
            return Self::measure(&bind).await.map(Some);
        }
        if tokio::fs::try_exists(&bind.root).await.map_err(io)? {
            match Self::measure(&bind).await {
                Ok(tree) => return Ok(Some(tree)),
                Err(error) => {
                    adx_observability::warn!(%error, %digest, "reloading invalid Execd cache entry")
                }
            }
        }
        let data = archive.await?.read(digest).await?;
        let key = digest.to_owned();
        blocking(move || self.cache_install(&key, &data))
            .await
            .map(Some)
    }

    async fn ensure_archived(store: Store, bind: Bootstrap) -> Result<Option<VerifiedTree>> {
        let digest = bind.execd_digest().ok_or_else(invalid)?.to_owned();
        let size = tokio::fs::metadata(Path::new(&bind.root).join(ELF))
            .await
            .map_err(io)?
            .len() as usize;
        if store.present(&digest, size).await? {
            return Ok(None);
        }
        // Store::create hashes these bytes. Capture only needs to recheck identity.
        let (bytes, identity) = blocking(move || {
            let file = File::open(recovery::execd_file(&bind)?.0).map_err(io)?;
            let info = file.metadata().map_err(io)?;
            let bytes = read_file(file, info.len())?;
            adx_core::checkpoint::verify_elf(&bytes, std::env::consts::ARCH)?;
            Ok((bytes, file_id(&info)))
        })
        .await?;
        store.create(&digest, bytes).await?;
        Ok(Some(VerifiedTree { digest, identity }))
    }
}

fn install(root: &Path, digest: &str, data: &[u8]) -> Result<VerifiedTree> {
    adx_core::checkpoint::verify_elf(data, std::env::consts::ARCH)?;
    let parent = root.join("execd");
    trusted(&parent, true)?;
    let tree = parent.join(digest);
    let tmp = parent.join(format!(".prepare-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&tmp).map_err(io)?;
    let result = (|| {
        let staged = tmp.join("tree");
        fs::create_dir_all(staged.join("usr/local/bin")).map_err(io)?;
        let mut file = File::create_new(staged.join(ELF)).map_err(io)?;
        file.write_all(data).map_err(io)?;
        file.set_permissions(fs::Permissions::from_mode(0o555))
            .map_err(io)?;
        file.sync_all().map_err(io)?;
        for part in ["usr/local/bin", "usr/local", "usr", ""] {
            let dir = staged.join(part);
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).map_err(io)?;
            File::open(&dir).and_then(|d| d.sync_all()).map_err(io)?;
        }
        // Only a verified replacement can displace a damaged historical tree.
        // The current deployment never enters this path.
        if tree.try_exists().map_err(io)? {
            trusted(&tree, true)?;
            fs::rename(&tree, tmp.join("broken")).map_err(io)?;
        }
        fs::rename(&staged, &tree).map_err(io)?;
        File::open(parent).and_then(|d| d.sync_all()).map_err(io)?;
        let info = file.metadata().map_err(io)?;
        Ok(VerifiedTree::new(digest.into(), &info))
    })();
    let _ = fs::remove_dir_all(tmp);
    result
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use adx_checkpoint_storage::{execd::MAX_ELF, ObjectCheckpointStore};
    use object_store::memory::InMemory;
    use tracing_subscriber::util::SubscriberInitExt;

    #[test]
    fn eviction_allows_reinstall_before_quarantine_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let id = "a".repeat(64);
        let tree = root.join("execd").join(&id);
        fs::create_dir_all(&tree).unwrap();
        let cache = Cache::default();
        cache
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_default()
            .evicting = Some(Arc::default());
        let old = quarantine(root, &cache, &id).unwrap().unwrap();
        // Interleave a new install as soon as the digest is available again.
        assert!(!cache.lock().unwrap().contains_key(&id));
        fs::create_dir(&tree).unwrap();
        fs::remove_dir_all(old).unwrap();
        assert!(tree.is_dir());

        // A pin acquired between victim selection and rename follows the reinstall.
        let entry = Entry {
            evicting: Some(Arc::default()),
            resident: Resident::new(3),
            ..Default::default()
        };
        let pin = entry.resident.pin();
        cache.lock().unwrap().insert(id.clone(), entry);
        quarantine(root, &cache, &id).unwrap();
        let entries = cache.lock().unwrap();
        assert!(Arc::ptr_eq(&pin, &entries[&id].resident.pin()));
        assert!(entries[&id].evicting.is_none());
        assert_eq!(entries[&id].resident.bytes, 0);
    }

    #[test]
    fn missing_victim_releases_its_charge() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::create_dir(root.join("execd")).unwrap();
        let cache = Cache::default();
        let id = "a".repeat(64);
        let entry = Entry {
            resident: Resident::new(42),
            evicting: Some(Arc::default()),
            ..Default::default()
        };
        let _pin = entry.resident.pin();
        cache.lock().unwrap().insert(id.clone(), entry);
        quarantine(root, &cache, &id).unwrap();
        assert_eq!(cache.lock().unwrap()[&id].resident.bytes, 0);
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
        let source = History::open(&a, 1).unwrap().unwrap();
        let b = fixture("B");
        fs::create_dir(root.join("B/execd").join(digest)).unwrap();
        let target = History::open(&b, MAX_ELF as u64).unwrap().unwrap();
        let bind = |node: &History, digest: &str| Bootstrap {
            root: node.root.join("execd").join(digest).display().to_string(),
            ..a.clone()
        };
        let cold = bind(&target, digest);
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
        assert!(target.prepare(&store, &cold, true).await.is_err());
        // Cancel the only caller while the storage check is still in flight.
        let other_store = backend("cancel");
        let mut pending = Box::pin(source.prepare(&other_store, &a, false));
        assert!(futures_util::poll!(&mut pending).is_pending());
        drop(pending);
        assert_eq!(source.slots.available_permits(), 1);
        // On this single-thread runtime the admitted worker has not run yet.
        let mut repeat = Box::pin(source.prepare(&other_store, &a, false));
        assert!(futures_util::poll!(&mut repeat).is_pending());
        assert_eq!(source.slots.available_permits(), 1);
        assert!(repeat.await.unwrap().is_some());
        assert_eq!(
            source.operations.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        let upload = source.prepare(&store, &a, false).await.unwrap().unwrap();
        assert_eq!(upload.recheck(&a).unwrap(), digest);
        assert!(source.prepare(&store, &a, false).await.unwrap().is_none());
        let small = History::open(&b, 1).unwrap().unwrap();
        assert!(matches!(
            small.prepare(&store, &cold, true).await,
            Err(Error::Invalid(_))
        ));
        assert!(!Path::new(&cold.root).join("usr").exists());
        let results =
            futures_util::future::join_all((0..100).map(|_| target.prepare(&store, &cold, true)))
                .await;
        // One miss before publication plus one download for all 100 clients.
        assert_eq!(
            target.operations.load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        let mut verified = results.into_iter().map(|result| result.unwrap().unwrap());
        let proof = verified.next().unwrap();
        assert_eq!(proof.recheck(&cold).unwrap(), digest);
        for tree in verified {
            assert_eq!(tree.recheck(&cold).unwrap(), digest);
        }
        assert!(proof.recheck(&b).is_err());
        assert_eq!(recovery::verify_execd(&cold).unwrap(), digest);
        assert_eq!(
            recovery::verify_execd(&b).unwrap(),
            b.execd_digest().unwrap()
        );
        let second = backend("other");
        target.prepare(&second, &cold, false).await.unwrap();
        let size = fs::metadata(Path::new(&cold.root).join(ELF)).unwrap().len();
        let key = b.execd_digest().unwrap();
        let data = fs::read(root.join("B.elf")).unwrap();
        let budget = size + data.len() as u64 - 1;
        let c = History::open(&fixture("C"), budget).unwrap().unwrap();
        let next = bind(&c, digest);
        // Cancel the caller that started the download while another is waiting.
        let mut leader = Box::pin(c.prepare(&second, &next, true));
        let mut waiter = Box::pin(c.prepare(&second, &next, true));
        assert!(futures_util::poll!(&mut leader).is_pending());
        assert!(futures_util::poll!(&mut waiter).is_pending());
        drop(leader);
        waiter.await.unwrap();
        assert_eq!(c.operations.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(recovery::verify_execd(&next).unwrap(), digest);
        let elf = Path::new(&cold.root).join(ELF);
        let replacement = elf.with_extension("replacement");
        fs::copy(&elf, &replacement).unwrap();
        fs::rename(replacement, &elf).unwrap();
        assert!(
            proof.recheck_restart(&cold).await.is_err(),
            "replaced inode cannot reuse a measurement"
        );
        assert!(History::measure(&cold).await.is_ok());
        // Under pressure the active pin and local recovery each independently
        // prohibit eviction. Once neither applies, an idle download is reusable space.
        // Restart must account for an earlier download before admitting new bytes.
        let restarted = History::open(&fixture("C"), budget).unwrap().unwrap();
        assert!(restarted.cache_install(key, &data).is_err());
        let retained = restarted.pin(&next);
        restarted.inventory_ready();
        drop(retained);
        {
            let previous = restarted.cache.lock().unwrap();
            assert!(previous[digest].retention == Retention::Managed);
            assert_eq!(previous[digest].resident.bytes, size);
        }
        // A new node session with no references can discard the old deployment.
        let stale = root
            .join("B/execd")
            .join(format!(".prepare-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&stale).unwrap();
        let clean = History::open(&b, 1).unwrap().unwrap();
        assert!(!stale.exists());
        clean.inventory_ready();
        assert!(!Path::new(&cold.root).exists());
        assert!(Path::new(&b.root).exists());
        // A and C fit together once the one idle version is retired.
        let other = fixture("C");
        let third = fs::read(root.join("C.elf")).unwrap();
        let capacity = size + third.len() as u64;
        let retry_node = History::open(&b, capacity).unwrap().unwrap();
        let victim = other.execd_digest().unwrap().to_owned();
        store
            .execd_store()
            .unwrap()
            .create(&victim, third)
            .await
            .unwrap();
        fs::create_dir(retry_node.root.join("execd").join(&victim)).unwrap();
        retry_node.cache.lock().unwrap().insert(
            victim.clone(),
            Entry {
                resident: Resident::new(capacity),
                last_use: Some(Instant::now()),
                ..Default::default()
            },
        );
        let (ready, started) = tokio::sync::oneshot::channel();
        let (resume, blocked) = tokio::sync::oneshot::channel();
        *retry_node.before_retire.lock().unwrap() = Some((ready, blocked));
        let mut first = Box::pin(retry_node.prepare(&store, &cold, true));
        tokio::select! {
            _ = started => drop(first),
            _ = &mut first => panic!("install did not block"),
        }
        assert_eq!(retry_node.slots.available_permits(), 1);
        let mut retry = Box::pin(retry_node.prepare(&store, &cold, true));
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(
            retry_node
                .operations
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        // Waiting for the victim must leave the second slot for a local hit.
        let retiring = bind(&retry_node, &victim);
        let mut waiting_victim = Box::pin(retry_node.prepare(&store, &retiring, true));
        assert!(futures_util::poll!(&mut waiting_victim).is_pending());
        assert_eq!(retry_node.slots.available_permits(), 1);
        assert!(retry_node
            .prepare(&store, &b, true)
            .await
            .unwrap()
            .is_some());
        assert!(retry_node.maintenance.try_lock().is_err());
        let (renamed, cleaning) = tokio::sync::oneshot::channel();
        let (finish, blocked) = tokio::sync::oneshot::channel();
        *retry_node.before_cleanup.lock().unwrap() = Some((renamed, blocked));
        resume.send(()).unwrap();
        let deadline = std::time::Duration::from_secs(10);
        tokio::time::timeout(deadline, cleaning)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            retry_node.cache.lock().unwrap()[digest].resident.bytes,
            size
        );
        // C has an archive. It must finish reinstalling and free the second slot
        // for B while A is still cleaning up the old C directory.
        let progress = tokio::time::timeout(deadline, async {
            assert!(waiting_victim.await.unwrap().is_some());
            assert_eq!(retry_node.slots.available_permits(), 1);
            assert!(retry_node
                .prepare(&store, &b, true)
                .await
                .unwrap()
                .is_some());
        })
        .await;
        finish.send(()).unwrap();
        retry.await.unwrap();
        progress.expect("slow cleanup blocked unrelated restores");
        assert_eq!(recovery::verify_execd(&retiring).unwrap(), victim);
        assert_eq!(retry_node.slots.available_permits(), 2);
        assert_eq!(
            retry_node.cache.lock().unwrap()[digest].resident.bytes,
            size
        );
        let pin = c.pin(&next);
        assert!(c.cache_install(key, &data).is_err());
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
        assert!(c.cache_install(key, &data).is_err());
        assert!(Path::new(&next.root).exists());
        let cached = Path::new(&next.root).join(ELF);
        let mut corrupt = fs::read(&cached).unwrap();
        *corrupt.last_mut().unwrap() ^= 1;
        fs::write(cached, corrupt).unwrap();
        assert!(History::measure(&next).await.is_err());
        c.prepare(&second, &next, true).await.unwrap();
        assert_eq!(recovery::verify_execd(&next).unwrap(), digest);
        c.release_snapshot(&snapshot.artifact.location);
        // Reclaim the oldest immediately, but keep the newer entry when we fit exactly.
        let newer = "f".repeat(64);
        let path = c.root.join("execd").join(&newer);
        fs::create_dir(&path).unwrap();
        c.cache.lock().unwrap().insert(
            newer,
            Entry {
                resident: Resident::new(size - 1),
                last_use: Some(Instant::now()),
                ..Default::default()
            },
        );
        c.cache_install(key, &data).unwrap();
        assert!(path.exists());
        assert!(!Path::new(&next.root).exists());
        assert_eq!(recovery::verify_execd(&bind(&c, key)).unwrap(), key);

        // Pin B so retiring the idle entry alone cannot make room for A.
        let _live = c.pin(&bind(&c, key));
        fs::remove_dir(&path).unwrap();
        fs::write(&path, b"not a directory").unwrap(); // cleanup fails even as root
        let log = root.join("cleanup.log");
        let _subscriber = tracing_subscriber::fmt()
            .with_writer(File::create(&log).unwrap())
            .set_default();
        let result = c.cache_install(digest, &fs::read(root.join("A.elf")).unwrap());
        assert!(matches!(result, Err(Error::Unavailable(e)) if e == "cache pinned or full"));
        assert_eq!(recovery::verify_execd(&bind(&c, key)).unwrap(), key);
        assert!(fs::read_to_string(log)
            .unwrap()
            .contains("cannot remove unused Execd tree"));
    }
}
