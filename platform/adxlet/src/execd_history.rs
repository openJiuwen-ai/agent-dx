//! Deployment-owned Execd trees. A checkpoint can select a digest, never a host path.
use crate::sandboxd::recovery;
use adx_checkpoint_storage::{
    cache::{Budget, Resident},
    execd::MAX_ELF,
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

const MIN_IDLE: Duration = Duration::from_secs(60);

/// Identity of the ELF verified for this capture or restore.
#[derive(Clone)]
pub struct VerifiedTree {
    digest: String,
    identity: (u64, u64, i64, i64),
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
    current: String,
    cache_bytes: u64,
    flights: Flights,
    slots: Semaphore,
    #[cfg(test)]
    operations: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    before_install: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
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
    resident: Resident,
    install: Arc<tokio::sync::Mutex<()>>,
    retention: Retention,
    evicting: bool,
    last_use: Option<Instant>,
}

impl Entry {
    fn eligible_use(&self, now: Instant) -> Option<Instant> {
        self.last_use.filter(|at| {
            self.resident.bytes > 0
                && !self.evicting
                && self.retention == Retention::Managed
                && now.duration_since(*at) >= MIN_IDLE
        })
    }
}

type Cache = Mutex<BTreeMap<String, Entry>>;

fn quarantine(root: &Path, cache: &Cache, victim: &str) -> Result<PathBuf> {
    let quarantine = root
        .join("execd")
        .join(format!(".remove-{}", uuid::Uuid::new_v4()));
    let moved = fs::rename(root.join("execd").join(victim), &quarantine);
    let mut entries = cache.lock().map_err(io)?;
    let entry = entries.get_mut(victim).ok_or_else(invalid)?;
    entry.evicting = false;
    moved.map_err(io)?;
    entry.resident.bytes = 0;
    // A new controller may have pinned this digest while rename ran unlocked.
    if entry.retention == Retention::Managed && entry.resident.idle() {
        entries.remove(victim);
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
) -> Result<VerifiedTree> {
    let size = data.len() as u64;
    let limit = budget
        .checked_sub(size)
        .ok_or_else(|| io("artifact exceeds cache budget"))?;
    let mut goal = limit;
    loop {
        let victim = {
            let mut entries = cache.lock().map_err(io)?;
            let now = Instant::now();
            let candidate = Budget::Total {
                limit,
                target: goal,
            }
            .victim(
                entries
                    .iter()
                    .filter(|(id, _)| id.as_str() != digest)
                    .map(|(id, e)| (id.as_str(), &e.resident, e.eligible_use(now))),
            )?;
            let Some((id, _)) = candidate else {
                entries.entry(digest.into()).or_default().resident.bytes = size;
                break;
            };
            goal = limit.saturating_sub(budget / 5);
            let key = id.to_owned();
            entries.get_mut(&key).ok_or_else(invalid)?.evicting = true;
            key
        };
        fs::remove_dir_all(quarantine(root, cache, &victim)?).map_err(io)?;
    }
    let result = install(root, digest, data);
    if result.is_err() {
        // The rename may already have committed before a directory sync failed.
        let bytes = root
            .join("execd")
            .join(digest)
            .join("usr/local/bin/adx-execd")
            .symlink_metadata()
            .map_or(0, |m| m.len());
        let mut entries = cache.lock().map_err(io)?;
        entries.get_mut(digest).ok_or_else(invalid)?.resident.bytes = bytes;
    }
    result
}

fn file_id(info: &fs::Metadata) -> (u64, u64, i64, i64) {
    (info.dev(), info.ino(), info.ctime(), info.ctime_nsec())
}

fn inventory(root: &Path, current: &str) -> Result<Cache> {
    let mut entries = BTreeMap::new();
    for entry in fs::read_dir(root.join("execd")).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name();
        let Some(id) = name.to_str() else { continue };
        let path = entry.path();
        if id
            .strip_prefix(".prepare-")
            .or_else(|| id.strip_prefix(".remove-"))
            .is_some_and(|suffix| uuid::Uuid::try_parse(suffix).is_ok())
        {
            if trusted(&path, true).is_ok() {
                if let Err(error) = fs::remove_dir_all(&path) {
                    adx_observability::warn!(%error, %id, "cannot clean interrupted Execd installation");
                }
            }
            continue;
        }
        if id == current || !adx_core::checkpoint::is_sha256(id) {
            continue;
        }
        let info = match trusted(&path, true)
            .and_then(|_| trusted(&path.join("usr/local/bin/adx-execd"), false))
        {
            Ok(info) => info,
            Err(error) => {
                adx_observability::warn!(%error, %id, "skipping invalid historical Execd tree");
                continue;
            }
        };
        entries.insert(
            id.into(),
            Entry {
                resident: Resident::new(info.len()),
                retention: Retention::PendingInventory,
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
            slots: Semaphore::new(2),
            #[cfg(test)]
            operations: Default::default(),
            #[cfg(test)]
            before_install: Default::default(),
            cache: inventory(root, digest)?,
            snapshots: Mutex::default(),
        })))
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
    // must retry after the old tree has been retired.
    fn pin_digest(&self, digest: &str) -> (Option<Arc<()>>, bool) {
        if digest == self.current {
            return (None, false);
        }
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let entry = entries.entry(digest.into()).or_default();
        entry.last_use = Some(Instant::now());
        (Some(entry.resident.pin()), entry.evicting)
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
        let mut victims = Vec::new();
        let mut entries = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        for (id, entry) in entries.iter_mut() {
            if entry.retention == Retention::PendingInventory {
                entry.retention = Retention::Managed;
                if entry.resident.idle() {
                    entry.evicting = true;
                    victims.push(id.clone());
                }
            }
        }
        drop(entries);
        for id in victims {
            if let Err(error) = quarantine(&self.root, &self.cache, &id)
                .and_then(|path| fs::remove_dir_all(path).map_err(io))
            {
                adx_observability::warn!(%error, %id, "cannot remove unused Execd tree");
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
        let scope = store
            .shared_scope()
            .filter(|s| !s.is_empty())
            .ok_or_else(invalid)?;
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
                    .prepare_once(store.clone(), bind.clone(), restore)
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
        restore: bool,
    ) -> Result<Option<VerifiedTree>> {
        let digest = bind.execd_digest().ok_or_else(invalid)?;
        let (pin, evicting) = self.pin_digest(digest);
        if evicting {
            return Err(io("Execd cache entry being removed"));
        }
        // A cancelled last waiter drops its shared future, but an installer
        // already on a blocking thread still owns this digest until publication.
        let install = if restore && pin.is_some() {
            let lock = {
                let entries = self.cache.lock().map_err(io)?;
                entries.get(digest).ok_or_else(invalid)?.install.clone()
            };
            Some(lock.lock_owned().await)
        } else {
            None
        };
        let _permit = self.slots.acquire().await.map_err(io)?;
        #[cfg(test)]
        self.operations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if restore {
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
        }
        // A filesystem store checks the mount and namespace before use.
        let store = tokio::task::spawn_blocking(move || store.execd_store())
            .await
            .map_err(io)??;
        if restore {
            let data = store.read(digest).await?;
            let history = self.clone();
            let key = digest.to_owned();
            let budget = self.cache_bytes;
            let installed = tokio::task::spawn_blocking(move || {
                let _guards = (pin, install);
                #[cfg(test)]
                if let Some((ready, resume)) = history.before_install.lock().unwrap().take() {
                    ready.send(()).unwrap();
                    resume.blocking_recv().unwrap();
                }
                cache_install(&history.root, &history.cache, budget, &key, &data)
            })
            .await
            .map_err(io)??;
            Ok(Some(installed))
        } else {
            let elf = Path::new(&bind.root).join("usr/local/bin/adx-execd");
            let size = tokio::fs::metadata(&elf).await.map_err(io)?.len() as usize;
            if store.present(digest, size).await? {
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
            store.create(digest, bytes).await?;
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

fn install(root: &Path, digest: &str, data: &[u8]) -> Result<VerifiedTree> {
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
        // Only a verified replacement can displace a damaged historical tree.
        // The current deployment never enters this path.
        if tree.try_exists().map_err(io)? {
            trusted(&tree, true)?;
            fs::rename(&tree, tmp.join("broken")).map_err(io)?;
        }
        fs::rename(&staged, &tree).map_err(io)?;
        File::open(parent).and_then(|d| d.sync_all()).map_err(io)?;
        let info = tree
            .join("usr/local/bin/adx-execd")
            .metadata()
            .map_err(io)?;
        Ok(VerifiedTree {
            digest: digest.into(),
            identity: file_id(&info),
        })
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
        fs::create_dir_all(&tree).unwrap();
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
        fs::remove_dir_all(old).unwrap();
        assert!(tree.is_dir());

        // A pin acquired between victim selection and rename follows the reinstall.
        let entry = Entry {
            evicting: true,
            resident: Resident::new(3),
            ..Default::default()
        };
        let pin = entry.resident.pin();
        cache.lock().unwrap().insert(id.clone(), entry);
        quarantine(root, &cache, &id).unwrap();
        let entries = cache.lock().unwrap();
        assert!(Arc::ptr_eq(&pin, &entries[&id].resident.pin()));
        assert!(!entries[&id].evicting);
        assert_eq!(entries[&id].resident.bytes, 0);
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
        let upload = source.prepare(&store, &a, false).await.unwrap().unwrap();
        assert_eq!(upload.recheck(&a).unwrap(), digest);
        assert!(source.prepare(&store, &a, false).await.unwrap().is_none());
        let small = History::open(&b, 1).unwrap().unwrap();
        assert!(small.prepare(&store, &cold, true).await.is_err());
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
        let c = History::open(&fixture("C"), MAX_ELF as u64)
            .unwrap()
            .unwrap();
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
        let elf = Path::new(&cold.root).join("usr/local/bin/adx-execd");
        let replacement = elf.with_extension("replacement");
        fs::copy(&elf, &replacement).unwrap();
        fs::rename(replacement, &elf).unwrap();
        assert!(
            proof.recheck(&cold).is_err(),
            "replaced inode cannot reuse a measurement"
        );
        assert!(History::measure(&cold).await.is_ok());
        // Under pressure the active pin and local recovery each independently
        // prohibit eviction. Once neither applies, an idle download is reusable space.
        let key = b.execd_digest().unwrap();
        let data = store.execd_store().unwrap().read(digest).await.unwrap();
        let size = data.len() as u64;
        let budget = size.max(fs::metadata(root.join("B.elf")).unwrap().len());
        // Restart must account for an earlier download before admitting new bytes.
        let restarted = History::open(&fixture("C"), MAX_ELF as u64)
            .unwrap()
            .unwrap();
        assert!(cache_install(&restarted.root, &restarted.cache, budget, key, &data).is_err());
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
        let retry_node = History::open(&b, size).unwrap().unwrap();
        let (ready, started) = tokio::sync::oneshot::channel();
        let (resume, blocked) = tokio::sync::oneshot::channel();
        *retry_node.before_install.lock().unwrap() = Some((ready, blocked));
        let mut first = Box::pin(retry_node.prepare(&store, &cold, true));
        tokio::select! {
            _ = started => drop(first),
            _ = &mut first => panic!("install did not block"),
        }
        let mut retry = Box::pin(retry_node.prepare(&store, &cold, true));
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(
            retry_node
                .operations
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        resume.send(()).unwrap();
        retry.await.unwrap();
        assert_eq!(
            retry_node.cache.lock().unwrap()[digest].resident.bytes,
            size
        );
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
        assert!(History::measure(&next).await.is_err());
        c.prepare(&second, &next, true).await.unwrap();
        assert_eq!(recovery::verify_execd(&next).unwrap(), digest);
        c.release_snapshot(&snapshot.artifact.location);
        expire();
        let data = fs::read(root.join("B.elf")).unwrap();
        cache_install(&c.root, &c.cache, budget, key, &data).unwrap();
        assert!(!Path::new(&next.root).exists());
        assert_eq!(recovery::verify_execd(&bind(&c, key)).unwrap(), key);
    }
}
