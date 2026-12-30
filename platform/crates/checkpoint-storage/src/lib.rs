//! Checkpoint data access and authoritative reclamation for node-local, S3, and shared filesystems.
mod afs_ownerfs;
pub mod cache;
pub mod execd;
mod filesystem;
mod object;
mod orphans;
pub mod reclaim;
use adx_core::{CheckpointArtifact, Error, Result};
pub use afs_ownerfs::{afs_ownerfs_capability, parse_afs_scope, AfsStoreIdentity};
use async_trait::async_trait;
pub use filesystem::FilesystemCheckpointStore;
pub use object::ObjectCheckpointStore;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
pub const DEFAULT_CACHE_MAX_ENTRIES: usize = 500;
pub const DEFAULT_CACHE_BUDGET_BYTES: u64 = 50 * 1024 * 1024 * 1024;
fn default_cache_max_entries() -> usize {
    DEFAULT_CACHE_MAX_ENTRIES
}
fn default_cache_budget_bytes() -> u64 {
    DEFAULT_CACHE_BUDGET_BYTES
}
pub fn now() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_secs())
        .map_err(|_| Error::Unavailable("system clock before epoch".into()))
}
/// What failed while preparing a checkpoint for restore, before runtime admission.
#[derive(Debug)]
pub enum RestoreFailure {
    /// A backend that permits retry on missing restore input.
    Missing,
    /// A validated remote OwnerFS reference whose import is currently unusable.
    TemporaryOwnerfsImport(Error),
    /// All other preparation failures, even if reported as `Error::Unavailable`.
    Other(Error),
}

impl From<Error> for RestoreFailure {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

impl RestoreFailure {
    pub fn into_error(self) -> Error {
        match self {
            RestoreFailure::Missing => Error::NotFound,
            RestoreFailure::TemporaryOwnerfsImport(error) | RestoreFailure::Other(error) => error,
        }
    }
}

#[async_trait]
pub trait CheckpointAccess: Send + Sync {
    /// Separate namespace and retention from checkpoint UUIDs.
    fn execd_store(&self) -> Result<execd::Store> {
        Err(Error::Invalid("no shared Execd store configured".into()))
    }

    fn storage_alias(&self) -> &str {
        "local"
    }
    /// A stable identity for the configured shared backend. Local and
    /// unpinned remote configurations must not participate in delegation.
    fn shared_scope(&self) -> Option<&str> {
        None
    }
    /// AFS target capability, distinct from an artifact scope.
    fn afs_ownerfs_capability(&self) -> Option<&str> {
        None
    }
    /// Register the local OwnerFS store before advertising this backend.
    async fn register_afs_ownerfs(&self) -> Result<()> {
        Ok(())
    }
    /// Locally owned namespace identity (alias, scope); never an imported store.
    fn ownerfs_checkpoint_identity(&self) -> Option<(&str, &str)> {
        None
    }
    /// Reclaim an instance-local checkpoint after Coordinator authorization.
    async fn reclaim_owner_checkpoint(&self, _artifact: &CheckpointArtifact) -> Result<()> {
        Err(Error::Invalid(
            "checkpoint backend has no OwnerFS reclaim authority".into(),
        ))
    }
    fn validate_policy(&self, policy: adx_core::lifecycle::CheckpointStorage) -> Result<()> {
        if policy == adx_core::lifecycle::CheckpointStorage::Shared
            && self.storage_alias() == "local"
        {
            return Err(Error::Invalid(
                "shared checkpoint storage is not configured on this node".into(),
            ));
        }
        Ok(())
    }
    async fn publish_with_policy(
        &self,
        staged: &Path,
        policy: adx_core::lifecycle::CheckpointStorage,
    ) -> Result<CheckpointArtifact> {
        self.validate_policy(policy)?;
        if policy == adx_core::lifecycle::CheckpointStorage::Local {
            self.retain_staged(staged).await
        } else {
            self.seal(staged).await
        }
    }
    /// A private capture directory visible to the execution backend; it may be shared-filesystem backed.
    async fn begin_capture(&self) -> Result<PathBuf>;
    /// Durable input reservations recorded before a running capture starts.
    /// Zero size denotes an incomplete capture, which must never be restored.
    fn capture_references(&self, staged: &Path) -> Result<Vec<CheckpointArtifact>> {
        Ok(vec![CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: staged.to_string_lossy().into_owned(),
            size_bytes: 0,
        }])
    }
    /// Discard a local staging directory after its execution has stopped.
    async fn discard_staged(&self, staged: &Path) -> Result<()>;
    /// Preserve a complete local recovery point for running capture or upload rollback.
    async fn retain_staged(&self, staged: &Path) -> Result<CheckpointArtifact>;
    /// Validate a complete, readable local artifact or finish its remote upload.
    /// Completes the backend publication contract. Local-only guarantees readable
    /// files without forcing writeback; shared backends complete their persistence barrier.
    /// The caller must still commit authoritative metadata before acknowledging.
    async fn seal(&self, staged: &Path) -> Result<CheckpointArtifact>;
    async fn prepare_restore(&self, artifact: &CheckpointArtifact) -> Result<RestoreAccess>;
    /// Prepare a restore while preserving the backend's automatic recovery retry policy.
    async fn prepare_restore_classified(
        &self,
        artifact: &CheckpointArtifact,
    ) -> std::result::Result<RestoreAccess, RestoreFailure> {
        self.prepare_restore(artifact).await.map_err(|error| {
            if error == Error::NotFound {
                RestoreFailure::Missing
            } else {
                RestoreFailure::Other(error)
            }
        })
    }
    /// Protect an execution's reference without reading or materializing its files.
    /// Backends without a reusable cache rely on the authoritative retention catalog.
    async fn protect_execution(
        &self,
        _artifact: &CheckpointArtifact,
    ) -> Result<Box<dyn Send + Sync>> {
        Ok(Box::new(()))
    }
    /// Protect inputs of an already running execution. Existing copies need not
    /// be rehashed; missing necessary inputs may be materialized and verified.
    /// Restore must use prepare_restore instead.
    async fn retain_execution(&self, artifact: &CheckpointArtifact) -> Result<RestoreAccess> {
        self.prepare_restore(artifact).await
    }
    async fn release(&self, artifact: &CheckpointArtifact) -> Result<()>;
    /// The authoritative result references the published artifact; upload staging
    /// may now be reclaimed independently of downloaded execution files.
    async fn committed(&self, _artifact: &CheckpointArtifact) -> Result<()> {
        Ok(())
    }
    async fn validate_artifact(&self, artifact: &CheckpointArtifact) -> Result<()> {
        self.prepare_restore(artifact).await.map(|_| ())
    }
    /// Admission is closed and backend reconciliation has completed. Only remove
    /// node-private unreferenced files, never cluster-shared objects.
    async fn reconcile_local(&self, _retained: &[CheckpointArtifact]) -> Result<()> {
        Ok(())
    }
    /// All active execution inputs are protected. Retry private cache maintenance
    /// without sweeping local capture directories against an older catalog.
    /// Transient filesystem errors may be returned and retried independently.
    async fn maintain_cache(&self) -> Result<()> {
        Ok(())
    }
}
/// Pins downloaded files until the backend no longer reads them.
/// A restore may keep memory mapped files open after its RPC has returned.
pub struct RestoreAccess {
    path: PathBuf,
    _pin: Option<Box<dyn Send + Sync>>,
}
impl RestoreAccess {
    fn local(path: PathBuf) -> Self {
        Self { path, _pin: None }
    }
    fn pinned(path: PathBuf, pin: object::CacheLease) -> Self {
        Self {
            path,
            _pin: Some(Box::new(pin)),
        }
    }
}
impl std::ops::Deref for RestoreAccess {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.path
    }
}
/// Node-local durable files; access remains bound to this local storage volume.
pub struct LocalCheckpointStore {
    root: PathBuf,
}
impl LocalCheckpointStore {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root).map_err(io_error)?;
        Ok(Self {
            root: std::fs::canonicalize(root).map_err(io_error)?,
        })
    }
    fn owned_path(&self, path: &Path) -> Result<PathBuf> {
        let path = std::fs::canonicalize(path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::NotFound
            } else {
                io_error(error)
            }
        })?;
        if path.parent() != Some(self.root.as_path()) {
            return Err(Error::Invalid("checkpoint outside storage root".into()));
        }
        Ok(path)
    }
}
fn io_error(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("checkpoint storage: {e}"))
}
// Keep errno through filesystem validation so only remote OwnerFS reads can
// distinguish network loss from missing or structurally invalid inputs.
pub(crate) enum CheckpointReadFailure {
    Io(std::io::Error),
    Invalid(Error),
}

impl From<std::io::Error> for CheckpointReadFailure {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<Error> for CheckpointReadFailure {
    fn from(error: Error) -> Self {
        Self::Invalid(error)
    }
}

impl CheckpointReadFailure {
    fn into_error(self) -> Error {
        match self {
            CheckpointReadFailure::Io(error) => io_error(error),
            CheckpointReadFailure::Invalid(error) => error,
        }
    }
}

fn scan(path: &Path) -> Result<u64> {
    let meta = std::fs::symlink_metadata(path).map_err(io_error)?;
    if meta.is_symlink() {
        return Err(Error::Invalid("checkpoint symlink is not allowed".into()));
    }
    let mut size = 0u64;
    if meta.is_dir() {
        for entry in std::fs::read_dir(path).map_err(io_error)? {
            size = size
                .checked_add(scan(&entry.map_err(io_error)?.path())?)
                .ok_or_else(|| Error::Invalid("checkpoint size overflow".into()))?;
        }
    } else if meta.is_file() {
        size = meta.len();
    } else {
        return Err(Error::Invalid("checkpoint contains special file".into()));
    }
    Ok(size)
}
#[async_trait]
impl CheckpointAccess for LocalCheckpointStore {
    async fn reconcile_local(&self, retained: &[CheckpointArtifact]) -> Result<()> {
        let mut keep = std::collections::BTreeSet::new();
        for batch in retained.chunks(256) {
            keep.extend(
                batch
                    .iter()
                    .filter(|a| a.storage == "local")
                    .map(|a| PathBuf::from(&a.location)),
            );
            tokio::task::yield_now().await;
        }
        let retained = keep;
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            for entry in std::fs::read_dir(root).map_err(io_error)? {
                let entry = entry.map_err(io_error)?;
                if uuid::Uuid::parse_str(&entry.file_name().to_string_lossy()).is_err()
                    || retained.contains(&entry.path())
                {
                    continue;
                }
                let ty = entry.file_type().map_err(io_error)?;
                if ty.is_dir() {
                    std::fs::remove_dir_all(entry.path()).map_err(io_error)?;
                } else if ty.is_symlink() {
                    std::fs::remove_file(entry.path()).map_err(io_error)?;
                }
            }
            Ok(())
        })
        .await
        .map_err(io_error)?
    }
    async fn begin_capture(&self) -> Result<PathBuf> {
        let path = self.root.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&path).map_err(io_error)?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
            .map_err(io_error)?;
        Ok(path)
    }
    async fn discard_staged(&self, staged: &Path) -> Result<()> {
        self.release(&CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: staged.to_string_lossy().into_owned(),
            size_bytes: 0,
        })
        .await
    }
    async fn retain_staged(&self, staged: &Path) -> Result<CheckpointArtifact> {
        self.seal(staged).await
    }
    async fn seal(&self, staged: &Path) -> Result<CheckpointArtifact> {
        let path = self.owned_path(staged)?;
        let copy = path.clone();
        let size = tokio::task::spawn_blocking(move || scan(&copy))
            .await
            .map_err(io_error)??;
        if size == 0 {
            return Err(Error::Invalid("empty checkpoint".into()));
        }
        Ok(CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: path.to_string_lossy().into_owned(),
            size_bytes: size,
        })
    }
    async fn prepare_restore(&self, artifact: &CheckpointArtifact) -> Result<RestoreAccess> {
        if artifact.storage != "local" || artifact.size_bytes == 0 {
            return Err(Error::Invalid("unsupported checkpoint storage".into()));
        }
        let path = self.owned_path(Path::new(&artifact.location))?;
        let copy = path.clone();
        let size = tokio::task::spawn_blocking(move || scan(&copy))
            .await
            .map_err(io_error)??;
        if size != artifact.size_bytes {
            return Err(Error::Invalid("checkpoint artifact size changed".into()));
        }
        Ok(RestoreAccess::local(path))
    }
    async fn release(&self, artifact: &CheckpointArtifact) -> Result<()> {
        if artifact.storage != "local" {
            return Err(Error::Invalid("unsupported checkpoint storage".into()));
        }
        let path = Path::new(&artifact.location);
        if path.parent() != Some(self.root.as_path()) {
            return Err(Error::Invalid("checkpoint outside storage root".into()));
        }
        if !path.exists() {
            return Ok(());
        }
        let path = self.owned_path(path)?;
        tokio::task::spawn_blocking(move || std::fs::remove_dir_all(path))
            .await
            .map_err(io_error)?
            .map_err(io_error)
    }
}

/// Credential values are supplied by the deployment environment (AWS_*), never
/// embedded into portable artifact records. Other stores implement CheckpointAccess.
#[derive(serde::Deserialize)]
#[serde(remote = "Self", tag = "kind", rename_all = "snake_case")]
pub enum StorageConfig {
    AfsOwnerfs {
        alias: String,
        root: PathBuf,
        socket: PathBuf,
    },
    DistributedFs {
        alias: String,
        mount_root: PathBuf,
        prefix: PathBuf,
    },
    Local {
        root: PathBuf,
    },
    S3 {
        alias: String,
        bucket: String,
        region: String,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        allow_http: bool,
        prefix: String,
        root: PathBuf,
        #[serde(default = "default_cache_budget_bytes")]
        cache_budget_bytes: u64,
        #[serde(default = "default_cache_max_entries")]
        cache_max_entries: usize,
    },
}
// Internally tagged enums buffer the input before choosing a variant. Inspect
// the keys here so options for another target cannot disappear in that buffer.
fn backend_config<'de, D: serde::Deserializer<'de>>(
    input: D,
    reclaimer: bool,
) -> std::result::Result<serde_json::Value, D::Error> {
    use serde::de::{Error as _, MapAccess, Visitor};
    use serde_json::{Map, Value};
    struct Backend;
    impl<'de> Visitor<'de> for Backend {
        type Value = Map<String, Value>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a checkpoint backend object")
        }
        fn visit_map<A: MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut fields = Map::new();
            while let Some((key, value)) = map.next_entry()? {
                if fields.insert(key, value).is_some() {
                    return Err(A::Error::custom("duplicate checkpoint backend field"));
                }
            }
            Ok(fields)
        }
    }
    let fields = input.deserialize_map(Backend)?;
    let kind = fields.get("kind").and_then(Value::as_str);
    let s3 = kind == Some("s3");
    let shared = s3 || kind == Some("distributed_fs");
    let supported = |key: &str| match key {
        "kind" => Some(true),
        "alias" | "prefix" => Some(shared),
        "mount_root" => Some(kind == Some("distributed_fs")),
        "root" => Some(!reclaimer && (s3 || kind == Some("local"))),
        "cache_budget_bytes" | "cache_max_entries" => Some(!reclaimer && s3),
        "bucket" | "region" | "endpoint" | "allow_http" => Some(s3),
        _ => None,
    };
    if let Some(key) = fields.keys().find(|k| supported(k) == Some(false)) {
        return Err(D::Error::custom(format!(
            "checkpoint backend does not accept {key}"
        )));
    }
    adx_core::compat::warn_unknown(
        if reclaimer {
            "ReclaimerConfig"
        } else {
            "StorageConfig"
        },
        fields.keys().filter(|k| supported(k).is_none()),
        &[],
    );
    Ok(Value::Object(fields))
}

impl<'de> serde::Deserialize<'de> for StorageConfig {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> std::result::Result<Self, D::Error> {
        Self::deserialize(backend_config(input, false)?).map_err(serde::de::Error::custom)
    }
}

impl StorageConfig {
    /// Returns a stable, non-secret identity for the exact remote target used by
    /// this process. An SDK-inherited endpoint is intentionally insufficient:
    /// delegation requires a configured target bound into artifact metadata.
    pub fn shared_scope(&self) -> Option<String> {
        let Self::S3 {
            alias,
            bucket,
            region,
            endpoint: Some(endpoint),
            prefix,
            ..
        } = self
        else {
            return None;
        };
        s3_scope(alias, bucket, region, endpoint, prefix)
    }

    pub fn build(self) -> Result<Arc<dyn CheckpointAccess>> {
        self.build_owned(None)
    }
    pub fn build_for_node(
        self,
        node_id: String,
        session_id: String,
    ) -> Result<Arc<dyn CheckpointAccess>> {
        self.build_owned(Some((node_id, session_id)))
    }
    fn build_owned(self, owner: Option<(String, String)>) -> Result<Arc<dyn CheckpointAccess>> {
        let scope = self.shared_scope().unwrap_or_default();
        match self {
            Self::AfsOwnerfs {
                alias,
                root,
                socket,
            } => Ok(Arc::new(afs_ownerfs::AfsOwnerfsStore::new(
                alias, root, socket,
            )?)),
            Self::DistributedFs {
                alias,
                mount_root,
                prefix,
            } => Ok(Arc::new(FilesystemCheckpointStore::new(
                alias, mount_root, prefix,
            )?)),
            Self::Local { root } => Ok(Arc::new(LocalCheckpointStore::new(root)?)),
            Self::S3 {
                alias,
                bucket,
                region,
                endpoint,
                allow_http,
                prefix,
                root,
                cache_budget_bytes,
                cache_max_entries,
            } => {
                adx_transport::install_crypto_provider();
                let mut builder = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(region)
                    .with_allow_http(allow_http);
                if let Some(endpoint) = endpoint {
                    builder = builder.with_endpoint(endpoint);
                }
                let remote = builder.build().map_err(io_error)?;
                let store = ObjectCheckpointStore::new_scoped(
                    alias,
                    scope,
                    Arc::new(remote),
                    prefix,
                    root,
                    cache_budget_bytes,
                )?
                .with_max_entries(cache_max_entries)?;
                let store = if let Some((node, session)) = owner {
                    store.with_owner(node, session)?
                } else {
                    store
                };
                Ok(Arc::new(store))
            }
        }
    }
}

fn s3_scope(
    alias: &str,
    bucket: &str,
    region: &str,
    endpoint: &str,
    prefix: &str,
) -> Option<String> {
    if alias.is_empty()
        || bucket.is_empty()
        || region.is_empty()
        || endpoint.trim().is_empty()
        || prefix.is_empty()
    {
        return None;
    }
    let mut hash = Sha256::new();
    for value in ["s3-v1", alias, endpoint, bucket, region, prefix] {
        hash.update(value.as_bytes());
        hash.update([0]);
    }
    Some(format!("s3:{:x}", hash.finalize()))
}
