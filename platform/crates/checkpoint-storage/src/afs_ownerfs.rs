//! Local capture with AFS-managed read-only NFS imports for remote restores.
use super::{filesystem::open_sealed_artifact, io_error, CheckpointAccess, RestoreAccess};
use crate::FilesystemCheckpointStore;
use adx_core::{lifecycle::CheckpointStorage, CheckpointArtifact, Error, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const MARKER: &str = ".adx-checkpoint-instance";
const SCOPE_PREFIX: &str = "afs-ownerfs:v1:";
const BASE: &str = "http://localhost/v1/checkpoint-stores";
const RESPONSE_LIMIT: usize = 16 * 1024;

/// The identity of one physical checkpoint namespace, not an AFS node address.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AfsStoreIdentity {
    pub store_id: Uuid,
    pub incarnation: Uuid,
}

impl AfsStoreIdentity {
    pub fn scope(self) -> String {
        format!("{SCOPE_PREFIX}{}:{}", self.store_id, self.incarnation)
    }
}

fn canonical_uuid(raw: &str) -> Result<Uuid> {
    let invalid = || Error::Invalid("noncanonical AFS checkpoint UUID".into());
    let id = Uuid::parse_str(raw).map_err(|_| invalid())?;
    if id.is_nil() || id.to_string() != raw {
        return Err(invalid());
    }
    Ok(id)
}

/// Parse a canonical AFS checkpoint scope. Capability markers are not scopes.
pub fn parse_afs_scope(scope: &str) -> Result<AfsStoreIdentity> {
    let (store_id, incarnation) = scope
        .strip_prefix(SCOPE_PREFIX)
        .and_then(|value| value.split_once(':'))
        .ok_or_else(|| Error::Invalid("invalid AFS checkpoint scope".into()))?;
    Ok(AfsStoreIdentity {
        store_id: canonical_uuid(store_id)?,
        incarnation: canonical_uuid(incarnation)?,
    })
}

/// Coordinator advertisement for a configured AFS checkpoint alias.
pub fn afs_ownerfs_capability(alias: &str) -> String {
    format!("afs-ownerfs:cap:v1:{alias}")
}

pub(crate) fn read_identity(root: &Path) -> Result<AfsStoreIdentity> {
    let path = root.join(MARKER);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(Error::Invalid(
            "invalid AFS checkpoint identity marker".into(),
        ));
    }
    let mut bytes = Vec::new();
    file.take(1025).read_to_end(&mut bytes).map_err(io_error)?;
    if bytes.len() > 1024 {
        return Err(Error::Invalid(
            "oversized AFS checkpoint identity marker".into(),
        ));
    }
    let identity: AfsStoreIdentity = serde_json::from_slice(&bytes)
        .map_err(|_| Error::Invalid("malformed AFS checkpoint identity marker".into()))?;
    parse_afs_scope(&identity.scope())
}

fn initialize_identity(root: &Path) -> Result<AfsStoreIdentity> {
    let marker = root.join(MARKER);
    match std::fs::symlink_metadata(&marker) {
        Ok(_) => return read_identity(root),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(io_error(err)),
    }
    let identity = AfsStoreIdentity {
        store_id: Uuid::new_v4(),
        incarnation: Uuid::new_v4(),
    };
    let tmp = root.join(format!("{MARKER}-{}", identity.incarnation));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(io_error)?;
    let result = (|| {
        file.write_all(&serde_json::to_vec(&identity).map_err(io_error)?)
            .map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        match std::fs::hard_link(&tmp, &marker) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(err) => Err(io_error(err)),
        }
    })();
    let cleanup = std::fs::remove_file(tmp).map_err(io_error);
    result?;
    cleanup?;
    std::fs::File::open(root)
        .map_err(io_error)?
        .sync_all()
        .map_err(io_error)?;
    read_identity(root)
}

#[derive(Deserialize)]
struct StoreResponse {
    store_id: Uuid,
    incarnation: Uuid,
    path: Option<PathBuf>,
}

impl StoreResponse {
    fn verify(self, expected: AfsStoreIdentity) -> Result<Self> {
        if self.store_id != expected.store_id || self.incarnation != expected.incarnation {
            return Err(Error::Conflict);
        }
        Ok(self)
    }
}

pub(crate) struct AfsOwnerfsStore {
    local: FilesystemCheckpointStore,
    root: PathBuf,
    identity: AfsStoreIdentity,
    capability: String,
    scope: String,
    client: reqwest::Client,
    import_probe: Arc<tokio::sync::Semaphore>,
}

impl AfsOwnerfsStore {
    pub(crate) fn new(alias: String, root: PathBuf, socket: PathBuf) -> Result<Self> {
        if alias.is_empty()
            || alias == "local"
            || !alias
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || !root.is_absolute()
            || !socket.is_absolute()
        {
            return Err(Error::Invalid(
                "invalid AFS checkpoint store configuration".into(),
            ));
        }
        std::fs::create_dir_all(&root).map_err(io_error)?;
        let root = std::fs::canonicalize(root).map_err(io_error)?;
        let identity = initialize_identity(&root)?;
        let capability = afs_ownerfs_capability(&alias);
        let scope = identity.scope();
        let local = FilesystemCheckpointStore::for_ownerfs(alias, scope.clone(), root.clone())?;
        adx_transport::install_crypto_provider();
        let client = reqwest::Client::builder()
            .unix_socket(socket)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(io_error)?;
        Ok(Self {
            local,
            root,
            identity,
            capability,
            scope,
            client,
            import_probe: Arc::new(tokio::sync::Semaphore::new(1)),
        })
    }

    async fn request(&self, request: reqwest::RequestBuilder) -> Result<StoreResponse> {
        let request_error = |_| Error::Unavailable("AFS checkpoint request failed".into());
        let mut response = request.send().await.map_err(request_error)?;
        match response.status().as_u16() {
            200..=299 => {}
            404 => return Err(Error::NotFound),
            409 => return Err(Error::Conflict),
            status => {
                return Err(Error::Unavailable(format!(
                    "AFS checkpoint API returned {status}"
                )));
            }
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if chunk.len() > RESPONSE_LIMIT - bytes.len() {
                return Err(Error::Unavailable(
                    "AFS checkpoint response too large".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(io_error)
    }

    fn reference_identity(&self, artifact: &CheckpointArtifact) -> Result<AfsStoreIdentity> {
        if artifact.storage != self.storage_alias() {
            return Err(Error::Invalid(
                "artifact does not belong to AFS checkpoint backend".into(),
            ));
        }
        canonical_uuid(&artifact.location)?;
        parse_afs_scope(&artifact.scope)
    }

    async fn import(&self, identity: AfsStoreIdentity) -> Result<PathBuf> {
        let url = format!("{BASE}/{}", identity.store_id);
        self.request(
            self.client
                .get(format!("{url}?incarnation={}", identity.incarnation)),
        )
        .await?
        .verify(identity)?;
        let body = serde_json::to_vec(&serde_json::json!({"incarnation": identity.incarnation}))
            .map_err(io_error)?;
        self.request(
            self.client
                .post(format!("{url}/imports"))
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body),
        )
        .await?
        .verify(identity)?
        .path
        .ok_or_else(|| Error::Unavailable("AFS did not return a checkpoint import path".into()))
    }
}

#[async_trait]
impl CheckpointAccess for AfsOwnerfsStore {
    fn storage_alias(&self) -> &str {
        self.local.storage_alias()
    }
    fn afs_ownerfs_capability(&self) -> Option<&str> {
        Some(&self.capability)
    }
    async fn register_afs_ownerfs(&self) -> Result<()> {
        if read_identity(&self.root)? != self.identity {
            return Err(Error::Conflict);
        }
        let body = serde_json::to_vec(&self.identity).map_err(io_error)?;
        let registered = self
            .request(
                self.client
                    .post(BASE)
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body),
            )
            .await?
            .verify(self.identity)?;
        if registered.path.as_deref() != Some(self.root.as_path()) {
            return Err(Error::Invalid(
                "AFS checkpoint registration root does not match ADX".into(),
            ));
        }
        Ok(())
    }
    fn ownerfs_checkpoint_identity(&self) -> Option<(&str, &str)> {
        Some((self.storage_alias(), &self.scope))
    }
    async fn reclaim_owner_checkpoint(&self, artifact: &CheckpointArtifact) -> Result<()> {
        if self.reference_identity(artifact)? != self.identity {
            return Err(Error::Invalid("cannot reclaim a remote checkpoint".into()));
        }
        self.local.reclaim(artifact).await
    }
    fn validate_policy(&self, policy: CheckpointStorage) -> Result<()> {
        self.local.validate_policy(policy)
    }
    fn capture_references(&self, staged: &Path) -> Result<Vec<CheckpointArtifact>> {
        self.local.capture_references(staged)
    }
    async fn begin_capture(&self) -> Result<PathBuf> {
        self.local.begin_capture().await
    }
    async fn discard_staged(&self, staged: &Path) -> Result<()> {
        self.local.discard_staged(staged).await
    }
    async fn retain_staged(&self, staged: &Path) -> Result<CheckpointArtifact> {
        self.local.retain_staged(staged).await
    }
    async fn seal(&self, staged: &Path) -> Result<CheckpointArtifact> {
        self.local.seal(staged).await
    }
    async fn prepare_restore(&self, artifact: &CheckpointArtifact) -> Result<RestoreAccess> {
        let identity = self.reference_identity(artifact)?;
        if artifact.size_bytes == 0 {
            return Err(Error::Invalid(
                "incomplete capture cannot be restored".into(),
            ));
        }
        if identity == self.identity {
            return self.local.prepare_restore(artifact).await;
        }
        let root = self.import(identity).await?;
        let permit = self.import_probe.clone().try_acquire_owned().map_err(|_| {
            Error::Unavailable(
                "another AFS checkpoint filesystem probe is still in progress".into(),
            )
        })?;
        let artifact = artifact.clone();
        let check = tokio::task::spawn_blocking(move || {
            // A hard NFS syscall is not cancelable; retain the lane even after
            // the caller's deadline so repeated restores cannot pile up probes.
            let _permit = permit;
            if !root.is_absolute() || std::fs::canonicalize(&root).map_err(io_error)? != root {
                return Err(Error::Invalid("invalid AFS checkpoint import path".into()));
            }
            if read_identity(&root)? != identity {
                return Err(Error::Conflict);
            }
            let path = root.join("artifacts").join(&artifact.location);
            open_sealed_artifact(&root, &artifact, path)
        });
        tokio::time::timeout(Duration::from_secs(15), check)
            .await
            .map_err(|_| Error::Unavailable("AFS checkpoint filesystem probe timed out".into()))?
            .map_err(io_error)?
    }
    async fn release(&self, _: &CheckpointArtifact) -> Result<()> {
        // Read-only consumers never delete a source checkpoint.
        Ok(())
    }
}

#[cfg(test)]
mod tests;
