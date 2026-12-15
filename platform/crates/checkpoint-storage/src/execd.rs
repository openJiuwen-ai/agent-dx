//! Execd archives share a checkpoint backend, never a checkpoint's UUID or GC.
use super::io_error;
use adx_core::{Error, Result};
use futures_util::TryStreamExt;
use object_store::{path::Path as Key, ObjectStore, ObjectStoreExt, PutMode};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub const MAX_ELF: usize = 128 * 1024 * 1024;

fn invalid(msg: &str) -> Error {
    Error::Invalid(format!("Execd archive: {msg}"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    domain: String,
    #[serde(default)]
    denied: BTreeSet<String>,
    #[serde(default = "cache_budget")]
    pub cache_bytes: u64,
}
fn cache_budget() -> u64 {
    512 * 1024 * 1024
}

impl Policy {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let policy: Self = serde_json::from_slice(bytes).map_err(|_| invalid("invalid policy"))?;
        if policy.domain.is_empty()
            || policy.domain.len() > 128
            || !policy
                .domain
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(invalid("invalid domain"));
        }
        if policy
            .denied
            .iter()
            .any(|d| !adx_core::checkpoint::is_sha256(d))
        {
            return Err(invalid("noncanonical denied digest"));
        }
        Ok(policy)
    }
    pub fn check(&self, digest: &str) -> Result<()> {
        if !adx_core::checkpoint::is_sha256(digest) || self.denied.contains(digest) {
            return Err(invalid("invalid or disabled digest"));
        }
        Ok(())
    }

    fn path(&self, digest: &str) -> Result<String> {
        self.check(digest)?;
        Ok(format!(
            "_execd/v2/{}/linux/{}/sha256/{digest}/artifact",
            self.domain,
            std::env::consts::ARCH
        ))
    }
}

#[derive(Clone)]
pub enum Store {
    Object(Arc<dyn ObjectStore>, Key),
    Filesystem(PathBuf),
}

fn target(root: &Path, key: &str, create: bool) -> Result<PathBuf> {
    let path = root.join(key);
    let mut parent = root.to_owned();
    for part in key
        .rsplit_once('/')
        .ok_or_else(|| invalid("path"))?
        .0
        .split('/')
    {
        parent.push(part);
        if create {
            match fs::create_dir(&parent) {
                Ok(()) => File::open(parent.parent().ok_or_else(|| invalid("parent"))?)
                    .and_then(|d| d.sync_all())
                    .map_err(io_error)?,
                Err(e) if e.kind() == ErrorKind::AlreadyExists => (),
                Err(e) => return Err(io_error(e)),
            }
        }
        match parent.symlink_metadata() {
            Ok(m) if m.is_dir() => (),
            Ok(_) => return Err(invalid("non-directory archive component")),
            Err(e) if !create && e.kind() == ErrorKind::NotFound => break,
            Err(e) => return Err(io_error(e)),
        }
    }
    Ok(path)
}

fn publish_file(path: &Path, data: &[u8]) -> Result<bool> {
    let parent = path.parent().ok_or_else(|| invalid("parent"))?;
    let temp = parent.join(format!(".upload-{}", uuid::Uuid::new_v4()));
    let mut file = File::create_new(&temp).map_err(io_error)?;
    let result = (|| {
        file.write_all(data)?;
        file.sync_all()?;
        let created = match fs::hard_link(&temp, path) {
            Ok(()) => true,
            // AFS can report EBUSY when another publisher wins the metadata
            // commit. Store::create still verifies the winner after directory sync.
            Err(e) if matches!(e.kind(), ErrorKind::AlreadyExists | ErrorKind::ResourceBusy) => {
                false
            }
            Err(e) => return Err(e),
        };
        File::open(parent)?.sync_all()?;
        Ok(created)
    })();
    let _ = fs::remove_file(temp);
    result.map_err(io_error)
}

// The expected digest comes from the deployment or captured runtime profile.
async fn verified(digest: &str, data: Vec<u8>) -> Result<Vec<u8>> {
    if data.is_empty() || data.len() > MAX_ELF {
        return Err(invalid("ELF length"));
    }
    let digest = digest.to_owned();
    tokio::task::spawn_blocking(move || {
        if format!("{:x}", Sha256::digest(&data)) != digest {
            return Err(invalid("ELF digest mismatch"));
        }
        Ok(data)
    })
    .await
    .map_err(io_error)?
}

impl Store {
    /// The only fast path is a positive size match, never a failed lookup.
    pub async fn present(&self, policy: &Policy, digest: &str, len: usize) -> Result<bool> {
        if len == 0 || len > MAX_ELF {
            return Err(invalid("ELF length"));
        }
        let key = policy.path(digest)?;
        let size = match self {
            Self::Object(remote, prefix) => {
                match remote.head(&Key::from(format!("{prefix}/{key}"))).await {
                    Ok(meta) => Some(meta.size),
                    Err(object_store::Error::NotFound { .. }) => None,
                    Err(e) => return Err(io_error(e)),
                }
            }
            Self::Filesystem(root) => {
                let root = root.clone();
                tokio::task::spawn_blocking(move || {
                    let path = target(&root, &key, false)?;
                    match path.symlink_metadata() {
                        Ok(m) if m.is_file() => Ok(Some(m.len())),
                        Ok(_) => Err(invalid("not a regular file")),
                        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                        Err(e) => Err(io_error(e)),
                    }
                })
                .await
                .map_err(io_error)??
            }
        };
        match size {
            None => Ok(false),
            Some(n) if n == len as u64 => Ok(true),
            Some(_) => Err(invalid("wrong object size")),
        }
    }

    pub async fn read(&self, policy: &Policy, digest: &str) -> Result<Vec<u8>> {
        let key = policy.path(digest)?;
        let data = match self {
            Self::Object(remote, prefix) => {
                let mut stream = remote
                    .get(&Key::from(format!("{prefix}/{key}")))
                    .await
                    .map_err(io_error)?
                    .into_stream();
                let mut bytes = Vec::new();
                while let Some(chunk) = stream.try_next().await.map_err(io_error)? {
                    if bytes.len() + chunk.len() > MAX_ELF {
                        return Err(invalid("oversized object"));
                    }
                    bytes.extend_from_slice(&chunk);
                }
                bytes
            }
            Self::Filesystem(root) => {
                let root = root.clone();
                tokio::task::spawn_blocking(move || {
                    let path = target(&root, &key, false)?;
                    if !path.symlink_metadata().map_err(io_error)?.is_file() {
                        return Err(invalid("not a regular file"));
                    }
                    let mut bytes = Vec::new();
                    File::open(path)
                        .map_err(io_error)?
                        .take(MAX_ELF as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map_err(io_error)?;
                    Ok(bytes)
                })
                .await
                .map_err(io_error)??
            }
        };
        verified(digest, data).await
    }

    /// A conflict or lost response is successful only after verifying the winner.
    pub async fn create(&self, policy: &Policy, digest: &str, data: Vec<u8>) -> Result<()> {
        let key = policy.path(digest)?;
        let data = verified(digest, data).await?;
        match self {
            Self::Object(remote, prefix) => {
                if let Err(error) = remote
                    .put_opts(
                        &Key::from(format!("{prefix}/{key}")),
                        data.into(),
                        PutMode::Create.into(),
                    )
                    .await
                {
                    // A concurrent publisher or a lost PUT reply may have left a valid object.
                    self.read(policy, digest)
                        .await
                        .map_err(|_| io_error(error))?;
                }
            }
            Self::Filesystem(root) => {
                let root = root.clone();
                let created = tokio::task::spawn_blocking(move || {
                    publish_file(&target(&root, &key, true)?, &data)
                })
                .await
                .map_err(io_error)??;
                if !created {
                    self.read(policy, digest).await?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (Policy, String, Vec<u8>) {
        let policy = Policy::parse(br#"{"domain":"test"}"#).unwrap();
        let data = b"test execd".to_vec();
        let digest = format!("{:x}", Sha256::digest(&data));
        (policy, digest, data)
    }

    async fn race(store: Store) {
        let (policy, digest, data) = fixture();
        let len = data.len();
        assert!(!store.present(&policy, &digest, len).await.unwrap());
        let (a, b) = tokio::join!(
            store.create(&policy, &digest, data.clone()),
            store.create(&policy, &digest, data.clone())
        );
        a.unwrap();
        b.unwrap();
        assert!(store.present(&policy, &digest, len).await.unwrap());
        assert!(store.present(&policy, &digest, len + 1).await.is_err());
        assert_eq!(store.read(&policy, &digest).await.unwrap(), data);
        let mut bad = data.clone();
        bad[0] ^= 1;
        assert!(store.create(&policy, &digest, bad).await.is_err());
        assert!(store.create(&policy, &"b".repeat(64), data).await.is_err());
    }
    #[tokio::test(start_paused = true)]
    async fn successful_create_skips_download() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use tokio::time::{timeout, Duration};
        let (policy, digest, data) = fixture();
        let remote = ThrottledStore::new(
            object_store::memory::InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let store = Store::Object(Arc::new(remote), Key::from("test"));
        timeout(
            Duration::from_secs(1),
            store.create(&policy, &digest, data.clone()),
        )
        .await
        .expect("successful PUT should not need GET")
        .unwrap();
        assert_eq!(store.read(&policy, &digest).await.unwrap(), data);
    }

    #[tokio::test]
    async fn archive_creation_is_atomic_and_scoped() {
        let dir = tempfile::tempdir().unwrap();
        race(Store::Filesystem(dir.path().into())).await;
        let (policy, digest, elf) = fixture();
        let path = dir.path().join(policy.path(&digest).unwrap());
        assert_eq!(fs::read(path).unwrap(), elf);
        let remote = Arc::new(object_store::memory::InMemory::new());
        race(Store::Object(remote.clone(), Key::from("one"))).await;
        let (policy, digest, mut data) = fixture();
        let other = Store::Object(remote.clone(), Key::from("two"));
        assert!(!other.present(&policy, &digest, data.len()).await.unwrap());
        let path = Key::from(format!("two/{}", policy.path(&digest).unwrap()));
        let good = data.clone();
        data[0] ^= 1;
        remote.put(&path, data.into()).await.unwrap();
        assert!(other.present(&policy, &digest, good.len()).await.unwrap());
        assert!(other.read(&policy, &digest).await.is_err());
        assert!(other.create(&policy, &digest, good).await.is_err());
    }
    #[tokio::test]
    async fn archive_rejects_unsafe_paths_and_revoked_versions() {
        let dir = tempfile::tempdir().unwrap();
        let (mut policy, digest, data) = fixture();
        let store = Store::Filesystem(dir.path().into());
        std::os::unix::fs::symlink(dir.path(), dir.path().join("_execd")).unwrap();
        assert!(store.present(&policy, &digest, 10).await.is_err());
        assert!(store.create(&policy, &digest, data).await.is_err());
        policy.denied.insert(digest.clone());
        assert!(policy.path(&digest).is_err());
    }
}
