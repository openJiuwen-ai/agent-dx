//! Execd archives share a checkpoint backend, never a checkpoint's UUID or GC.
use super::io_error;
use adx_core::{Error, Result};
use object_store::{path::Path as Key, ObjectStore, ObjectStoreExt, PutMode};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    sync::Arc,
};

pub use adx_core::checkpoint::MAX_EXECD_BYTES as MAX_ELF;

fn invalid(msg: &str) -> Error {
    Error::Invalid(format!("Execd archive: {msg}"))
}

fn archive_key(digest: &str) -> Result<String> {
    if !adx_core::checkpoint::is_sha256(digest) {
        return Err(invalid("invalid digest"));
    }
    Ok(format!(
        "_execd/v2/linux/{}/sha256/{digest}/artifact",
        std::env::consts::ARCH
    ))
}

#[derive(Clone)]
pub enum Store {
    Object(Arc<dyn ObjectStore>, Key),
    Filesystem(PathBuf),
}

async fn with_file<T: Send + 'static>(
    root: &Path,
    key: String,
    create: bool,
    access: impl FnOnce(&Path) -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut parent = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let path = parent.join(&key);
        let (dir, _) = key.rsplit_once('/').ok_or_else(|| invalid("path"))?;
        for part in dir.split('/') {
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
        access(&path)
    })
    .await
    .map_err(io_error)?
}

pub fn read_file(file: File, size: u64) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(size.min(MAX_ELF as u64) as usize);
    file.take(MAX_ELF as u64 + 1)
        .read_to_end(&mut data)
        .map_err(io_error)?;
    Ok(data)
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
    pub async fn present(&self, digest: &str, len: usize) -> Result<bool> {
        if len == 0 || len > MAX_ELF {
            return Err(invalid("ELF length"));
        }
        let key = archive_key(digest)?;
        let size = match self {
            Self::Object(remote, prefix) => {
                match remote.head(&Key::from(format!("{prefix}/{key}"))).await {
                    Ok(meta) => Some(meta.size),
                    Err(object_store::Error::NotFound { .. }) => None,
                    Err(e) => return Err(io_error(e)),
                }
            }
            Self::Filesystem(root) => {
                with_file(root, key, false, |path| match path.symlink_metadata() {
                    Ok(m) if m.is_file() => Ok(Some(m.len())),
                    Ok(_) => Err(invalid("not a regular file")),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(io_error(e)),
                })
                .await?
            }
        };
        match size {
            None => Ok(false),
            Some(n) if n == len as u64 => Ok(true),
            Some(_) => Err(invalid("wrong object size")),
        }
    }

    pub async fn read(&self, digest: &str) -> Result<Vec<u8>> {
        let key = archive_key(digest)?;
        let data = match self {
            Self::Object(remote, prefix) => {
                let object = remote
                    .get(&Key::from(format!("{prefix}/{key}")))
                    .await
                    .map_err(io_error)?;
                super::object::read_limited(object, MAX_ELF, || invalid("oversized object")).await?
            }
            Self::Filesystem(root) => {
                with_file(root, key, false, |path| {
                    let info = path.symlink_metadata().map_err(io_error)?;
                    if !info.is_file() {
                        return Err(invalid("not a regular file"));
                    }
                    read_file(File::open(path).map_err(io_error)?, info.len())
                })
                .await?
            }
        };
        verified(digest, data).await
    }

    /// A conflict or lost response is successful only after verifying the winner.
    pub async fn create(&self, digest: &str, data: Vec<u8>) -> Result<()> {
        let key = archive_key(digest)?;
        let data = verified(digest, data).await?;
        match self {
            Self::Object(remote, prefix) => {
                let path = Key::from(format!("{prefix}/{key}"));
                if let Err(error) = remote
                    .put_opts(&path, data.into(), PutMode::Create.into())
                    .await
                {
                    // A concurrent publisher or a lost PUT reply may have left a valid object.
                    self.read(digest).await.map_err(|_| io_error(error))?;
                }
            }
            Self::Filesystem(root) => {
                let created = with_file(root, key, true, move |path| {
                    let temp = path.with_file_name(format!(".upload-{}", uuid::Uuid::new_v4()));
                    super::filesystem::publish_new(path, &temp, &data, true).map_err(io_error)
                })
                .await?;
                if !created {
                    self.read(digest).await?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (String, Vec<u8>) {
        let data = b"test execd".to_vec();
        let digest = format!("{:x}", Sha256::digest(&data));
        (digest, data)
    }

    async fn race(store: Store) {
        let (digest, data) = fixture();
        let len = data.len();
        assert!(!store.present(&digest, len).await.unwrap());
        let (a, b) = tokio::join!(
            store.create(&digest, data.clone()),
            store.create(&digest, data.clone())
        );
        a.unwrap();
        b.unwrap();
        assert!(store.present(&digest, len).await.unwrap());
        assert!(store.present(&digest, len + 1).await.is_err());
        assert_eq!(store.read(&digest).await.unwrap(), data);
        let mut bad = data.clone();
        bad[0] ^= 1;
        assert!(store.create(&digest, bad).await.is_err());
        assert!(store.create(&"b".repeat(64), data).await.is_err());
    }
    #[tokio::test(start_paused = true)]
    async fn successful_create_skips_download() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use tokio::time::{timeout, Duration};
        let (digest, data) = fixture();
        let remote = ThrottledStore::new(
            object_store::memory::InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let store = Store::Object(Arc::new(remote), Key::from("test"));
        timeout(Duration::from_secs(1), store.create(&digest, data.clone()))
            .await
            .expect("successful PUT should not need GET")
            .unwrap();
        assert_eq!(store.read(&digest).await.unwrap(), data);
    }

    #[tokio::test]
    async fn archive_creation_is_atomic_and_scoped() {
        let dir = tempfile::tempdir().unwrap();
        race(Store::Filesystem(dir.path().into())).await;
        let (digest, elf) = fixture();
        let key = format!(
            "_execd/v2/linux/{}/sha256/{digest}/artifact",
            std::env::consts::ARCH
        );
        let path = dir.path().join(&key);
        assert_eq!(fs::read(path).unwrap(), elf);
        let remote = Arc::new(object_store::memory::InMemory::new());
        race(Store::Object(remote.clone(), Key::from("one"))).await;
        let mut data = elf;
        let other = Store::Object(remote.clone(), Key::from("two"));
        assert!(!other.present(&digest, data.len()).await.unwrap());
        let path = Key::from(format!("two/{key}"));
        let good = data.clone();
        data[0] ^= 1;
        remote.put(&path, data.into()).await.unwrap();
        assert!(other.present(&digest, good.len()).await.unwrap());
        assert!(other.read(&digest).await.is_err());
        assert!(other.create(&digest, good).await.is_err());
    }

    #[tokio::test]
    async fn archive_rejects_unsafe_paths_and_invalid_digests() {
        let dir = tempfile::tempdir().unwrap();
        let (digest, data) = fixture();
        let store = Store::Filesystem(dir.path().into());
        std::os::unix::fs::symlink(dir.path(), dir.path().join("_execd")).unwrap();
        assert!(store.present(&digest, 10).await.is_err());
        assert!(store.create(&digest, data).await.is_err());
        assert!(archive_key("../other").is_err());
    }
}
