//! Execd archives share a checkpoint backend, never a checkpoint's UUID or GC.
use super::io_error;
use adx_core::{Error, Result};
use futures_util::TryStreamExt;
use object_store::{path::Path as Key, ObjectStore, ObjectStoreExt, PutMode};
use ring::signature;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub const HEADER: usize = 4096;
pub const MAX_ELF: usize = 128 * 1024 * 1024;
const MAGIC: &[u8] = b"ADXEXCD1";

fn invalid(msg: &str) -> Error {
    Error::Invalid(format!("Execd archive: {msg}"))
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    domain: String,
    keys: BTreeMap<String, String>,
    #[serde(default)]
    denied: BTreeSet<String>,
    #[serde(default = "cache_budget")]
    pub cache_bytes: u64,
}
fn cache_budget() -> u64 {
    512 * 1024 * 1024
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    key: String,
    payload: String,
    signature: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u8,
    domain: String,
    os: String,
    arch: String,
    sha256: String,
    length: usize,
}

fn decode<const N: usize>(value: &str) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    hex::decode_to_slice(value, &mut bytes).map_err(|_| invalid("bad hex"))?;
    Ok(bytes)
}

impl Policy {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let policy: Self = serde_json::from_slice(bytes).map_err(|_| invalid("invalid policy"))?;
        if policy.keys.is_empty()
            || policy.domain.is_empty()
            || policy.domain.len() > 128
            || !policy
                .domain
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(invalid("invalid trust domain or keys"));
        }
        for key in policy.keys.values() {
            decode::<32>(key)?;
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
    /// Offline signing and fixtures use the same format as the reader.
    pub fn sign_header(
        &self,
        digest: &str,
        length: usize,
        key: &str,
        pair: &signature::Ed25519KeyPair,
    ) -> Result<Vec<u8>> {
        let payload = serde_json::to_string(&Manifest {
            version: 1,
            domain: self.domain.clone(),
            os: "linux".into(),
            arch: std::env::consts::ARCH.into(),
            sha256: digest.into(),
            length,
        })
        .map_err(io_error)?;
        let envelope = serde_json::to_vec(&Envelope {
            key: key.into(),
            signature: hex::encode(pair.sign(payload.as_bytes()).as_ref()),
            payload,
        })
        .map_err(io_error)?;
        if envelope.len() > HEADER - 12 {
            return Err(invalid("oversized header"));
        }
        let mut bytes = MAGIC.to_vec();
        bytes.extend((envelope.len() as u32).to_be_bytes());
        bytes.extend(envelope);
        bytes.resize(HEADER, 0);
        self.verify_header(&bytes, digest, length)?;
        Ok(bytes)
    }
    pub fn check(&self, digest: &str) -> Result<()> {
        if !adx_core::checkpoint::is_sha256(digest) || self.denied.contains(digest) {
            return Err(invalid("invalid or disabled digest"));
        }
        Ok(())
    }

    pub fn path(&self, digest: &str) -> Result<String> {
        self.check(digest)?;
        Ok(format!(
            "_execd/v1/{}/linux/{}/sha256/{digest}/artifact",
            self.domain,
            std::env::consts::ARCH
        ))
    }

    pub fn verify_header(&self, header: &[u8], digest: &str, length: usize) -> Result<()> {
        self.check(digest)?;
        if header.len() != HEADER || &header[..8] != MAGIC || length == 0 || length > MAX_ELF {
            return Err(invalid("header or size mismatch"));
        }
        let n =
            u32::from_be_bytes(header[8..12].try_into().map_err(|_| invalid("length"))?) as usize;
        if n > HEADER - 12 || header[12 + n..].iter().any(|b| *b != 0) {
            return Err(invalid("invalid signed header length"));
        }
        let envelope: Envelope =
            serde_json::from_slice(&header[12..12 + n]).map_err(|_| invalid("invalid envelope"))?;
        let key = self
            .keys
            .get(&envelope.key)
            .ok_or_else(|| invalid("unknown signing key"))?;
        signature::UnparsedPublicKey::new(&signature::ED25519, decode::<32>(key)?)
            .verify(
                envelope.payload.as_bytes(),
                &decode::<64>(&envelope.signature)?,
            )
            .map_err(|_| invalid("signature mismatch"))?;
        let m: Manifest =
            serde_json::from_str(&envelope.payload).map_err(|_| invalid("invalid manifest"))?;
        if m.version != 1
            || m.domain != self.domain
            || m.os != "linux"
            || m.arch != std::env::consts::ARCH
            || m.sha256 != digest
            || m.length != length
        {
            return Err(invalid("manifest identity mismatch"));
        }
        Ok(())
    }

    pub fn verify(&self, bytes: &[u8], digest: &str) -> Result<()> {
        if bytes.len() <= HEADER {
            return Err(invalid("truncated file"));
        }
        let (header, elf) = bytes.split_at(HEADER);
        self.verify_header(header, digest, elf.len())?;
        if Sha256::digest(elf)[..] != decode::<32>(digest)? {
            return Err(invalid("ELF digest mismatch"));
        }
        Ok(())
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

async fn verified(policy: &Policy, digest: &str, data: Vec<u8>) -> Result<Vec<u8>> {
    let policy = policy.clone();
    let digest = digest.to_owned();
    tokio::task::spawn_blocking(move || {
        policy.verify(&data, &digest)?;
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
            Some(n) if n == (HEADER + len) as u64 => Ok(true),
            Some(_) => Err(invalid("wrong object size")),
        }
    }

    pub async fn read(&self, policy: &Policy, digest: &str) -> Result<Vec<u8>> {
        let key = policy.path(digest)?;
        let limit = HEADER + MAX_ELF;
        let data = match self {
            Self::Object(remote, prefix) => {
                let mut stream = remote
                    .get(&Key::from(format!("{prefix}/{key}")))
                    .await
                    .map_err(io_error)?
                    .into_stream();
                let mut bytes = Vec::new();
                while let Some(chunk) = stream.try_next().await.map_err(io_error)? {
                    if bytes.len() + chunk.len() > limit {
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
                        .take(limit as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map_err(io_error)?;
                    Ok(bytes)
                })
                .await
                .map_err(io_error)??
            }
        };
        verified(policy, digest, data).await
    }

    /// A conflict or lost response is successful only after verifying the winner.
    pub async fn create(&self, policy: &Policy, digest: &str, data: Vec<u8>) -> Result<()> {
        let data = verified(policy, digest, data).await?;
        let key = policy.path(digest)?;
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
    use ring::signature::KeyPair;
    fn fixture() -> (Policy, String, Vec<u8>) {
        let key = signature::Ed25519KeyPair::from_seed_unchecked(&[19; 32]).unwrap();
        let policy = Policy::parse(
            &serde_json::to_vec(
                &serde_json::json!({"domain":"test","keys":{"k":hex::encode(key.public_key().as_ref())}}),
            )
            .unwrap(),
        )
        .unwrap();
        let elf = b"test execd";
        let digest = hex::encode(Sha256::digest(elf));
        let mut data = policy.sign_header(&digest, elf.len(), "k", &key).unwrap();
        data.extend(elf);
        (policy, digest, data)
    }
    async fn race(store: Store) {
        let (policy, digest, data) = fixture();
        let len = data.len() - HEADER;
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
        bad[25] ^= 1;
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
        let remote = Arc::new(object_store::memory::InMemory::new());
        race(Store::Object(remote.clone(), Key::from("one"))).await;
        let (policy, digest, mut data) = fixture();
        let other = Store::Object(remote.clone(), Key::from("two"));
        assert!(!other
            .present(&policy, &digest, data.len() - HEADER)
            .await
            .unwrap());
        let path = Key::from(format!("two/{}", policy.path(&digest).unwrap()));
        let good = data.clone();
        data[HEADER] ^= 1;
        remote.put(&path, data.into()).await.unwrap();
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
        assert!(store.create(&policy, &digest, data.clone()).await.is_err());
        policy.denied.insert(digest.clone());
        assert!(policy.verify(&data, &digest).is_err());
    }
}
