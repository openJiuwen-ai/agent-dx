//! Conservative evidence for default-rootfs runsc recovery. Backend paths are
//! deployment-owned declarations; their actual ELF bytes are measured here.
//! runsc validates checkpoint CPU requirements when restoring; host release strings
//! and CPU model equality cannot establish runtime compatibility.
use crate::RuntimeRootfsIdentity;
use adx_core::{Error, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
};

pub(super) fn validate_erofs(path: &Path) -> Result<()> {
    use std::io::{Seek, SeekFrom};
    if !path.is_absolute() {
        return Err(Error::Invalid(
            "bootstrap requires an absolute node path".into(),
        ));
    }
    let mut file = std::fs::File::open(path)
        .map_err(|err| Error::Invalid(format!("runtime artifact {}: {err}", path.display())))?;
    if !file.metadata().map_err(super::unavailable)?.is_file() {
        return Err(Error::Invalid(
            "runtime artifact must be a regular EROFS file".into(),
        ));
    }
    file.seek(SeekFrom::Start(1024))
        .map_err(super::unavailable)?;
    let mut magic = [0; 4];
    file.read_exact(&mut magic).map_err(super::unavailable)?;
    if magic != [0xe2, 0xe1, 0xf5, 0xe0] {
        return Err(Error::Invalid("runtime artifact is not EROFS".into()));
    }
    Ok(())
}

/// File observations belong to one synchronous probe. A later phase starts a fresh one.
#[derive(Default)]
pub(super) struct ArtifactDigests(BTreeMap<PathBuf, String>);

impl ArtifactDigests {
    pub(super) fn with_root(root: Option<&RuntimeRootfsIdentity>) -> Self {
        Self(
            root.into_iter()
                .map(|r| (PathBuf::from(&r.path), r.sha256.clone()))
                .collect(),
        )
    }

    pub(super) fn digest(&mut self, path: &Path) -> Result<&str> {
        use std::collections::btree_map::Entry;
        Ok(match self.0.entry(path.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(super::file_digest(path)?),
        })
    }

    pub(super) fn verify(&mut self, path: &Path, expected: &str) -> Result<()> {
        validate_erofs(path)?;
        if self.digest(path)? != expected {
            return Err(Error::Invalid("bootstrap digest mismatch".into()));
        }
        Ok(())
    }
}

pub(super) fn bootstrap_inventory(
    config: &super::Config,
    rootfs: Option<&RuntimeRootfsIdentity>,
    backend: Option<&BTreeMap<String, String>>,
    digests: &mut ArtifactDigests,
) -> Result<crate::BootstrapInventory> {
    let Some(profile) = config
        .runtime_profile
        .as_ref()
        .filter(|profile| profile.bootstrap.r#type == "erofs")
    else {
        return Ok(Default::default());
    };
    let current = match &profile.bootstrap.sha256 {
        Some(digest) => {
            digests.verify(Path::new(&profile.bootstrap.root), digest)?;
            digest.clone()
        }
        None => rootfs
            .ok_or_else(|| Error::Invalid("missing same-source bootstrap identity".into()))?
            .sha256
            .clone(),
    };
    let mut inventory = vec![current.clone()];
    for (digest, path) in &config.bootstrap_artifacts {
        if !adx_core::checkpoint::is_sha256(digest) || !path.is_absolute() {
            return Err(Error::Invalid("invalid bootstrap artifact mapping".into()));
        }
        digests.verify(path, digest)?;
        inventory.push(digest.clone());
    }
    inventory.sort();
    inventory.dedup();
    let runsc = backend
        .and_then(|p| p.get("ADX_RECOVERY_RUNTIME_runsc"))
        .cloned()
        .unwrap_or_default();
    Ok(crate::BootstrapInventory {
        current,
        artifacts: inventory,
        runsc,
    })
}

pub(super) fn profiles(
    rootfs: Option<&RuntimeRootfsIdentity>,
    binaries: &BTreeMap<String, PathBuf>,
) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
    let mut profiles = BTreeMap::new();
    for (class, path) in binaries {
        if class != "runsc" || !path.is_absolute() {
            return Err(Error::Invalid(
                "checkpoint runtime binaries require an absolute runsc backend path".into(),
            ));
        }
    }
    let Some(rootfs) = rootfs.filter(|root| Path::new(&root.path).is_absolute()) else {
        return Ok(profiles);
    };
    for (class, path) in binaries {
        profiles.insert(
            class.clone(),
            BTreeMap::from([
                (
                    format!("ADX_RECOVERY_RUNTIME_{class}"),
                    binary_digest(path, std::env::consts::ARCH)?,
                ),
                ("ADX_RECOVERY_ROOTFS_SHA256".into(), rootfs.sha256.clone()),
                ("ADX_RECOVERY_ROOTFS_PATH".into(), rootfs.path.clone()),
            ]),
        );
    }
    Ok(profiles)
}

fn binary_digest(path: &Path, arch: &str) -> Result<String> {
    use std::os::unix::fs::PermissionsExt;
    let mut file = std::fs::File::open(path).map_err(super::unavailable)?;
    let before = file.metadata().map_err(super::unavailable)?;
    if !before.is_file() || before.permissions().mode() & 0o111 == 0 {
        return Err(Error::Invalid(
            "checkpoint runtime binary must be an executable regular ELF file".into(),
        ));
    }
    let mut header = [0; 20];
    file.read_exact(&mut header).map_err(super::unavailable)?;
    let machine = match arch {
        "x86_64" => 62,
        "aarch64" => 183,
        _ => {
            return Err(Error::Invalid(
                "unsupported checkpoint runtime architecture".into(),
            ))
        }
    };
    if &header[..6] != b"\x7fELF\x02\x01" || u16::from_le_bytes([header[18], header[19]]) != machine
    {
        return Err(Error::Invalid(
            "checkpoint runtime ELF architecture mismatch".into(),
        ));
    }
    let mut digest = Sha256::new();
    digest.update(header);
    let mut buffer = [0; 65536];
    loop {
        let count = file.read(&mut buffer).map_err(super::unavailable)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    let after = file.metadata().map_err(super::unavailable)?;
    if before.len() != after.len() || before.modified().ok() != after.modified().ok() {
        return Err(Error::Unavailable(
            "checkpoint runtime binary changed while hashing".into(),
        ));
    }
    Ok(format!("{:x}", digest.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[tokio::test]
    async fn driver_rejects_rootfs_bytes_changed_after_profile_publication() {
        use super::super::{rootfs_identity, Config, Sandboxd};
        use crate::RuntimeDriver;
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("root.img");
        let runsc = directory.path().join("runsc");
        std::fs::write(&root, b"first-rootfs").unwrap();
        let mut binary = vec![0; 64];
        binary[..6].copy_from_slice(b"\x7fELF\x02\x01");
        let machine = if cfg!(target_arch = "x86_64") {
            62u16
        } else {
            183u16
        };
        binary[18..20].copy_from_slice(&machine.to_le_bytes());
        std::fs::write(&runsc, binary).unwrap();
        std::fs::set_permissions(&runsc, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = Config {
            runtime_profile: Some(serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc", "type":"local", "path":root, "readonly":true},
                "bootstrap":{"type":"erofs", "root":root, "target":"/__adx",
                    "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
            })).unwrap()),
            checkpoint_runtime_binaries: BTreeMap::from([("runsc".into(), runsc)]),
            ..Config::default()
        };
        let rootfs_identity = rootfs_identity(config.runtime_profile.as_ref()).unwrap();
        let published = profiles(
            rootfs_identity.as_ref(),
            &config.checkpoint_runtime_binaries,
        )
        .unwrap();
        let expected = published
            .get("runsc")
            .expect("runtime and rootfs must provide recovery evidence")
            .clone();
        assert_eq!(
            expected.keys().map(String::as_str).collect::<Vec<_>>(),
            [
                "ADX_RECOVERY_ROOTFS_PATH",
                "ADX_RECOVERY_ROOTFS_SHA256",
                "ADX_RECOVERY_RUNTIME_runsc",
            ]
        );
        let driver = Sandboxd {
            client: super::super::proto::sandbox_service_client::SandboxServiceClient::new(
                tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
            ),
            config,
            rootfs_identity,
            recovery_profiles: published,
            published_bootstraps: Default::default(),
            starts: Default::default(),
            backend_ids: Default::default(),
            overlaybd_connector: None,
        };
        let spec = serde_json::from_value(serde_json::json!({
            "id":"environment", "tenant_id":"tenant", "runtime_class":"runsc", "image":"",
            "priority":0, "runtime_profile":driver.config.runtime_profile,
            "resources":{"cpu_millis":1000, "memory_bytes":1024, "disk_bytes":0}
        }))
        .unwrap();
        assert_eq!(driver.recovery_profile(&spec).unwrap(), expected);
        std::fs::write(&root, b"other-rootfs").unwrap();
        assert!(matches!(
            driver.recovery_profile(&spec),
            Err(Error::Unavailable(_))
        ));
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[tokio::test]
    async fn retained_bootstrap_is_selected_by_digest_and_remeasured() {
        use crate::{
            sandboxd::{self, Config, Sandboxd},
            RuntimeDriver,
        };
        use adx_core::checkpoint::{bootstrap_label, RECOVERY_BOOTSTRAP_SHA256};
        let dir = tempfile::tempdir().unwrap();
        let erofs = |name: &str, marker: u8| {
            let path = dir.path().join(name);
            let mut bytes = vec![marker; 4096];
            bytes[1024..1028].copy_from_slice(&[0xe2, 0xe1, 0xf5, 0xe0]);
            std::fs::write(&path, bytes).unwrap();
            let digest = sandboxd::file_digest(&path).unwrap();
            (path, digest)
        };
        let (root, root_hash) = erofs("system.img", 1);
        let (active, active_hash) = erofs("active.img", 2);
        let (old, old_hash) = erofs("retained.img", 3);
        let runsc = dir.path().join("runsc");
        let mut header = [0; 20];
        std::fs::File::open(std::env::current_exe().unwrap())
            .unwrap()
            .read_exact(&mut header)
            .unwrap();
        std::fs::write(&runsc, header).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&runsc, std::fs::Permissions::from_mode(0o555)).unwrap();
        let config = Config {
            runtime_profile: Some(serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc","type":"local","path":root},
                "bootstrap":{"type":"erofs","root":active,"sha256":active_hash,"target":"/__adx",
                "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
            })).unwrap()),
            bootstrap_artifacts: BTreeMap::from([(old_hash.clone(),old.clone()),(root_hash.clone(),root.clone())]),
            checkpoint_runtime_binaries: BTreeMap::from([("runsc".into(), runsc)]),
            ..Config::default()
        };
        let identity = sandboxd::rootfs_identity(config.runtime_profile.as_ref()).unwrap();
        let recovery_profiles =
            profiles(identity.as_ref(), &config.checkpoint_runtime_binaries).unwrap();
        let published_bootstraps = bootstrap_inventory(
            &config,
            identity.as_ref(),
            recovery_profiles.get("runsc"),
            &mut ArtifactDigests::with_root(identity.as_ref()),
        )
        .unwrap();
        let driver = Sandboxd {
            client: sandboxd::proto::sandbox_service_client::SandboxServiceClient::new(
                tonic::transport::Endpoint::from_static("http://localhost").connect_lazy(),
            ),
            recovery_profiles,
            published_bootstraps,
            rootfs_identity: identity,
            config,
            starts: Default::default(),
            backend_ids: Default::default(),
            overlaybd_connector: None,
        };
        let mut spec: adx_core::EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"demo","tenant_id":"tenant","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":1024,"disk_bytes":0},
            "image":format!("repo/image@sha256:{}", "a".repeat(64)), "runtime_profile":driver.config.runtime_profile
        })).unwrap();
        let inventory = driver.bootstrap_inventory().unwrap();
        assert_eq!(inventory.current, active_hash);
        assert_eq!(inventory.artifacts.len(), 3);
        assert_eq!(driver.recovery_labels()[&bootstrap_label(&old_hash)], "1");
        let bootstrap = &mut spec.runtime_profile.as_mut().unwrap().bootstrap;
        bootstrap.sha256 = Some(old_hash.clone());
        bootstrap.root = "/untrusted/request-path.img".into();
        let request = sandboxd::start_request(&spec, "demo-1", 1, &[], &driver.config).unwrap();
        assert_eq!(
            request.mounts[0].source,
            Some(sandboxd::proto::mount::Source::HostPath(
                old.to_str().unwrap().into()
            ))
        );
        assert_eq!(request.mounts[0].options, ["ro"]);
        assert_eq!(
            driver.recovery_profile(&spec).unwrap()[RECOVERY_BOOTSTRAP_SHA256],
            old_hash
        );
        let (measured, profile) = driver.inspect_recovery(Some(&spec)).unwrap();
        assert_eq!(measured, inventory);
        assert_eq!(profile[RECOVERY_BOOTSTRAP_SHA256], old_hash);
        spec.image = "repo/image:latest".into();
        assert!(driver.recovery_profile(&spec).unwrap().is_empty());
        // Another well-formed EROFS header still cannot satisfy the previous digest.
        std::fs::copy(&active, &old).unwrap();
        assert!(
            matches!(ArtifactDigests::default().verify(&old, &old_hash), Err(Error::Invalid(message)) if message.contains("digest mismatch"))
        );
        assert!(driver.inspect_recovery(Some(&spec)).is_err());
        assert!(driver.bootstrap_inventory().is_err());
        assert!(sandboxd::start_request(&spec, "demo-1", 1, &[], &driver.config).is_err());
        std::fs::remove_file(&old).unwrap();
        assert!(sandboxd::start_request(&spec, "demo-1", 1, &[], &driver.config).is_err());
        spec.image.clear();
        assert!(
            sandboxd::start_request(&spec, "demo-1", 1, &[], &driver.config)
                .unwrap()
                .mounts
                .is_empty()
        );
        assert!(!driver
            .recovery_profile(&spec)
            .unwrap()
            .contains_key(RECOVERY_BOOTSTRAP_SHA256));
        spec.image = format!("repo/image@sha256:{}", "d".repeat(64));
        let bootstrap = &mut spec.runtime_profile.as_mut().unwrap().bootstrap;
        bootstrap.root = root.to_str().unwrap().into();
        bootstrap.sha256 = None;
        assert_eq!(
            driver.recovery_profile(&spec).unwrap()[RECOVERY_BOOTSTRAP_SHA256],
            root_hash
        );
    }

    #[test]
    fn a_shared_path_still_has_to_match_each_declared_digest() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bootstrap.img");
        let mut bytes = vec![0; 4096];
        bytes[1024..1028].copy_from_slice(&[0xe2, 0xe1, 0xf5, 0xe0]);
        std::fs::write(&path, &bytes).unwrap();
        let expected = super::super::file_digest(&path).unwrap();
        let mut digests = ArtifactDigests::default();
        digests.verify(&path, &expected).unwrap();
        assert!(digests.verify(&path, &"0".repeat(64)).is_err());
        let other = directory.path().join("previous.img");
        bytes[0] = 1;
        std::fs::write(&other, bytes).unwrap();
        assert!(digests.verify(&other, &expected).is_err());
    }

    #[test]
    fn runtime_profile_uses_actual_executable_bytes_and_rejects_unknown_inputs() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("runsc");
        let mut binary = vec![0; 64];
        binary[..6].copy_from_slice(b"\x7fELF\x02\x01");
        binary[18..20].copy_from_slice(&62u16.to_le_bytes());
        std::fs::write(&path, &binary).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let first = binary_digest(&path, "x86_64").unwrap();
        binary[63] = 1;
        std::fs::write(&path, binary).unwrap();
        assert_ne!(first, binary_digest(&path, "x86_64").unwrap());
        assert!(binary_digest(&path, "aarch64").is_err());
        assert!(binary_digest(&directory.path().join("missing"), "x86_64").is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(binary_digest(&path, "x86_64").is_err());
    }
}
