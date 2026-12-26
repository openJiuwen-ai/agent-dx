//! Evidence for deployment rootfs and custom-root runsc recovery. Backend paths are
//! deployment-owned declarations; their actual ELF bytes are measured here.
//! runsc validates checkpoint CPU requirements when restoring; host release strings
//! and CPU model equality cannot establish runtime compatibility.
use crate::{execd_history::VerifiedTree, RuntimeRootfsIdentity};
use adx_core::{
    execution::{Rootfs, StorageSource},
    runtime_profile::{Bootstrap, RuntimeProfile},
    BackendFailureCode, Error, Result,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
};

// Local checkpoints can lack a recovery profile. Only a definitive runsc rejection
// may signal incompatibility: clients can discard the checkpoint on Invalid.
pub(super) fn restore_error(rootfs: Option<&Rootfs>, error: Error) -> Error {
    let Error::BackendFailure {
        code: BackendFailureCode::Unknown | BackendFailureCode::Internal,
        message,
    } = &error
    else {
        return error;
    };
    if matches!(rootfs.map(|root| &root.source), Some(StorageSource::Local(_)))
        && message
            .strip_prefix("sandboxd: runtime start (runsc): restore root container ")
            .and_then(|detail| detail.split_once(": "))
            .is_some_and(|(_, cause)| cause.starts_with(
                "failed to load kernel: error executing callbacks: superblock mismatch detected on restore,"
            ))
    {
        return Error::Invalid("checkpoint EROFS superblock is incompatible".into());
    }
    error
}

pub(super) const RUNSC: &str = "ADX_RECOVERY_RUNTIME_runsc";

pub(super) fn select<'a>(installed: &[String], requested: Option<&'a str>) -> Result<&'a str> {
    requested
        .filter(|digest| installed.iter().any(|v| v == digest))
        .ok_or_else(|| {
            Error::Unavailable("checkpoint runsc version is missing or unavailable".into())
        })
}

pub(super) fn profiles(
    rootfs: Option<&RuntimeRootfsIdentity>,
    config: &super::Config,
) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
    let binaries = &config.checkpoint_runtime_binaries;
    let mut profiles = BTreeMap::new();
    for (class, path) in binaries {
        if class != "runsc" || !path.is_absolute() {
            return Err(Error::Invalid(
                "checkpoint runtime binaries require an absolute runsc backend path".into(),
            ));
        }
    }
    // A separate bootstrap drive is not covered by the rootfs digest.
    if config
        .runtime_profile
        .as_ref()
        .is_some_and(|p| p.bootstrap.r#type == "erofs" && p.bootstrap.root != p.rootfs.path)
    {
        return Ok(profiles);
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

pub(super) fn bind_digest(bootstrap: &Bootstrap, dir: &str, name: &str) -> Result<String> {
    let root = bootstrap.runtime_dir().ok_or(Error::Conflict)?.join(dir);
    let (binary, _) = tree_binary(root, &[name])?;
    binary_digest(&binary, std::env::consts::ARCH)
}

// Restored envd processes skip the launch-time file check.
pub(super) fn verify_envd(profile: &RuntimeProfile) -> Result<()> {
    let digest = bind_digest(&profile.bootstrap, "envd", "envd")?;
    let expected = profile.env.get("ADX_ENVD_SHA256");
    if !expected.is_some_and(|sha| sha.eq_ignore_ascii_case(&digest)) {
        return Err(Error::Invalid("envd digest mismatch".into()));
    }
    Ok(())
}

/// Called at node preparation and at capture/restore, never on ordinary Create.
pub(crate) fn verify_execd(bootstrap: &Bootstrap) -> Result<String> {
    measure_execd(bootstrap).map(|tree| tree.digest)
}

pub(crate) fn measure_execd(bootstrap: &Bootstrap) -> Result<VerifiedTree> {
    let (path, _) = execd_file(bootstrap)?;
    let (digest, info) = measure_binary(&path, std::env::consts::ARCH)?;
    if Some(digest.as_str()) != bootstrap.execd_digest() {
        return Err(Error::Invalid("Execd digest mismatch".into()));
    }
    Ok(VerifiedTree::new(digest, &info))
}

pub(crate) fn execd_file(bootstrap: &Bootstrap) -> Result<(PathBuf, std::fs::Metadata)> {
    tree_binary(
        PathBuf::from(&bootstrap.root),
        &["usr", "local", "bin", "adx-execd"],
    )
}

fn tree_binary(mut path: PathBuf, components: &[&str]) -> Result<(PathBuf, std::fs::Metadata)> {
    use std::os::unix::fs::MetadataExt;
    let invalid = || Error::Invalid("invalid runtime bind tree".into());
    if path.canonicalize().map_err(|_| invalid())? != path {
        return Err(invalid());
    }
    let verify = |path: &Path| {
        let info = path.symlink_metadata().map_err(|_| invalid())?;
        if info.uid() != 0 || info.gid() != 0 || info.mode() & 0o7777 != 0o555 {
            return Err(invalid());
        }
        Ok(info)
    };
    for &child in components {
        if !verify(&path)?.is_dir() {
            return Err(invalid());
        }
        let mut entries = path.read_dir().map_err(|_| invalid())?;
        let entry = entries.next().ok_or_else(invalid)?.map_err(|_| invalid())?;
        if entry.file_name() != child || entries.next().is_some() {
            return Err(invalid());
        }
        path.push(child);
    }
    let info = verify(&path)?;
    if !info.is_file() {
        return Err(invalid());
    }
    Ok((path, info))
}

pub(super) fn binary_digest(path: &Path, arch: &str) -> Result<String> {
    measure_binary(path, arch).map(|(digest, _)| digest)
}

fn measure_binary(path: &Path, arch: &str) -> Result<(String, std::fs::Metadata)> {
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
    adx_core::checkpoint::verify_elf(&header, arch)?;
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
    Ok((format!("{:x}", digest.finalize()), after))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_root() -> Rootfs {
        Rootfs {
            readonly: true,
            source: StorageSource::Local("/images/tools".into()),
        }
    }

    #[test]
    fn only_explicit_local_restore_mismatch_is_incompatible() {
        use tonic::Code::{DeadlineExceeded, Internal, Unavailable, Unknown};
        let root = local_root();
        let local = Some(&root);
        let mismatch = "runtime start (runsc): restore root container sbox-1: failed to load kernel: error executing callbacks: superblock mismatch detected on restore, got {Magic:3774210530}";
        let failure =
            |code, message| adx_protocol::backend_error(tonic::Status::new(code, message));
        for code in [Unknown, Internal] {
            assert!(matches!(
                restore_error(local, failure(code, mismatch)),
                Error::Invalid(_)
            ));
        }
        for (rootfs, code, message) in [
            (None, Unknown, mismatch),
            (local, DeadlineExceeded, mismatch),
            (local, Unavailable, mismatch),
            (
                local,
                Unknown,
                "runtime start (runsc): restore root container sbox-1: failed to load kernel",
            ),
        ] {
            let error = failure(code, message);
            assert_eq!(restore_error(rootfs, error.clone()), error);
        }
    }

    #[test]
    fn restore_requires_exact_installed_version() {
        let versions = vec!["new".into(), "old".into()];
        assert_eq!(select(&versions, Some("old")).unwrap(), "old");
        for requested in [None, Some("unknown"), Some("/tmp/runsc")] {
            assert!(matches!(
                select(&versions, requested),
                Err(Error::Unavailable(_))
            ));
        }
    }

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
        let mut config = Config {
            runtime_profile: Some(serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc", "type":"local", "path":root, "readonly":true},
                "bootstrap":{"type":"erofs", "root":root, "target":"/__adx",
                    "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
            })).unwrap()),
            checkpoint_runtime_binaries: BTreeMap::from([("runsc".into(), runsc)]),
            ..Config::default()
        };
        let rootfs_identity = rootfs_identity(config.runtime_profile.as_ref()).unwrap();
        config.runtime_profile.as_mut().unwrap().bootstrap.root = "/separate.img".into();
        assert!(profiles(rootfs_identity.as_ref(), &config)
            .unwrap()
            .is_empty());
        config.runtime_profile.as_mut().unwrap().bootstrap.root = root.display().to_string();
        let published = profiles(rootfs_identity.as_ref(), &config).unwrap();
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
            history: None,
            client: super::super::proto::sandbox_service_client::SandboxServiceClient::new(
                tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
            ),
            config,
            rootfs_identity,
            recovery_profiles: published,
            runsc_versions: Vec::new(),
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
        assert_eq!(driver.recovery_profile(&spec, None).unwrap(), expected);
        let mut local = spec.clone();
        local.execution.rootfs = Some(local_root());
        let mut mutable = spec.clone();
        mutable.image = "image:latest".into();
        assert!(driver.recovery_profile(&mutable, None).unwrap().is_empty());
        std::fs::write(&root, b"other-rootfs").unwrap();
        assert!(driver.recovery_profile(&local, None).unwrap().is_empty());
        assert!(matches!(
            driver.recovery_profile(&spec, None),
            Err(Error::Unavailable(_))
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires a root-owned bind tree; run build/release/tests/execd_history.sh"]
    fn recovery_requires_the_pinned_envd_binary() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("envd");
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("envd");
        std::fs::copy("/bin/true", &file).unwrap();
        for path in [&dir, &file] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555)).unwrap();
        }
        let profile = serde_json::from_value(serde_json::json!({
            "rootfs":{"runtime_class":"runsc", "type":"local", "path":"/root.img"},
            "bootstrap":{"type":"bind", "root":root.path().join("execd").join("a".repeat(64)),
                "target":"/__adx", "entrypoint":["/__adx_init/adx-init"]},
            "env":{"ADX_ENVD_PATH":"/__adx/usr/local/bin/envd",
                   "ADX_ENVD_SHA256":binary_digest(&file, std::env::consts::ARCH).unwrap()}
        }))
        .unwrap();
        verify_envd(&profile).unwrap();
        std::fs::copy("/bin/false", &file).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o555)).unwrap();
        assert!(verify_envd(&profile)
            .unwrap_err()
            .to_string()
            .contains("digest mismatch"));
        std::fs::remove_file(file).unwrap();
        assert!(verify_envd(&profile).is_err());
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
