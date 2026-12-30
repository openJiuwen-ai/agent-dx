//! OwnerFs mount and workspace bind checks (OwnerFs 同事代码, moved verbatim).

use super::{Config, Role, invalid};
use afs_error::Result;
use std::path::Component;

pub(super) fn validate(role: Role, cfg: &Config) -> Result<()> {
    if let Some(checkpoint) = &cfg.checkpoint_store {
        let paths = [
            &checkpoint.socket_path,
            &checkpoint.data_root,
            &checkpoint.import_root,
        ];
        let overlaps =
            |a: &std::path::Path, b: &std::path::Path| a.starts_with(b) || b.starts_with(a);
        // export_path is relative to the remote NFSv4 pseudoroot (despite its
        // leading slash); it is not a member of the Node's local namespace.
        if role != Role::Node
            || !cfg.ownerfs
            || cfg.auth_mode != super::AuthMode::Mtls
            || paths
                .iter()
                .any(|path| !crate::checkpoint::valid_export_path(path))
            || !crate::checkpoint::valid_export_path(&checkpoint.export_path)
            || !cfg.tls_encryption_enabled
            || !crate::checkpoint::export_owned_by(checkpoint.export_host, &cfg.id)
            || overlaps(paths[0], paths[1])
            || overlaps(paths[0], paths[2])
            || overlaps(paths[1], paths[2])
        {
            return Err(invalid(
                "checkpoint_store requires an mTLS OwnerFs Node, an IP export, and separate absolute local paths",
            ));
        }
    }
    if cfg.ownerfs_workspace_init.enabled {
        if role != Role::Node || !cfg.ownerfs {
            return Err(invalid("ownerfs_workspace_init requires Node OwnerFs"));
        }
        let source = std::path::Path::new(super::JIUWENSWARM_HOME);
        let overlaps =
            |path: &std::path::Path| source.starts_with(path) || path.starts_with(source);
        if overlaps(&cfg.ownerfs_data_dir) || cfg.ownerfs_mount.as_deref().is_some_and(overlaps) {
            return Err(invalid(
                "OwnerFs data and mount paths must not overlap the JiuwenSwarm directory",
            ));
        }
    }
    if let Some(api) = &cfg.ownerfs_workspace_api {
        if role != Role::Node || !cfg.ownerfs || cfg.ownerfs_mount.is_none() || cfg.outlet.is_none()
        {
            return Err(invalid(
                "ownerfs_workspace_api requires Node OwnerFs with a mount and outlet",
            ));
        }
        if [cfg.grpc_listen, cfg.rest_listen].iter().any(|other| {
            api.listen.port() == other.port()
                && (api.listen.ip() == other.ip()
                    || api.listen.ip().is_unspecified()
                    || other.ip().is_unspecified())
        }) {
            return Err(invalid(
                "ownerfs_workspace_api.listen conflicts with another listener",
            ));
        }
    }
    if cfg.ownerfs_workspace_default_uid == Some(u32::MAX)
        || cfg.ownerfs_workspace_default_gid == Some(u32::MAX)
        || cfg.ownerfs_workspace_default_user.is_empty()
        || cfg.ownerfs_workspace_default_user.as_bytes().contains(&0)
    {
        return Err(invalid("invalid OwnerFs workspace default identity"));
    }
    if cfg.ownerfs_adopt_on_startup && (role != Role::Node || !cfg.ownerfs) {
        return Err(invalid(
            "ownerfs_adopt_on_startup requires Node with fs=ownerfs or fs=all",
        ));
    }
    if !cfg.ownerfs_data_dir.is_absolute() {
        return Err(invalid("ownerfs_data_dir must be absolute"));
    }
    if cfg.ownerfs_quota_enforced && cfg.ownerfs_quota_default_limit_bytes == 0 {
        return Err(invalid(
            "ownerfs_quota_default_limit_bytes must be positive when quota is enforced",
        ));
    }
    // The default is derived locally, so a value that differs from it is the
    // operator's explicit choice and must obey the same role/backend rule as
    // the adoption switch it is normally used with.
    if cfg.ownerfs_data_dir != cfg.data_dir.join("ownerfs") && (role != Role::Node || !cfg.ownerfs)
    {
        return Err(invalid(
            "ownerfs_data_dir requires Node with fs=ownerfs or fs=all",
        ));
    }
    if cfg.ownerfs_mount.is_some() && !cfg.ownerfs {
        return Err(invalid("ownerfs_mount requires fs=ownerfs or fs=all"));
    }
    // AFS-managed paths (FUSE mounts, disposable caches, egress targets) must
    // never overlap the business data root in either direction: a mount or
    // cache inside it can be adopted as a workspace, and startup adoption
    // must not expose AFS's own tree as business data; the reverse nesting
    // hides the data root behind AFS's own tree (or lets a cache GC wipe it).
    let data_dir = &cfg.ownerfs_data_dir;
    let overlaps = |internal: &std::path::Path| {
        internal == data_dir || internal.starts_with(data_dir) || data_dir.starts_with(internal)
    };
    if cfg
        .ownerfs_mount
        .as_ref()
        .is_some_and(|mount| overlaps(mount))
    {
        return Err(invalid("ownerfs_mount must not overlap ownerfs_data_dir"));
    }
    if cfg.dfs_mount.as_ref().is_some_and(|mount| overlaps(mount)) {
        return Err(invalid("dfs_mount must not overlap ownerfs_data_dir"));
    }
    if cfg
        .ownerfs_workspace_egress_root
        .as_ref()
        .is_some_and(|egress| overlaps(egress))
    {
        return Err(invalid(
            "ownerfs_workspace_egress_root must not overlap ownerfs_data_dir",
        ));
    }
    if cfg
        .dfs_peer_cache
        .as_ref()
        .is_some_and(|cache| overlaps(&cache.directory))
    {
        return Err(invalid(
            "dfs_peer_cache.directory must not overlap ownerfs_data_dir",
        ));
    }
    if let Some(backend) = &cfg.dfs_external_backend
        && let Some(cache) = &backend.cache
        && overlaps(&cache.directory)
    {
        return Err(invalid(
            "dfs_external_backend cache directory must not overlap ownerfs_data_dir",
        ));
    }
    // The AFS data root itself holds Node state (catalog, runtime files); a
    // business data root that equals it or contains it would expose AFS's own
    // tree to startup adoption. One-directional on purpose: the derived
    // default ownerfs_data_dir (data_dir/ownerfs) lives inside data_dir and
    // must keep validating.
    if cfg.data_dir.starts_with(data_dir) {
        return Err(invalid(
            "ownerfs_data_dir must not equal or contain data_dir",
        ));
    }
    if cfg.experimental_ownerfs_workspace_bind {
        if role != Role::Node || !cfg.ownerfs || cfg.ownerfs_mount.is_none() {
            return Err(invalid(
                "experimental_ownerfs_workspace_bind requires Node OwnerFs with a mount",
            ));
        }
        // The egress root must exist as a stable, admin-configured native
        // path: absolute, no parent traversal, and outside both the FUSE
        // mount and the private data directory so bind targets never cover
        // the authoritative FUSE tree (D1/D6).
        let egress_root = cfg.ownerfs_workspace_egress_root.as_ref().ok_or_else(|| {
            invalid("experimental_ownerfs_workspace_bind requires ownerfs_workspace_egress_root")
        })?;
        if !egress_root.is_absolute()
            || egress_root
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(invalid(
                "ownerfs_workspace_egress_root must be absolute and contain no parent traversal",
            ));
        }
        if egress_root.starts_with(cfg.ownerfs_mount.as_ref().expect("mount checked"))
            || egress_root.starts_with(&cfg.data_dir)
        {
            return Err(invalid(
                "ownerfs_workspace_egress_root must be outside OwnerFs mount and data directories",
            ));
        }
        // Multi-workspace bindmount is triggered dynamically by mkdir.
        // The legacy [ownerfs_workspace_bind] section is optional and only
        // used for pre-declared workspace names if present.
        if let Some(bind) = cfg.ownerfs_workspace_bind.as_ref() {
            validate_ownerfs_workspace_name(&bind.workspace)?;
        }
    }
    Ok(())
}

fn validate_ownerfs_workspace_name(workspace: &str) -> Result<()> {
    if workspace.is_empty()
        || workspace == "."
        || workspace == ".."
        || workspace.contains('/')
        || workspace.contains('\0')
    {
        return Err(invalid(
            "ownerfs_workspace_bind.workspace must be one first-level workspace name",
        ));
    }
    Ok(())
}

#[cfg(feature = "ownerfs")]
#[derive(Clone)]
pub(crate) struct WorkspaceDefaults {
    user: String,
    uid: Option<u32>,
    gid: Option<u32>,
}

#[cfg(feature = "ownerfs")]
impl WorkspaceDefaults {
    pub(crate) fn from_config(cfg: &Config) -> Self {
        Self {
            user: cfg.ownerfs_workspace_default_user.clone(),
            uid: cfg.ownerfs_workspace_default_uid,
            gid: cfg.ownerfs_workspace_default_gid,
        }
    }

    pub(crate) fn resolve(&self) -> Result<(u32, u32)> {
        if let (Some(uid), Some(gid)) = (self.uid, self.gid) {
            return Ok((uid, gid));
        }
        let account = account_identity(&self.user)?
            .ok_or_else(|| invalid(format!("workspace default user '{}' not found", self.user)))?;
        Ok((self.uid.unwrap_or(account.0), self.gid.unwrap_or(account.1)))
    }
}

#[cfg(all(test, feature = "ownerfs"))]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn checkpoint_local_paths_must_be_pairwise_disjoint() {
        let mut cfg =
            Config::resolve(Role::Node, super::super::Cli::parse_from(["afs-node"])).unwrap();
        let host = "192.0.2.10".parse().unwrap();
        cfg.id = super::super::node_id_for_ipv4(host);
        cfg.ownerfs = true;
        cfg.auth_mode = super::super::AuthMode::Mtls;
        cfg.tls_encryption_enabled = true;
        for (data, imports, socket) in [
            ("/local/a", "/local/a", "/socket/api.sock"),
            ("/local/a", "/local/a/b", "/socket/api.sock"),
            ("/local/a/b", "/local/a", "/socket/api.sock"),
            ("/local/a", "/imports", "/local/a"),
            ("/local/a", "/imports", "/local/a/api.sock"),
            ("/local/a/api.sock/data", "/imports", "/local/a/api.sock"),
            ("/data", "/local/a", "/local/a"),
            ("/data", "/local/a", "/local/a/api.sock"),
            ("/data", "/local/a/api.sock/imports", "/local/a/api.sock"),
        ] {
            cfg.checkpoint_store = Some(super::super::CheckpointStoreConfig {
                socket_path: socket.into(),
                data_root: data.into(),
                export_path: "/remote".into(),
                import_root: imports.into(),
                export_host: host,
            });
            let error = validate(Role::Node, &cfg).unwrap_err();
            assert!(error.message().contains("separate absolute local paths"));
        }
        for export in [
            "/local/data",
            "/local/data/snapshot",
            "/local/imports",
            "/local",
        ] {
            cfg.checkpoint_store = Some(super::super::CheckpointStoreConfig {
                socket_path: "/local/data-api.sock".into(),
                data_root: "/local/data".into(),
                export_path: export.into(),
                import_root: "/local/imports".into(),
                export_host: host,
            });
            validate(Role::Node, &cfg).unwrap();
        }
    }

    #[test]
    fn workspace_defaults_resolve_home_account_and_explicit_overrides() {
        let mut cfg =
            Config::resolve(Role::Node, super::super::Cli::parse_from(["afs-node"])).unwrap();
        cfg.ownerfs_workspace_default_user = "root".into();
        assert_eq!(
            WorkspaceDefaults::from_config(&cfg).resolve().unwrap(),
            (0, 0)
        );
        cfg.ownerfs_workspace_default_user = format!("afs-missing-{}", uuid::Uuid::new_v4());
        let err = WorkspaceDefaults::from_config(&cfg).resolve().unwrap_err();
        assert!(
            err.to_string()
                .contains(&cfg.ownerfs_workspace_default_user)
        );
        cfg.ownerfs_workspace_default_uid = Some(0);
        assert!(WorkspaceDefaults::from_config(&cfg).resolve().is_err());
        cfg.ownerfs_workspace_default_gid = Some(12345);
        assert_eq!(
            WorkspaceDefaults::from_config(&cfg).resolve().unwrap(),
            (0, 12345)
        );
    }

    #[test]
    fn ownerfs_data_dir_must_not_overlap_afs_managed_paths() {
        let mut cfg =
            Config::resolve(Role::Node, super::super::Cli::parse_from(["afs-node"])).unwrap();
        cfg.ownerfs = true;
        // Baseline: resolved defaults do not overlap.
        validate(Role::Node, &cfg).unwrap();

        // FUSE mounts: either direction recurses through AFS itself.
        cfg.ownerfs_mount = Some(cfg.ownerfs_data_dir.join("mount"));
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("ownerfs_mount")
        );
        cfg.ownerfs_mount = Some(std::path::PathBuf::from("/mnt/adx"));
        cfg.ownerfs_data_dir = std::path::PathBuf::from("/mnt/adx/ownerfs-data");
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("ownerfs_mount")
        );

        cfg.ownerfs_mount = None;
        cfg.ownerfs_data_dir = std::path::PathBuf::from("/srv/users");
        // DFS mount inside the data root: adoption could claim the mount.
        cfg.dfs_mount = Some(std::path::PathBuf::from("/srv/users/dfs"));
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("dfs_mount")
        );

        // Egress targets inside the data root.
        cfg.dfs_mount = None;
        cfg.ownerfs_workspace_egress_root = Some(std::path::PathBuf::from("/srv/users/egress"));
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("ownerfs_workspace_egress_root")
        );

        // Disposable caches inside the data root.
        cfg.ownerfs_workspace_egress_root = None;
        cfg.dfs_peer_cache = Some(crate::config::DfsPeerCacheConfig {
            directory: std::path::PathBuf::from("/srv/users/peer-cache"),
            capacity_bytes: 4096,
        });
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("dfs_peer_cache")
        );
        cfg.dfs_peer_cache = None;
        cfg.dfs_external_backend = Some(crate::config::DfsExternalBackendConfig {
            store_id: "s".into(),
            generation: "g".into(),
            endpoint: "http://127.0.0.1:1".into(),
            bucket: "b".into(),
            region: "r".into(),
            allow_http: false,
            unsigned_payload: None,
            payload_checksum: None,
            upload_concurrency: None,
            worker_threads: None,
            credentials_file: None,
            cache: Some(crate::config::DfsExternalCacheConfig {
                directory: std::path::PathBuf::from("/srv/users/cache"),
                capacity_bytes: 4096,
                pending_bytes: 4096,
                cache_large_write: false,
            }),
        });
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("dfs_external_backend")
        );
        cfg.dfs_external_backend = None;
        // Overlap removed: the same configuration validates again.
        validate(Role::Node, &cfg).unwrap();

        // The AFS data root itself: the business data root must not equal it
        // or contain it, while the derived default (data_dir/ownerfs, a
        // descendant of data_dir) must keep validating.
        cfg.ownerfs_data_dir = cfg.data_dir.clone();
        let error = validate(Role::Node, &cfg).unwrap_err().message().to_owned();
        assert!(error.contains("ownerfs_data_dir"), "{error}");
        cfg.ownerfs_data_dir = cfg
            .data_dir
            .parent()
            .map(|parent| parent.to_path_buf())
            .expect("data_dir has a parent");
        assert!(
            validate(Role::Node, &cfg)
                .unwrap_err()
                .message()
                .contains("ownerfs_data_dir")
        );
        cfg.ownerfs_data_dir = cfg.data_dir.join("ownerfs");
        validate(Role::Node, &cfg).unwrap();
    }
}

/// Resolves a local account's uid/gid; `None` when the account does not exist.
#[cfg(feature = "ownerfs")]
#[allow(unsafe_code)]
fn account_identity(user: &str) -> Result<Option<(u32, u32)>> {
    let name = std::ffi::CString::new(user)
        .map_err(|_| invalid("ownerfs_workspace_default_user contains NUL"))?;
    let mut entry = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut buffer = vec![0 as libc::c_char; 16 * 1024];
    let mut found: *mut libc::passwd = std::ptr::null_mut();
    // SAFETY: every pointer refers to live, writable storage owned by this frame,
    // `buffer.len()` is its exact size, and getpwnam_r retains none of them.
    let status = unsafe {
        libc::getpwnam_r(
            name.as_ptr(),
            entry.as_mut_ptr(),
            buffer.as_mut_ptr(),
            buffer.len(),
            &mut found,
        )
    };
    if status != 0 {
        return Err(invalid(format!(
            "workspace account lookup failed: {}",
            std::io::Error::from_raw_os_error(status)
        )));
    }
    if found.is_null() {
        return Ok(None);
    }
    // SAFETY: a zero status with a non-null result means getpwnam_r filled `entry`.
    let entry = unsafe { entry.assume_init() };
    Ok(Some((entry.pw_uid, entry.pw_gid)))
}

#[cfg(all(test, feature = "ownerfs"))]
mod account_tests {
    use super::account_identity;

    #[test]
    fn account_lookup_resolves_existing_users_and_reports_missing_ones() {
        assert_eq!(account_identity("root").unwrap(), Some((0, 0)));
        assert_eq!(account_identity("afs-no-such-user-for-test").unwrap(), None);
        assert!(account_identity("bad\0name").is_err());
    }
}
