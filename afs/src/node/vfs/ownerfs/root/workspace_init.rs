//! Build new workspaces privately on the Home volume. Only a complete tree
//! can ever have a native workspace name, including during startup adoption.

use std::{ffi::OsStr, fs::Metadata, io, os::unix::fs::MetadataExt, path::Path};

use afs_error::{Error, Result};

use super::super::quota;
use super::{RootCreateParams, RootManager, RootReservation};
use crate::node::storage::{
    DirectoryHandle, FileHandle, FileStore, LocalFs, OpenSpec, RenameMode, StoragePath,
};

const STAGING: &str = ".ownerfs-init";

// Only a successful set_limit authorizes clearing the volume-wide limit.
fn staging_path(epoch: u64, charged: bool) -> io::Result<StoragePath> {
    let prefix = if charged { "charged" } else { "create" };
    StoragePath::new(STAGING)?.join_component(format!("{prefix}-{epoch}").as_ref())
}

// A rename preserves the directory inode and mtime. Bind the private marker
// to both so a different tree at the same native name is never reclaimed.
fn pending_marker(
    epoch: u64,
    quota: bool,
    target: &StoragePath,
    attrs: &Metadata,
) -> io::Result<StoragePath> {
    let name = format!(
        "{}-{epoch}-{}.{}.{}.{}-{}",
        if quota { "quota" } else { "create" },
        attrs.dev(),
        attrs.ino(),
        attrs.mtime(),
        attrs.mtime_nsec(),
        target.as_path().display()
    );
    StoragePath::new(STAGING)?.join_component(name.as_ref())
}

impl RootManager {
    pub(crate) fn with_workspace_init(mut self, enabled: bool) -> Self {
        self.jiuwenswarm_source = enabled.then(|| crate::config::JIUWENSWARM_HOME.into());
        self
    }

    pub(super) fn initialize_workspace(
        &self,
        reservation: &RootReservation,
        params: &RootCreateParams,
        target: &StoragePath,
        limit: Option<u64>,
        source: &Path,
    ) -> Result<()> {
        let parent = StoragePath::new(STAGING)?;
        match self.disk.mkdir(&parent, 0o700) {
            Ok(()) => self.disk.sync_root()?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let staging = self.disk.open_dir(&parent)?;
        check_private(&staging)?;
        let epoch = reservation.epoch;
        let mut path = staging_path(epoch, false)?;
        let mut charged = false;
        self.disk.mkdir(&path, 0o700)?;
        let mut marker = None;
        let mut prepare = || -> Result<()> {
            let dir = self.disk.open_dir(&path)?;
            if let Some(limit) = limit {
                let native = self.disk.root_path().join(path.as_path());
                let projid = quota::projid_from_epoch(epoch)?;
                quota::require_capability(&native)?;
                quota::apply_project(&native, projid)?;
                quota::set_limit(&native, projid, limit)?;
                charged = true;
                let confirmed = staging_path(epoch, true)?;
                self.disk.rename(&path, &confirmed, RenameMode::NoReplace)?;
                path = confirmed;
                quota::verify(&self.disk.root_path().join(path.as_path()), projid, limit)?;
            }
            self.copy_jiuwenswarm(source, &path, params)
                .map_err(|err| {
                    // A missing template is a Home failure, not a missing workspace.
                    let code = match err.kind() {
                        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
                            afs_error::IO_CAPACITY
                        }
                        _ => afs_error::IO_OTHER,
                    };
                    Error::coded(
                        code,
                        format!("workspace init copy {} failed: {err}", source.display()),
                    )
                })?;
            self.disk.chown(&path, Some(params.uid), Some(params.gid))?;
            self.disk.chmod(&path, params.mode)?;
            let pending = pending_marker(epoch, limit.is_some(), target, &dir.metadata()?)?;
            self.disk.mkdir(&pending, 0o700)?;
            marker = Some(pending);
            dir.sync_all()?;
            staging.sync_all()?;
            // CAP_SYS_RESOURCE can bypass the kernel hard limit. Check the
            // project after all writes, even when none returned EDQUOT.
            if let Some(limit) = limit {
                let projid = quota::projid_from_epoch(epoch)?;
                if quota::read_state(self.disk.root_path(), projid)?.used_bytes > limit {
                    return Err(Error::coded(
                        afs_error::IO_CAPACITY,
                        "workspace init exceeds quota",
                    ));
                }
            }
            // The requester can cancel a reservation while a large copy runs.
            if self
                .meta
                .lookup_root_state(&reservation.id)?
                .reservation
                .as_ref()
                != Some(reservation)
            {
                return Err(super::invalid_grant(
                    "workspace reservation changed during initialization",
                ));
            }
            self.disk.rename(&path, target, RenameMode::NoReplace)?;
            Ok(())
        };
        if let Err(error) = prepare() {
            if let Some(marker) = marker {
                let _ = self.disk.remove_dir(&marker);
            }
            self.discard_init(&path, epoch, charged);
            return Err(error);
        }
        if let Err(error) = self.disk.sync_root().and_then(|()| staging.sync_all()) {
            self.rollback_initialized_root(reservation, target);
            return Err(error.into());
        }
        Ok(())
    }

    pub(super) fn may_have_init_marker(
        &self,
        prepared: &super::PreparedRoot,
        attrs: &Metadata,
    ) -> bool {
        let marker = pending_marker(
            prepared.reservation().epoch,
            prepared.quota_limit_bytes().is_some(),
            prepared.data_dir(),
            attrs,
        )
        .and_then(|path| self.disk.metadata(&path));
        !matches!(marker, Err(error) if error.kind() == io::ErrorKind::NotFound)
    }

    pub(super) fn rollback_initialized_root(
        &self,
        reservation: &RootReservation,
        target: &StoragePath,
    ) {
        if let Err(error) = self.reclaim_initialized_root(reservation.epoch, target) {
            afs_logging::warn!("ownerfs.init.rollback_failed"; "epoch" => reservation.epoch, "error" => error.to_string());
        }
    }

    // A catalog record alone cannot identify a tree at a reusable native name.
    // The old generation's quota choice may differ from the incoming request.
    pub(super) fn reclaim_initialized_root(&self, epoch: u64, target: &StoragePath) -> Result<()> {
        let attrs = match self.disk.metadata(target) {
            Ok(attrs) if attrs.is_dir() => attrs,
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for charged in [false, true] {
            let marker = pending_marker(epoch, charged, target, &attrs)?;
            match self.disk.open_dir(&marker) {
                Ok(dir) => check_private(&dir)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            }
            self.isolate_init(target, epoch, charged, &marker)?;
            self.disk.remove_dir(&marker)?;
            break;
        }
        Ok(())
    }

    pub(super) fn finish_workspace_init(
        &self,
        epoch: u64,
        quota: bool,
        target: &StoragePath,
        attrs: &Metadata,
    ) {
        let result = pending_marker(epoch, quota, target, attrs)
            .and_then(|marker| self.disk.remove_dir(&marker));
        if let Err(error) = result
            && error.kind() != io::ErrorKind::NotFound
        {
            afs_logging::warn!("ownerfs.init.marker_cleanup_failed"; "epoch" => epoch, "error" => error.to_string());
        }
    }

    // Hold the moved tree under its marker until identity is rechecked. A
    // concurrent replacement must never enter the unconditional staging sweep.
    fn isolate_init(
        &self,
        target: &StoragePath,
        epoch: u64,
        charged: bool,
        marker: &StoragePath,
    ) -> Result<()> {
        let held = marker.join_component(OsStr::new("tree"))?;
        let (attrs, moved_now) = match self.disk.metadata(&held) {
            Ok(attrs) => (attrs, false), // Restart after the first rename.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let attrs = match self.disk.metadata(target) {
                    Ok(attrs) => attrs,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                if !attrs.is_dir() || pending_marker(epoch, charged, target, &attrs)? != *marker {
                    return Ok(());
                }
                self.disk.rename(target, &held, RenameMode::NoReplace)?;
                (self.disk.metadata(&held)?, true)
            }
            Err(error) => return Err(error.into()),
        };
        if !attrs.is_dir() || pending_marker(epoch, charged, target, &attrs)? != *marker {
            if !moved_now {
                return Ok(());
            }
            self.disk.rename(&held, target, RenameMode::NoReplace)?;
            return Err(super::invalid_grant(
                "workspace changed during initialization rollback",
            ));
        }
        let path = staging_path(epoch, charged)?;
        self.disk.rename(&held, &path, RenameMode::NoReplace)?;
        self.disk.sync_root()?;
        self.disk
            .open_dir(&StoragePath::new(STAGING)?)?
            .sync_all()?;
        self.discard_init(&path, epoch, charged);
        Ok(())
    }

    fn discard_init(&self, path: &StoragePath, epoch: u64, release: bool) {
        if release
            && let Ok(projid) = quota::projid_from_epoch(epoch)
            && let Err(error) = quota::release_quota(
                &self.disk.root_path().join(path.as_path()),
                projid,
                quota::ReleaseClaim::Ours,
            )
        {
            afs_logging::warn!("ownerfs.init.release_failed"; "epoch" => epoch, "error" => error.to_string());
        }
        if let Err(error) = self.disk.remove_tree(path) {
            afs_logging::warn!("ownerfs.init.cleanup_failed"; "epoch" => epoch, "error" => error.to_string());
        }
    }

    // Called once under the catalog process lock, before serving requests.
    // A crash may leave a partial copy even if Meta already forgot its reservation.
    pub(super) fn recover_workspace_init(&self) -> Result<()> {
        let parent = StoragePath::new(STAGING)?;
        let dir = match self.disk.open_dir(&parent) {
            Ok(dir) => dir,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        check_private(&dir)?;
        for name in dir.read_dir()? {
            let Some((prefix, rest)) = name.to_str().and_then(|s| s.split_once('-')) else {
                continue;
            };
            let (number, pending) = rest
                .split_once('-')
                .map_or((rest, None), |(n, p)| (n, Some(p)));
            let Ok(epoch) = number.parse::<u64>() else {
                continue;
            };
            if epoch == 0 || number != epoch.to_string() {
                continue;
            }
            let path = parent.join_component(&name)?;
            if !self.disk.metadata(&path)?.is_dir() {
                continue;
            }
            match (prefix, pending) {
                ("create" | "charged", None) => {
                    self.discard_init(&path, epoch, prefix == "charged")
                }
                ("create" | "quota", Some(entry)) => {
                    let Some((identity, name)) = entry.split_once('-') else {
                        continue;
                    };
                    if identity.split('.').count() != 4
                        || !identity.split('.').all(|n| n.parse::<u64>().is_ok())
                    {
                        continue;
                    }
                    if name.is_empty() || super::validate_root_name(OsStr::new(name)).is_err() {
                        continue;
                    }
                    self.recover_pending_init(OsStr::new(name), epoch, prefix == "quota", &path)?;
                }
                _ => {}
            }
        }
        dir.sync_all()?;
        Ok(())
    }

    fn recover_pending_init(
        &self,
        name: &OsStr,
        epoch: u64,
        release: bool,
        marker: &StoragePath,
    ) -> Result<()> {
        let target = super::root_data_dir(name, epoch)?;
        let id = super::root_id_from_name(name)?;
        let state = self.meta.lookup_root_state(&id)?;
        let active_here = state.location.as_ref().is_some_and(|location| {
            location.home_node_id == self.local_node_id && location.epoch == epoch
        });
        if !active_here {
            // Only a newer generation on another Home supersedes this local preparation.
            let unresolved =
                |home: &str, current: u64| home == self.local_node_id || current <= epoch;
            if state
                .location
                .as_ref()
                .is_some_and(|root| unresolved(&root.home_node_id, root.epoch))
                || state
                    .reservation
                    .as_ref()
                    .is_some_and(|r| unresolved(&r.home_node_id, r.epoch))
                || self.catalog.lookup_root(&id)?.is_some()
                || self.tombstone_pending(&id)?
            {
                afs_logging::warn!("ownerfs.init.recovery_deferred"; "epoch" => epoch, "marker" => ?marker);
                return Ok(());
            }
            self.isolate_init(&target, epoch, release, marker)?;
        }
        match self.disk.remove_dir(marker) {
            Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => {
                afs_logging::warn!("ownerfs.init.marker_not_empty"; "epoch" => epoch, "marker" => ?marker);
            }
            result => result?,
        }
        Ok(())
    }
}

fn check_private(dir: &impl DirectoryHandle) -> Result<()> {
    let attrs = dir.metadata()?;
    // SAFETY: geteuid only reads the current process credentials.
    let uid = unsafe { libc::geteuid() };
    if attrs.mode() & 0o077 != 0 || attrs.uid() != uid {
        return Err(Error::coded(
            afs_error::IO_PERMISSION_DENIED,
            "workspace init requires a private staging directory",
        ));
    }
    Ok(())
}

impl RootManager {
    fn copy_jiuwenswarm(
        &self,
        source: &Path,
        workspace: &StoragePath,
        params: &RootCreateParams,
    ) -> io::Result<()> {
        let host = LocalFs::open("/")?;
        let path = StoragePath::new(
            source
                .strip_prefix("/")
                .map_err(|_| io::ErrorKind::InvalidInput)?,
        )?;
        // Pin the source across directory exchanges, including A -> B -> A.
        let template = host.open_subdir(&path)?;
        let root = StoragePath::root();
        let before = template.metadata(&root)?;
        let home = workspace.join_component(OsStr::new(".jiuwenswarm"))?;

        // Runtime directories start empty, even when the service has already used them.
        for relative in [
            "",
            "config",
            "agent",
            "agent/sessions",
            "agent/.checkpoint",
            "agent/.logs",
            ".agent_teams",
            ".agent_teams/agent_groups",
            ".agent_teams/agent_groups/built_in",
            ".agent_teams/agent_groups/local",
        ] {
            let dir = home.join_path(&StoragePath::new(relative)?)?;
            self.disk.mkdir(&dir, 0o700)?;
            self.disk.chown(&dir, Some(params.uid), Some(params.gid))?;
        }

        let config = template.open_subdir(&StoragePath::new("config")?)?;
        for (seed, name) in [
            ("agentos-user-template.yaml", "config/config.yaml"),
            ("agentos-user-template.env", "config/.env"),
        ] {
            let src = StoragePath::new(seed)?;
            let dst = home.join_path(&StoragePath::new(name)?)?;
            if !config
                .metadata(&src)
                .map_err(|error| io::Error::new(error.kind(), format!("config/{seed}: {error}")))?
                .is_file()
            {
                return Err(io::Error::other(format!(
                    "config/{seed} must be a regular file"
                )));
            }
            self.copy_file(&config, &src, &dst, params, 0o600)?;
        }
        let assets = StoragePath::new("agent/workspace")?;
        self.copy_tree(
            &template.open_subdir(&assets)?,
            &root,
            &home.join_path(&assets)?,
            params,
        )?;
        let after = host.metadata(&path)?;
        if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
            return Err(io::Error::other("workspace template changed during copy"));
        }
        Ok(())
    }

    fn copy_tree(
        &self,
        source: &LocalFs,
        src: &StoragePath,
        dst: &StoragePath,
        params: &RootCreateParams,
    ) -> io::Result<()> {
        // Keep rollback within LocalFs::remove_tree's nesting bound.
        if dst.as_path().components().count() > 256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "workspace init tree too deep",
            ));
        }
        let attrs = source.metadata(src)?;
        let uid = Some(params.uid);
        let gid = Some(params.gid);
        if attrs.is_dir() {
            self.disk.mkdir(dst, 0o700)?;
            for name in source.read_dir(src)? {
                self.copy_tree(
                    source,
                    &src.join_component(&name)?,
                    &dst.join_component(&name)?,
                    params,
                )?;
            }
            self.disk.chown(dst, uid, gid)?;
            return self.disk.chmod(dst, attrs.mode() & 0o777);
        }
        if !attrs.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "workspace template must contain only regular files and directories",
            ));
        }
        self.copy_file(source, src, dst, params, attrs.mode() & 0o777)
    }

    fn copy_file(
        &self,
        source: &LocalFs,
        src: &StoragePath,
        dst: &StoragePath,
        params: &RootCreateParams,
        mode: u32,
    ) -> io::Result<()> {
        let mut input =
            source.open_file(src, OpenSpec::new(libc::O_RDONLY | libc::O_NONBLOCK, 0))?;
        if !input.metadata()?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut output = self.disk.open_file(
            dst,
            OpenSpec::new(libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL, 0o600),
        )?;
        input.copy_to(&mut output)?;
        output.chown(Some(params.uid), Some(params.gid))?;
        output.chmod(mode)
    }
}
