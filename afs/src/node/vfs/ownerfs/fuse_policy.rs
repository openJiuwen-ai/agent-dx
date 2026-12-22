//! OwnerFs 接入公共 FUSE 层的挂载策略。
//!
//! 独用 Home 根可短暂缓存（TTL 1s、允许页缓存），共享根与原生 Home 不缓存；
//! 本机 Home 的 inode 在 FUSE 接收线程内联处理；首次远端访问通过 notifier
//! 失效本机缓存。OwnerFs 不使用 DFS 的写队列、读流水线、fd 桥与内核页缓存
//! 特性，因此只校验公共执行选项。

use std::{path::Path, sync::Arc, time::Duration};

use afs_error::Result;
use fuser::{FileHandle as FuseFileHandle, Notifier, ReplyOpen};

use super::OwnerFs;
use crate::node::fuse::{
    FuseExecOptions, FuseMountOptions, FuseRequestMetrics, MountedFuse, mount_with_policy,
    open_reply_flags,
    policy::{FuseMountFeatures, FuseMountPolicy, InlineReadCache},
};
use crate::node::vfs::types::{BackendInode, FileHandle, ReadRequest};

pub(crate) const OUTLET_FUSE_LABEL: &str = "ownerfs-outlet";

struct OutletFusePolicy;

impl FuseMountPolicy for OutletFusePolicy {
    fn label(&self) -> &'static str {
        OUTLET_FUSE_LABEL
    }

    fn resends_denied_with_groups(&self) -> bool {
        true
    }
}

/// Public legacy names need every fresh path lookup to pass OwnerFs admission.
/// Leave the normal mount's private cache and notifier attached to that mount.
pub(crate) fn mount_legacy_outlet(
    ownerfs: Arc<OwnerFs>,
    path: &Path,
    exec: FuseExecOptions,
) -> Result<MountedFuse> {
    mount_with_policy(
        ownerfs,
        path,
        Arc::new(OutletFusePolicy),
        FuseMountFeatures::default(),
        exec,
        None,
        #[cfg(any(feature = "dfs", test))]
        None,
    )
}

struct OwnerFsFusePolicy {
    ownerfs: Arc<OwnerFs>,
    read_cache_fast_path: bool,
}

impl OwnerFsFusePolicy {
    fn new(ownerfs: Arc<OwnerFs>, options: FuseMountOptions) -> Self {
        Self {
            ownerfs,
            read_cache_fast_path: options.ownerfs_read_cache_fast_path,
        }
    }
}

impl InlineReadCache for OwnerFs {
    fn try_read_cached(
        &self,
        handle: FileHandle,
        read: ReadRequest,
    ) -> Result<Option<prost::bytes::Bytes>> {
        self.require_local()?.try_read_cached(handle, read)
    }
}

impl FuseMountPolicy for OwnerFsFusePolicy {
    fn label(&self) -> &'static str {
        "ownerfs"
    }

    fn remember_inode(&self, ino: u64) {
        self.ownerfs.remember_fuse_inode(ino);
    }

    fn inline_local(&self, inode: BackendInode) -> bool {
        self.ownerfs.is_local_inode(inode)
    }

    fn inline_read_cache(&self, offset: u64) -> Option<&dyn InlineReadCache> {
        (self.read_cache_fast_path && offset < super::OPEN_PREFETCH_LIMIT)
            .then_some(self.ownerfs.as_ref())
    }

    fn with_cache_policy(&self, inode: BackendInode, reply: &mut dyn FnMut(Duration, bool)) {
        self.ownerfs.with_fuse_cache_policy(inode, reply);
    }

    fn reply_opened(&self, inode: BackendInode, fh: u64, reply: ReplyOpen) -> Option<ReplyOpen> {
        self.ownerfs.with_fuse_cache_policy(inode, |_, private| {
            reply.opened(FuseFileHandle(fh), open_reply_flags(!private));
        });
        None
    }

    fn on_mounted(&self, notifier: Notifier) {
        self.ownerfs.register_fuse_notifier(notifier);
    }
}

/// OwnerFs validates shared execution settings and ignores DFS-only settings.
fn ownerfs_mount_plan(options: FuseMountOptions) -> Result<(FuseExecOptions, FuseMountFeatures)> {
    Ok((options.exec.validate()?, FuseMountFeatures::default()))
}

pub fn mount_ownerfs(ownerfs: Arc<OwnerFs>, path: &Path) -> Result<MountedFuse> {
    mount_ownerfs_inner(ownerfs, path, None, FuseMountOptions::default())
}

pub fn mount_ownerfs_with_metrics(
    ownerfs: Arc<OwnerFs>,
    path: &Path,
    metrics: FuseRequestMetrics,
) -> Result<MountedFuse> {
    mount_ownerfs_with_metrics_and_options(ownerfs, path, metrics, FuseMountOptions::default())
}

pub fn mount_ownerfs_with_metrics_and_options(
    ownerfs: Arc<OwnerFs>,
    path: &Path,
    metrics: FuseRequestMetrics,
    options: FuseMountOptions,
) -> Result<MountedFuse> {
    mount_ownerfs_inner(ownerfs, path, Some(metrics), options)
}

fn mount_ownerfs_inner(
    ownerfs: Arc<OwnerFs>,
    path: &Path,
    metrics: Option<FuseRequestMetrics>,
    options: FuseMountOptions,
) -> Result<MountedFuse> {
    let (exec, features) = ownerfs_mount_plan(options)?;
    mount_with_policy(
        ownerfs.clone(),
        path,
        Arc::new(OwnerFsFusePolicy::new(ownerfs, options)),
        features,
        exec,
        metrics,
        #[cfg(any(feature = "dfs", test))]
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outlet_namespace_retries_with_caller_groups() {
        assert!(OutletFusePolicy.resends_denied_with_groups());
    }

    #[test]
    fn ownerfs_fuse_read_cache_fast_path_defaults_on_and_respects_cli() {
        use crate::config::{Cli, Config, Role};
        use clap::Parser;

        let file = tempfile::NamedTempFile::new().unwrap();
        let resolve = |settings: &str, args: &[&str]| {
            std::fs::write(file.path(), format!("auth_mode='plain'\n{settings}")).unwrap();
            let cli = Cli::parse_from(
                [
                    "afs-node",
                    "--fs",
                    "ownerfs",
                    "--config",
                    file.path().to_str().unwrap(),
                ]
                .into_iter()
                .chain(args.iter().copied()),
            );
            let config = Config::resolve(Role::Node, cli).unwrap();
            let options = FuseMountOptions::from(&config);
            let policy = OwnerFsFusePolicy::new(Arc::new(OwnerFs::new()), options);
            assert!(
                policy
                    .inline_read_cache(super::super::OPEN_PREFETCH_LIMIT)
                    .is_none()
            );
            policy.inline_read_cache(0).is_some()
        };
        assert!(FuseMountOptions::default().ownerfs_read_cache_fast_path);
        assert!(resolve("", &[]));
        let off = "ownerfs_fuse_read_cache_fast_path=false";
        assert!(!resolve(off, &[]));
        assert!(resolve(
            off,
            &["--ownerfs-fuse-read-cache-fast-path", "true"]
        ));
        assert!(!resolve(
            "",
            &["--ownerfs-fuse-read-cache-fast-path", "false"]
        ));
    }

    #[test]
    fn ownerfs_mount_ignores_invalid_dfs_only_options() {
        let mut options = FuseMountOptions::default();
        options.dfs.write_queue_bytes = 0;
        options.dfs.read_pipeline.max_rpcs = 0;
        let (exec, features) = ownerfs_mount_plan(options).unwrap();
        assert_eq!(exec.fuse_workers, options.exec.fuse_workers);
        assert!(features.write_queue_bytes.is_none());
        assert!(features.read_pipeline.is_none());
        assert!(features.fd_bridge.is_none());
        assert!(!features.kernel_cache);
        // The same options still fail a DFS mount, and invalid shared
        // execution settings still fail an OwnerFs mount.
        assert!(FuseMountFeatures::dfs(options.dfs, None).is_err());
        options.exec.fuse_workers = 0;
        assert!(ownerfs_mount_plan(options).is_err());
    }
}
