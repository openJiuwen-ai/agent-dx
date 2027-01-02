//! OwnerFs share of the Node assembly (OwnerFs 同事代码).
//!
//! Every block below is moved verbatim from the former `node::run_node`; only
//! the enclosing function signatures and the names of their inputs are new
//! (see `features/afs-dfs/out/stage-s1e-20261105/s1e4/ownerfs-impact.md`).
//! In startup order: the RPC metrics (`common::FsMetrics`), `assemble` (段 7),
//! the RDMA session table (`common::LocalEndpoints`), `mount_fuse`, the control
//! and `owner_files` gRPC pieces, `OwnerPeerReaper` (T3), the RDMA sweep
//! (`background::RdmaSessionSweeper`) and the workspace bind-root commands
//! (T13). Shutdown keeps its OwnerFs steps in `shutdown.rs` so the order stays
//! in one place.

use super::common::Startup;
#[cfg(feature = "ownerfs")]
use crate::node::registration::{
    META_FAIL_CLOSED_AFTER, META_RETRY_INTERVAL, meta_transport_error_is_retryable,
};
use crate::{
    config::Config,
    node::{Node, api, bridge, fuse, rpc, storage, vfs},
    runtime::{BoxError, Services, cancelled},
};
use afs_protocol::node_data::owner_files_server::OwnerFilesServer;
use std::{collections::HashSet, sync::Arc, time::Duration};

/// B-side slow-path connector. The root grant and Home location stay in the
/// OwnerFs business layer; this adapter turns Meta's authenticated node
/// endpoint into a cached OwnerFiles transport client and forwards reserved
/// workspace creation requests to Home.
#[cfg(feature = "ownerfs")]
struct OwnerFilesFactory {
    reads: rpc::peer::OwnerReadCaches,
    meta: Arc<rpc::meta::GrpcRootMeta>,
    peers: Arc<rpc::peer::PeerConnectionPool>,
    runtime: tokio::runtime::Handle,
    metrics: rpc::OwnerRpcMetrics,
    data_mode: rpc::peer::DataMode,
    rdma_device: Option<String>,
    timeout: std::time::Duration,
    rdma_admission: Arc<tokio::sync::Semaphore>,
    /// HIXL read-ahead windows; `None` keeps every read on gRPC.
    hixl_reader: Option<Arc<rpc::peer::owner_hixl::OwnerHixlReader>>,
    hixl_trusted_peers: std::collections::HashSet<String>,
}

/// Window trust is narrower than ordinary file access. Once HIXL is selected,
/// an ineligible Home uses gRPC directly, never Auto's RDMA selection.
#[cfg(feature = "ownerfs")]
fn home_mode(selected: rpc::peer::DataMode, trusted: bool) -> rpc::peer::DataMode {
    if selected == rpc::peer::DataMode::Hixl && !trusted {
        rpc::peer::DataMode::Grpc
    } else {
        selected
    }
}

#[cfg(feature = "ownerfs")]
impl vfs::ownerfs::RemoteFilesFactory for OwnerFilesFactory {
    fn prepare_root(
        &self,
        caller: &vfs::types::RequestContext,
        reservation: &vfs::ownerfs::root::RootReservation,
        params: &vfs::ownerfs::root::RootCreateParams,
    ) -> afs_error::Result<()> {
        let (uri, epoch) = self.meta.lookup_node_location(&reservation.home_node_id)?;
        bridge::block_on(&self.runtime, async {
            let channel = self
                .peers
                .channel(&reservation.home_node_id, epoch, &uri)
                .await?;
            tokio::time::timeout(
                self.timeout,
                rpc::ownerfs::prepare_root(channel, caller, reservation, params),
            )
            .await
            .map_err(|_| {
                afs_error::Error::coded(
                    afs_error::CLIENT_DEADLINE_EXCEEDED,
                    "OwnerFs creation request timed out",
                )
            })?
        })
    }

    fn supports_advisory_locks(&self) -> bool {
        true
    }

    fn supports_killpriv_v2(&self) -> bool {
        true
    }

    fn connect(
        &self,
        grant: &vfs::ownerfs::root::RootGrant,
    ) -> afs_error::Result<Arc<dyn vfs::ownerfs::remote::RemoteFiles>> {
        let home_node_id = grant.home_node_id.as_str();
        let (uri, node_epoch, home_session) = self.meta.lookup_node_registration(home_node_id)?;
        let trusted = self.hixl_trusted_peers.contains(home_node_id);
        let hixl_reader = self.hixl_reader.as_ref().filter(|_| trusted);
        if let Some(reader) = hixl_reader {
            if home_session != grant.home_session_id {
                return Err(afs_error::Error::coded(
                    afs_error::NODE_OWNER_STALE_HANDLE,
                    "OwnerFs Home registration changed",
                ));
            }
            reader.observe_home(home_node_id, node_epoch, &home_session)?;
        }
        let channels = bridge::block_on(
            &self.runtime,
            self.peers
                .owner_files_channels(home_node_id, node_epoch, &uri),
        )?;
        let long_wait_channel = bridge::block_on(
            &self.runtime,
            self.peers.long_wait_channel(home_node_id, node_epoch, &uri),
        )?;
        let mode = home_mode(self.data_mode, trusted);
        let client = rpc::peer::OwnerPeerClient::from_channels(
            channels,
            bridge::SyncRuntime::Existing(self.runtime.clone()),
            Some(self.metrics.clone()),
        )
        .with_data_transport(mode, self.rdma_device.clone(), self.timeout)
        .with_rdma_admission(self.rdma_admission.clone())
        .with_long_wait_channel(long_wait_channel);
        let client = match hixl_reader {
            Some(reader) => client.with_hixl(reader.clone(), home_node_id.to_owned()),
            None => client,
        };
        Ok(Arc::new(self.reads.attach(grant, client)))
    }
}

/// What `assemble` hands to the later stages.
pub(super) struct OwnerFsAssembly {
    pub(super) rdma_device: Option<String>,
    pub(super) instance: Option<Arc<vfs::ownerfs::OwnerFs>>,
    /// Present only with `experimental_ownerfs_workspace_bind`; taken by
    /// `start_workspace_bind_root_commands`.
    pub(super) workspace_bind_root_control: Option<(
        Arc<rpc::meta::GrpcRootMeta>,
        Arc<vfs::ownerfs::root::RootManager>,
    )>,
    /// Meta handle and root manager for the outlet mirror and the reclaim
    /// sweep. `None` without OwnerFs: neither task has anything to work on.
    pub(super) outlet_control: Option<super::outlet::OutletControl>,
}

/// 段 7: RootManager, RDMA probe, MountManager startup reconciliation.
pub(super) async fn assemble(
    cfg: &Config,
    startup: &Startup<'_>,
    peer_connections: &Arc<rpc::peer::PeerConnectionPool>,
    owner_rpc_metrics: &rpc::OwnerRpcMetrics,
    hixl: &super::hixl::Hixl,
) -> Result<OwnerFsAssembly, BoxError> {
    let meta_endpoint = startup.meta_endpoint;
    let session_id = &startup.session_id;
    let timeout = startup.timeout;
    let mut workspace_bind_root_control = None;
    let mut outlet_control = None;
    let hixl_reader = hixl.reader();
    let (owner_data_mode, rdma_device) = super::hixl::owner_transport(
        cfg.data_mode,
        hixl_reader.is_some(),
        cfg.rdma_device.as_deref(),
    );
    let rdma_device = rdma_device.map(str::to_owned);
    let ownerfs_instance = if cfg.ownerfs {
        let endpoint = meta_endpoint.expect("OwnerFs checked meta_endpoint");
        let root_meta = Arc::new(rpc::meta::GrpcRootMeta::new(
            endpoint,
            cfg.id.clone(),
            session_id.clone(),
            timeout,
            cfg.tls_config(),
        )?);
        let disk = Arc::new(storage::LocalFs::open(&cfg.ownerfs_data_dir)?);
        let recovery_disk = disk.clone();
        let recovery_node_id = cfg.id.clone();
        let recovery_session_id = session_id.clone();
        if owner_data_mode == rpc::peer::DataMode::Rdma && rdma_device.is_none() {
            return Err(afs_error::Error::coded(
                afs_error::CONFIG_INVALID,
                "OwnerFs RDMA requires rdma_device",
            )
            .into());
        }
        #[cfg(feature = "rdma")]
        if (owner_data_mode == rpc::peer::DataMode::Rdma
            || (owner_data_mode == rpc::peer::DataMode::Auto && !cfg.dfs))
            && let Some(device) = rdma_device.clone()
        {
            crate::node::bridge::spawn_blocking(move || {
                afs_transport::rdma::RdmaEndpoint::open(&device)
            })
            .await?
            .map_err(|error| {
                afs_error::Error::coded(afs_error::NODE_TRANSFER_UNAVAILABLE, error.to_string())
            })?;
        }
        let remote_factory = Arc::new(OwnerFilesFactory {
            reads: Default::default(),
            meta: root_meta.clone(),
            peers: peer_connections.clone(),
            runtime: tokio::runtime::Handle::current(),
            metrics: owner_rpc_metrics.clone(),
            data_mode: owner_data_mode,
            rdma_device: rdma_device.clone(),
            timeout,
            rdma_admission: Arc::new(tokio::sync::Semaphore::new(
                rpc::peer::OWNER_RDMA_MAX_CLIENT_WINDOWS,
            )),
            hixl_reader,
            hixl_trusted_peers: cfg.hixl.trusted_peers.iter().cloned().collect(),
        });
        let recovery_root_meta = root_meta.clone();
        // Workspace 磁盘硬配额（fail-closed）：显式开启时先证明这个卷能
        // 真的执行 project quota，再动任何数据目录。配额是运维显式打开的，
        // 环境不满足就启动失败——要么关掉开关（回到无硬限的默认部署），
        // 要么把卷制备成 ext4 + prjquota 并按需扩容。半开状态只有坏结果：
        // 创建/纳管在整棵树打标之后才失败，或者限额存进去了却不生效。
        let quota_settings = if cfg.ownerfs_quota_enforced {
            Some(quota_settings(cfg)?)
        } else {
            None
        };
        let workspace_init_enabled = cfg.ownerfs_workspace_init.enabled;
        let roots = Arc::new(
            crate::node::bridge::spawn_blocking(move || {
                vfs::ownerfs::root::RootManager::open(
                    recovery_node_id,
                    recovery_session_id,
                    recovery_root_meta,
                    recovery_disk,
                )
                .map(|roots| roots.with_workspace_init(workspace_init_enabled))
            })
            .await??
            .with_directory_events(owner_rpc_metrics.directory_events.clone()),
        );
        if let Some(settings) = quota_settings {
            roots.set_quota_settings(settings);
            // 5.3 重启配额 reconcile：settings 注入后、挂载前对每个已恢复
            // workspace 校验/修复内核账面；修复失败的 workspace degraded
            // （不进入可写路径），不阻塞其余 workspace 启动。
            let reconcile_roots = roots.clone();
            crate::node::bridge::spawn_blocking(move || {
                reconcile_roots.reconcile_quota_on_startup()
            })
            .await??;
        }
        if cfg.ownerfs_adopt_on_startup {
            let adopt_roots = roots.clone();
            match crate::node::bridge::spawn_blocking(move || {
                adopt_roots.adopt_pre_existing_roots()
            })
            .await
            {
                Ok(summary) => afs_logging::info!("ownerfs.adopt.completed";
                    "scanned" => summary.scanned,
                    "adopted" => summary.adopted,
                    "skipped" => summary.skipped,
                    "failed" => summary.failed),
                Err(error) => afs_logging::warn!("ownerfs.adopt.panicked";
                    "error" => error.to_string()),
            }
        }
        if cfg.experimental_ownerfs_workspace_bind {
            workspace_bind_root_control = Some((root_meta.clone(), roots.clone()));
        }
        let roots_for_startup = roots.clone();
        let owner = if cfg.experimental_ownerfs_workspace_bind {
            let egress_root = cfg
                .ownerfs_workspace_egress_root
                .clone()
                .expect("workspace bind requires egress root");
            vfs::ownerfs::OwnerFs::new_local_with_mount_manager(
                roots,
                disk,
                remote_factory,
                egress_root,
                cfg.ownerfs_peer_forward_o_direct,
            )
        } else {
            vfs::ownerfs::OwnerFs::new_local_with_remote(
                roots,
                disk,
                remote_factory,
                cfg.ownerfs_peer_forward_o_direct,
            )
        };
        let defaults = crate::config::WorkspaceDefaults::from_config(cfg);
        if cfg.ownerfs_workspace_api.is_some() {
            defaults.resolve()?;
        }
        let owner = Arc::new(owner.with_workspace_defaults(defaults));
        outlet_control = Some(super::outlet::OutletControl {
            meta: root_meta,
            peers: peer_connections.clone(),
            owner: owner.clone(),
        });
        if let Some(mm) = owner.mount_manager() {
            mm.attach_owner(&owner);
            // Startup egress reconciliation (D4 §4.4): detach residual bind
            // targets left by a previous process, then re-trigger mounts for
            // the recovered roots whose live claims were lost on restart.
            let recovered = roots_for_startup.recovered_roots();
            let known: HashSet<_> = recovered.iter().map(|(id, _)| id.clone()).collect();
            if let Err(error) = mm.reconcile_egress(&known) {
                afs_logging::warn!(
                    "ownerfs.mount_manager.reconcile_egress_failed";
                    "error" => error.to_string()
                );
            }
            for (id, name) in recovered {
                if let Err(error) = mm.request_mount(id, name) {
                    afs_logging::warn!(
                        "ownerfs.mount_manager.restart_mount_failed";
                        "error" => error.to_string()
                    );
                }
            }
        }
        Some(owner)
    } else {
        None
    };
    Ok(OwnerFsAssembly {
        rdma_device,
        instance: ownerfs_instance,
        workspace_bind_root_control,
        outlet_control,
    })
}

/// OwnerFs FUSE mount (段 11). On failure the local API is shut down before
/// the error returns, as before.
pub(super) async fn mount_fuse(
    cfg: &Config,
    ownerfs_instance: &Option<Arc<vfs::ownerfs::OwnerFs>>,
    fuse_request_metrics: &fuse::FuseRequestMetrics,
    local: api::local::LocalApiServer,
) -> Result<(Option<fuse::MountedFuse>, api::local::LocalApiServer), BoxError> {
    let mounted_ownerfs = match (&cfg.ownerfs_mount, &ownerfs_instance) {
        (Some(path), Some(ownerfs)) => match fuse::mount_ownerfs_with_metrics_and_options(
            ownerfs.clone(),
            path,
            fuse_request_metrics.clone(),
            fuse::FuseMountOptions::from(cfg),
        ) {
            Ok(session) => Some(session),
            Err(error) => {
                local.shutdown().await?;
                return Err(error.into());
            }
        },
        (Some(_), None) => {
            local.shutdown().await?;
            return Err(afs_error::Error::coded(
                afs_error::CONFIG_INVALID,
                "ownerfs_mount requires the OwnerFs backend",
            )
            .into());
        }
        (None, _) => None,
    };
    Ok((mounted_ownerfs, local))
}

/// The `OwnerControl` gRPC service: OwnerFs locks and RDMA registry (段 18).
pub(super) fn owner_control_server(
    state: &Node,
    owner_rdma_sessions: &rpc::control::RdmaSessionRegistry,
    lock_waits: rpc::control::BlockingLockWaits,
    authenticator: Arc<dyn rpc::data::PeerAuthenticator>,
) -> Result<
    afs_protocol::node_control::owner_control_server::OwnerControlServer<
        rpc::control::OwnerControlService,
    >,
    BoxError,
> {
    let control = rpc::control::OwnerControlService::new(lock_waits);
    let control = if let Some(owner) = state.ownerfs.as_ref() {
        control
            .with_owner_locks(owner.peer_executor()?, authenticator)
            .with_owner_rdma_registry(owner_rdma_sessions.clone())
    } else {
        control
    };
    Ok(control.into_server())
}

/// The `owner_files` gRPC service (段 18).
pub(super) fn owner_files_server(
    state: &Node,
    owner_rpc_metrics: &rpc::OwnerRpcMetrics,
    owner_rdma_sessions: &rpc::control::RdmaSessionRegistry,
    hixl_source: Option<&Arc<rpc::data::owner_hixl::OwnerHixlService>>,
    authenticator: Arc<dyn rpc::data::PeerAuthenticator>,
) -> Result<OwnerFilesServer<rpc::data::OwnerFilesService>, BoxError> {
    let owner_files = if let Some(ownerfs) = state.ownerfs.as_ref() {
        let handler = rpc::data::make_owner_files_handler(ownerfs.peer_executor()?);
        let service = rpc::data::OwnerFilesService::new(handler, authenticator)
            .with_metrics(owner_rpc_metrics.clone())
            .with_rdma_sessions(owner_rdma_sessions.clone());
        let service = match hixl_source {
            Some(source) => service.with_hixl(source.clone()),
            None => service,
        };
        OwnerFilesServer::new(service)
    } else {
        rpc::data::make_owner_files_server()
    };
    Ok(owner_files)
}

/// T3 `OwnerPeerReaper`: every 10 s (first tick skipped) reaps peer sessions
/// whose Meta state proves them expired, on the blocking pool.
///
/// Retry class: a pass error (`ownerfs.peer_reaper_retry`) or a failed
/// blocking worker (`ownerfs.peer_reaper_worker_failed`) is logged and retried
/// on the next tick; unknown Meta state is never evidence that a peer died.
/// A reaped count above zero is logged (`ownerfs.peer_handles_reaped`). Stop:
/// `services.stop` ends it with `Ok`, checked between passes.
pub(super) struct OwnerPeerReaper {
    ownerfs: Arc<vfs::ownerfs::OwnerFs>,
}

impl OwnerPeerReaper {
    pub(super) fn new(ownerfs: Arc<vfs::ownerfs::OwnerFs>) -> Self {
        Self { ownerfs }
    }

    /// Start the reaper as one service; it stops with `services.stop`.
    pub(super) fn start(self, services: &mut Services) {
        let deletion_fs = self.ownerfs.clone();
        let deletion_stop = services.stop.subscribe();
        services.spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
            let shutdown = cancelled(deletion_stop);
            tokio::pin!(shutdown);
            loop {
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tick.tick() => {
                        let fs = deletion_fs.clone();
                        match crate::node::bridge::spawn_blocking(move || fs.maintain_workspace_deletions()).await {
                            Ok(Ok(())) => {},
                            result => afs_logging::warn!("ownerfs.deletion_maintenance_retry"; "result" => ?result),
                        }
                    }
                }
            }
        });
        let ownerfs = self.ownerfs;
        let stop = services.stop.subscribe();
        services.spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
            tick.tick().await;
            let shutdown = cancelled(stop);
            tokio::pin!(shutdown);
            loop {
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tick.tick() => {
                        let fs = ownerfs.clone();
                        match crate::node::bridge::spawn_blocking(move || fs.reap_expired_peer_sessions()).await {
                            Ok(Ok(count)) if count > 0 => {
                                afs_logging::info!("ownerfs.peer_handles_reaped"; "count" => count);
                            }
                            Ok(Ok(_)) => {}
                            Ok(Err(error)) => {
                                // Unknown Meta state is never evidence that a peer died.
                                afs_logging::warn!("ownerfs.peer_reaper_retry"; "error" => error.to_string());
                            }
                            Err(error) => {
                                afs_logging::warn!("ownerfs.peer_reaper_worker_failed"; "error" => error.to_string());
                            }
                        }
                    }
                }
            }
        });
    }
}

/// T13: start the workspace bind-root command loop when workspace bind is on.
///
/// Retryable Meta transport failures are retried inside `META_FAIL_CLOSED_AFTER`;
/// an untrusted control result, a refusal, or an expired window still ends the
/// Node. Stop: `services.stop`, checked before each poll and after the RPC.
pub(super) fn start_workspace_bind_root_commands(
    assembly: &mut OwnerFsAssembly,
    services: &mut Services,
) {
    let workspace_bind_root_control = assembly.workspace_bind_root_control.take();
    // Multi-workspace bind mount is handled by MountManager via mkdir triggers.
    // No single-workspace startup worker is needed.
    #[cfg(feature = "ownerfs")]
    if let Some((meta, roots)) = workspace_bind_root_control {
        let stop = services.stop.subscribe();
        services.spawn(run_workspace_bind_root_commands(
            meta,
            move |command| {
                roots.revoke_matching_home(&vfs::ownerfs::root::HomeRootRevocation {
                    command_id: command.command_id.clone(),
                    root_id: vfs::ownerfs::root::RootId(command.root_id.clone()),
                    root_epoch: command.root_epoch,
                    home_node_id: command.home_node_id.clone(),
                    home_session_id: command.home_session_id.clone(),
                    access_generation: command.access_generation,
                })
            },
            stop,
        ));
    }
}

/// In-session progress only: no persisted cursor or revoke ACK is produced.
/// A matching command rejects admission before Services starts normal closure.
#[cfg(feature = "ownerfs")]
fn process_workspace_bind_root_commands(
    after_revision: u64,
    batch: rpc::meta::RootCommandBatch,
    mut reject: impl FnMut(&rpc::meta::RootCommand) -> afs_error::Result<bool>,
) -> afs_error::Result<u64> {
    let rpc::meta::RootCommandBatch::Events {
        start_revision,
        next_revision,
        commands,
    } = batch
    else {
        return Err(afs_error::Error::coded(
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
            "workspace bind RootCommand control requires recovery or is unsupported",
        ));
    };
    if start_revision != after_revision || next_revision <= start_revision {
        return Err(afs_error::Error::coded(
            afs_error::CLIENT_PROTOCOL_VIOLATION,
            "workspace bind RootCommand batch does not match the requested cursor",
        ));
    }
    for command in commands {
        if reject(&command)? {
            afs_logging::info!("ownerfs.workspace_bind_root_command_rejected";
                "command_id" => command.command_id,
                "revision" => command.revision,
                "root_id" => command.root_id,
                "root_epoch" => command.root_epoch,
                "access_generation" => command.access_generation);
            return Err(afs_error::Error::coded(
                afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                "workspace bind Home admission rejected by Meta RootCommand",
            ));
        }
        afs_logging::info!("ownerfs.workspace_bind_root_command_ignored";
            "command_id" => command.command_id,
            "revision" => command.revision,
            "root_id" => command.root_id);
    }
    // Filtered events still advance through the complete Meta history batch.
    Ok(next_revision - 1)
}

/// Blocking Meta poll boundary for RootCommand batches; tests script transport
/// failures and batches without a live Meta. `budget` is the remaining window.
#[cfg(feature = "ownerfs")]
trait RootCommandPoller: Send + Sync + 'static {
    fn poll_commands(
        &self,
        after_revision: u64,
        budget: Duration,
    ) -> afs_error::Result<rpc::meta::RootCommandBatch>;
}

#[cfg(feature = "ownerfs")]
impl RootCommandPoller for rpc::meta::GrpcRootMeta {
    fn poll_commands(
        &self,
        after_revision: u64,
        budget: Duration,
    ) -> afs_error::Result<rpc::meta::RootCommandBatch> {
        rpc::meta::GrpcRootMeta::poll_root_command_batch(self, after_revision, budget)
    }
}

/// Logs the fatal control event and returns the error unchanged.
#[cfg(feature = "ownerfs")]
fn control_fatal(after_revision: u64, error: afs_error::Error) -> afs_error::Error {
    afs_logging::error!("ownerfs.workspace_bind_root_command_control_failed";
        "after_revision" => after_revision,
        "error" => error.to_string());
    error
}

#[cfg(feature = "ownerfs")]
fn control_window_expired() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "workspace bind RootCommand control did not recover within the fail-closed window",
    )
}

#[cfg(feature = "ownerfs")]
async fn run_workspace_bind_root_commands(
    meta: Arc<dyn RootCommandPoller>,
    mut reject: impl FnMut(&rpc::meta::RootCommand) -> afs_error::Result<bool> + Send + 'static,
    stop: tokio::sync::watch::Receiver<bool>,
) -> Result<(), BoxError> {
    let shutdown = cancelled(stop.clone());
    tokio::pin!(shutdown);
    let mut after_revision = 0;
    let mut delay = Duration::ZERO;
    let mut last_success = tokio::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => return Ok(()),
            _ = tokio::time::sleep(delay) => {}
        }
        // The window is absolute: no poll starts after it expires, and a
        // response that outlives it cannot restart the clock.
        let deadline = last_success + META_FAIL_CLOSED_AFTER;
        if tokio::time::Instant::now() >= deadline {
            return Err(control_fatal(after_revision, control_window_expired()).into());
        }
        let deadline_std = deadline.into_std();
        let meta = meta.clone();
        // The wait and the poll share the same deadline. The blocking task
        // re-checks it after getting a thread, so a queued call does not reach
        // Meta after the window. Abandoning the call happens only on the fatal
        // path, so no later poll can duplicate it.
        let result = match tokio::time::timeout_at(
            deadline,
            crate::node::bridge::spawn_blocking(move || {
                // Blocking threads have no runtime clock; production uses real
                // time, where the tokio and std instants agree.
                let started_at = std::time::Instant::now();
                if started_at >= deadline_std {
                    return Err(control_window_expired());
                }
                meta.poll_commands(
                    after_revision,
                    deadline_std.saturating_duration_since(started_at),
                )
            }),
        )
        .await
        {
            Ok(joined) => joined?,
            Err(_) => {
                if *stop.borrow() {
                    return Ok(());
                }
                return Err(control_fatal(after_revision, control_window_expired()).into());
            }
        };
        if *stop.borrow() {
            return Ok(());
        }
        let received_at = tokio::time::Instant::now();
        if received_at >= deadline {
            return Err(control_fatal(after_revision, control_window_expired()).into());
        }
        // A Meta restart is a retryable transport failure, not an untrusted
        // control result: retry inside the heartbeat's fail-closed window.
        let batch = match result {
            Ok(batch) => {
                last_success = received_at;
                batch
            }
            Err(error) => {
                if meta_transport_error_is_retryable(&error) {
                    afs_logging::warn!("ownerfs.workspace_bind_root_command_control_retry";
                        "after_revision" => after_revision,
                        "since_last_success_ms" => u64::try_from(received_at.duration_since(last_success).as_millis()).unwrap_or(u64::MAX),
                        "error" => error.to_string());
                    delay =
                        META_RETRY_INTERVAL.min(deadline.saturating_duration_since(received_at));
                    continue;
                }
                return Err(control_fatal(after_revision, error).into());
            }
        };
        // Untrusted control results and refusals stay fatal on the first poll.
        let next = process_workspace_bind_root_commands(after_revision, batch, &mut reject)
            .map_err(|error| control_fatal(after_revision, error))?;
        delay = if next > after_revision {
            Duration::ZERO
        } else {
            Duration::from_millis(250)
        };
        after_revision = next;
    }
}

#[cfg(all(test, feature = "ownerfs"))]
mod workspace_bind_root_command_tests {
    use super::*;
    use rpc::meta::{RootCommand, RootCommandBatch, RootCommandRecoveryReason, RootCommandType};

    fn command(id: &str, revision: u64) -> RootCommand {
        RootCommand {
            command_id: id.into(),
            command_type: RootCommandType::RevokeAccess,
            revision,
            root_id: "workspace".into(),
            root_epoch: 7,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            access_generation: 3,
        }
    }

    fn events(start: u64, next: u64, commands: Vec<RootCommand>) -> RootCommandBatch {
        RootCommandBatch::Events {
            start_revision: start,
            next_revision: next,
            commands,
        }
    }

    #[test]
    fn workspace_bind_root_command_filtered_and_idle_batches_preserve_full_progress() {
        let reject = |_: &RootCommand| panic!("no command should be applied");
        assert_eq!(
            process_workspace_bind_root_commands(10, events(10, 21, vec![]), reject).unwrap(),
            20
        );
        assert_eq!(
            process_workspace_bind_root_commands(20, events(20, 21, vec![]), reject).unwrap(),
            20
        );
    }

    #[test]
    fn workspace_bind_root_command_unrelated_tuples_are_processed_before_progress() {
        let mut seen = Vec::new();
        let next = process_workspace_bind_root_commands(
            10,
            events(10, 31, vec![command("old", 12), command("foreign", 20)]),
            |c| {
                seen.push(c.command_id.clone());
                Ok(false)
            },
        )
        .unwrap();
        assert_eq!(next, 30);
        assert_eq!(seen, ["old", "foreign"]);
    }

    #[test]
    fn workspace_bind_root_command_matching_refusal_stops_without_ack_or_further_admission() {
        let mut seen = Vec::new();
        let error = process_workspace_bind_root_commands(
            10,
            events(
                10,
                31,
                vec![
                    command("old", 12),
                    command("matching", 20),
                    command("later", 21),
                ],
            ),
            |c| {
                seen.push(c.command_id.clone());
                Ok(c.command_id == "matching")
            },
        )
        .unwrap_err();
        assert_eq!(seen, ["old", "matching"]);
        assert_eq!(error.code(), afs_error::NODE_OWNER_GRANT_UNAVAILABLE);
        assert!(
            error
                .to_string()
                .contains("Home admission rejected by Meta RootCommand")
        );
    }

    #[test]
    fn workspace_bind_root_command_invalid_or_replayed_cursor_cannot_touch_grants() {
        for (start, next) in [(9, 31), (10, 10), (10, 0)] {
            let error = process_workspace_bind_root_commands(
                10,
                events(start, next, vec![command("matching", 12)]),
                |_| panic!("invalid batch cannot touch a grant"),
            )
            .unwrap_err();
            assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
        }
    }

    #[test]
    fn workspace_bind_root_command_compaction_and_unsupported_do_not_restore_authority() {
        for batch in [
            RootCommandBatch::Compacted {
                requested_after: 10,
                compacted_to: 20,
                recovery_resume_after: 20,
                recovery_reason: RootCommandRecoveryReason::WatchCompacted,
            },
            RootCommandBatch::Unsupported {
                message: "not supported".into(),
            },
        ] {
            let error = process_workspace_bind_root_commands(10, batch, |_| {
                panic!("non-authorizing control result")
            })
            .unwrap_err();
            assert_eq!(error.code(), afs_error::NODE_OWNER_GRANT_UNAVAILABLE);
        }
    }

    #[test]
    fn workspace_bind_root_command_refusal_error_is_propagated_without_progress() {
        let error = process_workspace_bind_root_commands(
            10,
            events(10, 31, vec![command("matching", 12)]),
            |_| {
                Err(afs_error::Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "poisoned grant lock",
                ))
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
    }

    fn unavailable() -> afs_error::Error {
        afs_error::Error::coded(
            afs_error::IO_UNAVAILABLE,
            "Connection refused (os error 111)",
        )
    }

    fn malformed_reply() -> afs_error::Error {
        afs_error::Error::coded(
            afs_error::CLIENT_PROTOCOL_VIOLATION,
            "RootCommand has an unknown command type",
        )
    }

    fn node_session_rejected() -> afs_error::Error {
        afs_error::Error::coded(
            afs_error::META_CATALOG_INVALID_REQUEST,
            "node session is not current",
        )
    }

    fn remote_status(kind: afs_error::ErrorKind, message: &str) -> afs_error::Error {
        afs_error::Error::new(afs_error::CLIENT_REMOTE_STATUS, kind, message)
    }

    struct ScriptedPoller {
        script: std::sync::Mutex<std::collections::VecDeque<afs_error::Result<RootCommandBatch>>>,
        fail_on_idle: bool,
        calls: std::sync::atomic::AtomicUsize,
        cursors: std::sync::Mutex<Vec<u64>>,
    }

    impl ScriptedPoller {
        fn new(script: Vec<afs_error::Result<RootCommandBatch>>) -> Self {
            Self::with_idle(script, false)
        }

        fn failing_after(script: Vec<afs_error::Result<RootCommandBatch>>) -> Self {
            Self::with_idle(script, true)
        }

        fn always_failing() -> Self {
            Self::failing_after(Vec::new())
        }

        fn with_idle(script: Vec<afs_error::Result<RootCommandBatch>>, fail_on_idle: bool) -> Self {
            Self {
                script: std::sync::Mutex::new(script.into()),
                fail_on_idle,
                calls: std::sync::atomic::AtomicUsize::new(0),
                cursors: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::Acquire)
        }

        fn cursors(&self) -> Vec<u64> {
            self.cursors.lock().expect("cursor log").clone()
        }
    }

    impl RootCommandPoller for ScriptedPoller {
        fn poll_commands(
            &self,
            after_revision: u64,
            _budget: Duration,
        ) -> afs_error::Result<RootCommandBatch> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.cursors
                .lock()
                .expect("cursor log")
                .push(after_revision);
            let mut script = self.script.lock().expect("scripted poller lock");
            match script.pop_front() {
                Some(result) => result,
                None if self.fail_on_idle => Err(unavailable()),
                None => Ok(events(after_revision, after_revision + 1, vec![])),
            }
        }
    }

    struct SlowPoller {
        calls: std::sync::atomic::AtomicUsize,
        budget: std::sync::Mutex<Option<Duration>>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl SlowPoller {
        fn new() -> (Self, std::sync::mpsc::Sender<()>) {
            let (release, blocked) = std::sync::mpsc::channel();
            (
                Self {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                    budget: std::sync::Mutex::new(None),
                    release: std::sync::Mutex::new(blocked),
                },
                release,
            )
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::Acquire)
        }

        fn budget(&self) -> Option<Duration> {
            *self.budget.lock().expect("budget log")
        }
    }

    impl RootCommandPoller for SlowPoller {
        fn poll_commands(
            &self,
            after_revision: u64,
            budget: Duration,
        ) -> afs_error::Result<RootCommandBatch> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            *self.budget.lock().expect("budget log") = Some(budget);
            // Hold the poll open until the test releases it.
            let _ = self
                .release
                .lock()
                .expect("release lock")
                .recv_timeout(Duration::from_secs(10));
            Ok(events(after_revision, after_revision + 1, vec![]))
        }
    }

    /// A retryable transport error must not end the loop; the retry resumes at
    /// the unchanged cursor and the command delivered after recovery is
    /// processed exactly once.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_transport_retry_keeps_control_alive() {
        let poller = Arc::new(ScriptedPoller::new(vec![
            // Advance the cursor to 1 so a reset to 0 would be visible below.
            Ok(events(0, 2, vec![])),
            Err(unavailable()),
            // start_revision < command.revision < next_revision
            Ok(events(1, 3, vec![command("after-retry", 2)])),
        ]));
        let applied = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = applied.clone();
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(run_workspace_bind_root_commands(
            poller.clone(),
            move |command: &RootCommand| {
                seen.lock()
                    .expect("applied lock")
                    .push(command.command_id.clone());
                Ok(false)
            },
            stop_rx,
        ));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while applied.lock().expect("applied lock").is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "control loop stopped on a retryable transport error"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        stop.send(true).expect("stop receiver must be alive");
        assert!(handle.await.expect("control loop task").is_ok());
        let applied = applied.lock().expect("applied lock");
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0], "after-retry");
        let cursors = poller.cursors();
        assert!(cursors.len() >= 3, "expected at least three polls");
        assert_eq!(&cursors[..3], [0, 1, 1], "the retry must reuse the cursor");
    }

    /// Retrying is bounded: the loop ends at the 25-second contract, not later.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_transport_failure_past_window_is_fatal() {
        let poller = Arc::new(ScriptedPoller::always_failing());
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(120),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("retryable transport failures must fail closed after the window");
        assert!(result.is_err());
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_secs(25),
            "the loop must not fail closed before the 25s window"
        );
        assert!(
            elapsed < Duration::from_secs(26),
            "the loop must end at the window instead of running past it"
        );
        assert!(
            poller.calls() > 1,
            "transport failures must be retried before fail-closed"
        );
    }

    /// A success restarts the fail-closed clock; failures after it get a fresh
    /// 25 seconds instead of inheriting the first failure's deadline.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_window_restarts_after_success() {
        let mut script = (0..10).map(|_| Err(unavailable())).collect::<Vec<_>>();
        script.push(Ok(events(0, 1, vec![])));
        let poller = Arc::new(ScriptedPoller::failing_after(script));
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(120),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("failures after the success must end the loop at the restarted window");
        assert!(result.is_err());
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_secs(35),
            "the success at about 10s must restart the 25s window"
        );
        assert!(
            elapsed < Duration::from_secs(36),
            "the loop must end 25s after the success, not at the first deadline"
        );
    }

    /// An in-flight poll that outlives the window must not delay the exit: the
    /// loop ends at the deadline while the poll is still blocked, and never
    /// issues a second poll.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_slow_poll_ends_at_deadline() {
        let (poller, release) = SlowPoller::new();
        let poller = Arc::new(poller);
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let handle = tokio::spawn(run_workspace_bind_root_commands(
            poller.clone(),
            |_: &RootCommand| Ok(false),
            stop_rx,
        ));
        // Let the loop issue the poll without letting paused time advance.
        while poller.calls() == 0 {
            tokio::task::yield_now().await;
        }
        // The poll is blocked; move the clock past the window.
        tokio::time::advance(Duration::from_secs(25)).await;

        // The loop must end while the poll is still blocked. A loop that awaits
        // the join here would not finish before the poller is released.
        let not_waiting = std::time::Instant::now() + Duration::from_secs(2);
        while !handle.is_finished() {
            assert!(
                std::time::Instant::now() < not_waiting,
                "the loop waited for the blocked poll instead of ending at the window"
            );
            tokio::task::yield_now().await;
        }
        let result = handle.await.expect("control loop task");
        assert!(result.is_err());
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_secs(25),
            "the loop must not end before the window"
        );
        assert!(
            elapsed < Duration::from_secs(26),
            "the loop must end at the window even while the poll is in flight"
        );
        assert_eq!(poller.calls(), 1, "no second poll may be issued");
        let budget = poller.budget().expect("budget log");
        assert!(
            budget > Duration::from_secs(24) && budget <= Duration::from_secs(25),
            "the poll must receive the remaining window as its budget"
        );

        // Release the blocked poll so the blocking task can finish.
        release.send(()).expect("poller must still be blocked");
    }

    /// A malformed Meta reply decodes to an internal protocol error, not to a
    /// transport failure: it must stay fatal without retry.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_malformed_reply_is_fatal_without_retry() {
        let poller = Arc::new(ScriptedPoller::new(vec![Err(malformed_reply())]));
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("a malformed Meta reply must terminate the loop");
        assert!(result.is_err());
        assert_eq!(poller.calls(), 1);
    }

    /// A non-retryable RPC rejection is not a transport failure: the first poll
    /// must end the loop.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_rpc_rejection_is_fatal_without_retry() {
        let poller = Arc::new(ScriptedPoller::new(vec![Err(node_session_rejected())]));
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("a non-retryable RPC rejection must terminate the loop");
        assert!(result.is_err());
        assert_eq!(poller.calls(), 1);
    }

    /// A call broken after it was sent has no AFS detail and arrives as a
    /// framework status; it is still a transport failure and must be retried.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_inflight_disconnect_retries() {
        let poller = Arc::new(ScriptedPoller::new(vec![
            Err(remote_status(
                afs_error::ErrorKind::Internal,
                "h2 protocol error: stream reset",
            )),
            Ok(events(0, 1, vec![])),
        ]));
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(run_workspace_bind_root_commands(
            poller.clone(),
            |_: &RootCommand| Ok(false),
            stop_rx,
        ));

        while poller.calls() == 0 {
            tokio::task::yield_now().await;
        }
        // Sleeping advances the paused clock, so the retry delay can elapse.
        let not_retried = std::time::Instant::now() + Duration::from_secs(2);
        while poller.calls() < 2 {
            assert!(
                std::time::Instant::now() < not_retried,
                "an in-flight disconnect must be retried"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.send(true).expect("stop receiver must be alive");
        assert!(handle.await.expect("control loop task").is_ok());
    }

    /// A framework status that rejects the request itself is not a transport
    /// failure and must stay fatal.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_remote_rejection_is_fatal() {
        let poller = Arc::new(ScriptedPoller::new(vec![Err(remote_status(
            afs_error::ErrorKind::InvalidArgument,
            "invalid request",
        ))]));
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("a remote rejection must terminate the loop");
        assert!(result.is_err());
        assert_eq!(poller.calls(), 1);
    }

    /// An untrusted control result stays fatal on the first poll, without retry.
    #[tokio::test(start_paused = true)]
    async fn workspace_bind_root_command_untrusted_batch_is_fatal_without_retry() {
        let poller = Arc::new(ScriptedPoller::new(vec![Ok(events(9, 31, vec![]))]));
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            run_workspace_bind_root_commands(poller.clone(), |_: &RootCommand| Ok(false), stop_rx),
        )
        .await
        .expect("an untrusted control result must terminate the loop");
        assert!(result.is_err());
        assert_eq!(poller.calls(), 1);
    }
}

/// 从数据卷的实时状态派生配额设置；任何一项不满足都让启动失败。
///
/// 显式打开配额说明运维要求硬限，因此这里不做“尽力而为”的降级：卷不
/// 具备执行条件（缺 `prjquota` 挂载 / 不是块设备）或默认额度超过卷容量
/// 派生的上限时，进程带明确诊断退出，由运维关掉开关、修卷或扩容。运行期
/// 卷被重挂成不带 `prjquota` 的情况由 create/adopt 的能力前置检查兜住。
fn quota_settings(cfg: &Config) -> afs_error::Result<vfs::ownerfs::root::QuotaSettings> {
    let data_dir = &cfg.ownerfs_data_dir;
    vfs::ownerfs::quota::require_capability(data_dir).map_err(|error| {
        afs_error::Error::coded(
            afs_error::CONFIG_INVALID,
            format!(
                "ownerfs_quota_enforced is set but the workspace data volume {} cannot \
                 enforce hard quota: {}. Affected operations: workspace create, adoption \
                 and quota updates (all fail closed). Mount the volume with prjquota on an \
                 ext4 filesystem prepared with the project feature, or set \
                 ownerfs_quota_enforced=false.",
                data_dir.display(),
                error.message()
            ),
        )
    })?;
    let capacity = vfs::ownerfs::quota::volume_total_bytes(data_dir).map_err(|error| {
        afs_error::Error::coded(
            afs_error::CONFIG_INVALID,
            format!(
                "cannot derive the quota capacity of the workspace data volume {}: {}",
                data_dir.display(),
                error.message()
            ),
        )
    })?;
    let capacity_available_bytes =
        vfs::ownerfs::quota::volume_available_bytes(data_dir).map_err(|error| {
            afs_error::Error::coded(
                afs_error::CONFIG_INVALID,
                format!(
                    "cannot read the free space of the workspace data volume {}: {}",
                    data_dir.display(),
                    error.message()
                ),
            )
        })?;
    let settings = vfs::ownerfs::root::QuotaSettings {
        enforced: true,
        default_limit_bytes: cfg.ownerfs_quota_default_limit_bytes,
        max_limit_bytes: capacity.saturating_sub(capacity / 20),
        capacity_available_bytes,
    };
    // B4：默认额度超过卷容量派生的上限时启动即失败，不再等到运行期逐条
    // 把缺省 create/adopt 全部 400。
    settings.validate().map_err(|error| {
        afs_error::Error::coded(
            afs_error::CONFIG_INVALID,
            format!(
                "{} (workspace data volume {})",
                error.message(),
                data_dir.display()
            ),
        )
    })?;
    Ok(settings)
}

#[cfg(all(test, feature = "ownerfs"))]
mod tests {
    use super::*;
    use crate::config::{Cli, Role};
    use clap::Parser;

    #[test]
    fn hixl_trust_selects_each_home_without_reenabling_rdma() {
        use rpc::peer::DataMode;

        let (selected, device) =
            super::super::hixl::owner_transport(DataMode::Auto, true, Some("ib0"));
        assert_eq!(device, None);
        for trusted in [false, true, false] {
            let expected = if trusted {
                DataMode::Hixl
            } else {
                DataMode::Grpc
            };
            assert_eq!(home_mode(selected, trusted), expected);
        }
        for mode in [DataMode::Auto, DataMode::Rdma, DataMode::Grpc] {
            assert_eq!(home_mode(mode, false), mode);
        }
    }

    fn quota_cfg(dir: &std::path::Path) -> Config {
        let mut cfg = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
        cfg.ownerfs = true;
        cfg.ownerfs_data_dir = dir.to_path_buf();
        cfg.ownerfs_quota_enforced = true;
        cfg
    }

    /// 显式开启配额但卷不能执行硬限：启动失败，且诊断点名数据目录、
    /// 缺失条件、受影响操作和补救办法——不能等到第一次 create/adopt 把
    /// 整棵树打标之后才失败。
    #[test]
    fn explicit_quota_on_a_volume_without_prjquota_fails_startup_with_diagnostics() {
        let temp = tempfile::tempdir().unwrap();
        let cfg = quota_cfg(temp.path());
        let error = quota_settings(&cfg).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        let message = error.message();
        assert!(message.contains("prjquota"), "{message}");
        assert!(
            message.contains(&temp.path().display().to_string()),
            "{message}"
        );
        assert!(message.contains("Affected operations"), "{message}");
        assert!(
            message.contains("ownerfs_quota_enforced=false"),
            "{message}"
        );
    }

    /// 小卷 + 默认 20 GiB：默认额度超过卷容量派生上限时同样启动失败，
    /// 而不是让缺省 create 与纳管在运行期逐条失败。
    #[test]
    fn explicit_quota_refuses_to_start_when_the_default_exceeds_the_volume() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let mut cfg = quota_cfg(std::path::Path::new(&dir));
        cfg.ownerfs_quota_default_limit_bytes = 20 << 30;
        let error = quota_settings(&cfg).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        let message = error.message();
        assert!(message.contains("exceeds the volume capacity"), "{message}");
        assert!(message.contains(&dir), "{message}");
    }
}
