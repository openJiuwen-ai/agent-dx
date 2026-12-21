//! HIXL startup and the OwnerFs pieces that share its runtime.
//!
//! One runtime group serves every HIXL lane of the process, and it starts
//! before the first Meta registration so a required mode fails startup before
//! any mount exists. The group is shut down when the Node stops.

use crate::{
    config::{Config, DataMode},
    node::{HixlStartup, data_plane, rpc},
    runtime::BoxError,
};
use std::{sync::Arc, time::Duration};

/// The started HIXL runtime plus the OwnerFs reader built on it.
#[derive(Default)]
pub(super) struct Hixl {
    pub(super) startup: HixlStartup,
    runtime: Option<Arc<afs_transport::hixl::HixlRuntimeGroup>>,
    reader: Option<Arc<rpc::peer::owner_hixl::OwnerHixlReader>>,
    metrics: Option<data_plane::hixl::HixlMetrics>,
}

fn startup_snapshot(runtime: &afs_transport::hixl::HixlRuntimeGroup) -> HixlStartup {
    let capabilities = (0..runtime.len())
        .map(|index| {
            runtime
                .lane(index)
                .map(|lane| lane.capabilities().clone())
                .unwrap_or_default()
        })
        .collect();
    let startup = HixlStartup {
        capabilities,
        ..Default::default()
    };
    let lanes = (0..runtime.len())
        .map(|index| {
            serde_json::json!({
                "lane_id": index,
                "capabilities": startup.lane_capabilities(index),
            })
        })
        .collect::<Vec<_>>();
    // The native probe already warns about missing SDK packages, even on failed starts.
    let host_versions_missing = startup
        .capabilities
        .iter()
        .any(|caps| caps.linux_kernel.is_none() || caps.hdk.is_none());
    let lanes = serde_json::Value::Array(lanes);
    if host_versions_missing {
        afs_logging::warn!("ownerfs.hixl_capabilities";
            "reason" => "missing Linux or HDK version; verify the host stack",
            "lanes" => lanes.to_string());
    } else {
        afs_logging::info!("ownerfs.hixl_capabilities"; "lanes" => lanes.to_string());
    }
    startup
}

impl Hixl {
    /// Starts the shared runtime for a configured HIXL candidate. Auto can
    /// skip a local runtime that explicitly reports unsupported.
    pub(super) async fn start(
        &mut self,
        cfg: &Config,
        obs: &crate::runtime::Observability,
        owner_metrics: &rpc::OwnerRpcMetrics,
        timeout: Duration,
    ) -> Result<(), BoxError> {
        {
            let configured = cfg.hixl.enabled(cfg.data_mode, cfg.ownerfs);
            self.startup = HixlStartup::default();
            self.runtime = if configured {
                let options = cfg.hixl.runtime_options_per_device()?;
                let budget = cfg.hixl.group_host_budget();
                match tokio::task::spawn_blocking(move || {
                    afs_transport::hixl::HixlRuntimeGroup::start(options, budget)
                })
                .await?
                {
                    Ok(runtime) => {
                        self.startup = startup_snapshot(&runtime);
                        Some(runtime)
                    }
                    Err(error)
                        if cfg.data_mode == DataMode::Auto
                            && error.kind == afs_transport::hixl::HixlErrorKind::Unsupported =>
                    {
                        self.startup = HixlStartup::fallback(&error);
                        afs_logging::warn!("ownerfs.hixl_startup_fallback";
                            "reason" => "local capability unsupported",
                            "error" => error.to_string());
                        None
                    }
                    Err(error) => return Err(data_plane::hixl::runtime_error(error).into()),
                }
            } else {
                None
            };
            let metrics = if configured {
                let metrics = data_plane::hixl::HixlMetrics::register(&obs.registry)?;
                match &self.runtime {
                    Some(runtime) => metrics.snapshot(&runtime.status()),
                    None => {
                        metrics.observe(data_plane::hixl::Operation::Fallback, Duration::ZERO, true)
                    }
                }
                Some(metrics)
            } else {
                None
            };
            let reader = match &self.runtime {
                Some(runtime) => {
                    let mut reader = rpc::peer::owner_hixl::OwnerHixlReader::new(
                        runtime.clone(),
                        cfg.id.clone(),
                        rpc::peer::owner_hixl::OwnerHixlPolicy {
                            mode: cfg.data_mode,
                            snapshot_reads: cfg.hixl.ownerfs_snapshot_reads,
                            buffered_writes: cfg.hixl.ownerfs_buffered_writes,
                            max_group_bytes: cfg.hixl.ownerfs_read_group_bytes,
                            max_inflight: cfg.hixl.ownerfs_read_group_max_inflight,
                            host_budget_bytes: cfg.hixl.ownerfs_read_group_host_budget_bytes,
                            min_file_bytes: cfg.hixl.ownerfs_min_file_bytes,
                            min_write_bytes: cfg.hixl.ownerfs_min_write_bytes,
                            receive_slots: cfg.hixl.receive_slots,
                            sessions_per_home: cfg.hixl.ownerfs_sessions_per_home,
                            session_idle: Duration::from_millis(cfg.hixl.session_idle_ms),
                            batch_max_file_bytes: if cfg.hixl.ownerfs_batch_read {
                                cfg.hixl
                                    .ownerfs_batch_max_file_bytes
                                    .min(cfg.hixl.window_bytes as u64)
                            } else {
                                0
                            },
                        },
                        timeout,
                    )?
                    .with_owner_metrics(owner_metrics.clone());
                    if let Some(metrics) = &metrics {
                        reader = reader.with_metrics(metrics.clone());
                    }
                    Some(Arc::new(reader))
                }
                _ => None,
            };
            self.reader = reader;
            self.metrics = metrics;
            Ok(())
        }
    }

    pub(super) fn runtime(&self) -> Option<Arc<afs_transport::hixl::HixlRuntimeGroup>> {
        self.runtime.clone()
    }

    pub(super) fn reader(&self) -> Option<Arc<rpc::peer::owner_hixl::OwnerHixlReader>> {
        self.reader.clone()
    }

    pub(super) fn metrics(&self) -> Option<data_plane::hixl::HixlMetrics> {
        self.metrics.clone()
    }

    /// Wait for the native lanes after the Node's services and mounts stop.
    pub(super) async fn shutdown(&mut self) -> Result<(), BoxError> {
        let Some(runtime) = self.runtime.take() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || runtime.shutdown())
            .await?
            .map_err(|error| data_plane::hixl::runtime_error(error).into())
    }
}

/// The OwnerFiles service receives only the authenticated window adapter.
pub(super) fn serve_home(
    cfg: &Config,
    state: &crate::node::Node,
    owner_metrics: &rpc::OwnerRpcMetrics,
    services: &mut crate::runtime::Services,
) -> Result<Option<Arc<rpc::data::owner_hixl::OwnerHixlService>>, BoxError> {
    let (Some(runtime), Some(ownerfs)) = (&state.hixl_runtime, &state.ownerfs) else {
        return Ok(None);
    };
    let mut source =
        rpc::data::owner_hixl::OwnerHixlService::new(runtime.clone(), ownerfs.peer_executor()?)
            .with_owner_metrics(owner_metrics.clone())
            .with_policy(&cfg.hixl.trusted_peers, cfg.hixl.ownerfs_buffered_writes);
    if let Some(metrics) = &state.hixl_metrics {
        source = source.with_metrics(metrics.clone());
    }
    let source = Arc::new(source);
    spawn_expiry(services, source.clone());
    Ok(Some(source))
}

/// Retires expired Home sessions every five seconds until shutdown. A failed
/// tick is logged and retried; it never ends the Node's other services.
fn spawn_expiry(
    services: &mut crate::runtime::Services,
    source: Arc<rpc::data::owner_hixl::OwnerHixlService>,
) {
    const PERIOD: Duration = Duration::from_secs(5);
    let stop = services.stop.subscribe();
    services.spawn(async move {
        let mut tick = tokio::time::interval(PERIOD);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let shutdown = crate::runtime::cancelled(stop);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => return Ok(()),
                _ = tick.tick() => {
                    if let Err(status) = source.expire().await {
                        afs_logging::warn!("ownerfs.hixl_expiry_failed"; "error" => status.message());
                    }
                }
            }
        }
    });
}
