//! HIXL startup and the OwnerFs pieces that share its runtime.
//!
//! One runtime group serves every HIXL lane of the process, and it starts
//! before the first Meta registration so a required mode fails startup before
//! any mount exists. The group is shut down when the Node stops.

use crate::{
    config::{Config, DataMode, HixlConfig},
    node::{HixlStartup, data_plane, rpc},
    runtime::BoxError,
};
use afs_transport::hixl::{
    GroupHostBudget, HixlError, HixlErrorKind, HixlRuntimeGroup, RuntimeOptions,
};
use std::{sync::Arc, time::Duration};

/// The started HIXL runtime plus the OwnerFs reader built on it.
#[derive(Default)]
pub(super) struct Hixl {
    pub(super) startup: HixlStartup,
    runtime: Option<Arc<HixlRuntimeGroup>>,
    reader: Option<Arc<rpc::peer::owner_hixl::OwnerHixlReader>>,
    metrics: Option<data_plane::hixl::HixlMetrics>,
}

fn startup_snapshot(runtime: &HixlRuntimeGroup) -> HixlStartup {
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

/// Errors other than clean lack of support stay on the Result error path.
enum Availability<T> {
    Ready(T),
    NotConfigured,
    Unavailable(HixlError, afs_transport::hixl::StartupFallback),
}

/// The merged configuration has already passed device, budget and TLS validation.
/// Only the administrator's device list can supply lanes to the SDK.
async fn initialize<T, F>(config: &HixlConfig, start: F) -> Result<Availability<T>, BoxError>
where
    T: Send + 'static,
    F: FnOnce(Vec<RuntimeOptions>, GroupHostBudget) -> Result<T, HixlError> + Send + 'static,
{
    if config.devices.is_empty() {
        return Ok(Availability::NotConfigured);
    }
    let options = config.runtime_options_per_device()?;
    let budget = config.group_host_budget();
    match tokio::task::spawn_blocking(move || start(options, budget)).await? {
        Ok(runtime) => Ok(Availability::Ready(runtime)),
        // Group startup reports incomplete rollback as ShutdownIncomplete, not Unsupported.
        Err(error) => match (error.kind, error.startup_fallback) {
            (HixlErrorKind::Unsupported, Some(reason)) => {
                Ok(Availability::Unavailable(error, reason))
            }
            _ => Err(data_plane::hixl::runtime_error(error).into()),
        },
    }
}

impl<T> Availability<T> {
    fn select(self, mode: DataMode) -> Result<(Option<T>, HixlStartup), BoxError> {
        match self {
            Self::Ready(runtime) => Ok((Some(runtime), HixlStartup::default())),
            Self::NotConfigured if mode == DataMode::Auto => Ok((None, HixlStartup::default())),
            Self::NotConfigured => Err(HixlConfig::missing_devices().into()),
            Self::Unavailable(error, reason) if mode == DataMode::Auto => {
                afs_logging::warn!("ownerfs.hixl_startup_fallback";
                    "reason" => reason.reason(),
                    "step" => reason.step(),
                    "cleanup" => reason.cleanup(),
                    "phase" => error.phase.to_string());
                Ok((None, HixlStartup::fallback(&error)))
            }
            Self::Unavailable(error, _) => Err(data_plane::hixl::runtime_error(error).into()),
        }
    }
}

/// Pin only OwnerFs. DFS and node diagnostics still consume the configured mode.
pub(super) fn owner_transport(
    configured: DataMode,
    ready: bool,
    rdma_device: Option<&str>,
) -> (DataMode, Option<&str>) {
    match configured {
        DataMode::Auto if ready => (DataMode::Hixl, None),
        DataMode::Auto | DataMode::Rdma => (configured, rdma_device),
        DataMode::Hixl | DataMode::Grpc => (configured, None),
    }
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
        if !cfg.ownerfs || !matches!(cfg.data_mode, DataMode::Auto | DataMode::Hixl) {
            return Ok(());
        }
        let outcome = initialize(&cfg.hixl, HixlRuntimeGroup::start).await?;
        let configured = !matches!(outcome, Availability::NotConfigured);
        let (runtime, startup) = outcome.select(cfg.data_mode)?;
        self.runtime = runtime;
        self.startup = self
            .runtime
            .as_deref()
            .map(startup_snapshot)
            .unwrap_or(startup);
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
                        mode: DataMode::Hixl,
                        snapshot_reads: cfg.hixl.ownerfs_snapshot_reads,
                        reader_shared_slots: cfg.hixl.reader_shared_slots(),
                        max_group_bytes: cfg.hixl.ownerfs_read_group_bytes,
                        max_inflight: cfg.hixl.read_group_max_inflight(),
                        host_budget_bytes: cfg.hixl.ownerfs_read_group_host_budget_bytes,
                        receive_slots: cfg.hixl.receive_slots,
                        sessions_per_home: cfg.hixl.ownerfs_sessions_per_home,
                        session_idle: rpc::peer::owner_hixl::MAX_SESSION_IDLE,
                        batch_max_file_bytes: afs_transport::hixl::WINDOW_BYTES as u64,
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

    pub(super) fn runtime(&self) -> Option<Arc<HixlRuntimeGroup>> {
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
            .with_trusted_peers(&cfg.hixl.trusted_peers);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HixlDeviceConfig;
    use afs_transport::hixl::HixlPhase;

    fn device_six() -> HixlConfig {
        HixlConfig {
            devices: vec![HixlDeviceConfig {
                device_id: 6,
                engine_id: "127.0.0.1:7926".into(),
                device_listen_port: None,
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn empty_devices_never_start_the_sdk() {
        for mode in [DataMode::Auto, DataMode::Hixl] {
            let result = initialize::<(), _>(&HixlConfig::default(), |_, _| unreachable!())
                .await
                .unwrap();
            assert!(matches!(result, Availability::NotConfigured));
            assert_eq!(result.select(mode).is_err(), mode == DataMode::Hixl);
        }
    }

    #[tokio::test]
    async fn both_modes_reuse_the_single_configured_start() {
        for mode in [DataMode::Auto, DataMode::Hixl] {
            let original = Arc::new(());
            let runtime = original.clone();
            let result = initialize(&device_six(), move |options, _| {
                assert_eq!(options.len(), 1);
                assert_eq!(options[0].device_id, 6);
                Ok(runtime)
            })
            .await
            .unwrap();
            let (selected, _) = result.select(mode).unwrap();
            assert!(Arc::ptr_eq(&original, &selected.unwrap()));
            assert_eq!(
                owner_transport(mode, true, Some("ib0")),
                (DataMode::Hixl, None)
            );
        }
    }

    #[test]
    fn without_hixl_keep_rdma_negotiation_only_for_auto_and_rdma() {
        for mode in [DataMode::Auto, DataMode::Rdma] {
            assert_eq!(
                owner_transport(mode, false, Some("ib0")),
                (mode, Some("ib0"))
            );
            assert_eq!(owner_transport(mode, false, None), (mode, None));
        }
        assert_eq!(
            owner_transport(DataMode::Grpc, false, Some("ib0")),
            (DataMode::Grpc, None)
        );
    }

    #[tokio::test]
    async fn only_classified_clean_unavailability_allows_auto_to_continue() {
        let safe = Some(afs_transport::hixl::StartupFallback::NoVisibleDevice);
        for (kind, startup_fallback) in [
            (HixlErrorKind::Unsupported, safe),
            (HixlErrorKind::Unsupported, None),
            (HixlErrorKind::NativeFailure, None),
            (HixlErrorKind::ShutdownIncomplete, safe),
        ] {
            for mode in [DataMode::Auto, DataMode::Hixl] {
                let result = initialize::<(), _>(&device_six(), move |_, _| {
                    Err(HixlError {
                        phase: HixlPhase::Start,
                        native_status: None,
                        startup_fallback,
                        kind,
                        message: "test startup".into(),
                        read_may_be_in_flight: false,
                    })
                })
                .await
                .and_then(|outcome| outcome.select(mode));
                if kind == HixlErrorKind::Unsupported
                    && startup_fallback.is_some()
                    && mode == DataMode::Auto
                {
                    assert!(result.unwrap().0.is_none());
                } else {
                    assert!(result.is_err());
                }
            }
        }
    }
}
