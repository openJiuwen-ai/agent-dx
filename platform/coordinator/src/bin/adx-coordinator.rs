#[path = "../memory_service.rs"]
mod memory_service;

#[cfg(feature = "coordinator-jemalloc")]
#[global_allocator]
static COORDINATOR_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use adx_coordinator::{
    auth::{AuthRpc, Credential},
    lease::CoordinatorLease,
    readiness,
    rpc::CoordinatorRpc,
    standby::Standby,
    storage::{LegacyCheckpointProofs, RedisStore},
    Placement,
};
use adx_core::Error;
use adx_process::{read_config, shutdown};
use adx_protocol::control as pb;
use adx_transport::tls::TlsFiles;
use serde::Deserialize;
#[cfg(test)]
use std::future::Future;
use std::{net::SocketAddr, num::NonZeroUsize, path::PathBuf, time::Duration};
use tokio::sync::{oneshot, watch};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    key_file: PathBuf,
    #[serde(flatten)]
    credential: Credential,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    memory: memory_service::MemorySettings,
    #[serde(default)]
    storage_domains: std::collections::BTreeMap<String, adx_core::volumes::StorageDomain>,
    #[serde(default)]
    checkpoint_reclaimers: Vec<adx_checkpoint_storage::reclaim::ReclaimerConfig>,
    #[serde(default)]
    legacy_checkpoint_proofs: LegacyCheckpointProofs,
    listen: SocketAddr,
    #[serde(default)]
    metrics_listen: Option<SocketAddr>,
    #[serde(default)]
    metrics: adx_coordinator::metrics::EnvironmentMetricsConfig,
    #[serde(default)]
    autoscaling_listen: Option<SocketAddr>,
    #[serde(default)]
    readiness_listen: Option<SocketAddr>,
    /// Address clients use to reach this Coordinator, published through
    /// discovery. An explicit URL passes through unchanged; the literal
    /// `auto` resolves at startup to this process's outbound interface
    /// address (`https://<ip>:<listen port>`). `None` never advertises.
    #[serde(default)]
    advertised_address: Option<String>,
    #[serde(default = "default_heartbeat")]
    heartbeat_timeout_seconds: u64,
    #[serde(default = "default_node_retention")]
    node_retention_seconds: u64,
    #[serde(default = "default_ttl")]
    discovery_ttl_seconds: u64,
    #[serde(default = "default_failed_retention")]
    failed_retention_seconds: u64,
    /// relay-01: consecutive failed liveness probes before an unconfirmed
    /// recovered node (restored, silent past the heartbeat grace) is
    /// declared lost.
    #[serde(default = "default_unconfirmed_probe_failures")]
    unconfirmed_probe_failures: u32,
    /// relay-01: hard cap, in seconds, on retaining the Env ownership of a
    /// recovered node that never confirms itself by registering, measured
    /// from process start.
    #[serde(default = "default_unconfirmed_retention_seconds")]
    unconfirmed_retention_seconds: u64,
    /// Primary lease budget: how long the epoch-taking right survives
    /// without renewal. The primary renews at lease/3; a renewal that
    /// definitively fails stops the primary immediately. Values are
    /// deployment-tuned (D5); 15s aligns with the discovery TTL.
    #[serde(default = "default_lease_seconds")]
    lease_seconds: u64,
    /// Complete standby validation period, measured after each completion.
    #[serde(default = "default_standby_sync_seconds")]
    standby_sync_seconds: u64,
    /// Lightweight header/reachability checks use an independent connection.
    #[serde(default = "default_standby_check_seconds")]
    standby_check_seconds: u64,
    /// Handover drain budget: after SIGTERM stops admitting new work,
    /// in-flight work gets this long to finish before the process exits
    /// and releases the lease. Deployment grace periods must cover it.
    #[serde(default = "default_shutdown_timeout_seconds")]
    shutdown_timeout_seconds: u64,
    /// Authoritative cluster identifier enforced on `/v2/elasticity/*` requests.
    #[serde(default)]
    cluster_id: Option<String>,
    /// Optional causal audit run_id for R11 19-field event stream.
    #[serde(default)]
    causal_run_id: Option<String>,
    /// Node-level emergency memory headroom in basis points (default 1500 = 15%, max 5000).
    #[serde(default = "default_emergency_headroom_bps")]
    emergency_headroom_bps: u32,
    /// Dynamic working-set memory control thresholds and low-usage shrink window.
    #[serde(default)]
    memory_control_policy: adx_coordinator::storage::MemoryControlPolicy,
    /// Retry backoff after a definitive local resume rejection (default 2s).
    #[serde(default = "default_local_resume_retry_backoff_seconds")]
    local_resume_retry_backoff_seconds: u64,
    redis_url: String,
    namespace: String,
    scheduler_shards: usize,
    placement: String,
    rpc_timeout_seconds: u64,
    tls: TlsFiles,
    #[serde(default)]
    unauthenticated_tenant: Option<String>,
    bootstrap_credentials: Vec<Bootstrap>,
}
fn default_node_retention() -> u64 {
    1800
}
fn default_heartbeat() -> u64 {
    30
}
fn default_ttl() -> u64 {
    15
}
fn default_failed_retention() -> u64 {
    600
}
fn default_unconfirmed_probe_failures() -> u32 {
    3
}
fn default_unconfirmed_retention_seconds() -> u64 {
    600
}
fn default_lease_seconds() -> u64 {
    15
}
fn default_standby_sync_seconds() -> u64 {
    adx_coordinator::standby::DEFAULT_FULL_PERIOD.as_secs()
}
fn default_standby_check_seconds() -> u64 {
    adx_coordinator::standby::DEFAULT_CHECK_PERIOD.as_secs()
}
fn default_shutdown_timeout_seconds() -> u64 {
    15
}
fn default_emergency_headroom_bps() -> u32 {
    adx_coordinator::elasticity::DEFAULT_EMERGENCY_HEADROOM_BPS
}
fn default_local_resume_retry_backoff_seconds() -> u64 {
    adx_coordinator::storage::DEFAULT_LOCAL_RESUME_RETRY_BACKOFF_SECONDS
}

/// Resolve a literal `advertised_address: "auto"` to this process's outbound
/// interface address (`https://<ip>:<listen port>`). An explicit address
/// passes through unchanged so deployments that pin a stable endpoint
/// (Service name, load balancer) keep their behavior, and `None` keeps its
/// "do not advertise" meaning — only the literal `auto` is rewritten.
/// A per-Replica address is what a dual-Replica discovery deployment needs:
/// a shared Service address would route client connections to standby
/// Replicas that bind but never serve.
fn resolve_advertised_address(
    advertised: &mut Option<String>,
    listen_port: u16,
) -> Result<(), Box<dyn std::error::Error>> {
    if advertised.as_deref() != Some("auto") {
        return Ok(());
    }
    // A connected UDP socket performs only a routing-table lookup: no packet
    // leaves the process. The target just has to select the default route
    // the advertised traffic would follow; TEST-NET-1 (RFC 5737) is
    // guaranteed never to be a real destination.
    let socket = std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|socket| socket.connect("192.0.2.1:80").map(|_| socket))
        .and_then(|socket| socket.local_addr())
        .map_err(|error| {
            format!(
                "cannot resolve advertised_address 'auto' to an outbound address ({error}); \
                 set an explicit advertised_address"
            )
        })?;
    *advertised = Some(format!("https://{}:{}", socket.ip(), listen_port));
    adx_observability::info!(
        address=%advertised.as_deref().unwrap_or_default(),
        "advertised_address resolved from auto"
    );
    Ok(())
}

/// Supervision helper used by the tests below; the production binary runs
/// the primary role through the lease-driven loop in `run_primary`.
#[cfg(test)]
async fn supervise<S, H, B>(
    server: S,
    shutdown_signal: H,
    background: B,
) -> Result<(), Box<dyn std::error::Error>>
where
    S: Future<Output = Result<(), Box<dyn std::error::Error>>>,
    H: Future<Output = ()>,
    B: Future<Output = Result<(), Box<dyn std::error::Error>>>,
{
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result,
        _ = shutdown_signal => server.await,
        result = background => result,
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const WORKER_THREADS: &str = "ADX_COORDINATOR_WORKER_THREADS";
    let worker_threads = match std::env::var(WORKER_THREADS) {
        Ok(value) => value
            .parse::<NonZeroUsize>()
            .map_err(|error| format!("{WORKER_THREADS} must be a positive integer: {error}"))?
            .get(),
        Err(std::env::VarError::NotPresent) => 12,
        Err(error) => return Err(format!("cannot read {WORKER_THREADS}: {error}").into()),
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let _logging_guard = adx_observability::logging::init("adx-coordinator", false)?;
    let config: Config = read_config()?;
    let memory = memory_service::MemoryService::start(&config.memory)?;
    let observer = memory.observer();
    let outcome = run_configured(config, observer).await;
    let stopped = memory.shutdown().await;
    if let Err(error) = stopped {
        if outcome.is_ok() {
            return Err(error.into());
        }
        adx_observability::warn!(error=?error, "memory maintenance shutdown failed");
    }
    outcome
}
async fn run_configured(
    mut config: Config,
    memory: adx_coordinator::memory::MemoryReclaimer,
) -> Result<(), Box<dyn std::error::Error>> {
    if config
        .unauthenticated_tenant
        .as_ref()
        .is_some_and(|tenant| tenant.is_empty() || tenant != tenant.trim())
    {
        return Err(
            "unauthenticated_tenant must be nonempty without surrounding whitespace".into(),
        );
    }
    resolve_advertised_address(&mut config.advertised_address, config.listen.port())?;
    if config.node_retention_seconds == 0
        || config.heartbeat_timeout_seconds == 0
        || config.discovery_ttl_seconds < 3
        || config.failed_retention_seconds == 0
        || config.unconfirmed_probe_failures == 0
        || config.unconfirmed_retention_seconds <= config.heartbeat_timeout_seconds
        || !(1..=600).contains(&config.lease_seconds)
        || config.standby_sync_seconds == 0
        || config.standby_check_seconds == 0
        || config.shutdown_timeout_seconds == 0
    {
        return Err(
            "positive node/Failed retention, heartbeat timeout, drain budget, standby sync and lease (1..=600s), unconfirmed probe failures with retention beyond the heartbeat timeout, and discovery TTL >= 3 required"
                .into(),
        );
    }
    config.memory_control_policy.validate()?;
    let placement = match config.placement.as_str() {
        "pack" => Placement::Pack,
        "spread" => Placement::Spread,
        _ => return Err("placement must be pack or spread".into()),
    };
    // Validate TLS identities at process start so misconfiguration fails
    // fast in any role; the primary role loads them again when it starts.
    config
        .tls
        .load_rpc(adx_protocol::auth::Principal::Coordinator)?;
    let timeout = Duration::from_secs(config.rpc_timeout_seconds);
    let lease_ttl = Duration::from_secs(config.lease_seconds);
    // Lease operations are bounded well below the lease period, so a
    // single hanging attempt cannot outlive the lease.
    let lease_timeout = timeout.min(lease_ttl / 3);
    if config.rpc_timeout_seconds >= config.lease_seconds {
        adx_observability::warn!(
            "rpc_timeout_seconds ({}s) is not below lease_seconds ({}s); \
             lease operations are bounded by the lease budget instead",
            config.rpc_timeout_seconds,
            config.lease_seconds
        );
    }
    // Readiness serves from process start: probes distinguish "role
    // acquisition or initial synchronization not complete" from a serving
    // replica in any role.
    let readiness = readiness::Readiness::new();
    if let Some(address) = config.readiness_listen {
        let listener = tokio::net::TcpListener::bind(address).await?;
        tokio::spawn(readiness::serve(listener, readiness.clone()));
    }
    // Preparation: bind listeners and connect storage, but never take an
    // epoch — role acquisition comes next. Redis unavailability waits here
    // (with a shutdown escape) rather than crash-looping the process.
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let store = loop {
        match RedisStore::connect(&config.redis_url, &config.namespace, timeout).await {
            Ok(store) => break store,
            Err(Error::Unavailable(message)) => {
                adx_observability::warn!("Coordinator storage unavailable: {message}");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                    _ = shutdown() => return Ok(()),
                }
            }
            Err(error) => return Err(error.into()),
        }
    };
    let lease = CoordinatorLease::new(&config.redis_url, &config.namespace, lease_timeout)?;
    let holder = uuid::Uuid::new_v4().simple().to_string();
    // Role acquisition: whoever holds the lease may take a new epoch. An
    // inconclusive acquisition (Redis unavailable) may have applied
    // server-side, so it is retried — the next attempt either wins or
    // observes the lease this process already holds. Losing the race
    // means running as the standby — read-only, no begin, no advertise —
    // until the lease is absent or expired and this process wins a
    // takeover attempt.
    loop {
        match lease.acquire(&holder, lease_ttl).await {
            Ok(true) => break,
            Ok(false) => {
                adx_observability::info!("Coordinator lease held elsewhere; entering standby");
                let standby = Standby::with_check_period(
                    store.clone(),
                    Duration::from_secs(config.standby_check_seconds),
                );
                match standby
                    .run_until_promotion(
                        &lease,
                        &holder,
                        lease_ttl,
                        Duration::from_secs(config.standby_sync_seconds),
                        &readiness,
                        shutdown(),
                    )
                    .await?
                {
                    true => break,
                    false => {
                        // Leaving standby on shutdown: this process may
                        // still hold the lease from its first acquire (for
                        // example when that reply was lost); a best-effort
                        // release avoids pinning the next takeover for a
                        // full TTL. A non-holder release is a harmless
                        // no-op server-side.
                        if let Err(error) = lease.release(&holder).await {
                            adx_observability::warn!(
                                "Coordinator lease release on standby exit failed; it will expire: {error}"
                            );
                        }
                        return Ok(());
                    }
                }
            }
            Err(Error::Unavailable(message)) => {
                adx_observability::warn!("Coordinator lease acquisition unavailable: {message}");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                    _ = shutdown() => return Ok(()),
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
    adx_observability::info!("Coordinator lease acquired; becoming primary");
    let outcome = run_primary(
        &config,
        config.tls.clone(),
        placement,
        &lease,
        &holder,
        &store,
        listener,
        &readiness,
        memory,
    )
    .await;
    // Whatever ended the primary role — graceful drain, early failure, or
    // a lost lease — return the lease so a standby does not wait out its
    // expiry. A lost lease makes the release fail harmlessly (someone
    // else holds it now).
    if let Err(error) = lease.release(&holder).await {
        adx_observability::warn!("Coordinator lease release failed; it will expire: {error}");
    }
    outcome
}
/// The primary role: begin with a fresh epoch, serve until shutdown or
/// lease loss, and drain gracefully on shutdown. Returns after the role
/// ends; the caller releases the lease.
#[allow(clippy::too_many_arguments)]
async fn run_primary(
    config: &Config,
    tls: TlsFiles,
    placement: Placement,
    lease: &CoordinatorLease,
    holder: &str,
    store: &RedisStore,
    listener: tokio::net::TcpListener,
    readiness: &readiness::Readiness,
    memory: adx_coordinator::memory::MemoryReclaimer,
) -> Result<(), Box<dyn std::error::Error>> {
    let takeover_started = std::time::Instant::now();
    let (server_tls, client_tls, peers) =
        tls.load_rpc(adx_protocol::auth::Principal::Coordinator)?;
    let timeout = Duration::from_secs(config.rpc_timeout_seconds);
    let lease_ttl = Duration::from_secs(config.lease_seconds);
    // The recovery future can spend an entire lease period decoding records.
    // Renew on a worker, not a sibling future polled by that same caller.
    // Dropping the set aborts its task on every early return.
    let mut recovery_renewal = tokio::task::JoinSet::new();
    let supervise_epoch = |epoch| {
        let lease = lease.clone();
        let holder = holder.to_owned();
        async move {
            lease
                .supervise(&holder, epoch, lease_ttl, std::future::pending())
                .await
        }
    };
    recovery_renewal.spawn(supervise_epoch(0));
    let recover = async {
        loop {
            match store
                .begin_leased(config.scheduler_shards, &config.namespace, holder)
                .await
            {
                Err(Error::Unavailable(message)) => {
                    adx_observability::warn!("Coordinator storage recovery unavailable: {message}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                result => return result,
            }
        }
    };
    let session = tokio::select! {
        biased;
        _ = shutdown() => return Ok(()),
        _ = recovery_renewal.join_next() => return Err("Coordinator lease lost during begin".into()),
        result = Box::pin(recover) => result?,
    };
    recovery_renewal.shutdown().await;
    let session = session
        .with_legacy_checkpoint_proofs(config.legacy_checkpoint_proofs.clone())
        .with_emergency_headroom_bps(config.emergency_headroom_bps)
        .with_local_resume_retry_backoff_seconds(config.local_resume_retry_backoff_seconds);
    // Bind the epoch we just took to the lease, and gate the whole primary
    // role on it: anything but a successful renewal means the lease was
    // lost during begin (or another instance owns primaryship) and no
    // management task may start. The release happens in main when this
    // function returns, on every path.
    if !matches!(
        lease.renew(holder, session.epoch(), lease_ttl).await,
        Ok(true)
    ) {
        return Err("Coordinator lease lost during begin; not becoming primary".into());
    }
    recovery_renewal.spawn(supervise_epoch(session.epoch()));
    let mut administrators = Vec::new();
    let mut tenants = Vec::new();
    for credential in &config.bootstrap_credentials {
        let key = std::fs::read_to_string(&credential.key_file)?;
        let entry = (key.trim().to_owned(), credential.credential.clone());
        if entry.1.administrator {
            administrators.push(entry);
        } else {
            tenants.push(entry);
        }
    }
    if config.unauthenticated_tenant.is_none() {
        session.reconcile_administrators(&administrators).await?;
    }
    for (key, credential) in tenants {
        session.bootstrap_credential(&key, &credential).await?;
    }
    let rpc_restore_started = std::time::Instant::now();
    let rpc = CoordinatorRpc::with_node_recovery_limits(
        session.clone(),
        placement,
        peers.clone(),
        client_tls,
        timeout,
        Duration::from_secs(config.heartbeat_timeout_seconds),
        config.unconfirmed_probe_failures,
        Duration::from_secs(config.unconfirmed_retention_seconds),
    )
    .await?;
    adx_observability::info!(
        rpc_restore_us = rpc_restore_started.elapsed().as_micros() as u64,
        "Coordinator RPC authoritative snapshot and indexes restored"
    );
    let auth = AuthRpc::with_draining(session.clone(), peers.clone(), rpc.draining_receiver());
    let routes = adx_coordinator::routes::RoutePublisher::new(session.clone(), peers.clone());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    for reclaimer in &config.checkpoint_reclaimers {
        reclaimers.insert(reclaimer.clone().build()?)?;
    }
    let mut memory_policy = config.memory_control_policy;
    memory_policy.emergency_headroom_bps = config
        .emergency_headroom_bps
        .min(adx_core::MAX_EMERGENCY_HEADROOM_BPS);
    let mut rpc = rpc
        .with_volume_domains(config.storage_domains.clone())?
        .with_reclaimers(reclaimers)
        .with_local_resume_retry_backoff_seconds(config.local_resume_retry_backoff_seconds)
        .with_memory_control_policy(memory_policy)
        .with_emergency_headroom_bps(config.emergency_headroom_bps)
        .await;
    if let Some(cluster_id) = config.cluster_id.clone() {
        rpc = rpc.with_cluster_id(cluster_id);
    }
    let effective_run_id = config
        .causal_run_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("ADX_RUN_ID")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            std::env::var("RUN_ID")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    if let Some(run_id) = effective_run_id {
        rpc = rpc.with_run_id(run_id);
    }
    let metrics_listener = match config.metrics_listen {
        Some(address) => Some(tokio::net::TcpListener::bind(address).await?),
        None => None,
    };
    let metrics_rpc = rpc.clone();
    let metrics_lease = lease.clone();
    let memory_metrics = adx_coordinator::metrics::MemoryMetrics::new(
        memory,
        routes.clone(),
        config.memory.reclaim_interval_seconds,
    );
    let autoscaling_listener = match config.autoscaling_listen {
        Some(address) => Some(tokio::net::TcpListener::bind(address).await?),
        None => None,
    };
    let autoscaling_rpc = rpc.clone();
    let autoscaling = async move {
        if let Some(listener) = autoscaling_listener {
            adx_observability::info!(address=%listener.local_addr()?, "Coordinator autoscaling HTTP listening");
            adx_coordinator::autoscaling::serve(listener, autoscaling_rpc).await?;
        }
        std::future::pending::<std::io::Result<()>>().await
    };
    let metrics = async move {
        if let Some(listener) = metrics_listener {
            adx_coordinator::metrics::serve_configured(
                listener,
                metrics_rpc,
                metrics_lease,
                Some(memory_metrics),
                config.metrics,
            )
            .await?;
        }
        std::future::pending::<std::io::Result<()>>().await
    };
    routes.refresh().await?;
    readiness.recovered();
    adx_observability::info!(
        recovery_us = takeover_started.elapsed().as_micros() as u64,
        "Coordinator authoritative recovery and indexes complete"
    );
    let ttl = Duration::from_secs(config.discovery_ttl_seconds);
    if let Some(address) = &config.advertised_address {
        session.advertise(&config.namespace, address, ttl).await?;
    }
    // Hand over to serving supervision only after a fresh confirmation.
    recovery_renewal.shutdown().await;
    if !matches!(
        lease.renew(holder, session.epoch(), lease_ttl).await,
        Ok(true)
    ) {
        return Err("Coordinator lease lost during recovery; not opening primary service".into());
    }
    readiness.promote();
    adx_observability::info!(
        ready_us = takeover_started.elapsed().as_micros() as u64,
        "Coordinator primary ready"
    );
    // Background tasks stop between iterations on the stop token: an
    // iteration in flight when the token fires still completes (issued
    // node commands are finished), the next one never starts. Dropping
    // the token sender stops them too, so no writer can outlive this
    // function's scope.
    let (stop_tx, stop_rx) = watch::channel(false);
    let maintenance_tick = Duration::from_secs((config.heartbeat_timeout_seconds / 3).max(1));
    let maintenance_retention = Duration::from_secs(config.node_retention_seconds);
    let maintenance_rpc = rpc.clone();
    let mut maintenance_stop = stop_rx.clone();
    let mut maintenance = tokio::spawn(async move {
        let mut tick = tokio::time::interval(maintenance_tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = maintenance_stop.changed() => {
                    if changed.is_err() || *maintenance_stop.borrow() {
                        return;
                    }
                }
                _ = tick.tick() => {}
            }
            let expiry = maintenance_rpc.expire_nodes().await;
            if let Err(error) = &expiry {
                adx_observability::warn!("node health publication unavailable: {error}");
            }
            let retirement = maintenance_rpc
                .collect_retired_nodes(maintenance_retention)
                .await;
            if let Err(error) = &retirement {
                adx_observability::warn!(%error, "offline node retirement deferred");
            }
            if let (Ok(expired), Ok(retired)) = (expiry, retirement) {
                adx_observability::debug!(expired, retired, "node maintenance pass completed");
            }
        }
    });
    let recovery_rpc = rpc.clone();
    let mut recovery_stop = stop_rx.clone();
    let mut recovery = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = recovery_stop.changed() => {
                    if changed.is_err() || *recovery_stop.borrow() {
                        return;
                    }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = recovery_rpc.recover_environments().await {
                adx_observability::warn!("environment recovery incomplete: {error}");
            }
        }
    });
    let preparation_rpc = rpc.clone();
    let mut preparation_stop = stop_rx.clone();
    let mut preparation = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = preparation_stop.changed() => {
                    if changed.is_err() || *preparation_stop.borrow() {
                        return;
                    }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = preparation_rpc.reconcile_snapshot_preparations().await {
                adx_observability::warn!("snapshot preparation reconciliation incomplete: {error}");
            }
        }
    });
    let collection_retention = Duration::from_secs(config.failed_retention_seconds);
    let resume_rpc = rpc.clone();
    let mut resume_stop = stop_rx.clone();
    let mut resume = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = resume_stop.changed() => {
                    if changed.is_err() || *resume_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
                _ = resume_rpc.model_ready() => {}
            }
            if let Err(error) = resume_rpc.resume_pending().await {
                adx_observability::warn!(%error, task = "resume", "maintenance deferred");
            }
        }
    });
    let collection_rpc = rpc.clone();
    let mut collection_stop = stop_rx.clone();
    let mut collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_scan = None;
        loop {
            let periodic = tokio::select! {
                biased;
                changed = collection_stop.changed() => {
                    if changed.is_err() || *collection_stop.borrow() { return; }
                    continue;
                }
                _ = tick.tick() => {
                    let now=tokio::time::Instant::now();
                    if last_scan.is_some_and(|last| now.duration_since(last)<Duration::from_secs(30))
                        && !collection_rpc.artifact_scan_pending() {continue;}
                    last_scan=Some(now);
                    true
                }
                _ = collection_rpc.wait_for_artifact_releases() => false,
            };
            let delay = match collection_rpc.collect_artifact_batch(periodic).await {
                Ok(_) => Duration::from_millis(20),
                Err(error) => {
                    adx_observability::warn!(%error, task = "collection", "maintenance deferred");
                    Duration::from_millis(250)
                }
            };
            // Pace sustained drains even when the backend responds immediately.
            tokio::time::sleep(delay).await;
        }
    });
    let snapshot_collection_rpc = rpc.clone();
    let mut snapshot_collection_stop = stop_rx.clone();
    let mut snapshot_collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = snapshot_collection_stop.changed() => {
                    if changed.is_err() || *snapshot_collection_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = snapshot_collection_rpc.collect_snapshots().await {
                adx_observability::warn!(%error, task = "snapshot_collection", "maintenance deferred");
            }
        }
    });
    let dormant_collection_rpc = rpc.clone();
    let mut dormant_collection_stop = stop_rx.clone();
    let mut dormant_collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = dormant_collection_stop.changed() => {
                    if changed.is_err() || *dormant_collection_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = dormant_collection_rpc.expire_dormant().await {
                adx_observability::warn!(%error, task = "dormant_collection", "maintenance deferred");
            }
        }
    });
    let checkpoint_collection_rpc = rpc.clone();
    let mut checkpoint_collection_stop = stop_rx.clone();
    let mut checkpoint_collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = checkpoint_collection_stop.changed() => {
                    if changed.is_err() || *checkpoint_collection_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = checkpoint_collection_rpc
                .collect_checkpoint_cleanups()
                .await
            {
                adx_observability::warn!(%error, task = "checkpoint_collection", "maintenance deferred");
            }
        }
    });
    let volume_collection_rpc = rpc.clone();
    let mut volume_collection_stop = stop_rx.clone();
    let mut volume_collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = volume_collection_stop.changed() => {
                    if changed.is_err() || *volume_collection_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = volume_collection_rpc
                .collect_retired_volume_references()
                .await
            {
                adx_observability::warn!(%error, task = "volume_collection", "maintenance deferred");
            }
        }
    });
    let failed_collection_rpc = rpc.clone();
    let mut failed_collection_stop = stop_rx.clone();
    let mut failed_collection = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                changed = failed_collection_stop.changed() => {
                    if changed.is_err() || *failed_collection_stop.borrow() { return; }
                }
                _ = tick.tick() => {}
            }
            if let Err(error) = failed_collection_rpc
                .collect_failed(collection_retention)
                .await
            {
                adx_observability::warn!(%error, task = "failed_collection", "maintenance deferred");
            }
        }
    });
    // The route publisher is read-only; stopping it mid-publication is
    // safe, so it is aborted rather than stopped between iterations.
    let mut route_task = tokio::spawn(routes.clone().run(Duration::from_millis(200)));
    // Primaryship supervision: keep renewing the lease — through the whole
    // drain — and end the primary role the moment the lease is lost or
    // factually expired, so no write outlives the lease.
    let epoch = session.epoch();
    let mut renewer = tokio::spawn(supervise_epoch(epoch));
    adx_observability::info!("adx-coordinator listening on {}", listener.local_addr()?);
    let mut builder = tonic::transport::Server::builder();
    if let Some(tls) = server_tls {
        builder = builder.tls_config(tls)?;
    }
    // The server stops accepting when the drain sequence reaches its last
    // step; SIGTERM alone does not stop it, because in-flight requests must
    // keep finishing while the lease is still renewed.
    let (server_release, server_shutdown) = oneshot::channel::<()>();
    let mut server = tokio::spawn(
        builder
            .add_service(
                pb::volume_execution_service_server::VolumeExecutionServiceServer::new(rpc.clone()),
            )
            .add_service(pb::volume_service_server::VolumeServiceServer::new(
                rpc.clone(),
            ))
            .add_service(pb::snapshot_service_server::SnapshotServiceServer::new(
                rpc.clone(),
            ))
            .add_service(
                pb::snapshot_preparation_service_server::SnapshotPreparationServiceServer::new(
                    rpc.clone(),
                ),
            )
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(rpc.clone()))
            .add_service(pb::credential_service_server::CredentialServiceServer::new(
                auth.clone(),
            ))
            .add_service(pb::auth_service_server::AuthServiceServer::new(auth))
            .add_service(
                pb::route_service_server::RouteServiceServer::new(routes.clone())
                    .max_encoding_message_size(64 * 1024 * 1024),
            )
            .add_service(
                pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(
                    routes.clone(),
                )
                .max_encoding_message_size(64 * 1024 * 1024),
            )
            .serve_with_incoming_shutdown(
                adx_transport::rpc::server_tcp_incoming(listener)?,
                async move {
                    let _ = server_shutdown.await;
                },
            ),
    );
    // Poll discovery for exactly the serving lifetime. A stalled node probe
    // or retirement must not consume the TTL. Leaving select (including on
    // drain) drops the future, so no detached publisher can outlive the role.
    let discovery = async {
        let Some(address) = &config.advertised_address else {
            return std::future::pending().await;
        };
        let mut tick = tokio::time::interval(ttl / 3);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await; // Already published before readiness.
        loop {
            tick.tick().await;
            match session.advertise(&config.namespace, address, ttl).await {
                Ok(()) => {}
                Err(Error::Conflict) => return Error::Conflict,
                Err(error) => {
                    adx_observability::warn!("Coordinator discovery renewal unavailable: {error}");
                }
            }
        }
    };
    let outcome: Option<Box<dyn std::error::Error>> = tokio::select! {
        error = discovery => Some(error.into()),
        _ = rpc.track_return_forecasts() => {
            return Err("forecast task terminated".into());
        }
        _ = shutdown() => {
            drain_primary(
                &rpc,
                &routes,
                readiness,
                &stop_tx,
                [
                    ("maintenance", &mut maintenance),
                    ("recovery", &mut recovery),
                    ("preparation", &mut preparation),
                    ("collection", &mut collection),
                    ("resume", &mut resume),
                    ("snapshot_collection", &mut snapshot_collection),
                    ("dormant_collection", &mut dormant_collection),
                    ("checkpoint_collection", &mut checkpoint_collection),
                    ("volume_collection", &mut volume_collection),
                    ("failed_collection", &mut failed_collection),
                ],
                &mut route_task,
                &mut renewer,
                &mut server,
                server_release,
                Duration::from_secs(config.shutdown_timeout_seconds),
            )
            .await;
            None
        }
        result = &mut renewer => Some(match result {
            Ok(Ok(())) => std::io::Error::other("primary lease supervision ended").into(),
            Ok(Err(error)) => error.into(),
            Err(error) => error.into(),
        }),
        result = &mut maintenance => Some(match result {
            Ok(()) => std::io::Error::other("maintenance task ended").into(),
            Err(error) => error.into(),
        }),
        _result = &mut route_task => Some(std::io::Error::other("route task ended").into()),
        result = &mut resume => Some(match result {
            Ok(()) => std::io::Error::other("resume task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut collection => Some(match result {
            Ok(()) => std::io::Error::other("collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut snapshot_collection => Some(match result {
            Ok(()) => std::io::Error::other("snapshot_collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut dormant_collection => Some(match result {
            Ok(()) => std::io::Error::other("dormant_collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut checkpoint_collection => Some(match result {
            Ok(()) => std::io::Error::other("checkpoint_collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut volume_collection => Some(match result {
            Ok(()) => std::io::Error::other("volume_collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut failed_collection => Some(match result {
            Ok(()) => std::io::Error::other("failed_collection task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut recovery => Some(match result {
            Ok(()) => std::io::Error::other("recovery task ended").into(),
            Err(error) => error.into(),
        }),
        result = &mut preparation => Some(match result {
            Ok(()) => std::io::Error::other("preparation task ended").into(),
            Err(error) => error.into(),
        }),
        result = metrics => result.err().map(|error| error.into()),
        result = autoscaling => result.err().map(|error| error.into()),
        result = &mut server => match result {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error.into()),
            Err(error) => Some(error.into()),
        },
    };
    // On a drain path these already finished (abort is a no-op); on any
    // other exit they must not keep writing after the primary role ends.
    renewer.abort();
    maintenance.abort();
    recovery.abort();
    preparation.abort();
    resume.abort();
    collection.abort();
    snapshot_collection.abort();
    dormant_collection.abort();
    checkpoint_collection.abort();
    volume_collection.abort();
    failed_collection.abort();
    route_task.abort();
    server.abort();
    match outcome {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
/// The graceful handover drain, all within one budget measured from the
/// first step: ① stop admitting new mutating work (structured "not
/// accepted", readiness flips to draining), ② stop the background write
/// tasks between iterations, ③ end the long-lived directory
/// subscriptions (no empty route or environment directory is published;
/// clients reconnect to the next primary), ④ stop accepting new
/// connections and let in-flight requests finish, ⑤ the caller releases
/// the lease once this returns — the durable release is what completes
/// the five-step handover by passing ownership to the next primary. The
/// lease keeps being renewed throughout; if it is lost mid-drain the
/// drain aborts immediately — a primary must not keep finishing work
/// with a lost lease.
#[allow(clippy::too_many_arguments)]
async fn drain_primary<const N: usize>(
    rpc: &CoordinatorRpc,
    routes: &adx_coordinator::routes::RoutePublisher,
    readiness: &readiness::Readiness,
    stop: &watch::Sender<bool>,
    background: [(&'static str, &mut tokio::task::JoinHandle<()>); N],
    route_task: &mut tokio::task::JoinHandle<()>,
    renewer: &mut tokio::task::JoinHandle<Result<(), Error>>,
    server: &mut tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    server_release: oneshot::Sender<()>,
    budget: Duration,
) {
    let deadline = tokio::time::Instant::now() + budget;
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
    // ① Stop admitting new mutating work; the readiness probe reports
    // the drain so the orchestrator can replace this process.
    rpc.begin_drain();
    readiness.drain();
    // ② Stop the background write tasks; an iteration already in flight
    // completes (issued node commands finish), no new one starts. The wait
    // for each task competes with the renewer: a lease lost while
    // maintenance or recovery is still finishing ends the drain immediately
    // (as in ④) instead of running to the budget.
    stop.send_replace(true);
    for (name, task) in background {
        tokio::select! {
            _ = &mut *task => {}
            result = &mut *renewer => {
                adx_observability::warn!(
                    "primary lease ended during background drain; stopping immediately: {:?}",
                    result
                );
                task.abort();
                server.abort();
                renewer.abort();
                return;
            }
            _ = tokio::time::sleep(remaining()) => {
                task.abort();
                adx_observability::warn!("primary drain budget exhausted before {name} stopped");
            }
        }
    }
    route_task.abort();
    // ③ End long-lived directory subscriptions; nothing empties the
    // published view, so Ingress keeps forwarding on its cached routes.
    routes.close_subscriptions();
    rpc.close_subscriptions();
    // ④ Stop accepting and let in-flight requests finish within the
    // remaining budget. A renewal loss ends the drain immediately
    // instead of finishing "gracefully" against a lost lease.
    let _ = server_release.send(());
    tokio::select! {
        result = &mut *renewer => {
            adx_observability::warn!(
                "primary lease ended during drain; stopping immediately: {:?}",
                result
            );
            server.abort();
        }
        result = &mut *server => match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                adx_observability::warn!("coordinator server ended during drain: {error}")
            }
            Err(error) => {
                adx_observability::warn!("coordinator server task failed during drain: {error}")
            }
        },
        _ = tokio::time::sleep(remaining()) => {
            adx_observability::warn!("primary drain budget exhausted; cutting in-flight work");
            server.abort();
        }
    }
    renewer.abort();
}

#[cfg(test)]
mod tests {
    use super::{resolve_advertised_address, supervise};
    use std::{
        error::Error,
        net::SocketAddr,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };
    use tokio::sync::{oneshot, Notify};

    #[test]
    fn coordinator_inventory_settings_are_optional_and_strict() {
        let mut example: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../build/config/examples/coordinator.json"
        ))
        .unwrap();
        assert!(example.get("metrics").is_none());
        let config: super::Config = serde_json::from_value(example.clone()).unwrap();
        assert!(!config.metrics.export_environment_labels);
        assert_eq!(config.metrics.environment_labels_max_bytes, 512);
        example["metrics"] = serde_json::json!({"typo": true});
        assert!(serde_json::from_value::<super::Config>(example).is_err());
    }

    #[test]
    fn memory_control_policy_defaults_and_custom_overrides_are_validated() {
        let mut example: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../build/config/examples/coordinator.json"
        ))
        .unwrap();
        // Omitting `memory_control_policy` preserves exact backward-compatible defaults (10s / 5 samples).
        assert!(example.get("memory_control_policy").is_none());
        let default_cfg: super::Config = serde_json::from_value(example.clone()).unwrap();
        default_cfg.memory_control_policy.validate().unwrap();
        assert_eq!(default_cfg.memory_control_policy.low_usage_seconds, 10);
        assert_eq!(default_cfg.memory_control_policy.low_usage_samples, 5);
        assert_eq!(default_cfg.memory_control_policy.grow_per_mille, 650);
        assert_eq!(default_cfg.memory_control_policy.shrink_per_mille, 300);
        assert_eq!(default_cfg.memory_control_policy.target_per_mille, 500);
        assert_eq!(default_cfg.memory_control_policy.high_per_mille, 920);

        // Partial override in coordinator.json applies custom thresholds and defaults omitted fields.
        let mut custom_val = example.clone();
        custom_val["memory_control_policy"] = serde_json::json!({
            "low_usage_seconds": 3,
            "low_usage_samples": 2,
            "shrink_per_mille": 350,
            "target_per_mille": 520,
            "grow_per_mille": 700,
            "high_per_mille": 880
        });
        let custom_cfg: super::Config = serde_json::from_value(custom_val).unwrap();
        custom_cfg.memory_control_policy.validate().unwrap();
        assert_eq!(custom_cfg.memory_control_policy.low_usage_seconds, 3);
        assert_eq!(custom_cfg.memory_control_policy.low_usage_samples, 2);
        assert_eq!(custom_cfg.memory_control_policy.shrink_per_mille, 350);
        assert_eq!(custom_cfg.memory_control_policy.target_per_mille, 520);
        assert_eq!(custom_cfg.memory_control_policy.grow_per_mille, 700);
        assert_eq!(custom_cfg.memory_control_policy.high_per_mille, 880);

        // Invalid ordering or unknown field must be rejected.
        let mut invalid_order = example.clone();
        invalid_order["memory_control_policy"] = serde_json::json!({
            "shrink_per_mille": 600,
            "target_per_mille": 500
        });
        let parsed_invalid: super::Config = serde_json::from_value(invalid_order).unwrap();
        assert!(parsed_invalid.memory_control_policy.validate().is_err());

        example["memory_control_policy"] = serde_json::json!({"unknown_key": 1});
        assert!(serde_json::from_value::<super::Config>(example).is_err());
    }

    #[test]
    fn explicit_advertised_address_passes_through() {
        let mut advertised = Some("https://coordinator:17000".to_string());
        resolve_advertised_address(&mut advertised, 17000).unwrap();
        assert_eq!(advertised.as_deref(), Some("https://coordinator:17000"));
    }

    #[test]
    fn absent_advertised_address_stays_unadvertised() {
        let mut advertised = None;
        resolve_advertised_address(&mut advertised, 17000).unwrap();
        assert!(advertised.is_none());
    }

    #[test]
    fn auto_advertised_address_resolves_to_the_outbound_interface() {
        let mut advertised = Some("auto".to_string());
        resolve_advertised_address(&mut advertised, 17443).unwrap();
        let resolved = advertised.expect("auto resolves to an address");
        let socket: SocketAddr = resolved
            .strip_prefix("https://")
            .expect("auto keeps the https scheme")
            .parse()
            .expect("resolved address parses as a socket address");
        assert_eq!(
            socket.port(),
            17443,
            "auto derives the port from the RPC listener"
        );
        assert_ne!(resolved, "auto", "the literal is replaced");
    }

    #[tokio::test]
    async fn shutdown_stops_background_polling_while_server_drains() {
        let (signal_tx, signal_rx) = oneshot::channel();
        let (server_shutdown_tx, server_shutdown_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let draining = Arc::new(Notify::new());
        let server_draining = draining.clone();
        let server = async move {
            let _ = server_shutdown_rx.await;
            server_draining.notify_one();
            let _ = release_rx.await;
            Ok::<(), Box<dyn Error>>(())
        };
        let ticks = Arc::new(AtomicUsize::new(0));
        let background_ticks = ticks.clone();
        let mut interval = tokio::time::interval(Duration::from_millis(1));
        let background = std::future::poll_fn(move |cx| {
            while interval.poll_tick(cx).is_ready() {
                background_ticks.fetch_add(1, Ordering::SeqCst);
            }
            std::task::Poll::<Result<(), Box<dyn Error>>>::Pending
        });
        let controller = async {
            signal_tx.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), draining.notified())
                .await
                .expect("server did not enter drain");
            let before = ticks.load(Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(
                ticks.load(Ordering::SeqCst),
                before,
                "background polled during drain"
            );
            release_tx.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(
            supervise(
                server,
                async move {
                    let _ = signal_rx.await;
                    let _ = server_shutdown_tx.send(());
                },
                background,
            ),
            controller,
        );
        result.unwrap();
    }
}
