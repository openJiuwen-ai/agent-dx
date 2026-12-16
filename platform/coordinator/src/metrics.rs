//! Optional local Prometheus endpoint; deploy on a private monitoring interface.
use crate::{
    lease::CoordinatorLease,
    memory::{AllocatorSnapshot, Backend, MemoryReclaimer, ReclaimerStats},
    routes::{PublicationMemorySnapshot, RoutePublisher},
    rpc::{CoordinatorMemorySnapshot, CoordinatorRpc},
};
use bytes::Bytes;
use http_body_util::Full;
use serde::Deserialize;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::net::TcpListener;

/// Coordinator inventory settings. Only the private detail endpoint exports labels.
#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EnvironmentMetricsConfig {
    pub export_environment_labels: bool,
    pub environment_labels_max_bytes: usize,
}

impl Default for EnvironmentMetricsConfig {
    fn default() -> Self {
        Self {
            export_environment_labels: false,
            environment_labels_max_bytes: 512,
        }
    }
}

/// Existing callers retain the endpoint without allocator observations.
pub async fn serve(
    listener: TcpListener,
    coordinator: CoordinatorRpc,
    lease: CoordinatorLease,
) -> std::io::Result<()> {
    serve_configured(listener, coordinator, lease, None, Default::default()).await
}

/// Serve allocator observations with the default inventory settings.
pub async fn serve_with_memory(
    listener: TcpListener,
    coordinator: CoordinatorRpc,
    lease: CoordinatorLease,
    memory: MemoryMetrics,
) -> std::io::Result<()> {
    serve_configured(
        listener,
        coordinator,
        lease,
        Some(memory),
        Default::default(),
    )
    .await
}

/// Serve the inventory independently of ordinary allocator/publication metrics.
pub async fn serve_configured(
    listener: TcpListener,
    coordinator: CoordinatorRpc,
    lease: CoordinatorLease,
    memory: Option<MemoryMetrics>,
    config: EnvironmentMetricsConfig,
) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let coordinator = coordinator.clone();
        let lease = lease.clone();
        let memory = memory.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(
                move |request: hyper::Request<hyper::body::Incoming>| {
                    let coordinator = coordinator.clone();
                    let lease = lease.clone();
                    let memory = memory.clone();
                    async move {
                        if request.method() == hyper::Method::GET
                            && request.uri().path() == "/observability/environments"
                        {
                            let result = coordinator
                                .interruption_details(request.uri().query().unwrap_or(""))
                                .await;
                            let (status, body) = match result {
                                Ok(body) => (200, body.to_string()),
                                Err(adx_core::Error::Invalid(message)) => {
                                    (400, serde_json::json!({"error":message}).to_string())
                                }
                                Err(_) => (
                                    503,
                                    serde_json::json!({"error":"observation snapshot unavailable"})
                                        .to_string(),
                                ),
                            };
                            let mut response = hyper::Response::new(Full::new(Bytes::from(body)));
                            *response.status_mut() = hyper::StatusCode::from_u16(status)
                                .unwrap_or(hyper::StatusCode::INTERNAL_SERVER_ERROR);
                            response.headers_mut().insert(
                                hyper::header::CONTENT_TYPE,
                                hyper::header::HeaderValue::from_static("application/json"),
                            );
                            return Ok::<_, std::convert::Infallible>(response);
                        }
                        let (status, body) = if request.method() != hyper::Method::GET
                            || !matches!(request.uri().path(), "/metrics" | "/metrics/environments")
                        {
                            (404, String::new())
                        } else {
                            let detail = request.uri().path() == "/metrics/environments";
                            let result = if detail {
                                coordinator.environment_metrics_with(config).await
                            } else {
                                coordinator.metrics().await
                            };
                            match result {
                                Ok(mut text) => {
                                    if !detail {
                                        let (renewed_at_ms, epoch) = lease.stamps();
                                        text.push_str(&format!(
                                            "# HELP adx_coordinator_lease_renewed_at_milliseconds Unix milliseconds of this process's last successful lease acquire or renew (0 before the first success; local clock). Alert when time() * 1000 minus this value approaches the lease TTL in milliseconds.
# TYPE adx_coordinator_lease_renewed_at_milliseconds gauge
adx_coordinator_lease_renewed_at_milliseconds {renewed_at_ms}
# HELP adx_coordinator_lease_epoch Management epoch bound to the lease this primary exercises.
# TYPE adx_coordinator_lease_epoch gauge
adx_coordinator_lease_epoch {epoch}
"
                                        ));
                                        text.push_str(&adx_observability::trace::metrics());
                                        text.push_str(&adx_observability::process::metrics());
                                        if let Some(memory) = &memory {
                                            text.push_str(&memory.metrics(&coordinator).await);
                                        }
                                    }
                                    (200, text)
                                }
                                Err(_) => (503, "metrics temporarily unavailable\n".into()),
                            }
                        };
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(status)
                                .header("Content-Type", "text/plain; version=0.0.4")
                                .body(Full::new(Bytes::from(body)))
                                .expect("static metrics response is valid"),
                        )
                    }
                },
            );
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service);
            let _ = tokio::time::timeout(Duration::from_secs(10), connection).await;
        });
    }
}

const MEMORY_OBSERVATION_BUDGET: Duration = Duration::from_millis(250);

/// Fixed-cardinality observations. An allocator/lock timeout does not fail the
/// domain metrics response. Observation failures omit unavailable sample values
/// and increment counters; no record encoding or per-Environment clone is used.
#[derive(Clone)]
pub struct MemoryMetrics {
    inner: Arc<MemoryMetricsInner>,
}
struct MemoryMetricsInner {
    reclaimer: MemoryReclaimer,
    publication: RoutePublisher,
    interval_seconds: u64,
    errors: [AtomicU64; 4],
}
impl MemoryMetrics {
    pub fn new(
        reclaimer: MemoryReclaimer,
        publication: RoutePublisher,
        reclaim_interval_seconds: u64,
    ) -> Self {
        Self {
            inner: Arc::new(MemoryMetricsInner {
                reclaimer,
                publication,
                interval_seconds: reclaim_interval_seconds,
                errors: std::array::from_fn(|_| AtomicU64::new(0)),
            }),
        }
    }
    fn observed<T>(&self, index: usize, value: Option<T>) -> Option<T> {
        if value.is_none() {
            self.inner.errors[index].fetch_add(1, Ordering::Relaxed);
        }
        value
    }
    async fn metrics(&self, coordinator: &CoordinatorRpc) -> String {
        let (allocator, publication, state) = tokio::join!(
            tokio::time::timeout(MEMORY_OBSERVATION_BUDGET, self.inner.reclaimer.snapshot()),
            tokio::time::timeout(
                MEMORY_OBSERVATION_BUDGET,
                self.inner.publication.memory_snapshot()
            ),
            tokio::time::timeout(MEMORY_OBSERVATION_BUDGET, coordinator.memory_snapshot()),
        );
        let allocator = self.observed(0, allocator.ok().and_then(Result::ok));
        let reclaimer = self.observed(1, self.inner.reclaimer.stats().ok());
        let publication = self.observed(2, publication.ok());
        let state = self.observed(3, state.ok());
        if state.as_ref().is_some_and(|state| {
            state.lifecycle_environments.is_none()
                || state.lifecycle_requests.is_none()
                || state.lifecycle_deadlines.is_none()
        }) {
            self.inner.errors[3].fetch_add(1, Ordering::Relaxed);
        }
        let mut text = format_memory_metrics(MemoryObservation {
            backend: self.inner.reclaimer.backend(),
            allocator: allocator.as_ref(),
            reclaimer: reclaimer.as_ref(),
            publication: publication.as_ref(),
            interval_seconds: self.inner.interval_seconds,
            errors: std::array::from_fn(|index| self.inner.errors[index].load(Ordering::Relaxed)),
        });
        text.push_str(&format_state_memory_metrics(
            state.as_ref(),
            self.inner.errors[3].load(Ordering::Relaxed),
        ));
        text
    }
}
struct MemoryObservation<'a> {
    backend: Backend,
    allocator: Option<&'a AllocatorSnapshot>,
    reclaimer: Option<&'a ReclaimerStats>,
    publication: Option<&'a PublicationMemorySnapshot>,
    interval_seconds: u64,
    errors: [u64; 3],
}
fn format_state_memory_metrics(
    observed: Option<&CoordinatorMemorySnapshot>,
    errors: u64,
) -> String {
    let mut text = format!("adx_coordinator_memory_observation_available{{source=\"state\"}} {}\nadx_coordinator_memory_observation_errors_total{{source=\"state\"}} {errors}\n", u8::from(observed.is_some()));
    if let Some(state) = observed {
        for (name, help, value) in [
            ("lifecycle_environments", "Environment records retained by the lifecycle catalog; independently sampled fixed shards.", state.lifecycle_environments),
            ("lifecycle_requests", "Environment keys holding pending create request-ID sets, not total request IDs; independently sampled fixed shards.", state.lifecycle_requests),
            ("lifecycle_deadlines", "Environment keys holding local reservation deadlines; independently sampled fixed shards.", state.lifecycle_deadlines),
            ("specs", "Specs retained for scheduling or durable ownership, not heap bytes.", Some(state.specs)),
            ("failed_environments", "Environment IDs retained for terminal-failure collection scans.", Some(state.failed_environments)),
            ("scheduling_deadlines", "Environment keys with central scheduling deadlines.", Some(state.scheduling_deadlines)),
            ("live_nodes", "LiveNode records, including expired entries awaiting retirement.", Some(state.live_nodes)),
            ("nodes", "Node records in State, including offline registrations.", Some(state.nodes)),
        ] {
            if let Some(value) = value { gauge(&mut text, &format!("adx_coordinator_memory_state_{name}"), help, value); }
        }
        text.push_str("# HELP adx_coordinator_memory_state_catalog_observation_available Fixed-shard catalog count was available; unknown counts are omitted.\n# TYPE adx_coordinator_memory_state_catalog_observation_available gauge\n");
        for (name, value) in [
            ("lifecycle_environments", state.lifecycle_environments),
            ("lifecycle_requests", state.lifecycle_requests),
            ("lifecycle_deadlines", state.lifecycle_deadlines),
        ] {
            text.push_str(&format!("adx_coordinator_memory_state_catalog_observation_available{{catalog=\"{name}\"}} {}\n", u8::from(value.is_some())));
        }
    }
    text
}

fn metric(text: &mut String, name: &str, help: &str, kind: &str, value: impl std::fmt::Display) {
    text.push_str(&format!(
        "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"
    ));
}
fn gauge(text: &mut String, name: &str, help: &str, value: impl std::fmt::Display) {
    metric(text, name, help, "gauge", value);
}
fn format_memory_metrics(observed: MemoryObservation<'_>) -> String {
    let mut text = String::new();
    let backend = match observed.backend {
        Backend::System => "system",
        Backend::Jemalloc => "jemalloc",
    };
    text.push_str(&format!("# HELP adx_coordinator_memory_allocator_info Rust allocator selected by this Coordinator binary.\n# TYPE adx_coordinator_memory_allocator_info gauge\nadx_coordinator_memory_allocator_info{{backend=\"{backend}\"}} 1\n"));
    text.push_str("# HELP adx_coordinator_memory_observation_available Latest scrape obtained this source (unknown measurements are omitted).\n# TYPE adx_coordinator_memory_observation_available gauge\n# HELP adx_coordinator_memory_observation_errors_total Failed or timed-out observations by fixed source.\n# TYPE adx_coordinator_memory_observation_errors_total counter\n");
    for (index, (source, available)) in [
        ("allocator", observed.allocator.is_some()),
        ("reclaimer", observed.reclaimer.is_some()),
        ("publication", observed.publication.is_some()),
    ]
    .into_iter()
    .enumerate()
    {
        text.push_str(&format!("adx_coordinator_memory_observation_available{{source=\"{source}\"}} {}\nadx_coordinator_memory_observation_errors_total{{source=\"{source}\"}} {}\n", u8::from(available), observed.errors[index]));
    }
    gauge(&mut text, "adx_coordinator_memory_reclaim_interval_seconds", "Configured explicit periodic reclamation interval; 0 means periodic reclamation is disabled.", observed.interval_seconds);
    if let Some(snapshot) = observed.allocator {
        for (name, help, value) in [
            (
                "allocated_bytes",
                "Allocator-reported live allocated bytes, not whole-process RSS.",
                snapshot.allocated_bytes,
            ),
            (
                "active_bytes",
                "Allocator-reported active page bytes, not whole-process RSS.",
                snapshot.active_bytes,
            ),
            (
                "resident_bytes",
                "Allocator-reported resident bytes; does not include every process mapping.",
                snapshot.resident_bytes,
            ),
            (
                "epoch",
                "Allocator statistics epoch after refresh.",
                snapshot.epoch,
            ),
            (
                "process_rss_bytes",
                "Observed process resident memory bytes, independent of allocator live bytes.",
                snapshot.process_rss_bytes,
            ),
        ] {
            if let Some(value) = value {
                gauge(
                    &mut text,
                    &format!("adx_coordinator_memory_allocator_{name}"),
                    help,
                    value,
                );
            }
        }
    }
    if let Some(stats) = observed.reclaimer {
        for (name, help, value) in [
            ("attempts_total", "Admitted native reclamation attempts.", stats.attempts),
            ("completed_total", "Native reclamation attempts completed successfully, including trim calls that return no pages.", stats.completed),
            ("failures_total", "Failed native reclamation attempts.", stats.failed),
        ] { metric(&mut text, &format!("adx_coordinator_memory_reclaim_{name}"), help, "counter", value); }
        gauge(
            &mut text,
            "adx_coordinator_memory_reclaim_in_flight",
            "A native reclamation attempt is admitted and has not finished.",
            u8::from(stats.in_flight),
        );
        let outcome = stats
            .last_outcome
            .as_ref()
            .filter(|_| stats.last_error.is_none());
        gauge(&mut text, "adx_coordinator_memory_reclaim_last_outcome_available", "Latest completed attempt has a successful outcome; stale outcomes are not exported after failure.", u8::from(outcome.is_some()));
        gauge(
            &mut text,
            "adx_coordinator_memory_reclaim_last_error",
            "Latest native reclamation attempt reported a structured error.",
            u8::from(stats.last_error.is_some()),
        );
        if let Some(outcome) = outcome {
            gauge(
                &mut text,
                "adx_coordinator_memory_reclaim_last_duration_seconds",
                "Duration of latest successful reclamation attempt, including its observations.",
                outcome.elapsed.as_secs_f64(),
            );
            if let Some(value) = outcome.observed_rss_delta_bytes {
                gauge(&mut text, "adx_coordinator_memory_reclaim_observed_rss_delta_bytes", "Observed after-minus-before process RSS; concurrent work contributes, not exact reclaimed bytes.", value);
            }
        }
    }
    if let Some(publication) = observed.publication {
        for (name, help, value) in [
            ("current_sources", "Current source records referenced by the publication view.", publication.current_sources),
            ("active_environment_subscribers", "Environment directory stream leases, including unpolled streams; excludes Node and Route streams.", publication.active_subscribers),
            ("current_environments", "Current protobuf Environment records in the publication view.", publication.current_environments),
            ("current_routes", "Current route records in the publication view.", publication.current_routes),
            ("environment_history_encoded_bytes", "Cached protocol encoded size; not allocated heap bytes or process RSS.", publication.environment_history.retained_encoded_bytes),
            ("environment_history_frames", "Logical batches retained in shared Environment history.", publication.environment_history.retained_frames),
            ("environment_history_updates", "Upserts and deletions retained in shared Environment history.", publication.environment_history.retained_updates),
            ("environment_history_encoded_bytes_budget", "Shared Environment history encoded-byte budget; one complete logical batch may exceed it.", publication.environment_history.encoded_bytes_budget),
            ("environment_history_frames_budget", "Shared Environment history frame-count budget.", publication.environment_history.frames_budget),
            ("environment_history_updates_budget", "Shared Environment history update-count budget; an oversized singleton may exceed this budget.", publication.environment_history.updates_budget),
            ("environment_frame_encoded_bytes_limit", "Hard protocol encoded size limit for one wire frame, not a logical batch or heap limit.", publication.environment_history.frame_encoded_bytes_limit),
            ("route_broadcast_frames", "Frames retained by shared route broadcast only; excludes subscriber queues and transport buffers.", publication.route_broadcast_frames),
        ] { gauge(&mut text, &format!("adx_coordinator_memory_publication_{name}"), help, value); }
        if let Some(value) = publication.route_broadcast_encoded_bytes {
            gauge(&mut text, "adx_coordinator_memory_publication_route_broadcast_encoded_bytes", "Tracked route broadcast protocol encoded bytes; not allocated heap bytes or process RSS.", value);
        }
    }
    text
}

#[cfg(test)]
mod memory_tests {
    use super::*;
    use crate::{
        memory::{
            AllocatorSnapshot, Backend, MemoryError, ReclaimAction, ReclaimOutcome, ReclaimerStats,
        },
        routes::{DirectoryHistoryMemorySnapshot, PublicationMemorySnapshot},
    };

    fn allocator(backend: Backend) -> AllocatorSnapshot {
        AllocatorSnapshot {
            backend,
            allocated_bytes: None,
            active_bytes: None,
            resident_bytes: None,
            epoch: None,
            process_rss_bytes: None,
        }
    }
    fn publication() -> PublicationMemorySnapshot {
        PublicationMemorySnapshot {
            current_sources: 101,
            active_subscribers: 3,
            current_environments: 99,
            current_routes: 88,
            environment_history: DirectoryHistoryMemorySnapshot {
                retained_encoded_bytes: 12345,
                retained_frames: 2,
                retained_updates: 17,
                encoded_bytes_budget: 32 * 1024 * 1024,
                updates_budget: 8192,
                frames_budget: 4096,
                frame_encoded_bytes_limit: 64 * 1024 * 1024,
            },
            route_broadcast_frames: 3,
            route_broadcast_encoded_bytes: None,
        }
    }
    #[test]
    fn state_counts_use_precise_units_and_omit_unavailable_catalogs() {
        let state = CoordinatorMemorySnapshot {
            lifecycle_environments: Some(0),
            lifecycle_requests: None,
            lifecycle_deadlines: Some(17),
            specs: 3,
            failed_environments: 2,
            scheduling_deadlines: 1,
            live_nodes: 8,
            nodes: 9,
        };
        let text = format_state_memory_metrics(Some(&state), 4);
        for expected in [
            "adx_coordinator_memory_state_lifecycle_environments 0\n",
            "adx_coordinator_memory_state_lifecycle_deadlines 17\n",
            "adx_coordinator_memory_state_specs 3\n",
            "adx_coordinator_memory_state_failed_environments 2\n",
            "adx_coordinator_memory_state_scheduling_deadlines 1\n",
            "adx_coordinator_memory_state_live_nodes 8\n",
            "adx_coordinator_memory_state_nodes 9\n",
            "adx_coordinator_memory_state_catalog_observation_available{catalog=\"lifecycle_requests\"} 0\n",
            "adx_coordinator_memory_observation_errors_total{source=\"state\"} 4\n",
        ] { assert!(text.contains(expected), "missing {expected}"); }
        assert!(!text.contains("adx_coordinator_memory_state_lifecycle_requests "));
        let known_requests = CoordinatorMemorySnapshot {
            lifecycle_requests: Some(2),
            ..state
        };
        let known = format_state_memory_metrics(Some(&known_requests), 4);
        assert!(known.contains("adx_coordinator_memory_state_lifecycle_requests 2\n"));
        assert!(known.contains("not total request IDs"));
        let unknown = format_state_memory_metrics(None, 5);
        assert!(!unknown.contains("adx_coordinator_memory_state_specs"));
        assert!(
            unknown.contains("adx_coordinator_memory_observation_available{source=\"state\"} 0\n")
        );
    }

    #[test]
    fn unknown_allocator_and_broadcast_bytes_are_omitted_instead_of_zero() {
        let allocator = allocator(Backend::System);
        let publication = publication();
        let text = format_memory_metrics(MemoryObservation {
            backend: Backend::System,
            allocator: Some(&allocator),
            reclaimer: None,
            publication: Some(&publication),
            interval_seconds: 0,
            errors: [0, 1, 0],
        });
        assert!(!text.contains("adx_coordinator_memory_allocator_allocated_bytes"));
        assert!(!text.contains("adx_coordinator_memory_allocator_active_bytes"));
        assert!(!text.contains("adx_coordinator_memory_allocator_resident_bytes"));
        assert!(!text.contains("adx_coordinator_memory_publication_route_broadcast_encoded_bytes"));
        assert!(text.contains("adx_coordinator_memory_allocator_info{backend=\"system\"} 1\n"));
        assert!(
            text.contains("adx_coordinator_memory_observation_available{source=\"reclaimer\"} 0\n")
        );
    }
    #[test]
    fn failed_latest_reclaim_does_not_export_stale_success_observations() {
        let snapshot = allocator(Backend::System);
        let stats = ReclaimerStats {
            attempts: 2,
            completed: 1,
            failed: 1,
            in_flight: false,
            last_outcome: Some(ReclaimOutcome {
                backend: Backend::System,
                action: ReclaimAction::SystemTrim {
                    returned_pages: false,
                },
                before: snapshot.clone(),
                after: snapshot,
                elapsed: Duration::from_secs(7),
                observed_rss_delta_bytes: Some(-99),
            }),
            last_error: Some(MemoryError::BlockingTaskFailed),
        };
        let text = format_memory_metrics(MemoryObservation {
            backend: Backend::System,
            allocator: None,
            reclaimer: Some(&stats),
            publication: None,
            interval_seconds: 60,
            errors: [1, 0, 1],
        });
        assert!(!text.contains("adx_coordinator_memory_reclaim_last_duration_seconds"));
        assert!(!text.contains("adx_coordinator_memory_reclaim_observed_rss_delta_bytes"));
        assert!(text.contains("adx_coordinator_memory_reclaim_last_outcome_available 0\n"));
        assert!(text.contains("adx_coordinator_memory_reclaim_failures_total 1\n"));
    }
    #[test]
    fn native_bytes_epoch_and_owner_counts_keep_their_units_and_fixed_labels() {
        let mut allocator = allocator(Backend::Jemalloc);
        allocator.allocated_bytes = Some(123);
        allocator.active_bytes = Some(4096);
        allocator.resident_bytes = Some(8192);
        allocator.epoch = Some(44);
        let publication = publication();
        let stats = ReclaimerStats::default();
        let text = format_memory_metrics(MemoryObservation {
            backend: Backend::Jemalloc,
            allocator: Some(&allocator),
            reclaimer: Some(&stats),
            publication: Some(&publication),
            interval_seconds: 60,
            errors: [0, 0, 0],
        });
        for expected in ["adx_coordinator_memory_allocator_info{backend=\"jemalloc\"} 1\n",
            "adx_coordinator_memory_allocator_allocated_bytes 123\n","adx_coordinator_memory_allocator_epoch 44\n",
            "adx_coordinator_memory_publication_current_sources 101\n","adx_coordinator_memory_publication_active_environment_subscribers 3\n","adx_coordinator_memory_publication_current_environments 99\n",
            "adx_coordinator_memory_publication_environment_history_encoded_bytes 12345\n",
            "adx_coordinator_memory_publication_environment_history_encoded_bytes_budget 33554432\n",
            "adx_coordinator_memory_publication_environment_frame_encoded_bytes_limit 67108864\n",
            "adx_coordinator_memory_publication_route_broadcast_frames 3\n"] {assert!(text.contains(expected),"missing {expected}");}
        assert!(text.contains("not allocated heap bytes or process RSS"));
        assert!(!text.contains("environment_id="));
        assert!(!text.contains("profile_path="));
    }
    #[test]
    fn memory_unavailability_can_append_to_domain_metrics_without_erasing_them() {
        let mut text = "adx_domain_counter_total 9\n".to_owned();
        text.push_str(&format_memory_metrics(MemoryObservation {
            backend: Backend::System,
            allocator: None,
            reclaimer: None,
            publication: None,
            interval_seconds: 0,
            errors: [5, 3, 1],
        }));
        assert!(text.starts_with("adx_domain_counter_total 9\n"));
        assert!(
            text.contains("adx_coordinator_memory_observation_available{source=\"allocator\"} 0\n")
        );
        assert!(text
            .contains("adx_coordinator_memory_observation_errors_total{source=\"allocator\"} 5\n"));
        assert!(!text.contains("adx_coordinator_memory_reclaim_attempts_total"));
    }
}
