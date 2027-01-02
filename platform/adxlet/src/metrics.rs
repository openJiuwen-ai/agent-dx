//! Sampled backend usage, exposed by the node for the deployment's collector.
use crate::Adxlet;
pub mod scaling;
use adx_core::{EnvironmentRecord, EnvironmentState};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Instant,
};

#[derive(Debug, Clone, Copy, Default)]
pub struct RuntimeUsage {
    pub cpu_usage_ns: u64,
    pub memory_usage_bytes: u64,
    pub memory_limit_bytes: u64,
}
#[derive(Clone)]
struct Sample {
    runtime: String,
    generation: u64,
    runtime_class: &'static str,
    usage: RuntimeUsage,
    sampled: Instant,
}
#[derive(Clone)]
pub(crate) struct Registration {
    environment: String,
    owner: Arc<()>,
}
#[derive(PartialEq, Eq)]
struct Execution {
    runtime: String,
    generation: u64,
    runtime_class: &'static str,
}
struct Registered {
    owner: Arc<()>,
    execution: Option<Execution>,
}
#[derive(Default)]
struct Samples {
    inventory: u64,
    resets: BTreeMap<&'static str, u64>,
    operations: BTreeMap<(&'static str, &'static str, &'static str), u64>,
    registrations: BTreeMap<String, Registered>,
    samples: BTreeMap<String, Sample>,
    // Lifetime CPU totals survive removal of an Environment and runtime resets.
    cpu_ns: BTreeMap<&'static str, u128>,
    // Pressure-pause evaluations denied at the claim stage or exempted by
    // window age, by bounded reason.
    skips: BTreeMap<&'static str, u64>,
}

/// Bounded label values for pressure-pause skip reasons. Only finite
/// enumerations may become labels.
pub mod pressure_skip_reason {
    /// The per-window budget was exhausted when the claim arrived.
    pub const BUDGET_EXHAUSTED: &str = "budget_exhausted";
    /// The in-flight cap was exhausted when the claim arrived.
    pub const IN_FLIGHT_EXHAUSTED: &str = "in_flight_exhausted";
    /// The environment was eligible but its idle window was younger than
    /// the configured minimum.
    pub const WINDOW_TOO_YOUNG: &str = "window_too_young";
}
#[derive(Default)]
pub(crate) struct Metrics(
    Mutex<Samples>,
    std::sync::OnceLock<Mutex<Option<adx_protocol::control::NodeResourceUsage>>>,
);
pub(crate) struct OperationAttempt<'a> {
    metrics: &'a Metrics,
    operation: &'static str,
    intent: &'static str,
    outcome: &'static str,
}
impl OperationAttempt<'_> {
    pub fn finish<T>(&mut self, result: &adx_core::Result<T>) {
        self.outcome = match result {
            Ok(_) => "success",
            Err(adx_core::Error::Unavailable(_) | adx_core::Error::ResponseTimeout(_)) => "unknown",
            Err(_) => "failure",
        };
    }
}
impl Drop for OperationAttempt<'_> {
    fn drop(&mut self) {
        *self
            .metrics
            .lock()
            .operations
            .entry((self.operation, self.intent, self.outcome))
            .or_default() += 1;
    }
}
impl Metrics {
    pub fn operation_attempt(
        &self,
        operation: &'static str,
        intent: adx_core::observation::OperationIntent,
    ) -> OperationAttempt<'_> {
        OperationAttempt {
            metrics: self,
            operation,
            intent: intent.as_str(),
            outcome: "cancelled",
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Samples> {
        // This cache contains only rebuildable telemetry.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Counts one pressure-pause evaluation that reached the claim stage and
    /// was denied, or was exempted by the idle-window age rule.
    pub fn pressure_skip(&self, reason: &'static str) {
        *self.lock().skips.entry(reason).or_default() += 1;
    }
    pub fn register(&self, environment: &str) -> Registration {
        let registration = Registration {
            environment: environment.into(),
            owner: Arc::new(()),
        };
        let mut samples = self.lock();
        samples.inventory += 1;
        samples.registrations.insert(
            environment.into(),
            Registered {
                owner: registration.owner.clone(),
                execution: None,
            },
        );
        registration
    }
    /// Eligibility and sample writes share this short, in-memory critical section.
    /// Old controllers cannot modify a replacement controller's registration.
    pub fn observe(&self, registration: &Registration, record: Option<&EnvironmentRecord>) {
        let mut samples = self.lock();
        let Some(current) = samples
            .registrations
            .get_mut(&registration.environment)
            .filter(|current| Arc::ptr_eq(&current.owner, &registration.owner))
        else {
            return;
        };
        let next = record
            .filter(|record| {
                record.state == EnvironmentState::Running
                    && record.spec.id == registration.environment
            })
            .map(|record| Execution {
                runtime: record.runtime.id.clone(),
                generation: record.assignment.generation,
                runtime_class: match record.spec.runtime_class.as_str() {
                    "runsc" => "runsc",
                    "firecracker" => "firecracker",
                    "runc" => "runc",
                    _ => "other",
                },
            });
        if current.execution != next {
            current.execution = next;
            samples.inventory += 1;
        }
    }
    pub fn record(
        &self,
        registration: &Registration,
        runtime: &str,
        generation: u64,
        usage: RuntimeUsage,
    ) -> bool {
        let mut samples = self.lock();
        let Some(execution) = samples
            .registrations
            .get(&registration.environment)
            .filter(|current| Arc::ptr_eq(&current.owner, &registration.owner))
            .and_then(|current| current.execution.as_ref())
            .filter(|execution| execution.runtime == runtime && execution.generation == generation)
        else {
            return false;
        };
        let runtime_class = execution.runtime_class;
        let environment = &registration.environment;
        let previous = samples
            .samples
            .get(environment)
            .filter(|sample| {
                sample.runtime == runtime
                    && sample.generation == generation
                    && sample.runtime_class == runtime_class
            })
            .map_or(0, |sample| sample.usage.cpu_usage_ns);
        if usage.cpu_usage_ns < previous {
            *samples.resets.entry(runtime_class).or_default() += 1;
        }
        let delta = usage
            .cpu_usage_ns
            .checked_sub(previous)
            .unwrap_or(usage.cpu_usage_ns);
        *samples.cpu_ns.entry(runtime_class).or_default() += u128::from(delta);
        samples.samples.insert(
            environment.into(),
            Sample {
                runtime: runtime.into(),
                generation,
                runtime_class,
                usage,
                sampled: Instant::now(),
            },
        );
        true
    }
    pub fn remove(&self, registration: &Registration) {
        let mut samples = self.lock();
        if let Some(current) = samples
            .registrations
            .get_mut(&registration.environment)
            .filter(|current| Arc::ptr_eq(&current.owner, &registration.owner))
        {
            if current.execution.take().is_some() {
                samples.inventory += 1;
            }
            samples.samples.remove(&registration.environment);
        }
    }
    pub fn unregister(&self, registration: &Registration) {
        let mut samples = self.lock();
        if samples
            .registrations
            .get(&registration.environment)
            .is_some_and(|current| Arc::ptr_eq(&current.owner, &registration.owner))
        {
            samples.inventory += 1;
            samples.registrations.remove(&registration.environment);
            samples.samples.remove(&registration.environment);
        }
    }
    fn render(&self, detail: bool) -> String {
        let escape = |s: &str| {
            s.replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n")
        };
        // Copy eligible samples before formatting; exporters never hold the
        // registry lock while building a potentially large text response.
        let (samples, mut cpu_ns, expected, mut operations, mut skips) = {
            let samples = self.lock();
            let current: BTreeMap<_, _> = samples
                .samples
                .iter()
                .filter(|(id, sample)| {
                    samples
                        .registrations
                        .get(*id)
                        .and_then(|current| current.execution.as_ref())
                        .is_some_and(|execution| {
                            execution.runtime == sample.runtime
                                && execution.generation == sample.generation
                        })
                })
                .map(|(id, sample)| (id.clone(), sample.clone()))
                .collect();
            let mut expected = BTreeMap::<&str, u64>::new();
            for execution in samples
                .registrations
                .values()
                .filter_map(|r| r.execution.as_ref())
            {
                *expected.entry(execution.runtime_class).or_default() += 1;
            }
            (
                current,
                samples.cpu_ns.clone(),
                expected,
                samples.operations.clone(),
                samples.skips.clone(),
            )
        };
        let mut output = String::new();
        if detail {
            for (id, sample) in &samples {
                let labels = format!(
                    "environment_id=\"{}\",runtime_id=\"{}\"",
                    escape(id),
                    escape(&sample.runtime)
                );
                for (name, value) in [
                    (
                        "adx_environment_cpu_usage_seconds_total",
                        sample.usage.cpu_usage_ns as f64 / 1e9,
                    ),
                    (
                        "adx_environment_memory_usage_bytes",
                        sample.usage.memory_usage_bytes as f64,
                    ),
                    (
                        "adx_environment_memory_limit_bytes",
                        sample.usage.memory_limit_bytes as f64,
                    ),
                    (
                        "adx_environment_stats_age_seconds",
                        sample.sampled.elapsed().as_secs_f64(),
                    ),
                ] {
                    output.push_str(&format!("{name}{{{labels}}} {value}\n"));
                }
            }
        } else {
            output.push_str("# TYPE adx_node_environment_cpu_usage_seconds_total counter\n");
            let cpu_available: std::collections::BTreeSet<_> = cpu_ns.keys().copied().collect();
            for class in expected.keys() {
                cpu_ns.entry(class).or_default();
            }
            for (class, cpu) in &cpu_ns {
                let mut memory = 0u128;
                let mut limit = 0u128;
                let mut fresh = 0u64;
                let mut stale = 0u64;
                for sample in samples
                    .values()
                    .filter(|sample| sample.runtime_class == *class)
                {
                    if sample.sampled.elapsed().as_secs_f64() > 45.0 {
                        stale += 1;
                    } else {
                        fresh += 1;
                        memory += u128::from(sample.usage.memory_usage_bytes);
                        limit += u128::from(sample.usage.memory_limit_bytes);
                    }
                }
                if cpu_available.contains(class) {
                    output.push_str(&format!("adx_node_environment_cpu_usage_seconds_total{{runtime_class=\"{class}\"}} {}\n", *cpu as f64 / 1e9));
                }
                for (name, value) in [
                    (
                        "missing_samples",
                        u128::from(
                            expected
                                .get(class)
                                .copied()
                                .unwrap_or(0)
                                .saturating_sub(fresh + stale),
                        ),
                    ),
                    ("samples", u128::from(fresh)),
                    ("stale_samples", u128::from(stale)),
                ] {
                    output.push_str(&format!(
                        "adx_node_environment_{name}{{runtime_class=\"{class}\"}} {value}\n"
                    ));
                }
                let complete = fresh == expected.get(class).copied().unwrap_or(0) && stale == 0;
                output.push_str(&format!("adx_node_environment_resource_sample_available{{runtime_class=\"{class}\"}} {}\n",u8::from(complete)));
                if complete {
                    output.push_str(&format!("adx_node_environment_memory_usage_bytes{{runtime_class=\"{class}\"}} {memory}\nadx_node_environment_memory_limit_bytes{{runtime_class=\"{class}\"}} {limit}\n"));
                }
            }
        }
        if !detail {
            // Only supported operation/intent pairs have startup baselines.
            // Reload is user-only; pause can be user/idle/pressure; deletion
            // also has policy.
            for (operation, intents) in [
                ("reload", &["user"][..]),
                ("pause", &["user", "idle", "pressure"][..]),
                ("delete", &["user", "idle", "policy"][..]),
            ] {
                for intent in intents {
                    for outcome in ["success", "failure", "unknown", "cancelled"] {
                        operations.entry((operation, intent, outcome)).or_default();
                    }
                }
            }
            output.push_str("# TYPE adx_environment_lifecycle_operations_total counter\n");
            for ((operation, intent, outcome), count) in operations {
                output.push_str(&format!("adx_environment_lifecycle_operations_total{{operation=\"{operation}\",intent=\"{intent}\",outcome=\"{outcome}\"}} {count}\n"));
            }
            // Skip reasons are a finite enumeration with startup baselines.
            for reason in [
                pressure_skip_reason::BUDGET_EXHAUSTED,
                pressure_skip_reason::IN_FLIGHT_EXHAUSTED,
                pressure_skip_reason::WINDOW_TOO_YOUNG,
            ] {
                skips.entry(reason).or_default();
            }
            output.push_str("# TYPE adx_node_pressure_pause_skipped_total counter\n");
            for (reason, count) in &skips {
                output.push_str(&format!(
                    "adx_node_pressure_pause_skipped_total{{reason=\"{reason}\"}} {count}\n"
                ));
            }
        }
        output
    }
}
impl Adxlet {
    /// Opt-in short-retention resource samples, separate from the node summary.
    pub fn environment_metrics(&self) -> String {
        self.services.metrics.render(true)
    }
    pub fn metrics(&self) -> String {
        self.prune_retired_environments();
        let mut output = self.services.metrics.render(false);
        if let Some(control) = &self.services.runtime_control {
            output.push_str(&format!(
                "adxlet_runtime_control_auth_mode{{mode=\"{}\"}} 1\n",
                control.auth_mode().as_str()
            ));
        }
        output.push_str(&adx_observability::trace::metrics());
        output.push_str(&adx_observability::process::metrics());
        let managed_environments = u64::try_from(
            self.environments
                .lock()
                .expect("shared state lock poisoned")
                .len(),
        )
        .unwrap_or(u64::MAX);
        let retired_environments = u64::try_from(
            self.retired_environments
                .lock()
                .expect("shared state lock poisoned")
                .len(),
        )
        .unwrap_or(u64::MAX);
        let online = self.node_allocation_blocker().is_none() && !self.is_draining();
        let admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        // Pressure can close scheduling without making a healthy Pod unready.
        // Check every blocker: pressure may coexist with maintenance or a fault.
        let (accepting, pressure_only) = {
            use adx_protocol::control::NodeAdmissionBlocker as Blocker;
            let mut blockers = admission.allocation_blockers().peekable();
            let accepting = online && blockers.peek().is_none();
            let pressure_only = online
                && !accepting
                && blockers.all(|b| {
                    matches!(
                        b,
                        Blocker::MemoryPressure | Blocker::DiskPressure | Blocker::PressureRecovery
                    )
                });
            (accepting, pressure_only)
        };
        let mut ready = accepting;
        let fresh = admission
            .valid_until
            .is_some_and(|until| tokio::time::Instant::now() < until);
        let devices_fresh = admission
            .devices_valid_until
            .is_some_and(|until| tokio::time::Instant::now() < until);
        let mut text = adx_observability::metrics::Text::default();
        text.gauge("adx_node_accepting_allocations", &[], u64::from(accepting));
        text.gauge("adx_node_resource_observation_fresh", &[], u64::from(fresh));
        text.gauge(
            "adx_node_device_observation_fresh",
            &[],
            u64::from(devices_fresh),
        );
        text.gauge("adx_node_managed_environments", &[], managed_environments);
        text.gauge(
            "adx_node_retired_environment_tombstones",
            &[],
            retired_environments,
        );
        adx_observability::metrics::resources(
            &mut text,
            "adx_node",
            &[],
            &admission.ledger,
            &admission.devices,
            accepting,
            devices_fresh,
        );
        drop(admission);
        self.reconciliation_counters.render(&mut text);
        if self
            .pressure_configured
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // The gauge family exists exactly when pressure sampling is
            // configured; an unconfigured node omits the whole group, while a
            // configured node whose sampling keeps failing stays visible
            // through the never-observed stamp and the growing failure count.
            let snapshot = self
                .services
                .pressure
                .read()
                .expect("pressure board lock poisoned");
            let board = snapshot.state.clone();
            let disks = snapshot.disks.clone();
            let host = snapshot.host_memory_percent;
            let sandbox = snapshot.sandbox_memory;
            drop(snapshot);
            // PressureRecovery also covers missing or incomplete disk rounds.
            ready |= pressure_only
                && board.observed_at_unix_seconds != 0
                && board.consecutive_failures == 0;
            if let Some(percent) = host {
                text.gauge(
                    "adx_node_host_memory_pressure_percent",
                    &[],
                    u64::from(percent),
                );
            }
            if let Some(gauge) = sandbox {
                let fresh = gauge.fresh();
                if let Some(sample) = fresh {
                    for (event, value) in
                        [("max", sample.max_events), ("oom_kill", sample.oom_kills)]
                    {
                        if let Some(count) = value {
                            text.counter(
                                "adx_node_sandbox_memory_events_total",
                                "Cumulative memory.events counts from the sandbox cgroup subtree.",
                                &[("event", event.to_owned())],
                                count,
                            );
                        }
                    }
                }
                let usage = fresh.and_then(|sample| sample.usage);
                text.gauge(
                    "adx_node_sandbox_memory_sample_available",
                    &[],
                    u64::from(usage.is_some()),
                );
                if let Some(sample) = usage {
                    for (name, bytes) in [
                        ("adx_node_sandbox_memory_pressure_percent", sample.estimated),
                        ("adx_node_sandbox_memory_usage_percent", sample.current),
                        (
                            "adx_node_sandbox_memory_working_set_percent",
                            sample.working_set,
                        ),
                    ] {
                        let percent = bytes as f64 * 100.0 / sample.limit as f64;
                        output.push_str(&format!("# TYPE {name} gauge\n{name} {percent}\n"));
                    }
                }
            }
            for (index, disk) in disks.iter().enumerate() {
                let labels = [("disk", index.to_string())];
                text.gauge(
                    "adx_node_disk_sample_success",
                    &labels,
                    u64::from(disk.success),
                );
                if let Some((percent, available)) = disk.last {
                    text.gauge("adx_node_disk_usage_percent", &labels, u64::from(percent));
                    text.gauge("adx_node_disk_available_bytes", &labels, available);
                }
            }
            for (resource, pressure) in [("memory", &board.memory), ("disk", &board.disk)] {
                if !pressure.enabled || (!disks.is_empty() && board.observed_at_unix_seconds == 0) {
                    continue;
                }
                text.gauge(
                    "adx_node_pressure_level",
                    &[("resource", resource.into())],
                    u64::from(pressure.level == crate::resources::PressureLevel::High),
                );
                text.gauge(
                    "adx_node_pressure_percent",
                    &[("resource", resource.into())],
                    u64::from(pressure.percent),
                );
                text.gauge(
                    "adx_node_pressure_last_transition_unix_seconds",
                    &[("resource", resource.into())],
                    pressure.last_transition_unix_seconds,
                );
            }
            text.gauge(
                "adx_node_pressure_observed_at_unix_seconds",
                &[],
                board.observed_at_unix_seconds,
            );
            text.gauge(
                "adx_node_pressure_consecutive_failures",
                &[],
                u64::from(board.consecutive_failures),
            );
        }
        text.gauge(
            "adx_node_ready",
            &[],
            u64::from(ready && fresh && devices_fresh),
        );
        output.push_str(&text.finish());
        output
    }
}
pub async fn serve(manager: Arc<Adxlet>, bind: std::net::SocketAddr) -> std::io::Result<()> {
    use bytes::Bytes;
    use http_body_util::Full;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let manager = manager.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(
                move |request: hyper::Request<hyper::body::Incoming>| {
                    let valid = request.method() == hyper::Method::GET
                        && matches!(request.uri().path(), "/metrics" | "/metrics/environments");
                    let detail = request.uri().path() == "/metrics/environments";
                    let response = hyper::Response::builder()
                        .status(if valid { 200 } else { 404 })
                        .header("Content-Type", "text/plain; version=0.0.4")
                        .body(Full::new(Bytes::from(if valid {
                            if detail {
                                manager.environment_metrics()
                            } else {
                                manager.metrics()
                            }
                        } else {
                            String::new()
                        })))
                        .expect("static metrics response is valid");
                    async move { Ok::<_, std::convert::Infallible>(response) }
                },
            );
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(10), connection).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_counters_have_zero_baselines_before_the_first_event() {
        let metrics = Metrics::default();
        let series = "adx_environment_lifecycle_operations_total{operation=\"pause\",intent=\"idle\",outcome=\"success\"}";
        let before = metrics.render(false);
        assert!(before.contains(&format!("{series} 0\n")), "{before}");
        {
            let mut attempt =
                metrics.operation_attempt("pause", adx_core::observation::OperationIntent::Idle);
            attempt.finish(&Ok(()));
        }
        let after = metrics.render(false);
        assert!(after.contains(&format!("{series} 1\n")));
        assert_eq!(before.lines().count(), after.lines().count());
        if let Some(directory) = std::env::var_os("ADX_TEST_METRIC_SAMPLES") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("adxlet-before.prom"), &before).unwrap();
            std::fs::write(directory.join("adxlet-after.prom"), &after).unwrap();
        }
        assert!(!before.contains("operation=\"reload\",intent=\"idle\""));
        assert!(!metrics.render(true).contains("lifecycle_operations_total"));
    }

    #[test]
    fn pressure_pause_intents_and_skips_have_zero_baselines() {
        let metrics = Metrics::default();
        let before = metrics.render(false);
        // The pressure intent of pause is a supported pair: every outcome
        // exists before the first event.
        for outcome in ["success", "failure", "unknown", "cancelled"] {
            let series = format!(
                "adx_environment_lifecycle_operations_total{{operation=\"pause\",intent=\"pressure\",outcome=\"{outcome}\"}}"
            );
            assert!(before.contains(&format!("{series} 0\n")), "{before}");
        }
        // Skip reasons are a bounded enumeration with startup baselines.
        for reason in [
            pressure_skip_reason::BUDGET_EXHAUSTED,
            pressure_skip_reason::IN_FLIGHT_EXHAUSTED,
            pressure_skip_reason::WINDOW_TOO_YOUNG,
        ] {
            let series = format!("adx_node_pressure_pause_skipped_total{{reason=\"{reason}\"}}");
            assert!(before.contains(&format!("{series} 0\n")), "{before}");
        }
        metrics.pressure_skip(pressure_skip_reason::BUDGET_EXHAUSTED);
        let after = metrics.render(false);
        assert!(
            after
                .contains("adx_node_pressure_pause_skipped_total{reason=\"budget_exhausted\"} 1\n"),
            "{after}"
        );
        assert_eq!(before.lines().count(), after.lines().count());
    }

    /// The exported pressure series names are the documentation contract:
    /// renaming one breaks this test before it can drift into the docs.
    #[test]
    fn exported_pressure_series_names_stay_stable() {
        let metrics = Metrics::default();
        let text = metrics.render(false);
        assert!(
            text.contains("# TYPE adx_node_pressure_pause_skipped_total counter\n"),
            "{text}"
        );
        assert!(
            text.contains("adx_node_pressure_pause_skipped_total{reason=\"budget_exhausted\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "adx_node_pressure_pause_skipped_total{reason=\"in_flight_exhausted\"} 0\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("adx_node_pressure_pause_skipped_total{reason=\"window_too_young\"} 0\n"),
            "{text}"
        );
    }

    fn usage(cpu: u64, memory: u64) -> RuntimeUsage {
        RuntimeUsage {
            cpu_usage_ns: cpu,
            memory_usage_bytes: memory,
            memory_limit_bytes: 1024,
        }
    }

    fn running(environment: &str, runtime: &str, class: &str) -> EnvironmentRecord {
        EnvironmentRecord {
            observation: None,
            spec: serde_json::from_value(serde_json::json!({
                "id":environment,"tenant_id":"tenant","image":"image","runtime_class":class,
                "priority":0,"resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
            }))
            .unwrap(),
            assignment: adx_core::Assignment {
                environment_id: environment.into(),
                node_id: "node".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: runtime.into(),
                ip: None,
            },
            state: EnvironmentState::Running,
            revision: 1,
            resources_held: true,
            checkpoint: None,
            snapshot_source: None,
            execution_artifacts: vec![],
            last_operation: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
        }
    }
    fn register(metrics: &Metrics, record: &EnvironmentRecord) -> Registration {
        let registration = metrics.register(&record.spec.id);
        metrics.observe(&registration, Some(record));
        registration
    }
    #[test]
    fn scaling_sample_tracks_scan_coverage_and_resets() {
        let metrics = Metrics::default();
        let record = running("a", "first", "runsc");
        let registration = register(&metrics, &record);
        let mut scan = scaling::Sampler::default();
        for (i, cpu) in [7, 30_000_000_007, 1].into_iter().enumerate() {
            let begin = scan.start(&metrics);
            metrics.record(
                &registration,
                "first",
                record.assignment.generation,
                usage(cpu, 128),
            );
            let report = scan.finish(&metrics, begin, 1000 + i as u64 * 15000);
            let r = &report.runtimes[0];
            assert_eq!(r.cpu_valid, i == 1);
            if i == 1 {
                assert_eq!(r.cpu_time_delta_ns, 30_000_000_000);
                assert_eq!(r.interval_ns, 15_000_000_000);
            }
            assert!(r.memory_valid);
        }
        let begin = scan.start(&metrics);
        let missing = scan.finish(&metrics, begin, 50000);
        assert_eq!(missing.runtimes[0].missing, 1);
        assert!(!missing.runtimes[0].memory_valid);
        let begin = scan.start(&metrics);
        metrics.unregister(&registration);
        let changed = scan.finish(&metrics, begin, 65000);
        assert!(!changed.full_inventory);
        assert_ne!(changed.covered_revision, changed.inventory_revision);
    }

    #[test]
    fn aggregate_cpu_survives_runtime_removal_and_counter_resets() {
        let metrics = Metrics::default();
        let a = register(&metrics, &running("a", "a-1", "runsc"));
        let b = register(&metrics, &running("b", "b-1", "firecracker"));
        metrics.record(&a, "a-1", 1, usage(1_000_000_000, 100));
        metrics.record(&b, "b-1", 1, usage(2_000_000_000, 200));
        metrics.record(&a, "a-1", 1, usage(3_000_000_000, 110));
        metrics.remove(&a);
        metrics.observe(&a, Some(&running("a", "a-2", "runsc")));
        metrics.record(&a, "a-2", 1, usage(500_000_000, 120));
        metrics.record(&a, "a-2", 1, usage(250_000_000, 130));
        let aggregate = metrics.render(false);
        assert!(
            aggregate.contains(
                "adx_node_environment_cpu_usage_seconds_total{runtime_class=\"runsc\"} 3.75\n"
            ),
            "{aggregate}"
        );
        assert!(aggregate
            .contains("adx_node_environment_memory_usage_bytes{runtime_class=\"runsc\"} 130\n"));
        assert!(!aggregate.contains("environment_id="));
        let detail = metrics.render(true);
        assert!(detail.contains("environment_id=\"a\",runtime_id=\"a-2\""));
        assert!(!detail.contains("a-1"));
        assert!(!detail.contains("adx_node_environment_"));
    }

    #[test]
    fn stale_samples_are_not_current_resource_usage() {
        let metrics = Metrics::default();
        let a = register(&metrics, &running("a", "a-1", "runsc"));
        metrics.record(&a, "a-1", 1, usage(10, 100));
        metrics
            .0
            .lock()
            .unwrap()
            .samples
            .get_mut("a")
            .unwrap()
            .sampled = Instant::now() - std::time::Duration::from_secs(46);
        let aggregate = metrics.render(false);
        assert!(aggregate.contains("adx_node_environment_samples{runtime_class=\"runsc\"} 0\n"));
        assert!(
            aggregate.contains("adx_node_environment_stale_samples{runtime_class=\"runsc\"} 1\n")
        );
        assert!(!aggregate.contains("adx_node_environment_memory_usage_bytes{"));
        assert!(aggregate.contains(
            "adx_node_environment_resource_sample_available{runtime_class=\"runsc\"} 0\n"
        ));
        assert!(metrics
            .render(true)
            .contains("adx_environment_stats_age_seconds"));
    }
    #[test]
    fn missing_samples_are_unknown_until_every_current_execution_has_a_sample() {
        let metrics = Metrics::default();
        let a = register(&metrics, &running("a", "a-1", "runsc"));
        let b = register(&metrics, &running("b", "b-1", "runsc"));
        metrics.record(&a, "a-1", 1, usage(10, 100));
        let partial = metrics.render(false);
        assert!(
            partial.contains("adx_node_environment_missing_samples{runtime_class=\"runsc\"} 1\n")
        );
        assert!(!partial.contains("adx_node_environment_memory_usage_bytes{"));
        metrics.record(&b, "b-1", 1, usage(0, 0));
        assert!(metrics
            .render(false)
            .contains("adx_node_environment_memory_usage_bytes{runtime_class=\"runsc\"} 100\n"));
    }
    #[test]
    fn inactive_and_replaced_executions_reject_late_samples() {
        let metrics = Metrics::default();
        let record = running("a", "a-1", "runsc");
        let old = register(&metrics, &record);
        assert!(metrics.record(&old, "a-1", 1, usage(10, 100)));
        metrics.observe(&old, None);
        assert!(!metrics.record(&old, "a-1", 1, usage(20, 200)));
        assert!(!metrics.render(true).contains("memory_usage_bytes"));
        metrics.observe(&old, Some(&running("a", "a-2", "runsc")));
        assert!(!metrics.record(&old, "a-1", 1, usage(30, 300)));
        assert!(!metrics.record(&old, "a-2", 2, usage(30, 300)));
        let current = register(&metrics, &running("a", "a-2", "runsc"));
        assert!(metrics.record(&current, "a-2", 1, usage(40, 400)));
        metrics.observe(&old, Some(&record));
        metrics.remove(&old);
        metrics.unregister(&old);
        assert!(!metrics.record(&old, "a-1", 1, usage(50, 500)));
        assert!(metrics.render(true).contains(
            "adx_environment_memory_usage_bytes{environment_id=\"a\",runtime_id=\"a-2\"} 400"
        ));
        metrics.unregister(&current);
        assert!(!metrics.render(true).contains("environment_id"));
        assert!(metrics.0.lock().unwrap().registrations.is_empty());
    }
}
