use adx_core::{Resources, Result};
use adxlet::resources::{NodePressureState, Pressure, PressureGate, PressureLevel, PressurePolicy};
use adxlet::{Adxlet, Durability, Readiness, Routes, RuntimeDriver, StateSink};
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

/// How long a silent signal must stay silent. Well below the smallest
/// reporting period a real deployment uses, so a missed ring shows up as a
/// flake of this bound, not as an accidental pass.
const QUIET: Duration = Duration::from_millis(120);

#[tokio::test]
async fn disabled_pressure_resources_omit_gauges_reports_and_signals() {
    use adxlet::resources::PressureResources;
    for memory_enabled in [true, false] {
        let resources = PressureResources {
            memory_enabled,
            disk_enabled: !memory_enabled,
        };
        let manager = node();
        manager.mark_pressure_configured(resources);
        let enabled_name = if memory_enabled { "memory" } else { "disk" };
        let disabled_name = if memory_enabled { "disk" } else { "memory" };
        let assert_metrics = |text: String| {
            for metric in ["level", "percent", "last_transition_unix_seconds"] {
                assert!(text.contains(&format!(
                    "adx_node_pressure_{metric}{{resource=\"{enabled_name}\"}}"
                )));
                assert!(!text.contains(&format!(
                    "adx_node_pressure_{metric}{{resource=\"{disabled_name}\"}}"
                )));
            }
        };
        assert_metrics(manager.metrics());
        let mut gate = PressureGate::with_resources(PressurePolicy::default(), resources).unwrap();
        let update = gate.update(Pressure {
            memory_percent: if memory_enabled { 10 } else { 100 },
            disk_percent: if memory_enabled { 100 } else { 10 },
        });
        let mut signal = manager.pressure_signal();
        manager.set_pressure_state(&update);
        assert_metrics(manager.metrics());
        let report = adxlet::resources::report_from(&manager.pressure_state()).unwrap();
        assert_eq!(report.memory.is_some(), memory_enabled);
        assert_eq!(report.disk.is_some(), !memory_enabled);
        assert!(tokio::time::timeout(QUIET, signal.changed()).await.is_err());
    }
    let manager = node();
    manager.mark_pressure_configured(PressureResources {
        memory_enabled: false,
        disk_enabled: false,
    });
    assert!(!manager.metrics().contains("adx_node_pressure_level"));
    assert!(!manager
        .metrics()
        .contains("adx_node_pressure_observed_at_unix_seconds"));
}

struct NullBackend;

#[async_trait]
impl RuntimeDriver for NullBackend {
    async fn start(
        &self,
        _launch: adxlet::RuntimeLaunch<'_>,
        _runtime_id: &str,
        _generation: u64,
        _devices: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        Err(adx_core::Error::Unavailable(
            "runtime start is unused".into(),
        ))
    }
    async fn is_running(&self, _runtime_id: &str) -> Result<bool> {
        Ok(false)
    }
    async fn remove(&self, _runtime_id: &str) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Readiness for NullBackend {
    async fn wait_ready(&self, _record: &adx_core::EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl Routes for NullBackend {
    async fn activate(&self, _record: &adx_core::EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    async fn retire(&self, _record: &adx_core::EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl StateSink for NullBackend {
    async fn commit(&self, _record: &adx_core::EnvironmentRecord) -> Result<Durability> {
        Ok(Durability::Published)
    }
}

fn node() -> Adxlet {
    let backend = Arc::new(NullBackend);
    Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend,
    )
}

fn gate() -> PressureGate {
    PressureGate::new(PressurePolicy::default()).expect("default policy is valid")
}

/// The board starts at the never-observed state: consumers can treat
/// `observed_at == 0` as "no evidence yet" before the first sample, and the
/// node still accepts work because no pressure fact exists.
#[tokio::test]
async fn unpublished_node_reports_the_never_observed_state() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    let state = manager.pressure_state();
    assert_eq!(state, NodePressureState::default());
    assert_eq!(state.observed_at_unix_seconds, 0);
    assert!(manager.accepting_allocations());
}

/// One observation round reaches both planes of the manager: the admission
/// bit keeps its historical meaning (true = accepting new work), and the
/// board exposes the same structured state to every reader.
#[tokio::test]
async fn publishing_one_round_updates_admission_and_board_together() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    let mut gate = gate();
    let pressured = gate.update(Pressure {
        memory_percent: 95,
        disk_percent: 10,
    });
    assert!(!pressured.accepting);
    manager.set_pressure_state(&pressured);
    assert_eq!(manager.pressure_state().memory.level, PressureLevel::High);
    assert!(!manager.accepting_allocations());
    let relieved = gate.update(Pressure {
        memory_percent: 70,
        disk_percent: 70,
    });
    assert!(relieved.accepting);
    manager.set_pressure_state(&relieved);
    assert_eq!(manager.pressure_state(), relieved.state);
    assert!(manager.accepting_allocations());
}

/// The board always shows the present: a reader that arrives between or
/// after rounds sees the latest published snapshot without replaying
/// history, and a failed round keeps the frozen levels visible while the
/// failure counter grows.
#[tokio::test]
async fn board_reads_always_return_the_latest_published_value() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    let mut gate = gate();
    let first = gate.update(Pressure {
        memory_percent: 95,
        disk_percent: 10,
    });
    manager.set_pressure_state(&first);
    // Both readings sit inside the hysteresis band: the memory level stays
    // high from the previous round while the disk level stays normal.
    let second = gate.update(Pressure {
        memory_percent: 85,
        disk_percent: 85,
    });
    manager.set_pressure_state(&second);
    assert_eq!(manager.pressure_state().memory.level, PressureLevel::High);
    assert_eq!(manager.pressure_state().disk.level, PressureLevel::Normal);
    let failed = gate.fail();
    manager.set_pressure_state(&failed);
    let state = manager.pressure_state();
    assert_eq!(state.consecutive_failures, 1);
    assert_eq!(state.memory.level, PressureLevel::High);
    assert!(manager.accepting_allocations());
}

/// The signal rings only for rounds that end at a high level: a normal
/// round stays silent, a high round rings, a failed round frozen at high
/// keeps ringing, and a failed round on a normal gate stays silent because
/// a broken probe is not pressure.
#[tokio::test]
async fn signal_rings_only_for_high_rounds() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    let mut probe = gate();
    let mut signal = manager.pressure_signal();

    let normal = probe.update(Pressure {
        memory_percent: 10,
        disk_percent: 10,
    });
    manager.set_pressure_state(&normal);
    assert!(tokio::time::timeout(QUIET, signal.changed()).await.is_err());

    let high = probe.update(Pressure {
        memory_percent: 95,
        disk_percent: 10,
    });
    manager.set_pressure_state(&high);
    assert!(signal.changed().await.is_ok());

    let failed_high = probe.fail();
    manager.set_pressure_state(&failed_high);
    assert!(signal.changed().await.is_ok());

    let mut fresh = gate();
    let failed_normal = fresh.fail();
    manager.set_pressure_state(&failed_normal);
    assert!(tokio::time::timeout(QUIET, signal.changed()).await.is_err());
}

/// The heartbeat report and the board are two readings of one source: the
/// producer-side conversion of the round just published agrees with what a
/// board reader sees, and the wire field stays absent before the first
/// successful sample. The heartbeat caller in the binary fills its field
/// from this same conversion.
#[tokio::test]
async fn heartbeat_report_matches_the_published_board_value() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    // Before any successful sample the report is omitted entirely.
    assert_eq!(manager.pressure_state().observed_at_unix_seconds, 0);
    let mut gate = gate();
    let pressured = gate.update(Pressure {
        memory_percent: 95,
        disk_percent: 10,
    });
    manager.set_pressure_state(&pressured);
    let report = adxlet::resources::report_from(&pressured.state).unwrap();
    let board = manager.pressure_state();
    assert_eq!(
        report.observed_at_unix_seconds,
        board.observed_at_unix_seconds
    );
    assert_eq!(report.consecutive_failures, board.consecutive_failures);
    let memory = report.memory.unwrap();
    assert_eq!(memory.percent, u32::from(board.memory.percent));
    // A failed round keeps the report present with frozen levels and a
    // grown failure count: the local view stays complete.
    let failed = gate.fail();
    manager.set_pressure_state(&failed);
    let failed_report = adxlet::resources::report_from(&failed.state).unwrap();
    assert_eq!(failed_report.consecutive_failures, 1);
    assert_eq!(
        failed_report.observed_at_unix_seconds,
        board.observed_at_unix_seconds
    );
}

fn gauge_value(text: &str, series: &str) -> u64 {
    text.lines()
        .find(|line| line.starts_with(series))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|token| token.parse().ok())
        .unwrap_or_else(|| panic!("series {series} missing from metrics text"))
}

/// The gauge family exists exactly when pressure sampling is configured:
/// an unconfigured node omits every pressure gauge (the skip counters are
/// event counters with startup baselines and stay), while a configured node
/// exports the full family even before the first successful sample.
#[tokio::test]
async fn pressure_gauges_exist_exactly_when_sampling_is_configured() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    let unconfigured = manager.metrics();
    assert!(
        !unconfigured.contains("adx_node_pressure_level"),
        "{unconfigured}"
    );
    assert!(
        !unconfigured.contains("adx_node_pressure_observed_at_unix_seconds"),
        "{unconfigured}"
    );
    manager.mark_pressure_configured(Default::default());
    let configured = manager.metrics();
    for series in [
        "adx_node_pressure_level{resource=\"memory\"}",
        "adx_node_pressure_level{resource=\"disk\"}",
        "adx_node_pressure_percent{resource=\"memory\"}",
        "adx_node_pressure_percent{resource=\"disk\"}",
        "adx_node_pressure_last_transition_unix_seconds{resource=\"memory\"}",
        "adx_node_pressure_last_transition_unix_seconds{resource=\"disk\"}",
        "adx_node_pressure_observed_at_unix_seconds",
        "adx_node_pressure_consecutive_failures",
    ] {
        assert!(configured.contains(series), "{configured}");
    }
}

/// The gauges report the board values: a high memory round shows up as
/// level 1 with its percent, a failing round grows the failure gauge while
/// the frozen level stays high.
#[tokio::test]
async fn pressure_gauges_report_the_board_values() {
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .expect("capacity update succeeds");
    manager.mark_pressure_configured(Default::default());
    let mut gate = gate();
    let pressured = gate.update(Pressure {
        memory_percent: 95,
        disk_percent: 10,
    });
    manager.set_pressure_state(&pressured);
    let text = manager.metrics();
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_level{resource=\"memory\"}"),
        1
    );
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_level{resource=\"disk\"}"),
        0
    );
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_percent{resource=\"memory\"}"),
        95
    );
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_percent{resource=\"disk\"}"),
        10
    );
    let observed_at = gauge_value(&text, "adx_node_pressure_observed_at_unix_seconds");
    assert_eq!(
        observed_at,
        manager.pressure_state().observed_at_unix_seconds
    );
    let transition = gauge_value(
        &text,
        "adx_node_pressure_last_transition_unix_seconds{resource=\"memory\"}",
    );
    assert!(transition > 0);
    assert_eq!(
        gauge_value(
            &text,
            "adx_node_pressure_last_transition_unix_seconds{resource=\"disk\"}"
        ),
        0
    );
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_consecutive_failures"),
        0
    );
    // A failed round freezes the levels and grows the failure count.
    let failed = gate.fail();
    manager.set_pressure_state(&failed);
    let text = manager.metrics();
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_consecutive_failures"),
        1
    );
    assert_eq!(
        gauge_value(&text, "adx_node_pressure_level{resource=\"memory\"}"),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn readiness_ignores_only_complete_pressure_isolation() {
    let manager = node();
    manager.mark_pressure_configured(Default::default());
    manager
        .update_capacity(Resources::default(), Duration::from_secs(60))
        .unwrap();
    manager
        .update_devices(vec![], Duration::from_secs(30))
        .unwrap();
    let mut gate = gate();
    let check = |ready, accepting| {
        let metrics = manager.metrics();
        assert_eq!(gauge_value(&metrics, "adx_node_ready"), ready);
        assert_eq!(
            gauge_value(&metrics, "adx_node_accepting_allocations"),
            accepting
        );
    };
    check(1, 1);
    for (memory_percent, disk_percent) in [(95, 10), (75, 85), (10, 95), (95, 95)] {
        manager.record_pressure(
            &mut gate,
            Pressure {
                memory_percent,
                disk_percent,
            },
        );
        check(1, 0);
        manager.set_maintenance(true);
        check(0, 0);
        manager.set_maintenance(false);
        manager.set_sandboxd_healthy(false).unwrap();
        check(0, 0);
        manager.set_sandboxd_healthy(true).unwrap();
        check(1, 0);
    }
    tokio::time::advance(Duration::from_secs(30)).await;
    check(0, 0);
    manager
        .update_devices(vec![], Duration::from_secs(60))
        .unwrap();
    check(1, 0);
    tokio::time::advance(Duration::from_secs(30)).await;
    check(0, 0);
}

#[tokio::test]
async fn list_metrics_keep_only_last_good_values() {
    use adxlet::resources::{DiskSamples, PressureResources};
    let node = node();
    let resources = PressureResources {
        memory_enabled: false,
        disk_enabled: true,
    };
    node.update_capacity(Resources::default(), Duration::from_secs(60))
        .unwrap();
    // A disabled threshold of zero must not turn a read error into memory pressure.
    let policy = PressurePolicy {
        memory_high_percent: 0,
        disk_high_percent: 100,
        disk_low_percent: 99,
        ..Default::default()
    };
    let mut gate = PressureGate::with_resources(policy, resources).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let child = dir.path().join("data");
    let paths = vec![dir.path().into(), child.clone()];
    node.configure_pressure(resources, &paths);
    let sample = || DiskSamples::collect(paths.clone(), false, false);
    let usage = "adx_node_disk_usage_percent{disk=\"1\"}";
    let available = "adx_node_disk_available_bytes{disk=\"1\"}";
    let success = "adx_node_disk_sample_success{disk=\"1\"}";
    node.set_disk_pressure(&mut gate, sample().await);
    let first = node.metrics();
    assert!(!node.accepting_allocations());
    assert!(!first.contains("adx_node_pressure_percent"));
    assert!(!first.contains(usage) && !first.contains(available));
    assert_eq!(gauge_value(&first, success), 0);
    std::fs::create_dir(&child).unwrap();
    node.set_disk_pressure(&mut gate, sample().await);
    let good = node.metrics();
    assert_eq!(gauge_value(&good, success), 1);
    std::fs::remove_dir(&child).unwrap();
    for _ in 0..4 {
        node.set_disk_pressure(&mut gate, sample().await);
    }
    let failed = node.metrics();
    assert!(node.accepting_allocations());
    assert_eq!(gauge_value(&failed, success), 0);
    assert!(failed.contains("adx_node_disk_sample_success{disk=\"0\"} 1"));
    let observed = "adx_node_pressure_observed_at_unix_seconds";
    for series in [usage, available, observed] {
        assert_eq!(gauge_value(&failed, series), gauge_value(&good, series));
    }
}

#[tokio::test(start_paused = true)]
async fn sandbox_pressure_drives_the_gate_until_unavailable_or_expired() {
    use adxlet::resources::{PressureResources, SandboxMemory};
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .unwrap();
    manager.mark_pressure_configured(PressureResources::default());
    let mut gate = gate();
    let host = Pressure {
        memory_percent: 30,
        disk_percent: 20,
    };
    manager.record_pressure(&mut gate, host);
    let mut signal = manager.pressure_signal();
    let available = "adx_node_sandbox_memory_sample_available";
    assert!(!manager.metrics().contains(available));

    let period = Duration::from_secs(5);
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    for (name, value) in [
        ("memory.max", "1000"),
        ("memory.current", "995"),
        (
            "memory.stat",
            "inactive_file 30\nactive_file 10\nslab_reclaimable 5\n",
        ),
        ("meminfo", "MemTotal: 1000 kB\n"),
        ("zoneinfo", "low 0\n"),
    ] {
        std::fs::write(root.join(name), value).unwrap();
    }
    let publish = || manager.set_sandbox_memory(SandboxMemory::read(root, root).ok(), period);
    let assert_unavailable = || {
        let text = manager.metrics();
        assert_eq!(gauge_value(&text, available), 0);
        for kind in ["pressure", "usage", "working_set"] {
            assert!(!text.contains(&format!("adx_node_sandbox_memory_{kind}_percent")));
        }
    };
    publish();
    // A sandbox read alone cannot create a second decision or Pause budget window.
    assert!(manager.accepting_allocations());
    assert!(!signal.has_changed().unwrap());
    manager.record_pressure(&mut gate, host);
    let text = manager.metrics();
    assert_eq!(gauge_value(&text, available), 1);
    assert!(text.contains("adx_node_sandbox_memory_pressure_percent 95\n"));
    assert!(text.contains("adx_node_sandbox_memory_usage_percent 99.5\n"));
    assert!(text.contains("adx_node_sandbox_memory_working_set_percent 96.5\n"));
    assert_eq!(
        gauge_value(&text, "adx_node_host_memory_pressure_percent"),
        30
    );
    assert_eq!(
        gauge_value(&text, r#"adx_node_pressure_percent{resource="memory"}"#),
        95
    );
    assert!(!manager.accepting_allocations());
    assert!(signal.has_changed().unwrap());
    signal.borrow_and_update();
    let report = adxlet::resources::report_from(&manager.pressure_state()).unwrap();
    assert_eq!(report.memory.unwrap().percent, 95);

    // Host can dominate. Removing sandboxd must not clear real host pressure.
    let high = Pressure {
        memory_percent: 98,
        ..host
    };
    manager.record_pressure(&mut gate, high);
    assert_eq!(manager.pressure_state().memory.percent, 98);
    manager.clear_sandbox_memory();
    manager.record_pressure(&mut gate, high);
    assert!(!manager.accepting_allocations());
    manager.record_pressure(&mut gate, host);
    assert!(manager.accepting_allocations());

    // Both sources share the same 90/80 hysteresis.
    for (current, expected, open) in [
        (945, 90, false),
        (895, 85, false),
        (845, 80, true),
        (995, 95, false),
    ] {
        std::fs::write(root.join("memory.current"), current.to_string()).unwrap();
        publish();
        manager.record_pressure(&mut gate, host);
        assert_eq!(manager.pressure_state().memory.percent, expected);
        assert_eq!(manager.accepting_allocations(), open);
    }
    tokio::time::advance(period * 2).await;
    assert_unavailable();
    manager.record_pressure(&mut gate, host);
    assert_eq!(manager.pressure_state().memory.percent, 30);
    assert!(manager.accepting_allocations());
    // A large watermark retains half of each cache separately. Ignore shmem
    // and the aggregate file count even when they dominate current usage.
    std::fs::write(root.join("zoneinfo"), "low 1000\n").unwrap();
    std::fs::write(
        root.join("memory.stat"),
        "file 940\nshmem 900\nactive_file 10\ninactive_file 30\nslab_reclaimable 5\n",
    )
    .unwrap();
    publish();
    assert!(manager
        .metrics()
        .contains("adx_node_sandbox_memory_pressure_percent 97.2\n"));
    for (name, bad) in [
        ("memory.max", "max"),
        ("memory.max", "0"),
        ("memory.max", "invalid"),
        ("memory.current", "-1"),
        ("memory.stat", "inactive_file 0\nactive_file 0\n"),
        ("zoneinfo", "boost 1"),
        ("meminfo", "MemTotal: 0 kB"),
    ] {
        let path = root.join(name);
        let original = std::fs::read(&path).unwrap();
        std::fs::write(&path, bad).unwrap();
        publish();
        assert_unavailable();
        manager.record_pressure(&mut gate, host);
        assert_eq!(manager.pressure_state().memory.percent, 30);
        assert_eq!(manager.pressure_state().consecutive_failures, 0);
        assert!(manager.accepting_allocations());
        std::fs::write(path, original).unwrap();
    }
    std::fs::write(root.join("memory.current"), "0").unwrap();
    publish();
    assert_eq!(gauge_value(&manager.metrics(), available), 1);
    assert_eq!(
        gauge_value(
            &manager.metrics(),
            "adx_node_sandbox_memory_pressure_percent"
        ),
        0
    );
    tokio::time::advance(period * 2).await;
    assert_unavailable();
    manager.record_pressure(&mut gate, host);
    assert_eq!(manager.pressure_state().memory.percent, 30);
    assert!(manager.accepting_allocations());
    manager.record_pressure(&mut gate, high);
    std::fs::remove_file(root.join("memory.stat")).unwrap();
    publish();
    assert_unavailable();
    manager.record_pressure(&mut gate, high);
    assert_eq!(manager.pressure_state().memory.percent, 98);
    assert!(!manager.accepting_allocations());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn multi_disk_round_uses_sandbox_pressure_without_publishing_partial_samples() {
    use adxlet::resources::{DiskSamples, SandboxMemory};
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let paths = vec![root.into(), root.join("second")];
    manager.configure_pressure(Default::default(), &paths);
    manager
        .update_devices(vec![], Duration::from_secs(60))
        .unwrap();
    assert_eq!(gauge_value(&manager.metrics(), "adx_node_ready"), 0);
    let mut gate = gate();
    let signal = manager.pressure_signal();
    for (file, contents) in [
        ("memory.max", "100"),
        ("memory.current", "100"),
        (
            "memory.stat",
            "inactive_file 0\nactive_file 0\nslab_reclaimable 0\n",
        ),
    ] {
        std::fs::write(root.join(file), contents).unwrap();
    }
    let sample = SandboxMemory::read(root, std::path::Path::new("/proc")).unwrap();
    manager.set_sandbox_memory(Some(sample), Duration::from_secs(5));
    let collect = || DiskSamples::collect(paths.clone(), false, true);
    manager.set_disk_pressure(&mut gate, collect().await);
    assert_eq!(manager.pressure_state().consecutive_failures, 1);
    assert_eq!(gauge_value(&manager.metrics(), "adx_node_ready"), 0);
    assert_eq!(manager.pressure_state().observed_at_unix_seconds, 0);
    assert!(!manager.accepting_allocations());
    assert!(!signal.has_changed().unwrap());
    std::fs::create_dir(&paths[1]).unwrap();
    manager.set_disk_pressure(&mut gate, collect().await);
    assert_eq!(manager.pressure_state().memory.percent, 100);
    assert_eq!(gauge_value(&manager.metrics(), "adx_node_ready"), 1);
    assert_eq!(manager.pressure_state().consecutive_failures, 0);
    assert!(!manager.accepting_allocations());
    assert!(signal.has_changed().unwrap());
}

#[tokio::test(start_paused = true)]
async fn sandbox_memory_events_are_independent_kernel_counters() {
    use adxlet::resources::SandboxMemory;
    let manager = node();
    manager
        .update_capacity(Resources::default(), Duration::from_secs(300))
        .unwrap();
    manager.mark_pressure_configured(Default::default());
    let mut gate = gate();
    let host = Pressure {
        memory_percent: 30,
        disk_percent: 20,
    };
    manager.record_pressure(&mut gate, host);
    assert!(manager.accepting_allocations());
    let signal = manager.pressure_signal();
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    let period = Duration::from_secs(5);
    let mut publish = || {
        manager.set_sandbox_memory(SandboxMemory::read(root, root).ok(), period);
        manager.record_pressure(&mut gate, host);
        manager.metrics()
    };
    let family = "adx_node_sandbox_memory_events_total";
    let max = r#"adx_node_sandbox_memory_events_total{event="max"}"#;
    let kill = r#"adx_node_sandbox_memory_events_total{event="oom_kill"}"#;
    let available = "adx_node_sandbox_memory_sample_available";
    // An unlimited parent still reports events from its limited children.
    std::fs::write(root.join("memory.max"), "max\n").unwrap();
    let events = root.join("memory.events");
    std::fs::write(&events, "oom 42\noom_group_kill 5\noom_kill 2\nmax 4000\n").unwrap();
    for _ in 0..2 {
        let text = publish();
        assert_eq!(text.matches(&format!("# TYPE {family} counter")).count(), 1);
        assert_eq!(gauge_value(&text, max), 4000);
        assert_eq!(gauge_value(&text, kill), 2);
        assert_eq!(gauge_value(&text, available), 0);
    }
    for (input, valid, missing) in [
        ("max invalid\noom_kill 0\n", kill, max),
        ("max 0\noom 3\n", max, kill),
    ] {
        std::fs::write(&events, input).unwrap();
        let text = publish();
        assert_eq!(gauge_value(&text, valid), 0);
        assert!(!text.contains(missing));
    }
    tokio::time::advance(period * 2).await;
    assert!(!manager.metrics().contains(family));
    std::fs::write(&events, "max 7\noom_kill 1\n").unwrap();
    assert_eq!(gauge_value(&publish(), max), 7);
    std::fs::remove_file(events).unwrap();
    assert!(!publish().contains(family));
    assert!(manager.accepting_allocations());
    assert_eq!(manager.pressure_state().memory.percent, 30);
    assert!(!signal.has_changed().unwrap());
}
