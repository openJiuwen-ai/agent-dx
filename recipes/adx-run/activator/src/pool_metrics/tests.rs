use super::*;

fn policy() -> ServicePoolPolicy {
    ServicePoolPolicy {
        reserved_replicas: 1,
        min_replicas: 1,
        max_replicas: 10,
        target_cpu_percent: 50,
        target_memory_percent: 25,
        target_concurrency: 3,
        max_concurrency_per_replica: 6,
        admission_wait_timeout_seconds: 60,
        sample_period_seconds: 15,
        scale_out_window_seconds: 30,
        scale_in_window_seconds: 60,
        scale_out_cooldown_seconds: 30,
        scale_in_cooldown_seconds: 60,
        drain_alert_seconds: 60,
    }
}

fn resources() -> Resources {
    Resources {
        cpu_millis: 500,
        memory_mib: 64,
        cpu_limit_millis: Some(2000),
        memory_limit_mib: Some(512),
    }
}

#[test]
fn recommendations_use_version_requests_and_include_waiters() {
    let mut group = VersionLoad::default();
    let usage = Usage {
        cpu: Some(0.375),
        memory: Some(24.0 * 1048576.0),
        age: Some(30.0),
    };
    group.observe_ready(2, Some(&usage), 30.0);
    group.observe_ready(3, Some(&usage), 30.0);
    group.waiting = 5;
    let sample = group.sample(&resources(), &policy());
    assert!(sample.complete);
    assert_eq!(sample.cpu_percent, Some(75.0));
    assert_eq!(sample.memory_percent, Some(37.5));
    assert_eq!(sample.cpu_replicas, Some(3));
    assert_eq!(sample.memory_replicas, Some(3));
    assert_eq!(sample.concurrency_replicas, 4);
    assert_eq!(sample.recommended, 4);
}

#[test]
fn missing_or_stale_points_preserve_known_load_without_permitting_scale_in() {
    let mut group = VersionLoad::default();
    group.observe_ready(
        3,
        Some(&Usage {
            cpu: None,
            memory: Some(32.0 * 1048576.0),
            age: Some(5.0),
        }),
        30.0,
    );
    group.observe_ready(
        1,
        Some(&Usage {
            cpu: Some(100.0),
            memory: None,
            age: Some(31.0),
        }),
        30.0,
    );
    let sample = group.sample(&resources(), &policy());
    assert!(!sample.complete);
    assert_eq!(sample.cpu_replicas, None);
    assert_eq!(sample.memory_replicas, Some(2));
    assert_eq!(sample.concurrency_replicas, 2);
    assert_eq!(group.cpu_samples, 0);
    assert_eq!(group.memory_samples, 1);
}

#[test]
fn detail_query_and_cpu_rate_use_distinct_windows() {
    let ids = ["env.1", "env-2"].into_iter().collect();
    let query = detail_query(&ids, 15).unwrap();
    assert!(query.contains(r#"environment_id=~"env-2|env\\.1""#));
    assert!(query.ends_with("[60s]"));
    assert!(detail_query(&Default::default(), 15).is_none());
    let rate = |prev, latest| {
        let series = Series {
            metric: [
                ("__name__", "adx_environment_cpu_usage_seconds_total"),
                ("environment_id", "env.1"),
                ("runtime_id", "r"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
            values: vec![(prev, "0".into()), (latest, "15".into())],
        };
        decode_samples(vec![series], 15, 100_000)[&("env.1".into(), "r".into())].cpu
    };
    assert_eq!(rate(45.0, 75.0), Some(0.5));
    assert_eq!(rate(40.0, 70.0), Some(0.5));
    assert_eq!(rate(39.0, 69.0), None);
    assert_eq!(rate(44.0, 75.0), None);
}
