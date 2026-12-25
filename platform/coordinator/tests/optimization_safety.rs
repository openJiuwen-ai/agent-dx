use adx_coordinator::{Coordinator, Placement, SchedulerConfig};
use adx_core::{scheduling::*, EnvironmentSpec, Error, Resources, Result};
use adx_scheduling::{Candidate, Framework, Score, WeightedScore};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
fn spec(id: &str) -> EnvironmentSpec {
    EnvironmentSpec {
        access: None,
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: id.into(),
        tenant_id: "t".into(),
        image: "i".into(),
        runtime_class: "r".into(),
        priority: 0,
        resources: Resources {
            cpu_millis: 1,
            memory_bytes: 1,
            disk_bytes: 0,
        },
        scheduling: Default::default(),
        execution: Default::default(),
    }
}
fn node(id: &str) -> Node {
    Node {
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
            "other".into(),
        ],
        id: id.into(),
        capacity: Resources {
            cpu_millis: 100,
            memory_bytes: 100,
            disk_bytes: 100,
        },
        available: true,
        labels: [("host".into(), id.into()), ("zone".into(), id.into())].into(),
        devices: vec![],
    }
}
fn term() -> PeerTerm {
    PeerTerm {
        selector: Default::default(),
        topology_key: "host".into(),
        tenants: vec![],
    }
}
#[test]
fn labels_and_access_share_ranking_but_recheck_runtime_capability() {
    for first_access in [true, false] {
        for cache in [0, 32] {
            let mut m = image_scheduler(1, cache, true);
            m.register(node("a")).unwrap();
            let mut b = node("b");
            b.labels
                .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:runsc".into());
            m.register(b).unwrap();
            for (i, managed) in [first_access, !first_access, true].into_iter().enumerate() {
                let mut r = spec(&i.to_string());
                r.runtime_class = "runsc".into();
                r.access = managed.then(Default::default);
                if i != 0 {
                    r.scheduling.labels.insert("job".into(), i.to_string());
                }
                m.submit(r).unwrap();
                let a = m.schedule(0).unwrap().unwrap();
                assert_eq!(a.node_id, if managed { "b" } else { "a" });
                if i != 2 {
                    m.release(&a).unwrap();
                }
            }
            // Even the preferred image peer must lose eligibility on withdrawal.
            m.register(node("b")).unwrap();
            let mut r = spec("withdrawn");
            r.runtime_class = "runsc".into();
            r.access = Some(Default::default());
            m.submit(r).unwrap();
            assert!(m.schedule(0).unwrap().is_none());
            let mut a = node("a");
            a.labels
                .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1".into());
            m.register(a).unwrap();
            assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "a");
            if cache != 0 {
                assert_eq!(m.stats(0).unwrap().cache_builds, 1);
                assert_eq!(m.stats(0).unwrap().cache_hits, 4);
            }
        }
    }
}

#[test]
fn node_local_signatures_isolate_constraints_and_refresh_on_registration() {
    for cache in [0, 32] {
        let mut m = image_scheduler(1, cache, true);
        let mut a = node("a");
        a.capacity.disk_bytes = 10;
        let mut b = node("b");
        b.devices.push(Device {
            id: 1,
            kind: DeviceKind::Gpu,
            model: "A".into(),
            healthy: true,
        });
        m.register(a.clone()).unwrap();
        m.register(b.clone()).unwrap();
        let only_b = LabelSelector {
            match_labels: [("host".into(), "b".into())].into(),
            ..Default::default()
        };
        let prefer_b = WeightedSelector {
            selector: only_b.clone(),
            weight: 1,
        };
        for pass in 0..2 {
            for (case, expected) in [
                ("plain", "a"),
                ("small", "b"),
                ("large", "b"),
                ("required", "b"),
                ("preferred", "b"),
                ("group", "b"),
                ("anti", "a"),
                ("gpu", "b"),
            ] {
                let mut r = spec(&format!("{case}-{pass}"));
                match case {
                    "small" => r.resources.disk_bytes = 1,
                    "large" => r.resources.disk_bytes = 20,
                    "required" => r.scheduling.required_node.push(only_b.clone()),
                    "preferred" => r.scheduling.preferred_node.push(prefer_b.clone()),
                    "group" | "anti" => r.scheduling.placement_groups.push(PlacementGroup {
                        target: PlacementTarget::Node,
                        terms: vec![prefer_b.clone()],
                        required: true,
                        anti: case == "anti",
                        ordered: false,
                    }),
                    "gpu" => r.scheduling.devices.push(DeviceRequest {
                        kind: DeviceKind::Gpu,
                        model: Some("A".into()),
                        count: 1,
                    }),
                    _ => {}
                }
                m.submit(r).unwrap();
                let assignment = m.schedule(0).unwrap().unwrap();
                let expected = if pass == 1 && case != "plain" {
                    if expected == "b" {
                        "a"
                    } else {
                        "b"
                    }
                } else {
                    expected
                };
                assert_eq!(assignment.node_id, expected, "{case}, pass={pass}");
                m.release(&assignment).unwrap();
            }
            std::mem::swap(&mut a.id, &mut b.id);
            m.register(a.clone()).unwrap();
            m.register(b.clone()).unwrap();
        }
        if cache != 0 {
            let stats = m.stats(0).unwrap();
            assert_eq!((stats.cache_builds, stats.cache_hits), (8, 8));
        }
    }
}

#[test]
fn cached_devices_track_holds_release_and_health() {
    let mut m = Coordinator::new(1, Placement::Pack).unwrap();
    let mut n = node("n");
    n.devices.push(Device {
        id: 0,
        kind: DeviceKind::Npu,
        model: "N".into(),
        healthy: true,
    });
    m.register(n.clone()).unwrap();
    for i in 0..2 {
        let mut r = spec(&i.to_string());
        r.scheduling.devices.push(DeviceRequest {
            kind: DeviceKind::Npu,
            model: None,
            count: 1,
        });
        m.submit(r).unwrap();
    }
    let first = m.schedule(0).unwrap().unwrap();
    assert!(m.schedule(0).unwrap().is_none());
    m.release(&first).unwrap();
    n.devices[0].healthy = false;
    m.register(n.clone()).unwrap();
    assert!(m.schedule(0).unwrap().is_none());
    n.devices[0].healthy = true;
    m.register(n).unwrap();
    assert_eq!(m.schedule(0).unwrap().unwrap().devices, first.devices);
    assert_eq!(m.stats(0).unwrap().cache_hits, 3);
}

#[test]
fn peer_policies_and_custom_profiles_never_enter_semantic_cache() {
    for variant in 0..7 {
        let mut m = Coordinator::new(1, Placement::Spread).unwrap();
        m.register(node("a")).unwrap();
        m.register(node("b")).unwrap();
        for i in 0..3 {
            let mut r = spec(&format!("{i}"));
            match variant {
                0 => r.scheduling.required_affinity.push(term()),
                1 => r.scheduling.required_anti_affinity.push(term()),
                2 => r.scheduling.preferred_affinity.push(WeightedPeer {
                    term: term(),
                    weight: 1,
                }),
                3 => r.scheduling.preferred_anti_affinity.push(WeightedPeer {
                    term: term(),
                    weight: 1,
                }),
                4 => r.scheduling.topology_spread.push(TopologySpread {
                    topology_key: "zone".into(),
                    selector: Default::default(),
                    max_skew: 1,
                    min_domains: 1,
                    when_unsatisfiable: SpreadMode::ScheduleAnyway,
                }),
                5 => r.scheduling.placement_groups.push(PlacementGroup {
                    target: PlacementTarget::Environment,
                    terms: vec![WeightedSelector {
                        selector: Default::default(),
                        weight: 1,
                    }],
                    required: false,
                    anti: false,
                    ordered: false,
                }),
                6 => r.scheduling.recovering = true,
                _ => unreachable!(),
            }
            m.submit(r).unwrap();
        }
        m.schedule_round(0).unwrap();
        assert_eq!(m.stats(0).unwrap().cache_hits, 0);
        assert_eq!(m.stats(0).unwrap().cache_builds, 0);
    }
    // A name resembling a builtin must not opt an unknown plugin into reuse.
    struct Spoof;
    impl Score for Spoof {
        fn name(&self) -> &'static str {
            "resource-balance"
        }
        fn score(&self, _: &EnvironmentSpec, _: &Candidate<'_>) -> Result<u32> {
            Ok(0)
        }
    }
    let f = Framework::new(
        vec![],
        vec![WeightedScore::new(Arc::new(Spoof), 1).unwrap()],
    )
    .unwrap();
    let mut m = Coordinator::with_framework(1, f).unwrap();
    m.register(node("a")).unwrap();
    for i in 0..3 {
        m.submit(spec(&i.to_string())).unwrap();
    }
    m.schedule_round(0).unwrap();
    assert_eq!(m.stats(0).unwrap().cache_builds, 0);
}
#[test]
fn cached_scalar_request_respects_new_cross_shard_reverse_anti_affinity() {
    let mut m = Coordinator::new(2, Placement::Pack).unwrap();
    let mut a = node("a");
    a.labels.insert("host".into(), "shared".into());
    let mut b = node("b");
    b.labels.insert("host".into(), "shared".into());
    m.register(a).unwrap();
    m.register(b).unwrap();
    m.submit(spec("warm")).unwrap();
    let first = m.schedule(0).unwrap().unwrap();
    m.release(&first).unwrap();
    let mut owner = spec("owner");
    owner.scheduling.required_anti_affinity.push(term());
    m.submit(owner).unwrap();
    let owned = m.schedule(1).unwrap().unwrap();
    m.submit(spec("next")).unwrap();
    assert!(m.schedule(0).unwrap().is_none());
    m.release(&owned).unwrap();
    assert!(m.schedule(0).unwrap().is_some());
}
#[test]
fn bounded_round_applies_peer_reservations_between_requests() {
    let mut m = Coordinator::new(1, Placement::Pack).unwrap();
    m.register(node("a")).unwrap();
    m.register(node("b")).unwrap();
    for i in 0..3 {
        let mut r = spec(&i.to_string());
        r.scheduling.required_anti_affinity.push(term());
        m.submit(r).unwrap();
    }
    let r = m.schedule_round(0).unwrap();
    assert_eq!(r.assignments.len(), 2);
    assert_eq!(r.assignments[0].node_id, "a");
    assert_eq!(r.assignments[1].node_id, "b");
    assert_eq!(m.pending(0).unwrap(), 1);
}
#[test]
fn aggregation_keeps_tenant_rotation_priority_and_fifo() {
    let mut m = Coordinator::new(1, Placement::Spread).unwrap();
    m.register(node("a")).unwrap();
    for (id, tenant, priority) in [
        ("a-low", "a", 0),
        ("a-high-1", "a", 5),
        ("a-high-2", "a", 5),
        ("b1", "b", 0),
        ("b2", "b", 0),
    ] {
        let mut r = spec(id);
        r.tenant_id = tenant.into();
        r.priority = priority;
        m.submit(r).unwrap();
    }
    let r = m.schedule_round(0).unwrap();
    assert_eq!(m.stats(0).unwrap().cache_builds, 1);
    assert_eq!(m.stats(0).unwrap().cache_hits, 4);
    assert_eq!(
        r.assignments
            .iter()
            .map(|a| a.environment_id.as_str())
            .collect::<Vec<_>>(),
        ["a-high-1", "b1", "a-high-2", "b2", "a-low"]
    );
}
struct FailSecond(Arc<AtomicUsize>);
impl Score for FailSecond {
    fn name(&self) -> &'static str {
        "fail-second"
    }
    fn score(&self, _: &EnvironmentSpec, _: &Candidate<'_>) -> Result<u32> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 1 {
            Err(Error::Unavailable("fixture".into()))
        } else {
            Ok(0)
        }
    }
}
#[test]
fn partial_round_failure_returns_committed_assignments_and_keeps_failed_request() {
    let calls = Arc::new(AtomicUsize::new(0));
    let f = Framework::new(
        vec![],
        vec![WeightedScore::new(Arc::new(FailSecond(calls)), 1).unwrap()],
    )
    .unwrap();
    let mut m = Coordinator::with_framework(1, f).unwrap();
    m.register(node("a")).unwrap();
    for i in 0..3 {
        m.submit(spec(&i.to_string())).unwrap();
    }
    let r = m.schedule_round(0).unwrap();
    assert_eq!(r.assignments.len(), 1);
    assert!(r.error.is_some());
    assert_eq!(m.snapshot().environments().len(), 1);
    assert_eq!(m.pending(0).unwrap(), 2);
    let next = m.schedule_round(0).unwrap();
    assert_eq!(
        next.assignments
            .iter()
            .map(|a| a.environment_id.as_str())
            .collect::<Vec<_>>(),
        ["1", "2"]
    );
    m.release(&r.assignments[0]).unwrap();
    assert_eq!(m.snapshot().environments().len(), 2);
}
#[test]
fn time_budget_yields_between_requests_without_losing_work() {
    struct Slow;
    impl Score for Slow {
        fn name(&self) -> &'static str {
            "slow"
        }
        fn score(&self, _: &EnvironmentSpec, _: &Candidate<'_>) -> Result<u32> {
            std::thread::sleep(Duration::from_millis(5));
            Ok(0)
        }
    }
    let f = Framework::new(vec![], vec![WeightedScore::new(Arc::new(Slow), 1).unwrap()]).unwrap();
    let config = SchedulerConfig {
        max_duration: Duration::from_millis(2),
        ..Default::default()
    };
    let mut m = Coordinator::with_framework_config(1, f, config).unwrap();
    m.register(node("a")).unwrap();
    for i in 0..3 {
        m.submit(spec(&i.to_string())).unwrap();
    }
    let r = m.schedule_round(0).unwrap();
    assert_eq!(r.assignments.len(), 1);
    assert!(r.yielded);
    assert_eq!(m.pending(0).unwrap(), 2);
}
#[test]
fn different_signatures_do_not_share_candidates_and_cache_capacity_is_bounded() {
    let config = SchedulerConfig {
        candidate_cache_entries: 1,
        ..Default::default()
    };
    let mut m = Coordinator::with_config(1, Placement::Pack, config).unwrap();
    m.register(node("a")).unwrap();
    for (i, runtime) in ["r", "other", "r"].iter().enumerate() {
        let mut r = spec(&i.to_string());
        r.runtime_class = runtime.to_string();
        m.submit(r).unwrap();
        m.schedule(0).unwrap();
    }
    let s = m.stats(0).unwrap();
    assert_eq!(s.cache_builds, 3);
    assert_eq!(s.cache_hits, 0);
}
#[test]
fn invalid_limits_are_rejected() {
    for c in [
        SchedulerConfig {
            max_attempts: 0,
            ..Default::default()
        },
        SchedulerConfig {
            max_duration: Duration::ZERO,
            ..Default::default()
        },
        SchedulerConfig {
            mutation_history: 0,
            ..Default::default()
        },
    ] {
        assert!(Coordinator::with_config(1, Placement::Pack, c).is_err());
    }
}

fn image_scheduler(shards: usize, cache: usize, enabled: bool) -> Coordinator {
    Coordinator::with_config(
        shards,
        Placement::Spread,
        SchedulerConfig {
            image_affinity: enabled,
            candidate_cache_entries: cache,
            max_duration: Duration::MAX,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn image_affinity_follows_reservations_in_the_same_round_and_ends_on_release() {
    for cache in [0, 32] {
        for enabled in [false, true] {
            let mut m = image_scheduler(1, cache, enabled);
            m.register(node("a")).unwrap();
            m.register(node("b")).unwrap();
            for id in ["first", "second"] {
                m.submit(spec(id)).unwrap();
            }
            let batch = m.schedule_round(0).unwrap().assignments;
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0].node_id, "a");
            assert_eq!(batch[1].node_id, if enabled { "a" } else { "b" });
            assert_eq!(m.stats(0).unwrap().cache_hits, u64::from(cache != 0));
            m.release(&batch[0]).unwrap();
            if enabled {
                m.submit(spec("third")).unwrap();
                let third = m.schedule(0).unwrap().unwrap();
                assert_eq!(third.node_id, "a");
                m.release(&third).unwrap();
            }
            m.release(&batch[1]).unwrap();
            let mut other = spec("other");
            other.image = "different".into();
            m.submit(other).unwrap();
            assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "a");
            m.submit(spec("after")).unwrap();
            assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "b");
        }
    }
}

#[test]
fn image_affinity_uses_effective_rootfs_isolated_by_tenant_and_respects_user_policy() {
    use adx_core::execution::{Rootfs, StorageSource};
    for cache in [0, 32] {
        let mut m = image_scheduler(1, cache, true);
        m.register(node("a")).unwrap();
        m.register(node("b")).unwrap();
        let mut seed = spec("seed");
        seed.execution.rootfs = Some(Rootfs {
            readonly: true,
            source: StorageSource::Image("i".into()),
        });
        seed.image.clear();
        m.submit(seed.clone()).unwrap();
        let first = m.schedule(0).unwrap().unwrap();
        assert_eq!(first.node_id, "a");
        assert_eq!(m.snapshot().environments()["seed"].spec, seed);
        for (case, expected) in [
            ("same", "a"),
            ("tenant", "b"),
            ("other", "b"),
            ("local", "b"),
            ("preferred", "b"),
            ("required", "b"),
            ("recovery", "b"),
            ("snapshot", "b"),
        ] {
            let mut r = spec(case);
            let only_b = LabelSelector {
                match_labels: [("host".into(), "b".into())].into(),
                ..Default::default()
            };
            match case {
                "tenant" => r.tenant_id = "other".into(),
                "other" => {
                    r.execution.rootfs = Some(Rootfs {
                        readonly: true,
                        source: StorageSource::Image("other".into()),
                    })
                }
                "local" => {
                    r.execution.rootfs = Some(Rootfs {
                        readonly: true,
                        source: StorageSource::Local("/root.img".into()),
                    })
                }
                "preferred" => r.scheduling.preferred_node.push(WeightedSelector {
                    selector: only_b,
                    weight: 1,
                }),
                "required" => r.scheduling.required_node.push(only_b),
                "recovery" => r.scheduling.recovering = true,
                "snapshot" => r.snapshot_id = Some("snap".into()),
                _ => (),
            }
            m.submit(r).unwrap();
            let result = m.schedule(0).unwrap().unwrap();
            assert_eq!(result.node_id, expected, "{case}, cache={cache}");
            m.release(&result).unwrap();
        }
        m.submit(spec("retry")).unwrap();
        let rejected = m.schedule(0).unwrap().unwrap();
        assert_eq!(rejected.node_id, "a");
        m.retry(&rejected).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "b");
    }
}

#[test]
fn image_affinity_is_shard_local_and_never_changes_recovery_selection() {
    for cache in [0, 32] {
        let mut m = image_scheduler(2, cache, true);
        for id in ["a", "b", "c", "d"] {
            m.register(node(id)).unwrap();
        }
        for (id, expected_shard, expected_node) in
            [("seed", 0, "a"), ("second", 1, "b"), ("third", 0, "a")]
        {
            let shard = m.submit(spec(id)).unwrap();
            assert_eq!(shard, expected_shard);
            assert_eq!(m.schedule(shard).unwrap().unwrap().node_id, expected_node);
        }
        // The queue's recovery flag can be set without a VM/Execd restore marker.
        let shard = m.submit_recovery(spec("recovery")).unwrap();
        assert_eq!(m.schedule(shard).unwrap().unwrap().node_id, "c");
    }
}

#[test]
fn image_affinity_is_binary_and_does_not_override_resource_imbalance() {
    for cache in [0, 32] {
        let mut m = image_scheduler(1, cache, true);
        let mut a = node("a");
        m.register(a.clone()).unwrap();
        for id in ["one", "two"] {
            let mut r = spec(id);
            r.resources.cpu_millis = 20;
            m.submit(r).unwrap();
            m.schedule(0).unwrap().unwrap();
        }
        m.register(node("b")).unwrap();
        m.submit(spec("third")).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "b");
        a.available = false;
        m.register(a).unwrap();
        m.submit(spec("fourth")).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "b");
    }
}

#[test]
fn image_affinity_reuses_scalar_ranking_across_urls_and_tenants_without_sharing_bonus() {
    let mut m = image_scheduler(1, 1, true);
    m.register(node("a")).unwrap();
    m.register(node("b")).unwrap();
    for (id, tenant, url, expected) in [
        ("one", "t", "x", "a"),
        ("two", "t", "y", "b"),
        ("three", "t", "y", "b"),
        ("four", "s", "y", "a"),
        ("five", "t", "x", "a"),
    ] {
        let mut r = spec(id);
        r.image = url.into();
        r.tenant_id = tenant.into();
        m.submit(r).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, expected);
    }
    assert_eq!(m.stats(0).unwrap().cache_builds, 1);
    assert_eq!(m.stats(0).unwrap().cache_hits, 4);
}

#[test]
fn image_affinity_hot_image_ranking_tracks_last_release_and_tenant_switches() {
    for cache in [0, 1, 32] {
        let mut m = image_scheduler(1, cache, true);
        let mut seeds = Vec::new();
        for i in 0..32 {
            let id = format!("n{i:02}");
            m.register(node(&id)).unwrap();
            let mut seed = spec(&format!("seed{i}"));
            seed.scheduling.required_node.push(LabelSelector {
                match_labels: [("host".into(), id)].into(),
                ..Default::default()
            });
            m.submit(seed).unwrap();
            seeds.push(m.schedule(0).unwrap().unwrap());
        }
        m.register(node("empty")).unwrap();
        // With one slot the shared ranking must remain usable when the
        // larger tenant/image-specific ranking cannot be cached.
        let mut warm = spec("warm");
        warm.image = "unrelated".into();
        m.submit(warm).unwrap();
        let warm = m.schedule(0).unwrap().unwrap();
        m.release(&warm).unwrap();
        m.submit(spec("first")).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "n00");
        m.release(&seeds[1]).unwrap();
        let mut other = spec("other");
        other.tenant_id = "second".into();
        m.submit(other).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "empty");
        m.submit(spec("again")).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "n02");
    }
}
