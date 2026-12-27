use adx_coordinator::{Coordinator, Placement, SchedulerConfig};
use adx_core::{scheduling::*, Assignment, EnvironmentSpec, Error, Resources, Result};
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
        policy_access: None,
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

fn scheduler(shards: usize, cache: usize, enabled: bool, nodes: &[&str]) -> Coordinator {
    let config = SchedulerConfig {
        image_affinity: enabled,
        candidate_cache_entries: cache,
        max_duration: Duration::MAX,
        ..Default::default()
    };
    let mut m = Coordinator::with_config(shards, Placement::Spread, config).unwrap();
    for id in nodes {
        m.register(node(id)).unwrap();
    }
    m
}

fn place(m: &mut Coordinator, request: EnvironmentSpec, expected: &str) -> Assignment {
    let shard = m.submit(request).unwrap();
    let a = m.schedule(shard).unwrap().unwrap();
    assert_eq!(a.node_id, expected, "{}", a.environment_id);
    a
}

fn host(id: &str) -> LabelSelector {
    LabelSelector {
        match_labels: [("host".into(), id.into())].into(),
        ..Default::default()
    }
}

fn prefer_b() -> WeightedSelector {
    WeightedSelector {
        selector: host("b"),
        weight: 1,
    }
}

#[test]
fn labels_and_access_share_ranking_but_recheck_runtime_capability() {
    for first_access in [true, false] {
        for cache in [0, 32] {
            let mut m = scheduler(1, cache, true, &["a"]);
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
                let a = place(&mut m, r, if managed { "b" } else { "a" });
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
fn full_cache_admits_repeated_policy_misses_but_preserves_rankings_on_one_offs() {
    for enabled in [false, true] {
        let mut m = scheduler(1, 1, enabled, &["a", "b"]);
        place(&mut m, spec("seed"), "a");
        let mut pinned = spec("pinned");
        pinned.scheduling.required_node.push(host("b"));
        place(&mut m, pinned, "b");

        let mut labeled = spec("labeled");
        labeled.resources.cpu_millis = 2;
        labeled.scheduling.labels.insert("job".into(), "x".into());
        let assignment = place(&mut m, labeled.clone(), "a");
        m.release(&assignment).unwrap();

        let mut b = node("b");
        b.labels
            .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1".into());
        m.register(b).unwrap();
        let mut managed = spec("managed");
        managed.runtime_class = "runsc".into();
        managed.access = Some(Default::default());
        let assignment = place(&mut m, managed.clone(), "b");
        m.release(&assignment).unwrap();

        let again = place(&mut m, spec("again"), "a");
        m.release(&again).unwrap();
        let stats = m.stats(0).unwrap();
        assert_eq!((stats.cache_builds, stats.cache_hits), (1, 1));

        // The intervening hit breaks the managed miss streak.
        for (mut request, expected) in [(managed, "b"), (labeled, "a")] {
            let before = m.stats(0).unwrap();
            for (i, (builds, hits)) in [(0, 0), (1, 0), (1, 1)].into_iter().enumerate() {
                request.id = format!("{expected}-{i}");
                let a = place(&mut m, request.clone(), expected);
                m.release(&a).unwrap();
                let stats = m.stats(0).unwrap();
                assert_eq!(stats.cache_builds - before.cache_builds, builds);
                assert_eq!(stats.cache_hits - before.cache_hits, hits);
            }
        }
    }
}

#[test]
fn full_cache_policy_burst_does_not_flush_scalar_rankings() {
    for enabled in [false, true] {
        let mut m = scheduler(1, 3, enabled, &["a"]);
        let scalar = |m: &mut Coordinator, pass| {
            for cpu in 1..=3 {
                let mut r = spec(&format!("{pass}-{cpu}"));
                r.resources.cpu_millis = cpu;
                let a = place(m, r, "a");
                m.release(&a).unwrap();
            }
        };
        scalar(&mut m, 0);
        let mut blocked = spec("blocked");
        blocked.scheduling.required_node.push(host("missing"));
        m.submit(blocked).unwrap();
        for _ in 0..2 {
            m.register(node("a")).unwrap();
            assert!(m.schedule(0).unwrap().is_none());
        }
        assert!(m.cancel_pending("blocked"));
        scalar(&mut m, 1);
        assert_eq!(m.stats(0).unwrap().cache_hits, 3);

        let burst = |m: &mut Coordinator, pass| {
            for i in 0..2 {
                let mut r = spec(&format!("policy-{pass}-{i}"));
                r.scheduling.required_node.push(host("a"));
                let a = place(m, r, "a");
                m.release(&a).unwrap();
            }
        };
        burst(&mut m, 0);
        scalar(&mut m, 2);
        assert_eq!(m.stats(0).unwrap().cache_hits, 5);

        // A new policy and the newest scalar must not evict each other.
        let mut m = scheduler(1, 3, enabled, &["a"]);
        scalar(&mut m, 0);
        burst(&mut m, 1);
        let hits = m.stats(0).unwrap().cache_hits;
        let mut active = spec("active");
        active.resources.cpu_millis = 3;
        let a = place(&mut m, active, "a");
        m.release(&a).unwrap();
        burst(&mut m, 2);
        assert_eq!(m.stats(0).unwrap().cache_hits - hits, 3);
    }
}

#[test]
fn full_cache_interleaved_policy_does_not_chase_the_fifo_head() {
    for enabled in [false, true] {
        let mut m = scheduler(1, 3, enabled, &["a"]);
        let mut id = 0;
        let mut run = |m: &mut Coordinator, cpu| {
            id += 1;
            let mut r = spec(&id.to_string());
            r.resources.cpu_millis = cpu;
            if cpu == 4 {
                r.scheduling.required_node.push(host("a"));
            }
            let a = place(m, r, "a");
            m.release(&a).unwrap();
        };
        for cpu in 1..=3 {
            run(&mut m, cpu);
        }
        for _ in 0..3 {
            let before = m.stats(0).unwrap();
            for cpu in 1..=3 {
                run(&mut m, 4);
                run(&mut m, 4);
                run(&mut m, cpu);
            }
            assert!(m.stats(0).unwrap().cache_builds - before.cache_builds <= 1);
        }
        // Start with the same displaced scalar, independently of the rotation.
        for cycle in [&[4, 1][..], &[4, 1, 2]] {
            let mut m = scheduler(1, 3, enabled, &["a"]);
            for cpu in [1, 2, 3, 4, 4] {
                run(&mut m, cpu);
            }
            for &cpu in cycle.iter().cycle().take(3 * cycle.len()) {
                run(&mut m, cpu);
            }
            let hits = m.stats(0).unwrap().cache_hits;
            for &cpu in cycle {
                run(&mut m, cpu);
            }
            assert_eq!(m.stats(0).unwrap().cache_hits - hits, cycle.len() as u64);
        }
    }
}

#[test]
fn node_local_signatures_isolate_constraints_and_refresh_on_registration() {
    for cache in [0, 32] {
        let mut m = scheduler(1, cache, true, &[]);
        let mut a = node("a");
        a.capacity.disk_bytes = 10;
        let mut b = node("b");
        b.devices.push(Device {
            id: 1,
            kind: DeviceKind::Gpu,
            model: "A".into(),
            healthy: true,
        });
        // Repeat each request after exchanging the two nodes' capabilities.
        for pass in 0..2 {
            m.register(a.clone()).unwrap();
            m.register(b.clone()).unwrap();
            for (case, expected) in [
                ("plain", ["a", "a"]),
                ("small", ["b", "a"]),
                ("large", ["b", "a"]),
                ("required", ["b", "a"]),
                ("preferred", ["b", "a"]),
                ("group", ["b", "a"]),
                ("anti", ["a", "b"]),
                ("gpu", ["b", "a"]),
            ] {
                let mut r = spec(&format!("{case}-{pass}"));
                match case {
                    "small" => r.resources.disk_bytes = 1,
                    "large" => r.resources.disk_bytes = 20,
                    "required" => r.scheduling.required_node.push(host("b")),
                    "preferred" => r.scheduling.preferred_node.push(prefer_b()),
                    "group" | "anti" => r.scheduling.placement_groups.push(PlacementGroup {
                        target: PlacementTarget::Node,
                        terms: vec![prefer_b()],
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
                let assignment = place(&mut m, r, expected[pass]);
                m.release(&assignment).unwrap();
            }
            std::mem::swap(&mut a.id, &mut b.id);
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
fn policy_access_shares_rankings_but_rechecks_policy_capability() {
    for cache in [0, 32] {
        let config = SchedulerConfig {
            image_affinity: false,
            candidate_cache_entries: cache,
            max_duration: Duration::MAX,
            ..Default::default()
        };
        let mut coordinator = Coordinator::with_config(1, Placement::Pack, config.clone()).unwrap();
        let mut inline_only = node("a");
        inline_only
            .labels
            .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:r".into());
        let mut policy_capable = node("b");
        policy_capable
            .labels
            .insert(NODE_EGRESS_ACCESS_LABEL.into(), "v1:r".into());
        coordinator.register(inline_only.clone()).unwrap();
        coordinator.register(policy_capable.clone()).unwrap();
        let ordinary = place(&mut coordinator, spec("ordinary"), "a");
        let mut policy = spec("policy");
        policy.policy_access = Some(Default::default());
        let assigned = place(&mut coordinator, policy, "b");
        if cache != 0 {
            let stats = coordinator.stats(0).unwrap();
            assert_eq!(stats.cache_builds, 1);
            assert_eq!(stats.cache_hits, 1);
        }
        coordinator.release(&ordinary).unwrap();
        coordinator.release(&assigned).unwrap();

        // Reverse order: a policy request must not restrict later ordinary
        // requests to policy-capable nodes.
        let mut reverse = Coordinator::with_config(1, Placement::Pack, config).unwrap();
        reverse.register(inline_only).unwrap();
        reverse.register(policy_capable).unwrap();
        let mut policy = spec("policy-first");
        policy.policy_access = Some(Default::default());
        let assigned = place(&mut reverse, policy, "b");
        reverse.release(&assigned).unwrap();
        let ordinary = place(&mut reverse, spec("ordinary-after"), "a");
        reverse.release(&ordinary).unwrap();
        if cache != 0 {
            let stats = reverse.stats(0).unwrap();
            assert_eq!(stats.cache_builds, 1);
            assert_eq!(stats.cache_hits, 1);
        }
    }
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

#[test]
fn image_affinity_follows_reservations_in_the_same_round_and_ends_on_release() {
    for cache in [0, 32] {
        for enabled in [false, true] {
            let mut m = scheduler(1, cache, enabled, &["a", "b"]);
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
                let third = place(&mut m, spec("third"), "a");
                m.release(&third).unwrap();
            }
            m.release(&batch[1]).unwrap();
            let mut other = spec("other");
            other.image = "different".into();
            place(&mut m, other, "a");
            place(&mut m, spec("after"), "b");
        }
    }
}

#[test]
fn image_affinity_uses_effective_rootfs_isolated_by_tenant_and_respects_user_policy() {
    use adx_core::execution::{Rootfs, StorageSource};
    let rootfs = |source| {
        Some(Rootfs {
            readonly: true,
            source,
        })
    };
    for cache in [0, 32] {
        let mut m = scheduler(1, cache, true, &["a", "b"]);
        let mut seed = spec("seed");
        seed.execution.rootfs = rootfs(StorageSource::Image("i".into()));
        seed.image.clear();
        place(&mut m, seed.clone(), "a");
        assert_eq!(m.snapshot().environments()["seed"].spec, seed);

        // Only the unmodified request should prefer the more occupied node.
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
            match case {
                "same" => {}
                "tenant" => r.tenant_id = "other".into(),
                "other" => r.execution.rootfs = rootfs(StorageSource::Image("other".into())),
                "local" => r.execution.rootfs = rootfs(StorageSource::Local("/root.img".into())),
                "preferred" => r.scheduling.preferred_node.push(prefer_b()),
                "required" => r.scheduling.required_node.push(host("b")),
                "recovery" => r.scheduling.recovering = true,
                "snapshot" => r.snapshot_id = Some("snap".into()),
                _ => unreachable!(),
            }
            let a = place(&mut m, r, expected);
            m.release(&a).unwrap();
        }
        let rejected = place(&mut m, spec("retry"), "a");
        m.retry(&rejected).unwrap();
        assert_eq!(m.schedule(0).unwrap().unwrap().node_id, "b");
    }
}

#[test]
fn image_affinity_is_shard_local_and_never_changes_recovery_selection() {
    for cache in [0, 32] {
        let mut m = scheduler(2, cache, true, &["a", "b", "c", "d"]);
        for (id, expected_shard, expected_node) in
            [("seed", 0, "a"), ("second", 1, "b"), ("third", 0, "a")]
        {
            let shard = m.submit(spec(id)).unwrap();
            assert_eq!(shard, expected_shard);
            assert_eq!(m.schedule(shard).unwrap().unwrap().node_id, expected_node);
        }
        let snapshot = m.snapshot();
        for (shard, node) in [(0, "a"), (1, "b")] {
            let peers = snapshot.image_peers(&spec("check"), shard).unwrap();
            assert!(
                peers.nodes().eq([node]),
                "unexpected peers for shard {shard}"
            );
        }
        // The queue's recovery flag can be set without a VM/Execd restore marker.
        let shard = m.submit_recovery(spec("recovery")).unwrap();
        assert_eq!(m.schedule(shard).unwrap().unwrap().node_id, "c");
    }
}

#[test]
fn image_affinity_is_binary_and_does_not_override_resource_imbalance() {
    for cache in [0, 32] {
        let mut m = scheduler(1, cache, true, &[]);
        let mut a = node("a");
        m.register(a.clone()).unwrap();
        for id in ["one", "two"] {
            let mut r = spec(id);
            r.resources.cpu_millis = 20;
            place(&mut m, r, "a");
        }
        m.register(node("b")).unwrap();
        place(&mut m, spec("third"), "b");
        a.available = false;
        m.register(a).unwrap();
        place(&mut m, spec("fourth"), "b");
    }
}

#[test]
fn image_affinity_reuses_scalar_ranking_across_urls_and_tenants_without_sharing_bonus() {
    let mut m = scheduler(1, 1, true, &["a", "b"]);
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
        place(&mut m, r, expected);
    }
    assert_eq!(m.stats(0).unwrap().cache_builds, 1);
    assert_eq!(m.stats(0).unwrap().cache_hits, 4);
}

#[test]
fn image_affinity_hot_image_ranking_tracks_last_release_and_tenant_switches() {
    // The 32 pinned seeds and the shared ranking need 33 slots before
    // the image-specific ranking can be built.
    for cache in [0, 1, 32, 34] {
        let mut m = scheduler(1, cache, true, &[]);
        let mut seeds = Vec::new();
        for i in 0..32 {
            let id = format!("n{i:02}");
            m.register(node(&id)).unwrap();
            let mut seed = spec(&format!("seed{i}"));
            seed.scheduling.required_node.push(host(&id));
            seeds.push(place(&mut m, seed, &id));
        }
        m.register(node("empty")).unwrap();
        // With one slot the shared ranking must remain usable when the
        // larger tenant/image-specific ranking cannot be cached.
        let mut warm = spec("warm");
        warm.image = "unrelated".into();
        let warm = place(&mut m, warm, "empty");
        m.release(&warm).unwrap();
        let builds = m.stats(0).unwrap().cache_builds;
        place(&mut m, spec("first"), "n00");
        assert_eq!(
            m.stats(0).unwrap().cache_builds - builds,
            u64::from(cache == 34)
        );
        m.release(&seeds[1]).unwrap();
        let mut other = spec("other");
        other.tenant_id = "second".into();
        place(&mut m, other, "empty");
        // Put every peer beyond the fast probe on the shared ranking.
        for i in 0..32 {
            m.register(node(&format!("empty{i}"))).unwrap();
        }
        let hits = m.stats(0).unwrap().cache_hits;
        place(&mut m, spec("again"), "n02");
        assert_eq!(m.stats(0).unwrap().cache_hits - hits, u64::from(cache != 0));
    }
}
