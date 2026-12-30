use super::history::{water, History};
use super::*;

fn sample(now: u64, used: u64) -> pb::NodeResourceUsage {
    let point = |source: &str| pb::NodeSafetySample {
        source: source.into(),
        used: Some(used),
        limit: 100,
        source_revision: 1,
        node_uid: "uid".into(),
        observed_at_unix_ms: now,
    };
    pb::NodeResourceUsage {
        node_cpu: Some(point("root_cgroup")),
        node_memory: Some(point("kubelet")),
        full_inventory: true,
        sample_seq: now,
        sampled_at_unix_ms: now,
        resource_fresh: true,
        ledger_revision: now,
        ledger_observed_at_unix_ms: now,
        local_reserved: Some(Default::default()),
        ..Default::default()
    }
}

#[test]
fn duplicate_heartbeats_are_not_frames_and_dimensions_age_independently() {
    let mut h = History::default();
    let start = 10_000_000;
    for i in 0..=60 {
        let t = start + i * 15_000;
        let u = sample(t, 20);
        for _ in 0..3 {
            h.observe(Some(&u), t, "uid", "kubelet", 15_000);
        }
    }
    let now = start + 900_000;
    let w = water([&h], now, 15_000);
    assert!(!w.low());
    assert_eq!(w.cpu.low.unwrap().count, 61);
    let mut next = sample(now + 15_000, 10);
    next.node_cpu.as_mut().unwrap().observed_at_unix_ms = now - 50_000;
    h.observe(Some(&next), now + 15_000, "uid", "kubelet", 15_000);
    let w = water([&h], now + 15_000, 15_000);
    assert!(w.cpu.high.is_none());
    assert!(w.memory.high.is_some());
    assert!(!w.low());
}

#[test]
fn water_rounding_and_budget_are_exact() {
    for (used, high) in [(69, 0), (70, 1), (84, 2), (85, 3)] {
        let mut h = History::default();
        for i in 1..=21 {
            let t = i * 15_000;
            h.observe(Some(&sample(t, used)), t, "uid", "kubelet", 15_000);
        }
        assert_eq!(
            water([&h; 10], 315_000, 15_000).cpu.high.unwrap().extra(70),
            high
        );
    }
    for (used, allowed) in [(79, true), (80, true), (81, false)] {
        assert_eq!(planner::within(used, 100, 80), allowed);
    }
}

use pb::DeliveryState;
use planner::{Demand, Input, Worker};
const NOW: u64 = 10_000_000;
const GIB: u64 = 1 << 30;
fn mock_pool() -> PoolConfig {
    serde_json::from_value(serde_json::json!({
        "mode":"coordinator","cluster_id":"c","controller_id":"sc","pool_id":"p",
        "runtime_class":"runsc","policy_version":1,"template_revision":1,
        "template":point(16_000,64*GIB),"scale_down":true
    }))
    .unwrap()
}
fn request(i: u32) -> Demand {
    let spec = serde_json::from_value(serde_json::json!({
        "id":format!("e{i}"), "tenant_id":format!("tenant-{}",i%3),"image":"image",
        "runtime_class":"runsc","priority":0,"resources":point(4000,16*GIB)
    }))
    .unwrap();
    Demand {
        spec,
        recovery: false,
        at: NOW - 10_000,
        excluded: Default::default(),
        volumes: None,
    }
}

fn input(nodes: u32, requests: u32) -> Input {
    let config = mock_pool();
    let mut facts = CloudUpdate {
        scope: Some(ScalingScope {
            leader_epoch: 1,
            executor_epoch: 1,
            template_revision: 1,
            policy_version: 1,
            cluster_id: "c".into(),
            pool_id: "p".into(),
            runtime_class: "runsc".into(),
            controller_id: "sc".into(),
        }),
        log_version: 10,
        cloud_revision: 1,
        full: true,
        active: true,
        desired: nodes,
        member_count: nodes,
        placement_verified: true,
        recovery_safe: true,
        exclusive: true,
        cloud_attribution_known: true,
        observed_at_ms: NOW,
        valid_until_ms: NOW + 45_000,
        operations: Some(Default::default()),
        ..Default::default()
    };
    let mut snapshot = adx_scheduling::Snapshot::default();
    let workers = (0..nodes)
        .map(|n| {
            let node = config.node(format!("n{n}"));
            snapshot.update_node(node.clone());
            let id = NodeIdentity {
                node_id: node.id.clone(),
                session_id: format!("s{n}"),
                node_uid: format!("uid{n}"),
                instance_id: format!("i{n}"),
                provider_id: format!("p{n}"),
            };
            facts.members.push(pb::CloudMember {
                identity: Some(id.clone()),
                created_at_ms: NOW - 1_800_000,
                removable: true,
                ..Default::default()
            });
            Worker {
                target: ScalingTarget {
                    identity: Some(id.clone()),
                    reserved: Some(Default::default()),
                    ..Default::default()
                },
                id,
                node,
                shard: 0,
                free: config.template,
                reserved: Resources::default(),
                devices: vec![],
                accepting: true,
                base_open: true,
                healthy: true,
                history: Default::default(),
                failed_only: false,
                source_demand: false,
                running: 0,
                creating: 0,
                resuming: 0,
                inventory_known: true,
            }
        })
        .collect();
    Input {
        config: Arc::new(config),
        epoch: 1,
        workers,
        snapshot: Arc::new(snapshot),
        facts,
        now: NOW,
        requests: (0..requests).map(request).collect(),
        pending: requests > 0,
        placement: Placement::Pack,
        ready: Default::default(),
        observations: Default::default(),
        incomplete: false,
        catalog_revision: 1,
    }
}
fn load(w: &mut Worker, units: u64, percent: u64) {
    w.reserved = point(units * 4000, units * 16 * GIB);
    w.free = w.node.capacity.saturating_sub(w.reserved);
    w.target.reserved = Some(w.reserved.into());
    w.target.owners = units;
    for n in (0..=60).rev() {
        let t = NOW - n * 15_000;
        let mut u = sample(t, percent);
        u.local_reserved = Some(w.reserved.into());
        w.history.observe(Some(&u), t, "uid", "kubelet", 15_000);
    }
}
fn order(view: &mut Input, slots: &[(DeliveryState, &str)]) {
    view.facts.last_add_ms = NOW - 190_000;
    view.facts
        .operations
        .as_mut()
        .unwrap()
        .up
        .push(pb::Expansion {
            operation_id: "first".into(),
            cloud_intent_at_ms: view.facts.last_add_ms,
            operation_revision: 1,
            cloud_confirmed: true,
            requested: u32::try_from(slots.len()).unwrap(),
            slots: slots
                .iter()
                .enumerate()
                .map(|(i, (s, id))| pb::DeliverySlot {
                    state: *s as i32,
                    instance_id: (*id).into(),
                    slot_index: u32::try_from(i).unwrap(),
                    eta_ms: NOW + 40_000,
                    initial: *s == DeliveryState::Bound
                        && !view.workers.iter().any(|w| w.id.instance_id == *id),
                    ever_ready: *s == DeliveryState::Accepting,
                    template_revision: 1,
                })
                .collect(),
            ..Default::default()
        });
}

#[test]
fn mixed_demand_excludes_source_only_and_deducts_one_future_once() {
    for (state, id, action) in [
        (DeliveryState::Bound, "i-next", PlanAction::Expand),
        (DeliveryState::ConfirmedFuture, "", PlanAction::Hold),
    ] {
        let mut view = input(1, 18);
        load(&mut view.workers[0], 4, 10);
        for d in &mut view.requests[14..] {
            d.recovery = true;
        }
        for d in &mut view.requests[16..] {
            d.spec
                .scheduling
                .required_node
                .push(adx_core::scheduling::LabelSelector {
                    match_labels: [("NODE_ID".into(), "source".into())].into(),
                    ..Default::default()
                });
        }
        order(&mut view, &[(state, id)]);
        let snapshot = view.snapshot.clone();
        let plan = view.run().unwrap().plan;
        assert_eq!(plan.action(), action);
        let r = plan.reason.unwrap();
        assert_eq!(
            (
                r.eligible,
                r.placed_future,
                r.pending_nodes,
                r.high_water_nodes
            ),
            (16, 4, 3, 0)
        );
        assert_eq!(plan.delta, if id.is_empty() { 0 } else { 3 });
        assert!(snapshot.environments().is_empty());
    }
}
#[test]
fn short_wait_84_percent_uses_high_water_only_without_delivery_or_cooldown() {
    for (requests, cooldown, add) in [(8, false, 2), (8, true, 0), (0, false, 0)] {
        let mut view = input(10, requests);
        for w in &mut view.workers {
            load(w, 4, 84);
        }
        for d in &mut view.requests {
            d.at = NOW - 1000;
        }
        if cooldown {
            view.facts.last_add_ms = NOW - 1;
        }
        let plan = view.run().unwrap().plan;
        let reason = plan.reason.unwrap();
        assert_eq!(reason.pending_nodes, 0);
        assert_eq!(reason.high_water_nodes, requests / 4);
        assert_eq!(plan.delta, add);
    }
}
#[test]
fn partially_occupied_bound_delivery_caps_old_allocation_rule() {
    for (max, add) in [(20, 2), (12, 1), (11, 0)] {
        let mut view = input(11, 8);
        for (i, w) in view.workers.iter_mut().enumerate() {
            load(w, if i >= 9 { 3 } else { 4 }, 84);
        }
        view.workers[10].accepting = false;
        Arc::make_mut(&mut view.config).limits.max_nodes = max;
        order(&mut view, &[(DeliveryState::Bound, "i10")]);
        let d = view.run().unwrap();
        let r = d.plan.reason.unwrap();
        assert_eq!(
            (
                r.placed_existing,
                r.placed_future,
                r.pending_nodes,
                r.allocation_nodes
            ),
            (1, 1, 2, 3)
        );
        assert_eq!(r.high_water_nodes, 0);
        assert_eq!(d.plan.delta, add);
        assert_eq!(d.matched.len(), 1);
    }
}
#[test]
fn failed_slot_is_free_but_a_lost_accepting_node_is_not_a_future() {
    let mut view = input(1, 12);
    order(
        &mut view,
        &[
            (DeliveryState::Accepting, "i0"),
            (DeliveryState::Bound, "i1"),
            (DeliveryState::Failed, "i2"),
        ],
    );
    let facts = view.facts.clone();
    let plan = view.run().unwrap().plan;
    assert_eq!(plan.delta, 1);
    assert_eq!(plan.reason.unwrap().future_nodes, 1);
    let mut scaling = Scaling::new(vec![mock_pool()], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    pool.install(facts.clone(), NOW).unwrap();
    assert!(!pool.need_full);
    for i in [0, 2] {
        let mut broken = facts.clone();
        broken.cloud_revision += 1;
        let op = &mut broken.operations.as_mut().unwrap().up[0];
        op.operation_revision += 1;
        op.slots[i].state = DeliveryState::Bound as i32;
        pool.install(broken, NOW).unwrap();
        assert!(pool.need_full);
    }
}
#[test]
fn budget_is_cumulative_and_low_thresholds_are_strict() {
    for (load_percent, waiting, expected) in [(10, 0, 1), (20, 0, 0), (10, 1, 0)] {
        let mut view = input(5, waiting);
        Arc::make_mut(&mut view.config)
            .limits
            .max_concurrent_operations = 2;
        for (w, n) in view.workers.iter_mut().zip([0, 3, 3, 3, 3]) {
            load(w, n, load_percent);
        }
        for d in &mut view.requests {
            d.at = NOW - 1000;
        }
        let plan = view.run().unwrap().plan;
        assert_eq!(plan.targets.len(), expected);
        if expected == 1 {
            assert_eq!(plan.targets[0].identity.as_ref().unwrap().node_id, "n0");
            assert_eq!(
                plan.reason.unwrap().remaining_capacity.unwrap().cpu_millis,
                64_000
            );
        }
    }
}
#[test]
fn budget_uses_smaller_room_with_peak_charged_once_per_constraint() {
    let p = Prediction {
        baseline: Resources::default(),
        safety_limit: point(16_000, 64 * GIB),
        budget: point(10_000, 48 * GIB),
        margin: Resources::default(),
        create_peak: point(2_000, 4 * GIB),
        resume_peak: point(3000, 8 * GIB),
    };
    let room = p.room(
        point(6000, 28 * GIB),
        (point(8000, 32 * GIB), p.safety_limit),
        p.resume_peak,
    );
    assert_eq!(room.soft, point(200, 64 * GIB * 8 / 10 - 40 * GIB));
    assert!(!p.create_peak.fits(&room.soft));
}
#[test]
fn empty_evidence_requires_a_post_pause_scan_and_cannot_cross_epochs() {
    for (epoch, claims, deps, age, can_remove) in [
        (1, 0, 0, 60_000, true),
        (1, 0, 0, 58_000, false),
        (2, 0, 0, 60_000, false),
        (1, 1, 0, 60_000, false),
        (1, 0, 1, 60_000, false),
    ] {
        let mut view = input(2, 0);
        for w in &mut view.workers {
            load(w, 0, 5);
        }
        let w = &mut view.workers[0];
        w.accepting = false;
        w.target.claims = claims;
        w.target.dependencies = deps;
        let proof = pb::EmptyEvidence {
            leader_epoch: epoch,
            executor_epoch: 1,
            session_id: "s0".into(),
            since_ms: NOW - age,
            ledger_revision: NOW - 15_000,
            observed_at_ms: NOW - 15_000,
            ..Default::default()
        };
        view.observations.insert("d".into(), proof.clone());
        view.facts.operations.as_mut().unwrap().down.push(Drain {
            drain_id: "d".into(),
            identity: Some(w.id.clone()),
            operation_revision: 2,
            started_at_ms: NOW - 90_000,
            pause_confirmed_at_ms: NOW - 80_000,
            phase: DrainPhase::Releasing as i32,
            empty: Some(proof),
            reserved_floor: Some(Default::default()),
            ..Default::default()
        });
        let plan = view.run().unwrap().plan;
        assert_eq!(plan.action() == PlanAction::Remove, can_remove, "{plan:?}");
    }
}

#[test]
fn full_frame_must_be_explicit_and_higher_incomplete_writer_fences_previous_executor() {
    let mut scaling = Scaling::new(vec![mock_pool()], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    let good = input(1, 0).facts;
    let id = good.members[0].identity.as_ref().unwrap();
    assert_eq!(pool.allowed_until(id, NOW), 0);
    pool.install(good.clone(), NOW).unwrap();
    assert!(pool.allowed_until(id, NOW) > NOW);
    assert_eq!(pool.allowed_until(id, NOW + 45_000), 0);
    let mut missing = good.clone();
    missing.scope.as_mut().unwrap().executor_epoch += 1;
    missing.operations = None;
    pool.install(missing.clone(), NOW).unwrap();
    assert!(pool.need_full);
    assert_eq!(pool.allowed_until(id, NOW), 0);
    assert!(pool.install(good.clone(), NOW).is_err());
    missing.operations = Some(Default::default());
    missing.member_count += 1;
    pool.install(missing.clone(), NOW).unwrap();
    assert!(pool.need_full);
    missing.member_count -= 1;
    pool.install(missing, NOW).unwrap();
    assert!(pool.allowed_until(id, NOW) > NOW);
    let mut replacement = id.clone();
    replacement.node_uid = "different-machine".into();
    assert_eq!(pool.allowed_until(&replacement, NOW), 0);
}

#[test]
fn stale_or_incomplete_runtime_samples_never_allow_down() {
    for case in [
        "old-worker",
        "no-cpu",
        "memory-equality",
        "mismatched-ledger",
        "source-change",
        "failed-only",
        "retry-after",
        "same-sequence-different-sample",
    ] {
        let mut view = input(2, 0);
        view.facts.members[1].removable = false;
        for w in &mut view.workers {
            load(w, 0, 10);
        }
        let w = &mut view.workers[0];
        match case {
            "old-worker" => w.history = Default::default(),
            "no-cpu" | "source-change" => {
                let mut u = sample(NOW + 1000, 10);
                if case == "no-cpu" {
                    u.node_cpu = None;
                } else {
                    u.node_cpu.as_mut().unwrap().source_revision += 1;
                }
                w.history
                    .observe(Some(&u), NOW + 1000, "uid", "kubelet", 15_000);
                view.now += 1000;
            }
            "memory-equality" => {
                w.history = Default::default();
                for n in (0..=60).rev() {
                    let t = NOW - n * 15_000;
                    let mut u = sample(t, 10);
                    u.node_memory.as_mut().unwrap().used = Some(30);
                    w.history.observe(Some(&u), t, "uid", "kubelet", 15_000);
                }
            }
            "mismatched-ledger" => w.reserved = point(1, 1),
            "retry-after" => view.facts.members[0].retry_after_ms = NOW + 1,
            "same-sequence-different-sample" => {
                let mut u = sample(NOW + 1000, 10);
                u.sample_seq = NOW;
                w.history
                    .observe(Some(&u), NOW + 1000, "uid", "kubelet", 15_000);
                view.now += 1000;
            }
            "failed-only" => {
                w.failed_only = true;
                w.target.owners = 1;
            }
            _ => unreachable!(),
        }
        assert_eq!(
            view.run().unwrap().plan.action(),
            PlanAction::Hold,
            "{case}"
        );
    }
}

#[test]
fn original_snapshot_and_tenant_turns_survive_repeated_simulation() {
    let mut queue = crate::TenantQueue::default();
    let mut jobs = vec![];
    for (n, tenant, priority) in [(0, "t", 0), (1, "t", 2), (2, "s", 0), (3, "t", 2)] {
        let mut job = request(n).spec;
        job.tenant_id = tenant.into();
        job.priority = priority;
        jobs.push(job.clone());
        queue.push(job);
    }
    let order = |q: &crate::TenantQueue| {
        q.fair_entries()
            .into_iter()
            .map(|entry| entry.spec.id.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(order(&queue), ["e1", "e2", "e3", "e0"]);
    assert_eq!(order(&queue), ["e1", "e2", "e3", "e0"]);
    assert_eq!(queue.pop(), Some(jobs[1].clone()));
}

#[test]
fn phase_peaks_and_missing_coverage_use_different_trials() {
    for (missing, add) in [(false, 1), (true, 0)] {
        let mut view = input(1, 2);
        let w = &mut view.workers[0];
        load(w, 1, 10);
        if missing {
            w.history = Default::default();
        }
        w.creating = 1;
        Arc::make_mut(&mut view.config).prediction = Some(Prediction {
            budget: point(100, 100),
            safety_limit: point(100, 100),
            create_peak: point(30, 30),
            resume_peak: point(50, 50),
            baseline: Resources::default(),
            margin: Resources::default(),
        });
        assert_eq!(view.run().unwrap().plan.delta, add);
    }
}

#[test]
fn workload_delta_uses_each_class_interval_and_rejects_duplicate_classes() {
    let mut h = History::default();
    let mut u = sample(NOW, 1);
    let class = pb::RuntimeSample {
        runtime_class: "runsc".into(),
        cpu_time_delta_ns: 30_000_000_000,
        interval_ns: 15_000_000_000,
        memory_usage_bytes: 1024,
        fresh: 1,
        expected: 1,
        oldest_sample_unix_ms: NOW,
        cpu_valid: true,
        memory_valid: true,
        ..Default::default()
    };
    u.runtimes.push(class.clone());
    for _ in 0..3 {
        h.observe(Some(&u), NOW, "uid", "kubelet", 15_000);
    }
    assert_eq!(h.workload(NOW, 1), Some(point(2000, 1024)));
    assert!(h.workload(NOW + 45_001, 1).is_none());
    u.runtimes.push(class);
    u.sample_seq += 1;
    h.observe(Some(&u), NOW, "uid", "kubelet", 15_000);
    assert!(h.workload(NOW, 2).is_none());
}

#[test]
fn occupied_drain_yields_to_verified_empty_and_never_times_out_to_removal() {
    let mut view = input(3, 0);
    for (i, w) in view.workers.iter_mut().enumerate() {
        load(w, u64::from(i == 0), 10);
    }
    let w = &mut view.workers[0];
    w.accepting = false;
    view.facts.operations.as_mut().unwrap().down.push(Drain {
        drain_id: "d".into(),
        identity: Some(w.id.clone()),
        operation_revision: 2,
        started_at_ms: 1,
        pause_confirmed_at_ms: 2,
        phase: DrainPhase::Marked as i32,
        reserved_floor: Some(w.reserved.into()),
        ..Default::default()
    });
    let plan = view.run().unwrap().plan;
    assert_eq!(plan.action(), PlanAction::CancelDrain);
    assert_eq!(plan.targets[0].drain_id, "d");
    assert_eq!(plan.reason.unwrap().code, "PreferEmpty");
}

#[test]
fn changing_an_owner_or_a_reservation_invalidates_a_drain() {
    let mut view = input(2, 0);
    for worker in &mut view.workers {
        load(worker, 0, 5);
    }
    let plan = view.run().unwrap().plan;
    assert_eq!(plan.action(), PlanAction::BeginDrain);
    assert!(same_decision(&plan, &plan));
    for changed in ["owner", "reservation", "claim", "dependency"] {
        let mut next = plan.clone();
        let target = &mut next.targets[0];
        match changed {
            "owner" => target.owners += 1,
            "reservation" => target.reserved = Some(point(10, 10).into()),
            "claim" => target.claims += 1,
            "dependency" => target.dependencies += 1,
            _ => unreachable!(),
        }
        assert!(!same_decision(&plan, &next), "{changed}");
    }
}

#[test]
fn resume_cannot_override_an_external_pause_or_a_newer_operation() {
    let mut scaling = Scaling::new(vec![mock_pool()], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    let mut facts = input(1, 0).facts;
    let id = facts.members[0].identity.clone().unwrap();
    let drain = Drain {
        drain_id: "a".into(),
        identity: Some(id.clone()),
        phase: DrainPhase::Restoring as i32,
        uncordon_confirmed: true,
        started_at_ms: NOW - 5000,
        reserved_floor: Some(Default::default()),
        operation_revision: 5,
        ..Default::default()
    };
    let mut r = pb::AdmissionChange {
        action: pb::AdmissionAction::Resume as i32,
        operation: Some(drain.clone()),
        scope: facts.scope.clone(),
        cloud_revision: facts.cloud_revision,
    };
    facts.operations.as_mut().unwrap().down.push(drain);
    facts.exclusive = false;
    pool.install(facts.clone(), NOW).unwrap();
    assert!(pool.apply(&r, true, NOW).is_err());
    assert_eq!(pool.allowed_until(&id, NOW), 0);
    facts.exclusive = true;
    facts.cloud_revision += 1;
    r.cloud_revision = facts.cloud_revision;
    pool.install(facts, NOW).unwrap();
    assert!(pool.apply(&r, false, NOW).is_err());
    assert_eq!(pool.allowed_until(&id, NOW), 0);
    r.operation.as_mut().unwrap().operation_revision -= 1;
    assert!(pool.apply(&r, true, NOW).is_err());
    assert_eq!(pool.allowed_until(&id, NOW), 0);
    r.operation.as_mut().unwrap().operation_revision += 1;
    pool.apply(&r, true, NOW).unwrap();
    let revision = pool.revision;
    pool.apply(&r, true, NOW).unwrap();
    assert_eq!(pool.revision, revision);
    assert_eq!(pool.allowed_until(&id, NOW), NOW + 45_000);
}

#[test]
fn same_delta_does_not_hide_pending_work_behind_a_minimum_plan() {
    let mut scaling = Scaling::new(vec![mock_pool()], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    pool.install(input(0, 0).facts, NOW).unwrap();
    let mut publish = |requests| {
        let mut d = input(0, requests).run().unwrap();
        pool.finish(&mut d, pool.revision, NOW, None, true).unwrap();
        d.plan
    };
    let minimum = publish(0);
    assert_eq!(minimum.reason.as_ref().unwrap().pending_nodes, 0);
    let queued = publish(1);
    assert_eq!(queued.delta, minimum.delta);
    assert_eq!(queued.reason.as_ref().unwrap().pending_nodes, 1);
    assert!(queued.plan_seq > minimum.plan_seq);
    assert_eq!(publish(1), queued);
}

#[test]
fn queued_creates_and_recoveries_have_one_owner_per_mode() {
    let mut view = input(1, 2);
    view.requests[1].recovery = true;
    let mut other = mock_pool();
    other.pool_id = "earlier".into();
    other.mode = Mode::Shadow;
    view.retain_owned_queue(&[Arc::new(other.clone())]);
    assert_eq!(view.requests.len(), 2);
    other.mode = Mode::Coordinator;
    view.retain_owned_queue(&[Arc::new(other)]);
    assert!(view.requests.is_empty());
    assert!(view.pending);
}

#[test]
fn balance_is_limited_to_the_planned_batch_and_a_single_wait_budget() {
    use tokio::time::Instant;
    let mut view = input(0, 9);
    assert_eq!(view.config.limits.balance_wait_ms, 0);
    Arc::make_mut(&mut view.config).limits.balance_wait_ms = 1000;
    let mut decision = view.run().unwrap();
    let check = pb::PlanCheck {
        plan: Some(decision.plan.clone()),
        operation_id: "first".into(),
        final_check: true,
        ..Default::default()
    };
    let t = Instant::now();
    let deadline = t + Duration::from_secs(10);
    let mut tickets: BTreeMap<_, _> = (0..10)
        .map(|i| (format!("e{i}"), QueueDeadline::new(deadline, None)))
        .collect();
    decision.guide_delivery(&check, &mut tickets);
    let hint = tickets["e0"].balance.as_ref().unwrap();
    assert!(tickets["e9"].balance.is_none());
    let ms = Duration::from_millis;
    assert_eq!(hint.retry_at(t, t + ms(400), deadline), Some(t + ms(400)));
    let last = tickets["e8"].balance.as_ref().unwrap();
    assert_eq!(last.retry_at(t + ms(350), t + ms(1200), deadline), None);
    assert_eq!(last.retry_at(t, t + ms(500), t + ms(1500)), None);
    assert_eq!(last.retry_at(t + ms(400), t + ms(400), deadline), None);
    assert_eq!(tickets["e8"].at, deadline);

    let mut mixed = input(0, 9);
    Arc::make_mut(&mut mixed.config).limits.balance_wait_ms = 1000;
    mixed.requests[0].spec.resources.cpu_millis -= 1;
    assert!(mixed.run().unwrap().batch.is_none());
}

#[test]
fn failed_delivery_releases_balance_without_waiting_for_eta() {
    let mut config = mock_pool();
    config.limits.balance_wait_ms = 1000;
    let mut scaling = Scaling::new(vec![config], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    let mut view = input(1, 0);
    order(
        &mut view,
        &[
            (DeliveryState::Bound, "i0"),
            (DeliveryState::ConfirmedFuture, ""),
        ],
    );
    let id = &view.workers[0].id;
    pool.install(view.facts.clone(), NOW).unwrap();
    assert!(pool.delivery(id, NOW).is_some());
    let mut failed = view.facts;
    failed.cloud_revision += 1;
    let op = &mut failed.operations.as_mut().unwrap().up[0];
    op.operation_revision += 1;
    op.slots[1].state = DeliveryState::Failed as i32;
    pool.install(failed, NOW).unwrap();
    assert!(pool.delivery(id, NOW).is_none());
}

#[test]
fn delivery_probe_reads_only_its_bound_nodes_across_shards() {
    let mut config = mock_pool();
    config.limits.balance_wait_ms = 1000;
    let mut scaling = Scaling::new(vec![config], Duration::from_secs(30)).unwrap();
    let pool = scaling.pools.get_mut("p").unwrap();
    let mut view = input(32, 0);
    order(
        &mut view,
        &[
            (DeliveryState::Bound, "i0"),
            (DeliveryState::Bound, "i1"),
            (DeliveryState::Bound, "i2"),
        ],
    );
    let now = now_millis().unwrap();
    view.facts.observed_at_ms = now;
    view.facts.valid_until_ms = now + 45_000;
    view.facts.last_add_ms = now;
    view.facts.operations.as_mut().unwrap().up[0].cloud_intent_at_ms = now;
    pool.install(view.facts, now).unwrap();
    let mut c = crate::Coordinator::new(8, Placement::Pack).unwrap();
    c.scaling.runtimes = Some(Arc::new(BTreeSet::from(["runsc".into()])));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    for w in view.workers {
        c.register(w.node).unwrap();
        c.set_scale_gate(
            &w.id.node_id,
            Some(pool.gate(Some(&w.id), None, Some(deadline), now, None)),
        );
    }
    let mut pending = input(0, 9);
    pending.config = pool.config.clone();
    let spec = pending.requests[0].spec.clone();
    let mut decision = pending.run().unwrap();
    let check = pb::PlanCheck {
        plan: Some(decision.plan.clone()),
        operation_id: "first".into(),
        final_check: true,
        ..Default::default()
    };
    let mut tickets = BTreeMap::from([(spec.id.clone(), QueueDeadline::new(deadline, None))]);
    decision.guide_delivery(&check, &mut tickets);
    let hint = tickets[&spec.id].balance.as_deref().unwrap();
    let excluded = BTreeSet::from(["n0".into(), "n1".into()]);
    assert_eq!(
        c.delivery_candidate("n0", &spec, &excluded, hint).unwrap(),
        Some(("n2".into(), 2))
    );
    let reads: u64 = (0..8)
        .map(|i| c.stats(i).unwrap().candidate_evaluations)
        .sum();
    assert_eq!(reads, 1);
}

#[test]
fn ordered_scan_preserves_sparse_gates_after_skipping_labels() {
    let scaling = Scaling::new(vec![mock_pool()], Duration::from_secs(30)).unwrap();
    let pool = &scaling.pools["p"];
    let mut c = crate::Coordinator::new(1, Placement::Pack).unwrap();
    c.scaling.runtimes = Some(Arc::new(scaling.managed_runtimes()));
    for i in 0..6 {
        let mut node = pool.config.node(format!("n{i}"));
        if i > 0 {
            node.labels.insert("zone".into(), "east".into());
        }
        c.register(node).unwrap();
    }
    let closed = pool.gate(None, None, None, NOW, None);
    for id in ["n0", "n1", "n3", "n5"] {
        c.set_scale_gate(id, Some(closed.clone()));
    }
    let mut spec = request(0).spec;
    spec.scheduling
        .required_node
        .push(adx_core::scheduling::LabelSelector {
            match_labels: [("zone".into(), "east".into())].into(),
            ..Default::default()
        });
    let mut excluded = BTreeSet::new();
    for id in ["n2", "n4"] {
        assert_eq!(
            c.best_candidate(&spec, &excluded, None).unwrap(),
            Some((id.into(), 0))
        );
        excluded.insert(id.into());
    }
    assert_eq!(c.best_candidate(&spec, &excluded, None).unwrap(), None);
    c.set_scale_gate("n3", None);
    assert_eq!(
        c.best_candidate(&spec, &excluded, None).unwrap(),
        Some(("n3".into(), 0))
    );
}
