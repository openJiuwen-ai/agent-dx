use super::*;
use crate::{
    storage::{StoredEnvironment, StoredNode, StoredSnapshot},
    Coordinator, Placement,
};
use adx_core::scheduling::{DeviceAllocation, DeviceKind};
use std::time::Instant;

fn worker(id: &str, gpu: bool) -> Node {
    Node {
        id: id.into(),
        capacity: Resources {
            cpu_millis: 100001,
            memory_bytes: 100001,
            disk_bytes: 100001,
        },
        available: true,
        runtime_classes: vec!["runc".into()],
        labels: Default::default(),
        devices: if gpu {
            (0..2)
                .map(|id| Device {
                    id,
                    kind: DeviceKind::Gpu,
                    model: "card".into(),
                    healthy: true,
                })
                .collect()
        } else {
            vec![]
        },
    }
}

fn request(card: Option<u32>) -> (EnvironmentSpec, Assignment) {
    let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"probe","tenant_id":"t","image":"i","runtime_class":"runc","priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":1}
    }))
    .unwrap();
    if card.is_some() {
        spec.scheduling.devices.push(DeviceRequest {
            kind: DeviceKind::Gpu,
            model: None,
            count: 1,
        });
    }
    let assignment = Assignment {
        environment_id: spec.id.clone(),
        node_id: "n0".into(),
        shard_id: 0,
        generation: 1,
        devices: card
            .map(|id| DeviceAllocation {
                id,
                kind: DeviceKind::Gpu,
                model: "card".into(),
            })
            .into_iter()
            .collect(),
    };
    (spec, assignment)
}

fn fixture(nodes: usize, count: usize, gpu: bool) -> StoredSnapshot {
    let mut saved = StoredSnapshot {
        shard_count: 1,
        generation: u64::try_from(nodes * count).unwrap(),
        revision: 1,
        nodes: BTreeMap::new(),
        environments: BTreeMap::new(),
    };
    let plain = request(None);
    let occupied = request(Some(0));
    for n in 0..nodes {
        let node = format!("n{n}");
        saved.nodes.insert(
            node.clone(),
            StoredNode {
                node: worker(&node, gpu),
                shard_id: 0,
                address: format!("{node}:1"),
                proxy_address: format!("{node}:2"),
                session: Some(crate::storage::NodeSession {
                    id: node.clone(),
                    sequence: 1,
                    routable: true,
                }),
                scheduling_paused: false,
                checkpoint_scopes: Default::default(),
                checkpoint_gc_fenced: false,
                retirement: None,
                last_incident_id: None,
                upgrade_pause: None,
            },
        );
        for i in 0..count {
            let (mut spec, mut assignment) = if gpu && i == 0 { &occupied } else { &plain }.clone();
            spec.id = format!("{node}-{i:06}");
            assignment.environment_id.clone_from(&spec.id);
            assignment.node_id.clone_from(&node);
            assignment.generation = u64::try_from(n * count + i + 1).unwrap();
            saved.environments.insert(
                spec.id.clone(),
                StoredEnvironment {
                    creation_generation: assignment.generation,
                    spec,
                    assignment,
                    result: None,
                    creation: None,
                    last_interruption: None,
                    volume_execution: None,
                    resume: None,
                    failed_since_unix_seconds: None,
                    recovery: None,
                    invalidated: false,
                },
            );
        }
    }
    saved
}

#[test]
#[ignore = "in-memory ledger scale measurement, see coordinator-standby.md"]
fn ledger_scale() {
    // control-rpc also runs ignored library tests. Use a small valid rebuild by default.
    let size = |key, fallback| std::env::var(key).map_or(fallback, |v| v.parse::<usize>().unwrap());
    let (nodes, count, gpu) = (
        size("ADX_LEDGER_NODES", 1),
        size("ADX_LEDGER_HELD", 100),
        size("ADX_LEDGER_GPU", 0) == 1,
    );
    let mode = std::env::var("ADX_LEDGER_MODE").unwrap_or_else(|_| "full".into());
    let start = Instant::now();
    let saved = fixture(nodes, count, gpu);
    eprintln!(
        "{mode} nodes={nodes} held={count} gpu={gpu} prep={:?}",
        start.elapsed()
    );
    let mut c = Coordinator::new(1, Placement::Pack).unwrap();
    if mode == "full" {
        let t = Instant::now();
        c = Coordinator::restore(&saved, Placement::Pack).unwrap();
        eprintln!("full={:?}", t.elapsed());
        assert_eq!(c.snapshot.environments().len(), saved.environments.len());
        for (id, env) in &saved.environments {
            assert_eq!(c.snapshot.environments()[id].spec, env.spec);
            assert_eq!(
                c.snapshot.environments()[id].node_id,
                env.assignment.node_id
            );
        }
    } else {
        for n in saved.nodes.values() {
            c.register(n.node.clone()).unwrap();
        }
        let shard = &mut c.shards[0];
        if mode == "shard" {
            let t = Instant::now();
            for env in saved.environments.values() {
                shard.restore(&env.spec, &env.assignment).unwrap();
            }
            eprintln!("shard={:?}", t.elapsed());
        } else {
            // Populate only the node ledgers for steady-state samples, so a slow
            // rebuild cannot hide the cost of a single claim at 100k.
            assert_eq!(mode, "single");
            for (id, env) in &saved.environments {
                let mut r = shard.nodes[&env.assignment.node_id].resources();
                r.scalar.restore(id, env.spec.resources).unwrap();
                r.devices.restore(id, &env.assignment.devices).unwrap();
                r.generations.insert(id.clone(), env.assignment.generation);
                shard.assigned.insert(id.clone(), env.assignment.clone());
            }
            let (spec, mut a) = request(gpu.then_some(1));
            a.generation = saved.generation + 1;
            for _ in 0..21 {
                let t = Instant::now();
                assert!(c.local_candidate(&spec, "n0", &a.devices).unwrap());
                let candidate = t.elapsed();
                let t = Instant::now();
                c.accept_claim(&spec, &a).unwrap();
                let claim = t.elapsed();
                c.release(&a).unwrap();
                let t = Instant::now();
                c.submit(spec.clone()).unwrap();
                let central = c.schedule(0).unwrap().unwrap();
                let schedule = t.elapsed();
                assert_eq!(central.devices, a.devices);
                c.release(&central).unwrap();
                eprintln!(
                    "ns candidate={} claim={} central={}",
                    candidate.as_nanos(),
                    claim.as_nanos(),
                    schedule.as_nanos()
                );
            }
        }
    }
    let shard = &c.shards[0];
    assert_eq!(shard.assigned.len(), saved.environments.len());
    for (id, env) in &saved.environments {
        assert_eq!(shard.assignment(id), Some(&env.assignment));
        let r = shard.nodes[&env.assignment.node_id].resources();
        assert!(r.scalar.contains(id));
        assert_eq!(r.devices.held(id), Some(env.assignment.devices.as_slice()));
        assert_eq!(r.generations.get(id), Some(&env.assignment.generation));
    }
    for (id, n) in &saved.nodes {
        let r = shard.nodes[id].resources();
        let used = u64::try_from(count).unwrap();
        assert_eq!(
            r.scalar.used(),
            Resources {
                cpu_millis: used,
                memory_bytes: used,
                disk_bytes: used
            }
        );
        assert_eq!(r.free_devices.as_ref(), &n.node.devices[usize::from(gpu)..]);
    }
}

#[test]
fn failed_release_keeps_scalar_and_generation_until_both_entries_exist() {
    let mut shard = ShardScheduler::new(Arc::new(Framework::builtin(Placement::Pack)));
    shard.register(worker("n0", false)).unwrap();
    let (spec, a) = request(None);
    shard.restore(&spec, &a).unwrap();
    shard.nodes["n0"]
        .resources()
        .devices
        .release(&spec.id)
        .unwrap();
    assert_eq!(shard.release(&a), Err(Error::NotFound));
    assert_eq!(shard.assignment(&spec.id), Some(&a));
    {
        let mut r = shard.nodes["n0"].resources();
        assert_eq!(r.scalar.used(), spec.resources);
        assert_eq!(r.generations[&spec.id], a.generation);
        r.devices.restore(&spec.id, &[]).unwrap();
    }
    shard.release(&a).unwrap();
    assert_eq!(
        shard.nodes["n0"].resources().scalar.used(),
        Resources::default()
    );
}

#[test]
fn candidate_is_read_only_and_stale_release_cannot_free_a_replacement() {
    let mut c = Coordinator::new(1, Placement::Pack).unwrap();
    c.register(worker("n0", true)).unwrap();
    let (spec, mut a) = request(Some(0));
    let before = c.snapshot();
    for _ in 0..2 {
        assert!(c.local_candidate(&spec, "n0", &a.devices).unwrap());
        assert_eq!(c.node_devices("n0").unwrap().1.len(), 2);
    }
    c.accept_claim(&spec, &a).unwrap();
    c.accept_claim(&spec, &a).unwrap();
    assert!(before.environments().is_empty());
    assert!(c.local_candidate(&spec, "n0", &a.devices).unwrap());
    assert_eq!(
        c.local_candidate(&spec, "n0", &request(Some(1)).1.devices),
        Err(Error::Conflict)
    );
    let mut other = spec.clone();
    other.id = "other".into();
    assert!(!c.local_candidate(&other, "n0", &a.devices).unwrap());
    let mut conflict = a.clone();
    conflict.environment_id.clone_from(&other.id);
    assert_eq!(
        c.restore_assignment(&other, &conflict),
        Err(Error::Conflict)
    );
    assert!(!c.requests.contains_key(&other.id));
    assert_eq!(c.snapshot().environments().len(), 1);
    let resources = Arc::clone(&c.shards[0].nodes["n0"].resources);
    let late = WorkerRelease {
        resources: Arc::clone(&resources),
        assignment: a.clone(),
    };
    // A late terminal commit is first discovered on claim replay.
    c.retire_claim(&spec.id).unwrap();
    c.retire_claim(&spec.id).unwrap();
    c.forget_deleted(&spec.id).unwrap();
    assert_eq!(
        lock_resources(&resources).scalar.used(),
        Resources::default()
    );
    assert_eq!(c.node_devices("n0").unwrap().1.len(), 2);
    a.generation += 1;
    c.restore_assignment(&spec, &a).unwrap();
    assert_eq!(
        std::thread::spawn(move || late.apply()).join().unwrap(),
        Err(Error::Conflict)
    );
    {
        let r = lock_resources(&resources);
        assert_eq!(r.scalar.used(), spec.resources);
        assert_eq!(r.generations.len(), 1);
        assert_eq!(r.generations[&spec.id], a.generation);
        assert_eq!(r.free_devices.len(), 1);
        assert_eq!(r.free_devices[0].id, 1);
    }
    c.release(&a).unwrap();
    assert_eq!(c.node_devices("n0").unwrap().1.len(), 2);
    assert_eq!(
        lock_resources(&resources).scalar.used(),
        Resources::default()
    );
}

#[test]
fn policy_rejection_precedes_invalid_device_assignment() {
    let mut c = Coordinator::new(1, Placement::Pack).unwrap();
    let mut n = worker("n0", true);
    n.available = false;
    let (spec, a) = request(None);
    let invalid = request(Some(1)).1.devices;
    c.register(n.clone()).unwrap();
    assert!(!c.local_candidate(&spec, &a.node_id, &invalid).unwrap());
    n.available = true;
    c.register(n).unwrap();
    assert!(matches!(
        c.local_candidate(&spec, &a.node_id, &invalid),
        Err(Error::Invalid(_))
    ));
}
