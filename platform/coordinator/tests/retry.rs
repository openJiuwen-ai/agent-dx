use adx_coordinator::{Coordinator, Node, Placement};
use adx_core::{EnvironmentSpec, Error, Resources};
fn spec() -> EnvironmentSpec {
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
        id: "r".into(),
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
#[test]
fn rejected_allocation_retries_another_node_without_leaking_or_overwriting_a_new_generation() {
    let mut m = Coordinator::new(1, Placement::Pack).unwrap();
    for id in ["a", "b"] {
        m.register(Node {
            runtime_classes: vec![
                "runsc".into(),
                "runc".into(),
                "firecracker".into(),
                "r".into(),
                "test-runtime".into(),
            ],
            id: id.into(),
            capacity: spec().resources,
            available: true,
            labels: Default::default(),
            devices: vec![],
        })
        .unwrap();
    }
    m.submit(spec()).unwrap();
    let first = m.schedule(0).unwrap().unwrap();
    m.retry(&first).unwrap();
    assert_eq!(m.retry(&first), Err(Error::Conflict));
    let second = m.schedule(0).unwrap().unwrap();
    assert_ne!(first.node_id, second.node_id);
    assert!(second.generation > first.generation);
    assert_eq!(m.snapshot().environments().len(), 1);
    assert!(m.stats(0).unwrap().cache_hits > 0);
    assert_eq!(m.release(&first), Err(Error::Conflict));
    m.retry(&second).unwrap();
    assert!(m.schedule(0).unwrap().is_none());
    assert!(m.snapshot().environments().is_empty());
    let mut other = spec();
    other.id = "other".into();
    m.submit(other).unwrap();
    assert!(m.schedule(0).unwrap().is_some());
}
