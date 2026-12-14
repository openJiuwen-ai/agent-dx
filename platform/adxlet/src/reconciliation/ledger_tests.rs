use super::{node, record};
use adx_core::{
    scheduling::{Device, DeviceAllocation, DeviceKind, DeviceRequest},
    EnvironmentRecord, Resources,
};
use std::time::{Duration, Instant};

fn gpu_record() -> EnvironmentRecord {
    let mut r = record(1, true);
    r.spec.scheduling.devices.push(DeviceRequest {
        kind: DeviceKind::Gpu,
        model: None,
        count: 1,
    });
    r.assignment.devices.push(DeviceAllocation {
        kind: DeviceKind::Gpu,
        id: 0,
        model: "card".into(),
    });
    r
}

fn card() -> Device {
    Device {
        kind: DeviceKind::Gpu,
        id: 0,
        model: "card".into(),
        healthy: true,
    }
}

#[test]
#[ignore = "in-memory ledger scale measurement, see coordinator-standby.md"]
fn ledger_scale() {
    let count = std::env::var("ADX_LEDGER_HELD").map_or(100, |v| v.parse::<u64>().unwrap());
    let gpu = std::env::var("ADX_LEDGER_GPU").is_ok_and(|v| v == "1");
    let (n, _) = node();
    let r = if gpu { gpu_record() } else { record(1, true) };
    let spec = &r.spec;
    let a = &r.assignment;
    let ttl = Duration::from_secs(3600);
    n.update_capacity(
        Resources {
            cpu_millis: count + 1,
            memory_bytes: count + 1,
            disk_bytes: 0,
        },
        ttl,
    )
    .unwrap();
    if gpu {
        n.update_devices(vec![card()], ttl).unwrap();
    }
    let admission = &n.services.admission;
    {
        let mut guard = admission.lock().unwrap();
        for i in 0..count {
            let id = format!("prior-{i}");
            guard.ledger.restore(&id, spec.resources).unwrap();
            guard.devices.restore(&id, &[]).unwrap();
        }
    }
    let before = n.used();
    assert_eq!(before.cpu_millis, count);
    for _ in 0..21 {
        let t = Instant::now();
        let mut guard = admission.lock().unwrap();
        let wait = t.elapsed();
        let t = Instant::now();
        guard.reserve(&r.runtime.id, spec, a).unwrap();
        let reserve = t.elapsed();
        let t = Instant::now();
        guard.release(&r.runtime.id).unwrap();
        let release = t.elapsed();
        drop(guard);
        let hold = n.reserve_local(spec).unwrap();
        let t = Instant::now();
        assert!(n.adopt_local(spec, a).unwrap());
        let adopt = t.elapsed();
        n.release_local(&spec.id, &hold).unwrap();
        admission.lock().unwrap().release(&r.runtime.id).unwrap();
        let t = Instant::now();
        n.restore_execution(&r, "actual-runtime").unwrap();
        let restore = t.elapsed();
        let mut guard = admission.lock().unwrap();
        assert_eq!(guard.ledger.used().cpu_millis, count + 1);
        assert_eq!(guard.devices.allocated().count(), usize::from(gpu));
        guard.release("actual-runtime").unwrap();
        assert_eq!(guard.ledger.used(), before);
        assert_eq!(guard.devices.available(), guard.devices.inventory());
        eprintln!(
            "ns wait={} reserve={} release={} adopt={} restore={}",
            wait.as_nanos(),
            reserve.as_nanos(),
            release.as_nanos(),
            adopt.as_nanos(),
            restore.as_nanos()
        );
    }
    let mut guard = admission.lock().unwrap();
    for i in 0..count {
        guard.release(&format!("prior-{i}")).unwrap();
    }
    assert_eq!(guard.ledger.used(), Resources::default());
}

#[test]
fn failed_adoption_preserves_token_and_fallback_releases_only_the_hold() {
    use adx_core::Error;
    let (n, _) = node();
    let r = gpu_record();
    n.update_devices(vec![card()], Duration::from_secs(60))
        .unwrap();
    let hold = n.reserve_local(&r.spec).unwrap();
    let token = hold.token.as_ref().unwrap();
    let admission = &n.services.admission;
    admission
        .lock()
        .unwrap()
        .devices
        .restore(&r.runtime.id, &[])
        .unwrap();
    assert_eq!(n.adopt_local(&r.spec, &r.assignment), Err(Error::Conflict));
    assert_eq!(n.reserve_local(&r.spec).unwrap().token, hold.token);
    {
        let mut g = admission.lock().unwrap();
        assert!(g.ledger.contains(token));
        assert!(!g.ledger.contains(&r.runtime.id));
        assert_eq!(g.ledger.used(), r.spec.resources);
        assert!(g.devices.available().is_empty());
        g.devices.release(&r.runtime.id).unwrap();
    }
    let mut different = r.assignment.clone();
    different.devices[0].id += 1;
    assert!(!n.adopt_local(&r.spec, &different).unwrap());
    assert_eq!(n.used(), Resources::default());
    let next = n.reserve_local(&r.spec).unwrap();
    assert_ne!(hold.token, next.token);
    n.release_local(&r.spec.id, &hold).unwrap();
    n.update_devices(vec![], Duration::from_secs(60)).unwrap();
    assert!(n.adopt_local(&r.spec, &r.assignment).unwrap());
    assert!(!n.adopt_local(&r.spec, &r.assignment).unwrap());
    let mut g = admission.lock().unwrap();
    assert_eq!(g.devices.allocated().count(), 1);
    assert_eq!(g.ledger.used(), r.spec.resources);
    g.release(&r.runtime.id).unwrap();
    assert_eq!(g.devices.allocated().count(), 0);
    assert_eq!(g.ledger.used(), Resources::default());
}

#[test]
fn simultaneous_local_claims_cannot_share_one_card() {
    use std::sync::Barrier;
    let (n, _) = node();
    n.update_devices(vec![card()], Duration::from_secs(60))
        .unwrap();
    let start = Barrier::new(2);
    let mut a = gpu_record().spec;
    let b = a.clone();
    a.id = "peer".into();
    let results = std::thread::scope(|scope| {
        let reserve = |s: &adx_core::EnvironmentSpec| {
            start.wait();
            n.reserve_local(s)
        };
        let first = &a;
        let peer = scope.spawn(move || reserve(first));
        let local = reserve(&b);
        [peer.join().unwrap(), local]
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(n.used(), a.resources);
    for (s, result) in [a, b].into_iter().zip(results) {
        match result {
            Ok(hold) => n.release_local(&s.id, &hold).unwrap(),
            Err(e) => assert_eq!(e, adx_core::Error::NoCapacity),
        }
    }
    assert_eq!(n.used(), Resources::default());
    assert_eq!(
        n.services.admission.lock().unwrap().devices.available(),
        vec![card()]
    );
}

#[test]
fn isolation_while_waiting_for_admission_rejects_local_hold() {
    check_upgrade_during_admission(false);
}

#[test]
fn a_new_verified_task_requires_its_own_local_create_record() {
    check_upgrade_during_admission(true);
}

fn check_upgrade_during_admission(replace_task: bool) {
    use crate::upgrade::NodeControl;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let (n, _) = node();
    let n = n
        .with_upgrade_control(root.path().join("gate.json"), "s".into())
        .unwrap();
    n.update_devices(vec![card()], Duration::from_secs(60))
        .unwrap();
    let mut control = NodeControl {
        task_id: "upgrade".into(),
        epoch: 1,
        node_session_id: "s".into(),
        revision: 1,
        phase: "verified".into(),
        ..Default::default()
    };
    let gate = &n.services.upgrade;
    rt.block_on(gate.apply(control.clone())).unwrap();
    let spec = gpu_record().spec;
    std::thread::scope(|scope| {
        let ledger = n.services.admission.lock().unwrap();
        let create = scope.spawn(|| n.reserve_local(&spec));
        // The durable marker proves this request passed the first upgrade check.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !gate.may_have_executed().unwrap() {
            assert!(
                Instant::now() < deadline,
                "local create did not reach admission"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        control.phase = "isolated".into();
        control.revision += 1;
        rt.block_on(n.apply_registration_upgrade_control(control.clone()))
            .unwrap();
        if replace_task {
            control.phase = "released".into();
            control.revision += 1;
            rt.block_on(gate.apply(control.clone())).unwrap();
            control.task_id = "next".into();
            control.phase = "verified".into();
            rt.block_on(gate.apply(control)).unwrap();
            assert!(gate.accepting_allocations());
            assert!(!gate.may_have_executed().unwrap());
        }
        drop(ledger);
        assert!(matches!(
            create.join().unwrap(),
            Err(adx_core::Error::Unavailable(_))
        ));
    });
    assert!(n.local_holds.lock().unwrap().is_empty());
    assert_eq!(n.used(), Resources::default());
    assert_eq!(
        n.services.admission.lock().unwrap().devices.available(),
        vec![card()]
    );
    if replace_task {
        let hold = n.reserve_local(&spec).unwrap();
        assert!(gate.may_have_executed().unwrap());
        n.release_local(&spec.id, &hold).unwrap();
        assert_eq!(n.used(), Resources::default());
    }
}
