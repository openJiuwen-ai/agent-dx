use super::*;

async fn ready_probe(boot: &mut Boot) {
    let probe = tokio::spawn(async {
        Observation {
            ready: true,
            ..Default::default()
        }
    });
    while !probe.is_finished() {
        tokio::task::yield_now().await;
    }
    boot.stage = Some(Stage::Ready {
        deadline: Instant::now() + Duration::from_secs(5),
        probe: Some(probe),
    });
}

#[tokio::test]
async fn ready_probe_waits_for_current_pid_and_generation_hashes_for_every_bundle_child() {
    let root = tempfile::tempdir().unwrap();
    let base: Deployment = serde_json::from_value(
        json!({"schema_version":1,"package_dir":root.path(),"state_dir":root.path(),
        "redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":1,"stop_timeout_seconds":1,"services":[]}),
    )
    .unwrap();
    let mut boot = Boot::new(&base, Store::new(root.path()));
    boot.state = "starting";
    let mut children: Vec<_> = [Role::Adxlet, Role::Relay]
        .into_iter()
        .map(|role| {
            let mut service = ManagedService::new(
                Process {
                    id: role.name().into(),
                    role,
                    binary: "/bin/sleep".into(),
                    args: vec!["5".into()],
                    env: BTreeMap::new(),
                    admin_socket: None,
                    health_url: None,
                },
                true,
            );
            service.start(root.path(), &base.logging).unwrap();
            service
        })
        .collect();
    for pending in 0..children.len() {
        for child in &mut children {
            child.actual = Some((
                child.child.as_ref().unwrap().id(),
                child.generation,
                "a".repeat(64),
            ));
        }
        for stale in 0..3 {
            let child = &mut children[pending];
            child.actual = match stale {
                0 => None,
                1 => Some((
                    child.child.as_ref().unwrap().id() + 1,
                    child.generation,
                    "a".repeat(64),
                )),
                _ => Some((
                    child.child.as_ref().unwrap().id(),
                    child.generation - 1,
                    "a".repeat(64),
                )),
            };
            ready_probe(&mut boot).await;
            boot.tick(&mut children, root.path()).await.unwrap();
            assert_eq!(boot.state, "starting", "pending {pending}, stale {stale}");
            assert!(children.iter().all(|child| child.restart_suppressed));
        }
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while children.iter().any(|child| child.actual_sha().is_none()) {
            for child in &mut children {
                child.sample_identity().await;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    ready_probe(&mut boot).await;
    boot.tick(&mut children, root.path()).await.unwrap();
    assert_eq!(boot.state, "ready");
    assert!(children.iter().all(|child| !child.restart_suppressed));
    for child in &mut children {
        child.child.as_mut().unwrap().kill().unwrap();
        child.child.as_mut().unwrap().wait().unwrap();
    }
}

#[tokio::test]
async fn status_withholds_ready_during_restarted_child_identity_sampling() {
    let root = tempfile::tempdir().unwrap();
    let base: Deployment = serde_json::from_value(
        json!({"schema_version":1,"package_dir":root.path(),"state_dir":root.path(),
        "redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":1,"stop_timeout_seconds":1,"services":[]}),
    )
    .unwrap();
    let boot = Boot::new(&base, Store::new(root.path()));
    let mut service = ManagedService::new(
        Process {
            id: "node".into(),
            role: Role::Adxlet,
            binary: "/bin/sleep".into(),
            args: vec!["5".into()],
            env: BTreeMap::new(),
            admin_socket: None,
            health_url: None,
        },
        false,
    );
    service.start(root.path(), &base.logging).unwrap();
    service.actual = Some((
        service.child.as_ref().unwrap().id(),
        service.generation,
        "a".repeat(64),
    ));
    let mut children = vec![service];
    assert_eq!(boot.status(&children)["state"], "ready");
    children[0].generation += 1;
    let status = boot.status(&children);
    children[0].child.as_mut().unwrap().kill().unwrap();
    children[0].child.as_mut().unwrap().wait().unwrap();
    assert_eq!(status["components"]["adxlet"]["actual_sha256"], Value::Null);
    assert_eq!(status["state"], "starting");
}

#[test]
fn writer_keeps_the_supervisor_lock_until_blocking_work_really_finishes() {
    let root = tempfile::tempdir().unwrap();
    let guard = crate::supervisor::acquire_lock(root.path()).unwrap();
    let store = Store::new(root.path()).with_lock(guard.file.clone());
    let writer = store.writer();
    drop(store);
    drop(guard);
    assert!(crate::supervisor::acquire_lock(root.path()).is_err());
    drop(writer);
    assert!(crate::supervisor::acquire_lock(root.path()).is_ok());
}

#[test]
fn uppercase_ready_digest_is_a_gc_root_even_when_not_selected() {
    let root = tempfile::tempdir().unwrap();
    let sha = "ab".repeat(32);
    let path = root.path().join("artifacts.yaml");
    fs::write(&path, json!({"components":{},"ready":{"adxlet":{"url":"http://example.test/binary","sha256":sha.to_uppercase()}}}).to_string()).unwrap();
    let directory = root.path().join("artifacts").join(&sha);
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("adxlet"), b"ready").unwrap();
    let manifest = Manifest::load(&path);
    let roots = manifest.roots().unwrap();
    assert!(roots.contains(&sha));
    let result = Store::new(root.path()).gc(Some(roots), false);
    assert!(!result.skipped);
    assert!(result.removed_sha256.is_empty());
    assert!(directory.exists());
}

#[tokio::test]
async fn readiness_timeout_consumes_only_two_attempts_and_unconfirmed_reap_forbids_fallback() {
    use std::os::unix::fs::PermissionsExt;
    for lose_reap in [false, true] {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("bin")).unwrap();
        let binary = root.path().join("bin/adxlet");
        fs::write(
            &binary,
            format!(
                "#!/bin/sh\necho spawn >> '{}'\nexec sleep 30\n",
                root.path().join("spawns").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o755)).unwrap();
        let manifest = root.path().join("artifacts.yaml");
        fs::write(&manifest, "components: {}\nready: {}\n").unwrap();
        let base: Deployment = serde_json::from_value(json!({"schema_version":1,"package_dir":root.path(),"state_dir":root.path(),"artifacts_file":manifest,
            "redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":1,"stop_timeout_seconds":1,
            "services":[{"id":"node","role":"adxlet","config":{"node_id":"node","proxy_mode":"standalone"}}]})).unwrap();
        let mut boot = Boot::new(&base, Store::new(root.path()));
        boot.ready_timeout = Duration::from_millis(60);
        let mut children = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                boot.tick(&mut children, root.path()).await.unwrap();
                if lose_reap && matches!(boot.stage, Some(Stage::Ready { .. })) {
                    let child = children[0].child.as_mut().unwrap();
                    child.kill().unwrap();
                    child.wait().unwrap();
                    boot.fail(
                        BootError::new("adxlet", "FixtureReapLost", "child ownership unknown"),
                        &mut children,
                    );
                }
                if !boot.busy() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(boot.state, "failed");
        assert!(children.iter().all(|s| s.restart_suppressed));
        if lose_reap {
            assert!(!boot.fallback_attempt);
        } else {
            assert_eq!(
                fs::read_to_string(root.path().join("spawns"))
                    .unwrap()
                    .lines()
                    .count(),
                2
            );
        }
        for _ in 0..3 {
            boot.tick(&mut children, root.path()).await.unwrap();
        }
        assert!(!boot.busy());
    }
}

#[test]
fn manifest_is_loose_but_known_entries_are_typed_and_groups_are_independent() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("artifacts.yaml");
    fs::write(&path, format!("future: true\ncomponents:\n  unknown: nonsense\n  adxlet: {{url: 'http://example.test/a', sha256: '{}', future: [1]}}\nready: {{}}\n", "AB".repeat(32))).unwrap();
    let manifest = Manifest::load(&path);
    assert_eq!(
        manifest.components.unwrap().0[&Role::Adxlet].sha256,
        "ab".repeat(32)
    );
    assert!(manifest.ready.unwrap().unwrap().0.is_empty());
    fs::write(&path, "components: {}\n").unwrap();
    assert!(Manifest::load(&path).ready.is_none());
    for invalid in [
        "{url: 'http://example.test'}",
        "{sha256: x}",
        "{url: 5, sha256: 4}",
        "null",
        "{url: 'http://example.test', sha256: x, env: {A: 4}}",
    ] {
        fs::write(
            &path,
            format!("components: {{adxlet: {invalid}}}\nready: {{}}\n"),
        )
        .unwrap();
        let manifest = Manifest::load(&path);
        assert!(manifest.components.is_err());
        assert!(manifest.ready.unwrap().is_ok());
        assert!(Manifest::load(&path).roots().is_none());
    }
    fs::write(
        &path,
        format!(
            "components:\n  relay: {{url: 'http://example.test', sha256: '{}', config: null}}\n",
            "a".repeat(64)
        ),
    )
    .unwrap();
    let error = Manifest::load(&path).components.err().unwrap();
    assert_eq!(error.code, "UnsupportedConfig");
    assert!(error.message.contains("env"));
    fs::write(&path, "ready: null\n").unwrap();
    assert!(Manifest::load(&path).ready.unwrap().is_err());
}

#[test]
fn cold_readiness_accepts_isolated_nodes_but_checks_all_identity_and_recovery_fields() {
    let ready = pb::InspectResponse {
        node_id: "node".into(),
        session_id: "fresh".into(),
        observed_pod_uid: "pod".into(),
        authority_initialized: true,
        lifecycle_ready: true,
        recovery_complete: true,
        relay_takeover_complete: true,
        bootstrap_isolated: true,
        accepting_allocations: false,
        ..Default::default()
    };
    assert!(cold_ready(&ready, "node", "pod"));
    assert!(!cold_ready(&ready, "other", "pod"));
    assert!(!cold_ready(&ready, "node", "other"));
    for case in 0..8 {
        let mut node = ready.clone();
        match case {
            0 => node.session_id.clear(),
            1 => node.authority_initialized = false,
            2 => node.authority_reconciling = true,
            3 => node.lifecycle_ready = false,
            4 => node.recovery_complete = false,
            5 => node.relay_takeover_complete = false,
            6 => node.exiting = true,
            _ => node.last_recovery_error = "secret".into(),
        }
        assert!(!cold_ready(&node, "node", "pod"));
    }
}

#[tokio::test]
async fn invalid_target_and_ready_fail_once_and_remain_serving_without_restart_loop() {
    let root = tempfile::tempdir().unwrap();
    let manifest = root.path().join("artifacts.yaml");
    fs::write(
        &manifest,
        "components: {adxlet: {url: secret}}\nready: {relay: {config: secret}}\n",
    )
    .unwrap();
    let base: Deployment = serde_json::from_value(json!({"schema_version":1,"package_dir":root.path(),"state_dir":root.path(),
        "artifacts_file":manifest,"redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":1,"stop_timeout_seconds":1,"services":[]})).unwrap();
    let mut boot = Boot::new(&base, Store::new(root.path()));
    let mut children = Vec::new();
    for _ in 0..100 {
        boot.tick(&mut children, root.path()).await.unwrap();
        if !boot.busy() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(boot.state, "failed");
    assert!(boot.fallback_attempt);
    assert!(children.is_empty());
    assert!(!boot.busy());
    for _ in 0..3 {
        boot.tick(&mut children, root.path()).await.unwrap();
    }
    assert_eq!(boot.state, "failed");
    assert!(!boot.status(&children).to_string().contains("secret"));
}
