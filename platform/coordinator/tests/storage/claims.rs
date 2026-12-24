use super::*;
use adx_coordinator::storage::{ClaimOutcome, LocalClaim, NodeSession};

async fn claimant(s: &adx_coordinator::storage::Session, id: &str) -> LocalClaim {
    s.register_session(
        node(id),
        "127.0.0.1:9000".into(),
        "127.0.0.1:9001".into(),
        Some(NodeSession {
            id: format!("boot-{id}"),
            sequence: 1,
            routable: true,
        }),
    )
    .await
    .unwrap();
    LocalClaim {
        resource_policy: None,
        request_id: String::new(),
        node_id: id.into(),
        node_session_id: format!("boot-{id}"),
        devices: vec![],
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn competing_local_claims_return_one_owner_and_replay_without_mutation() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(2).await.unwrap();
    let a = claimant(&s, "a").await;
    let b = claimant(&s, "b").await;
    let (x, y) = tokio::join!(s.claim(spec("i"), &a), s.claim(spec("i"), &b));
    let x = x.unwrap();
    let y = y.unwrap();
    assert_ne!(
        matches!(x, ClaimOutcome::Owned(_)),
        matches!(y, ClaimOutcome::Owned(_))
    );
    assert_eq!(x.record(), y.record());
    let stored = s.get("i").await.unwrap();
    assert_eq!(x.record(), &stored);
    let before = s.snapshot().await.unwrap();
    assert_eq!(s.claim(spec("i"), &a).await.unwrap(), x);
    assert_eq!(s.claim(spec("i"), &b).await.unwrap(), y);
    assert_eq!(s.snapshot().await.unwrap(), before);
    assert!(before.routes().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn pending_claim_replays_admitted_resource_policy() {
    use adx_observability::trace::Trace;
    use adx_protocol::control::{CreationResourcePolicy, ResourceOversubscription};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let policy = |cpu| {
        Some(
            CreationResourcePolicy {
                ratios: Some(ResourceOversubscription {
                    cpu,
                    memory: 1.0,
                    disk: 1.0,
                }),
                request_resources_digest: vec![1; 32],
            }
            .try_into()
            .unwrap(),
        )
    };
    let first = LocalClaim {
        request_id: "same-request".into(),
        resource_policy: policy(2.0),
        ..claimant(&session, "a").await
    };
    let mut original = spec("pending-policy");
    original.execution.limits.cpu_millis = 200;
    let owned = session.claim(original.clone(), &first).await.unwrap();
    let mut retry = LocalClaim {
        resource_policy: policy(4.0),
        ..first.clone()
    };
    let mut normalized = original.clone();
    normalized.resources.cpu_millis = 50;
    let outcomes = session
        .claim_batch(vec![(normalized.clone(), retry.clone())])
        .await
        .unwrap();
    assert_eq!(outcomes, vec![Ok(owned.clone())]);
    retry.request_id = "different-request".into();
    assert_eq!(
        session.claim(normalized, &retry).await,
        Err(Error::Conflict)
    );
    let durable = session.get(&original.id).await.unwrap();
    assert_eq!(&durable, owned.record());
    assert_eq!(
        durable.creation.unwrap().resource_policy,
        first.resource_policy
    );

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let record = running(original, owned.record().assignment.clone());
    for span in ["first-publication", "replayed-publication"] {
        Trace::child(span)
            .run_result(session.publish_initial(record.clone(), &first.request_id, "boot-a"))
            .await
            .unwrap();
    }
    let spans = exporter.get_finished_spans().unwrap();
    let attributes = |name: &str| {
        &spans
            .iter()
            .find(|span| span.name == name)
            .unwrap()
            .attributes
    };
    for (key, value) in [
        ("environment.id", "pending-policy"),
        ("resource.oversubscription.state", "enabled"),
        ("resource.oversubscription.cpu", "2"),
        ("resource.request.cpu_millis", "100"),
        ("resource.limit.cpu_millis", "200"),
        ("resource.limit.memory_bytes", "128"),
    ] {
        assert!(attributes("first-publication").iter().any(|attribute| {
            attribute.key.as_str() == key && attribute.value.to_string() == value
        }));
    }
    assert!(!attributes("replayed-publication")
        .iter()
        .any(|attribute| attribute.key.as_str() == "resource.oversubscription.state"));
    provider.shutdown().unwrap();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn same_node_concurrent_claims_share_assignment_but_changed_specs_conflict() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    let (x, y) = tokio::join!(s.claim(spec("i"), &a), s.claim(spec("i"), &a));
    let x = x.unwrap();
    assert!(matches!(x, ClaimOutcome::Owned(_)));
    assert_eq!(x, y.unwrap());
    let before = s.snapshot().await.unwrap();
    for change_tenant in [false, true] {
        let mut changed = spec("i");
        if change_tenant {
            changed.tenant_id = "other".into();
        } else {
            changed.image = "other".into();
        }
        assert_eq!(s.claim(changed, &a).await, Err(Error::Conflict));
    }
    assert_eq!(s.snapshot().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn claims_fence_old_coordinator_node_sessions_and_closed_admission() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    s.claim(spec("i"), &a).await.unwrap();
    let mut stale = a.clone();
    stale.node_session_id = "stale".into();
    assert_eq!(s.claim(spec("i"), &stale).await, Err(Error::Conflict));
    assert_eq!(s.claim(spec("new"), &stale).await, Err(Error::Conflict));
    s.register_session(
        node("a"),
        "127.0.0.1:9000".into(),
        "127.0.0.1:9001".into(),
        Some(NodeSession {
            id: a.node_session_id.clone(),
            sequence: 2,
            routable: false,
        }),
    )
    .await
    .unwrap();
    assert!(matches!(
        s.claim(spec("new"), &a).await,
        Err(Error::Unavailable(_))
    ));
    assert!(matches!(
        s.claim(spec("i"), &a).await,
        Err(Error::Unavailable(_))
    ));
    let next = db.begin(1).await.unwrap();
    assert_eq!(s.claim(spec("i"), &a).await, Err(Error::Conflict));
    assert_eq!(next.get("i").await.unwrap().assignment.node_id, "a");
    assert_eq!(next.get("new").await, Err(Error::NotFound));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn completed_or_invalidated_claims_only_return_existing_results() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    let b = claimant(&s, "b").await;
    let first = s.claim(spec("i"), &a).await.unwrap();
    let r = running(spec("i"), first.record().assignment.clone());
    s.commit(r.clone()).await.unwrap();
    for c in [&a, &b] {
        let answer = s.claim(spec("i"), c).await.unwrap();
        assert!(matches!(answer, ClaimOutcome::Existing(_)));
        assert_eq!(answer.record().result, Some(r.clone()));
    }
    s.invalidate_node("a", &a.node_session_id).await.unwrap();
    let before = s.snapshot().await.unwrap();
    let answer = s.claim(spec("i"), &b).await.unwrap();
    assert!(matches!(answer, ClaimOutcome::Existing(_)));
    assert!(answer.record().invalidated);
    assert_eq!(s.snapshot().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn local_claim_and_scheduler_reservation_cannot_create_two_owners() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    claimant(&s, "b").await;
    let candidate = Assignment {
        environment_id: "i".into(),
        node_id: "b".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    let (local, central) = tokio::join!(s.claim(spec("i"), &a), s.reserve(spec("i"), candidate));
    let local = local.unwrap();
    let stored = s.get("i").await.unwrap();
    assert_eq!(local.record(), &stored);
    match central {
        Ok(central) => {
            assert_eq!(central, stored);
            assert!(matches!(local, ClaimOutcome::Existing(_)));
        }
        Err(error) => {
            assert_eq!(error, Error::Conflict);
            assert!(matches!(local, ClaimOutcome::Owned(_)));
        }
    }
    assert_eq!(s.snapshot().await.unwrap().environments.len(), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn lost_claim_reply_can_be_queried_and_retried_after_redis_restart() {
    let mut rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    // Discard the acknowledgement as a caller would after losing its response.
    s.claim(spec("i"), &a).await.unwrap();
    let before = s.snapshot().await.unwrap();
    rig.crash();
    assert!(matches!(
        s.claim(spec("i"), &a).await,
        Err(Error::Unavailable(_))
    ));
    rig.start().await;
    let answer = s.claim(spec("i"), &a).await.unwrap();
    assert!(matches!(answer, ClaimOutcome::Owned(_)));
    assert_eq!(answer.record(), &s.get("i").await.unwrap());
    assert_eq!(s.snapshot().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn concurrent_claims_allocate_exact_generations_above_lua_integer_precision() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    let high = (1_u64 << 53) + 7;
    s.reserve(
        spec("seed"),
        Assignment {
            environment_id: "seed".into(),
            node_id: "a".into(),
            shard_id: 0,
            generation: high,
            devices: vec![],
        },
    )
    .await
    .unwrap();
    let (x, y) = tokio::join!(s.claim(spec("x"), &a), s.claim(spec("y"), &a));
    let mut generations = [
        x.unwrap().record().assignment.generation,
        y.unwrap().record().assignment.generation,
    ];
    generations.sort();
    assert_eq!(generations[1], generations[0] + 1);
    assert_eq!(generations[0] >> 32, s.epoch());
    assert_eq!(s.get("seed").await.unwrap().assignment.generation, high);
    assert_eq!(s.snapshot().await.unwrap().generation, high);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn batched_local_claims_allocate_one_contiguous_generation_range() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    let before = s.snapshot().await.unwrap();
    let claims: Vec<_> = (0..128)
        .map(|index| (spec(&format!("batch-{index}")), a.clone()))
        .collect();

    let outcomes = s.claim_batch(claims).await.unwrap();

    assert_eq!(outcomes.len(), 128);
    assert!(outcomes
        .iter()
        .all(|outcome| matches!(outcome, Ok(ClaimOutcome::Owned(_)))));
    let mut generations: Vec<_> = outcomes
        .into_iter()
        .map(|outcome| outcome.unwrap().record().assignment.generation)
        .collect();
    generations.sort_unstable();
    let base = s.epoch() << 32;
    assert_eq!(generations.first(), Some(&(base + 1)));
    assert_eq!(generations.last(), Some(&(base + 128)));
    let after = s.snapshot().await.unwrap();
    assert_eq!(after.generation, base + 128);
    // One atomic batch publishes one cursor containing all 128 committed values.
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(after.environments.len(), 128);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn batched_claim_replay_compares_native_scheduling_labels() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await.unwrap();
    let candidate = claimant(&session, "a").await;
    let mut labeled = spec("label-replay");
    labeled
        .scheduling
        .labels
        .insert("project".into(), "alpha".into());
    session.claim(labeled, &candidate).await.unwrap();

    let outcomes = session
        .claim_batch(vec![(spec("label-replay"), candidate)])
        .await
        .unwrap();
    assert!(matches!(outcomes.as_slice(), [Err(Error::Conflict)]));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn device_choice_is_part_of_owned_replay_and_bad_claims_do_not_consume_generation() {
    use adx_core::scheduling::{DeviceAllocation, DeviceKind, DeviceRequest};
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let mut a = claimant(&s, "a").await;
    let b = claimant(&s, "b").await;
    let mut request = spec("gpu");
    request.scheduling.devices = vec![DeviceRequest {
        kind: DeviceKind::Gpu,
        model: Some("test".into()),
        count: 1,
    }];
    let before = s.snapshot().await.unwrap();
    assert!(s.claim(request.clone(), &a).await.is_err());
    assert_eq!(s.snapshot().await.unwrap(), before);
    a.devices = vec![DeviceAllocation {
        kind: DeviceKind::Gpu,
        model: "test".into(),
        id: 0,
    }];
    let first = s.claim(request.clone(), &a).await.unwrap();
    a.devices[0].id = 1;
    assert_eq!(s.claim(request.clone(), &a).await, Err(Error::Conflict));
    let mut b = b;
    b.devices = a.devices;
    let other = s.claim(request, &b).await.unwrap();
    assert!(matches!(other, ClaimOutcome::Existing(_)));
    assert_eq!(other.record(), first.record());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn snapshot_claim_requires_existing_restore_reference() {
    use adx_coordinator::snapshots::{Reference, Snapshot};
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let s = db.begin(1).await.unwrap();
    let a = claimant(&s, "a").await;
    let snapshot = Snapshot::new(
        "snap".into(),
        vec![],
        spec("source"),
        "a".into(),
        "source-1".into(),
        adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "artifact".into(),
            size_bytes: 1,
        },
    )
    .unwrap();
    s.publish_snapshot(snapshot).await.unwrap();
    let mut request = spec("clone");
    request.snapshot_id = Some("snap".into());
    let before = s.snapshot().await.unwrap();
    assert_eq!(s.claim(request.clone(), &a).await, Err(Error::Conflict));
    assert_eq!(s.snapshot().await.unwrap(), before);
    s.acquire_snapshot(
        "snap",
        "tenant",
        Reference::Restore {
            environment_id: "clone".into(),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        s.claim(request, &a).await.unwrap(),
        ClaimOutcome::Owned(_)
    ));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn batch_claims_isolate_expired_and_missing_nodes() {
    let rig = common::Redis::new().await;
    let s = rig.store().await.begin(1).await.unwrap();
    let good = claimant(&s, "good").await;
    let expired = claimant(&s, "expired").await;
    s.invalidate_node("expired", &expired.node_session_id)
        .await
        .unwrap();
    let missing = LocalClaim {
        resource_policy: None,
        request_id: String::new(),
        node_id: "missing".into(),
        node_session_id: "boot".into(),
        devices: vec![],
    };
    for bad in [expired, missing] {
        let id = format!("good-with-{}", bad.node_id);
        let results = s
            .claim_batch(vec![(spec(&bad.node_id), bad), (spec(&id), good.clone())])
            .await
            .unwrap();
        assert!(results[0].is_err());
        assert!(matches!(&results[1], Ok(ClaimOutcome::Owned(_))));
        assert!(s.get(&id).await.is_ok());
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn claim_rejects_corrupt_persisted_node() {
    let rig = common::Redis::new().await;
    let s = rig.store().await.begin(1).await.unwrap();
    let candidate = claimant(&s, "node").await;
    // A new Coordinator has no live overlay; exercise the Redis decode boundary.
    let s = rig.store().await.begin(1).await.unwrap();
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let key = "adx:{test}:control:v1";
    let raw: String = redis::cmd("HGET")
        .arg(key)
        .arg("node:node")
        .query_async(&mut connection)
        .await
        .unwrap();
    let mut stored: serde_json::Value = serde_json::from_str(&raw).unwrap();
    stored["node"]["runtime_classes"] = serde_json::json!([""]);
    let _: usize = redis::cmd("HSET")
        .arg(key)
        .arg("node:node")
        .arg(stored.to_string())
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(s.claim(spec("corrupt-node"), &candidate).await.is_err());
}
