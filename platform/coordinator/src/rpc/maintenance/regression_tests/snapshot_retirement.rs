use super::*;
use adx_core::snapshots::{SnapshotKind, SnapshotState};
use pb::{snapshot_service_server::SnapshotService, update_snapshot_reference_request::Change};
use redis::AsyncCommands;

fn api<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    request
}

fn delete() -> Request<pb::DeleteSnapshotRequest> {
    api(pb::DeleteSnapshotRequest {
        id: "input".into(),
        caller: caller(),
    })
}

async fn golden(session: &Session) -> Snapshot {
    let mut s = Snapshot::new(
        "input".into(),
        vec!["named".into()],
        spec("seed"),
        "node".into(),
        "seed-1".into(),
        artifact("input"),
    )
    .unwrap();
    s.kind = SnapshotKind::Golden;
    session.publish_snapshot(s).await.unwrap()
}

fn change(change: Change) -> pb::UpdateSnapshotReferenceRequest {
    pb::UpdateSnapshotReferenceRequest {
        id: "input".into(),
        caller: caller(),
        change: Some(change),
        expected_revision: Some(1),
    }
}

async fn expire(redis: &cancellation_test_redis::Redis) {
    assert_eq!(
        connection(redis)
            .await
            .del::<_, usize>("adx:{test}:control:v1:deleted-snapshot:input")
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn recover_invalid_inventory_before_each_read() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "input").await;
    let rpc = rpc(&session).await;
    session.invalidate_retirement_publication();
    let page = rpc
        .list_snapshots(api(pb::ListSnapshotsRequest {
            caller: caller(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.snapshots.len(), 1);
    session.invalidate_retirement_publication();
    assert_eq!(
        rpc.delete_snapshot(delete())
            .await
            .unwrap()
            .into_inner()
            .state,
        pb::SnapshotState::Deleting as i32
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn invalid_inventory_still_reports_durable_holds() {
    let (_redis, session) = fixture().await;
    shared_owner(&session, "input").await;
    let _rpc = rpc(&session).await;
    session.invalidate_node("node", "boot").await.unwrap();
    session.invalidate_retirement_publication();
    assert_eq!(
        session.execution_holds().await.unwrap()[0].artifacts,
        vec![artifact("input")]
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn last_binding_cancel_can_retry_after_gc() {
    let (redis, session) = fixture().await;
    let s = golden(&session).await;
    let (rpc, backend) = gc_service(&session).await;
    let binding = pb::SnapshotReference {
        owner: Some(pb::snapshot_reference::Owner::AgentBinding(
            pb::AgentBindingReference {
                binding_id: "binding".into(),
                environment_id: "pending".into(),
            },
        )),
    };
    rpc.update_snapshot_reference(api(change(Change::Acquire(binding.clone()))))
        .await
        .unwrap();
    rpc.update_snapshot_reference(api(change(Change::RetireAgentRecipe(true))))
        .await
        .unwrap();
    let retry = change(Change::CancelPending(binding));
    rpc.update_snapshot_reference(api(retry.clone()))
        .await
        .unwrap();
    assert_eq!(rpc.collect_snapshots().await.unwrap(), 1);
    assert_eq!(backend.count(), 1);
    assert_eq!(session.get_snapshot(&s.id).await, Err(Error::NotFound));
    for protected in [true, false] {
        if protected {
            let mut foreign = retry.clone();
            foreign.caller.as_mut().unwrap().tenant_id = "foreign".into();
            assert_eq!(
                rpc.update_snapshot_reference(api(foreign))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
        } else {
            expire(&redis).await;
        }
        let response = rpc
            .update_snapshot_reference(api(retry.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.state, pb::SnapshotState::Deleted as i32);
        let mut missing = retry.clone();
        missing.expected_revision = None;
        let wrong = change(Change::CancelPending(pb::SnapshotReference {
            owner: Some(pb::snapshot_reference::Owner::AgentTemplate(
                pb::AgentTemplateReference {
                    name: "t".into(),
                    version: "v".into(),
                },
            )),
        }));
        for invalid in [missing, wrong] {
            assert_eq!(
                rpc.update_snapshot_reference(api(invalid))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn golden_delete_retry_preserves_kind() {
    let (redis, session) = fixture().await;
    golden(&session).await;
    let (rpc, _) = gc_service(&session).await;
    rpc.delete_snapshot(delete()).await.unwrap();
    assert_eq!(rpc.collect_snapshots().await.unwrap(), 1);
    let ack = rpc.delete_snapshot(delete()).await.unwrap().into_inner();
    let decoded = adx_protocol::SnapshotDeletionAck::try_from(&ack).unwrap();
    assert_eq!(decoded.id, "input");
    assert_eq!(decoded.tenant_id, "tenant");
    assert_eq!(decoded.kind, Some(SnapshotKind::Golden));
    assert_eq!(decoded.state, SnapshotState::Deleted);
    expire(&redis).await;
    let late = rpc.delete_snapshot(delete()).await.unwrap().into_inner();
    let decoded = adx_protocol::SnapshotDeletionAck::try_from(&late).unwrap();
    assert_eq!((decoded.kind, decoded.revision), (None, None));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn detached_clone_does_not_hold_a_reused_id() -> Result<()> {
    let (redis, session) = fixture().await;
    publish_snapshot(&session, "input").await;
    let mut record = running(&session, reserve_restore(&session, "input", "clone").await).await;
    record.revision += 1;
    record.checkpoint = Some(adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        id: "copy".into(),
        origin: Some(snapshot(&session, "input").await.origin()?),
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        source_runtime_id: "seed-1".into(),
        artifact: artifact("copy"),
        expires_at_unix_seconds: None,
    });
    session.commit(record).await?;
    let (rpc, backend) = gc_service(&session).await;
    rpc.collect_snapshots().await?;
    session.delete_snapshot("input", "tenant").await?;
    assert_eq!(rpc.collect_snapshots().await?, 1);
    expire(&redis).await;
    let new = Snapshot::new(
        "input".into(),
        vec![],
        spec("seed"),
        "node".into(),
        "seed-2".into(),
        artifact("new"),
    )?;
    session.publish_snapshot(new).await?;
    session.invalidate_node("node", "boot").await?;
    assert_eq!(
        session.execution_holds().await?[0].artifacts,
        vec![artifact("copy")]
    );
    rpc.delete_snapshot(delete()).await.unwrap();
    assert_eq!(rpc.collect_snapshots().await?, 1);
    assert_eq!(backend.count(), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn legacy_deleted_cannot_authorize_new_copy() -> Result<()> {
    let (redis, session) = fixture().await;
    publish_snapshot(&session, "input").await;
    let mut record = running(&session, reserve_restore(&session, "input", "clone").await).await;
    session.release_snapshot("input", pin("clone")).await?;
    let mut old = session.delete_snapshot("input", "tenant").await?;
    old.deleted(old.revision)?;
    let _: usize = connection(&redis)
        .await
        .hset(
            "adx:{test}:control:v1:snapshots",
            "input",
            serde_json::to_string(&old).unwrap(),
        )
        .await
        .unwrap();
    let _rpc = rpc(&session).await;
    record.revision += 1;
    record.checkpoint = Some(adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        id: "copy".into(),
        origin: Some(old.origin()?),
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        source_runtime_id: "seed-1".into(),
        artifact: artifact("copy"),
        expires_at_unix_seconds: None,
    });
    assert_eq!(session.commit(record.clone()).await, Err(Error::NotFound));
    assert_eq!(session.clean_deleted_page().await?, 1);
    assert_eq!(session.commit(record).await, Err(Error::NotFound));
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn recovery_rejects_foreign_origin_without_snapshot_id() {
    let (redis, session) = fixture().await;
    let mut record = running(&session, reserve(&session, spec("clone")).await).await;
    record.revision += 1;
    record.checkpoint = Some(adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        id: "copy".into(),
        origin: Some(golden(&session).await.origin().unwrap()),
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        source_runtime_id: "seed-1".into(),
        artifact: artifact("copy"),
        expires_at_unix_seconds: None,
    });
    let mut stored = session.get("clone").await.unwrap();
    stored.result = Some(record);
    let _: usize = connection(&redis)
        .await
        .hset(
            "adx:{test}:control:v1",
            "environment:clone",
            serde_json::to_string(&stored).unwrap(),
        )
        .await
        .unwrap();
    let store = redis.store().await;
    assert!(
        matches!(store.begin(1).await,Err(Error::Unavailable(reason)) if reason=="control snapshot incompatible")
    );
}

async fn pause_after_read<T>(
    call: impl std::future::Future<Output = T>,
    during: impl std::future::Future<Output = ()>,
) -> T {
    use crate::storage::{SnapshotReadPause, SNAPSHOT_READ_PAUSE};
    let pause = Arc::new(SnapshotReadPause {
        read: Default::default(),
        resume: Default::default(),
    });
    let call = SNAPSHOT_READ_PAUSE.scope(std::cell::Cell::new(Some(pause.clone())), Box::pin(call));
    let during = Box::pin(during);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(call, async {
            pause.read.notified().await;
            during.await;
            pause.resume.notify_one();
        })
        .0
    })
    .await
    .expect("snapshot read did not complete")
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn delete_cannot_miss_handoff_to_execution_hold() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "input").await;
    shared_owner(&session, "input").await;
    let (rpc, backend) = gc_service(&session).await;
    let result = Box::pin(pause_after_read(rpc.delete_snapshot(delete()), async {
        session.invalidate_node("node", "boot").await.unwrap();
        drop_shared_owner(
            &session,
            session.get("input").await.unwrap().result.unwrap(),
        )
        .await;
        assert_eq!(
            session.execution_holds().await.unwrap()[0].artifacts,
            vec![artifact("input")]
        );
    }))
    .await;
    assert_eq!(rpc.collect_snapshots().await.unwrap(), 0);
    assert_eq!(backend.count(), 0);
    assert_eq!(
        snapshot(&session, "input").await.state,
        SnapshotState::Ready
    );
    let error = result.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let details: serde_json::Value = serde_json::from_slice(error.details()).unwrap();
    assert_eq!(details["sandbox_ids"], serde_json::json!(["input"]));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn retirement_retry_straddles_gc_and_republication() {
    for replace in [false, true] {
        let (redis, session) = fixture().await;
        let mut next = golden(&session).await;
        let (rpc, _) = gc_service(&session).await;
        let retry = || api(change(Change::RetireAgentRecipe(true)));
        rpc.update_snapshot_reference(retry()).await.unwrap();
        let result = Box::pin(pause_after_read(
            rpc.update_snapshot_reference(retry()),
            async {
                assert_eq!(rpc.collect_snapshots().await.unwrap(), 1);
                if replace {
                    expire(&redis).await;
                    next.artifact = artifact("other");
                    session.publish_snapshot(next.clone()).await.unwrap();
                }
            },
        ))
        .await;
        if replace {
            assert_eq!(snapshot(&session, "input").await, next);
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
        } else {
            assert_eq!(
                result.unwrap().into_inner().state,
                pb::SnapshotState::Deleted as i32
            );
        }
    }
}
