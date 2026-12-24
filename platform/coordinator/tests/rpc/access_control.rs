//! Call-2 environment access management over the real storage pipeline:
//! grant/revoke adjudication order, idempotent replays, the reference cap,
//! the access view's expected side, the bounded receipt wait, the node
//! watch stream, and execution-side confirmations.
use super::*;
use adx_coordinator::rpc::AccessControlRpc;
use adx_core::access_control::{
    AccessPolicyRequest, AccessUpdateState, EnvironmentAccessRequest, HttpMatch, PolicyDefinition,
    PolicyRule,
};
use adx_core::{Assignment, EnvironmentState};
use adx_protocol::control::access_control_service_server::AccessControlService;
use adx_protocol::control::coordinator_service_server::CoordinatorService;
use tokio_stream::StreamExt;

fn api_request<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    request
}

fn node_request<T>(value: T, node_id: &str) -> Request<T> {
    let mut request = Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    request.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(node_id.as_bytes()),
    );
    request
}

fn grant(
    environment: &str,
    request_id: &str,
    expected_revision: u64,
    policy: &str,
    version: u64,
) -> pb::GrantAccessRequest {
    pb::GrantAccessRequest {
        environment_id: environment.into(),
        caller: caller(),
        creation_request_id: "create-1".into(),
        request_id: request_id.into(),
        expected_revision,
        policy_ref: Some(pb::PolicyVersionRef {
            id: policy.into(),
            version,
        }),
        ttl_seconds: None,
    }
}

fn revoke(
    environment: &str,
    request_id: &str,
    expected_revision: u64,
    policy: &str,
    version: u64,
    reason: Option<String>,
) -> pb::RevokeAccessRequest {
    pb::RevokeAccessRequest {
        environment_id: environment.into(),
        caller: caller(),
        creation_request_id: "create-1".into(),
        request_id: request_id.into(),
        expected_revision,
        policy_ref: Some(pb::PolicyVersionRef {
            id: policy.into(),
            version,
        }),
        reason,
    }
}

fn managed_spec(id: &str, policies: &[(&str, u64)]) -> EnvironmentSpec {
    let mut configured = spec(id);
    configured.policy_access = Some(EnvironmentAccessRequest {
        policy_refs: policies
            .iter()
            .map(|&(id, version)| AccessPolicyRequest {
                id: id.into(),
                version,
                ttl_seconds: None,
            })
            .collect(),
    });
    configured
}

/// Register the node in storage and install one access-managed environment
/// with revision 1 anchored to creation request `create-1`.
async fn seed_managed(session: &Session, id: &str, policies: &[(&str, u64)]) {
    session
        .register_session(
            adx_coordinator::Node {
                id: "node".into(),
                capacity: spec("x").resources,
                available: true,
                runtime_classes: vec!["runc".into()],
                labels: Default::default(),
                devices: vec![],
            },
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
            Some(adx_coordinator::storage::NodeSession {
                id: "seed-session".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let assignment = Assignment {
        environment_id: id.into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve_with_request(managed_spec(id, policies), assignment.clone(), "create-1")
        .await
        .unwrap();
    session
        .commit(EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            runtime: adx_core::Runtime {
                id: format!("{id}-1"),
                ip: Some("10.0.0.2".parse().unwrap()),
                control_token_hash: Some([1; 32]),
            },
            spec: managed_spec(id, policies),
            assignment,
            state: EnvironmentState::Running,
            revision: 2,
            resources_held: true,
            checkpoint: None,
            last_operation: None,
        })
        .await
        .unwrap();
}

async fn access_control(session: Session) -> (CoordinatorRpc, AccessControlRpc) {
    let coordinator = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_millis(50),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let service = AccessControlRpc::new(session, Peers::network(), coordinator.clone());
    (coordinator, service)
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn tenant_tokens_publish_into_their_own_tenant_namespace() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let coordinator = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_millis(50),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let service = AccessControlRpc::new(session.clone(), Peers::network(), coordinator);
    let tenant_caller = |tenant: &str| {
        Some(pb::CallerContext {
            tenant_id: tenant.into(),
            administrator: false,
        })
    };
    let publish_policy = |tenant: &str, definition: PolicyDefinition| {
        api_request(pb::PublishPolicyRequest {
            caller: tenant_caller(tenant),
            definition: Some(definition.into()),
        })
    };

    // A non-administrator tenant token publishes its own artifacts.
    let published = service
        .publish_policy(publish_policy("tenant-a", policy("code-pr")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((published.id.as_str(), published.version), ("code-pr", 1));
    let record = session
        .policy_record("tenant-a", "code-pr")
        .await
        .unwrap()
        .expect("tenant-a artifact");
    assert_eq!(record.versions[&1].published_by, "tenant-a");

    // Artifacts are isolated per tenant: publishing the same id under another
    // tenant leaves tenant-a untouched.
    service
        .publish_policy(publish_policy(
            "tenant-b",
            policy_with_host("code-pr", "git.example.com"),
        ))
        .await
        .unwrap();
    let first = session
        .policy_record("tenant-a", "code-pr")
        .await
        .unwrap()
        .unwrap();
    let second = session
        .policy_record("tenant-b", "code-pr")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        first.versions[&1].definition.rules[0].match_.host,
        "code.example.com"
    );
    assert_eq!(
        second.versions[&1].definition.rules[0].match_.host,
        "git.example.com"
    );

    // Unsupported credential-binding publication stays explicitly rejected.
    let rejected_binding = service
        .publish_credential_binding(api_request(pb::PublishCredentialBindingRequest {
            caller: tenant_caller("tenant-a"),
            definition: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(rejected_binding.code(), tonic::Code::Unimplemented);

    // A caller without a valid tenant identity is rejected and writes nothing.
    let rejected = service
        .publish_policy(api_request(pb::PublishPolicyRequest {
            caller: Some(pb::CallerContext {
                tenant_id: " tenant-b".into(),
                administrator: true,
            }),
            definition: Some(policy("code-invalid").into()),
        }))
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::PermissionDenied);
    assert!(session
        .policy_record(" tenant-b", "code-invalid")
        .await
        .unwrap()
        .is_none());
}

/// Drive one Adxlet session to a live, routable claim: the coordinator
/// requires the register, inspect, register cycle before node RPCs accept a
/// session lease.
async fn live_node(rpc: &CoordinatorRpc, node_id: &str, session_id: &str) {
    let report = |sequence: u64, reconciling: bool| pb::RegisterNodeRequest {
        node_id: node_id.into(),
        node_address: "127.0.0.1:9000".into(),
        proxy_address: "127.0.0.1:9001".into(),
        session_id: session_id.into(),
        heartbeat_sequence: sequence,
        reconciling,
        accepting_allocations: !reconciling,
        capacity: Some(spec("x").resources.into()),
        runtime_classes: vec!["runc".into()],
        ..Default::default()
    };
    rpc.register_node(node_request(report(1, true), node_id))
        .await
        .unwrap();
    rpc.inspect_node(node_request(
        pb::InspectNodeRequest {
            node_id: node_id.into(),
            session_id: session_id.into(),
            references_version: String::new(),
        },
        node_id,
    ))
    .await
    .unwrap();
    rpc.register_node(node_request(report(2, false), node_id))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn grant_and_revoke_adjudicate_in_requirement_order() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-access", &[("code-pr", 1)]).await;
    let (_, service) = access_control(session.clone()).await;

    // Creation anchoring outranks everything: a stale call naming a replaced
    // environment lifetime is rejected before any scope check.
    let mut stale = grant("t-access", "s-1", 1, "code-pr", 2);
    stale.creation_request_id = "replaced-lifetime".into();
    let error = service.grant_access(api_request(stale)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains("anchor"), "{error}");

    // Unmanaged environments never enter the access state machine; the anchor
    // matches so the managed check is what rejects the call.
    let assignment = Assignment {
        environment_id: "t-plain".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve_with_request(spec("t-plain"), assignment, "create-1")
        .await
        .unwrap();
    let error = service
        .grant_access(api_request(grant("t-plain", "s-2", 1, "code-pr", 1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("not access-managed"), "{error}");

    // Artifact scope outranks the revision agreement: a missing policy is
    // reported even when the revision is also stale.
    let error = service
        .grant_access(api_request(grant("t-access", "s-3", 99, "missing", 1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains("policy not found"), "{error}");
    let error = service
        .grant_access(api_request(grant("t-access", "s-4", 99, "code-pr", 42)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(
        error.message().contains("policy version not found"),
        "{error}"
    );

    // Stale revision agreement on otherwise valid content.
    let error = service
        .grant_access(api_request(grant("t-access", "s-5", 99, "code-pr", 2)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("stale access revision"), "{error}");

    // Fresh grant: replace the seeded attachment with version 2.
    let accepted = service
        .grant_access(api_request(grant("t-access", "g-1", 1, "code-pr", 2)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(accepted.operation_id, "g-1");
    assert_eq!(accepted.desired_revision, 2);
    assert_eq!(accepted.state, pb::AccessUpdateState::Persisted as i32);
    assert!(!accepted.idempotent);
    let stored = session.get("t-access").await.unwrap();
    let access = stored.access.clone().unwrap();
    assert_eq!(access.revision, 2);
    assert_eq!(
        access.policy_refs,
        vec![adx_core::access_control::AccessPolicyRef {
            id: "code-pr".into(),
            version: 2,
            expires_at_unix_ms: None,
        }]
    );
    assert_eq!(access.operation_id, "g-1");

    // Identical replays return the accepted receipt without a new revision.
    let replay = service
        .grant_access(api_request(grant("t-access", "g-1", 1, "code-pr", 2)))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.idempotent);
    assert_eq!(replay.operation_id, "g-1");
    assert_eq!(replay.desired_revision, 2);
    let replayed_access = session.get("t-access").await.unwrap().access.unwrap();
    assert_eq!(replayed_access.revision, 2);

    // The same request id with different content is rejected.
    let error = service
        .grant_access(api_request(grant("t-access", "g-1", 1, "code-pr", 1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("different content"), "{error}");

    // Revoke probes: not attached, wrong version, then bare id removal.
    let error = service
        .revoke_access(api_request(revoke(
            "t-access", "r-0", 2, "missing", 0, None,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains("policy not attached"), "{error}");
    let error = service
        .revoke_access(api_request(revoke(
            "t-access", "r-0b", 2, "code-pr", 1, None,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(
        error.message().contains("policy version not attached"),
        "{error}"
    );

    let removed = service
        .revoke_access(api_request(revoke(
            "t-access",
            "r-1",
            2,
            "code-pr",
            0,
            Some("rotation\u{1}done".into()),
        )))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(removed.desired_revision, 3);
    assert!(!removed.idempotent);
    let stored = session.get("t-access").await.unwrap();
    assert!(stored.access.clone().unwrap().policy_refs.is_empty());
    let receipt = session
        .access_update_receipt("tenant", "t-access", "r-1")
        .await
        .unwrap()
        .expect("revoke receipt");
    assert_eq!(receipt.state, AccessUpdateState::Persisted);
    // Sanitizing drops control characters without inventing separators.
    assert_eq!(receipt.reason.as_deref(), Some("rotationdone"));

    // Revoke replay finds its receipt even though the attachment is gone.
    let replay = service
        .revoke_access(api_request(revoke(
            "t-access",
            "r-1",
            2,
            "code-pr",
            0,
            Some("rotation\u{1}done".into()),
        )))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.idempotent);
    assert_eq!(replay.desired_revision, 3);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn grant_enforces_the_policy_reference_cap() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    for index in 0..17 {
        session
            .append_policy_version("tenant", &policy(&format!("cap-{index}")), "administrator")
            .await
            .unwrap();
    }
    seed_managed(&session, "t-cap", &[]).await;
    let (_, service) = access_control(session.clone()).await;

    let mut revision = 1;
    for index in 0..16 {
        let accepted = service
            .grant_access(api_request(grant(
                "t-cap",
                &format!("cap-{index}"),
                revision,
                &format!("cap-{index}"),
                1,
            )))
            .await
            .unwrap()
            .into_inner();
        revision = accepted.desired_revision;
        assert_eq!(revision, index as u64 + 2);
    }

    // The 17th distinct policy crosses the bound.
    let error = service
        .grant_access(api_request(grant("t-cap", "cap-16", revision, "cap-16", 1)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    assert!(error.message().contains("limit exceeded"), "{error}");

    // Re-granting an already attached id stays within the bound.
    service
        .grant_access(api_request(grant(
            "t-cap",
            "cap-0-rev",
            revision,
            "cap-0",
            1,
        )))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn access_views_answer_the_expected_side_and_scope_reads() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-view", &[("code-pr", 1)]).await;
    let (_, service) = access_control(session.clone()).await;
    service
        .grant_access(api_request(grant("t-view", "v-1", 1, "code-pr", 2)))
        .await
        .unwrap();

    let view_request = |environment: &str, caller: Option<pb::CallerContext>| {
        api_request(pb::GetEnvironmentAccessRequest {
            environment_id: environment.into(),
            caller,
        })
    };

    // Expected side only until a runtime reports back: the applied side stays
    // absent, honestly reporting zero and no runtime identity.
    let answer = service
        .get_environment_access(view_request("t-view", caller()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.environment_id, "t-view");
    assert_eq!(answer.creation_request_id, "create-1");
    assert_eq!(answer.revision, 2);
    assert_eq!(answer.policy_refs.len(), 1);
    assert_eq!(answer.policy_refs[0].id, "code-pr");
    assert_eq!(answer.policy_refs[0].version, 2);
    assert_eq!(answer.policy_refs[0].expires_at_unix_ms, None);
    assert_eq!(answer.applied_revision, 0);
    assert_eq!(answer.state, pb::AccessUpdateState::Persisted as i32);
    assert!(answer.runtime_identity.is_none());

    // Unmanaged and missing environments never answer a view.
    let assignment = Assignment {
        environment_id: "t-plain".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve_with_request(spec("t-plain"), assignment, "create-1")
        .await
        .unwrap();
    let error = service
        .get_environment_access(view_request("t-plain", caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains("not access-managed"), "{error}");
    let error = service
        .get_environment_access(view_request("missing", caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);

    // Cross-tenant reads answer with the shared tenant ruling, matching
    // every other environment read path.
    let foreign = Some(pb::CallerContext {
        tenant_id: "other".into(),
        administrator: false,
    });
    let error = service
        .get_environment_access(view_request("t-view", foreign))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn access_update_reads_and_waits_receipts() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-wait", &[("code-pr", 1)]).await;
    let (_, service) = access_control(session.clone()).await;
    service
        .grant_access(api_request(grant("t-wait", "u-1", 1, "code-pr", 2)))
        .await
        .unwrap();

    let update_request = |environment: &str,
                          operation: &str,
                          wait_seconds: u32,
                          caller: Option<pb::CallerContext>| {
        api_request(pb::GetAccessUpdateRequest {
            environment_id: environment.into(),
            caller,
            operation_id: operation.into(),
            wait_seconds,
        })
    };

    // The trust boundary rejects out-of-range waits and malformed ids before
    // any storage read.
    let error = service
        .get_access_update(update_request("t-wait", "u-1", 121, caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("0 and 120"), "{error}");
    let error = service
        .get_access_update(update_request("t-wait", "bad op", 0, caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    // wait 0 reads once: the persisted receipt answers immediately with
    // timed_out set.
    let observation = service
        .get_access_update(update_request("t-wait", "u-1", 0, caller()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(observation.operation_id, "u-1");
    assert_eq!(observation.desired_revision, 2);
    assert_eq!(observation.state, pb::AccessUpdateState::Persisted as i32);
    assert_eq!(observation.applied_revision, 0);
    assert!(observation.runtime_identity.is_none());
    assert!(observation.timed_out);

    // A bounded wait that nothing advances expires with the same honesty.
    let started = std::time::Instant::now();
    let observation = service
        .get_access_update(update_request("t-wait", "u-1", 1, caller()))
        .await
        .unwrap()
        .into_inner();
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(observation.state, pb::AccessUpdateState::Persisted as i32);
    assert!(observation.timed_out);

    // Missing receipts, unmanaged environments and cross-tenant reads never
    // leak a receipt.
    let error = service
        .get_access_update(update_request("t-wait", "missing", 0, caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let error = service
        .get_access_update(update_request("t-plain", "u-1", 0, caller()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let foreign = Some(pb::CallerContext {
        tenant_id: "other".into(),
        administrator: false,
    });
    let error = service
        .get_access_update(update_request("t-wait", "u-1", 0, foreign))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    // A receipt reaching a terminal state mid-wait ends the wait. The runtime
    // report path is a later module's contract, so the advance goes through
    // the storage receipt API directly; the environment-level observation
    // honestly stays absent on this path.
    let advancing = session.clone();
    let advancer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        advancing
            .advance_access_receipt("tenant", "t-wait", "u-1", AccessUpdateState::Applied, None)
            .await
            .unwrap()
            .unwrap();
    });
    let observation = tokio::time::timeout(
        Duration::from_secs(5),
        service.get_access_update(update_request("t-wait", "u-1", 4, caller())),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    advancer.await.unwrap();
    assert_eq!(observation.state, pb::AccessUpdateState::Applied as i32);
    assert!(!observation.timed_out);
    assert_eq!(observation.applied_revision, 0);
    assert!(observation.runtime_identity.is_none());
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn watch_streams_resolved_frames_and_marks_applying() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-watch", &[("code-pr", 1)]).await;
    let (coordinator, service) = access_control(session.clone()).await;
    live_node(&coordinator, "node", "boot").await;
    service
        .grant_access(api_request(grant("t-watch", "w-1", 1, "code-pr", 2)))
        .await
        .unwrap();

    // A foreign session cannot lease the node configuration stream.
    let error = service
        .watch_access_config(node_request(
            pb::WatchAccessConfigRequest {
                node_session_id: "foreign".into(),
            },
            "node",
        ))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    let mut frames = service
        .watch_access_config(node_request(
            pb::WatchAccessConfigRequest {
                node_session_id: "boot".into(),
            },
            "node",
        ))
        .await
        .unwrap()
        .into_inner();

    let first = tokio::time::timeout(Duration::from_secs(5), frames.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(first.session_valid_until_unix_ms > 0);
    assert_eq!(first.environments.len(), 1);
    let environment = &first.environments[0];
    assert_eq!(environment.environment_id, "t-watch");
    assert_eq!(environment.access_revision, 2);
    assert!(!environment.removed);
    assert_eq!(environment.policies.len(), 1);
    assert_eq!(environment.policies[0].id, "code-pr");
    assert_eq!(environment.policies[0].version, 2);
    let resolved = environment.policies[0]
        .definition
        .as_ref()
        .expect("policy definition resolved");
    assert!(!resolved.rules.is_empty());
    assert!(environment.bindings.is_empty());

    // A revision leaving the coordinator counts as applying; the stream
    // advances receipts after handing the frame to the channel, so the
    // state settles shortly after the frame is observed.
    let mut receipt = None;
    for _ in 0..250 {
        receipt = session
            .access_update_receipt("tenant", "t-watch", "w-1")
            .await
            .unwrap();
        if receipt
            .as_ref()
            .is_some_and(|r| r.state == AccessUpdateState::Applying)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        receipt.expect("grant receipt").state,
        AccessUpdateState::Applying
    );

    // A later grant pushes exactly one changed environment.
    service
        .grant_access(api_request(grant("t-watch", "w-2", 2, "code-pr", 1)))
        .await
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), frames.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.environments.len(), 1);
    assert_eq!(second.environments[0].access_revision, 3);
    assert_eq!(second.environments[0].policies[0].version, 1);

    // The newer change supersedes the previous receipt; the stream keeps
    // advancing the newest revision towards applying.
    let mut receipt = None;
    for _ in 0..250 {
        receipt = session
            .access_update_receipt("tenant", "t-watch", "w-2")
            .await
            .unwrap();
        if receipt
            .as_ref()
            .is_some_and(|r| r.state == AccessUpdateState::Applying)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        receipt.expect("current grant receipt").state,
        AccessUpdateState::Applying
    );
    assert_eq!(
        session
            .access_update_receipt("tenant", "t-watch", "w-1")
            .await
            .unwrap()
            .unwrap()
            .state,
        AccessUpdateState::Superseded
    );

    // While the receipt stays applying, reconciliation re-sends the same
    // revision without waiting for a new access change.
    let resent = tokio::time::timeout(Duration::from_secs(5), frames.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(resent.environments.len(), 1);
    assert_eq!(resent.environments[0].environment_id, "t-watch");
    assert_eq!(resent.environments[0].access_revision, 3);
    drop(frames);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn record_applied_confirms_only_the_current_revision() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-record", &[("code-pr", 1)]).await;
    let (coordinator, service) = access_control(session.clone()).await;
    live_node(&coordinator, "node", "boot").await;
    service
        .grant_access(api_request(grant("t-record", "p-1", 1, "code-pr", 2)))
        .await
        .unwrap();
    service
        .grant_access(api_request(grant("t-record", "p-2", 2, "code-pr", 1)))
        .await
        .unwrap();
    let report = |session_id: &str, revision: u64, applied: bool, reason: Option<String>| {
        node_request(
            pb::RecordAccessAppliedRequest {
                environment_id: "t-record".into(),
                node_session_id: session_id.into(),
                runtime_id: "t-record-1".into(),
                ownership_generation: 1,
                desired_revision: revision,
                applied,
                reason,
            },
            "node",
        )
    };

    // A report on a replaced session is silently ignored.
    service
        .record_access_applied(report("foreign", 3, true, None))
        .await
        .unwrap();
    // Unknown environments are ignored, not errors.
    service
        .record_access_applied({
            let mut request = report("boot", 3, true, None);
            request.get_mut().environment_id = "missing".into();
            request
        })
        .await
        .unwrap();
    // A superseded revision has nothing left to confirm; the earlier grant's
    // receipt already moved to superseded when the newer change won.
    service
        .record_access_applied(report("boot", 2, true, None))
        .await
        .unwrap();
    assert_eq!(
        session
            .access_update_receipt("tenant", "t-record", "p-1")
            .await
            .unwrap()
            .expect("first grant receipt")
            .state,
        AccessUpdateState::Superseded
    );

    // The current revision's runtime confirmation lands on receipt and node.
    service
        .record_access_applied(report("boot", 3, true, None))
        .await
        .unwrap();
    let receipt = session
        .access_update_receipt("tenant", "t-record", "p-2")
        .await
        .unwrap()
        .expect("current grant receipt");
    assert_eq!(receipt.state, AccessUpdateState::Applied);
    let stored = session.get("t-record").await.unwrap();
    let observation = stored.access.clone().unwrap().applied.unwrap();
    assert_eq!(observation.revision, 3);
    assert_eq!(observation.runtime_id, "t-record-1");

    // Terminal receipts stay terminal; a failed follow-up cannot reopen one.
    service
        .record_access_applied(report("boot", 3, false, Some("fence \u{2} refused".into())))
        .await
        .unwrap();
    let receipt = session
        .access_update_receipt("tenant", "t-record", "p-2")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, AccessUpdateState::Applied);
    assert!(receipt.reason.is_none());
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn receipts_heal_missing_creation_and_stale_superseded_entries() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    session
        .append_policy_version(
            "tenant",
            &policy_with_host("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    seed_managed(&session, "t-heal", &[("code-pr", 1)]).await;
    let (_, service) = access_control(session.clone()).await;
    let update = |operation: &str| {
        api_request(pb::GetAccessUpdateRequest {
            environment_id: "t-heal".into(),
            caller: caller(),
            operation_id: operation.into(),
            wait_seconds: 0,
        })
    };
    let mut redis = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();

    // Simulate a create whose publication landed but whose initial receipt
    // write never ran: reading the creation receipt heals it from the node.
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("*access-update:tenant:t-heal:*")
        .query_async(&mut redis)
        .await
        .unwrap();
    for key in &keys {
        let _: usize = redis::cmd("DEL")
            .arg(key)
            .query_async(&mut redis)
            .await
            .unwrap();
    }
    let healed = service
        .get_access_update(update("create-1"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(healed.operation_id, "create-1");
    assert_eq!(healed.desired_revision, 1);
    assert_eq!(healed.state, pb::AccessUpdateState::Persisted as i32);
    assert!(healed.timed_out);

    // Simulate a superseded write that failed transiently: a stale
    // non-terminal receipt of an older operation is repaired on read.
    service
        .grant_access(api_request(grant("t-heal", "p-1", 1, "code-pr", 2)))
        .await
        .unwrap();
    service
        .grant_access(api_request(grant("t-heal", "p-2", 2, "code-pr", 1)))
        .await
        .unwrap();
    assert_eq!(
        session
            .access_update_receipt("tenant", "t-heal", "p-1")
            .await
            .unwrap()
            .expect("old receipt")
            .state,
        AccessUpdateState::Superseded
    );
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("*access-update:tenant:t-heal:p-1")
        .query_async(&mut redis)
        .await
        .unwrap();
    assert_eq!(keys.len(), 1);
    let key = keys[0].clone();
    let raw: String = redis::cmd("GET")
        .arg(&key)
        .query_async(&mut redis)
        .await
        .unwrap();
    let stale = raw.replace("\"state\":\"superseded\"", "\"state\":\"persisted\"");
    assert_ne!(stale, raw, "receipt state must be serialized as lowercase");
    let _: String = redis::cmd("SET")
        .arg(&key)
        .arg(stale)
        .query_async(&mut redis)
        .await
        .unwrap();
    let repaired = service
        .get_access_update(update("p-1"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(repaired.state, pb::AccessUpdateState::Superseded as i32);
    assert_eq!(
        session
            .access_update_receipt("tenant", "t-heal", "p-1")
            .await
            .unwrap()
            .expect("repaired receipt")
            .state,
        AccessUpdateState::Superseded
    );
}

fn policy(id: &str) -> PolicyDefinition {
    policy_with_host(id, "code.example.com")
}

fn policy_with_host(id: &str, host: &str) -> PolicyDefinition {
    PolicyDefinition {
        id: id.into(),
        rules: vec![PolicyRule {
            id: "create-pr".into(),
            match_: HttpMatch {
                scheme: "http".into(),
                host: host.into(),
                port: 80,
                method: Some("POST".into()),
                path_exact: Some("/repos/demo/app/pulls".into()),
            },
            credential_binding_ref: None,
            monitors: Vec::new(),
        }],
    }
}
