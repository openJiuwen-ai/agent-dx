//! Call-2 environment access management over the real storage pipeline:
//! grant/revoke adjudication order, idempotent replays, the reference cap,
//! lifecycle anchoring, the access view, node-side batch reads and reports,
//! and the InspectNode access catalog.
use super::*;
use adx_coordinator::rpc::AccessControlRpc;
use adx_core::access_control::{
    AccessPolicyRequest, EnvironmentAccessRequest, HttpMatch, PolicyDefinition, PolicyRule,
};
use adx_core::{Assignment, EnvironmentRecord, EnvironmentState, Runtime};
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
/// with revision 1 anchored to creation request `create-1` and a Running
/// execution `{id}-1`.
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
            runtime: Runtime {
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

/// Drive one Adxlet session to a live, routable claim: the coordinator
/// requires the register, inspect, register cycle before node RPCs accept a
/// session lease.
async fn live_node_at(rpc: &CoordinatorRpc, node_id: &str, session_id: &str, address: &str) {
    let report = |sequence: u64, reconciling: bool| pb::RegisterNodeRequest {
        node_id: node_id.into(),
        node_address: address.into(),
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

async fn live_node(rpc: &CoordinatorRpc, node_id: &str, session_id: &str) {
    live_node_at(rpc, node_id, session_id, "127.0.0.1:9000").await;
}

async fn inspect_access(
    rpc: &CoordinatorRpc,
    node_id: &str,
    session_id: &str,
) -> Vec<pb::NodeAccessInspection> {
    let mut stream = rpc
        .inspect_node(node_request(
            pb::InspectNodeRequest {
                node_id: node_id.into(),
                session_id: session_id.into(),
                references_version: String::new(),
            },
            node_id,
        ))
        .await
        .unwrap()
        .into_inner();
    let mut assembly = adx_protocol::inspection::Assembly::default();
    loop {
        let page = stream.next().await.unwrap().unwrap();
        if let Some(complete) = assembly.push(page).unwrap() {
            return complete.access;
        }
    }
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

    // The creation request ID cannot be reused as a change request ID.
    let error = service
        .grant_access(api_request(grant("t-access", "create-1", 1, "code-pr", 2)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert_eq!(
        session
            .get("t-access")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        1
    );

    // Fresh grant: replace the seeded attachment with version 2.
    let accepted = service
        .grant_access(api_request(grant("t-access", "g-1", 1, "code-pr", 2)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(accepted.operation_id, "g-1");
    assert_eq!(accepted.desired_revision, 2);
    assert_eq!(accepted.state, pb::AccessUpdateState::Persisted as i32);
    assert_eq!(accepted.applied_revision, 0);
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

    // Identical replays return the original target revision without a new
    // revision.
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

    // Revoke replay finds its durable index even though the attachment is gone.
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
async fn idempotent_replays_precede_scope_and_capacity_checks() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    for index in 0..16 {
        session
            .append_policy_version("tenant", &policy(&format!("cap-{index}")), "administrator")
            .await
            .unwrap();
    }
    seed_managed(&session, "t-idem", &[]).await;
    let (_, service) = access_control(session.clone()).await;

    // Grant, revoke, then fill the environment to the policy reference cap.
    service
        .grant_access(api_request(grant("t-idem", "g-0", 1, "cap-0", 1)))
        .await
        .unwrap();
    service
        .revoke_access(api_request(revoke("t-idem", "r-0", 2, "cap-0", 0, None)))
        .await
        .unwrap();
    let mut revision = 3;
    for index in 0..16 {
        let accepted = service
            .grant_access(api_request(grant(
                "t-idem",
                &format!("fill-{index}"),
                revision,
                &format!("cap-{index}"),
                1,
            )))
            .await
            .unwrap()
            .into_inner();
        revision = accepted.desired_revision;
    }

    // Replaying the old grant succeeds despite the full cap and the policy no
    // longer being attached: idempotency is checked before any new-operation
    // scope or capacity rules.
    let replay = service
        .grant_access(api_request(grant("t-idem", "g-0", 1, "cap-0", 1)))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.idempotent);
    assert_eq!(replay.operation_id, "g-0");
    assert_eq!(replay.desired_revision, 2);

    // Same request ID with different content still fails validation.
    let error = service
        .grant_access(api_request(grant("t-idem", "g-0", 1, "cap-0", 2)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn concurrent_same_request_id_changes_write_once() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    seed_managed(&session, "t-same", &[("code-pr", 1)]).await;
    let (_, service) = access_control(session.clone()).await;

    let left = service.grant_access(api_request(grant("t-same", "same-op", 1, "code-pr", 1)));
    let right = service.grant_access(api_request(grant("t-same", "same-op", 1, "code-pr", 1)));
    let (left, right) = tokio::join!(left, right);
    let left = left.unwrap().into_inner();
    let right = right.unwrap().into_inner();
    assert_eq!(left.desired_revision, 2);
    assert_eq!(right.desired_revision, 2);
    assert_eq!(left.operation_id, "same-op");
    assert_eq!(right.operation_id, "same-op");
    assert_eq!(
        session
            .get("t-same")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        2
    );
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

    // Non-administrator cross-tenant reads answer 404 so they cannot probe
    // environment existence; administrators keep access.
    let foreign = Some(pb::CallerContext {
        tenant_id: "other".into(),
        administrator: false,
    });
    let error = service
        .get_environment_access(view_request("t-view", foreign))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let admin = Some(pb::CallerContext {
        tenant_id: "other".into(),
        administrator: true,
    });
    assert_eq!(
        service
            .get_environment_access(view_request("t-view", admin))
            .await
            .unwrap()
            .into_inner()
            .environment_id,
        "t-view"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn node_batch_reads_and_reports_obey_session_execution_and_revision() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    seed_managed(&session, "t-node", &[("code-pr", 1)]).await;
    let (coordinator, service) = access_control(session.clone()).await;
    live_node(&coordinator, "node", "boot").await;
    service
        .grant_access(api_request(grant("t-node", "n-1", 1, "code-pr", 1)))
        .await
        .unwrap();
    // grant resolved to revision 2 even though the provider is unchanged.
    let access = session.get("t-node").await.unwrap().access.unwrap();
    assert_eq!(access.revision, 2);

    let batch = |session_id: &str, revision: u64| {
        node_request(
            pb::BatchGetAccessConfigRequest {
                node_session_id: session_id.into(),
                requests: vec![pb::AccessConfigRequest {
                    environment_id: "t-node".into(),
                    creation_generation: 1,
                    creation_request_id: "create-1".into(),
                    access_revision: revision,
                }],
            },
            "node",
        )
    };
    // A replaced session and a non-matching revision are denied/omitted.
    let error = service
        .batch_get_access_config(batch("foreign", 2))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    assert!(service
        .batch_get_access_config(batch("boot", 1))
        .await
        .unwrap()
        .into_inner()
        .environments
        .is_empty());

    let configs = service
        .batch_get_access_config(batch("boot", 2))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(configs.environments.len(), 1);
    let config = &configs.environments[0];
    assert_eq!(config.environment_id, "t-node");
    assert_eq!(config.access_revision, 2);
    assert_eq!(config.creation_generation, 1);
    assert_eq!(config.creation_request_id, "create-1");
    assert_eq!(config.policies.len(), 1);
    assert_eq!(config.policies[0].version, 1);

    let report = |session_id: &str, runtime_id: &str, ownership_generation: u64, revision: u64| {
        node_request(
            pb::ReportAccessAppliedRequest {
                node_session_id: session_id.into(),
                reports: vec![pb::AccessAppliedReport {
                    environment_id: "t-node".into(),
                    creation_generation: 1,
                    creation_request_id: "create-1".into(),
                    runtime_id: runtime_id.into(),
                    ownership_generation,
                    access_revision: revision,
                }],
            },
            "node",
        )
    };

    // Foreign sessions, replaced runtimes, wrong generations and stale
    // revisions are silently ignored.
    service
        .report_access_applied(report("foreign", "t-node-1", 1, 2))
        .await
        .unwrap_err();
    for (runtime, generation, revision) in [
        ("other-runtime", 1, 2),
        ("t-node-1", 2, 2),
        ("t-node-1", 1, 1),
    ] {
        service
            .report_access_applied(report("boot", runtime, generation, revision))
            .await
            .unwrap();
    }
    assert!(session
        .get("t-node")
        .await
        .unwrap()
        .access
        .unwrap()
        .applied
        .is_none());

    // The current execution's report records the observation and is visible
    // through the view and InspectNode access catalog.
    service
        .report_access_applied(report("boot", "t-node-1", 1, 2))
        .await
        .unwrap();
    let applied = session
        .get("t-node")
        .await
        .unwrap()
        .access
        .unwrap()
        .applied
        .unwrap();
    assert_eq!(applied.revision, 2);
    assert_eq!(applied.runtime_id, "t-node-1");
    let view = service
        .get_environment_access(api_request(pb::GetEnvironmentAccessRequest {
            environment_id: "t-node".into(),
            caller: caller(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(view.applied_revision, 2);
    assert_eq!(view.state, pb::AccessUpdateState::Applied as i32);
    assert_eq!(view.runtime_identity.unwrap().runtime_id, "t-node-1");

    let catalog = inspect_access(&coordinator, "node", "boot").await;
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0].environment_id, "t-node");
    assert_eq!(catalog[0].creation_generation, 1);
    assert_eq!(catalog[0].creation_request_id, "create-1");
    assert_eq!(catalog[0].desired_revision, 2);
    assert_eq!(catalog[0].applied_revision, 2);
    assert_eq!(catalog[0].runtime_id.as_deref(), Some("t-node-1"));
    assert_eq!(catalog[0].ownership_generation, 1);
}

#[derive(Clone)]
struct DirectNode(Arc<Mutex<Vec<pb::ApplyAccessConfigRequest>>>);

macro_rules! direct_node_unused {
    ($($name:ident($request:ident) -> $response:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl pb::node_service_server::NodeService for DirectNode {
            async fn apply_access_config(
                &self,
                request: tonic::Request<pb::ApplyAccessConfigRequest>,
            ) -> std::result::Result<tonic::Response<pb::ApplyAccessConfigResponse>, tonic::Status> {
                let request = request.into_inner();
                self.0.lock().unwrap().push(request.clone());
                let config = request.config.expect("resolved access configuration");
                Ok(tonic::Response::new(pb::ApplyAccessConfigResponse {
                    applied_revision: config.access_revision,
                    runtime_id: request.runtime_id,
                    ownership_generation: request.ownership_generation,
                }))
            }
            $(
                async fn $name(
                    &self,
                    _: tonic::Request<pb::$request>,
                ) -> std::result::Result<tonic::Response<pb::$response>, tonic::Status> {
                    Err(tonic::Status::unimplemented("unused node RPC"))
                }
            )*
        }
    };
}

direct_node_unused!(
    get_environment_control(NodeGetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(NodeBatchGetEnvironmentControlRequest) -> BatchGetEnvironmentControlResponse,
    update_environment_control(NodeUpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
    apply_node_upgrade_control(NodeUpgradeControl) -> NodeUpgradeInspection,
    inspect_node_upgrade(NodeUpgradeInspectRequest) -> NodeUpgradeInspection,
    check_node_recovery_admission(NodeRecoveryAdmissionRequest) -> NodeRecoveryAdmissionResponse,
    wake_node_reconciliation(WakeNodeReconciliationRequest) -> WakeNodeReconciliationResponse,
    create_local_environment(LocalEnvironmentCreateRequest) -> EnvironmentResult,
    recover_environment(RecoverEnvironmentRequest) -> EnvironmentResult,
    get_session(GetNodeSessionRequest) -> GetNodeSessionResponse,
    create_environment(StartAssignedEnvironmentRequest) -> EnvironmentResult,
    delete_environment(DeleteEnvironmentRequest) -> EnvironmentResult,
    pause_environment(PauseEnvironmentRequest) -> EnvironmentResult,
    resume_environment(ResumeEnvironmentRequest) -> EnvironmentResult,
    ensure_environment_running(EnsureEnvironmentRunningRequest) -> EnvironmentResult,
    update_network_policy(UpdateNetworkPolicyRequest) -> EnvironmentResult,
    reload_environment(ReloadEnvironmentRequest) -> EnvironmentResult,
    create_snapshot(CreateSnapshotRequest) -> CreateSnapshotResponse,
    collect_snapshot(CollectSnapshotRequest) -> CollectSnapshotResponse,
    collect_checkpoint_cleanup(CollectCheckpointCleanupRequest) -> CollectCheckpointCleanupResponse,
);

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn grant_applies_resolved_config_with_directed_node_rpc() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session
        .append_policy_version("tenant", &policy("code-pr"), "administrator")
        .await
        .unwrap();
    seed_managed(&session, "t-direct", &[("code-pr", 1)]).await;
    let (coordinator, service) = access_control(session.clone()).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let applied = Arc::new(Mutex::new(Vec::new()));
    let node = DirectNode(applied.clone());
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::node_service_server::NodeServiceServer::new(node))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    live_node_at(&coordinator, "node", "boot", &address).await;

    let accepted = service
        .grant_access(api_request(grant("t-direct", "d-1", 1, "code-pr", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(accepted.operation_id, "d-1");
    assert_eq!(accepted.desired_revision, 2);
    assert_eq!(accepted.applied_revision, 2);
    assert_eq!(accepted.state, pb::AccessUpdateState::Applied as i32);
    assert!(!accepted.idempotent);

    let requests = applied.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    let assignment = request.assignment.as_ref().expect("assignment");
    assert_eq!(assignment.environment_id, "t-direct");
    assert_eq!(assignment.node_id, "node");
    assert_eq!(assignment.generation, 1);
    assert_eq!(request.node_session_id, "boot");
    assert_eq!(request.creation_generation, 1);
    assert_eq!(request.creation_request_id, "create-1");
    assert_eq!(request.runtime_id, "t-direct-1");
    assert_eq!(request.ownership_generation, 1);
    let config = request.config.as_ref().expect("resolved config");
    assert_eq!(config.environment_id, "t-direct");
    assert_eq!(config.access_revision, 2);
    assert_eq!(config.creation_generation, 1);
    assert_eq!(config.creation_request_id, "create-1");
    assert_eq!(config.policies.len(), 1);
    assert_eq!(config.policies[0].id, "code-pr");
    assert_eq!(config.policies[0].version, 1);
    assert!(config.bindings.is_empty());

    let stored = session.get("t-direct").await.unwrap();
    let observation = stored.access.unwrap().applied.unwrap();
    assert_eq!(observation.revision, 2);
    assert_eq!(observation.runtime_id, "t-direct-1");
    assert_eq!(observation.ownership_generation, 1);

    // A replay returns the already-applied state without another node RPC.
    let replay = service
        .grant_access(api_request(grant("t-direct", "d-1", 1, "code-pr", 1)))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.idempotent);
    assert_eq!(replay.applied_revision, 2);
    assert_eq!(replay.state, pb::AccessUpdateState::Applied as i32);
    assert_eq!(applied.lock().unwrap().len(), 1);
    server.abort();

    // A later change whose node delivery fails stays persisted with the
    // previous effective observation intact (applying), never clearing the
    // last successful observation of the current execution.
    let pending = service
        .grant_access(api_request(grant("t-direct", "d-2", 2, "code-pr", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(pending.desired_revision, 3);
    assert_eq!(pending.applied_revision, 2);
    assert_eq!(pending.state, pb::AccessUpdateState::Applying as i32);
    let stored = session.get("t-direct").await.unwrap();
    let access = stored.access.unwrap();
    assert_eq!(access.revision, 3);
    assert_eq!(access.applied.unwrap().revision, 2);
    let view = service
        .get_environment_access(api_request(pb::GetEnvironmentAccessRequest {
            environment_id: "t-direct".into(),
            caller: caller(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(view.revision, 3);
    assert_eq!(view.applied_revision, 2);
    assert_eq!(view.state, pb::AccessUpdateState::Applying as i32);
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
