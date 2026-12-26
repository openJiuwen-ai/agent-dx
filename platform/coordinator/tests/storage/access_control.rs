//! Access-control storage integration (calls 1-2 of the egress design):
//! immutable artifact publication, revision-checked access changes, the
//! receipt/index that make grant and revoke idempotent, and the
//! revision-strict runtime-side observation write.
use super::*;
use adx_coordinator::storage::PublishOutcome;
use adx_core::access_control::{
    AccessPolicyRef, AccessRequestIndex, AccessUpdateReceipt, AccessUpdateState, EnvironmentAccess,
    EnvironmentAccessRequest, HttpMatch, PolicyDefinition, PolicyRule,
};

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn concurrent_publishes_converge_without_losing_a_version() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await.unwrap();
    session
        .append_policy_version(
            "demo",
            &policy("code-pr", "base.example.com"),
            "administrator",
        )
        .await
        .unwrap();

    // Two distinct definitions race on the same record: compare-and-set makes
    // both append, without overwriting each other or skipping a version.
    let left_policy = policy("code-pr", "left.example.com");
    let right_policy = policy("code-pr", "right.example.com");
    let (left, right) = tokio::join!(
        session.append_policy_version("demo", &left_policy, "administrator"),
        session.append_policy_version("demo", &right_policy, "administrator"),
    );
    let _ = left.unwrap();
    let _ = right.unwrap();

    let record = session
        .policy_record("demo", "code-pr")
        .await
        .unwrap()
        .expect("artifact exists");
    assert_eq!(record.latest, 3);
    assert_eq!(record.versions.len(), 3);
    let hosts: Vec<&str> = record
        .versions
        .values()
        .map(|version| version.definition.rules[0].match_.host.as_str())
        .collect();
    assert!(hosts.contains(&"left.example.com"));
    assert!(hosts.contains(&"right.example.com"));
}

fn policy(id: &str, host: &str) -> PolicyDefinition {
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

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn policy_publish_is_idempotent_and_family_isolated() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await.unwrap();

    let created = session
        .append_policy_version(
            "demo",
            &policy("code-pr", "code.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    assert_eq!(created, PublishOutcome::Created(1));

    // Same content again: an idempotent hit, never a new version.
    let replay = session
        .append_policy_version(
            "demo",
            &policy("code-pr", "code.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    assert_eq!(replay, PublishOutcome::Idempotent(1));

    // Changed content appends a version; artifacts are immutable.
    let second = session
        .append_policy_version(
            "demo",
            &policy("code-pr", "git.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    assert_eq!(second, PublishOutcome::Created(2));

    let record = session
        .policy_record("demo", "code-pr")
        .await
        .unwrap()
        .expect("artifact exists");
    assert_eq!(record.latest, 2);
    assert_eq!(record.versions.len(), 2);
    assert_eq!(record.versions[&1].definition.rules.len(), 1);
    let host = record.versions[&2].definition.rules[0].match_.host.clone();
    assert_eq!(host, "git.example.com");
    assert!(!record.versions[&1].published_by.is_empty());

    // The same artifact ID never leaks across tenants.
    assert!(session
        .policy_record("other", "code-pr")
        .await
        .unwrap()
        .is_none());
}

// ===== Environment access management (call 2) =====

fn managed_spec(id: &str) -> EnvironmentSpec {
    let mut configured = spec(id);
    configured.policy_access = Some(EnvironmentAccessRequest {
        policy_refs: Vec::new(),
    });
    configured
}

async fn managed_environment(session: &adx_coordinator::storage::Session, id: &str) {
    session
        .register_session(
            node("node"),
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
            Some(adx_coordinator::storage::NodeSession {
                id: "seed".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    session
        .reserve_with_request(
            managed_spec(id),
            Assignment {
                environment_id: id.into(),
                node_id: "node".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            "create-1",
        )
        .await
        .unwrap();
}

fn next_access(operation: &str, revision: u64) -> EnvironmentAccess {
    EnvironmentAccess {
        revision,
        policy_refs: vec![AccessPolicyRef {
            id: "code-pr".into(),
            version: 1,
            expires_at_unix_ms: None,
        }],
        operation_id: operation.into(),
        applied: None,
    }
}

fn receipt(id: &str, operation: &str, revision: u64) -> AccessUpdateReceipt {
    AccessUpdateReceipt {
        operation_id: operation.into(),
        request_id: operation.into(),
        environment_id: id.into(),
        desired_revision: revision,
        state: AccessUpdateState::Persisted,
        reason: None,
        updated_at_unix_ms: 1,
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn managed_create_persists_its_initial_access_receipt() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-create").await;

    let stored = session.get("t-create").await.unwrap();
    let access = stored.access.as_ref().unwrap();
    assert_eq!(access.revision, 1);
    assert_eq!(access.operation_id, "create-1");
    let receipt = session
        .access_update_receipt("tenant", "t-create", "create-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.request_id, "create-1");
    assert_eq!(receipt.desired_revision, 1);
    assert_eq!(receipt.state, AccessUpdateState::Persisted);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn access_change_installs_node_receipt_and_index_together() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-cas").await;

    // The receipt must describe exactly the change it is installed with.
    let error = session
        .apply_access_change(
            "t-cas",
            1,
            next_access("op-1", 2),
            &receipt("other", "op-1", 2),
            &AccessRequestIndex {
                operation_id: "op-1".into(),
                digest: "digest-1".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Invalid(_)));

    session
        .apply_access_change(
            "t-cas",
            1,
            next_access("op-1", 2),
            &receipt("t-cas", "op-1", 2),
            &AccessRequestIndex {
                operation_id: "op-1".into(),
                digest: "digest-1".into(),
            },
        )
        .await
        .unwrap();
    let stored = session.get("t-cas").await.unwrap();
    let access = stored.access.clone().unwrap();
    assert_eq!(access.revision, 2);
    assert_eq!(access.operation_id, "op-1");
    assert_eq!(access.policy_refs.len(), 1);
    assert_eq!(
        session
            .access_update_receipt("tenant", "t-cas", "op-1")
            .await
            .unwrap()
            .unwrap()
            .desired_revision,
        2
    );
    assert_eq!(
        session
            .access_request_index("tenant", "t-cas", "op-1")
            .await
            .unwrap()
            .unwrap()
            .digest,
        "digest-1"
    );

    // A stale revision expectation loses the compare-and-set and changes
    // nothing: node, receipt and index stay at the accepted change.
    let error = session
        .apply_access_change(
            "t-cas",
            1,
            next_access("op-2", 3),
            &receipt("t-cas", "op-2", 3),
            &AccessRequestIndex {
                operation_id: "op-2".into(),
                digest: "digest-2".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error, Error::Conflict);
    assert_eq!(
        session.get("t-cas").await.unwrap().access.unwrap().revision,
        2
    );
    assert!(session
        .access_update_receipt("tenant", "t-cas", "op-2")
        .await
        .unwrap()
        .is_none());
    assert!(session
        .access_request_index("tenant", "t-cas", "op-2")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn concurrent_access_changes_settle_exactly_one() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-race").await;

    let left_receipt = receipt("t-race", "left", 2);
    let left_index = AccessRequestIndex {
        operation_id: "left".into(),
        digest: "left".into(),
    };
    let right_receipt = receipt("t-race", "right", 2);
    let right_index = AccessRequestIndex {
        operation_id: "right".into(),
        digest: "right".into(),
    };
    let left = session.apply_access_change(
        "t-race",
        1,
        next_access("left", 2),
        &left_receipt,
        &left_index,
    );
    let right = session.apply_access_change(
        "t-race",
        1,
        next_access("right", 2),
        &right_receipt,
        &right_index,
    );
    let (left, right) = tokio::join!(left, right);
    let settled = [left, right];
    assert_eq!(
        settled.iter().filter(|result| result.is_ok()).count(),
        1,
        "exactly one concurrent change may win the revision"
    );
    let stored = session.get("t-race").await.unwrap().access.unwrap();
    assert_eq!(stored.revision, 2);
    for operation in ["left", "right"] {
        let receipt = session
            .access_update_receipt("tenant", "t-race", operation)
            .await
            .unwrap();
        let index = session
            .access_request_index("tenant", "t-race", operation)
            .await
            .unwrap();
        if operation == stored.operation_id {
            assert!(receipt.is_some(), "winner keeps its receipt");
            assert!(index.is_some(), "winner keeps its idempotency index");
        } else {
            assert!(receipt.is_none(), "loser installs nothing");
            assert!(index.is_none(), "loser installs nothing");
        }
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn receipts_advance_forward_only_and_terminal_states_hold() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-receipt").await;
    session
        .apply_access_change(
            "t-receipt",
            1,
            next_access("op-1", 2),
            &receipt("t-receipt", "op-1", 2),
            &AccessRequestIndex {
                operation_id: "op-1".into(),
                digest: "digest-1".into(),
            },
        )
        .await
        .unwrap();

    // Persisted -> Applying -> Applied.
    assert_eq!(
        session
            .advance_access_receipt(
                "tenant",
                "t-receipt",
                "op-1",
                AccessUpdateState::Applying,
                None
            )
            .await
            .unwrap()
            .unwrap()
            .state,
        AccessUpdateState::Applying
    );
    assert_eq!(
        session
            .advance_access_receipt(
                "tenant",
                "t-receipt",
                "op-1",
                AccessUpdateState::Applied,
                None
            )
            .await
            .unwrap()
            .unwrap()
            .state,
        AccessUpdateState::Applied
    );
    // Terminal receipts reject every further transition, keeping their state.
    assert_eq!(
        session
            .advance_access_receipt(
                "tenant",
                "t-receipt",
                "op-1",
                AccessUpdateState::Failed,
                Some("late report".into())
            )
            .await
            .unwrap()
            .unwrap()
            .state,
        AccessUpdateState::Applied
    );
    // A create-time operation keeps no receipt; late lookups see nothing.
    assert!(session
        .advance_access_receipt(
            "tenant",
            "t-receipt",
            "missing",
            AccessUpdateState::Applied,
            None
        )
        .await
        .unwrap()
        .is_none());

    // A failed change keeps its reason for the receipt history.
    session
        .apply_access_change(
            "t-receipt",
            2,
            next_access("op-2", 3),
            &receipt("t-receipt", "op-2", 3),
            &AccessRequestIndex {
                operation_id: "op-2".into(),
                digest: "digest-2".into(),
            },
        )
        .await
        .unwrap();
    let failed = session
        .advance_access_receipt(
            "tenant",
            "t-receipt",
            "op-2",
            AccessUpdateState::Failed,
            Some("fence refused".into()),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.state, AccessUpdateState::Failed);
    assert_eq!(failed.reason.as_deref(), Some("fence refused"));

    // The previous change's receipt moves to superseded without overwriting
    // the terminal outcome of an already-settled operation.
    assert_eq!(
        session
            .advance_access_receipt(
                "tenant",
                "t-receipt",
                "op-1",
                AccessUpdateState::Superseded,
                None
            )
            .await
            .unwrap()
            .unwrap()
            .state,
        AccessUpdateState::Applied
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn access_observations_are_revision_strict() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-observe").await;
    session
        .apply_access_change(
            "t-observe",
            1,
            next_access("op-1", 2),
            &receipt("t-observe", "op-1", 2),
            &AccessRequestIndex {
                operation_id: "op-1".into(),
                digest: "digest-1".into(),
            },
        )
        .await
        .unwrap();

    let observation = adx_core::access_control::AccessAppliedObservation {
        revision: 2,
        runtime_id: "t-observe-1".into(),
        ownership_generation: 1,
        applied_at_unix_ms: 5,
    };
    // A report for a revision the node never installed changes nothing.
    let stale = adx_core::access_control::AccessAppliedObservation {
        revision: 1,
        runtime_id: "t-observe-1".into(),
        ownership_generation: 1,
        applied_at_unix_ms: 4,
    };
    assert!(!session
        .record_access_observation("t-observe", stale.clone())
        .await
        .unwrap());
    assert!(session
        .get("t-observe")
        .await
        .unwrap()
        .access
        .unwrap()
        .applied
        .is_none());

    assert!(session
        .record_access_observation("t-observe", observation.clone())
        .await
        .unwrap());
    assert_eq!(
        session
            .get("t-observe")
            .await
            .unwrap()
            .access
            .unwrap()
            .applied,
        Some(observation.clone())
    );

    // Once a newer revision won, the old confirmation is gone: the new
    // revision has not been confirmed by any runtime yet.
    session
        .apply_access_change(
            "t-observe",
            2,
            next_access("op-2", 3),
            &receipt("t-observe", "op-2", 3),
            &AccessRequestIndex {
                operation_id: "op-2".into(),
                digest: "digest-2".into(),
            },
        )
        .await
        .unwrap();
    assert!(session
        .get("t-observe")
        .await
        .unwrap()
        .access
        .unwrap()
        .applied
        .is_none());

    // The older revision can no longer record against the new node.
    assert!(!session
        .record_access_observation("t-observe", stale)
        .await
        .unwrap());
    // The current revision accepts a fresh confirmation.
    let fresh = adx_core::access_control::AccessAppliedObservation {
        revision: 3,
        runtime_id: "t-observe-2".into(),
        ownership_generation: 1,
        applied_at_unix_ms: 6,
    };
    assert!(session
        .record_access_observation("t-observe", fresh.clone())
        .await
        .unwrap());
    assert_eq!(
        session
            .get("t-observe")
            .await
            .unwrap()
            .access
            .unwrap()
            .applied,
        Some(fresh)
    );

    // Unmanaged environments have no access node to confirm.
    session
        .reserve(
            spec("t-plain-env"),
            Assignment {
                environment_id: "t-plain-env".into(),
                node_id: "node".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
        )
        .await
        .unwrap();
    assert!(!session
        .record_access_observation("t-plain-env", observation)
        .await
        .unwrap());
}
