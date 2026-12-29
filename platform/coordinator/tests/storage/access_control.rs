//! Access-control storage integration: immutable artifact publication,
//! revision-checked access changes with a lifecycle-scoped idempotency index,
//! the schema fence around managed state, and the execution-scoped applied
//! observation.
use super::*;
use adx_coordinator::storage::PublishOutcome;
use adx_core::access_control::{
    AccessAppliedObservation, AccessPolicyRef, AccessRequestIndex, EnvironmentAccess,
    EnvironmentAccessRequest, HttpMatch, PolicyDefinition, PolicyRule,
};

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

// ===== Environment access management =====

fn managed_spec(id: &str) -> EnvironmentSpec {
    let mut configured = spec(id);
    configured.policy_access = Some(EnvironmentAccessRequest {
        policy_refs: Vec::new(),
    });
    configured
}

fn assignment(id: &str, generation: u64) -> Assignment {
    Assignment {
        environment_id: id.into(),
        node_id: "node".into(),
        shard_id: 0,
        generation,
        devices: vec![],
    }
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
        .reserve_with_request(managed_spec(id), assignment(id, 1), "create-1")
        .await
        .unwrap();
}

fn next_access(revision: u64) -> EnvironmentAccess {
    EnvironmentAccess {
        revision,
        policy_refs: vec![AccessPolicyRef {
            id: "code-pr".into(),
            version: 1,
            expires_at_unix_ms: None,
        }],
        applied: None,
    }
}

fn index(operation: &str, digest: &str, desired_revision: u64) -> AccessRequestIndex {
    AccessRequestIndex {
        operation_id: operation.into(),
        digest: digest.into(),
        desired_revision,
    }
}

fn observation(revision: u64, runtime_id: &str, generation: u64) -> AccessAppliedObservation {
    AccessAppliedObservation {
        revision,
        runtime_id: runtime_id.into(),
        ownership_generation: generation,
        applied_at_unix_ms: 5,
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn managed_create_persists_initial_access_without_a_receipt_key() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-create").await;

    let stored = session.get("t-create").await.unwrap();
    let access = stored.access.as_ref().unwrap();
    assert_eq!(access.revision, 1);
    assert!(access.applied.is_none());
    assert!(session
        .access_request_index("tenant", "t-create", 1, "create-1", "create-1")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn access_change_installs_node_and_lifecycle_scoped_index_together() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-cas").await;

    // The index must describe exactly the change it is installed with.
    let error = session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-cas",
            1,
            next_access(2),
            &index("create-1", "digest-1", 2),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Invalid(_)));
    let error = session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-cas",
            1,
            next_access(2),
            &index("op-1", "digest-1", 3),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Invalid(_)));

    session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-cas",
            1,
            next_access(2),
            &index("op-1", "digest-1", 2),
        )
        .await
        .unwrap();
    let stored = session.get("t-cas").await.unwrap();
    let access = stored.access.clone().unwrap();
    assert_eq!(access.revision, 2);
    assert_eq!(access.policy_refs.len(), 1);
    let stored_index = session
        .access_request_index("tenant", "t-cas", 1, "create-1", "op-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_index.operation_id, "op-1");
    assert_eq!(stored_index.digest, "digest-1");
    assert_eq!(stored_index.desired_revision, 2);

    // The index is scoped to the verified environment lifetime and tenant.
    assert!(session
        .access_request_index("tenant", "t-cas", 2, "create-2", "op-1")
        .await
        .unwrap()
        .is_none());
    assert!(session
        .access_request_index("other", "t-cas", 1, "create-1", "op-1")
        .await
        .unwrap()
        .is_none());

    // A stale revision expectation loses the compare-and-set and changes
    // nothing: node and index stay at the accepted change.
    let error = session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-cas",
            1,
            next_access(2),
            &index("op-2", "digest-2", 2),
        )
        .await
        .unwrap_err();
    assert_eq!(error, Error::Conflict);
    assert_eq!(
        session.get("t-cas").await.unwrap().access.unwrap().revision,
        2
    );
    assert!(session
        .access_request_index("tenant", "t-cas", 1, "create-1", "op-2")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn access_change_rechecks_lifetime_after_same_name_rebuild() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-life").await;

    // Delete the first lifetime and rebuild the same name with generation 2
    // anchored to create-2.
    let mut record = running(managed_spec("t-life"), assignment("t-life", 1));
    record.state = EnvironmentState::Deleted;
    record.resources_held = false;
    record.runtime.ip = None;
    record.revision += 1;
    session.commit(record).await.unwrap();
    session
        .reserve_with_request(managed_spec("t-life"), assignment("t-life", 2), "create-2")
        .await
        .unwrap();
    session
        .commit(running(managed_spec("t-life"), assignment("t-life", 2)))
        .await
        .unwrap();

    // A first-lifetime mutation is rejected against the rebuilt environment
    // and leaves its access and index unchanged.
    let error = session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-life",
            1,
            next_access(2),
            &index("stale-op", "old", 2),
        )
        .await
        .unwrap_err();
    assert_eq!(error, Error::NotFound);
    assert_eq!(
        session
            .get("t-life")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        1
    );
    assert!(session
        .access_request_index("tenant", "t-life", 1, "create-1", "stale-op")
        .await
        .unwrap()
        .is_none());

    session
        .apply_access_change(
            "tenant",
            2,
            "create-2",
            "t-life",
            1,
            next_access(2),
            &index("new-op", "new", 2),
        )
        .await
        .unwrap();
    assert_eq!(
        session
            .get("t-life")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        2
    );

    // Wrong tenant and wrong creation generation are also lifetime misses.
    for (tenant, generation, creation) in [
        ("other", 2, "create-2"),
        ("tenant", 1, "create-2"),
        ("tenant", 2, "create-1"),
    ] {
        let error = session
            .apply_access_change(
                tenant,
                generation,
                creation,
                "t-life",
                2,
                next_access(3),
                &index("miss", "miss", 3),
            )
            .await
            .unwrap_err();
        assert_eq!(error, Error::NotFound);
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn concurrent_access_changes_settle_exactly_one() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-race").await;

    let left_index = index("left", "left", 2);
    let right_index = index("right", "right", 2);
    let left = session.apply_access_change(
        "tenant",
        1,
        "create-1",
        "t-race",
        1,
        next_access(2),
        &left_index,
    );
    let right = session.apply_access_change(
        "tenant",
        1,
        "create-1",
        "t-race",
        1,
        next_access(2),
        &right_index,
    );
    let (left, right) = tokio::join!(left, right);
    let settled = [left, right];
    assert_eq!(
        settled.iter().filter(|result| result.is_ok()).count(),
        1,
        "exactly one concurrent change may win the revision"
    );
    assert_eq!(
        session
            .get("t-race")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        2
    );
    let mut installed = Vec::new();
    for operation in ["left", "right"] {
        let stored = session
            .access_request_index("tenant", "t-race", 1, "create-1", operation)
            .await
            .unwrap();
        if let Some(stored) = stored {
            assert_eq!(stored.desired_revision, 2);
            installed.push(operation);
        }
    }
    assert_eq!(
        installed.len(),
        1,
        "only the winner keeps its idempotency index"
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn observations_bind_to_the_current_execution_and_survive_new_revisions() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    managed_environment(&session, "t-observe").await;

    // Without an effective execution, reports are ignored until one exists.
    let current = observation(1, "t-observe-1", 1);
    assert!(!session
        .record_access_observation("tenant", 1, "create-1", "t-observe", current.clone())
        .await
        .unwrap());

    session
        .commit(running(
            managed_spec("t-observe"),
            assignment("t-observe", 1),
        ))
        .await
        .unwrap();
    session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-observe",
            1,
            next_access(2),
            &index("op-1", "digest-1", 2),
        )
        .await
        .unwrap();

    // Old revision, wrong runtime and wrong ownership generation are ignored.
    for wrong in [
        observation(1, "t-observe-1", 1),
        observation(2, "t-observe-2", 1),
        observation(2, "t-observe-1", 2),
    ] {
        assert!(!session
            .record_access_observation("tenant", 1, "create-1", "t-observe", wrong)
            .await
            .unwrap());
    }
    let applied = observation(2, "t-observe-1", 1);
    assert!(session
        .record_access_observation("tenant", 1, "create-1", "t-observe", applied.clone())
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
        Some(applied.clone())
    );

    // A new revision in the same execution keeps the last successful
    // observation instead of clearing it.
    session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-observe",
            2,
            next_access(3),
            &index("op-2", "digest-2", 3),
        )
        .await
        .unwrap();
    assert_eq!(
        session
            .get("t-observe")
            .await
            .unwrap()
            .access
            .unwrap()
            .applied,
        Some(applied.clone())
    );
    assert!(session
        .record_access_observation(
            "tenant",
            1,
            "create-1",
            "t-observe",
            observation(3, "t-observe-1", 1)
        )
        .await
        .unwrap());

    // Replacing the runtime within the same ownership generation clears the
    // old execution's observation before a new report can land.
    let mut replaced = running(managed_spec("t-observe"), assignment("t-observe", 1));
    replaced.runtime.id = "t-observe-1-r1".into();
    replaced.revision = 3;
    session.commit(replaced).await.unwrap();
    assert!(session
        .get("t-observe")
        .await
        .unwrap()
        .access
        .unwrap()
        .applied
        .is_none());
    assert!(!session
        .record_access_observation(
            "tenant",
            1,
            "create-1",
            "t-observe",
            observation(3, "t-observe-1", 1)
        )
        .await
        .unwrap());
    let fresh = observation(3, "t-observe-1-r1", 1);
    assert!(session
        .record_access_observation("tenant", 1, "create-1", "t-observe", fresh.clone())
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
        .reserve(spec("t-plain-env"), assignment("t-plain-env", 1))
        .await
        .unwrap();
    assert!(!session
        .record_access_observation(
            "tenant",
            1,
            "create-1",
            "t-plain-env",
            observation(1, "t-plain-env-1", 1)
        )
        .await
        .unwrap());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn schema_one_remains_usable_until_first_managed_write() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await.unwrap();
    session
        .register(
            node("node"),
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
        )
        .await
        .unwrap();
    session
        .reserve(spec("plain"), assignment("plain", 1))
        .await
        .unwrap();
    let mut connection = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let key = "adx:{test}:control:v1";
    let read_header = |connection: &mut redis::aio::MultiplexedConnection| {
        let mut connection = connection.clone();
        async move {
            let raw: String = redis::cmd("HGET")
                .arg(key)
                .arg("header")
                .query_async(&mut connection)
                .await
                .unwrap();
            raw
        }
    };
    let raw_header = read_header(&mut connection).await;
    assert!(raw_header.contains("\"schema\":1"), "{raw_header}");
    let assert_schema_one = raw_header.clone();

    // A failed managed reservation writes no managed data and leaves the
    // header on schema 1.
    let mut missing_node = assignment("t-missing", 1);
    missing_node.node_id = "missing".into();
    assert_eq!(
        session
            .reserve_with_request(managed_spec("t-missing"), missing_node, "create-1")
            .await,
        Err(Error::NotFound)
    );
    assert!(read_header(&mut connection).await.contains("\"schema\":1"));

    // First managed write upgrades the shared header to schema 2 in the same
    // atomic write.
    session
        .append_policy_version("tenant", &policy("code-pr", "code.example.com"), "admin")
        .await
        .unwrap();
    let raw_header = read_header(&mut connection).await;
    assert!(raw_header.contains("\"schema\":2"), "{raw_header}");
    assert_ne!(raw_header, assert_schema_one);

    // A schema 1 header carrying a managed environment record is rejected on
    // read rather than interpreted as legacy data.
    session
        .reserve_with_request(
            managed_spec("t-managed"),
            assignment("t-managed", 1),
            "create-1",
        )
        .await
        .unwrap();
    let downgraded = raw_header.replace("\"schema\":2", "\"schema\":1");
    assert_ne!(downgraded, raw_header);
    let _: bool = redis::cmd("HSET")
        .arg(key)
        .arg("header")
        .arg(&downgraded)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(session.get("t-managed").await.is_err());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn schema_two_managed_fields_survive_lifecycle_change_and_observation() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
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
            managed_spec("t-fields"),
            assignment("t-fields", 1),
            "create-1",
        )
        .await
        .unwrap();
    session
        .commit(running(managed_spec("t-fields"), assignment("t-fields", 1)))
        .await
        .unwrap();
    session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-fields",
            1,
            next_access(2),
            &index("op-1", "digest-1", 2),
        )
        .await
        .unwrap();
    let applied = observation(2, "t-fields-1", 1);
    assert!(session
        .record_access_observation("tenant", 1, "create-1", "t-fields", applied)
        .await
        .unwrap());

    // Lifecycle commit, access change and observation all retain access,
    // spec.policy_access and result.spec.policy_access on schema 2.
    let mut lifecycle = running(managed_spec("t-fields"), assignment("t-fields", 1));
    lifecycle.revision = 3;
    session.commit(lifecycle.clone()).await.unwrap();
    let stored = session.get("t-fields").await.unwrap();
    assert!(stored.access.is_some());
    assert!(stored.spec.policy_access.is_some());
    assert!(stored
        .result
        .as_ref()
        .is_some_and(|result| result.spec.policy_access.is_some()));
    session
        .apply_access_change(
            "tenant",
            1,
            "create-1",
            "t-fields",
            2,
            next_access(3),
            &index("op-2", "digest-2", 3),
        )
        .await
        .unwrap();
    assert!(session
        .record_access_observation(
            "tenant",
            1,
            "create-1",
            "t-fields",
            observation(3, "t-fields-1", 1)
        )
        .await
        .unwrap());
    let stored = session.get("t-fields").await.unwrap();
    assert_eq!(stored.access.unwrap().revision, 3);
    assert!(stored.spec.policy_access.is_some());
    assert!(stored
        .result
        .as_ref()
        .is_some_and(|result| result.spec.policy_access.is_some()));

    // A writer that only checked the old schema 1 header would fail its CAS
    // after the upgrade and cannot overwrite the managed record.
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let old_header = "{\"schema\":1}";
    let applied: u8 = redis::cmd("EVAL")
        .arg("if redis.call('HGET',KEYS[1],'header') ~= ARGV[1] then return 0 end; redis.call('HSET',KEYS[1],'environment:t-fields',ARGV[2]); return 1")
        .arg(1)
        .arg("adx:{test}:control:v1")
        .arg(old_header)
        .arg("{}")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(applied, 0);
    assert_eq!(
        session
            .get("t-fields")
            .await
            .unwrap()
            .access
            .unwrap()
            .revision,
        3
    );
}

async fn redis_command_calls(url: &str, command: &str) -> u64 {
    let client = redis::Client::open(url).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut connection)
        .await
        .unwrap();
    let prefix = format!("cmdstat_{command}:calls=");
    info.lines()
        .find_map(|line| {
            line.strip_prefix(&prefix)
                .and_then(|value| value.split(',').next())
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or(0)
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn policy_version_cache_hits_cold_and_hot_reads_tenant_and_authority() {
    use adx_coordinator::storage::PolicyVersionLookup;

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

    let eval_before = redis_command_calls(&rig.url, "eval").await;
    let hmget_before = redis_command_calls(&rig.url, "hmget").await;
    let cold = session.policy_version("demo", "code-pr", 1).await.unwrap();
    let PolicyVersionLookup::Defined(cold) = cold else {
        panic!("published policy version must resolve")
    };
    assert_eq!(redis_command_calls(&rig.url, "eval").await - eval_before, 1);
    assert_eq!(
        redis_command_calls(&rig.url, "hmget").await - hmget_before,
        1
    );

    // A hot lookup serves the same immutable definition with zero Redis calls.
    let eval_before = redis_command_calls(&rig.url, "eval").await;
    let hmget_before = redis_command_calls(&rig.url, "hmget").await;
    let hot = session.policy_version("demo", "code-pr", 1).await.unwrap();
    let PolicyVersionLookup::Defined(hot) = hot else {
        panic!("published policy version must resolve")
    };
    assert!(std::sync::Arc::ptr_eq(&cold, &hot));
    assert_eq!(redis_command_calls(&rig.url, "eval").await, eval_before);
    assert_eq!(redis_command_calls(&rig.url, "hmget").await, hmget_before);

    // Missing policies and versions are never cached.
    for _ in 0..2 {
        let eval_before = redis_command_calls(&rig.url, "eval").await;
        let missing = session.policy_version("demo", "missing", 1).await.unwrap();
        assert!(matches!(missing, PolicyVersionLookup::PolicyMissing));
        assert_eq!(redis_command_calls(&rig.url, "eval").await - eval_before, 1);
        let eval_before = redis_command_calls(&rig.url, "eval").await;
        let missing = session.policy_version("demo", "code-pr", 99).await.unwrap();
        assert!(matches!(missing, PolicyVersionLookup::VersionMissing));
        assert_eq!(redis_command_calls(&rig.url, "eval").await - eval_before, 1);
    }

    // Cache keys are tenant scoped even for the same policy id and version.
    session
        .append_policy_version(
            "other",
            &policy("code-pr", "other.example.com"),
            "administrator",
        )
        .await
        .unwrap();
    let PolicyVersionLookup::Defined(other) =
        session.policy_version("other", "code-pr", 1).await.unwrap()
    else {
        panic!("published policy version must resolve")
    };
    assert_eq!(other.rules[0].match_.host, "other.example.com");
    let PolicyVersionLookup::Defined(demo) =
        session.policy_version("demo", "code-pr", 1).await.unwrap()
    else {
        panic!("published policy version must resolve")
    };
    assert_eq!(demo.rules[0].match_.host, "base.example.com");

    // Switching the authoritative session isolates the old cache: the old
    // session neither serves cached definitions nor reads successfully, while
    // the new session starts with its own empty cache and reads Redis.
    let next = db.begin(1).await.unwrap();
    assert_eq!(
        session
            .policy_version("demo", "code-pr", 1)
            .await
            .unwrap_err(),
        Error::Conflict
    );
    let eval_before = redis_command_calls(&rig.url, "eval").await;
    assert!(matches!(
        next.policy_version("demo", "code-pr", 1).await.unwrap(),
        PolicyVersionLookup::Defined(_)
    ));
    assert_eq!(redis_command_calls(&rig.url, "eval").await - eval_before, 1);
}
