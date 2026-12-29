use super::*;
use adx_coordinator::auth::{digest, Credential, CredentialMetadata};

fn admin() -> Credential {
    Credential {
        tenant_id: "admin".into(),
        administrator: true,
        expires_at_unix_seconds: 0,
        metadata: None,
    }
}
fn key(name: &str) -> String {
    format!("admin-rotation-{name}-012345678901234567890123456789")
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn rolling_upgrade_credential_comparisons_use_the_inspected_record() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let mut tenant = admin();
    tenant.administrator = false;
    tenant.tenant_id = "tenant".into();
    let raw = key("tenant");
    let id = digest(&raw).unwrap();
    session.bootstrap_credential(&raw, &tenant).await.unwrap();
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let mut wire = serde_json::to_value(&tenant).unwrap();
    wire["hint"] = true.into();
    let _: usize = redis::cmd("HSET")
        .arg("adx:{test}:control:v1:credentials")
        .arg(&id)
        .arg(wire.to_string())
        .query_async(&mut conn)
        .await
        .unwrap();
    let next = rig.store().await.begin(1).await.unwrap();
    next.reconcile_administrators(&[(key("new"), admin())])
        .await
        .unwrap();
    next.bootstrap_credential(&raw, &tenant).await.unwrap();
    assert_eq!(
        next.bootstrap_credential(&raw, &admin()).await,
        Err(Error::Conflict)
    );
    next.revoke_credential(&id).await.unwrap();
    next.bootstrap_credential(&raw, &tenant).await.unwrap();
    assert!(matches!(next.credential(&id).await, Err(Error::NotFound)));
}

#[test]
fn legacy_credential_json_deserializes_without_metadata_or_key_material() {
    let credential: Credential = serde_json::from_str(
        r#"{"tenant_id":"tenant","administrator":false,"expires_at_unix_seconds":0}"#,
    )
    .unwrap();
    assert_eq!(credential.metadata, None);
    let encoded = serde_json::to_string(&credential).unwrap();
    assert!(!encoded.contains("api_key"));
    assert!(!encoded.contains("raw"));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn public_key_revoke_is_tenant_bound_atomic_and_permanent() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let raw = format!("adx_{}", "a".repeat(64));
    let metadata = CredentialMetadata {
        public_id: uuid::Uuid::new_v4().to_string(),
        name: "managed".into(),
        created_at_unix_ms: 1,
        prefix: "adx_".into(),
        value_length: 64,
        masked_value_prefix: "aa".into(),
        masked_value_suffix: "aaaa".into(),
    };
    let credential = Credential {
        tenant_id: "tenant".into(),
        administrator: false,
        expires_at_unix_seconds: 0,
        metadata: Some(metadata.clone()),
    };
    session
        .bootstrap_credential(&raw, &credential)
        .await
        .unwrap();
    let id = digest(&raw).unwrap();
    let client = redis::Client::open(redis.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let stored: String = redis::cmd("HGET")
        .arg("adx:{test}:control:v1:credentials")
        .arg(&id)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(!stored.contains(&raw));
    assert!(matches!(
        session
            .revoke_credential_public(&metadata.public_id, "other")
            .await,
        Err(Error::NotFound)
    ));
    assert!(session.credential(&id).await.is_ok());
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:credentials")
        .arg("corrupt")
        .arg("{")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    assert!(matches!(
        session
            .revoke_credential_public(&metadata.public_id, "tenant")
            .await,
        Err(Error::Unavailable(_))
    ));
    assert!(session.credential(&id).await.is_ok());
    redis::cmd("HDEL")
        .arg("adx:{test}:control:v1:credentials")
        .arg("corrupt")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    session
        .revoke_credential_public(&metadata.public_id.to_uppercase(), "tenant")
        .await
        .unwrap();
    assert!(matches!(
        session
            .revoke_credential_public(&metadata.public_id, "tenant")
            .await,
        Err(Error::NotFound)
    ));
    session
        .bootstrap_credential(&raw, &credential)
        .await
        .unwrap();
    assert!(matches!(
        session.credential(&id).await,
        Err(Error::NotFound)
    ));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn administrator_rotation_is_atomic_persistent_and_preserves_tenant_keys() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let first = store.begin(1).await.unwrap();
    let old = key("old");
    let new = key("new");
    let tenant = key("tenant");
    first.bootstrap_credential(&old, &admin()).await.unwrap();
    first
        .bootstrap_credential(
            &tenant,
            &Credential {
                tenant_id: "tenant".into(),
                administrator: false,
                expires_at_unix_seconds: 0,
                metadata: None,
            },
        )
        .await
        .unwrap();
    let desired = vec![(new.clone(), admin())];
    first.reconcile_administrators(&desired).await.unwrap();
    // A lost reply can be retried without rotating again or touching tenant keys.
    first.reconcile_administrators(&desired).await.unwrap();
    assert!(matches!(
        first.credential(&digest(&old).unwrap()).await,
        Err(Error::NotFound)
    ));
    assert!(first.credential(&digest(&tenant).unwrap()).await.is_ok());
    assert!(
        first
            .credential(&digest(&new).unwrap())
            .await
            .unwrap()
            .administrator
    );
    let second = store.begin(1).await.unwrap();
    assert!(matches!(
        first.reconcile_administrators(&desired).await,
        Err(Error::Conflict)
    ));
    second.reconcile_administrators(&desired).await.unwrap();
    assert!(second
        .reconcile_administrators(&[(old.clone(), admin())])
        .await
        .is_err());
    second.bootstrap_credential(&old, &admin()).await.unwrap();
    assert!(matches!(
        second.credential(&digest(&old).unwrap()).await,
        Err(Error::NotFound)
    ));
    assert!(second.credential(&digest(&new).unwrap()).await.is_ok());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn administrator_rotation_rejects_invalid_set_without_removing_current_key() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let current = key("current");
    session
        .reconcile_administrators(&[(current.clone(), admin())])
        .await
        .unwrap();
    let mut expired = admin();
    expired.expires_at_unix_seconds = 1;
    for bad in [
        vec![],
        vec![("short".into(), admin())],
        vec![(key("expired"), expired)],
        vec![(current.clone(), admin()), (current.clone(), admin())],
    ] {
        assert!(session.reconcile_administrators(&bad).await.is_err());
        assert!(session.credential(&digest(&current).unwrap()).await.is_ok());
    }
    let tenant = key("tenant");
    let mut tenant_credential = admin();
    tenant_credential.administrator = false;
    session
        .bootstrap_credential(&tenant, &tenant_credential)
        .await
        .unwrap();
    assert!(session
        .reconcile_administrators(&[(tenant.clone(), admin())])
        .await
        .is_err());
    assert!(session.credential(&digest(&current).unwrap()).await.is_ok());
    assert!(
        !session
            .credential(&digest(&tenant).unwrap())
            .await
            .unwrap()
            .administrator
    );
    let extra = key("extra");
    session
        .reconcile_administrators(&[(current.clone(), admin()), (extra.clone(), admin())])
        .await
        .unwrap();
    assert!(session.credential(&digest(&current).unwrap()).await.is_ok());
    assert!(session.credential(&digest(&extra).unwrap()).await.is_ok());
}
