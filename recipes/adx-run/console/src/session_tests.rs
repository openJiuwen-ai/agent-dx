use crate::session::{LoginInput, Role, SessionRegistry};
use std::collections::BTreeMap;

#[test]
fn login_extensions_do_not_change_the_selected_principal() {
    for (kind, field, id, other, secret, role) in [
        (
            "platform_admin",
            "admin_id",
            "operator",
            "tenant_id",
            "admin-secret",
            Role::PlatformAdmin,
        ),
        (
            "tenant_admin",
            "tenant_id",
            "tenant",
            "admin_id",
            "tenant-secret",
            Role::TenantAdmin,
        ),
    ] {
        let mut input =
            serde_json::json!({"login_type":kind, (field):id, "token":secret, "hint":true});
        let parsed: LoginInput = adx_core::compat::from_value(input.clone()).unwrap();
        let (session, _) = registry().login(&parsed).unwrap();
        assert_eq!(session.role, role);
        assert_eq!(session.subject_id, id);
        for invalid in [serde_json::json!("other"), serde_json::Value::Null] {
            input[other] = invalid;
            assert!(serde_json::from_value::<LoginInput>(input.clone()).is_err());
        }
        assert!(
            serde_json::from_value::<LoginInput>(serde_json::json!([kind, id, null, secret]))
                .is_err()
        );
    }
}

fn registry() -> SessionRegistry {
    use sha2::{Digest, Sha256};
    SessionRegistry::new(
        vec![1; 32],
        3600,
        BTreeMap::from([(
            "operator".into(),
            hex::encode(Sha256::digest(b"admin-secret")),
        )]),
        BTreeMap::from([(
            "tenant".into(),
            hex::encode(Sha256::digest(b"tenant-secret")),
        )]),
    )
    .unwrap()
}

#[test]
fn platform_login_has_global_role_and_no_bound_tenant() {
    let registry = registry();
    let (session, cookie) = registry
        .login(&LoginInput::PlatformAdmin {
            admin_id: "operator".into(),
            token: "admin-secret".into(),
        })
        .unwrap();
    assert_eq!(session.role, Role::PlatformAdmin);
    assert!(session.tenant_id.is_none());
    assert_eq!(registry.verify(&cookie).unwrap().subject_id, "operator");
    assert!(registry.verify(&(cookie + "x")).is_none());
}

#[test]
fn tenant_login_is_scoped_and_logout_invalidates_cookie() {
    let registry = registry();
    let (session, cookie) = registry
        .login(&LoginInput::TenantAdmin {
            tenant_id: "tenant".into(),
            token: "tenant-secret".into(),
        })
        .unwrap();
    assert_eq!(session.role, Role::TenantAdmin);
    assert_eq!(session.tenant_id.as_deref(), Some("tenant"));
    registry.logout(&session.session_id);
    assert!(registry.verify(&cookie).is_none());
}

#[test]
fn login_rejects_wrong_or_unknown_credentials_uniformly() {
    let registry = registry();
    for id in ["operator", "missing"] {
        assert!(registry
            .login(&LoginInput::PlatformAdmin {
                admin_id: id.into(),
                token: "bad".into()
            })
            .is_err());
    }
    assert!(registry.verify("garbage.signature").is_none());
}

#[test]
fn verify_rejects_expired_session_and_another_registry_cookie() {
    use sha2::{Digest, Sha256};
    let short = SessionRegistry::new(
        vec![1; 32],
        1,
        BTreeMap::from([(
            "operator".into(),
            hex::encode(Sha256::digest(b"admin-secret")),
        )]),
        BTreeMap::new(),
    )
    .unwrap();
    let (record, cookie) = short
        .login(&LoginInput::PlatformAdmin {
            admin_id: "operator".into(),
            token: "admin-secret".into(),
        })
        .unwrap();
    assert!(registry().verify(&cookie).is_none());
    assert!(short.verify_at(&cookie, record.expires_at - 1).is_some());
    assert!(short.verify_at(&cookie, record.expires_at).is_none());
    assert!(short.verify_at(&cookie, record.created_at).is_none());
}

#[test]
fn login_budget_recovers_and_session_limit_never_evicts_an_active_login() {
    let registry = registry();
    use std::time::Duration;
    let now = std::time::Instant::now();
    for _ in 0..30 {
        registry.admit_login(None, now).unwrap();
    }
    assert_eq!(registry.admit_login(None, now), Err(60));
    let tenant = LoginInput::TenantAdmin {
        tenant_id: "tenant".into(),
        token: String::new(),
    };
    let unknown = LoginInput::TenantAdmin {
        tenant_id: "other".into(),
        token: String::new(),
    };
    assert_eq!(registry.admit_login(Some(&unknown), now), Err(60));
    for _ in 0..30 {
        registry.admit_login(Some(&tenant), now).unwrap();
    }
    assert_eq!(registry.admit_login(Some(&tenant), now), Err(60));
    registry
        .admit_login(
            Some(&LoginInput::PlatformAdmin {
                admin_id: "operator".into(),
                token: String::new(),
            }),
            now,
        )
        .unwrap();
    assert_eq!(
        registry.admit_login(None, now + Duration::from_millis(59_500)),
        Err(1)
    );
    registry
        .admit_login(None, now + Duration::from_secs(60))
        .unwrap();
    let input = LoginInput::PlatformAdmin {
        admin_id: "operator".into(),
        token: "admin-secret".into(),
    };
    let (first, cookie) = registry.login(&input).unwrap();
    for _ in 1..1024 {
        registry.login(&input).unwrap();
    }
    assert!(registry.login(&input).is_err());
    assert!(registry.verify(&cookie).is_some());
    registry.logout(&first.session_id);
    registry.login(&input).unwrap();
}
