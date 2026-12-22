use crate::{
    authorization::authorize_tenant,
    session::{Role, SessionRecord},
};

fn session(role: Role) -> SessionRecord {
    SessionRecord {
        session_id: "session".into(),
        subject_id: "actor".into(),
        role,
        tenant_id: (role == Role::TenantAdmin).then(|| "one".into()),
        created_at: 0,
        expires_at: u64::MAX,
    }
}

#[test]
fn tenant_authorization_does_not_rebind_actor_or_allow_other_targets() {
    let tenant = session(Role::TenantAdmin);
    assert!(authorize_tenant(&tenant, "one").is_ok());
    assert_eq!(
        authorize_tenant(&tenant, "two").err(),
        Some("tenant_forbidden")
    );
    let platform = session(Role::PlatformAdmin);
    for id in ["one", "two"] {
        let target = authorize_tenant(&platform, id).unwrap();
        assert_eq!(target.tenant_id, id);
    }
    assert_eq!(platform.subject_id, "actor");
    assert!(platform.tenant_id.is_none());
}
