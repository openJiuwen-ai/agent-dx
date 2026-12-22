use crate::{
    audit::{AuditEvent, AuditTarget, Outcome},
    session::{Role, SessionRecord},
};

#[test]
fn download_audit_keeps_fixed_scope_and_relative_path() {
    let target = AuditTarget {
        slot: Some("secondary".into()),
        environment_id: Some("env-old".into()),
        mount_id: Some("fixed".into()),
        path: Some("docs/readme".into()),
        ..AuditTarget::binding("demo", "aliases", "stable", "user")
    };
    let value = serde_json::to_value(target).unwrap();
    assert_eq!(value["ref_kind"], "alias");
    assert_eq!(value["slot"], "secondary");
    assert_eq!(value["path"], "docs/readme");
    assert!(value.get("host_path").is_none());
}

#[test]
fn audit_preserves_platform_actor_and_target_tenant_without_credentials() {
    let actor = SessionRecord {
        session_id: "session".into(),
        subject_id: "operator".into(),
        role: Role::PlatformAdmin,
        tenant_id: None,
        created_at: 0,
        expires_at: 100,
    };
    let event = AuditEvent::new(
        &actor,
        "second",
        "console.binding.delete",
        AuditTarget {
            generation: Some("7".into()),
            ..AuditTarget::binding("app", "versions", "1", "user")
        },
        Outcome::Unknown,
    );
    let value = serde_json::to_value(event).unwrap();
    assert_eq!(value["actor"]["subject_id"], "operator");
    assert_eq!(value["actor"]["role"], "platform_admin");
    assert_eq!(value["target_tenant_id"], "second");
    assert_eq!(value["target"]["ref_kind"], "version");
    assert_eq!(value["outcome"], "unknown");
    assert!(value["actor"].get("expires_at").is_none());
    assert!(value["actor"].get("token").is_none());
}
