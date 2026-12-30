use adx_core::{
    execution::{CreateOptions, Mount, MountSource, StorageSource},
    volumes::{AccessMode, Occupancy, OccupancyPhase, VolumeRef, VolumeSpec},
    Assignment,
};
use serde_json::json;

fn definition() -> serde_json::Value {
    json!({
        "tenant_id": "tenant-a",
        "id": "workspace",
        "source": {
            "type": "directory",
            "storage_domain": "sfs-main",
            "path": "workspaces/user-42"
        }
    })
}

#[test]
fn omitted_access_mode_is_shared_and_definition_is_normalized() {
    let implicit: VolumeSpec = serde_json::from_value(definition()).unwrap();
    implicit.validate().unwrap();
    assert_eq!(implicit.access_mode, AccessMode::Shared);
    let explicit: VolumeSpec = serde_json::from_value({
        let mut value = definition();
        value["access_mode"] = json!("shared");
        value
    })
    .unwrap();
    assert_eq!(implicit, explicit);
}

#[test]
fn volume_directory_is_relative_and_creation_attributes_are_explicit() {
    for path in [
        "",
        "/workspaces/user",
        "../user",
        "a/../user",
        "a//user",
        "a/./user",
        "a\\user",
    ] {
        let mut value = definition();
        value["source"]["path"] = json!(path);
        let spec: VolumeSpec = serde_json::from_value(value).unwrap();
        assert!(spec.validate().is_err(), "accepted {path:?}");
    }
    let mut spec: VolumeSpec = serde_json::from_value(definition()).unwrap();
    spec.create_options = Some(CreateOptions {
        uid: 10001,
        gid: 10001,
        mode: "0700".into(),
    });
    assert!(spec.validate().is_err());
    spec.create_if_missing = true;
    spec.validate().unwrap();
}

#[test]
fn mount_reference_excludes_inline_source_and_initialization() {
    let mut mount = Mount {
        kind: "bind".into(),
        target: "/home/jiuwen".into(),
        options: vec!["rw".into()],
        source: MountSource::Volume(VolumeRef {
            id: "workspace".into(),
            uid: Some("uid-1".into()),
        }),
        create_if_missing: false,
        create_options: None,
    };
    mount.validate().unwrap();
    let mut extended = serde_json::to_value(&mount).unwrap();
    extended["source"]["futureHint"] = 1.into();
    assert_eq!(serde_json::from_value::<Mount>(extended).unwrap(), mount);
    mount.create_if_missing = true;
    assert!(mount.validate().is_err());
    let mut value = serde_json::to_value(&mount).unwrap();
    value["source"]["Local"] = json!("/mnt/sfs/workspaces/user");
    assert!(serde_json::from_value::<Mount>(value).is_err());
}

#[test]
fn inline_sources_and_rootfs_still_use_existing_storage_types() {
    for source in [
        StorageSource::Image("registry/models:v1".into()),
        StorageSource::Local("/data".into()),
    ] {
        let mount = Mount {
            kind: "bind".into(),
            target: "/data".into(),
            options: vec!["ro".into()],
            source: MountSource::Inline(source),
            create_if_missing: false,
            create_options: None,
        };
        mount.validate().unwrap();
        assert_eq!(
            serde_json::from_value::<Mount>(serde_json::to_value(&mount).unwrap()).unwrap(),
            mount
        );
        let mut extended = serde_json::to_value(&mount).unwrap();
        extended["source"]["futureHint"] = 1.into();
        let parsed: Mount = serde_json::from_value(extended.clone()).unwrap();
        parsed.validate().unwrap();
        assert_eq!(parsed, mount);
        assert_eq!(
            serde_json::from_value::<StorageSource>(extended["source"].clone()).unwrap(),
            *mount.source.inline().unwrap()
        );
    }
}

#[test]
fn source_extensions_do_not_hide_multiple_or_invalid_sources() {
    let s3 = json!({"bucket":"b","object":"o","endpoint":"https://objects","future":true});
    let source: MountSource = serde_json::from_value(json!({"S3":s3,"hint":1})).unwrap();
    assert!(matches!(source, MountSource::Inline(StorageSource::S3(_))));
    for input in [
        json!({"Local":"/data","volume_id":"v"}),
        json!({"Image":"i","Local":"/data"}),
        json!({"Local":"/data","volume_uid":null}),
        json!({"S3":s3,"volume_id":"v"}),
        json!({"Local":null,"volume_id":"v"}),
        json!({"Local":false,"volume_id":"v"}),
        json!({"volume_uid":"x","future":1}),
        json!({"future":1}),
        json!(["/data"]),
    ] {
        assert!(
            serde_json::from_value::<MountSource>(input.clone()).is_err(),
            "{input}"
        );
    }
    assert!(serde_json::from_str::<MountSource>(r#"{"Local":"a","Local":"b"}"#).is_err());
}

#[test]
fn occupancy_identifies_a_specific_runtime_within_an_assignment() {
    let mut occupancy = Occupancy {
        volume_uid: "uid-1".into(),
        assignment: Assignment {
            environment_id: "env".into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 7,
            devices: vec![],
        },
        runtime_id: "env-7-r4".into(),
        node_session_id: "session".into(),
        phase: OccupancyPhase::Reserved,
    };
    occupancy.validate().unwrap();
    occupancy.runtime_id = "env-6".into();
    assert!(occupancy.validate().is_err());
    occupancy.assignment.generation = 0;
    occupancy.runtime_id = "env-0".into();
    assert!(occupancy.validate().is_err());
}

#[test]
fn occupancy_accepts_the_full_qualified_environment_name_without_relaxing_other_identities() {
    let environment = format!("{}-{}", "s".repeat(256), "n".repeat(256));
    let mut occupancy = Occupancy {
        volume_uid: "volume-uid".into(),
        assignment: Assignment {
            environment_id: environment.clone(),
            node_id: "node-a".into(),
            shard_id: 0,
            generation: 7,
            devices: Vec::new(),
        },
        runtime_id: adx_core::runtime_id(&environment, 7),
        node_session_id: "session-a".into(),
        phase: OccupancyPhase::Reserved,
    };
    occupancy.validate().unwrap();
    occupancy.assignment.environment_id.push('n');
    occupancy.runtime_id = adx_core::runtime_id(&occupancy.assignment.environment_id, 7);
    assert!(occupancy.validate().is_err());
    occupancy.assignment.environment_id = environment;
    occupancy.runtime_id = adx_core::runtime_id(&occupancy.assignment.environment_id, 7);
    occupancy.assignment.node_id = "n".repeat(257);
    assert!(occupancy.validate().is_err());
}

#[test]
fn volume_ids_use_the_same_url_safe_ascii_contract_for_definitions_and_references() {
    for id in ["workspace.A_0-z".to_owned(), "a".repeat(256)] {
        let mut spec: VolumeSpec = serde_json::from_value(definition()).unwrap();
        spec.id = id.clone();
        spec.validate().unwrap();
        VolumeRef { id, uid: None }.validate().unwrap();
    }
    for id in [
        "",
        "a/b",
        "a\\b",
        "$id",
        "{id}",
        "a b",
        "a%2Fb",
        "中文",
        "a?b",
        "a#b",
        ".",
        "..",
        &"a".repeat(257),
    ] {
        let mut spec: VolumeSpec = serde_json::from_value(definition()).unwrap();
        spec.id = id.into();
        assert!(spec.validate().is_err(), "accepted definition ID {id:?}");
        assert!(
            VolumeRef {
                id: id.into(),
                uid: None
            }
            .validate()
            .is_err(),
            "accepted reference ID {id:?}"
        );
    }
}

#[test]
fn dynamic_storage_domain_can_exist_before_any_node_registers() {
    let value = json!({
        "backend_id": "server:/export",
        "dynamic_nodes": true,
        "node_roots": {},
        "tenant_paths": {"tenant": "workspaces/tenant"}
    });
    let domain: adx_core::volumes::StorageDomain = serde_json::from_value(value).unwrap();
    domain.validate().unwrap();
    let fixed: adx_core::volumes::StorageDomain = serde_json::from_value(json!({
        "backend_id": "server:/export", "node_roots": {}, "tenant_paths": {}
    }))
    .unwrap();
    assert!(fixed.validate().is_err());
}

#[test]
fn base_path_isolates_dynamic_tenants_and_respects_explicit_overrides() {
    let domain: adx_core::volumes::StorageDomain = serde_json::from_value(json!({
        "backend_id": "server:/export",
        "dynamic_nodes": true,
        "node_roots": {},
        "base_path": "adx/workspaces",
        "tenant_paths": {"pinned": "custom/pinned"}
    }))
    .unwrap();
    domain.validate().unwrap();

    let volume_for = |tenant: &str, path: &str| VolumeSpec {
        tenant_id: tenant.into(),
        id: "workspace".into(),
        source: adx_core::volumes::VolumeSource::Directory {
            storage_domain: "sfs".into(),
            path: path.into(),
        },
        access_mode: AccessMode::Shared,
        create_if_missing: false,
        create_options: None,
    };

    domain
        .authorize(&volume_for("team-alpha", "adx/workspaces/team-alpha"))
        .unwrap();
    domain
        .authorize(&volume_for(
            "team-alpha",
            "adx/workspaces/team-alpha/user-1",
        ))
        .unwrap();
    domain
        .authorize(&volume_for("pinned", "custom/pinned/user-1"))
        .unwrap();

    for (tenant, path) in [
        ("team-alpha", "adx/workspaces/team-beta"),
        ("team-alpha", "adx/workspaces/team-alpha2"),
        ("team-alpha", "adx/workspaces/team-alpha2/user-1"),
        ("pinned", "adx/workspaces/pinned/user-1"),
        ("../escape", "adx/workspaces/../escape/user-1"),
        ("a/b", "adx/workspaces/a/b/user-1"),
        ("a\\b", "adx/workspaces/a\\b/user-1"),
    ] {
        assert!(
            domain.authorize(&volume_for(tenant, path)).is_err(),
            "accepted {tenant:?} at {path:?}"
        );
    }
}
