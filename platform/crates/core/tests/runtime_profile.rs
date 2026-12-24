use adx_core::runtime_profile::{Bootstrap, Rootfs, RuntimeProfile};

fn runtime_profile(
    rootfs_type: &str,
    path: &str,
    rootfs_image: &str,
    bootstrap_type: &str,
    root: &str,
    bootstrap_image: &str,
) -> RuntimeProfile {
    RuntimeProfile {
        rootfs: Rootfs {
            runtime_class: "runc".into(),
            r#type: rootfs_type.into(),
            path: path.into(),
            image: rootfs_image.into(),
            readonly: false,
        },
        vm_bootstrap: None,
        bootstrap: Bootstrap {
            r#type: bootstrap_type.into(),
            root: root.into(),
            image: bootstrap_image.into(),
            target: "/__adx".into(),
            entrypoint: vec!["/__adx/usr/local/bin/adx-execd".into()],
            image_process_config: "/etc/adx-image-process.json".into(),
        },
        env: Default::default(),
    }
}

#[test]
fn accepts_matching_erofs_and_oci_sources() {
    runtime_profile(
        "local",
        "/opt/adx/runtime.img",
        "",
        "erofs",
        "/opt/adx/runtime.img",
        "",
    )
    .validate()
    .unwrap();
    runtime_profile(
        "image",
        "",
        "registry/runtime@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "image",
        "",
        "registry/runtime@sha256:1111111111111111111111111111111111111111111111111111111111111111",
    )
    .validate()
    .unwrap();
}

#[test]
fn rejects_mixed_or_different_runtime_sources() {
    for value in [
        runtime_profile(
            "image",
            "",
            "registry/runtime@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "erofs",
            "/opt/adx/runtime.img",
            "",
        ),
        runtime_profile(
            "image",
            "",
            "registry/runtime@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "image",
            "",
            "registry/runtime@sha256:2222222222222222222222222222222222222222222222222222222222222222",
        ),
    ] {
        assert!(value.validate().is_err());
    }
}

#[test]
fn rejects_relative_image_process_config_path() {
    let mut value = runtime_profile(
        "local",
        "/opt/adx/runtime.img",
        "",
        "erofs",
        "/opt/adx/runtime.img",
        "",
    );
    value.bootstrap.image_process_config = "run/image-process.json".into();
    assert!(value.validate().is_err());
}

#[test]
fn bind_is_specific_to_the_digest_tree_and_runtime_entrypoint() {
    let root = format!("/opt/adx/runtime/execd/{}", "a".repeat(64));
    let mut value = runtime_profile("local", "/root.img", "", "bind", &root, "");
    value.validate().unwrap();
    value.rootfs.runtime_class = "firecracker".into();
    assert!(value.validate().is_err());
    value.rootfs.runtime_class = "runsc".into();
    assert!(
        value.validate().is_err(),
        "direct Execd bind must not bypass init"
    );
    value.bootstrap.entrypoint = vec!["/__adx_init/adx-init".into()];
    value.validate().unwrap();
    let history = [(
        adx_core::checkpoint::RECOVERY_EXECD_HISTORY.into(),
        "/opt/adx/runtime".into(),
    )]
    .into();
    assert!(value.bootstrap.history_compatible(&history));
    for class in ["supervisor", "conch"] {
        let mut direct = value.clone();
        direct.rootfs.runtime_class = class.into();
        assert!(direct.validate().is_err());
        direct.select_runtime(class);
        direct.validate().unwrap();
        assert!(!direct.bootstrap.history_compatible(&history));
    }
    for invalid in [
        "/etc",
        "/execd/current",
        "/execd/abc",
        &root.replace("/runtime", "/../runtime"),
        &root.to_uppercase(),
    ] {
        value.bootstrap.root = invalid.into();
        assert!(value.validate().is_err());
    }
    value.bootstrap.root = root;
    value.bootstrap.entrypoint = vec!["/__adx/bin/sh".into()];
    assert!(value.validate().is_err());
}

#[test]
fn vm_bootstrap_requires_a_separate_absolute_drive_and_a_known_runtime() {
    let root = format!("/opt/adx/runtime/execd/{}", "a".repeat(64));
    let mut profile = runtime_profile("local", "/root.img", "", "bind", &root, "");
    for invalid in ["boot.img", "/root.img", "/tmp/../boot.img"] {
        profile.vm_bootstrap = Some(invalid.into());
        assert!(profile.validate().is_err());
    }
    profile.vm_bootstrap = Some("/boot.img".into());
    profile.validate().unwrap();
    for runtime in ["runc", "runsc", "supervisor", "conch", "unknown"] {
        let mut selected = profile.clone();
        selected.select_runtime(runtime);
        assert_eq!(selected.bootstrap.r#type, "bind");
        assert_eq!(selected.bootstrap.root, root);
        assert_eq!(selected.validate().is_ok(), runtime != "unknown");
    }
}
