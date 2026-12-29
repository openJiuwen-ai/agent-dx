#[cfg(feature = "meta-etcd")]
use afs::config::MetaStoreBackend;
use afs::config::{Cli, Config, DataMode, DfsLocalCopy, DfsReplicaFailurePolicy, Role};
use clap::{CommandFactory, Parser};
use std::net::Ipv4Addr;

const BACKEND_NOT_COMPILED: &str = "requested filesystem backend is not compiled in";

fn write_config(path: &std::path::Path, body: impl AsRef<[u8]>) -> std::io::Result<()> {
    let body = String::from_utf8_lossy(body.as_ref());
    if body
        .lines()
        .any(|line| line.trim_start().starts_with("auth_mode"))
    {
        std::fs::write(path, body.as_bytes())
    } else if body.contains("tls_ca_certificate") {
        std::fs::write(path, format!("auth_mode='mtls'\n{body}"))
    } else {
        std::fs::write(path, format!("auth_mode='plain'\n{body}"))
    }
}

#[test]
fn workspace_api_requires_node_mount_and_outlet() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("workspace.toml");
    let resolve = |role, text: &str| {
        write_config(&path, text).unwrap();
        Config::resolve(
            role,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
    };
    let outlet = "fs='ownerfs'\nownerfs_mount='/mnt/ownerfs'\noutlet_public_root='/opt/adx/workspaces'\noutlet_import_root='/opt/adx/imports'\noutlet_users_root='/opt/adx/nfs/users'\noutlet_nfs_addr='10.0.0.1'\n";
    let api = "[ownerfs_workspace_api]\nlisten='127.0.0.1:18889'\n";
    assert!(
        resolve(Role::Node, "")
            .unwrap()
            .ownerfs_workspace_api
            .is_none()
    );
    assert!(resolve(Role::Node, api).is_err());
    assert!(resolve(Role::Meta, &format!("{outlet}{api}")).is_err());
    let node = resolve(Role::Node, &format!("{outlet}{api}"));
    if cfg!(feature = "ownerfs") {
        assert!(node.unwrap().ownerfs_workspace_api.is_some());
    } else {
        assert!(node.unwrap_err().to_string().contains(BACKEND_NOT_COMPILED));
    }
    assert!(
        resolve(
            Role::Node,
            &format!("grpc_listen='127.0.0.1:18889'\n{outlet}{api}")
        )
        .is_err()
    );
    assert!(resolve(Role::Node, "ownerfs_workspace_default_uid=4294967295\n").is_err());
}

#[test]
fn p2_w2_native_write_limits_use_cli_file_defaults_and_bounded_resources() {
    fn limits(config: &Config) -> (u64, usize, usize, u64) {
        (
            config.dfs_dirty_budget_bytes,
            config.dfs_unpublished_descriptors,
            config.dfs_upload_inflight_chunks,
            config.dfs_background_commit_ms,
        )
    }
    let defaults = (64 * 1024 * 1024, 1024, 8, 5000);
    assert_eq!(
        limits(&Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap()),
        defaults
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("native-write.toml");
    for values in [
        (4 * 1024 * 1024, 1, 1, 1),
        defaults,
        (16 * 1024 * 1024, 32, 4, 60000),
    ] {
        write_config(&path, format!(
            "dfs_dirty_budget_bytes={}\ndfs_unpublished_descriptors={}\ndfs_upload_inflight_chunks={}\ndfs_background_commit_ms={}\n",
            values.0, values.1, values.2, values.3,
        )).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(limits(&file), values);
        let cli = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-dirty-budget-bytes",
                "67108864",
                "--dfs-unpublished-descriptors",
                "1024",
                "--dfs-upload-inflight-chunks",
                "8",
                "--dfs-background-commit-ms",
                "5000",
            ]),
        )
        .unwrap();
        assert_eq!(limits(&cli), defaults);
    }
}

#[cfg(all(feature = "ownerfs", feature = "dfs"))]
#[test]
fn p2_w2_complete_node_examples_resolve_top_level_write_limits() {
    let contents = include_str!("../../build/config/examples/afs/node.toml");
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("node.toml");
    write_config(&path, contents).unwrap();
    let config = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap_or_else(|error| panic!("deployment complete example does not resolve: {error}"));
    assert_eq!(config.dfs_dirty_budget_bytes, 64 * 1024 * 1024);
    assert_eq!(config.dfs_unpublished_descriptors, 1024);
    assert_eq!(config.dfs_upload_inflight_chunks, 8);
    assert_eq!(config.dfs_background_commit_ms, 5000);
    assert_eq!(config.dfs_catalog_commit_queue, 256);
}

#[test]
fn p2_w2_invalid_native_limits_are_not_silently_replaced() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("native-write.toml");
    for (key, flag, value) in [
        ("dfs_dirty_budget_bytes", "--dfs-dirty-budget-bytes", "0"),
        (
            "dfs_dirty_budget_bytes",
            "--dfs-dirty-budget-bytes",
            "4194303",
        ),
        (
            "dfs_dirty_budget_bytes",
            "--dfs-dirty-budget-bytes",
            "67108865",
        ),
        (
            "dfs_unpublished_descriptors",
            "--dfs-unpublished-descriptors",
            "0",
        ),
        (
            "dfs_unpublished_descriptors",
            "--dfs-unpublished-descriptors",
            "1025",
        ),
        (
            "dfs_upload_inflight_chunks",
            "--dfs-upload-inflight-chunks",
            "0",
        ),
        (
            "dfs_upload_inflight_chunks",
            "--dfs-upload-inflight-chunks",
            "9",
        ),
        (
            "dfs_background_commit_ms",
            "--dfs-background-commit-ms",
            "0",
        ),
        (
            "dfs_background_commit_ms",
            "--dfs-background-commit-ms",
            "60001",
        ),
    ] {
        write_config(&path, format!("{key}={value}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{key}={value}");
        let error =
            Config::resolve(Role::Node, Cli::parse_from(["afs-node", flag, value])).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{flag} {value}");
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from([
                    "afs-node",
                    "--config",
                    path.to_str().unwrap(),
                    "--dfs-dirty-budget-bytes",
                    "67108864",
                    "--dfs-unpublished-descriptors",
                    "1024",
                    "--dfs-upload-inflight-chunks",
                    "8",
                    "--dfs-background-commit-ms",
                    "5000",
                ])
            )
            .is_ok(),
            "CLI must override the invalid file field: {key}"
        );
    }
}

#[test]
fn p2_r7_readahead_is_opt_in_and_only_a_bounded_distance() {
    assert_eq!(
        Config::resolve(Role::Node, Cli::parse_from(["afs-node"]))
            .unwrap()
            .dfs_readahead_max_bytes,
        0
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("node.toml");
    for distance in [0, 8 * 1024 * 1024, 32 * 1024 * 1024] {
        write_config(&path, format!("dfs_readahead_max_bytes={distance}\n")).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(file.dfs_readahead_max_bytes, distance);
        let cli = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-readahead-max-bytes",
                "0",
            ]),
        )
        .unwrap();
        assert_eq!(cli.dfs_readahead_max_bytes, 0);
    }
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--dfs-readahead-max-bytes", "33554433"])
        )
        .is_err()
    );
}

#[test]
fn p2_r5_flight_limit_cli_is_exposed() {
    assert!(
        Cli::try_parse_from(["afs-node", "--dfs-fetch-max-inflight-objects", "8"]).is_ok(),
        "the bounded native fill-flight limit must be accepted by the public CLI"
    );
}

#[test]
fn p2_r5_flight_limit_is_bounded_and_file_cli_defaults_agree() {
    assert_eq!(
        Config::resolve(Role::Node, Cli::parse_from(["afs-node"]))
            .unwrap()
            .dfs_fetch_max_inflight_objects,
        8
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("node.toml");
    for limit in [1, 4, 8] {
        write_config(&path, format!("dfs_fetch_max_inflight_objects={limit}\n")).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(file.dfs_fetch_max_inflight_objects, limit);
        let cli = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-fetch-max-inflight-objects",
                "2",
            ]),
        )
        .unwrap();
        assert_eq!(cli.dfs_fetch_max_inflight_objects, 2);
    }
    for limit in [0, 9] {
        write_config(&path, format!("dfs_fetch_max_inflight_objects={limit}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("1..=8"));
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from([
                    "afs-node",
                    "--dfs-fetch-max-inflight-objects",
                    &limit.to_string(),
                ]),
            )
            .is_err()
        );
        let overridden = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-fetch-max-inflight-objects",
                "2",
            ]),
        )
        .unwrap();
        assert_eq!(overridden.dfs_fetch_max_inflight_objects, 2);
    }
}

#[test]
fn p2_w3_catalog_queue_bounds_and_cli_precedence() {
    assert_eq!(
        Config::resolve(Role::Node, Cli::parse_from(["afs-node"]))
            .unwrap()
            .dfs_catalog_commit_queue,
        256
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("node.toml");
    for limit in [1, 16, 256] {
        write_config(&path, format!("dfs_catalog_commit_queue={limit}\n")).unwrap();
        let config = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(config.dfs_catalog_commit_queue, limit);
        let config = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-catalog-commit-queue",
                "2",
            ]),
        )
        .unwrap();
        assert_eq!(config.dfs_catalog_commit_queue, 2);
    }
    for limit in [0, 257] {
        write_config(&path, format!("dfs_catalog_commit_queue={limit}\n")).unwrap();
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()])
            )
            .is_err()
        );
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from(["afs-node", "--dfs-catalog-commit-queue", &limit.to_string()])
            )
            .is_err()
        );
    }
}

#[test]
fn p2_w0_sidecar_queue_is_bounded_and_file_cli_defaults_agree() {
    assert_eq!(
        Config::resolve(Role::Node, Cli::parse_from(["afs-node"]))
            .unwrap()
            .dfs_sidecar_install_queue,
        64
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("node.toml");
    for limit in [1, 32, 64] {
        write_config(&path, format!("dfs_sidecar_install_queue={limit}\n")).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(file.dfs_sidecar_install_queue, limit);
        let cli = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-sidecar-install-queue",
                "2",
            ]),
        )
        .unwrap();
        assert_eq!(cli.dfs_sidecar_install_queue, 2);
    }
    for limit in [0, 65] {
        write_config(&path, format!("dfs_sidecar_install_queue={limit}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("1..=64"));
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from([
                    "afs-node",
                    "--dfs-sidecar-install-queue",
                    &limit.to_string()
                ])
            )
            .is_err()
        );
    }
}

#[test]
fn p2_c1a_outboard_wait_defaults_and_file_cli_boundaries() {
    let defaults = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(defaults.dfs_outboard_work_wait_ms, 2);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    for wait in [0, 2, 50] {
        write_config(&path, format!("dfs_outboard_work_wait_ms={wait}\n")).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(file.dfs_outboard_work_wait_ms, wait);
        let cli = Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-outboard-work-wait-ms",
                "1",
            ]),
        )
        .unwrap();
        assert_eq!(cli.dfs_outboard_work_wait_ms, 1);
    }
    write_config(&path, "dfs_outboard_work_wait_ms=51\n").unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap_err();
    assert!(error.to_string().contains("0..=50"));
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--dfs-outboard-work-wait-ms", "51",])
        )
        .is_err()
    );
}

#[test]
fn node_rejects_explicit_meta_placement_switch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    for enabled in ["false", "true"] {
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--ownerfs-mkdir-load-balance", enabled]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("only valid for afs-meta"));
        write_config(&path, format!("ownerfs_mkdir_load_balance = {enabled}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("only valid for afs-meta"));
    }
}

#[test]
fn ownerfs_mkdir_load_balance_is_opt_in() {
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    let default = serde_json::to_value(default).unwrap();
    assert_eq!(
        default.get("ownerfs_mkdir_load_balance"),
        Some(&serde_json::Value::Bool(false))
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.toml");
    for enabled in [false, true] {
        write_config(&path, format!("ownerfs_mkdir_load_balance = {enabled}\n")).unwrap();
        let configured = Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--config",
                path.to_str().unwrap(),
                "--meta-store",
                "local-file",
            ]),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(configured).unwrap()["ownerfs_mkdir_load_balance"],
            enabled
        );
        let override_value = if enabled { "false" } else { "true" };
        let overridden = Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--meta-store",
                "local-file",
                "--config",
                path.to_str().unwrap(),
                "--ownerfs-mkdir-load-balance",
                override_value,
            ]),
        )
        .unwrap();
        assert_eq!(overridden.ownerfs_mkdir_load_balance, !enabled);
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn ownerfs_adopt_on_startup_is_opt_in_and_node_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    let resolve = |role, text: &str| {
        write_config(&path, text).unwrap();
        Config::resolve(
            role,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
    };
    let ownerfs = "fs='ownerfs'\nownerfs_mount='/mnt/ownerfs'\n";

    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert!(!default.ownerfs_adopt_on_startup, "default must be off");
    assert!(
        !resolve(Role::Node, ownerfs)
            .unwrap()
            .ownerfs_adopt_on_startup
    );
    assert!(
        resolve(
            Role::Node,
            &format!("{ownerfs}ownerfs_adopt_on_startup=true\n")
        )
        .unwrap()
        .ownerfs_adopt_on_startup
    );

    let error = resolve(Role::Node, "fs='dfs'\nownerfs_adopt_on_startup=true\n").unwrap_err();
    let expected = if cfg!(feature = "dfs") {
        "requires Node with fs=ownerfs"
    } else {
        BACKEND_NOT_COMPILED
    };
    assert!(error.to_string().contains(expected), "{error}");
    let error = resolve(
        Role::Meta,
        &format!("{ownerfs}ownerfs_adopt_on_startup=true\n"),
    )
    .unwrap_err();
    assert!(error.to_string().contains("requires Node with fs=ownerfs"));
}

#[test]
fn ownerfs_peer_connections_are_checked_again_at_node_startup() {
    let mut cfg = resolve_toml(
        Role::Node,
        "id='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\ngrpc_listen='10.0.0.11:7500'\n",
    )
    .unwrap();
    cfg.validate_runtime(Role::Node).unwrap();
    for count in [0, 17] {
        cfg.ownerfs_peer_connections = count;
        let error = cfg.validate_runtime(Role::Node).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert_eq!(error.message(), "ownerfs_peer_connections must be 1..=16");
    }
}

#[test]
fn ownerfs_peer_connections_defaults_to_five_and_rejects_out_of_range() {
    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(default.ownerfs_peer_connections, 5);

    for count in [1, 2, 4, 16] {
        let cfg = resolve_toml(Role::Node, &format!("ownerfs_peer_connections={count}")).unwrap();
        assert_eq!(cfg.ownerfs_peer_connections, count);
    }
    for count in [0, 17] {
        let error =
            resolve_toml(Role::Node, &format!("ownerfs_peer_connections={count}")).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert_eq!(error.message(), "ownerfs_peer_connections must be 1..=16");
    }
}

/// The storage root used to be hardcoded to `<data_dir>/ownerfs`, which made it
/// impossible to point adoption at an existing data parent.
#[test]
fn ownerfs_data_dir_defaults_to_the_private_root_and_follows_data_dir() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ownerfs-data-dir.toml");
    let resolve = |role, text: &str| {
        write_config(&path, text).unwrap();
        Config::resolve(
            role,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
    };

    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(
        default.ownerfs_data_dir,
        default.data_dir.join("ownerfs"),
        "default storage root must stay under data_dir"
    );

    let derived = resolve(Role::Node, "data_dir='/srv/afs/data'\n").unwrap();
    assert_eq!(
        derived.ownerfs_data_dir,
        std::path::PathBuf::from("/srv/afs/data/ownerfs")
    );

    let adopted = resolve(
        Role::Node,
        "fs='ownerfs'\ndata_dir='/srv/afs/data'\nownerfs_data_dir='/home/agentos/.users'\n",
    );
    if cfg!(feature = "ownerfs") {
        assert_eq!(
            adopted.unwrap().ownerfs_data_dir,
            std::path::PathBuf::from("/home/agentos/.users")
        );
    } else {
        assert!(
            adopted
                .unwrap_err()
                .to_string()
                .contains(BACKEND_NOT_COMPILED)
        );
    }

    let error = resolve(Role::Node, "ownerfs_data_dir='relative/root'\n").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("ownerfs_data_dir must be absolute")
    );
    let error = resolve(Role::Node, "fs='dfs'\nownerfs_data_dir='/srv/ownerfs'\n").unwrap_err();
    let expected = if cfg!(feature = "dfs") {
        "ownerfs_data_dir requires Node"
    } else {
        BACKEND_NOT_COMPILED
    };
    assert!(error.to_string().contains(expected), "{error}");
    let error = resolve(Role::Meta, "ownerfs_data_dir='/srv/ownerfs'\n").unwrap_err();
    assert!(error.to_string().contains("ownerfs_data_dir requires Node"));
}

#[cfg(all(feature = "ownerfs", feature = "dfs"))]
#[test]
fn hixl_defaults_off_with_roce_transport_without_changing_existing_data_mode() {
    let cfg = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(cfg.data_mode, DataMode::Grpc);
    let printed = serde_json::to_value(&cfg).unwrap();
    assert_eq!(printed["hixl"]["reader_async_depth"], 0);
    assert_eq!(printed["hixl"]["transport"], "roce");
    assert_eq!(printed["hixl"]["buffer_pool_count"], 4);
    assert_eq!(printed["hixl"]["buffer_pool_size_mib"], 8);
    assert_eq!(printed["hixl"]["fabric_mem"], false);
    assert_eq!(printed["hixl"]["export_slots_per_session"], 32);
    assert_eq!(printed["hixl"]["ownerfs_sessions_per_home"], 8);
    assert!(printed["hixl"].get("window_bytes").is_none());
    assert!(printed["hixl"].get("export_slots").is_none());
    assert!(printed["hixl"].get("device_listen_port").is_none());
    assert!(
        printed["hixl"]
            .get("ownerfs_read_sessions_per_lane")
            .is_none()
    );
    assert_eq!(printed["hixl"]["devices"], serde_json::json!([]));
    assert!(cfg.hixl.runtime_options_per_device().unwrap().is_empty());
}

#[test]
fn disabled_hixl_table_is_accepted_without_native_dependencies() {
    let cfg = resolve_hixl_table(
        "data_mode='grpc'",
        &format!("receive_slots=2\nexport_slots_per_session=2\nownerfs_sessions_per_home=3\n{HIXL_DEVICE}"),
    )
    .unwrap();
    assert_eq!(cfg.data_mode, DataMode::Grpc);
    let printed = serde_json::to_value(&cfg).unwrap();
    assert_eq!(printed["hixl"]["receive_slots"], 2);
    assert_eq!(
        cfg.hixl.runtime_options_per_device().unwrap()[0].export_slots,
        6
    );
}

#[test]
fn hixl_rejects_removed_policy_keys_and_omits_them_from_output() {
    let cfg = resolve_hixl_table("data_mode='grpc'", "reader_async_depth=2").unwrap();
    let printed = serde_json::to_value(&cfg).unwrap();
    assert_eq!(printed["hixl"]["reader_async_depth"], 2);
    for (key, value) in [
        ("reader_shared_slots", "false"),
        ("session_idle_ms", "20000"),
        ("ownerfs_read_group_max_inflight", "2"),
        ("ownerfs_min_file_bytes", "1048576"),
        ("ownerfs_min_write_bytes", "524288"),
        ("ownerfs_batch_read", "true"),
        ("ownerfs_batch_max_file_bytes", "4194304"),
        ("ownerfs_buffered_writes", "false"),
    ] {
        assert!(printed["hixl"].get(key).is_none(), "{key}");
        let error = resolve_hixl_table("data_mode='grpc'", &format!("{key}={value}")).unwrap_err();
        assert!(
            error.message().contains(&format!("unknown field `{key}`")),
            "{error}"
        );
    }
}

#[test]
fn hixl_snapshot_lanes_automatically_share_only_eligible_receive_slots() {
    for (slots, shared) in [(15, false), (16, true), (24, true)] {
        let table = format!(
            "transport='roce'\nreceive_slots={slots}\nownerfs_snapshot_reads=true\nownerfs_read_group_bytes=33554432\n{HIXL_DEVICE}"
        );
        let cfg = resolve_hixl_table("data_mode='grpc'", &table).unwrap();
        let lanes = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(lanes[0].reader_shared_slots, shared, "slots={slots}");
    }
    for mode in [
        "transport='roce'",
        "transport='roce'\nbuffer_pool=true",
        "transport='hccs'\nbuffer_pool=true",
    ] {
        let cfg = resolve_hixl_table(
            "data_mode='grpc'",
            &format!("{mode}\nownerfs_snapshot_reads=true\n{HIXL_DEVICE}"),
        )
        .unwrap();
        let lanes = cfg.hixl.runtime_options_per_device().unwrap();
        assert!(lanes[0].reader_shared_slots);
        assert_eq!(lanes[0].buffer_pool, cfg.hixl.buffer_pool);
        assert_eq!(lanes[0].reader_async_depth, 0);
    }
    for mode in [
        "transport='roce'",
        "transport='roce'\nreceive_slots=8\nownerfs_snapshot_reads=true\nownerfs_read_group_bytes=33554432",
        "transport='roce'\nbuffer_pool=true",
        "transport='hccs'\nbuffer_pool=true\nreceive_slots=8\nownerfs_snapshot_reads=true\nownerfs_read_group_bytes=33554432",
        "transport='hccs'\nfabric_mem=true\nownerfs_snapshot_reads=true",
    ] {
        let table = format!("{mode}\n{HIXL_DEVICE}");
        let cfg = resolve_hixl_table("data_mode='grpc'", &table).unwrap();
        let lanes = cfg.hixl.runtime_options_per_device().unwrap();
        assert!(!lanes[0].reader_shared_slots, "{mode}");
    }
}

#[test]
fn hixl_reader_async_depth_is_bounded_by_receive_slots_and_direct_mode() {
    for mode in ["transport='roce'", "transport='hccs'\nfabric_mem=true"] {
        for depth in 0..=4 {
            let table =
                format!("{mode}\nreceive_slots=4\nreader_async_depth={depth}\n{HIXL_DEVICE}");
            let cfg = resolve_hixl_table("data_mode='grpc'", &table).unwrap();
            let lanes = cfg.hixl.runtime_options_per_device().unwrap();
            assert_eq!(lanes[0].reader_async_depth, depth);
        }
    }
    for table in [
        "receive_slots=8\nreader_async_depth=5",
        "receive_slots=2\nreader_async_depth=3",
        "transport='roce'\nbuffer_pool=true\nreader_async_depth=1",
        "transport='hccs'\nbuffer_pool=true\nreader_async_depth=1",
    ] {
        let error = resolve_hixl_table("data_mode='grpc'", table).unwrap_err();
        assert!(error.message().contains("reader_async_depth"), "{error}");
    }
}

fn resolve_hixl_table(prefix: &str, table: &str) -> afs_error::Result<Config> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    write_config(&path, format!("{prefix}\n[hixl]\n{table}\n")).unwrap();
    Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
}

#[test]
fn hixl_rejects_removed_ownerfs_read_sessions_per_lane_key() {
    for value in ["true", "false"] {
        let error = resolve_hixl_table("", &format!("ownerfs_read_sessions_per_lane={value}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown field"), "{error}");
        assert!(error.contains("ownerfs_read_sessions_per_lane"), "{error}");
    }
}

#[test]
fn hixl_node_pool_budget_defaults_are_visible_in_resolved_config() {
    let cfg = resolve_hixl_table("", "").unwrap();
    let budget = cfg.hixl.group_host_budget();
    assert_eq!(budget.host_bytes, 16 * 1024 * 1024 * 1024);
    let printed = serde_json::to_value(&cfg).unwrap();
    assert_eq!(
        printed["hixl"]["node_host_pool_budget_bytes"],
        budget.host_bytes
    );
}

#[test]
fn hixl_host_budget_covers_all_relay_lanes_even_in_grpc_mode() {
    let table = "transport='hccs'\nbuffer_pool=true";
    let extra = "[[hixl.devices]]\ndevice_id=1\nengine_id='192.0.2.10:7921'\n\
                 device_listen_port=17921";
    let host_bytes = 4_u64 * 1024 * 1024 * 1024;
    let resolve = |host| {
        resolve_hixl_table(
            "data_mode='grpc'",
            &format!("{table}\nnode_host_pool_budget_bytes={host}\n{HIXL_DEVICE}\n{extra}"),
        )
    };
    let budget = resolve(host_bytes).unwrap().hixl.group_host_budget();
    assert_eq!(budget.host_bytes, host_bytes);
    let error = resolve(host_bytes - 1).unwrap_err();
    assert!(error.message().contains("Host budget exceeded"));
}

#[test]
fn hixl_zero_host_budget_is_invalid_even_without_an_endpoint() {
    let error =
        resolve_hixl_table("data_mode='grpc'", "node_host_pool_budget_bytes=0").unwrap_err();
    assert!(error.message().contains("Host budget"));
}

#[test]
fn hixl_devices_contract_accepts_ordered_single_dual_and_multi_card_configurations() {
    for lane_count in [1_usize, 2, 4] {
        let mut table = String::new();
        for lane in 0..lane_count {
            let device_id = 7 - i32::try_from(lane).unwrap();
            table.push_str(&format!(
                "\n[[hixl.devices]]\ndevice_id={device_id}\nengine_id='192.0.2.10:{}'\ndevice_listen_port={}\n",
                7920 + lane,
                27666 + lane,
            ));
        }
        let cfg = resolve_hixl_table("data_mode='grpc'", &table).unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(options.len(), lane_count);
        for (lane, options) in options.iter().enumerate() {
            assert_eq!(options.device_id, 7 - i32::try_from(lane).unwrap());
            assert_eq!(options.engine_id, format!("192.0.2.10:{}", 7920 + lane));
            assert_eq!(
                options.device_listen_port,
                Some(27666 + u16::try_from(lane).unwrap())
            );
        }
    }
}

#[test]
fn hixl_devices_contract_rejects_legacy_keys_with_or_without_devices() {
    for (field, legacy) in [
        ("device_id", "device_id=0"),
        ("engine_id", "engine_id='192.0.2.10:7920'"),
        ("device_listen_port", "device_listen_port=27666"),
        (
            "additional_devices",
            "[[hixl.additional_devices]]\ndevice_id=2\nengine_id='192.0.2.10:7922'",
        ),
    ] {
        for devices in [
            "",
            "\n[[hixl.devices]]\ndevice_id=1\nengine_id='192.0.2.10:7921'",
        ] {
            let error =
                resolve_hixl_table("data_mode='grpc'", &format!("{legacy}{devices}")).unwrap_err();
            let message = error.to_string();
            assert!(
                message.contains("unknown field") && message.contains(field),
                "{message}"
            );
        }
    }
}

const HIXL_DEVICE: &str = "[[hixl.devices]]\ndevice_id=0\nengine_id='192.0.2.10:7920'";

#[cfg(feature = "ownerfs")]
#[test]
fn hixl_devices_contract_auto_accepts_empty_devices_without_enabling_hixl() {
    for table in ["", "devices=[]"] {
        let cfg = resolve_hixl_table("fs='ownerfs'\ndata_mode='auto'", table).unwrap();
        assert_eq!(cfg.data_mode, DataMode::Auto);
        assert_eq!(
            serde_json::to_value(&cfg).unwrap()["hixl"]["devices"],
            serde_json::json!([])
        );
        assert!(cfg.hixl.runtime_options_per_device().unwrap().is_empty());
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn hixl_devices_contract_forced_mode_rejects_empty_devices() {
    for table in ["", "devices=[]"] {
        let error = resolve_hixl_table("fs='ownerfs'\ndata_mode='hixl'", table).unwrap_err();
        assert!(error.message().contains("hixl.devices"), "{error}");
    }
}

#[test]
fn hixl_autoports_derives_device_listen_port_at_u16_boundary() {
    for (engine_port, expected) in [
        (7920, 17920),
        (55535, 65535),
        (55536, 45536),
        (65535, 55535),
    ] {
        let engine_id = format!("192.0.2.10:{engine_port}");
        let cfg = resolve_hixl_table(
            "data_mode='grpc'",
            &format!("[[hixl.devices]]\ndevice_id=0\nengine_id='{engine_id}'"),
        )
        .unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(options[0].engine_id, engine_id);
        assert_eq!(options[0].device_listen_port, Some(expected));
    }
}

#[test]
fn hixl_autoports_preserves_explicit_listen_port_independent_of_engine_port() {
    for port in [27666, 65535] {
        let table = format!("{HIXL_DEVICE}\ndevice_listen_port={port}");
        let cfg = resolve_hixl_table("", &table).unwrap();
        let printed = serde_json::to_value(&cfg).unwrap();
        assert_eq!(
            printed["hixl"]["devices"][0]["engine_id"],
            "192.0.2.10:7920"
        );
        assert_eq!(printed["hixl"]["devices"][0]["device_listen_port"], port);
        assert_eq!(
            cfg.hixl.runtime_options_per_device().unwrap()[0].device_listen_port,
            Some(port)
        );
    }
}

const HIXL_DEVICE_ID_ONLY: &str = "[[hixl.devices]]\ndevice_id=7";

#[test]
fn hixl_autoports_derives_engine_endpoint_for_device_id_only() {
    let cfg = resolve_hixl_table(
        "data_mode='grpc'\ngrpc_listen='192.0.2.30:18889'",
        &format!("{HIXL_DEVICE_ID_ONLY}\n[[hixl.devices]]\ndevice_id=2"),
    )
    .unwrap();
    let options = cfg.hixl.runtime_options_per_device().unwrap();
    assert_eq!(options.len(), 2);
    assert_eq!(options[0].device_id, 7);
    assert_eq!(options[0].engine_id, "192.0.2.30:20007");
    assert_eq!(options[0].device_listen_port, Some(30007));
    assert_eq!(options[1].device_id, 2);
    assert_eq!(options[1].engine_id, "192.0.2.30:20002");
    assert_eq!(options[1].device_listen_port, Some(30002));
}

#[test]
fn hixl_autoports_selects_engine_ip_in_priority_order() {
    let grpc = "data_mode='grpc'\ngrpc_listen='192.0.2.30:18889'";
    let advertise = format!("{grpc}\nadvertise_endpoint='http://192.0.2.20:18890'");
    for (prefix, engine_ip, expected) in [
        (advertise.as_str(), "", "192.0.2.20:20007"),
        (
            advertise.as_str(),
            "engine_ip='192.0.2.10'",
            "192.0.2.10:20007",
        ),
        (grpc, "engine_ip='2001:db8::10'", "[2001:db8::10]:20007"),
    ] {
        let table = format!("{engine_ip}\n{HIXL_DEVICE_ID_ONLY}");
        let cfg = resolve_hixl_table(prefix, &table).unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(options[0].engine_id, expected);
    }
}

#[test]
fn hixl_autoports_derives_engine_ip_from_portless_advertised_uri() {
    for (endpoint, engine_id) in [
        ("http://192.0.2.20", "192.0.2.20:20007"),
        ("https://[2001:db8::20]/", "[2001:db8::20]:20007"),
    ] {
        let prefix = format!(
            "data_mode='grpc'\ngrpc_listen='192.0.2.30:18889'\nadvertise_endpoint='{endpoint}'"
        );
        let cfg = resolve_hixl_table(&prefix, HIXL_DEVICE_ID_ONLY).unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(options[0].engine_id, engine_id);
        assert_eq!(options[0].device_listen_port, Some(30007));
    }
}

#[test]
fn hixl_disabled_accepts_wildcard_grpc_without_engine_ip() {
    let devices = format!("{HIXL_DEVICE_ID_ONLY}\n[[hixl.devices]]\ndevice_id=2");
    for listen in ["0.0.0.0:18889", "[::]:18889"] {
        let prefix = format!("data_mode='grpc'\ngrpc_listen='{listen}'");
        let cfg = resolve_hixl_table(&prefix, &devices)
            .unwrap_or_else(|error| panic!("{listen}: {error}"));
        assert_eq!(cfg.data_mode, DataMode::Grpc);
        assert_eq!(cfg.grpc_listen.to_string(), listen);
        assert_eq!(cfg.hixl.devices.len(), 2);
        assert!(
            cfg.hixl.devices.iter().all(|device| {
                device.engine_id.is_empty() && device.device_listen_port.is_none()
            })
        );
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn hixl_enabled_requires_engine_ip_for_hostname_or_wildcard_source() {
    let ownerfs = "fs='ownerfs'
tls_encryption_enabled=true
tls_ca_certificate='/tmp/ca.pem'
tls_identity_certificate='/tmp/node.pem'
tls_identity_private_key='/tmp/node.key'
id='node-192-0-2-30'
cluster_nodes=['192.0.2.30','192.0.2.11']";
    for endpoints in [
        "grpc_listen='192.0.2.30:18889'\nadvertise_endpoint='http://node.example:18890'",
        "grpc_listen='192.0.2.30:18889'\nadvertise_endpoint='https://[::]/'",
        "grpc_listen='192.0.2.30:18889'\nadvertise_endpoint='http://0.0.0.0'",
        "grpc_listen='192.0.2.30:18889'\nadvertise_endpoint='http://node.example'",
        "grpc_listen='192.0.2.30:18889'\nadvertise_endpoint='http://0.0.0.0:18890'",
        "grpc_listen='0.0.0.0:18889'",
        "grpc_listen='[::]:18889'",
    ] {
        let prefix = |mode| format!("{ownerfs}\ndata_mode='{mode}'\n{endpoints}");
        let table = format!("trusted_peers=['node-192-0-2-11']\n{HIXL_DEVICE_ID_ONLY}");
        for mode in ["auto", "hixl"] {
            let error = resolve_hixl_table(&prefix(mode), &table).unwrap_err();
            assert!(
                error.message().contains("engine_ip"),
                "{mode}, {endpoints}: {error}"
            );
        }

        let table = format!("engine_ip='192.0.2.10'\n{table}");
        for mode in ["auto", "hixl"] {
            if mode == "hixl" && !cfg!(feature = "hixl") {
                continue;
            }
            let resolved = resolve_hixl_table(&prefix(mode), &table);
            if endpoints.contains("advertise_endpoint") {
                // A HIXL override does not exempt the gRPC address from cluster identity checks.
                assert!(
                    resolved
                        .unwrap_err()
                        .message()
                        .contains("advertise_endpoint")
                );
                continue;
            }
            let cfg = resolved.unwrap();
            let options = cfg.hixl.runtime_options_per_device().unwrap();
            assert_eq!(options[0].engine_id, "192.0.2.10:20007");
        }
    }
}

#[test]
fn hixl_autoports_rejects_conflicting_device_listener_ports_after_derivation() {
    let devices = "[[hixl.devices]]
device_id=0
engine_id='192.0.2.10:35536'
[[hixl.devices]]
device_id=1
engine_id='192.0.2.10:55536'";
    for table in [
        devices.to_owned(),
        format!("{devices}\ndevice_listen_port=45536"),
    ] {
        let error = resolve_hixl_table("data_mode='grpc'", &table).unwrap_err();
        assert!(
            error.message().contains("device_listen_port") && error.message().contains("45536"),
            "{error}"
        );
    }

    let cfg = resolve_hixl_table(
        "data_mode='grpc'",
        &format!("{devices}\ndevice_listen_port=45537"),
    )
    .unwrap();
    let options = cfg.hixl.runtime_options_per_device().unwrap();
    assert_eq!(options[0].device_listen_port, Some(45536));
    assert_eq!(options[1].device_listen_port, Some(45537));
}

#[test]
fn hixl_valid_link_and_memory_modes_use_the_same_capacity_defaults() {
    use afs_transport::hixl::{ReadTransport, WINDOW_BYTES};

    for (table, transport, pool) in [
        ("", ReadTransport::Roce, false),
        (
            "transport='roce'\nbuffer_pool=true",
            ReadTransport::Roce,
            true,
        ),
        (HCCS_BUFFER_POOL, ReadTransport::Hccs, true),
        (
            "transport='hccs'\nfabric_mem=true\nbuffer_pool=false",
            ReadTransport::HccsFabric,
            false,
        ),
    ] {
        let cfg = resolve_hixl_table("", &format!("{table}\n{HIXL_DEVICE}")).unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap().remove(0);
        let printed = serde_json::to_value(&cfg).unwrap();
        assert_eq!(printed["hixl"]["transport"], transport.as_str());
        assert_eq!(printed["hixl"]["fabric_mem"], transport.is_fabric_mem());
        assert_eq!(options.transport, transport);
        assert_eq!(options.buffer_pool, pool);
        assert_eq!(options.receive_slots, 256);
        assert_eq!(options.export_slots, 256);
        assert_eq!(cfg.hixl.ownerfs_sessions_per_home, 8);
        assert_eq!(
            WINDOW_BYTES * (options.receive_slots + options.export_slots),
            2 * 1024 * 1024 * 1024
        );

        let overrides = format!(
            "{table}\nreceive_slots=16\nexport_slots_per_session=8\nownerfs_sessions_per_home=2\n{HIXL_DEVICE}"
        );
        let cfg = resolve_hixl_table("", &overrides).unwrap();
        let options = cfg.hixl.runtime_options_per_device().unwrap().remove(0);
        assert_eq!(cfg.hixl.ownerfs_sessions_per_home, 2);
        assert_eq!((options.receive_slots, options.export_slots), (16, 16));
        assert_eq!(
            WINDOW_BYTES * (options.receive_slots + options.export_slots),
            128 * 1024 * 1024
        );
    }
}

#[test]
fn hixl_rejects_conflicting_link_and_memory_modes_even_when_disabled() {
    for table in [
        "transport='hccs'\nbuffer_pool=false",
        "transport='hccs'\nfabric_mem=true\nbuffer_pool=true",
        "transport='roce'\nfabric_mem=true\nbuffer_pool=false",
        "transport='roce'\nfabric_mem=true\nbuffer_pool=true",
    ] {
        let error = resolve_hixl_table("", table).unwrap_err();
        assert!(error.message().contains("fabric_mem"), "{table}: {error}");
    }
}

#[test]
fn hixl_fabric_sdk_options_are_optional_and_propagate_to_every_lane() {
    use afs_transport::hixl::{FabricMemOptions, FabricMemUnfold};

    let mode = "transport='hccs'\nfabric_mem=true";
    let cfg = resolve_hixl_table("", &format!("{mode}\n{HIXL_DEVICE}")).unwrap();
    let defaults = cfg.hixl.runtime_options_per_device().unwrap().remove(0);
    assert_eq!(defaults.fabric_mem_options, FabricMemOptions::default());

    let table = format!(
        "{mode}\nfabric_mem_unfold='host'\nfabric_mem_task_streams=8\n\
         fabric_mem_max_capacity_tb=1024\nfabric_mem_start_address_tb=0\n\
         fabric_mem_max_transfer_count_per_batch=1920\n\
         {HIXL_DEVICE}\n[[hixl.devices]]\ndevice_id=1\nengine_id='192.0.2.10:7921'"
    );
    let cfg = resolve_hixl_table("", &table).unwrap();
    let options = cfg.hixl.runtime_options_per_device().unwrap();
    assert_eq!(options.len(), 2);
    for lane in options {
        assert_eq!(
            lane.fabric_mem_options,
            FabricMemOptions {
                unfold: Some(FabricMemUnfold::Host),
                task_streams: Some(8),
                max_capacity_tb: Some(1024),
                start_address_tb: Some(0),
                max_transfer_count_per_batch: Some(1920),
            }
        );
    }
}

#[test]
fn hixl_fabric_sdk_options_reject_off_mode_and_invalid_values() {
    let mode = "transport='hccs'\nfabric_mem=true";
    for (key, value) in [
        ("fabric_mem_unfold", "'host'"),
        ("fabric_mem_task_streams", "1"),
        ("fabric_mem_max_capacity_tb", "1"),
        ("fabric_mem_start_address_tb", "0"),
        ("fabric_mem_max_transfer_count_per_batch", "1"),
    ] {
        let setting = format!("{key}={value}");
        assert!(resolve_hixl_table("", &setting).is_err(), "{key}");
        assert!(
            resolve_hixl_table("", &format!("{mode}\n{setting}")).is_ok(),
            "{key}"
        );
    }
    for value in [
        "fabric_mem_unfold='unknown'",
        "fabric_mem_task_streams=0",
        "fabric_mem_task_streams=2",
        "fabric_mem_unfold='aicpu'\nfabric_mem_task_streams=2",
        "fabric_mem_unfold='host'\nfabric_mem_task_streams=9",
        "fabric_mem_max_capacity_tb=0",
        "fabric_mem_max_capacity_tb=1025",
        "fabric_mem_start_address_tb=-1",
        "fabric_mem_start_address_tb=1025",
        "fabric_mem_max_transfer_count_per_batch=0",
        "fabric_mem_unfold='host'\nfabric_mem_max_transfer_count_per_batch=1921",
    ] {
        assert!(
            resolve_hixl_table("", &format!("{mode}\n{value}")).is_err(),
            "{value}"
        );
    }
}

#[test]
fn hixl_fabric_lanes_require_distinct_engines_without_listener_overrides() {
    let mode = "transport='hccs'\nfabric_mem=true\nengine_ip='192.0.2.10'";
    let extra = "[[hixl.devices]]\ndevice_id=1";
    let table = format!("{mode}\n{HIXL_DEVICE}\n{extra}");
    let cfg = resolve_hixl_table("", &table).unwrap();
    let options = cfg.hixl.runtime_options_per_device().unwrap();
    assert_eq!(options.len(), 2);
    assert!(options.iter().all(|lane| lane.device_listen_port.is_none()));
    assert_eq!(options[0].engine_id, "192.0.2.10:7920");
    assert_eq!(options[1].engine_id, "192.0.2.10:20001");
    let duplicate = format!("{table}\nengine_id='192.0.2.10:7920'");
    assert!(
        resolve_hixl_table("", &duplicate)
            .unwrap_err()
            .message()
            .contains("configured more than once")
    );
    for config in [
        format!("{mode}\n{HIXL_DEVICE}\ndevice_listen_port=17920"),
        format!("{table}\ndevice_listen_port=17921"),
    ] {
        let error = resolve_hixl_table("", &config).unwrap_err();
        assert!(error.message().contains("device_listen_port"));
    }
}

#[test]
fn hixl_host_slot_limits_depend_on_registration_mode() {
    let cap = "receive_slots=4096\nexport_slots_per_session=512";
    for mode in [HCCS_BUFFER_POOL, "transport='hccs'\nfabric_mem=true"] {
        let table = format!("{mode}\n{cap}\n{HIXL_DEVICE}");
        assert!(resolve_hixl_table("", &table).is_err());
        let cfg = resolve_hixl_table(
            "",
            &format!("{mode}\n{cap}\nnode_host_pool_budget_bytes=34359738368\n{HIXL_DEVICE}"),
        )
        .unwrap();
        let options = &cfg.hixl.runtime_options_per_device().unwrap()[0];
        assert_eq!(options.receive_slots, 4096);
        assert_eq!(options.export_slots, 4096);
    }
    assert!(resolve_hixl_table("", "receive_slots=3744").is_ok());
    let error = resolve_hixl_table("", "receive_slots=3745").unwrap_err();
    assert!(error.message().contains("4000"));
}

const HCCS_BUFFER_POOL: &str = "transport='hccs'\nbuffer_pool=true";

#[test]
fn hixl_accepts_hccs_buffer_pool_bounds_and_maps_them_to_runtime_options() {
    for (count, size_mib) in [(1, 1), (64, 1), (1, 64), (32, 8), (4, 8), (7, 9)] {
        let cfg = resolve_hixl_table(
            "",
            &format!(
                "{HCCS_BUFFER_POOL}\nbuffer_pool_count={count}\nbuffer_pool_size_mib={size_mib}\n{HIXL_DEVICE}"
            ),
        )
        .unwrap_or_else(|error| panic!("HCCS pool count={count}, size={size_mib} MiB: {error}"));
        let printed = serde_json::to_value(&cfg).unwrap();
        assert_eq!(printed["hixl"]["transport"], "hccs");
        assert_eq!(printed["hixl"]["buffer_pool_count"], count);
        assert_eq!(printed["hixl"]["buffer_pool_size_mib"], size_mib);
        let options = cfg.hixl.runtime_options_per_device().unwrap().remove(0);
        assert_eq!(options.transport, afs_transport::hixl::ReadTransport::Hccs);
        assert_eq!(options.buffer_pool_count, count);
        assert_eq!(options.buffer_pool_size_mib, size_mib);
    }
}

#[test]
fn hixl_rejects_typed_values_outside_their_bounds_at_the_config_boundary() {
    let invalid_values = [
        // Ports are typed u16 values; zero reaches device port validation.
        "[[hixl.devices]]\ndevice_id=0\nengine_id='192.0.2.10:7920'\ndevice_listen_port=0",
        "[[hixl.devices]]\ndevice_id=0\nengine_id='192.0.2.10:7920'\ndevice_listen_port=-1",
        "[[hixl.devices]]\ndevice_id=0\nengine_id='192.0.2.10:7920'\ndevice_listen_port=65536",
        "transport='hccs_buffer_pool'",
    ];
    let invalid_pool_options = [
        "buffer_pool_count=0",
        "buffer_pool_count=65",
        "buffer_pool_size_mib=0",
        "buffer_pool_size_mib=65",
        // The pool budget is capped at 512 MiB with checked arithmetic.
        "buffer_pool_count=33\nbuffer_pool_size_mib=8",
        "buffer_pool_count=32\nbuffer_pool_size_mib=9",
        "buffer_pool_count=9223372036854775807\nbuffer_pool_size_mib=64",
    ];
    let tables = invalid_values.into_iter().map(str::to_owned).chain(
        invalid_pool_options
            .into_iter()
            .map(|options| format!("{HCCS_BUFFER_POOL}\n{options}")),
    );
    for table in tables {
        let error = resolve_hixl_table("", &table)
            .err()
            .unwrap_or_else(|| panic!("invalid HIXL config was accepted: {table}"));
        assert!(
            !error.to_string().contains("unknown field"),
            "a typed field must reach validation: {table}: {error}"
        );
    }
}

#[test]
fn hixl_rejects_removed_window_bytes_even_at_the_fixed_size() {
    for bytes in [0, 2_097_152, 4_194_304, 4_194_305] {
        let error =
            resolve_hixl_table("data_mode='grpc'", &format!("window_bytes={bytes}")).unwrap_err();
        assert!(
            error.message().contains("unknown field `window_bytes`"),
            "{error}"
        );
    }
}

#[test]
fn hixl_rejects_unbounded_pools_and_unknown_options() {
    for table in [
        "receive_slots=0",
        "receive_slots=4097",
        "export_slots=32",
        "export_slots_per_session=0",
        "export_slots_per_session=513",
        "export_slots_per_session=9223372036854775807",
        "ownerfs_sessions_per_home=0",
        "ownerfs_sessions_per_home=129",
        "transport='hccs-fabric'",
        "[[hixl.devices]]\ndevice_id=-1\nengine_id='192.0.2.10:7920'",
        "window_byets=1024",
        // Renamed to ownerfs_read_group_*; no alias is kept.
        "ownerfs_window_bytes=16777216",
        "ownerfs_max_inflight=1",
        "ownerfs_host_budget_bytes=268435456",
    ] {
        assert!(resolve_hixl_table("", table).is_err(), "{table}");
    }
}

#[cfg(all(feature = "ownerfs", feature = "dfs"))]
#[test]
fn auto_hixl_requires_node_identity_and_concrete_endpoint() {
    let table = HIXL_DEVICE;
    assert!(
        resolve_hixl_table("fs='ownerfs'\ndata_mode='auto'", table)
            .unwrap_err()
            .message()
            .contains("mTLS")
    );
    for address in ["0.0.0.0:7920", "127.0.0.1:0", "224.0.0.1:7920", "node:7920"] {
        assert!(
            resolve_hixl_table(
                "fs='ownerfs'\ndata_mode='auto'",
                &format!("[[hixl.devices]]\ndevice_id=0\nengine_id='{address}'")
            )
            .is_err()
        );
    }
}

#[cfg(all(feature = "ownerfs", feature = "dfs"))]
#[test]
fn explicit_hixl_requires_ownerfs_without_dfs_and_the_native_feature() {
    let identity = "id='node-10-0-0-11'\ntls_encryption_enabled=true\ntls_ca_certificate='/tmp/ca.pem'\ntls_identity_certificate='/tmp/node.pem'\ntls_identity_private_key='/tmp/node.key'\ncluster_nodes=['10.0.0.11']";
    let engine = format!("trusted_peers=['node-10-0-0-11']\n{HIXL_DEVICE}");
    let auto =
        resolve_hixl_table(&format!("fs='all'\ndata_mode='auto'\n{identity}"), &engine).unwrap();
    assert_eq!(auto.data_mode, DataMode::Auto);
    let mixed = resolve_hixl_table(&format!("fs='all'\ndata_mode='hixl'\n{identity}"), &engine)
        .unwrap_err();
    assert!(mixed.message().contains("unsupported for DFS"));
    let explicit = resolve_hixl_table(
        &format!("fs='ownerfs'\ndata_mode='hixl'\n{identity}"),
        &engine,
    );
    if cfg!(feature = "hixl") {
        assert_eq!(explicit.unwrap().data_mode, DataMode::Hixl);
    } else {
        assert!(explicit.unwrap_err().message().contains("not compiled"));
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn enabled_hixl_requires_a_tls_bound_subset_of_trusted_nodes() {
    let prefix = "fs='ownerfs'
data_mode='auto'
id='node-10-0-0-11'
tls_encryption_enabled=true
tls_ca_certificate='/tmp/ca.pem'
tls_identity_certificate='/tmp/node.pem'
tls_identity_private_key='/tmp/node.key'
	cluster_nodes=['10.0.0.11']";
    for peers in ["[]", "['other']", "['']"] {
        let table = format!("trusted_peers={peers}\n{HIXL_DEVICE}");
        let error = resolve_hixl_table(prefix, &table).unwrap_err();
        assert!(error.message().contains("hixl.trusted_peers"));
    }
    let cfg = resolve_hixl_table(
        prefix,
        &format!("trusted_peers=['node-10-0-0-11']\n{HIXL_DEVICE}"),
    )
    .unwrap();
    assert_eq!(cfg.hixl.trusted_peers, ["node-10-0-0-11"]);
    assert!(!cfg.hixl.ownerfs_snapshot_reads);
}

#[cfg(feature = "ownerfs")]
const OWNERFS_AUTO_PREFIX: &str = "fs='ownerfs'
data_mode='auto'
grpc_listen='192.0.2.10:7500'
tls_encryption_enabled=true
tls_ca_certificate='/tmp/ca.pem'
tls_identity_certificate='/tmp/node.pem'
tls_identity_private_key='/tmp/node.key'
id='node-192-0-2-10'
cluster_nodes=['192.0.2.10','192.0.2.11']";

#[cfg(feature = "ownerfs")]
#[test]
fn hixl_transport_auto_keeps_memory_authorization_and_defers_direct_selection() {
    use afs_transport::hixl::ReadTransport;
    for mode in ["grpc", "rdma"] {
        let prefix =
            OWNERFS_AUTO_PREFIX.replace("data_mode='auto'", &format!("data_mode='{mode}'"));
        let error = resolve_hixl_table(&prefix, "transport='auto'").unwrap_err();
        // Common mode validation runs before the HIXL-specific restrictions.
        let expected = if mode == "rdma" && !cfg!(feature = "rdma") {
            "rdma feature is not compiled in"
        } else {
            "hixl.transport"
        };
        assert!(error.message().contains(expected), "{error}");
    }
    let explicit = OWNERFS_AUTO_PREFIX.replace("data_mode='auto'", "data_mode='hixl'");
    let table = format!(
        "transport='auto'\nownerfs_snapshot_reads=true\ntrusted_peers=['node-192-0-2-11']\n{HIXL_DEVICE}\n{HIXL_DEVICE_ID_ONLY}"
    );
    for prefix in [OWNERFS_AUTO_PREFIX, explicit.as_str()] {
        let resolved = resolve_hixl_table(prefix, &table);
        if prefix == explicit && !cfg!(feature = "hixl") {
            assert!(resolved.unwrap_err().message().contains("not compiled"));
            continue;
        }
        let config = resolved.unwrap();
        let printed = serde_json::to_value(&config).unwrap();
        assert_eq!(printed["hixl"]["transport"], "auto");
        assert!(printed["hixl"]["devices"][0]["device_listen_port"].is_null());
        let lanes = config.hixl.runtime_options_per_device().unwrap();
        assert_eq!(lanes[0].device_listen_port, Some(17920));
        assert_eq!(lanes[1].device_listen_port, Some(30007));
        for lane in lanes {
            assert_eq!(lane.transport, ReadTransport::AutoDirect);
            assert!(!lane.buffer_pool && lane.reader_shared_slots);
        }
        let fabric = resolve_hixl_table(prefix, &format!("fabric_mem=true\n{table}")).unwrap();
        for lane in fabric.hixl.runtime_options_per_device().unwrap() {
            assert_eq!(lane.transport, ReadTransport::HccsFabric);
            assert_eq!(lane.device_listen_port, None);
            assert!(!lane.buffer_pool && !lane.reader_shared_slots);
        }
    }
    for setting in [
        "buffer_pool=true",
        "link_priority='PEER2PEER'",
        "fabric_mem_unfold='host'",
    ] {
        assert!(resolve_hixl_table(OWNERFS_AUTO_PREFIX, &format!("{setting}\n{table}")).is_err());
    }
    for bad in [
        format!("{table}\ndevice_listen_port=19000"),
        table.replace("192.0.2.10:7920", "192.0.2.10:10007"),
        table.replace("node-192-0-2-11", "untrusted"),
        table.replace("transport='auto'", "transport='unknown'"),
        format!("receive_slots=4000\n{table}"),
    ] {
        assert!(
            resolve_hixl_table(OWNERFS_AUTO_PREFIX, &bad).is_err(),
            "{bad}"
        );
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn ub_ctp_resolves_engine_but_not_device_ports() {
    use afs_transport::hixl::{LinkPriority, ReadTransport};
    let explicit = OWNERFS_AUTO_PREFIX.replace("data_mode='auto'", "data_mode='hixl'");
    let table = format!(
        "transport='ub-ctp'\nreader_async_depth=2\nownerfs_snapshot_reads=true\ntrusted_peers=['node-192-0-2-11']\nlink_priority='PEER2PEER'\n{HIXL_DEVICE}\n{HIXL_DEVICE_ID_ONLY}"
    );
    for mode in ["grpc", "rdma"] {
        let prefix =
            OWNERFS_AUTO_PREFIX.replace("data_mode='auto'", &format!("data_mode='{mode}'"));
        assert!(resolve_hixl_table(&prefix, &table).is_err());
    }
    for (prefix, mode) in [
        (OWNERFS_AUTO_PREFIX, DataMode::Auto),
        (explicit.as_str(), DataMode::Hixl),
    ] {
        let resolved = resolve_hixl_table(prefix, &table);
        if mode == DataMode::Hixl && !cfg!(feature = "hixl") {
            assert!(resolved.unwrap_err().message().contains("not compiled"));
            continue;
        }
        let cfg = resolved.unwrap();
        assert_eq!(cfg.data_mode, mode);
        assert!(resolve_hixl_table(prefix, &table.replace("node-192-0-2-11", "other")).is_err());
        let lanes = cfg.hixl.runtime_options_per_device().unwrap();
        assert_eq!(lanes[1].engine_id, "192.0.2.10:20007");
        for lane in lanes {
            assert_eq!(lane.reader_async_depth, 2);
            assert!(lane.reader_shared_slots);
            assert_eq!(lane.transport, ReadTransport::UbCtp);
            assert_eq!(lane.link_priority, Some(LinkPriority::Peer2Peer));
            assert_eq!(lane.device_listen_port, None);
            assert_eq!((lane.receive_slots, lane.export_slots), (256, 256));
        }
        for value in ["peer2peer", "PEER2NET ", "", "PEER2HOST"] {
            assert!(resolve_hixl_table(prefix, &table.replace("PEER2PEER", value)).is_err());
        }
        for key in [
            "buffer_pool=true",
            "fabric_mem=true",
            "fabric_mem_task_streams=1",
        ] {
            assert!(resolve_hixl_table(prefix, &format!("{key}\n{table}")).is_err());
        }
        for port in [0, 24000] {
            assert!(
                resolve_hixl_table(prefix, &format!("{table}\ndevice_listen_port={port}")).is_err()
            );
        }
        assert!(resolve_hixl_table(prefix, &table.replace("ub-ctp", "roce")).is_err());
    }
}

#[cfg(feature = "ownerfs")]
#[test]
fn hixl_per_home_window_budget_validates_device_capacity() {
    let prefix = OWNERFS_AUTO_PREFIX;
    let devices = "[[hixl.devices]]
device_id=0
[[hixl.devices]]
device_id=1
[[hixl.devices]]
device_id=2";
    let table = |options: &str| format!("trusted_peers=['node-192-0-2-11']\n{options}\n{devices}");

    let error = resolve_hixl_table(prefix, &table("ownerfs_sessions_per_home=2")).unwrap_err();
    assert!(error.message().contains("ownerfs_sessions_per_home"));
    let cfg = resolve_hixl_table(prefix, &table("ownerfs_sessions_per_home=3")).unwrap();
    assert_eq!(cfg.hixl.ownerfs_sessions_per_home, 3);
    for lane in cfg.hixl.runtime_options_per_device().unwrap() {
        assert_eq!(lane.export_slots, 96);
    }

    let disabled = prefix.replace("data_mode='auto'", "data_mode='grpc'");
    assert!(resolve_hixl_table(&disabled, &table("ownerfs_sessions_per_home=2")).is_ok());

    let single_lane =
        format!("trusted_peers=['node-192-0-2-11']\nownerfs_sessions_per_home=1\n{HIXL_DEVICE}");
    let cfg = resolve_hixl_table(prefix, &single_lane).unwrap();
    assert_eq!(cfg.hixl.ownerfs_sessions_per_home, 1);
    let lanes = cfg.hixl.runtime_options_per_device().unwrap();
    assert_eq!(lanes.len(), 1);
    assert_eq!(lanes[0].export_slots, 32);

    let at_limit =
        table("ownerfs_sessions_per_home=128\nreceive_slots=8\nexport_slots_per_session=8");
    let cfg = resolve_hixl_table(prefix, &at_limit).unwrap();
    assert_eq!(cfg.hixl.ownerfs_sessions_per_home, 128);
    for lane in cfg.hixl.runtime_options_per_device().unwrap() {
        assert_eq!(lane.export_slots, 1024);
    }

    for options in ["receive_slots=7", "export_slots_per_session=7"] {
        let error = resolve_hixl_table(prefix, &table(options)).unwrap_err();
        assert!(error.message().contains("hixl.ownerfs_read_group_bytes"));
    }

    let error = resolve_hixl_table(prefix, &table("ownerfs_sessions_per_home=129")).unwrap_err();
    assert!(
        error
            .message()
            .contains("ownerfs_sessions_per_home must be 1..=128")
    );
    let error = resolve_hixl_table(
        prefix,
        &table("ownerfs_sessions_per_home=6\nexport_slots_per_session=683"),
    )
    .unwrap_err();
    assert!(error.message().contains("times ownerfs_sessions_per_home"));
}

#[test]
fn shipped_examples_resolve_with_mutual_tls_and_node_identity_binding() {
    let examples =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../build/config/examples/afs");
    let meta_path = examples.join("meta.toml");
    let node_path = examples.join("node.toml");
    let meta = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs-meta", "--config", meta_path.to_str().unwrap()]),
    )
    .unwrap();
    assert!(meta.ownerfs && meta.dfs);
    assert_eq!(meta.id, "node-192-0-2-10");
    assert_eq!(meta.cluster_nodes, [Ipv4Addr::new(192, 0, 2, 10)]);
    let node = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", node_path.to_str().unwrap()]),
    );
    if !cfg!(all(feature = "ownerfs", feature = "dfs")) {
        let error = node.unwrap_err();
        assert!(error.to_string().contains(BACKEND_NOT_COMPILED), "{error}");
        return;
    }
    let node = node.unwrap();
    assert!(node.ownerfs && node.dfs);
    assert_eq!(node.id, "node-192-0-2-10");
    assert_eq!(node.cluster_nodes, [Ipv4Addr::new(192, 0, 2, 10)]);
    assert!(
        node.meta_endpoint
            .as_deref()
            .unwrap()
            .starts_with("https://")
    );
    assert!(
        node.non_product_options().is_empty(),
        "the shipped examples must not start with test-only or diagnostic options"
    );
    assert!(meta.non_product_options().is_empty());
    let printed = serde_json::to_value(&node).unwrap();
    assert_eq!(printed["hixl"]["transport"], "roce");
    for tls in [meta.tls_config(), node.tls_config()] {
        assert!(matches!(
            tls,
            afs_transport::TlsConfig::MutualTls {
                encryption_enabled: true,
                ..
            }
        ));
    }
}

#[test]
fn shipped_plain_examples_are_explicitly_selectable() {
    let examples =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../build/config/examples/afs");
    for (role, name) in [
        (Role::Meta, "meta-plain.toml"),
        (Role::Node, "node-plain.toml"),
    ] {
        let path = examples.join(name);
        let cfg = Config::resolve(
            role,
            Cli::parse_from(["afs", "--config", path.to_str().unwrap()]),
        )
        .unwrap_or_else(|error| panic!("{name} does not resolve: {error}"));
        assert!(matches!(
            cfg.tls_config(),
            afs_transport::TlsConfig::Plain { .. }
        ));
    }
}

#[test]
fn file_values_are_overridden_only_by_explicit_cli() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    write_config(&path, "id='file-node'\ngrpc_listen='127.0.0.1:9901'\n").unwrap();
    let cli = Cli::parse_from([
        "afs-node",
        "--config",
        path.to_str().unwrap(),
        "--id",
        "cli-node",
    ]);
    let cfg = Config::resolve(Role::Node, cli).unwrap();
    assert_eq!(cfg.id, "cli-node");
    assert_eq!(cfg.grpc_listen.to_string(), "127.0.0.1:9901");
}
#[test]
fn unknown_field_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad.toml");
    write_config(&path, "fs_mdoe='all'").unwrap();
    let cli = Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]);
    assert!(
        Config::resolve(Role::Node, cli)
            .unwrap_err()
            .to_string()
            .contains("unknown field")
    );
}
#[test]
fn invalid_limits_and_uncompiled_mode_fail() {
    let cli = Cli::parse_from(["afs-node", "--timeout-ms", "0"]);
    assert!(Config::resolve(Role::Node, cli).is_err());
    #[cfg(not(feature = "ownerfs"))]
    {
        let cli = Cli::parse_from(["afs-node", "--fs", "ownerfs"]);
        assert!(Config::resolve(Role::Node, cli).is_err());
    }
    #[cfg(not(feature = "dfs"))]
    {
        let cli = Cli::parse_from(["afs-node", "--fs", "dfs"]);
        assert!(Config::resolve(Role::Node, cli).is_err());
    }
}

#[test]
#[cfg(feature = "meta-etcd")]
fn p3_settings_default_is_etcd_without_retired_endpoints() {
    let cfg = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs-meta", "--meta-etcd-endpoints", "http://127.0.0.1:2379"]),
    )
    .unwrap();
    assert_eq!(cfg.meta_store, MetaStoreBackend::Etcd);
    let output = serde_json::to_value(&cfg).unwrap();
    assert!(output.get("etcd_endpoint").is_none());
    assert!(output.get("redis_endpoint").is_none());
    assert_eq!(output["meta_redis_url"], serde_json::Value::Null);
    assert_eq!(
        output["meta_etcd_endpoints"],
        serde_json::json!(["http://127.0.0.1:2379"])
    );
    assert_eq!(output["meta_store_prefix"], "afs/meta");
    assert_eq!(output["meta_etcd_max_request_bytes"], 1536 * 1024);
}

/// R16: the Redis and etcd Meta logs are the `meta-redis` / `meta-etcd`
/// features. A Meta built without one refuses that `meta_store` when the
/// configuration resolves, with a message naming the feature, instead of
/// starting and failing on first use.
#[cfg(not(all(feature = "meta-redis", feature = "meta-etcd")))]
#[test]
fn r16_meta_store_without_its_backend_feature_is_refused() {
    let cases: Vec<(&str, &[&str], &str)> = vec![
        #[cfg(not(feature = "meta-redis"))]
        (
            "redis",
            &["--meta-redis-url", "redis://10.0.0.1:6379/0"],
            "meta-redis",
        ),
        #[cfg(not(feature = "meta-etcd"))]
        (
            "etcd",
            &["--meta-etcd-endpoints", "http://10.0.0.1:2379"],
            "meta-etcd",
        ),
    ];
    for (store, endpoint, feature) in cases {
        let cli = Cli::parse_from(
            ["afs-meta", "--meta-store", store]
                .into_iter()
                .chain(endpoint.iter().copied()),
        );
        let error = Config::resolve(Role::Meta, cli).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{store}");
        assert!(error.message().contains(feature), "{store}: {error}");
    }
}

/// R16: `redis` and `etcd` are Meta log backends, each requiring its own
/// endpoint and rejecting the other's; the retired `etcd_endpoint` /
/// `redis_endpoint` keys stay rejected; Nodes reject every Meta store key;
/// printed configuration hides URL credentials.
#[cfg(all(feature = "meta-redis", feature = "meta-etcd"))]
#[test]
fn r16_redis_and_etcd_backends_need_their_own_endpoint() {
    let redis = Config::resolve(
        Role::Meta,
        Cli::parse_from([
            "afs-meta",
            "--meta-store",
            "redis",
            "--meta-redis-url",
            "redis://:secret@10.0.0.1:6379/0",
            "--meta-store-prefix",
            "afs/cluster-a",
        ]),
    )
    .unwrap();
    assert_eq!(redis.meta_store, MetaStoreBackend::Redis);
    let printed = serde_json::to_value(&redis).unwrap();
    assert_eq!(printed["meta_redis_url"], "redis://***@10.0.0.1:6379/0");
    assert!(!printed.to_string().contains("secret"));
    let etcd = Config::resolve(
        Role::Meta,
        Cli::parse_from([
            "afs-meta",
            "--meta-store",
            "etcd",
            "--meta-etcd-endpoints",
            "http://10.0.0.1:2379,http://10.0.0.2:2379",
            "--meta-etcd-max-request-bytes",
            "10485760",
        ]),
    )
    .unwrap();
    assert_eq!(etcd.meta_store, MetaStoreBackend::Etcd);
    assert_eq!(etcd.meta_etcd_endpoints.len(), 2);
    assert_eq!(etcd.meta_etcd_max_request_bytes, 10 * 1024 * 1024);
    // etcd's quota holds the log: its default WAL bound is half the local one.
    assert_eq!(etcd.meta_wal_max_bytes, 512 * 1024 * 1024);
    assert_eq!(redis.meta_wal_max_bytes, 1024 * 1024 * 1024);
    for args in [
        &["--meta-store", "redis"][..],
        &["--meta-store", "etcd"],
        &[
            "--meta-store",
            "redis",
            "--meta-etcd-endpoints",
            "http://e:2379",
        ],
        &[
            "--meta-store",
            "etcd",
            "--meta-redis-url",
            "redis://r:6379/0",
        ],
        &["--meta-redis-url", "redis://r:6379/0"],
        &[
            "--meta-store",
            "etcd",
            "--meta-etcd-endpoints",
            "http://e:2379",
            "--meta-etcd-max-request-bytes",
            "1024",
        ],
        &[
            "--meta-store",
            "redis",
            "--meta-redis-url",
            "redis://r:6379/0",
            "--meta-store-prefix",
            "bad/",
        ],
        &[
            "--meta-store",
            "redis",
            "--meta-redis-url",
            "redis://r:6379/0",
            "--meta-store-prefix",
            "a*b",
        ],
    ] {
        let cli = Cli::parse_from(std::iter::once("afs-meta").chain(args.iter().copied()));
        let error = Config::resolve(Role::Meta, cli).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{args:?}");
    }
    for (flag, value) in [
        ("--etcd-endpoint", "http://127.0.0.1:2379"),
        ("--redis-endpoint", "redis://127.0.0.1:6379/0"),
    ] {
        assert!(
            Cli::try_parse_from(["afs-meta", flag, value]).is_err(),
            "retired CLI option accepted: {flag}={value}"
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.toml");
    for (text, accepted) in [
        (
            "meta_store='redis'\nmeta_redis_url='redis://127.0.0.1:6379/0'",
            true,
        ),
        (
            "meta_store='etcd'\nmeta_etcd_endpoints=['http://127.0.0.1:2379']",
            true,
        ),
        ("meta_store='etcd'", false),
        ("meta_store='redis'", false),
        ("etcd_endpoint='http://127.0.0.1:2379'", false),
        ("redis_endpoint='redis://127.0.0.1:6379/0'", false),
    ] {
        write_config(&path, text).unwrap();
        let result = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--config", path.to_str().unwrap()]),
        );
        assert_eq!(result.is_ok(), accepted, "{text}: {result:?}");
    }
    for args in [
        &["--meta-redis-url", "redis://r:6379/0"][..],
        &["--meta-etcd-endpoints", "http://e:2379"],
        &["--meta-store-prefix", "p"],
        // Naming a store that needs an endpoint is a Meta-only option; the
        // etcd default itself needs no endpoint on a Node.
        &["--meta-store", "redis"],
        &["--meta-store", "etcd"],
    ] {
        let cli = Cli::parse_from(std::iter::once("afs-node").chain(args.iter().copied()));
        assert!(Config::resolve(Role::Node, cli).is_err(), "{args:?}");
    }
    for store in ["local-file", "memory"] {
        let cli = Cli::parse_from(["afs-node", "--meta-store", store]);
        assert!(Config::resolve(Role::Node, cli).is_ok(), "{store}");
    }
    // No store named at all: the Node resolves with the etcd default.
    let node = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(node.meta_store, MetaStoreBackend::Etcd);
}
#[test]
fn p3_settings_finite_policy_defaults_match_the_approved_plan() {
    let cfg = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    let output = serde_json::to_value(cfg).unwrap();
    for (key, value) in [
        ("meta_checkpoint_wal_bytes", 128 * 1024 * 1024_u64),
        ("meta_checkpoint_wal_records", 1_000_000),
        ("meta_checkpoint_interval_ms", 60_000),
        ("meta_wal_segment_bytes", 64 * 1024 * 1024),
        ("meta_request_retention_ms", 86_400_000),
        ("meta_request_outcomes_max", 1_000_000),
        ("meta_request_bytes_max", 256 * 1024 * 1024),
        ("meta_watch_events_max", 1_000_000),
        ("meta_watch_bytes_max", 64 * 1024 * 1024),
        ("meta_watch_retention_ms", 3_600_000),
    ] {
        assert_eq!(
            output[key],
            serde_json::json!(value),
            "missing or wrong default: {key}"
        );
    }
}
#[test]
fn p3_settings_finite_policy_toml_cli_precedence_and_zero_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("policy.toml");
    let fields = [
        ("meta_checkpoint_wal_bytes", 1_048_576_u64),
        ("meta_checkpoint_wal_records", 128),
        ("meta_checkpoint_interval_ms", 1000),
        ("meta_wal_segment_bytes", 1_048_576),
        ("meta_request_retention_ms", 5000),
        ("meta_request_outcomes_max", 128),
        ("meta_request_bytes_max", 1_048_576),
        ("meta_watch_events_max", 128),
        ("meta_watch_bytes_max", 1_048_576),
        ("meta_watch_retention_ms", 5000),
    ];
    for (key, value) in fields {
        write_config(&path, format!("{key}={value}\n")).unwrap();
        let cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--config",
                path.to_str().unwrap(),
                "--meta-store",
                "local-file",
            ]),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(cfg).unwrap()[key],
            serde_json::json!(value)
        );
        let flag = format!("--{}", key.replace('_', "-"));
        let alternate = (value * 2).to_string();
        let cfg = Config::resolve(
            Role::Meta,
            Cli::try_parse_from([
                "afs-meta",
                "--meta-store",
                "local-file",
                "--config",
                path.to_str().unwrap(),
                &flag,
                &alternate,
            ])
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(cfg).unwrap()[key],
            serde_json::json!(value * 2)
        );
        write_config(&path, format!("{key}=0\n")).unwrap();
        assert!(
            Config::resolve(
                Role::Meta,
                Cli::parse_from([
                    "afs-meta",
                    "--config",
                    path.to_str().unwrap(),
                    "--meta-store",
                    "local-file"
                ])
            )
            .is_err(),
            "zero policy accepted: {key}"
        );
    }
}
#[test]
#[cfg(feature = "meta-etcd")]
fn meta_etcd_endpoints_scheme_must_match_tls() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.toml");
    let plain = "auth_mode='plain'\n";
    let mtls = format!(
        "auth_mode='mtls'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         tls_ca_certificate='{d}/ca'\ntls_identity_certificate='{d}/cert'\n\
         tls_identity_private_key='{d}/key'\n",
        d = dir.path().display()
    );
    for (prefix, cases) in [
        (
            plain,
            [
                ("['http://127.0.0.1:2379']", true),
                ("['http://10.0.0.1:2379', 'http://10.0.0.2:2379']", true),
                ("['https://127.0.0.1:2379']", false),
                ("['127.0.0.1:2379']", false),
                ("['http://10.0.0.1:2379', 'https://10.0.0.2:2379']", false),
            ],
        ),
        (
            &mtls,
            [
                ("['https://10.0.0.1:2379']", true),
                ("['https://10.0.0.1:2379', 'https://10.0.0.2:2379']", true),
                ("['http://10.0.0.1:2379']", false),
                ("['10.0.0.1:2379']", false),
                ("['https://10.0.0.1:2379', 'http://10.0.0.2:2379']", false),
            ],
        ),
    ] {
        for (endpoints, accepted) in cases {
            std::fs::write(&path, format!("{prefix}meta_etcd_endpoints={endpoints}\n")).unwrap();
            let result = Config::resolve(
                Role::Meta,
                Cli::parse_from(["afs-meta", "--config", path.to_str().unwrap()]),
            );
            assert_eq!(result.is_ok(), accepted, "{prefix}{endpoints}: {result:?}");
        }
    }
}

#[test]
#[cfg(feature = "meta-etcd")]
fn meta_etcd_endpoints_reject_comma_hidden_addresses() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.toml");
    std::fs::write(
        &path,
        "meta_etcd_endpoints = ['http://10.0.0.1:2379,https://10.0.0.2:2379']\n",
    )
    .unwrap();
    let error = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs-meta", "--config", path.to_str().unwrap()]),
    )
    .expect_err("a second address hidden in one element must be refused");
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
}

#[test]
#[cfg(feature = "meta-etcd")]
fn meta_store_defaults_to_etcd_and_cli_overrides_toml() {
    let error = Config::resolve(Role::Meta, Cli::parse_from(["afs-meta"]))
        .expect_err("the default etcd store without endpoints must be refused");
    assert!(error.to_string().contains("meta_etcd_endpoints"), "{error}");
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    assert_eq!(default.meta_store, MetaStoreBackend::LocalFile);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.toml");
    write_config(&path, "meta_store = 'memory'\n").unwrap();
    let file = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs-meta", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert_eq!(file.meta_store, MetaStoreBackend::InMemory);
    let cli = Config::resolve(
        Role::Meta,
        Cli::parse_from([
            "afs-meta",
            "--meta-store",
            "local-file",
            "--config",
            path.to_str().unwrap(),
        ]),
    )
    .unwrap();
    assert_eq!(cli.meta_store, MetaStoreBackend::LocalFile);
}

#[test]
fn meta_wal_defaults_follow_the_process_role() {
    let node = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--meta-wal-segment-bytes", "805306368"]),
    )
    .unwrap();
    assert_eq!(node.meta_wal_max_bytes, 1024 * 1024 * 1024);
    assert_eq!(node.meta_wal_segment_bytes, 805306368);

    #[cfg(feature = "meta-etcd")]
    {
        let error = Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--meta-etcd-endpoints",
                "http://127.0.0.1:2379",
                "--meta-wal-segment-bytes",
                "805306368",
            ]),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("must not exceed meta_wal_max_bytes"),
            "{error}"
        );
    }
}

#[test]
fn p3_log_limits_defaults_cli_override_and_invalid_bounds() {
    fn limits(cfg: &Config) -> (usize, usize, u64) {
        (
            cfg.meta_record_max_bytes,
            cfg.meta_batch_max_bytes,
            cfg.meta_wal_max_bytes,
        )
    }
    let defaults = afs::meta::store::local_log::LocalLogOptions::default();
    assert_eq!(
        limits(&Config::resolve(Role::Meta, local_file_cli()).unwrap()),
        (
            defaults.record_max_bytes,
            defaults.batch_max_bytes,
            defaults.wal_max_bytes
        )
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.toml");
    write_config(&path, "meta_store='local-file'\nmeta_record_max_bytes=1024\nmeta_batch_max_bytes=2048\nmeta_wal_max_bytes=16384\nmeta_wal_segment_bytes=8192\n").unwrap();
    let file = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs-meta", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert_eq!(limits(&file), (1024, 2048, 16384));
    let cli = Config::resolve(
        Role::Meta,
        Cli::parse_from([
            "afs-meta",
            "--meta-store",
            "local-file",
            "--config",
            path.to_str().unwrap(),
            "--meta-record-max-bytes",
            "4096",
            "--meta-batch-max-bytes",
            "8192",
            "--meta-wal-max-bytes",
            "32768",
        ]),
    )
    .unwrap();
    assert_eq!(limits(&cli), (4096, 8192, 32768));
    for (record, batch, wal) in [
        (0u64, 2048u64, 16384u64),
        (255, 2048, 16384),
        (2048, 1024, 16384),
        (1024, 2048, 4096),
        (1024, 2048, 6143),
        (4294967296, 4294967296, 8589934592),
    ] {
        write_config(&path, format!("meta_record_max_bytes={record}\nmeta_batch_max_bytes={batch}\nmeta_wal_max_bytes={wal}\n")).unwrap();
        let error = Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--config",
                path.to_str().unwrap(),
                "--meta-store",
                "local-file",
            ]),
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    }
}

#[test]
fn p3_settings_reject_segment_above_wal_and_excessive_timer() {
    for args in [
        vec![
            "afs-meta",
            "--meta-store",
            "local-file",
            "--meta-wal-segment-bytes",
            "1073741825",
        ],
        vec![
            "afs-meta",
            "--meta-store",
            "local-file",
            "--meta-checkpoint-interval-ms",
            "18446744073709551615",
        ],
    ] {
        assert_eq!(
            Config::resolve(Role::Meta, Cli::parse_from(args))
                .unwrap_err()
                .code(),
            afs_error::CONFIG_INVALID
        );
    }
}

#[test]
fn volatile_meta_policy_defaults_to_false_and_cli_overrides_toml() {
    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert!(!default.allow_volatile_meta);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    write_config(&path, "allow_volatile_meta = true\n").unwrap();
    let file = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert!(file.allow_volatile_meta);

    let cli = Config::resolve(
        Role::Node,
        Cli::parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--allow-volatile-meta",
            "false",
        ]),
    )
    .unwrap();
    assert!(!cli.allow_volatile_meta);
}

#[test]
fn removed_native_workspace_keys_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    for text in [
        "experimental_native_workspace=false\n",
        "[native_workspace]\ncontrol_dir='/tmp/native-control'\n",
    ] {
        write_config(&path, text).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("unknown field"), "{error}");
    }
    assert!(Cli::try_parse_from(["afs-node", "--experimental-native-workspace", "false"]).is_err());
}

#[cfg(feature = "ownerfs")]
#[test]
fn ownerfs_workspace_bind_is_default_off_and_refuses_incomplete_or_wrong_backend() {
    let cfg = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert!(!cfg.experimental_ownerfs_workspace_bind);
    assert!(cfg.ownerfs_workspace_bind.is_none());

    // Non-Node role should still be rejected.
    assert!(
        Config::resolve(
            Role::Meta,
            Cli::parse_from([
                "afs-meta",
                "--fs",
                "ownerfs",
                "--ownerfs-mount",
                "/tmp/owner",
                "--experimental-ownerfs-workspace-bind",
                "true",
                "--ownerfs-workspace-egress-root",
                "/tmp/egress",
            ])
        )
        .is_err()
    );

    // Node role without [ownerfs_workspace_bind] should now succeed — the section
    // is optional; bindmount is triggered dynamically by mkdir. The egress root
    // is required.
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--fs",
                "ownerfs",
                "--ownerfs-mount",
                "/tmp/owner",
                "--experimental-ownerfs-workspace-bind",
                "true",
                "--ownerfs-workspace-egress-root",
                "/tmp/egress",
            ])
        )
        .is_ok()
    );

    // Node role with bind enabled but no egress root must fail.
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from([
                "afs-node",
                "--fs",
                "ownerfs",
                "--ownerfs-mount",
                "/tmp/owner",
                "--experimental-ownerfs-workspace-bind",
                "true",
            ])
        )
        .is_err()
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    write_config(
        &path,
        "fs='dfs'\nownerfs_mount='/tmp/owner'\nexperimental_ownerfs_workspace_bind=true\n[ownerfs_workspace_bind]\nworkspace='ws'\n",
    )
    .unwrap();
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()])
        )
        .is_err()
    );
}

#[cfg(feature = "ownerfs")]
#[test]
fn ownerfs_workspace_bind_validates_workspace_name_and_explicit_off_override() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    let base = "fs='ownerfs'\nownerfs_mount='/tmp/owner'\nownerfs_workspace_egress_root='/tmp/egress'\nexperimental_ownerfs_workspace_bind=true\n[ownerfs_workspace_bind]\nworkspace='ws'\n";
    write_config(&path, base).unwrap();
    let cfg = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert!(cfg.experimental_ownerfs_workspace_bind);
    assert_eq!(
        cfg.ownerfs_workspace_bind
            .as_ref()
            .map(|bind| bind.workspace.as_str()),
        Some("ws")
    );
    assert_eq!(
        cfg.ownerfs_workspace_egress_root.as_deref(),
        Some(std::path::Path::new("/tmp/egress"))
    );

    for invalid in ["", ".", "..", "nested/ws", "ws/leaf", "ws\u{0}leaf"] {
        write_config(
            &path,
            format!(
                "fs='ownerfs'\nownerfs_mount='/tmp/owner'\nownerfs_workspace_egress_root='/tmp/egress'\nexperimental_ownerfs_workspace_bind=true\n[ownerfs_workspace_bind]\nworkspace={invalid:?}\n"
            ),
        )
        .unwrap();
        assert!(
            Config::resolve(
                Role::Node,
                Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()])
            )
            .is_err(),
            "workspace {invalid:?} should be rejected"
        );
    }

    write_config(&path, base).unwrap();
    let cfg = Config::resolve(
        Role::Node,
        Cli::parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--experimental-ownerfs-workspace-bind",
            "false",
        ]),
    )
    .unwrap();
    assert!(!cfg.experimental_ownerfs_workspace_bind);
    assert!(cfg.ownerfs_workspace_bind.is_some());
}

#[cfg(feature = "dfs")]
fn external_config(extra: &str) -> afs_error::Result<Config> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s3.toml");
    write_config(&path, format!("fs='dfs'\n{extra}\n[dfs_external_backend]\nstore_id='test-fs'\ngeneration='generation-1'\nendpoint='http://127.0.0.1:8333'\nbucket='afs-test'\nregion='us-east-1'\nallow_http=true\n")).unwrap();
    Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
}

#[test]
#[cfg(feature = "dfs")]
fn external_backend_is_explicit_and_fixed_single_copy() {
    let config = external_config("").unwrap();
    let external = config.dfs_external_backend.as_ref().unwrap();
    assert_eq!(external.store_id, "test-fs");
    assert_eq!(config.dfs_desired_copies, 1);
    for counts in [
        "dfs_desired_copies=3",
        "dfs_local_copy='none'",
        "dfs_desired_copies=2\ndfs_sync_required_copies=2",
    ] {
        assert!(external_config(counts).is_err(), "must reject {counts}");
    }
    let ordinary =
        Config::resolve(Role::Node, Cli::parse_from(["afs-node", "--fs", "dfs"])).unwrap();
    assert!(ordinary.dfs_external_backend.is_none());
}

#[test]
#[cfg(feature = "dfs")]
fn external_backend_validates_identity_transport_and_credentials_without_exposing_secrets() {
    let mut config = external_config("").unwrap();
    let external = config.dfs_external_backend.as_mut().unwrap();
    external.generation = "../escape".into();
    assert!(external.validate().is_err());
    external.generation = "generation-1".into();
    external.allow_http = false;
    assert!(external.validate().is_err());
    external.allow_http = true;
    external.credentials_file = Some("relative.json".into());
    assert!(external.validate().is_err());
    assert!(
        !serde_json::to_string(&config)
            .unwrap()
            .contains("secret_access_key")
    );
}

#[test]
#[cfg(feature = "dfs")]
fn external_backend_cache_is_optional_and_rejects_unbounded_or_relative_settings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache.toml");
    let base = "fs='dfs'\n[dfs_external_backend]\nstore_id='test-fs'\ngeneration='1'\nendpoint='http://127.0.0.1:8333'\nbucket='afs-test'\nregion='us-east-1'\nallow_http=true\n";
    let cache = "[dfs_external_backend.cache]\ndirectory='/var/tmp/afs-content-cache'\ncapacity_bytes=67108864\npending_bytes=8388608\n";
    write_config(&path, format!("{base}{cache}")).unwrap();
    let resolve = || {
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
    };
    assert!(
        resolve().is_ok(),
        "explicit bounded cache ON must be accepted"
    );
    for bad in [
        cache.replace("/var/tmp/afs-content-cache", "relative/cache"),
        cache.replace("capacity_bytes=67108864", "capacity_bytes=0"),
        cache.replace("pending_bytes=8388608", "pending_bytes=0"),
        cache.replace("pending_bytes=8388608", "pending_bytes=134217728"),
    ] {
        write_config(&path, format!("{base}{bad}")).unwrap();
        assert!(
            resolve().is_err(),
            "invalid cache budget/path must be rejected"
        );
    }
    write_config(&path, base).unwrap();
    assert!(
        resolve().is_ok(),
        "omitting cache preserves OFF configuration"
    );
}

#[cfg(feature = "dfs")]
#[test]
fn peer_disk_cache_is_opt_in_and_requires_an_isolated_bounded_directory() {
    let default =
        Config::resolve(Role::Node, Cli::parse_from(["afs-node", "--fs", "dfs"])).unwrap();
    assert!(default.dfs_peer_cache.is_none());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    let base = "fs='dfs'\ndata_dir='/srv/afs/data'\ndfs_mount='/mnt/afs'\n[dfs_peer_cache]\ndirectory='/srv/afs/peer-cache'\ncapacity_bytes=268435456\n";
    write_config(&path, base).unwrap();
    let resolve = |role| {
        Config::resolve(
            role,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
    };
    let cfg = resolve(Role::Node).unwrap();
    let cache = cfg.dfs_peer_cache.unwrap();
    assert_eq!(cache.capacity_bytes, 256 * 1024 * 1024);
    assert_eq!(cache.directory, std::path::Path::new("/srv/afs/peer-cache"));
    assert!(resolve(Role::Meta).is_err());
    for bad in [
        base.replace("'/srv/afs/peer-cache'", "'relative'"),
        base.replace("'/srv/afs/peer-cache'", "'/'"),
        base.replace("'/srv/afs/peer-cache'", "'/srv/../cache'"),
        base.replace("'/srv/afs/peer-cache'", "'/srv/afs/data/cache'"),
        base.replace("'/srv/afs/peer-cache'", "'/srv/afs'"),
        base.replace("'/srv/afs/peer-cache'", "'/mnt/afs/cache'"),
        base.replace("capacity_bytes=268435456", "capacity_bytes=0"),
        base.replace("capacity_bytes=268435456", "capacity_bytes=1099511627777"),
        base.replace(
            "capacity_bytes=268435456",
            "capacity_bytes=268435456\nresident_bytes=4194304",
        ),
    ] {
        write_config(&path, bad).unwrap();
        assert!(resolve(Role::Node).is_err());
    }
}

#[test]
fn native_write_buffer_idle_baseline_is_not_a_live_quota() {
    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(
        serde_json::to_value(default).unwrap()["dfs_write_buffer_idle_bytes"],
        134_217_728_u64
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("node.toml");
    for bytes in [0_u64, 4096, 1_u64 << 40] {
        write_config(&path, format!("dfs_write_buffer_idle_bytes = {bytes}\n")).unwrap();
        let config = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(config).unwrap()["dfs_write_buffer_idle_bytes"],
            bytes
        );
    }
    write_config(&path, "dfs_write_buffer_idle_bytes = 1099511627777\n").unwrap();
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()])
        )
        .is_err()
    );
}

#[test]
fn read_diagnostics_default_off_and_explicit_cli_overrides_file() {
    let default = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert!(!default.dfs_read_diagnostics_enabled);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diagnostic.toml");
    write_config(&path, "dfs_read_diagnostics_enabled=true\n").unwrap();
    let from_file = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert!(from_file.dfs_read_diagnostics_enabled);
    let from_cli = Config::resolve(
        Role::Node,
        Cli::parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--dfs-read-diagnostics-enabled",
            "false",
        ]),
    )
    .unwrap();
    assert!(!from_cli.dfs_read_diagnostics_enabled);
}

#[cfg(feature = "ownerfs")]
#[test]
fn ownerfs_workspace_bind_requires_isolated_egress_root() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");

    // Missing egress root already covered above; now exercise path shape.
    for (name, egress) in [
        ("relative", "relative/egress"),
        ("parent traversal", "/tmp/../owner-egress"),
        ("under mount", "/tmp/owner/egress"),
        ("under data dir", "/tmp/afs-x/data/egress"),
    ] {
        write_config(
            &path,
            format!(
                "fs='ownerfs'\ndata_dir='/tmp/afs-x/data'\nownerfs_mount='/tmp/owner'\nownerfs_workspace_egress_root={egress:?}\nexperimental_ownerfs_workspace_bind=true\n[ownerfs_workspace_bind]\nworkspace='ws'\n"
            ),
        )
        .unwrap();
        let resolved = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        );
        assert!(
            resolved.is_err(),
            "egress root {name:?} ({egress:?}) should be rejected"
        );
    }

    // An isolated absolute egress root is accepted.
    write_config(
        &path,
        "fs='ownerfs'\ndata_dir='/tmp/afs-x/data'\nownerfs_mount='/tmp/owner'\nownerfs_workspace_egress_root='/srv/egress'\nexperimental_ownerfs_workspace_bind=true\n[ownerfs_workspace_bind]\nworkspace='ws'\n",
    )
    .unwrap();
    let cfg = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert_eq!(
        cfg.ownerfs_workspace_egress_root.as_deref(),
        Some(std::path::Path::new("/srv/egress"))
    );
}

#[test]
fn fuse_execution_and_dfs_cache_defaults_are_explicit() {
    let cfg = Config::resolve(Role::Node, Cli::default()).unwrap();
    let value = serde_json::to_value(cfg).unwrap();
    for (key, expected) in [
        ("fuse_threads", serde_json::json!(4)),
        ("fuse_clone_fd", serde_json::json!(true)),
        ("fuse_workers", serde_json::json!(32)),
        ("fuse_max_readahead_bytes", serde_json::json!(16777216)),
    ] {
        assert_eq!(value.get(key), Some(&expected), "missing/wrong {key}");
    }
    // Retired switches (S1a-7): keep_cache is always on, TTLs are always 0.
    for key in [
        "dfs_fuse_keep_cache",
        "dfs_fuse_entry_ttl_ms",
        "dfs_fuse_attr_ttl_ms",
    ] {
        assert!(value.get(key).is_none(), "retired {key} still resolved");
    }
}

#[test]
fn retired_dfs_fuse_cache_switches_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    for line in [
        "dfs_fuse_keep_cache=false",
        "dfs_fuse_entry_ttl_ms=0",
        "dfs_fuse_attr_ttl_ms=0",
    ] {
        write_config(&path, format!("{line}\n")).unwrap();
        assert!(
            Config::resolve(
                Role::Node,
                Cli {
                    config: Some(path.clone()),
                    ..Cli::default()
                },
            )
            .is_err(),
            "retired file key accepted: {line}"
        );
    }
    for flag in [
        "--dfs-fuse-keep-cache",
        "--dfs-fuse-entry-ttl-ms",
        "--dfs-fuse-attr-ttl-ms",
    ] {
        assert!(
            Cli::try_parse_from(["afs-node", flag, "0"]).is_err(),
            "retired flag accepted: {flag}"
        );
    }
}

#[test]
fn fuse_execution_settings_merge_file_cli_and_validate_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(
        &path,
        "fuse_threads=1\nfuse_clone_fd=false\nfuse_workers=1\nfuse_max_readahead_bytes=16777216\n",
    )
    .unwrap();
    let cfg = Config::resolve(
        Role::Node,
        Cli::try_parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--fuse-threads",
            "64",
            "--fuse-workers",
            "1024",
        ])
        .expect("public FUSE options must be recognized"),
    )
    .unwrap();
    let value = serde_json::to_value(cfg).unwrap();
    assert_eq!(value["fuse_threads"], 64);
    assert_eq!(value["fuse_workers"], 1024);
    assert_eq!(value["fuse_clone_fd"], false);
    assert_eq!(value["fuse_max_readahead_bytes"], 16777216);
}

#[test]
fn fuse_execution_settings_reject_out_of_range_values_before_startup() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    for (key, number) in [
        ("fuse_threads", 0),
        ("fuse_threads", 65),
        ("fuse_workers", 0),
        ("fuse_workers", 1025),
        ("fuse_max_readahead_bytes", 16777217),
    ] {
        write_config(&path, format!("{key}={number}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(
            error.to_string().contains("FUSE"),
            "wrong range failure: {error}"
        );
    }
}

#[test]
fn p2_dfs_version_cache_bytes_default_and_file_configuration() {
    let defaults =
        serde_json::to_value(Config::resolve(Role::Node, Cli::default()).unwrap()).unwrap();
    assert_eq!(defaults["dfs_version_cache_bytes"], 32 * 1024 * 1024);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(&path, "dfs_version_cache_bytes=4194304\n").unwrap();
    let config = Config::resolve(
        Role::Node,
        Cli {
            config: Some(path),
            ..Cli::default()
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(config).unwrap()["dfs_version_cache_bytes"],
        4 * 1024 * 1024
    );
}

#[test]
fn p2_dfs_version_cache_bytes_cli_overrides_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(&path, "dfs_version_cache_bytes=4194304\n").unwrap();
    let cli = Cli::try_parse_from([
        "afs-node",
        "--config",
        path.to_str().unwrap(),
        "--dfs-version-cache-bytes",
        "8388608",
    ])
    .expect("version cache byte retention has a public Node option");
    let config = Config::resolve(Role::Node, cli).unwrap();
    assert_eq!(
        serde_json::to_value(config).unwrap()["dfs_version_cache_bytes"],
        8 * 1024 * 1024
    );
}

#[test]
fn p2_dfs_version_cache_bytes_configuration_bounds() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    for bytes in [32_u64 * 1024 * 1024, 1024 * 1024 * 1024] {
        write_config(&path, format!("dfs_version_cache_bytes={bytes}\n")).unwrap();
        let config = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(config).unwrap()["dfs_version_cache_bytes"],
            bytes
        );
    }
    for bytes in [0_u64, 1024 * 1024 * 1024 + 1, 4 * 1024 * 1024 * 1024] {
        write_config(&path, format!("dfs_version_cache_bytes={bytes}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(error.to_string().contains("version cache"), "{error}");
    }
    for bytes in ["0", "1073741825"] {
        let cli = Cli::try_parse_from(["afs-node", "--dfs-version-cache-bytes", bytes])
            .expect("byte option accepts an integer before configuration validation");
        assert_eq!(
            Config::resolve(Role::Node, cli).unwrap_err().code(),
            afs_error::CONFIG_INVALID
        );
    }
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_rejects_one_byte_before_node_start() {
    let error = Config::resolve(
        Role::Node,
        Cli::try_parse_from(["afs-node", "--dfs-version-cache-bytes", "1"]).unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(error.to_string().contains("version cache"), "{error}");
    assert!(error.to_string().contains("minimum"), "{error}");
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_rejects_table_larger_than_byte_limit() {
    let error = Config::resolve(
        Role::Node,
        Cli::try_parse_from([
            "afs-node",
            "--dfs-version-cache-entries",
            "65536",
            "--dfs-version-cache-bytes",
            "4194304",
        ])
        .unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(error.to_string().contains("minimum"), "{error}");
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_checks_file_bytes_with_cli_entry_override() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(
        &path,
        "dfs_version_cache_entries=1\ndfs_version_cache_bytes=4194304\n",
    )
    .unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli::try_parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--dfs-version-cache-entries",
            "65536",
        ])
        .unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_checks_file_entries_with_cli_byte_override() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(
        &path,
        "dfs_version_cache_entries=65536\ndfs_version_cache_bytes=33554432\n",
    )
    .unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli::try_parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--dfs-version-cache-bytes",
            "4194304",
        ])
        .unwrap(),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_cli_can_repair_invalid_file_combination() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(
        &path,
        "dfs_version_cache_entries=65536\ndfs_version_cache_bytes=4194304\n",
    )
    .unwrap();
    for override_args in [
        ["--dfs-version-cache-entries", "1"],
        ["--dfs-version-cache-bytes", "33554432"],
    ] {
        let cli = Cli::try_parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            override_args[0],
            override_args[1],
        ])
        .unwrap();
        Config::resolve(Role::Node, cli).unwrap();
    }
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_version_cache_accepts_exact_reported_floor_and_rejects_one_less() {
    let mut previous_minimum = 0;
    for entries in [1_usize, 4096, 65536] {
        let entries = entries.to_string();
        let error = Config::resolve(
            Role::Node,
            Cli::try_parse_from([
                "afs-node",
                "--dfs-version-cache-entries",
                &entries,
                "--dfs-version-cache-bytes",
                "1",
            ])
            .unwrap(),
        )
        .unwrap_err();
        let message = error.to_string();
        let minimum: u64 = message
            .split("minimum ")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!(minimum > previous_minimum);
        assert!(minimum <= 32 * 1024 * 1024);
        previous_minimum = minimum;
        eprintln!("version cache entries={entries} minimum_bytes={minimum}");
        for bytes in [minimum - 1, minimum, minimum + 1] {
            let bytes_arg = bytes.to_string();
            let result = Config::resolve(
                Role::Node,
                Cli::try_parse_from([
                    "afs-node",
                    "--dfs-version-cache-entries",
                    &entries,
                    "--dfs-version-cache-bytes",
                    &bytes_arg,
                ])
                .unwrap(),
            );
            if bytes < minimum {
                assert_eq!(result.unwrap_err().code(), afs_error::CONFIG_INVALID);
            } else {
                assert_eq!(result.unwrap().dfs_version_cache_bytes, bytes);
            }
        }
    }
}

#[cfg(all(not(feature = "dfs"), feature = "ownerfs"))]
#[test]
fn c1b_owner_only_build_does_not_require_dfs_version_cache_storage() {
    let config = Config::resolve(
        Role::Node,
        Cli::try_parse_from(["afs-node", "--dfs-version-cache-bytes", "1"]).unwrap(),
    )
    .unwrap();
    assert_eq!(config.dfs_version_cache_bytes, 1);
}

#[cfg(feature = "dfs")]
#[test]
fn c1b_meta_role_does_not_allocate_the_node_version_cache() {
    let config = Config::resolve(
        Role::Meta,
        Cli::try_parse_from([
            "afs-meta",
            "--meta-store",
            "local-file",
            "--dfs-version-cache-bytes",
            "1",
        ])
        .unwrap(),
    )
    .unwrap();
    assert_eq!(config.dfs_version_cache_bytes, 1);
}

#[test]
fn dfs_version_cache_capacity_has_bounded_file_cli_configuration() {
    let defaults =
        serde_json::to_value(Config::resolve(Role::Node, Cli::default()).unwrap()).unwrap();
    assert_eq!(defaults["dfs_version_cache_entries"], 4096);

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    write_config(&path, "dfs_version_cache_entries=7\n").unwrap();
    let file_config = Config::resolve(
        Role::Node,
        Cli {
            config: Some(path.clone()),
            ..Cli::default()
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(file_config).unwrap()["dfs_version_cache_entries"],
        7
    );
    let cli_config = Config::resolve(
        Role::Node,
        Cli::try_parse_from([
            "afs-node",
            "--config",
            path.to_str().unwrap(),
            "--dfs-version-cache-entries",
            "1",
        ])
        .expect("the version cache capacity is a public Node option"),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(cli_config).unwrap()["dfs_version_cache_entries"],
        1
    );

    for capacity in [0, 65537] {
        write_config(&path, format!("dfs_version_cache_entries={capacity}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(error.to_string().contains("version cache"), "{error}");
    }
}

#[test]
fn p2_r6_serve_capacity_options_are_exposed() {
    let parsed = Cli::try_parse_from([
        "afs-node",
        "--dfs-peer-serve-resident-objects",
        "2",
        "--dfs-peer-serve-payload-bytes",
        "16777216",
    ]);
    assert!(
        parsed.is_ok(),
        "public serve configuration: {:?}",
        parsed.err()
    );
}

#[test]
fn p2_r6_serve_defaults_match_approved_capacity() {
    let config =
        serde_json::to_value(Config::resolve(Role::Node, Cli::default()).unwrap()).unwrap();
    assert_eq!(config["dfs_peer_serve_resident_objects"], 2);
    assert_eq!(config["dfs_peer_serve_payload_bytes"], 16 * 1024 * 1024);
}

#[test]
fn p2_t1_serve_wait_default_and_file_cli_share_one_bound() {
    let parsed = Cli::try_parse_from(["afs-node", "--dfs-peer-serve-wait-ms", "0"]).unwrap();
    assert_eq!(
        Config::resolve(Role::Node, parsed)
            .unwrap()
            .dfs_peer_serve_wait_ms,
        0
    );
    let defaults = Config::resolve(Role::Node, Cli::default()).unwrap();
    assert_eq!(defaults.dfs_peer_serve_wait_ms, 20);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    for wait in [0, 1, 20, 50] {
        write_config(&path, format!("dfs_peer_serve_wait_ms={wait}\n")).unwrap();
        let file = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap();
        assert_eq!(file.dfs_peer_serve_wait_ms, wait);
        let cli = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                dfs_peer_serve_wait_ms: Some(0),
                ..Cli::default()
            },
        )
        .unwrap();
        assert_eq!(cli.dfs_peer_serve_wait_ms, 0);
    }
    write_config(&path, "dfs_peer_serve_wait_ms=51\n").unwrap();
    assert!(
        Config::resolve(
            Role::Node,
            Cli {
                config: Some(path),
                ..Cli::default()
            }
        )
        .is_err()
    );
    assert!(
        Config::resolve(
            Role::Node,
            Cli {
                dfs_peer_serve_wait_ms: Some(51),
                ..Cli::default()
            }
        )
        .is_err()
    );
}

#[test]
fn p2_r6_serve_file_cli_capacity_is_bounded() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.toml");
    let resolve_file = || {
        Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
    };
    for (objects, bytes) in [
        (1, 4 * 1024 * 1024),
        (2, 16 * 1024 * 1024),
        (16, 64 * 1024 * 1024),
    ] {
        write_config(
            &path,
            format!(
                "dfs_peer_serve_resident_objects={objects}\ndfs_peer_serve_payload_bytes={bytes}\n"
            ),
        )
        .unwrap();
        let config = resolve_file().unwrap();
        assert_eq!(config.dfs_peer_serve_resident_objects, objects);
        assert_eq!(config.dfs_peer_serve_payload_bytes, bytes);
    }
    for (objects, bytes) in [
        (0, 16777216_u64),
        (17, 16777216),
        (2, 0),
        (2, 4194303),
        (2, 67108865),
    ] {
        write_config(
            &path,
            format!(
                "dfs_peer_serve_resident_objects={objects}\ndfs_peer_serve_payload_bytes={bytes}\n"
            ),
        )
        .unwrap();
        assert_eq!(
            resolve_file().unwrap_err().code(),
            afs_error::CONFIG_INVALID
        );
        let error = Config::resolve(
            Role::Node,
            Cli::try_parse_from([
                "afs-node",
                "--dfs-peer-serve-resident-objects",
                &objects.to_string(),
                "--dfs-peer-serve-payload-bytes",
                &bytes.to_string(),
            ])
            .unwrap(),
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        let overridden = Config::resolve(
            Role::Node,
            Cli::try_parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-peer-serve-resident-objects",
                "2",
                "--dfs-peer-serve-payload-bytes",
                "8388608",
            ])
            .unwrap(),
        )
        .unwrap();
        assert_eq!(overridden.dfs_peer_serve_resident_objects, 2);
        assert_eq!(overridden.dfs_peer_serve_payload_bytes, 8 * 1024 * 1024);
    }
}

#[test]
fn p2_r1_source_cache_options_are_exposed() {
    let parsed = Cli::try_parse_from([
        "afs-node",
        "--dfs-source-cache-max-ms",
        "5000",
        "--dfs-source-lookahead-chunks",
        "64",
        "--dfs-source-cache-bytes",
        "4194304",
    ]);
    assert!(
        parsed.is_ok(),
        "public source cache configuration: {:?}",
        parsed.err()
    );
}

#[test]
fn p2_r1_source_cache_defaults_match_bounded_reuse() {
    let config =
        serde_json::to_value(Config::resolve(Role::Node, Cli::default()).unwrap()).unwrap();
    assert_eq!(config["dfs_source_cache_max_ms"], 5000);
    assert_eq!(config["dfs_source_lookahead_chunks"], 64);
    assert_eq!(config["dfs_source_cache_bytes"], 4 * 1024 * 1024);
    assert!(config.get("dfs_read_source_cache_ttl_ms").is_none());
}

#[test]
fn p2_r1_source_cache_limits_resolve_after_cli_overrides() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source-cache.toml");
    for (max_ms, chunks, bytes) in [(0, 0, 0), (5000, 64, 4194304), (60000, 128, 4194304)] {
        write_config(&path, format!(
            "dfs_source_cache_max_ms={max_ms}\ndfs_source_lookahead_chunks={chunks}\ndfs_source_cache_bytes={bytes}\n"
        )).unwrap();
        let config = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap();
        assert_eq!(
            (
                config.dfs_source_cache_max_ms,
                config.dfs_source_lookahead_chunks,
                config.dfs_source_cache_bytes
            ),
            (max_ms, chunks, bytes)
        );
    }
    for (max_ms, chunks, bytes) in [
        (60001, 64, 4194304),
        (5000, 129, 4194304),
        (5000, 64, 4194305),
    ] {
        write_config(&path, format!(
            "dfs_source_cache_max_ms={max_ms}\ndfs_source_lookahead_chunks={chunks}\ndfs_source_cache_bytes={bytes}\n"
        )).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli {
                config: Some(path.clone()),
                ..Cli::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        let overridden = Config::resolve(
            Role::Node,
            Cli::try_parse_from([
                "afs-node",
                "--config",
                path.to_str().unwrap(),
                "--dfs-source-cache-max-ms",
                "5000",
                "--dfs-source-lookahead-chunks",
                "64",
                "--dfs-source-cache-bytes",
                "4194304",
            ])
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            (
                overridden.dfs_source_cache_max_ms,
                overridden.dfs_source_lookahead_chunks,
                overridden.dfs_source_cache_bytes
            ),
            (5000, 64, 4194304)
        );
        let error = Config::resolve(
            Role::Node,
            Cli::try_parse_from([
                "afs-node",
                "--dfs-source-cache-max-ms",
                &max_ms.to_string(),
                "--dfs-source-lookahead-chunks",
                &chunks.to_string(),
                "--dfs-source-cache-bytes",
                &bytes.to_string(),
            ])
            .unwrap(),
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    }
}

#[test]
fn p2_r1_replaced_source_cache_name_is_rejected_explicitly() {
    assert!(Cli::try_parse_from(["afs-node", "--dfs-read-source-cache-ttl-ms", "500"]).is_err());
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("old-source-cache.toml");
    write_config(&path, "dfs_read_source_cache_ttl_ms=500\n").unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli {
            config: Some(path),
            ..Cli::default()
        },
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(error.to_string().contains("dfs_read_source_cache_ttl_ms"));
}

#[test]
fn unified_native_read_has_no_user_sync_async_switch() {
    assert!(Cli::try_parse_from(["afs-node", "--dfs-read-async", "true"]).is_err());
    let config = Config::resolve(Role::Node, Cli::default()).unwrap();
    let json = serde_json::to_value(&config).unwrap();
    assert!(json["dfs_read_pipeline"].get("enabled").is_none());
    assert!(
        serde_json::from_value::<afs::node::read::admission::ReadPipelineLimits>(
            serde_json::json!({"enabled":false})
        )
        .is_err()
    );
}

#[test]
fn tls_encryption_defaults_off_without_disabling_identity() {
    let cfg = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--id", "tls-default"]),
    )
    .unwrap();
    let value = serde_json::to_value(&cfg).unwrap();
    assert_eq!(
        value["tls_encryption_enabled"],
        serde_json::Value::Bool(false)
    );
}

#[test]
fn auth_mode_config_files_default_to_mtls_and_plain_requires_an_explicit_override() {
    assert!(matches!(
        Config::resolve(Role::Node, Cli::default())
            .unwrap()
            .tls_config(),
        afs_transport::TlsConfig::Plain { .. }
    ));
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("missing-auth-mode.toml");
    std::fs::write(&path, "id='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n").unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap_err();
    assert!(error.to_string().contains("auth_mode=mtls"));

    std::fs::write(
        &path,
        "id='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\n",
    )
    .unwrap();
    let default_mtls = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert!(matches!(
        default_mtls.tls_config(),
        afs_transport::TlsConfig::MutualTls { .. }
    ));
    assert!(
        default_mtls.tls_encryption_enabled,
        "mTLS must remain encrypted when tls_encryption_enabled is omitted"
    );

    let explicit_plain = Config::resolve(
        Role::Node,
        Cli::parse_from([
            "afs-node",
            "--auth-mode",
            "plain",
            "--id",
            "node-10-0-0-11",
            "--cluster-nodes",
            "10.0.0.11",
            "--grpc-listen",
            "10.0.0.11:7500",
        ]),
    )
    .unwrap();
    assert!(!explicit_plain.tls_encryption_enabled);
    assert!(matches!(
        explicit_plain.tls_config(),
        afs_transport::TlsConfig::Plain { .. }
    ));
}

#[test]
fn production_binaries_default_to_mtls_and_accept_explicit_plain() {
    let examples =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../build/config/examples/afs");
    for (binary, plain, extra_args) in [
        (
            env!("CARGO_BIN_EXE_afs-meta"),
            examples.join("meta-plain.toml"),
            vec![
                "--meta-store",
                "local-file",
                "--grpc-listen",
                "10.0.0.11:7400",
                "--id",
                "node-10-0-0-11",
                "--cluster-nodes",
                "10.0.0.11",
            ],
        ),
        (
            env!("CARGO_BIN_EXE_afs-node"),
            examples.join("node-plain.toml"),
            vec![
                "--id",
                "node-10-0-0-11",
                "--cluster-nodes",
                "10.0.0.11",
                "--grpc-listen",
                "10.0.0.11:7500",
            ],
        ),
    ] {
        let implicit = std::process::Command::new(binary)
            .arg("--print-config")
            .output()
            .unwrap();
        assert!(!implicit.status.success(), "{binary}");
        assert!(
            String::from_utf8_lossy(&implicit.stderr).contains("auth_mode=mtls"),
            "{binary}: {}",
            String::from_utf8_lossy(&implicit.stderr)
        );

        let explicit = std::process::Command::new(binary)
            .args(extra_args)
            .args(["--auth-mode", "plain", "--print-config"])
            .output()
            .unwrap();
        assert!(
            explicit.status.success(),
            "{binary}: {}",
            String::from_utf8_lossy(&explicit.stderr)
        );

        let from_plain_file = std::process::Command::new(binary)
            .args(["--config", plain.to_str().unwrap(), "--print-config"])
            .output()
            .unwrap();
        assert!(
            from_plain_file.status.success(),
            "{binary}: {}",
            String::from_utf8_lossy(&from_plain_file.stderr)
        );
    }
}

#[test]
fn production_print_config_validates_runtime_transport_identity() {
    for (binary, role_args) in [
        (
            env!("CARGO_BIN_EXE_afs-meta"),
            vec!["--meta-store", "local-file"],
        ),
        (env!("CARGO_BIN_EXE_afs-node"), Vec::<&str>::new()),
    ] {
        let output = std::process::Command::new(binary)
            .args(role_args)
            .args([
                "--auth-mode",
                "plain",
                "--id",
                "node-10-0-0-11",
                "--print-config",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{binary}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cluster_nodes"),
            "{binary}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_afs-node"))
        .args([
            "--auth-mode",
            "plain",
            "--id",
            "node-10-0-0-11",
            "--cluster-nodes",
            "10.0.0.11",
            "--grpc-listen",
            "127.0.0.1:7500",
            "--print-config",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("advertise_endpoint"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn production_print_config_validates_tls_material_content() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let openssl = |args: &[&str]| {
        let output = std::process::Command::new("openssl")
            .current_dir(root)
            .args(args)
            .output()
            .expect("TLS config contracts require openssl");
        assert!(
            output.status.success(),
            "openssl {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=afs-print-config-test-ca",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
    ]);
    openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=node-10-0-0-11",
        "-keyout",
        "node.key",
        "-out",
        "node.csr",
    ]);
    std::fs::write(
        root.join("node.ext"),
        "basicConstraints=critical,CA:FALSE\nsubjectAltName=IP:10.0.0.11\n\
         extendedKeyUsage=serverAuth,clientAuth\n",
    )
    .unwrap();
    openssl(&[
        "x509",
        "-req",
        "-in",
        "node.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "2",
        "-extfile",
        "node.ext",
        "-out",
        "node.pem",
    ]);
    openssl(&["genrsa", "-out", "wrong.key", "2048"]);

    let ca = root.join("ca.pem");
    let cert = root.join("node.pem");
    let key = root.join("node.key");
    let wrong_key = root.join("wrong.key");
    let meta = root.join("meta.toml");
    let node = root.join("node.toml");
    let write_role_config =
        |role: Role, ca: &std::path::Path, cert: &std::path::Path, key: &std::path::Path| {
            let role_options = match role {
                Role::Meta => "grpc_listen='10.0.0.11:7400'\nmeta_store='local-file'\n",
                Role::Node => {
                    "grpc_listen='10.0.0.11:7500'\nmeta_endpoint='https://10.0.0.12:7400'\n\
                 advertise_endpoint='https://10.0.0.11:7500'\n"
                }
            };
            write_config(
                if role == Role::Meta { &meta } else { &node },
                format!(
                    "auth_mode='mtls'\ntls_encryption_enabled=true\n\
                 id='node-10-0-0-11'\ncluster_nodes=['10.0.0.11','10.0.0.12']\n\
                 tls_ca_certificate='{}'\ntls_identity_certificate='{}'\n\
                 tls_identity_private_key='{}'\n{role_options}",
                    ca.display(),
                    cert.display(),
                    key.display()
                ),
            )
            .unwrap();
        };
    let print_config = |role: Role| {
        let (binary, config) = match role {
            Role::Meta => (env!("CARGO_BIN_EXE_afs-meta"), &meta),
            Role::Node => (env!("CARGO_BIN_EXE_afs-node"), &node),
        };
        std::process::Command::new(binary)
            .args(["--config", config.to_str().unwrap(), "--print-config"])
            .output()
            .unwrap()
    };

    for role in [Role::Meta, Role::Node] {
        write_role_config(role, &ca, &cert, &key);
        let output = print_config(role);
        assert!(
            output.status.success(),
            "{role:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let invalid = root.join("invalid.pem");
        std::fs::write(&invalid, "not a PEM certificate\n").unwrap();
        for (case, invalid_ca, invalid_cert, invalid_key) in [
            ("invalid CA", Some(&invalid), None, None),
            ("invalid certificate", None, Some(&invalid), None),
            ("invalid private key", None, None, Some(&invalid)),
            ("mismatched private key", None, None, Some(&wrong_key)),
        ] {
            write_role_config(
                role,
                invalid_ca.unwrap_or(&ca),
                invalid_cert.unwrap_or(&cert),
                invalid_key.unwrap_or(&key),
            );
            let output = print_config(role);
            assert!(
                !output.status.success(),
                "{role:?} accepted {case}: {}",
                String::from_utf8_lossy(&output.stdout)
            );
        }
    }
}

#[test]
fn explicit_plain_requires_cluster_nodes_during_runtime_preflight() {
    for role in [Role::Node, Role::Meta] {
        let cfg = resolve_toml(
            role,
            "auth_mode='plain'\nid='node-10-0-0-11'\nmeta_store='local-file'\n",
        )
        .unwrap();
        let error = cfg.validate_runtime(role).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(error.to_string().contains("cluster_nodes"), "{error}");
    }
}

#[test]
fn node_validates_derived_advertise_endpoint_during_resolution() {
    let valid = resolve_toml(
        Role::Node,
        "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         grpc_listen='10.0.0.11:7500'\n",
    )
    .unwrap();
    valid.validate_runtime(Role::Node).unwrap();
    assert_eq!(valid.grpc_listen, "10.0.0.11:7500".parse().unwrap());

    for grpc_listen in ["127.0.0.1:7500", "0.0.0.0:7500", "10.0.0.12:7500"] {
        let cfg = resolve_toml(
            Role::Node,
            &format!(
                "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\ngrpc_listen='{grpc_listen}'\n"
            ),
        )
        .unwrap();
        let error = cfg.validate_runtime(Role::Node).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{grpc_listen}");
        assert!(
            error.to_string().contains("advertise_endpoint")
                || error.to_string().contains("cluster_nodes"),
            "{grpc_listen}: {error}"
        );
    }
}

#[test]
fn node_advertise_endpoint_must_match_the_concrete_listener() {
    for (grpc_listen, endpoint) in [
        ("10.0.0.11:7500", "http://10.0.0.11:7600"),
        ("10.0.0.12:7500", "http://10.0.0.11:7500"),
    ] {
        let cfg = resolve_toml(
            Role::Node,
            &format!(
                "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11','10.0.0.12']\n\
                 grpc_listen='{grpc_listen}'\nadvertise_endpoint='{endpoint}'\n"
            ),
        )
        .unwrap();
        let error = cfg.validate_runtime(Role::Node).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(
            error.to_string().contains("does not match grpc_listen"),
            "{grpc_listen} {endpoint}: {error}"
        );
    }

    let wildcard = resolve_toml(
        Role::Node,
        "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         grpc_listen='0.0.0.0:7500'\nadvertise_endpoint='http://10.0.0.11:7500'\n",
    )
    .unwrap();
    wildcard.validate_runtime(Role::Node).unwrap();
}

#[test]
fn meta_grpc_listener_must_be_reachable_by_cluster_nodes() {
    let cfg = resolve_toml(
        Role::Meta,
        "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         grpc_listen='127.0.0.1:7400'\nmeta_store='local-file'\n",
    )
    .unwrap();
    let error = cfg.validate_runtime(Role::Meta).unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(error.to_string().contains("reachable"), "{error}");

    let wrong_identity_ip = resolve_toml(
        Role::Meta,
        "auth_mode='plain'\nid='node-10-0-0-11'\n\
         cluster_nodes=['10.0.0.11','10.0.0.12']\n\
         grpc_listen='10.0.0.12:7400'\nmeta_store='local-file'\n",
    )
    .unwrap();
    let error = wrong_identity_ip.validate_runtime(Role::Meta).unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(
        error.to_string().contains("identity IP"),
        "unexpected error: {error}"
    );

    let identity_ip = resolve_toml(
        Role::Meta,
        "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         grpc_listen='10.0.0.11:7400'\nmeta_store='local-file'\n",
    )
    .unwrap();
    identity_ip.validate_runtime(Role::Meta).unwrap();

    let wildcard = resolve_toml(
        Role::Meta,
        "auth_mode='plain'\nid='node-10-0-0-11'\ncluster_nodes=['10.0.0.11']\n\
         grpc_listen='0.0.0.0:7400'\nmeta_store='local-file'\n",
    )
    .unwrap();
    wildcard.validate_runtime(Role::Meta).unwrap();
}

#[test]
fn auth_mode_rejects_conflicting_certificate_and_encryption_settings() {
    for body in [
        "auth_mode='plain'\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\ncluster_nodes=['10.0.0.11']\n",
        "auth_mode='plain'\ntls_encryption_enabled=true\ncluster_nodes=['10.0.0.11']\n",
        "auth_mode='mtls'\ncluster_nodes=['10.0.0.11']\n",
    ] {
        assert!(resolve_toml(Role::Node, body).is_err(), "{body}");
    }
}

#[test]
fn enterprise_tls_uses_cluster_ip_identity_without_fixed_server_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tls.toml");
    for role in [Role::Node, Role::Meta] {
        let endpoints = match role {
            Role::Node => "",
            // Meta opens the log, so it needs a store this build can open.
            Role::Meta if cfg!(feature = "meta-etcd") => {
                "meta_etcd_endpoints=['https://127.0.0.1:2379']\n"
            }
            Role::Meta => "meta_store='local-file'\n",
        };
        write_config(
            &path,
            format!(
                "{endpoints}auth_mode='mtls'\nid='node-10-0-0-11'\ntls_encryption_enabled=true\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\ncluster_nodes=['10.0.0.11','10.0.0.12']\n"
            ),
        )
        .unwrap();
        let cfg = Config::resolve(
            role,
            Cli::parse_from(["afs", "--config", path.to_str().unwrap()]),
        )
        .unwrap();
        assert_eq!(
            cfg.cluster_nodes,
            [Ipv4Addr::new(10, 0, 0, 11), Ipv4Addr::new(10, 0, 0, 12)]
        );
        assert!(matches!(
            cfg.tls_config(),
            afs_transport::TlsConfig::MutualTls {
                encryption_enabled: true,
                allowed_node_ips,
                ..
            } if allowed_node_ips == [Ipv4Addr::new(10, 0, 0, 11), Ipv4Addr::new(10, 0, 0, 12)]
        ));
    }
    assert!(
        Config::resolve(
            Role::Node,
            Cli::parse_from(["afs", "--tls-encryption-enabled", "true"])
        )
        .is_err()
    );
}

/// A Meta CLI pinned to `local-file`: these cases exercise DFS, cache and
/// log-limit settings and must not depend on the etcd default.
fn local_file_cli() -> Cli {
    Cli::parse_from(["afs-meta", "--meta-store", "local-file"])
}

#[test]
fn enterprise_tls_rejects_missing_loopback_or_duplicate_cluster_ips() {
    for cluster_nodes in [
        "",
        "cluster_nodes=[]",
        "cluster_nodes=['127.0.0.1']",
        "cluster_nodes=['10.0.0.11','10.0.0.11']",
        "cluster_nodes=['10.0.0.12']",
    ] {
        let body = format!(
            "id='node-10-0-0-11'\ntls_encryption_enabled=true\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\n{cluster_nodes}\n"
        );
        assert!(resolve_toml(Role::Node, &body).is_err(), "{cluster_nodes}");
    }
}

#[test]
fn plain_cluster_uses_peer_ip_identity_without_certificates() {
    let cfg = resolve_toml(
        Role::Node,
        "id='node-10-0-0-11'\ntls_encryption_enabled=false\ncluster_nodes=['10.0.0.11','10.0.0.12']\nmeta_endpoint='http://10.0.0.12:7400'\nadvertise_endpoint='http://10.0.0.11:7400'\n",
    )
    .unwrap();
    assert!(matches!(
        cfg.tls_config(),
        afs_transport::TlsConfig::Plain { allowed_node_ips }
            if allowed_node_ips == [Ipv4Addr::new(10, 0, 0, 11), Ipv4Addr::new(10, 0, 0, 12)]
    ));
}

#[test]
fn certificate_identity_can_disable_sustained_encryption() {
    let cfg = resolve_toml(
        Role::Node,
        "id='node-10-0-0-11'\ntls_encryption_enabled=false\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\ncluster_nodes=['10.0.0.11','10.0.0.12']\n",
    )
    .unwrap();
    assert!(matches!(
        cfg.tls_config(),
        afs_transport::TlsConfig::MutualTls {
            encryption_enabled: false,
            ..
        }
    ));
}

#[test]
fn enterprise_tls_rejects_non_ip_or_out_of_cluster_endpoints() {
    for endpoint_line in [
        "meta_endpoint='http://10.0.0.12:7400'",
        "meta_endpoint='https://afs-meta:7400'",
        "meta_endpoint='https://10.0.0.13:7400'",
    ] {
        let body = format!(
            "id='node-10-0-0-11'\ntls_encryption_enabled=true\ntls_ca_certificate='/tmp/ca'\ntls_identity_certificate='/tmp/cert'\ntls_identity_private_key='/tmp/key'\ncluster_nodes=['10.0.0.11','10.0.0.12']\n{endpoint_line}\n"
        );
        assert!(resolve_toml(Role::Node, &body).is_err(), "{endpoint_line}");
    }
}

fn resolve_toml(role: Role, body: &str) -> afs_error::Result<Config> {
    let body = if body
        .lines()
        .any(|line| line.trim_start().starts_with("auth_mode"))
    {
        body.to_owned()
    } else if body.contains("tls_ca_certificate") {
        format!("auth_mode='mtls'\n{body}")
    } else {
        format!("auth_mode='plain'\n{body}")
    };
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.toml");
    write_config(&path, body).unwrap();
    Config::resolve(
        role,
        Cli::parse_from([
            "afs",
            "--config",
            path.to_str().unwrap(),
            "--meta-store",
            "local-file",
        ]),
    )
}

#[test]
fn data_mode_keeps_its_toml_cli_and_printed_names() {
    let auto = resolve_toml(Role::Meta, "data_mode = 'auto'\n").unwrap();
    assert_eq!(auto.data_mode, DataMode::Auto);
    assert_eq!(serde_json::to_value(&auto).unwrap()["data_mode"], "auto");
    let grpc = Config::resolve(
        Role::Meta,
        Cli::parse_from(["afs", "--data-mode", "grpc", "--meta-store", "local-file"]),
    );
    assert_eq!(grpc.unwrap().data_mode, DataMode::Grpc);
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    assert_eq!(serde_json::to_value(default).unwrap()["data_mode"], "grpc");

    let rdma = Cli::parse_from(["afs", "--data-mode", "rdma", "--meta-store", "local-file"]);
    assert_eq!(rdma.data_mode, Some(DataMode::Rdma));
    let resolved = Config::resolve(Role::Meta, rdma);
    if cfg!(feature = "rdma") {
        assert_eq!(resolved.unwrap().data_mode, DataMode::Rdma);
    } else {
        assert_eq!(resolved.unwrap_err().code(), afs_error::CONFIG_INVALID);
    }

    let error = resolve_toml(Role::Meta, "data_mode = 'tcp'\n").unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(
        error
            .to_string()
            .contains("expected one of `grpc`, `rdma`, `hixl`, `auto`"),
        "{error}"
    );
    let error = Cli::try_parse_from(["afs", "--data-mode", "tcp"]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("[possible values: grpc, rdma, hixl, auto]"),
        "{error}"
    );
}

#[test]
fn dfs_replica_failure_policy_defaults_to_degrade_with_one_copy_and_bounds_the_floor() {
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    assert_eq!(
        default.dfs_replica_failure_policy,
        DfsReplicaFailurePolicy::Degrade
    );
    assert_eq!(default.dfs_min_degraded_copies, 1);
    for (name, value) in [
        ("degrade", DfsReplicaFailurePolicy::Degrade),
        ("strict", DfsReplicaFailurePolicy::Strict),
    ] {
        let file = resolve_toml(
            Role::Meta,
            &format!("dfs_replica_failure_policy = '{name}'\n"),
        )
        .unwrap();
        assert_eq!(file.dfs_replica_failure_policy, value);
        assert_eq!(
            serde_json::to_value(&file).unwrap()["dfs_replica_failure_policy"],
            name
        );
        let cli = Cli::parse_from([
            "afs",
            "--dfs-replica-failure-policy",
            name,
            "--meta-store",
            "local-file",
        ]);
        assert_eq!(
            Config::resolve(Role::Meta, cli)
                .unwrap()
                .dfs_replica_failure_policy,
            value
        );
    }
    let two = resolve_toml(
        Role::Meta,
        "dfs_desired_copies = 2\ndfs_sync_required_copies = 2\ndfs_min_degraded_copies = 2\n",
    )
    .unwrap();
    assert_eq!(two.dfs_min_degraded_copies, 2);
    for floor in [
        "dfs_min_degraded_copies = 0\n",
        "dfs_desired_copies = 2\ndfs_sync_required_copies = 1\ndfs_min_degraded_copies = 2\n",
    ] {
        let error = resolve_toml(Role::Meta, floor).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{floor}");
    }
}

#[test]
fn dfs_local_copy_keeps_its_toml_cli_and_printed_names() {
    for (name, value) in [
        ("required", DfsLocalCopy::Required),
        ("preferred", DfsLocalCopy::Preferred),
        ("none", DfsLocalCopy::None),
    ] {
        let file = resolve_toml(Role::Meta, &format!("dfs_local_copy = '{name}'\n")).unwrap();
        assert_eq!(file.dfs_local_copy, value);
        assert_eq!(serde_json::to_value(&file).unwrap()["dfs_local_copy"], name);
        let cli = Cli::parse_from([
            "afs",
            "--dfs-local-copy",
            name,
            "--meta-store",
            "local-file",
        ]);
        assert_eq!(
            Config::resolve(Role::Meta, cli).unwrap().dfs_local_copy,
            value
        );
    }
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    assert_eq!(default.dfs_local_copy, DfsLocalCopy::Required);

    let error = resolve_toml(Role::Meta, "dfs_local_copy = 'always'\n").unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    assert!(
        error
            .to_string()
            .contains("expected one of `required`, `preferred`, `none`"),
        "{error}"
    );
    let error = Cli::try_parse_from(["afs", "--dfs-local-copy", "always"]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("[possible values: required, preferred, none]"),
        "{error}"
    );
}

#[test]
fn test_only_and_diagnostic_flags_are_accepted_but_hidden_from_help() {
    let mut command = Cli::command();
    let help = command.render_long_help().to_string();
    for flag in [
        "allow-volatile-meta",
        "peer-endpoint",
        "dfs-read-diagnostics-enabled",
    ] {
        assert!(!help.contains(flag), "--{flag} must not be in --help");
    }
    assert!(help.contains("--meta-store"));
    let cli = Cli::parse_from([
        "afs",
        "--allow-volatile-meta",
        "true",
        "--peer-endpoint",
        "https://127.0.0.1:7500",
        "--dfs-read-diagnostics-enabled",
        "true",
    ]);
    assert_eq!(cli.allow_volatile_meta, Some(true));
    assert_eq!(cli.peer_endpoint.as_deref(), Some("https://127.0.0.1:7500"));
    assert_eq!(cli.dfs_read_diagnostics_enabled, Some(true));
}

#[test]
fn non_product_options_report_exactly_what_is_enabled() {
    let default = Config::resolve(Role::Meta, local_file_cli()).unwrap();
    assert!(default.non_product_options().is_empty());
    let enabled = resolve_toml(
        Role::Meta,
        "allow_volatile_meta = true\npeer_endpoint = 'https://127.0.0.1:7500'\n\
         dfs_read_diagnostics_enabled = true\nfs = 'dfs'\n\
         [dfs_external_backend]\nstore_id = 's'\ngeneration = '1'\n\
         endpoint = 'http://127.0.0.1:8333'\nbucket = 'b'\nregion = 'r'\nallow_http = true\n",
    )
    .unwrap();
    assert_eq!(
        enabled.non_product_options(),
        [
            ("allow_volatile_meta", "test-only"),
            ("dfs_external_backend.allow_http", "test-only"),
            ("peer_endpoint", "diagnostic"),
            ("dfs_read_diagnostics_enabled", "diagnostic"),
        ]
    );
}

/// S4-16: background scrub defaults (on at 32 MiB/s, 300 s start delay,
/// 24 h round interval), 0 turns it off, out-of-range values are rejected
/// from TOML and CLI.
#[test]
fn s4c_scrub_settings_default_on_and_reject_out_of_range() {
    let defaults = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(
        (
            defaults.dfs_scrub_bytes_per_second,
            defaults.dfs_scrub_start_delay_seconds,
            defaults.dfs_scrub_round_interval_seconds,
        ),
        (32 * 1024 * 1024, 300, 86_400)
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("scrub.toml");
    write_config(
        &path,
        "dfs_scrub_bytes_per_second=0\ndfs_scrub_start_delay_seconds=0\ndfs_scrub_round_interval_seconds=1\n",
    )
    .unwrap();
    let off = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert_eq!(
        (
            off.dfs_scrub_bytes_per_second,
            off.dfs_scrub_start_delay_seconds,
            off.dfs_scrub_round_interval_seconds,
        ),
        (0, 0, 1)
    );
    for (key, flag, value) in [
        (
            "dfs_scrub_bytes_per_second",
            "--dfs-scrub-bytes-per-second",
            "1048575",
        ),
        (
            "dfs_scrub_bytes_per_second",
            "--dfs-scrub-bytes-per-second",
            "1073741825",
        ),
        (
            "dfs_scrub_start_delay_seconds",
            "--dfs-scrub-start-delay-seconds",
            "86401",
        ),
        (
            "dfs_scrub_round_interval_seconds",
            "--dfs-scrub-round-interval-seconds",
            "0",
        ),
        (
            "dfs_scrub_round_interval_seconds",
            "--dfs-scrub-round-interval-seconds",
            "2592001",
        ),
    ] {
        write_config(&path, format!("{key}={value}\n")).unwrap();
        let error = Config::resolve(
            Role::Node,
            Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
        )
        .unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{key}={value}");
        let error =
            Config::resolve(Role::Node, Cli::parse_from(["afs-node", flag, value])).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID, "{flag} {value}");
    }
}

/// Performance batch 1 (A): the DFS kernel entry/attribute TTL defaults to
/// 1 s, 0 turns kernel caching off, and values above 60 s are rejected from
/// TOML and CLI.
#[test]
fn dfs_kernel_cache_ttl_defaults_to_one_second_and_rejects_out_of_range() {
    let defaults = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
    assert_eq!(defaults.dfs_kernel_cache_ttl_ms, 1_000);
    let off = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--dfs-kernel-cache-ttl-ms", "0"]),
    )
    .unwrap();
    assert_eq!(off.dfs_kernel_cache_ttl_ms, 0);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("ttl.toml");
    write_config(&path, "dfs_kernel_cache_ttl_ms=60000\n").unwrap();
    let max = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap();
    assert_eq!(max.dfs_kernel_cache_ttl_ms, 60_000);
    write_config(&path, "dfs_kernel_cache_ttl_ms=60001\n").unwrap();
    let error = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--config", path.to_str().unwrap()]),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
    let error = Config::resolve(
        Role::Node,
        Cli::parse_from(["afs-node", "--dfs-kernel-cache-ttl-ms", "60001"]),
    )
    .unwrap_err();
    assert_eq!(error.code(), afs_error::CONFIG_INVALID);
}
