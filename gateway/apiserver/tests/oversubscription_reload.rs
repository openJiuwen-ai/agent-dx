#![cfg(target_os = "linux")]

use adx_apiserver::{clients::Clients, config::Config, environment_service::EnvironmentService};
use std::{fs, os::unix::fs::symlink, path::Path, time::Duration};

fn config(file: &Path) -> Config {
    serde_json::from_value(serde_json::json!({
        "listen":"127.0.0.1:0", "coordinator_address":"http://127.0.0.1:1",
        "internal_security":"network", "ingress_mode":"standalone",
        "rpc_timeout_seconds":1, "cache_entries":16, "auth_cache_ttl_seconds":1,
        "oversubscription_file":file,
    }))
    .unwrap()
}

fn update_projection(directory: &Path, revision: &str, contents: &str) {
    let data = directory.join(revision);
    fs::create_dir(&data).unwrap();
    fs::write(data.join("ratios.json"), contents).unwrap();
    symlink(revision, directory.join("..data_tmp")).unwrap();
    fs::rename(directory.join("..data_tmp"), directory.join("..data")).unwrap();
}

async fn wait_for_reload(service: &EnvironmentService, outcome: &str, count: u64) {
    let sample =
        format!("adx_apiserver_oversubscription_reload_total{{outcome=\"{outcome}\"}} {count}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if service.metrics().lines().any(|line| line == sample) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("configuration reload did not appear in metrics");
}

#[tokio::test]
async fn reloads_configmap_swaps_and_recreated_keys() {
    let directory = tempfile::tempdir().unwrap();
    let dir = directory.path();
    let file = dir.join("ratios.json");
    update_projection(dir, "..rev1", r#"{"oversubscription":{"memory":2}}"#);
    symlink("..data/ratios.json", &file).unwrap();
    let clients = Clients::new(config(&file)).unwrap();
    let service = EnvironmentService::new(clients.clone());
    assert_eq!(clients.oversubscription().unwrap().memory, 2.0);

    update_projection(
        dir,
        "..rev2",
        r#"{"next_generation":2,"oversubscription":{"memory":4,"new_ratio":3}}"#,
    );
    wait_for_reload(&service, "success", 1).await;
    assert_eq!(clients.oversubscription().unwrap().memory, 4.0);

    update_projection(dir, "..rev3", r#"{"oversubscription":{"memory":0.5}}"#);
    wait_for_reload(&service, "error", 1).await;
    assert_eq!(clients.oversubscription().unwrap().memory, 4.0);

    fs::remove_file(&file).unwrap();
    wait_for_reload(&service, "error", 2).await;

    update_projection(dir, "..rev4", r#"{"oversubscription":null}"#);
    // Let the ..data event finish while the visible key is still absent.
    wait_for_reload(&service, "error", 3).await;
    assert_eq!(clients.oversubscription().unwrap().memory, 4.0);

    symlink("..data/ratios.json", &file).unwrap();
    wait_for_reload(&service, "success", 2).await;
    assert!(clients.oversubscription().is_none());
    assert!(service
        .metrics()
        .contains("adx_apiserver_oversubscription_enabled 0\n"));
}

#[tokio::test]
async fn startup_requires_a_readable_and_valid_ratios_file() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("ratios.json");
    assert!(Clients::new(config(&file)).is_err());
    for invalid in [
        "{}",
        r#"{"future_only":true}"#,
        r#"{"oversubscription":{"cpu":"wrong","new_ratio":1}}"#,
        r#"{"oversubscription":null,"oversubscription":{}}"#,
        "null",
        "[null]",
        "{",
        r#"{"oversubscription":{"cpu":0}}"#,
        r#"{"oversubscription":[1,2,3]}"#,
    ] {
        fs::write(&file, invalid).unwrap();
        assert!(Clients::new(config(&file)).is_err(), "accepted {invalid}");
    }
    fs::write(
        &file,
        r#"{"next_generation":3,"oversubscription":{"cpu":2,"new_ratio":4}}"#,
    )
    .unwrap();
    let clients = Clients::new(config(&file)).unwrap();
    assert_eq!(clients.oversubscription().unwrap().cpu, 2.0);
    fs::write(&file, r#"{"oversubscription":null}"#).unwrap();
    let mut config = config(&file);
    config.oversubscription = Some(Default::default());
    assert!(Clients::new(config).unwrap().oversubscription().is_none());
}

#[tokio::test]
async fn recovers_after_the_watched_directory_is_replaced() {
    let directory = tempfile::tempdir().unwrap();
    let live = directory.path().join("live");
    fs::create_dir(&live).unwrap();
    let file = live.join("ratios.json");
    fs::write(&file, r#"{"oversubscription":{"cpu":2}}"#).unwrap();
    let clients = Clients::new(config(&file)).unwrap();
    let service = EnvironmentService::new(clients.clone());

    fs::rename(&live, directory.path().join("old")).unwrap();
    wait_for_reload(&service, "error", 1).await;
    assert_eq!(clients.oversubscription().unwrap().cpu, 2.0);

    let replacement = directory.path().join("next");
    fs::create_dir(&replacement).unwrap();
    fs::write(
        replacement.join("ratios.json"),
        r#"{"oversubscription":{"cpu":4}}"#,
    )
    .unwrap();
    fs::rename(replacement, &live).unwrap();
    wait_for_reload(&service, "success", 1).await;
    assert_eq!(clients.oversubscription().unwrap().cpu, 4.0);

    fs::write(&file, r#"{"oversubscription":{"cpu":8}}"#).unwrap();
    wait_for_reload(&service, "success", 2).await;
    assert_eq!(clients.oversubscription().unwrap().cpu, 8.0);
}
