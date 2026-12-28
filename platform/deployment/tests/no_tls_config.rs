use adx_deployment::config::{Deployment, Role};
use serde_json::{json, Value};

fn profile() -> Value {
    let mut config: Value = serde_saphyr::from_str(include_str!(
        "../../../build/config/examples/deployment-no-tls.yaml"
    ))
    .unwrap();
    config["runtime_profile"]["bootstrap"]["root"] =
        json!(format!("/opt/adx/runtime/execd/{}", "b".repeat(64)));
    config
}

#[test]
fn certificate_free_profile_renders_both_ingress_modes_without_tls_files() {
    let root = tempfile::tempdir().unwrap();
    for mode in ["embedded", "standalone"] {
        let mut value = profile();
        value["service_overrides"] = json!({"apiserver":{"config":{"ingress_mode":mode}}});
        if mode == "standalone" {
            value["service_overrides"]["apiserver"]["config"] = json!({
                "ingress_mode":mode, "listen":"0.0.0.0:8888",
                "loopback_http":false, "allow_http_credentials":true
            });
        }
        let path = root.path().join(format!("{mode}.yaml"));
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        let ingress = deployment
            .services
            .iter()
            .find(|s| s.role == Role::Ingress)
            .unwrap();
        assert_eq!(ingress.config["tls"]["mode"], "network");
        assert_eq!(
            ingress.env["ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE"],
            "network"
        );
        let listeners: Value =
            serde_json::from_str(&ingress.env["ADX_DATA_PLANE_INGRESS_LISTENERS"]).unwrap();
        assert_eq!(listeners[0]["tls"], false);
        assert_eq!(listeners[0]["allow_http_credentials"], true);
        let output = root.path().join(format!("render-{mode}"));
        let processes = deployment.render(&output).unwrap();
        assert_eq!(
            processes.iter().any(|p| p.role == Role::Ingress),
            mode == "standalone"
        );
        for entry in std::fs::read_dir(&output).unwrap() {
            let text = std::fs::read_to_string(entry.unwrap().path()).unwrap();
            for field in ["\"certificate\"", "\"private_key\"", "\"ca\""] {
                assert!(!text.contains(field), "{field}");
            }
        }
        let api: Value =
            serde_json::from_slice(&std::fs::read(output.join("apiserver.json")).unwrap()).unwrap();
        assert_eq!(api["internal_security"], "network");
        for service in &deployment.services {
            assert!(!service.env.keys().any(|key| key.contains("TLS_CERT")
                || key.contains("TLS_KEY")
                || key.contains("TLS_CA")));
        }
    }
}

#[test]
fn http_listener_requires_ingress_in_the_profile() {
    let root = tempfile::tempdir().unwrap();
    let mut value = profile();
    value["profile"] = json!("coordinator");
    let path = root.path().join("coordinator.yaml");
    std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let error = Deployment::load(&path).err().unwrap().to_string();
    assert!(
        error.contains("ingress_http_listen requires an Ingress role"),
        "{error}"
    );
}

#[test]
fn unauthenticated_tenant_configures_both_entrypoints_without_key_files() {
    let root = tempfile::tempdir().unwrap();
    for mode in ["embedded", "standalone"] {
        let mut value = profile();
        value["unauthenticated_tenant"] = json!("local");
        value["service_overrides"] = json!({"apiserver":{"config":{"ingress_mode":mode}}});
        let path = root.path().join(format!("{mode}.yaml"));
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        let output = root.path().join(format!("render-{mode}"));
        deployment.render(&output).unwrap();
        let read = |file| -> Value {
            serde_json::from_slice(&std::fs::read(output.join(file)).unwrap()).unwrap()
        };
        let api = read("apiserver.json");
        assert_eq!(api["unauthenticated_tenant"], "local");
        let ingress = if mode == "embedded" {
            api["ingress_control"].clone()
        } else {
            read("ingress.json")
        };
        assert_eq!(ingress["unauthenticated_tenant"], "local");
        let coordinator = read("coordinator.json");
        assert_eq!(coordinator["unauthenticated_tenant"], "local");
        assert_eq!(coordinator["bootstrap_credentials"], json!([]));
    }
}

#[test]
fn no_tls_profile_rejects_conflicting_overrides_and_padded_tenants() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    for patch in [
        json!({"ingress":{"env":{"ADX_DATA_PLANE_INGRESS_LISTENERS":"[]"}}}),
        json!({"ingress":{"env":{"ADX_DATA_PLANE_INGRESS_LISTENERS":json!([{"listen":"0.0.0.0:8080","tls":false,"allow_http_credentials":true,"allowed_routes":[]}]).to_string()}}}),
        json!({"coordinator":{"config":{"bootstrap_credentials":["/custom/key.json"]}}}),
        json!({"apiserver":{"config":{"unauthenticated_tenant":"other"}}}),
    ] {
        let mut value = profile();
        value["service_overrides"] = patch;
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(Deployment::load(&path).is_err(), "{value}");
    }
    for tenant in ["", "  ", " local", "local "] {
        let mut value = profile();
        value["unauthenticated_tenant"] = json!(tenant);
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(Deployment::load(&path).is_err(), "{tenant:?}");
    }
    let mut listener = json!({"listen":"0.0.0.0:8080","tls":false,"allow_http_credentials":true});
    for extended in [false, true] {
        if extended {
            listener["futureHint"] = 1.into();
        }
        let mut value = profile();
        value["service_overrides"] = json!({
            "coordinator":{"config":{"bootstrap_credentials":[]}},
            "apiserver":{"config":{"unauthenticated_tenant":"default"}},
            "ingress":{"env":{"ADX_DATA_PLANE_INGRESS_LISTENERS":json!([listener]).to_string()}}
        });
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        Deployment::load(&path).unwrap();
    }
}
