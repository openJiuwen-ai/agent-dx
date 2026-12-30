use adx_deployment::config::{Deployment, Role};
use serde_json::json;

const MINIMAL_YAML: &str = r#"
schema_version: 1
package_dir: /opt/adx
state_dir: /run/adx/test
redis_url: redis://127.0.0.1:6379/
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
services:
  - id: coordinator
    role: coordinator
    config: {}
"#;

#[test]
fn shutdown_mode_defaults_to_preserve_and_explicit_modes_survive_configuration_roundtrip() {
    let root = tempfile::tempdir().unwrap();
    for (name, source, expected) in [
        ("default", MINIMAL_YAML.to_owned(), "preserve"),
        (
            "default-profile",
            "schema_version: 1\nprofile: coordinator\n".to_owned(),
            "preserve",
        ),
        (
            "drain",
            format!("{MINIMAL_YAML}\nshutdown_mode: drain\n"),
            "drain",
        ),
        (
            "preserve",
            format!("{MINIMAL_YAML}\nshutdown_mode: preserve\n"),
            "preserve",
        ),
        (
            "profile",
            "schema_version: 1\nprofile: coordinator\nshutdown_mode: preserve\n".to_owned(),
            "preserve",
        ),
    ] {
        let path = root.path().join(format!("{name}.yaml"));
        std::fs::write(&path, source).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        let effective = deployment.effective_yaml().unwrap();
        let value: serde_json::Value = serde_saphyr::from_str(&effective).unwrap();
        assert_eq!(value["shutdown_mode"], expected);
        std::fs::write(&path, effective).unwrap();
        assert_eq!(
            Deployment::load(&path).unwrap().effective_yaml().unwrap(),
            deployment.effective_yaml().unwrap()
        );
    }
}

#[test]
fn shutdown_mode_rejects_unknown_values_in_full_and_profile_configurations() {
    let root = tempfile::tempdir().unwrap();
    for source in [MINIMAL_YAML, "schema_version: 1\nprofile: coordinator\n"] {
        let path = root.path().join("invalid.yaml");
        std::fs::write(&path, format!("{source}\nshutdown_mode: presreve\n")).unwrap();
        let error = Deployment::load(&path).err().unwrap().to_string();
        assert!(
            error.contains("preserve") && error.contains("drain"),
            "{error}"
        );
    }
}

fn test_deployment(root: &std::path::Path) -> Deployment {
    serde_json::from_value(json!({"schema_version":1,"package_dir":root,"state_dir":root,"redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":20,"stop_timeout_seconds":3,"services":[{"id":"node","role":"adxlet","config":{"discovery":{"namespace":"wrong"},"proxy_socket":root.join("route.sock")},"env":{"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root}},{"id":"coordinator","role":"coordinator","config":{}}]})).unwrap()
}

#[test]
fn execd_cache_budget_must_fit_one_archive_when_enabled() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    for size in [-1, 0, 1, 134_217_727, 134_217_728, 536_870_912] {
        deployment.services[0].config["execd_cache_bytes"] = json!(size);
        assert_eq!(
            deployment.validate().is_ok(),
            size == 0 || size >= 134_217_728,
            "{size}"
        );
    }
}

#[test]
fn load_accepts_yaml_and_rejects_json_deployment_files() {
    let root = tempfile::tempdir().unwrap();
    let yaml_path = root.path().join("deployment.yaml");
    std::fs::write(&yaml_path, MINIMAL_YAML).unwrap();
    let deployment = Deployment::load(&yaml_path).unwrap();
    assert_eq!(deployment.namespace, "test");
    assert_eq!(deployment.services.len(), 1);

    let json_path = root.path().join("deployment.json");
    std::fs::write(&json_path, r#"{"schema_version":1}"#).unwrap();
    let error = match Deployment::load(&json_path) {
        Ok(_) => panic!("JSON deployment input must be rejected"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains(".yaml or .yml"));
}

#[test]
fn tracing_policy_renders_http_endpoint_for_services_and_executor() {
    let root = tempfile::tempdir().unwrap();
    let package = root.path().join("package");
    let state = root.path().join("state");
    let output = root.path().join("out");
    let yaml = format!(
        r#"
schema_version: 1
package_dir: {package}
state_dir: {state}
redis_url: redis://127.0.0.1:6379/
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
tracing:
  endpoints: ["10.0.0.1:4318", "10.0.0.2:4318"]
services:
  - id: coordinator
    role: coordinator
    config: {{}}
  - id: adxlet
    role: adxlet
    config:
      node_id: node-1
      proxy_socket: /run/adx/test/route.sock
    env:
      ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR: /run/adx/test
      ADX_ENV: staging
"#,
        package = package.display(),
        state = state.display(),
    );
    let path = root.path().join("deployment.yaml");
    std::fs::write(&path, yaml).unwrap();
    let deployment = Deployment::load(&path).unwrap();
    let processes = deployment.render(&output).unwrap();

    for role in [Role::Coordinator, Role::Adxlet] {
        let process = processes
            .iter()
            .find(|process| process.role == role)
            .unwrap();
        assert_eq!(
            process.env.get("ADX_TRACE_ENABLED").map(String::as_str),
            Some("true")
        );
        assert!(!process.env.contains_key("ADX_TRACE_SAMPLE_RATIO"));
        assert_eq!(
            process
                .env
                .get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
                .map(String::as_str),
            Some("http://10.0.0.1:4318/v1/traces")
        );
    }

    let executor: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output.join("adxlet.json")).unwrap()).unwrap();
    let execd_env = executor["execd_env"].as_object().unwrap();
    assert_eq!(execd_env["ADX_TRACE_ENABLED"], "true");
    assert!(!execd_env.contains_key("ADX_TRACE_SAMPLE_RATIO"));
    assert_eq!(
        execd_env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
        "http://10.0.0.1:4318/v1/traces"
    );
    assert_eq!(execd_env["ADX_NODE_ID"], "node-1");
    assert_eq!(execd_env["ADX_ENV"], "staging");
}

#[test]
fn tracing_without_endpoints_renders_no_trace_environment() {
    let root = tempfile::tempdir().unwrap();
    let yaml = MINIMAL_YAML.replace("services:", "tracing:\n  endpoints: []\nservices:");
    let path = root.path().join("deployment.yaml");
    std::fs::write(&path, yaml).unwrap();
    let deployment = Deployment::load(&path).unwrap();
    let processes = deployment.render(&root.path().join("out")).unwrap();
    let coordinator = processes
        .iter()
        .find(|process| process.role == Role::Coordinator)
        .unwrap();
    assert!(!coordinator.env.contains_key("ADX_TRACE_ENABLED"));
    assert!(!coordinator
        .env
        .contains_key("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"));
}

#[test]
fn tracing_rejects_unsupported_schemes_bad_ports_and_paths() {
    let root = tempfile::tempdir().unwrap();
    for (tracing, expected) in [
        (
            "tracing:\n  endpoints: [\"https://collector:4318\"]\n",
            "https://",
        ),
        ("tracing:\n  endpoints: [\"collector:0\"]\n", "1..65535"),
        (
            "tracing:\n  endpoints: [\"collector:4318/other\"]\n",
            "path must be",
        ),
    ] {
        let yaml = MINIMAL_YAML.replace("services:", &format!("{tracing}services:"));
        let path = root.path().join("invalid-tracing.yaml");
        std::fs::write(&path, yaml).unwrap();
        let error = match Deployment::load(&path) {
            Ok(_) => panic!("tracing configuration must be rejected: {tracing}"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains(expected),
            "expected {expected:?} in {error:?}"
        );
    }
}

#[test]
fn load_expands_environment_in_string_values_after_yaml_parsing() {
    let root = tempfile::tempdir().unwrap();
    let yaml_path = root.path().join("deployment.yaml");
    let yaml = MINIMAL_YAML
        .replace(
            "namespace: test",
            "namespace: ${ADX_TEST_DEPLOYMENT_NAMESPACE}",
        )
        .replace(
            "redis_url: redis://127.0.0.1:6379/",
            "redis_url: ${ADX_TEST_REDIS_URL:-redis://127.0.0.1:6380/}",
        );
    std::fs::write(&yaml_path, yaml).unwrap();
    // SAFETY: this test owns a uniquely named variable and no other test mutates it.
    unsafe { std::env::set_var("ADX_TEST_DEPLOYMENT_NAMESPACE", "environment-test") };

    let deployment = Deployment::load(&yaml_path).unwrap();

    assert_eq!(deployment.namespace, "environment-test");
    assert_eq!(deployment.redis_url, "redis://127.0.0.1:6380/");
    // SAFETY: this test removes the same uniquely named variable before returning.
    unsafe { std::env::remove_var("ADX_TEST_DEPLOYMENT_NAMESPACE") };
}

#[test]
fn load_rejects_missing_or_malformed_environment_references() {
    let root = tempfile::tempdir().unwrap();
    for (name, namespace, expected) in [
        (
            "missing.yaml",
            "${ADX_TEST_DEPLOYMENT_UNSET}",
            "ADX_TEST_DEPLOYMENT_UNSET",
        ),
        (
            "malformed.yaml",
            "${INVALID-NAME}",
            "invalid environment variable",
        ),
    ] {
        let path = root.path().join(name);
        std::fs::write(
            &path,
            MINIMAL_YAML.replace("namespace: test", &format!("namespace: {namespace}")),
        )
        .unwrap();
        let error = match Deployment::load(&path) {
            Ok(_) => panic!("invalid environment reference must fail"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "unexpected error: {error}");
    }
}

#[test]
fn profile_configuration_recursively_overrides_a_typed_default() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    std::fs::write(
        &path,
        r#"
schema_version: 1
profile: node
state_dir: /run/adx/custom-node
redis_url: redis://redis.example:6379/
namespace: profile-test
logging:
  max_files: 9
service_overrides:
  adxlet:
    config:
      node_id: custom-node
      listen: 10.0.0.10:19001
      tls:
        certificate: /etc/adx/tls/custom-node.pem
    env:
      ADX_DATA_PLANE_RELAY_BIND: 192.0.2.10:19002
      EXECD_HTTP_TOKEN: 'token-$${literal}-$$$$'
"#,
    )
    .unwrap();

    let deployment = Deployment::load(&path).unwrap();

    assert_eq!(
        deployment.state_dir,
        std::path::Path::new("/run/adx/custom-node")
    );
    assert_eq!(deployment.namespace, "profile-test");
    assert_eq!(deployment.logging.max_files, 9);
    assert_eq!(deployment.logging.max_file_bytes, 104_857_600);
    assert_eq!(deployment.services.len(), 1);
    let node = deployment
        .services
        .iter()
        .find(|service| service.role == Role::Adxlet)
        .unwrap();
    assert_eq!(node.role, Role::Adxlet);
    assert_eq!(node.config["node_id"], "custom-node");
    assert_eq!(node.config["listen"], "10.0.0.10:19001");
    assert_eq!(node.config["tls"]["ca"], "/opt/adx/config/tls/ca.pem");
    assert_eq!(
        node.config["tls"]["certificate"],
        "/etc/adx/tls/custom-node.pem"
    );
    assert_eq!(node.env["ADX_DATA_PLANE_RELAY_BIND"], "192.0.2.10:19002");
    assert!(node
        .env
        .contains_key("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR"));

    let effective_path = root.path().join("effective.yaml");
    std::fs::write(&effective_path, deployment.effective_yaml().unwrap()).unwrap();
    let reloaded = Deployment::load(&effective_path).unwrap();
    assert_eq!(reloaded.services.len(), deployment.services.len());
    assert_eq!(
        (reloaded.namespace, &reloaded.services[0].env),
        (deployment.namespace, &deployment.services[0].env)
    );
}

#[test]
fn full_configuration_rejects_profile_only_fields_but_accepts_hints() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("full.yaml");
    std::fs::write(
        &path,
        format!("{MINIMAL_YAML}future_hint: ${{ADX_TEST_DEPLOYMENT_UNSET}}\n"),
    )
    .unwrap();
    let config = Deployment::load(&path).unwrap();
    assert!(serde_json::to_value(config)
        .unwrap()
        .get("future_hint")
        .is_none());
    for (key, value) in [
        ("internal_security", "network"),
        ("ingress_http_listen", "127.0.0.1:8080"),
        ("unauthenticated_tenant", "tenant"),
        ("service_overrides", "{}"),
    ] {
        std::fs::write(&path, format!("{MINIMAL_YAML}{key}: {value}\n")).unwrap();
        let error = Deployment::load(&path).err().unwrap();
        assert!(error.to_string().contains(key), "{error}");
    }
}

#[test]
fn profile_configuration_rejects_unknown_roles_and_full_service_lists() {
    let root = tempfile::tempdir().unwrap();
    for (name, body, expected) in [
        (
            "unknown-role.yaml",
            r#"
schema_version: 1
profile: coordinator
service_overrides:
  redis:
    config: {}
"#,
            "profile does not contain role: redis",
        ),
        (
            "mixed-mode.yaml",
            r#"
schema_version: 1
profile: coordinator
services: []
"#,
            "profile and services are mutually exclusive",
        ),
    ] {
        let path = root.path().join(name);
        std::fs::write(&path, body).unwrap();
        let error = match Deployment::load(&path) {
            Ok(_) => panic!("invalid profile configuration must fail"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "unexpected error: {error}");
    }
}

#[test]
fn worker_profile_requires_an_explicit_cluster_node_id() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("node.yaml");
    std::fs::write(&path, "schema_version: 1\nprofile: node\n").unwrap();

    let error = match Deployment::load(&path) {
        Ok(_) => panic!("worker profile without node identity must fail"),
        Err(error) => error.to_string(),
    };

    assert!(error.contains("node profile requires config.node_id"));
}

fn with_package(mut deployment: Deployment, root: &std::path::Path) -> Deployment {
    deployment.package_dir = root.to_owned();
    std::fs::write(
        root.join("manifest.json"),
        json!({"files":{
            "runtime/adx-execd":"b".repeat(64), "runtime/adx-runtime-rootfs.img":"c".repeat(64),
            "runtime/adx-bootstrap.img":"d".repeat(64)
        }})
        .to_string(),
    )
    .unwrap();
    deployment
}

#[test]
fn api_profiles_render_wildcard_host_paths_and_preserve_explicit_overrides() {
    let root = tempfile::tempdir().unwrap();
    for profile in ["standalone", "standalone-external-redis", "ingress-api"] {
        for (case, fields, expected) in [
            ("default", "", json!(["*"])),
            ("deny", "service_overrides:\n  apiserver:\n    config:\n      allowed_host_paths: []\n", json!([])),
            ("restricted", "service_overrides:\n  apiserver:\n    config:\n      allowed_host_paths: ['/mnt/workspaces']\n", json!(["/mnt/workspaces"])),
        ] {
            let path = root.path().join(format!("{profile}-{case}.yaml"));
            std::fs::write(&path, format!("schema_version: 1\nprofile: {profile}\n{fields}")).unwrap();
            let deployment = with_package(Deployment::load(&path).unwrap(),root.path());
            let output = root.path().join(format!("{profile}-{case}"));
            deployment.render(&output).unwrap();
            let api: serde_json::Value = serde_json::from_slice(
                &std::fs::read(output.join("apiserver.json")).unwrap(),
            ).unwrap();
            assert_eq!(api["allowed_host_paths"], expected, "{profile}/{case}");
        }
    }
}

#[test]
fn ingress_api_only_renders_workspace_switch_when_explicitly_set() {
    for enabled in [None, Some(false), Some(true)] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("deployment.yaml");
        let mut yaml = String::from("schema_version: 1\nprofile: ingress-api\n");
        if let Some(enabled) = enabled {
            yaml.push_str(&format!(
                "service_overrides:\n  apiserver:\n    config:\n      workspace_affinity:\n        enabled: {enabled}\n"
            ));
        }
        std::fs::write(&path, yaml).unwrap();
        let output = root.path().join("rendered");
        with_package(Deployment::load(&path).unwrap(), root.path())
            .render(&output)
            .unwrap();
        let bytes = std::fs::read(output.join("apiserver.json")).unwrap();
        let api: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let affinity = &api["workspace_affinity"];
        assert_eq!(affinity["root"], "/home/agentos/users");
        let expected = enabled.map(serde_json::Value::Bool);
        assert_eq!(affinity.get("enabled"), expected.as_ref());
    }
}

fn host_of(address: &str) -> &str {
    let address = address
        .trim_start_matches("https://")
        .trim_start_matches("http://");
    let address = address.split('/').next().unwrap_or(address);
    address
        .rsplit_once(':')
        .map(|(host, _port)| host)
        .unwrap_or(address)
}

#[test]
fn standalone_profiles_bind_exactly_what_they_advertise() {
    let root = tempfile::tempdir().unwrap();
    for profile in ["standalone", "standalone-external-redis"] {
        let path = root.path().join(format!("{profile}.yaml"));
        std::fs::write(
            &path,
            format!(
                "schema_version: 1
profile: {profile}
"
            ),
        )
        .unwrap();
        let deployment = Deployment::load(&path).unwrap();

        let coordinator = deployment
            .services
            .iter()
            .find(|service| service.role == Role::Coordinator)
            .unwrap();
        let listen = coordinator.config["listen"].as_str().unwrap();
        let advertised = coordinator.config["advertised_address"].as_str().unwrap();
        assert_eq!(host_of(listen), host_of(advertised), "{profile}");
        assert_eq!(host_of(listen), "127.0.0.1", "{profile}");

        let node = deployment
            .services
            .iter()
            .find(|service| service.role == Role::Adxlet)
            .unwrap();
        let listen = node.config["listen"].as_str().unwrap();
        let advertised = node.config["advertised_address"].as_str().unwrap();
        assert_eq!(host_of(listen), host_of(advertised), "{profile}");
        assert_eq!(host_of(listen), "127.0.0.1", "{profile}");
        assert_eq!(
            host_of(node.config["proxy_address"].as_str().unwrap()),
            "127.0.0.1",
            "{profile}"
        );
        let relay_bind = node.env.get("ADX_DATA_PLANE_RELAY_BIND").unwrap();
        let relay_advertise = node
            .env
            .get("ADX_DATA_PLANE_RELAY_ADVERTISE_ADDRESS")
            .unwrap();
        assert_eq!(host_of(relay_bind), host_of(relay_advertise), "{profile}");
        assert_eq!(host_of(relay_bind), "127.0.0.1", "{profile}");
        let ingress = deployment
            .services
            .iter()
            .find(|service| service.role == Role::Ingress)
            .unwrap();
        assert_eq!(
            ingress.env["ADX_DATA_PLANE_INGRESS_TLS_BIND"], "0.0.0.0:8443",
            "{profile}"
        );
        assert_eq!(
            ingress.env["ADX_DATA_PLANE_INGRESS_NODE_TLS_SERVER_NAME"], "auto",
            "{profile}"
        );
    }
}

#[test]
fn profile_accepts_documented_redis_tls_certificate_fields() {
    let root = tempfile::tempdir().unwrap();
    let ca = root.path().join("ca.pem");
    let cert = root.path().join("client.pem");
    let key = root.path().join("client.key");
    std::fs::write(&ca, b"test-ca").unwrap();
    std::fs::write(&cert, b"test-cert").unwrap();
    std::fs::write(&key, b"test-key").unwrap();
    let path = root.path().join("profile.yaml");
    let yaml = format!(
        "schema_version: 1
profile: coordinator
redis_url: rediss://127.0.0.1:6379/
redis_tls_ca: \"{}\"
redis_tls_cert: \"{}\"
redis_tls_key: \"{}\"
",
        ca.display().to_string().replace('\\', "/"),
        cert.display().to_string().replace('\\', "/"),
        key.display().to_string().replace('\\', "/"),
    );
    std::fs::write(&path, yaml).unwrap();

    let deployment = Deployment::load(&path).unwrap();
    assert_eq!(deployment.redis_tls_ca.as_deref(), Some(ca.as_path()));
    assert_eq!(deployment.redis_tls_cert.as_deref(), Some(cert.as_path()));
    assert_eq!(deployment.redis_tls_key.as_deref(), Some(key.as_path()));
    deployment.validate_redis_tls_material().unwrap();

    let processes = deployment.render(&root.path().join("rendered")).unwrap();
    assert!(processes.iter().all(|process| {
        process.env.get("ADX_REDIS_TLS_CA") == Some(&ca.display().to_string())
            && process.env.get("ADX_REDIS_TLS_CERT") == Some(&cert.display().to_string())
            && process.env.get("ADX_REDIS_TLS_KEY") == Some(&key.display().to_string())
    }));
}

#[test]
fn every_minimal_profile_resolves_to_its_expected_roles() {
    let root = tempfile::tempdir().unwrap();
    for (profile, extra, roles) in [
        (
            "standalone",
            "",
            vec![
                Role::Redis,
                Role::Coordinator,
                Role::Adxlet,
                Role::ApiServer,
                Role::Ingress,
            ],
        ),
        (
            "standalone-external-redis",
            "",
            vec![
                Role::Coordinator,
                Role::Adxlet,
                Role::ApiServer,
                Role::Ingress,
            ],
        ),
        ("coordinator", "", vec![Role::Coordinator]),
        (
            "node",
            "service_overrides:\n  adxlet:\n    config:\n      node_id: worker-a\n",
            vec![Role::Adxlet],
        ),
        ("ingress-api", "", vec![Role::ApiServer, Role::Ingress]),
    ] {
        let path = root.path().join(format!("{profile}.yaml"));
        std::fs::write(
            &path,
            format!("schema_version: 1\nprofile: {profile}\n{extra}"),
        )
        .unwrap();
        let deployment = Deployment::load(&path).unwrap();
        assert_eq!(
            deployment
                .services
                .iter()
                .map(|service| service.role)
                .collect::<Vec<_>>(),
            roles
        );
    }
}

#[test]
fn afs_roles_are_explicit_and_render_from_existing_toml_files() {
    let root = tempfile::tempdir().unwrap();
    let package = root.path().join("package");
    let state = root.path().join("state");
    let rendered = root.path().join("rendered");
    let meta_config = root.path().join("meta.toml");
    let node_config = root.path().join("node.toml");
    std::fs::write(&meta_config, "id = 'meta'\n").unwrap();
    std::fs::write(&node_config, "id = 'node-a'\n").unwrap();
    let deployment: Deployment = serde_json::from_value(json!({
        "schema_version": 1,
        "with_afs": true,
        "package_dir": package,
        "state_dir": state,
        "redis_url": "redis://localhost:6379/",
        "namespace": "test",
        "restart_delay_ms": 20,
        "stop_timeout_seconds": 3,
        "services": [
            {"id": "meta", "role": "afs-meta", "config": {"config_file": meta_config, "health_url": "http://127.0.0.1:7401/health"}},
            {"id": "node", "role": "afs-node", "config": {"config_file": node_config, "health_url": "http://127.0.0.1:7501/health"}}
        ],
    }))
    .unwrap();

    let mut extended = serde_json::to_value(&deployment).unwrap();
    for service in extended["services"].as_array_mut().unwrap() {
        service["config"]["future_hint"] = json!("${ADX_TEST_DEPLOYMENT_UNSET}");
    }
    let path = root.path().join("deployment.yaml");
    std::fs::write(&path, extended.to_string()).unwrap();
    let loaded = Deployment::load(&path).unwrap();
    assert_eq!(
        loaded.effective_yaml().unwrap(),
        deployment.effective_yaml().unwrap()
    );
    let processes = deployment.render(&rendered).unwrap();

    assert_eq!(
        processes
            .iter()
            .map(|process| process.role)
            .collect::<Vec<_>>(),
        vec![Role::AfsMeta, Role::AfsNode]
    );
    assert_eq!(processes[0].binary, package.join("bin/afs-meta"));
    assert_eq!(
        processes[0].args,
        vec!["--config".to_owned(), meta_config.display().to_string()]
    );
    assert_eq!(
        processes[1].health_url.as_deref(),
        Some("http://127.0.0.1:7501/health")
    );
    assert!(!rendered.join("meta.json").exists());
    assert!(!rendered.join("node.json").exists());
}

#[test]
fn afs_roles_require_explicit_afs_enablement() {
    let root = tempfile::tempdir().unwrap();
    let deployment: Deployment = serde_json::from_value(json!({
        "schema_version": 1,
        "package_dir": root.path().join("package"),
        "state_dir": root.path().join("state"),
        "redis_url": "redis://localhost:6379/",
        "namespace": "test",
        "restart_delay_ms": 20,
        "stop_timeout_seconds": 3,
        "services": [{"id": "meta", "role": "afs-meta", "config": {"config_file": root.path().join("meta.toml")}}],
    }))
    .unwrap();

    let error = deployment.validate().unwrap_err().to_string();

    assert!(
        error.contains("with_afs: true"),
        "unexpected error: {error}"
    );
}

#[test]
fn legacy_with_dfs_never_enables_afs() {
    let root = tempfile::tempdir().unwrap();
    for yaml in [
        MINIMAL_YAML.to_string(),
        "schema_version: 1\nprofile: standalone\n".into(),
    ] {
        let path = root.path().join("deployment.yaml");
        std::fs::write(&path, format!("{yaml}\nwith_dfs: true\n")).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        assert!(!deployment.with_afs);
        assert!(serde_json::to_value(deployment)
            .unwrap()
            .get("with_dfs")
            .is_none());
    }
}

#[test]
fn afs_roles_reject_implicit_or_unsafe_configuration() {
    let root = tempfile::tempdir().unwrap();
    for (config, expected) in [
        (
            json!({"config_file":"relative.toml"}),
            "AFS config_file must be absolute",
        ),
        (
            json!({"config_file":root.path().join("meta.toml"),"health_url":"https://127.0.0.1/health"}),
            "AFS health_url",
        ),
    ] {
        let deployment: Deployment = serde_json::from_value(json!({
            "schema_version": 1,
            "with_afs": true,
            "package_dir": root.path().join("package"),
            "state_dir": root.path().join("state"),
            "redis_url": "redis://localhost:6379/",
            "namespace": "test",
                "restart_delay_ms": 20,
            "stop_timeout_seconds": 3,
            "services": [{"id": "meta", "role": "afs-meta", "config": config}],
        }))
        .unwrap();
        let error = deployment.validate().unwrap_err().to_string();
        assert!(error.contains(expected), "unexpected error: {error}");
    }
}

#[test]
fn ingress_api_profile_embeds_ingress_in_apiserver_by_default() {
    let root = tempfile::tempdir().unwrap();
    let source = include_str!("../../../build/config/examples/deployment-ingress-api.yaml");
    // The example file is the explicit test input for this address.
    assert!(source.contains("ADX_DATA_PLANE_INGRESS_TLS_BIND: 0.0.0.0:8443"));
    let mut deployment: Deployment = serde_saphyr::from_str(source).unwrap();
    deployment = with_package(deployment, root.path());
    deployment.state_dir = root.path().join("state");

    let output = root.path().join("embedded-ingress");
    let processes = deployment.render(&output).unwrap();
    assert_eq!(processes.len(), 1);
    let api = &processes[0];
    assert_eq!(api.role, Role::ApiServer);
    assert_eq!(api.binary.file_name().unwrap(), "adx-apiserver");
    assert_eq!(
        api.env
            .get("ADX_DATA_PLANE_INGRESS_TLS_BIND")
            .map(String::as_str),
        Some("0.0.0.0:8443")
    );
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output.join("apiserver.json")).unwrap()).unwrap();
    assert_eq!(config["ingress_mode"], "embedded");
    assert_eq!(config["ingress_control"]["namespace"], "adx");
    assert_eq!(
        config["ingress_control"]["tls"]["certificate"],
        "/opt/adx/config/tls/ingress.pem"
    );
    assert!(!output.join("ingress.json").exists());
}

#[test]
fn embedded_ingress_accepts_identical_shared_environment_and_rejects_conflicts() {
    let source = include_str!("../../../build/config/examples/deployment-ingress-api.yaml");
    // The example file is the explicit test input for this address.
    assert!(source.contains("ADX_DATA_PLANE_INGRESS_TLS_BIND: 0.0.0.0:8443"));
    let mut deployment: Deployment = serde_saphyr::from_str(source).unwrap();
    let api = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::ApiServer)
        .unwrap();
    api.env.insert("RUST_LOG".into(), "info".into());
    let ingress = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Ingress)
        .unwrap();
    ingress.env.insert("RUST_LOG".into(), "info".into());

    deployment.validate().unwrap();

    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Ingress)
        .unwrap()
        .env
        .insert("RUST_LOG".into(), "debug".into());
    let error = deployment.validate().unwrap_err().to_string();
    assert!(error.contains("conflict"), "unexpected error: {error}");
}

#[test]
fn ingress_api_profile_can_render_explicit_standalone_ingress() {
    let root = tempfile::tempdir().unwrap();
    let source = include_str!("../../../build/config/examples/deployment-ingress-api.yaml");
    // The example file is the explicit test input for this address.
    assert!(source.contains("ADX_DATA_PLANE_INGRESS_TLS_BIND: 0.0.0.0:8443"));
    let mut deployment: Deployment = serde_saphyr::from_str(source).unwrap();
    deployment = with_package(deployment, root.path());
    deployment.state_dir = root.path().join("state");
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::ApiServer)
        .unwrap()
        .config["ingress_mode"] = json!("standalone");

    let processes = deployment
        .render(&root.path().join("standalone-ingress"))
        .unwrap();
    assert_eq!(processes.len(), 2);
    assert!(processes
        .iter()
        .any(|process| process.binary.file_name().unwrap() == "adx-apiserver"));
    assert!(processes
        .iter()
        .any(|process| process.binary.file_name().unwrap() == "adx-ingress"));
}
#[test]
fn roles_order_common_discovery_and_private_configuration() {
    let root = tempfile::tempdir().unwrap();
    let deployment = test_deployment(root.path());
    let output_directory = root.path().join("generated");
    let processes = deployment.render(&output_directory).unwrap();
    assert_eq!(
        processes.first().map(|process| process.role),
        Some(Role::Coordinator)
    );
    let node: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output_directory.join("node.json")).unwrap())
            .unwrap();
    assert_eq!(node["discovery"]["namespace"], "test");
    assert_eq!(
        node["admin_socket"],
        root.path().join("node-admin.sock").to_str().unwrap()
    );
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(output_directory.join("node.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert!(deployment.render(&output_directory).is_err());
}
#[test]
fn invalid_or_duplicate_ids_and_unknown_roles_fail() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let node_id = deployment
        .services
        .iter()
        .find(|service| service.role == Role::Adxlet)
        .unwrap()
        .id
        .clone();
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Coordinator)
        .unwrap()
        .id
        .clone_from(&node_id);
    assert!(deployment.validate().is_err());
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Coordinator)
        .unwrap()
        .id = "../escape".into();
    assert!(deployment.validate().is_err());
    assert!(serde_json::from_value::<Role>(json!("sandboxd")).is_err());
}

#[test]
fn malformed_discovery_and_unbounded_timeouts_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap()
        .config["discovery"] = json!("invalid");
    assert!(deployment.validate().is_err());
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap()
        .config["discovery"] = json!({});
    deployment.stop_timeout_seconds = u64::MAX;
    assert!(deployment.validate().is_err());
}

#[test]
fn redis_aof_is_generated_from_the_shared_deployment() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    deployment.services=vec![serde_json::from_value(json!({"id":"redis","role":"redis","config":{"bind":"127.0.0.1","port":6379,"data_dir":root.path().join("data"),"appendfsync":"everysec"}})).unwrap()];
    let output_directory = root.path().join("generated");
    let processes = deployment.render(&output_directory).unwrap();
    let redis_config_path = processes
        .first()
        .and_then(|process| process.args.first())
        .unwrap();
    let text = std::fs::read_to_string(redis_config_path).unwrap();
    assert!(text.contains("appendonly yes\nappendfsync everysec"));
    deployment.services.first_mut().unwrap().config["appendfsync"] = json!("invalid");
    assert!(deployment.validate().is_err());
}

#[test]
fn remote_redis_requires_private_password_configuration() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    deployment.services = vec![serde_json::from_value(json!({"id":"redis","role":"redis","config":{"bind":"0.0.0.0","port":6379,"data_dir":root.path().join("data"),"appendfsync":"always"}})).unwrap()];
    assert!(deployment.validate().is_err());
    let password = root.path().join("redis-password");
    std::fs::write(&password, "01234567890123456789012345678901\"\\\n").unwrap();
    deployment.services.first_mut().unwrap().config["password_file"] = json!(password);
    let processes = deployment.render(&root.path().join("generated")).unwrap();
    let redis_config_path = processes
        .first()
        .and_then(|process| process.args.first())
        .unwrap();
    let text = std::fs::read_to_string(redis_config_path).unwrap();
    assert!(text.contains("protected-mode yes"));
    assert!(text.starts_with("requirepass \""));
    assert_eq!(text.lines().count(), 8);
    std::fs::write(password, "invalid\nrequirepass injected").unwrap();
    assert!(deployment.render(&root.path().join("bad")).is_err());
}

#[test]
fn embedded_proxy_has_one_socket_owner_and_matches_control_path() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let proxy_directory = root.path().join("proxy");
    let node = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap();
    node.config["proxy_socket"] = json!(proxy_directory.join("route.sock"));
    node.env.insert(
        "ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR".into(),
        proxy_directory.to_string_lossy().into_owned(),
    );
    deployment.validate().unwrap();
    deployment.services.push(serde_json::from_value(json!({"id":"proxy","role":"relay","config":{},"env":{"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":proxy_directory}})).unwrap());
    assert!(
        deployment.validate().is_err(),
        "two services cannot own the same binding socket"
    );
    deployment.services.pop();
    let node = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap();
    node.config["proxy_socket"] = json!(root.path().join("different.sock"));
    assert!(
        deployment.validate().is_err(),
        "embedded proxy must serve the configured binding path"
    );
    deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap()
        .config["proxy_mode"] = json!("invalid");
    assert!(deployment.validate().is_err());
}

#[test]
fn standalone_proxy_is_an_explicit_two_process_deployment() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let node = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::Adxlet)
        .unwrap();
    node.config["proxy_mode"] = json!("standalone");
    node.env.clear();
    deployment.services.push(
        serde_json::from_value(json!({
            "id": "relay",
            "role": "relay",
            "env": {"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR": root.path()}
        }))
        .unwrap(),
    );

    deployment.validate().unwrap();
    let processes = deployment.render(&root.path().join("standalone")).unwrap();
    assert!(processes.iter().any(|process| process.role == Role::Relay));
    assert!(processes.iter().any(|process| process.role == Role::Adxlet));
}

#[test]
fn default_embedded_mode_rejects_a_second_proxy_process() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let other = root.path().join("other-proxy");
    deployment.services.push(
        serde_json::from_value(json!({
            "id": "relay",
            "role": "relay",
            "env": {"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR": other}
        }))
        .unwrap(),
    );

    let error = deployment.validate().unwrap_err().to_string();
    assert!(error.contains("embedded Relay cannot be combined"));
}

#[test]
fn environment_api_discovery_defaults_and_overrides_are_usable() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment: Deployment = serde_saphyr::from_str(include_str!(
        "../../../build/config/examples/deployment.yaml"
    ))
    .unwrap();
    deployment.state_dir = root.path().to_owned();
    deployment = with_package(deployment, root.path());
    deployment.render(&root.path().join("defaults")).unwrap();
    let generated: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.path().join("defaults/apiserver.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(generated["discovery"]["poll_seconds"], 5);
    let apiserver = deployment
        .services
        .iter_mut()
        .find(|service| service.role == Role::ApiServer)
        .unwrap();
    apiserver.config["discovery"] = json!({"poll_seconds": 2});
    deployment.render(&root.path().join("override")).unwrap();
    let generated: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.path().join("override/apiserver.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(generated["discovery"]["poll_seconds"], 2);
    for invalid in [json!(0), json!(-1), json!("5"), json!(null), json!(86401)] {
        deployment
            .services
            .iter_mut()
            .find(|service| service.role == Role::ApiServer)
            .unwrap()
            .config["discovery"]["poll_seconds"] = invalid;
        assert!(deployment.validate().is_err());
    }
}

#[test]
fn metrics_endpoints_are_preserved_by_deployment_rendering() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    for (role, address) in [
        (Role::Adxlet, "127.0.0.1:19091"),
        (Role::Coordinator, "127.0.0.1:19090"),
    ] {
        let service = deployment
            .services
            .iter_mut()
            .find(|service| service.role == role)
            .unwrap();
        service.config["metrics_listen"] = json!(address);
        if role == Role::Coordinator {
            service.config["metrics"] = json!({
                "export_environment_labels": true,
                "environment_labels_max_bytes": 320,
            });
        }
    }
    let output_directory = root.path().join("metrics-config");
    deployment.render(&output_directory).unwrap();
    for (id, port) in [("node", 19091), ("coordinator", 19090)] {
        let config: serde_json::Value = serde_json::from_slice(
            &std::fs::read(output_directory.join(format!("{id}.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(config["metrics_listen"], format!("127.0.0.1:{port}"));
        if id == "coordinator" {
            assert_eq!(config["metrics"]["export_environment_labels"], true);
            assert_eq!(config["metrics"]["environment_labels_max_bytes"], 320);
        } else {
            assert!(config.get("metrics").is_none());
        }
    }
}

#[test]
fn unified_deployment_renders_control_and_data_plane_services() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let proxy_directory = root.path().join("relay");
    deployment.services = serde_json::from_value(json!([
        {"id":"coordinator","role":"coordinator"},
        {"id":"api","role":"apiserver"},
        {"id":"ingress","role":"ingress"},
        {
            "id":"proxy",
            "role":"relay",
            "env": {
                "ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR": proxy_directory
            }
        },
        {
            "id":"node",
            "role":"adxlet",
            "config":{"proxy_mode":"standalone"}
        }
    ]))
    .unwrap();

    let rendered = deployment
        .render(&root.path().join("generated-unified-deployment"))
        .unwrap();
    let binaries = rendered
        .iter()
        .map(|process| {
            (
                process.id.as_str(),
                process
                    .binary
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();

    let expected = std::collections::BTreeMap::from([
        ("api", "adx-apiserver".to_owned()),
        ("coordinator", "adx-coordinator".to_owned()),
        ("node", "adxlet".to_owned()),
        ("proxy", "adx-relay".to_owned()),
    ]);
    assert_eq!(binaries, expected);
}

#[test]
fn deployment_accepts_bounded_log_rotation_policy() {
    let deployment: Deployment = serde_json::from_value(json!({"schema_version":1,"package_dir":"/tmp/package","state_dir":"/tmp/state","redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":20,"stop_timeout_seconds":3,"services":[{"id":"coordinator","role":"coordinator","config":{}}],"logging":{"enabled":true,"max_file_bytes":1024,"rotate_seconds":60,"compress":true,"max_files":4,"max_age_seconds":3600,"max_total_bytes":8192}})).unwrap();
    deployment.validate().unwrap();
}

#[test]
fn shipped_role_deployment_examples_are_valid() {
    let examples = [
        include_str!("../../../build/config/examples/deployment.yaml"),
        include_str!("../../../build/config/examples/deployment-standalone-managed-redis.yaml"),
        include_str!("../../../build/config/examples/deployment-coordinator.yaml"),
        include_str!("../../../build/config/examples/deployment-node.yaml"),
        include_str!("../../../build/config/examples/deployment-ingress-api.yaml"),
        include_str!("../../../build/config/examples/afs/deployment-ownerfs-local.yaml"),
    ];

    for example in examples {
        let deployment: Deployment = serde_saphyr::from_str(example).unwrap();
        deployment.validate().unwrap();
    }
}

#[test]
fn legacy_packaged_bootstrap_upgrades_only_with_split_layout() {
    use adx_core::runtime_profile::{EXECD_ENTRY, INIT_ENTRY};
    let root = tempfile::tempdir().unwrap();
    let package = root.path().join("current");
    let image = package.join("runtime/adx-runtime-rootfs.img");
    let path = root.path().join("deployment.yaml");
    let mut config = json!({
        "schema_version":1, "profile":"node", "package_dir":package,
        "runtime_profile":{
            "rootfs":{"type":"local","runtime_class":"runsc","path":image},
            "bootstrap":{"type":"erofs","root":image,"target":"/__adx","entrypoint":[EXECD_ENTRY]}
        },
        "service_overrides":{"adxlet":{"config":{"node_id":"test","jiuwenbox":{
            "bootstrap":{"image":image,"target":"/__adx","command":[EXECD_ENTRY],"sha256":"a".repeat(64)},
            "classes":{}
        }}}}
    });
    let load = |config: &serde_json::Value| {
        std::fs::write(&path, config.to_string()).unwrap();
        Deployment::load(&path).unwrap()
    };
    assert_eq!(
        load(&config).runtime_profile.unwrap().bootstrap.r#type,
        "erofs"
    );
    std::fs::create_dir_all(package.join("runtime")).unwrap();
    std::fs::write(
        package.join("runtime/adx-runtime-rootfs.json"),
        r#"{"layout":"split-v1"}"#,
    )
    .unwrap();
    for (class, entry) in [
        ("runc", EXECD_ENTRY),
        ("supervisor", EXECD_ENTRY),
        ("conch", EXECD_ENTRY),
        ("runsc", INIT_ENTRY),
    ] {
        let mut case = config.clone();
        case["runtime_profile"]["rootfs"]["runtime_class"] = json!(class);
        let deployment = load(&case);
        let boot = deployment.runtime_profile.unwrap().bootstrap;
        assert_eq!(boot.r#type, "bind", "{class}");
        assert_eq!(boot.entrypoint, [entry], "{class}");
        assert_eq!(
            boot.root,
            root.path().join("runtime/execd").to_str().unwrap()
        );
        let node = deployment
            .services
            .iter()
            .find(|s| s.role == Role::Adxlet)
            .unwrap();
        assert_eq!(node.config["jiuwenbox"], json!({"classes":{}}));
    }

    for class in ["kata", "firecracker", "firecracker-pvm"] {
        let mut case = config.clone();
        case["runtime_profile"]["rootfs"]["runtime_class"] = json!(class);
        let boot = load(&case).runtime_profile.unwrap().bootstrap;
        assert_eq!(boot.r#type, "erofs");
        assert_eq!(
            boot.root,
            root.path()
                .join("runtime/execd/bootstrap")
                .to_str()
                .unwrap()
        );
        assert_eq!(boot.entrypoint, [EXECD_ENTRY]);
    }

    config["runtime_profile"]["bootstrap"]["root"] = json!("/custom/bootstrap.img");
    assert_eq!(
        load(&config).runtime_profile.unwrap().bootstrap.r#type,
        "erofs"
    );
    config["runtime_profile"]["rootfs"]["path"] = json!("/custom/bootstrap.img");
    assert_eq!(
        load(&config).runtime_profile.unwrap().bootstrap.r#type,
        "erofs"
    );
}

#[test]
fn unknown_variables_do_not_change_resolved_profiles() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let load = |text: &str| {
        std::fs::write(&path, text).unwrap();
        Deployment::load(&path).unwrap().effective_yaml().unwrap()
    };
    for (base, extra) in [
        ("schema_version: 1\nprofile: standalone\nlogging: null\n", "future_hint: ${ADX_TEST_DEPLOYMENT_UNSET}"),
        ("schema_version: 1\nprofile: standalone\ntracing: null\n", "future_hint: ${ADX_TEST_DEPLOYMENT_UNSET}"),
        ("schema_version: 1\nprofile: ${ADX_REVIEW_PROFILE:-coordinator}\n", "future_hint: ${ADX_TEST_DEPLOYMENT_UNSET}"),
        ("schema_version: 1\nprofile: standalone\npackage_dir: /srv/adx/current\nruntime_profile:\n  rootfs:\n    readonly: true\n", "    future_hint: '${ADX_TEST_DEPLOYMENT_UNSET}'"),
    ] {
        assert_eq!(load(base), load(&format!("{base}{extra}")));
    }
    std::fs::write(&path, "schema_version: 1\nprofile: standalone\nfuture: ${ADX_FUTURE_HINT}\nnamespace: ${ADX_TEST_DEPLOYMENT_UNSET}").unwrap();
    let err = Deployment::load(&path).err().unwrap();
    assert!(
        err.to_string().contains("ADX_TEST_DEPLOYMENT_UNSET"),
        "{err}"
    );
}

#[test]
fn managed_redis_extensions_are_ignored_before_variable_errors_and_on_reload() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let load = |text: &str| {
        std::fs::write(&path, text).unwrap();
        Deployment::load(&path)
    };
    let profile = "schema_version: 1\nprofile: standalone\nservice_overrides:\n  redis:\n    config:\n      port: 6380\n";
    let effective = load(profile).unwrap().effective_yaml().unwrap();
    for extra in ["abc", "${ADX_TEST_DEPLOYMENT_UNSET}"] {
        let extended = format!("{profile}      future_hint: {extra}");
        let output = load(&extended).unwrap().effective_yaml().unwrap();
        assert_eq!(output, effective);
        assert_eq!(load(&output).unwrap().effective_yaml().unwrap(), effective);
        let mut full: serde_json::Value = serde_saphyr::from_str(&effective).unwrap();
        let redis = full["services"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|s| s["role"] == "redis")
            .unwrap();
        redis["config"]["future_hint"] = json!(extra);
        assert_eq!(
            load(&full.to_string()).unwrap().effective_yaml().unwrap(),
            effective
        );
    }
    assert!(load(&profile.replace("6380", "0")).is_err());
    let invalid = format!("{profile}      data_dir: /data/${{ADX_TEST_DEPLOYMENT_UNSET}}");
    assert!(load(&invalid)
        .err()
        .unwrap()
        .to_string()
        .contains("ADX_TEST_DEPLOYMENT_UNSET"));
}

#[test]
fn deployment_accepts_extensions_without_retaining_them() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("standalone.yaml");
    let config = format!("schema_version: 1\nprofile: standalone\npackage_dir: {}\nfuture: 42\ntracing: {{sample: '${{ADX_TEST_DEPLOYMENT_UNSET}}'}}\nruntime_profile:\n  rootfs: {{readonyl: true}}\n", root.path().display());
    std::fs::write(&path, config).unwrap();
    let deployment = Deployment::load(&path).unwrap();
    let output = serde_json::to_value(deployment).unwrap();
    assert!(output.get("future").is_none());
    assert!(output["tracing"].get("sample").is_none());
    assert!(output["runtime_profile"]["rootfs"]
        .get("readonyl")
        .is_none());
}

#[test]
fn legacy_root_only_profile_keeps_custom_runtime_image() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("runtime")).unwrap();
    std::fs::write(
        root.path().join("runtime/adx-runtime-rootfs.json"),
        r#"{"layout":"split-v1"}"#,
    )
    .unwrap();
    let path = root.path().join("standalone.yaml");
    let config = format!("schema_version: 1\nprofile: standalone\npackage_dir: {}\nruntime_profile:\n  rootfs: {{path: /custom/runtime.img}}\n  bootstrap: {{root: /custom/runtime.img}}\n", root.path().display());
    std::fs::write(&path, &config).unwrap();
    let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
    assert_eq!(runtime.rootfs.path, "/custom/runtime.img");
    assert_eq!(
        runtime.bootstrap.root,
        root.path().join("runtime/execd").to_str().unwrap()
    );
    std::fs::write(
        &path,
        config.replace("bootstrap: {root:", "bootstrap: {future: 1, root:"),
    )
    .unwrap();
    assert_eq!(
        Deployment::load(&path).unwrap().runtime_profile.unwrap(),
        runtime
    );
    // A multi-stage image copies bin/ and manifest.json but supplies its own RootFS.
    std::fs::remove_file(root.path().join("runtime/adx-runtime-rootfs.json")).unwrap();
    std::fs::create_dir_all(root.path().join("bin/runtime/init")).unwrap();
    std::fs::write(root.path().join("bin/runtime/init/adx-init"), "fixture").unwrap();
    let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
    assert_eq!(
        runtime.bootstrap.root,
        root.path().join("bin/runtime/execd").to_str().unwrap()
    );
    std::fs::write(
        &path,
        config.replace("bootstrap: {root:", "bootstrap: {type: bind, root:"),
    )
    .unwrap();
    assert!(Deployment::load(&path).is_err());
}

#[test]
fn bootstrap_defaults_follow_package_layout_and_preserve_overrides() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let full = MINIMAL_YAML.replace("/opt/adx", "/srv/adx");
    let profile = "schema_version: 1\nprofile: standalone\npackage_dir: /srv/adx/current\n";
    for base in [&full[..], profile] {
        let config = format!("{base}runtime_profile:\n  rootfs: {{type: local, runtime_class: runsc, path: /custom.img}}\n");
        std::fs::write(&path, config.replace("runsc", "supervisor")).unwrap();
        let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
        assert_eq!(
            runtime.bootstrap.entrypoint,
            [adx_core::runtime_profile::EXECD_ENTRY]
        );
        std::fs::write(&path, format!("{config}  bootstrap: {{root: relative}}")).unwrap();
        assert!(Deployment::load(&path).is_err());
        for (extra, expected) in [
            ("", "/srv/adx/runtime/execd"),
            ("  future_hint: ${ADX_TEST_DEPLOYMENT_UNSET}", "/srv/adx/runtime/execd"),
            ("  bootstrap: {type: bind, root: /custom/execd, target: /__adx, entrypoint: [/__adx_init/adx-init]}", "/custom/execd"),
        ] {
            std::fs::write(&path, format!("{config}{extra}")).unwrap();
            let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
            assert_eq!(runtime.bootstrap.root, expected);
            assert_eq!(runtime.rootfs.path, "/custom.img");
        }
    }
    std::fs::write(&path, profile).unwrap();
    let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
    assert_eq!(runtime.bootstrap.root, "/srv/adx/runtime/execd");
    assert_eq!(
        runtime.rootfs.path,
        "/srv/adx/current/runtime/adx-runtime-rootfs.img"
    );
}

#[test]
fn common_environment_is_rendered_to_node_and_api() {
    let root = tempfile::tempdir().unwrap();
    let environment = json!({"rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/adx/root.img","readonly":false},
       "bootstrap":{"type":"bind","root":root.path().join("runtime/execd").join("b".repeat(64)),"target":"/__adx","entrypoint":["/__adx_init/adx-init"]}});
    let mut deployment = test_deployment(root.path());
    deployment.runtime_profile = Some(serde_json::from_value(environment).unwrap());
    deployment
        .services
        .push(serde_json::from_value(json!({"id":"api","role":"apiserver","config":{}})).unwrap());
    deployment = with_package(deployment, root.path());
    let mut expected = deployment.runtime_profile.clone();
    expected.as_mut().unwrap().vm_bootstrap = Some(
        root.path()
            .join(format!("runtime/execd/bootstrap/{}.erofs", "d".repeat(64)))
            .display()
            .to_string(),
    );
    expected.as_mut().unwrap().rootfs.path = root
        .path()
        .join(format!("runtime/{}.erofs", "c".repeat(64)))
        .display()
        .to_string();
    deployment.runtime_profile.as_mut().unwrap().rootfs.path = root
        .path()
        .join("runtime/adx-runtime-rootfs.img")
        .display()
        .to_string();
    deployment.runtime_profile.as_mut().unwrap().bootstrap.root =
        root.path().join("runtime/execd").display().to_string();
    let output_directory = root.path().join("env-config");
    deployment.render(&output_directory).unwrap();
    for role in ["node", "api"] {
        let rendered_config: serde_json::Value = serde_json::from_slice(
            &std::fs::read(output_directory.join(format!("{role}.json"))).unwrap(),
        )
        .unwrap();
        let actual: adx_core::runtime_profile::RuntimeProfile =
            serde_json::from_value(rendered_config["runtime_profile"].clone()).unwrap();
        assert_eq!(Some(actual), expected);
    }
}

#[test]
fn common_oci_environment_is_rendered_to_node_and_api() {
    let root = tempfile::tempdir().unwrap();
    let image = "registry.local/adx-runtime@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let environment = json!({"rootfs":{"runtime_class":"runc","type":"image","image":image,"readonly":false},
       "bootstrap":{"type":"image","image":image,"target":"/__adx","entrypoint":["/__adx/usr/local/bin/adx-execd"]}});
    let mut deployment = test_deployment(root.path());
    deployment.runtime_profile = Some(serde_json::from_value(environment).unwrap());
    deployment
        .services
        .push(serde_json::from_value(json!({"id":"api","role":"apiserver","config":{}})).unwrap());
    let output_directory = root.path().join("oci-env-config");
    deployment.render(&output_directory).unwrap();
    for role in ["node", "api"] {
        let rendered_config: serde_json::Value = serde_json::from_slice(
            &std::fs::read(output_directory.join(format!("{role}.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(rendered_config["runtime_profile"]["rootfs"]["image"], image);
        assert_eq!(
            rendered_config["runtime_profile"]["bootstrap"]["image"],
            image
        );
    }
}

#[test]
fn network_services_reject_enabled_https_workspace() {
    let root = tempfile::tempdir().unwrap();
    let mut deployment = test_deployment(root.path());
    let api = &mut deployment.services[0];
    api.role = Role::ApiServer;
    api.config = json!({
        "internal_security": "network", "loopback_http": true,
        "workspace_affinity": {"endpoints": ["https://127.0.0.1:18889"]}
    });
    let error = deployment.validate().unwrap_err().to_string();
    assert!(error.contains("network mode does not support HTTPS workspace_affinity"));
    let config = &mut deployment.services[0].config;
    config["ca"] = json!("/client/ca");
    config["certificate"] = json!("/client/cert");
    config["private_key"] = json!("/client/key");
    let output = root.path().join("rendered");
    assert_eq!(deployment.render(&output).err().unwrap().to_string(), error);
    assert!(!output.exists());
    deployment.services[0].config["workspace_affinity"]["enabled"] = json!(false);
    deployment.validate().unwrap();
    deployment.services[0].config["workspace_affinity"] =
        json!({"endpoints": ["http://127.0.0.1:18889"]});
    deployment.validate().unwrap();
    deployment.services[0].config["internal_security"] = json!("mtls");
    deployment.validate().unwrap();
    deployment.services[0].config["workspace_affinity"]["endpoints"] =
        json!(["https://127.0.0.1:18889"]);
    deployment.validate().unwrap();
}

#[test]
fn network_profile_rejects_https_workspace() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let mut input = json!({
        "schema_version": 1, "profile": "standalone", "internal_security": "network",
        "service_overrides": {"apiserver": {"config": {
            "workspace_affinity": {"endpoints": ["https://127.0.0.1:18889"]},
            "ca": "/client/ca", "certificate": "/client/cert", "private_key": "/client/key"
        }}}
    });
    let load = |value: &serde_json::Value| {
        std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
        Deployment::load(&path)
    };
    let error = load(&input).err().unwrap().to_string();
    assert!(error.contains("network mode does not support HTTPS workspace_affinity"));
    input["service_overrides"]["apiserver"]["config"]["workspace_affinity"]["enabled"] =
        json!(false);
    let deployment = load(&input).unwrap();
    let api = deployment
        .services
        .iter()
        .find(|s| s.role == Role::ApiServer)
        .unwrap();
    for key in ["ca", "certificate", "private_key", "server_name"] {
        assert!(api.config.get(key).is_none());
    }
}

#[test]
fn network_profile_removes_internal_certificates_but_keeps_public_https() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    std::fs::write(
        &path,
        "schema_version: 1\nprofile: standalone\ninternal_security: network\n",
    )
    .unwrap();
    let deployment = Deployment::load(&path).unwrap();
    let coordinator = deployment
        .services
        .iter()
        .find(|s| s.role == Role::Coordinator)
        .unwrap();
    assert_eq!(coordinator.config["tls"], json!({"mode": "network"}));
    assert!(coordinator.config["advertised_address"]
        .as_str()
        .unwrap()
        .starts_with("http://"));
    let node = deployment
        .services
        .iter()
        .find(|s| s.role == Role::Adxlet)
        .unwrap();
    assert_eq!(node.config["tls"], json!({"mode": "network"}));
    assert!(!node.env.contains_key("ADX_DATA_PLANE_RELAY_TLS_KEY"));
    let api = deployment
        .services
        .iter()
        .find(|s| s.role == Role::ApiServer)
        .unwrap();
    assert_eq!(api.config["internal_security"], "network");
    assert!(api.config.get("certificate").is_none());
    let ingress = deployment
        .services
        .iter()
        .find(|s| s.role == Role::Ingress)
        .unwrap();
    assert_eq!(ingress.config["tls"], json!({"mode": "network"}));
    assert_eq!(
        ingress.env["ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE"],
        "network"
    );
    assert!(ingress.env.contains_key("ADX_DATA_PLANE_INGRESS_TLS_CERT"));
    assert!(ingress.env.contains_key("ADX_DATA_PLANE_INGRESS_TLS_KEY"));
}

#[test]
fn node_control_stream_example_survives_profile_expansion_and_render() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let yaml = include_str!("../../../build/config/examples/deployment-node-control-stream.yaml")
        .replace("${ADX_NODE_ID}", "worker-stream")
        .replace("${ADX_NODE_ADDRESS}", "192.0.2.10")
        .replace("${ADX_RUNTIME_CONTROL_ADDRESS}", "http://192.0.2.10:19003");
    // The example file is the explicit test input for this address.
    assert!(yaml.contains("listen: 0.0.0.0:19003"));
    std::fs::write(&path, yaml).unwrap();
    let deployment = with_package(Deployment::load(&path).unwrap(), root.path());
    let node = deployment
        .services
        .iter()
        .find(|s| s.role == Role::Adxlet)
        .unwrap();
    assert_eq!(node.config["runtime_control"]["listen"], "0.0.0.0:19003");
    assert_eq!(
        node.config["runtime_control"]["advertised_address"],
        "http://192.0.2.10:19003"
    );
    assert!(node.config["runtime_control"].get("key_file").is_none());
    assert_eq!(node.config["node_id"], "worker-stream");
    let output = root.path().join("rendered");
    deployment.render(&output).unwrap();
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output.join(format!("{}.json", node.id))).unwrap())
            .unwrap();
    assert_eq!(config["runtime_control"], node.config["runtime_control"]);
}

#[test]
fn afs_deployment_example_uses_current_shared_schema() {
    let deployment: Deployment = serde_saphyr::from_str(include_str!(
        "../../../build/config/examples/afs/deployment-ownerfs-local.yaml"
    ))
    .unwrap();
    deployment.validate().unwrap();
    assert!(deployment.with_afs);
    assert_eq!(deployment.restart_delay_ms, 1000);
    assert_eq!(
        deployment
            .services
            .iter()
            .map(|service| service.role)
            .collect::<Vec<_>>(),
        vec![Role::AfsMeta, Role::AfsNode]
    );
}

#[test]
fn colocated_profiles_preserve_autoscaling_and_isolate_creation_metrics() {
    let root = tempfile::tempdir().unwrap();
    for profile in ["standalone", "standalone-external-redis"] {
        let path = root.path().join(format!("{profile}.yaml"));
        std::fs::write(&path, format!("schema_version: 1\nprofile: {profile}\n")).unwrap();
        let deployment = Deployment::load(&path).unwrap();
        for (role, field, expected) in [
            (Role::Coordinator, "autoscaling_listen", "127.0.0.1:19092"),
            (Role::ApiServer, "metrics_listen", "127.0.0.1:19093"),
        ] {
            let service = deployment.services.iter().find(|s| s.role == role).unwrap();
            assert_eq!(service.config[field], expected, "{profile}.{field}");
        }
        let mut listeners = std::collections::BTreeMap::new();
        for service in deployment.services {
            for (name, value) in service.config.as_object().unwrap() {
                if name == "listen" || name.ends_with("_listen") {
                    let address: std::net::SocketAddr = value.as_str().unwrap().parse().unwrap();
                    assert!(
                        listeners
                            .insert(address.port(), format!("{}.{name}", service.id))
                            .is_none(),
                        "{profile} has conflicting listener port {} at {}.{name}",
                        address.port(),
                        service.id,
                    );
                }
            }
        }
    }
}

#[test]
fn example_creation_metrics_scrape_matches_the_private_api_listener() {
    let config: serde_json::Value =
        serde_json::from_str(include_str!("../../../build/observability/prometheus.json")).unwrap();
    let job = config["scrape_configs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| job["job_name"] == "adx-apiserver")
        .unwrap();
    assert_eq!(
        job["static_configs"][0]["targets"],
        json!(["127.0.0.1:19093"])
    );
}

#[test]
fn redis_password_env_encodes_secret_and_expands_pod_uid_without_gomplate() {
    let root = tempfile::tempdir().unwrap();
    let var = "ADX_DEPLOY_TEST_REDIS_PASS";
    let uid_var = "ADX_DEPLOY_TEST_POD_UID";
    // SAFETY: this test owns uniquely named variables and no other test mutates them.
    unsafe {
        std::env::set_var(var, "p@ss#word/1");
        std::env::set_var(uid_var, "pod-uid-42");
    }
    let path = root.path().join("deployment.yaml");
    std::fs::write(
        &path,
        format!(
            r#"
schema_version: 1
package_dir: /opt/adx
state_dir: /work/supervisor-${{{uid_var}}}
redis_url: redis://redis:6379/
redis_password_env: {var}
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
services:
  - id: coordinator
    role: coordinator
    config: {{}}
"#
        ),
    )
    .unwrap();
    let deployment = Deployment::load(&path).unwrap();
    // SAFETY: this test removes the same uniquely named variables before returning.
    unsafe {
        std::env::remove_var(var);
        std::env::remove_var(uid_var);
    }
    assert_eq!(
        deployment.state_dir.to_string_lossy(),
        "/work/supervisor-pod-uid-42"
    );
    assert_eq!(
        deployment.redis_url,
        "redis://:p%40ss%23word%2F1@redis:6379/"
    );
    assert!(deployment.redis_password_env.is_none());

    let effective = deployment.effective_yaml().unwrap();
    std::fs::write(&path, effective).unwrap();
    let reloaded = Deployment::load(&path).unwrap();
    assert_eq!(reloaded.redis_url, deployment.redis_url);
}

#[test]
fn rediss_requires_readable_redis_tls_ca_and_injects_it_into_service_env() {
    let root = tempfile::tempdir().unwrap();
    let ca = root.path().join("ca.crt");
    let cert = root.path().join("client.crt");
    let key = root.path().join("client.key");
    std::fs::write(&ca, b"test-ca").unwrap();
    std::fs::write(&cert, b"test-cert").unwrap();
    std::fs::write(&key, b"test-key").unwrap();

    let mut deployment = test_deployment(root.path());
    deployment.redis_url = "rediss://127.0.0.1:6379/".to_owned();
    deployment.redis_tls_ca = None;
    deployment.redis_tls_cert = None;
    deployment.redis_tls_key = None;
    let error = deployment
        .validate_redis_tls_material()
        .unwrap_err()
        .to_string();
    assert!(error.contains("redis_tls_ca"), "{error}");
    // status/stop load the deployment through validate(); a missing CA path must
    // not block them either.
    deployment.validate().unwrap();

    // CA readability is a filesystem concern and must not make plain config
    // loading fail: adxctl status/stop still need to reach a running deployment
    // while the CA is temporarily missing (e.g. during certificate rotation).
    deployment.redis_tls_ca = Some(root.path().join("missing-ca.crt"));
    deployment.validate().unwrap();
    let error = deployment
        .validate_redis_tls_material()
        .unwrap_err()
        .to_string();
    assert!(error.contains("not readable"), "{error}");

    deployment.redis_tls_ca = Some(ca.clone());
    deployment.redis_tls_cert = Some(cert.clone());
    deployment.redis_tls_key = Some(key.clone());
    deployment.validate_redis_tls_material().unwrap();
    let processes = deployment
        .render(&root.path().join("rediss-render"))
        .unwrap();
    assert!(processes.iter().all(|process| {
        process.env.get("ADX_REDIS_TLS_CA") == Some(&ca.display().to_string())
            && process.env.get("ADX_REDIS_TLS_CERT") == Some(&cert.display().to_string())
            && process.env.get("ADX_REDIS_TLS_KEY") == Some(&key.display().to_string())
    }));
}

#[test]
fn rediss_rejects_a_managed_redis_service() {
    let root = tempfile::tempdir().unwrap();
    let ca = root.path().join("ca.crt");
    std::fs::write(&ca, b"test-ca").unwrap();
    let path = root.path().join("managed-redis.yaml");
    let ca_path = ca.display().to_string();
    let package = root
        .path()
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    let data = root
        .path()
        .join("redis")
        .display()
        .to_string()
        .replace('\\', "/");
    std::fs::write(
        &path,
        format!(
            r#"schema_version: 1
package_dir: "{package}"
state_dir: "{package}/state"
redis_url: rediss://127.0.0.1:6379/
redis_tls_ca: "{ca_path}"
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
services:
  - id: redis
    role: redis
    config:
      bind: 127.0.0.1
      port: 6379
      data_dir: "{data}"
      appendfsync: everysec
  - id: coordinator
    role: coordinator
    config: {{}}
"#
        ),
    )
    .unwrap();
    let error = Deployment::load(&path).err().unwrap().to_string();
    assert!(error.contains("managed Redis"), "{error}");
}

#[test]
fn rediss_load_does_not_require_a_readable_ca_for_status_and_stop() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("missing-ca.yaml");
    let package = root
        .path()
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let ca_path = root
        .path()
        .join("does-not-exist.pem")
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let cert_path = root
        .path()
        .join("client.crt")
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let key_path = root
        .path()
        .join("client.key")
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR, "/");
    std::fs::write(&cert_path, b"test-cert").unwrap();
    std::fs::write(&key_path, b"test-key").unwrap();
    std::fs::write(
        &path,
        format!(
            r#"schema_version: 1
package_dir: "{package}"
state_dir: "{package}/state"
redis_url: rediss://127.0.0.1:6379/
redis_tls_ca: "{ca_path}"
redis_tls_cert: "{cert_path}"
redis_tls_key: "{key_path}"
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
services:
  - id: coordinator
    role: coordinator
    config: {{}}
"#
        ),
    )
    .unwrap();
    // adxctl status/stop load the deployment through validate(); they must keep
    // working while the CA is temporarily unavailable (certificate rotation,
    // unmounted secret, mistyped path). Only start/render paths check the file.
    let deployment = Deployment::load(&path).unwrap();
    let error = deployment
        .validate_redis_tls_material()
        .unwrap_err()
        .to_string();
    assert!(error.contains("not readable"), "{error}");
}

#[test]
fn redis_tls_material_rejects_plaintext_url() {
    let root = tempfile::tempdir().unwrap();
    let ca = root.path().join("ca.crt");
    std::fs::write(&ca, b"test-ca").unwrap();
    let mut deployment = test_deployment(root.path());
    deployment.redis_url = "redis://127.0.0.1:6379/".to_owned();
    deployment.redis_tls_ca = Some(ca);
    let error = deployment
        .validate_redis_tls_material()
        .unwrap_err()
        .to_string();
    assert!(error.contains("not rediss"), "{error}");
}

#[test]
fn service_env_redis_tls_material_is_folded_and_rendered() {
    let root = tempfile::tempdir().unwrap();
    let ca = root.path().join("ca.crt");
    let cert = root.path().join("client.crt");
    let key = root.path().join("client.key");
    for path in [&ca, &cert, &key] {
        std::fs::write(path, b"test").unwrap();
    }
    let path = root.path().join("deployment.yaml");
    let package = root
        .path()
        .join("package")
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    let state = root
        .path()
        .join("state")
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    let ca = ca
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    let cert = cert
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    let key = key
        .display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR_STR, "/");
    std::fs::write(
        &path,
        format!(
            r#"schema_version: 1
package_dir: "{package}"
state_dir: "{state}"
redis_url: rediss://127.0.0.1:6379/
namespace: test
restart_delay_ms: 1000
stop_timeout_seconds: 30
services:
  - id: coordinator
    role: coordinator
    config: {{}}
    env:
      ADX_REDIS_TLS_CA: "{ca}"
      ADX_REDIS_TLS_CERT: "{cert}"
      ADX_REDIS_TLS_KEY: "{key}"
"#
        ),
    )
    .unwrap();
    let deployment = Deployment::load(&path).unwrap();
    deployment.validate_redis_tls_material().unwrap();
    let output = root.path().join("render");
    let processes = deployment.render(&output).unwrap();
    assert!(processes.iter().all(|process| {
        process.env.get("ADX_REDIS_TLS_CA") == Some(&ca)
            && process.env.get("ADX_REDIS_TLS_CERT") == Some(&cert)
            && process.env.get("ADX_REDIS_TLS_KEY") == Some(&key)
    }));
}

#[test]
fn service_env_redis_tls_material_rejects_plaintext_url() {
    let deployment: Deployment = serde_saphyr::from_str(MINIMAL_YAML).unwrap();
    let mut deployment = deployment;
    deployment.services[0]
        .env
        .insert("ADX_REDIS_TLS_CA".into(), "/tmp/ca.crt".into());
    deployment.services[0]
        .env
        .insert("ADX_REDIS_TLS_CERT".into(), "/tmp/cert.pem".into());
    deployment.services[0]
        .env
        .insert("ADX_REDIS_TLS_KEY".into(), "/tmp/key.pem".into());
    let error = deployment
        .validate_redis_tls_material()
        .unwrap_err()
        .to_string();
    assert!(error.contains("not rediss"), "{error}");
}

#[test]
fn profile_resolution_preserves_optional_artifacts_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    std::fs::write(&path, "schema_version: 1\nprofile: node\nartifacts_file: /etc/adx/artifacts.yaml\nservice_overrides:\n  adxlet:\n    config:\n      node_id: test-node\n").unwrap();
    let deployment = adx_deployment::config::Deployment::load(&path).unwrap();
    assert_eq!(
        deployment.artifacts_file.as_deref(),
        Some(std::path::Path::new("/etc/adx/artifacts.yaml"))
    );
}

#[test]
fn vm_bootstrap_defaults_and_explicit_overrides() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("deployment.yaml");
    let full = MINIMAL_YAML.replace("/opt/adx", "/srv/adx/current");
    let profile = "schema_version: 1\nprofile: standalone\npackage_dir: /srv/adx/current\n";
    for base in [&full[..], profile] {
        for class in ["kata", "firecracker", "firecracker-pvm"] {
            let config = format!("{base}runtime_profile:\n  rootfs: {{type: local, runtime_class: {class}, path: /custom.img}}\n");
            for (extra, expected) in [
                ("", "/srv/adx/runtime/execd/bootstrap"),
                ("  bootstrap: {type: erofs, root: /custom/boot.img, target: /__adx, entrypoint: [/__adx/usr/local/bin/adx-execd]}", "/custom/boot.img"),
            ] {
                std::fs::write(&path, format!("{config}{extra}")).unwrap();
                let runtime = Deployment::load(&path).unwrap().runtime_profile.unwrap();
                assert_eq!(runtime.rootfs.path, "/custom.img");
                assert_eq!(runtime.bootstrap.r#type, "erofs");
                assert_eq!(runtime.bootstrap.root, expected);
                assert_eq!(runtime.bootstrap.entrypoint, [adx_core::runtime_profile::EXECD_ENTRY]);
            }
        }
    }
}

#[test]
fn vm_bootstrap_render_pins_both_images_across_current_switches() {
    use std::fs;
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let current = root.path().join("current");
    let config = root.path().join("deployment.yaml");
    for (release, image, drive) in [("old", "a", "b"), ("new", "c", "d")] {
        let dir = root.path().join(release);
        fs::create_dir(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            json!({"files":{
                "runtime/adx-runtime-rootfs.img":image.repeat(64),
                "runtime/adx-bootstrap.img":drive.repeat(64)
            }})
            .to_string(),
        )
        .unwrap();
    }
    for class in ["kata", "firecracker", "firecracker-pvm"] {
        let yaml = format!("schema_version: 1\nprofile: standalone\npackage_dir: {}\nruntime_profile:\n  rootfs: {{runtime_class: {class}}}\n",current.display());
        fs::write(&config, &yaml).unwrap();
        for (step, release, image, drive) in [
            (0, "old", "a", "b"),
            (1, "new", "c", "d"),
            (2, "old", "a", "b"),
        ] {
            let link = root.path().join("next");
            symlink(release, &link).unwrap();
            fs::rename(link, &current).unwrap();
            let output = root.path().join(format!("{class}-{step}"));
            Deployment::load(&config).unwrap().render(&output).unwrap();
            for service in ["apiserver.json", "adxlet.json"] {
                let rendered: serde_json::Value =
                    serde_json::from_slice(&fs::read(output.join(service)).unwrap()).unwrap();
                let profile = &rendered["runtime_profile"];
                assert_eq!(
                    profile["rootfs"]["path"],
                    json!(root
                        .path()
                        .join(format!("runtime/{}.erofs", image.repeat(64))))
                );
                assert_eq!(
                    profile["bootstrap"]["root"],
                    json!(root.path().join(format!(
                        "runtime/execd/bootstrap/{}.erofs",
                        drive.repeat(64)
                    )))
                );
                assert!(profile.get("vm_bootstrap").is_none());
            }
        }
    }
}

#[test]
fn vm_bootstrap_render_respects_explicit_artifacts() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("deployment.yaml");
    let yaml = format!(
        "schema_version: 1\nprofile: standalone\npackage_dir: {}\nruntime_profile:\n  rootfs: {{runtime_class: kata, path: /custom/root.img}}\n",
        root.path().display()
    );
    let custom = "  bootstrap: {type: erofs, root: /custom/boot.img, target: /__adx, entrypoint: [/__adx/usr/local/bin/adx-execd]}";
    let drive = root
        .path()
        .join(format!("runtime/execd/bootstrap/{}.erofs", "d".repeat(64)));
    for (case, extra, expected) in [
        ("default", "", drive),
        ("custom", custom, "/custom/boot.img".into()),
    ] {
        std::fs::write(&config, format!("{yaml}{extra}")).unwrap();
        let deployment = with_package(Deployment::load(&config).unwrap(), root.path());
        let output = root.path().join(case);
        deployment.render(&output).unwrap();
        let rendered: serde_json::Value =
            serde_json::from_slice(&std::fs::read(output.join("adxlet.json")).unwrap()).unwrap();
        assert_eq!(
            rendered["runtime_profile"]["rootfs"]["path"],
            "/custom/root.img"
        );
        assert_eq!(
            rendered["runtime_profile"]["bootstrap"]["root"],
            json!(expected)
        );
    }
}
