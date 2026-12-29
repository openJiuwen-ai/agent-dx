use super::*;
use crate::artifacts::tests::{response, server};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[test]
fn manifest_selects_configured_component_binaries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("artifacts.yaml");
    let body = b"artifact";
    let sha = format!("{:x}", Sha256::digest(body));
    let mut components = serde_json::Map::new();
    let mut servers = Vec::new();
    for role in [Role::Adxlet, Role::Relay] {
        let (url, job) = server(response("200 OK", body));
        servers.push(job);
        components.insert(
            role.name().into(),
            json!({"url":url,"sha256":sha.to_uppercase(),"hint":1}),
        );
    }
    components.insert("future_component".into(), json!({"hint":true}));
    fs::write(
        &path,
        json!({"components":components, "hint":true}).to_string(),
    )
    .unwrap();
    let processes: Vec<_> = [Role::Adxlet, Role::Relay, Role::Coordinator]
        .into_iter()
        .map(|role| Process {
            id: role.name().into(),
            role,
            binary: root.path().join("bin").join(role.binary()),
            args: vec!["--config".into(), "base.json".into()],
            env: BTreeMap::from([("BASE_ENV".into(), "base".into())]),
            admin_socket: None,
            health_url: None,
        })
        .collect();
    let selected = prepare(Some(&path), &Store::new(root.path()), processes, None).unwrap();
    for server in servers {
        server.join().unwrap();
    }
    for process in &selected[..2] {
        assert_eq!(
            process.binary,
            root.path()
                .join("artifacts")
                .join(&sha)
                .join(process.role.binary())
        );
        assert_eq!(fs::read(&process.binary).unwrap(), body);
        assert_eq!(process.args, ["--config", "base.json"]);
        assert_eq!(process.env["BASE_ENV"], "base");
    }
    assert_eq!(selected[2].binary, root.path().join("bin/adx-coordinator"));
}
