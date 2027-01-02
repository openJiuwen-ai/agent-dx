use adx_apiserver::{
    clients::Clients,
    config::{WorkspaceAffinity, WorkspaceAffinityErrorPolicy},
    environment_service::EnvironmentService,
    workspace_affinity::{derive_owner, prefer_node, WorkspaceAffinityResolver},
};
use adx_protocol::control as pb;
use serde_json::{json, Value};
use std::io::{Read, Write};
use tonic::Code;

const ROOT: &str = "/home/agentos/users";

fn local(target: &str, source: &str) -> pb::MountSpec {
    pb::MountSpec {
        r#type: "bind".into(),
        target: target.into(),
        mount_source: Some(pb::mount_spec::MountSource::Source(pb::StorageSource {
            source: Some(pb::storage_source::Source::Local(source.into())),
        })),
        ..Default::default()
    }
}

#[test]
fn owner_is_the_first_component_below_the_root() {
    let mounts = vec![local("/workspace", "/home/agentos/users/alice/project")];
    assert_eq!(
        derive_owner(ROOT.as_ref(), &mounts).unwrap().as_deref(),
        Some("alice")
    );
}

#[test]
fn unrelated_prefixes_and_non_workspace_sources_are_ignored() {
    let mounts = vec![
        local("/sibling", "/home/agentos/users2/alice"),
        local("/root-itself", ROOT),
        local("/relative", "home/agentos/users/alice"),
        pb::MountSpec {
            r#type: "bind".into(),
            target: "/image".into(),
            mount_source: Some(pb::mount_spec::MountSource::Source(pb::StorageSource {
                source: Some(pb::storage_source::Source::Image("image".into())),
            })),
            ..Default::default()
        },
        pb::MountSpec {
            r#type: "bind".into(),
            target: "/volume".into(),
            mount_source: Some(pb::mount_spec::MountSource::Volume(pb::VolumeRef {
                id: "volume".into(),
                uid: None,
            })),
            ..Default::default()
        },
    ];
    assert_eq!(derive_owner(ROOT.as_ref(), &mounts).unwrap(), None);
}

#[test]
fn ambiguous_paths_below_the_root_are_rejected() {
    for path in [
        "/home/agentos/users/alice/../bob",
        "/home/agentos/users/../users/alice",
        "/srv/../home/agentos/users/bob",
    ] {
        let mounts = vec![local("/workspace", path)];
        assert_eq!(
            derive_owner(ROOT.as_ref(), &mounts).unwrap_err().code(),
            Code::InvalidArgument,
            "{path}"
        );
    }
}

#[test]
fn traversal_paths_outside_the_root_are_ignored() {
    let mounts = vec![local("/data", "/var/tmp/../data")];
    assert_eq!(derive_owner(ROOT.as_ref(), &mounts).unwrap(), None);
}

#[test]
fn an_ambiguous_mount_cannot_be_mixed_with_a_legitimate_owner() {
    let mounts = vec![
        local("/a", "/home/agentos/users/alice"),
        local("/b", "/home/agentos/users/alice/../bob"),
    ];
    assert_eq!(
        derive_owner(ROOT.as_ref(), &mounts).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn a_trailing_root_separator_is_equivalent() {
    let mounts = vec![local("/workspace", "/home/agentos/users/alice")];
    assert_eq!(
        derive_owner("/home/agentos/users/".as_ref(), &mounts)
            .unwrap()
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        derive_owner("/".as_ref(), &mounts).unwrap(),
        None,
        "a bare root must not turn every absolute mount into a Workspace"
    );
}

#[test]
fn multiple_owners_are_rejected_before_any_lookup() {
    let mounts = vec![
        local("/a", "/home/agentos/users/alice"),
        local("/b", "/home/agentos/users/bob"),
    ];
    assert_eq!(
        derive_owner(ROOT.as_ref(), &mounts).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn empty_policy_gets_one_preferred_selector() {
    let mut policy = pb::SchedulingPolicy::default();
    prefer_node(&mut policy, "node-a").unwrap();
    assert!(policy.required_node.is_empty(), "affinity must stay soft");
    assert_eq!(policy.preferred_node.len(), 1);
    let selector = policy.preferred_node[0].selector.as_ref().unwrap();
    assert_eq!(selector.expressions.len(), 1);
    assert_eq!(selector.expressions[0].key, "NODE_ID");
    assert_eq!(selector.expressions[0].op, pb::SelectorOp::In as i32);
    assert_eq!(selector.expressions[0].values, ["node-a"]);
    assert_eq!(policy.preferred_node[0].weight, 1);
}

#[test]
fn existing_required_selectors_are_left_unchanged() {
    let mut policy = pb::SchedulingPolicy {
        required_node: vec![pb::LabelSelector::default(), pb::LabelSelector::default()],
        ..Default::default()
    };
    prefer_node(&mut policy, "node-a").unwrap();
    assert_eq!(policy.required_node.len(), 2);
    for selector in &policy.required_node {
        assert!(selector.expressions.is_empty());
    }
    assert_eq!(policy.preferred_node.len(), 1);
}

#[test]
fn existing_preferred_selectors_are_preserved() {
    let mut policy = pb::SchedulingPolicy {
        preferred_node: vec![pb::WeightedSelector {
            selector: Some(node_selector(pb::SelectorOp::In, &["node-b"])),
            weight: 10,
        }],
        ..Default::default()
    };
    prefer_node(&mut policy, "node-a").unwrap();
    assert_eq!(policy.preferred_node.len(), 2);
    assert_eq!(policy.preferred_node[0].weight, 10);
    let selector = policy.preferred_node[1].selector.as_ref().unwrap();
    assert_eq!(selector.expressions[0].values, ["node-a"]);
}

fn node_selector(op: pb::SelectorOp, values: &[&str]) -> pb::LabelSelector {
    pb::LabelSelector {
        expressions: vec![pb::LabelRequirement {
            key: "NODE_ID".into(),
            op: op as i32,
            values: values.iter().map(|value| (*value).into()).collect(),
        }],
        ..Default::default()
    }
}

#[test]
fn an_alternative_that_admits_the_owner_keeps_affinity() {
    let mut policy = pb::SchedulingPolicy {
        required_node: vec![
            node_selector(pb::SelectorOp::In, &["node-b"]),
            node_selector(pb::SelectorOp::In, &["node-a"]),
        ],
        ..Default::default()
    };
    prefer_node(&mut policy, "node-a").unwrap();
    assert_eq!(policy.required_node.len(), 2);
    for selector in &policy.required_node {
        assert_eq!(selector.expressions.len(), 1);
    }
    assert_eq!(policy.preferred_node.len(), 1);
    let selector = policy.preferred_node[0].selector.as_ref().unwrap();
    assert!(selector
        .expressions
        .iter()
        .any(|expression| expression.key == "NODE_ID" && expression.values == ["node-a"]));
}

#[test]
fn alternatives_that_all_exclude_the_owner_conflict() {
    let mut policy = pb::SchedulingPolicy {
        required_node: vec![
            node_selector(pb::SelectorOp::In, &["node-b"]),
            node_selector(pb::SelectorOp::In, &["node-c"]),
        ],
        ..Default::default()
    };
    assert_eq!(
        prefer_node(&mut policy, "node-a").unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn node_group_terms_are_alternatives_too() {
    let group = |values: &[&str]| pb::PlacementGroup {
        target: pb::PlacementTarget::Node as i32,
        required: true,
        terms: values
            .iter()
            .map(|value| pb::WeightedSelector {
                weight: 1,
                selector: Some(node_selector(pb::SelectorOp::In, &[*value])),
            })
            .collect(),
        ..Default::default()
    };
    let mut allowed = pb::SchedulingPolicy {
        placement_groups: vec![group(&["node-b", "node-a"])],
        ..Default::default()
    };
    prefer_node(&mut allowed, "node-a").unwrap();

    let mut conflicting = pb::SchedulingPolicy {
        placement_groups: vec![group(&["node-b", "node-c"])],
        ..Default::default()
    };
    assert_eq!(
        prefer_node(&mut conflicting, "node-a").unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn match_labels_and_range_requirements_are_honoured() {
    let mut conflicting = pb::SchedulingPolicy {
        required_node: vec![pb::LabelSelector {
            match_labels: [("NODE_ID".to_owned(), "node-b".to_owned())].into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        prefer_node(&mut conflicting, "node-a").unwrap_err().code(),
        Code::InvalidArgument
    );

    let mut matching = pb::SchedulingPolicy {
        required_node: vec![pb::LabelSelector {
            match_labels: [("NODE_ID".to_owned(), "node-a".to_owned())].into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    prefer_node(&mut matching, "node-a").unwrap();
    assert_eq!(matching.preferred_node.len(), 1);
    assert_eq!(matching.required_node[0].match_labels["NODE_ID"], "node-a");

    // A non numeric NODE_ID can never satisfy a range requirement.
    for op in [pb::SelectorOp::Gt, pb::SelectorOp::Lt] {
        let mut policy = pb::SchedulingPolicy {
            required_node: vec![node_selector(op, &["1"])],
            ..Default::default()
        };
        assert_eq!(
            prefer_node(&mut policy, "node-a").unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    let mut numeric = pb::SchedulingPolicy {
        required_node: vec![node_selector(pb::SelectorOp::Gt, &["1"])],
        ..Default::default()
    };
    prefer_node(&mut numeric, "10").unwrap();
}

#[test]
fn a_required_anti_group_that_rules_out_the_owner_conflicts() {
    let anti = |selector: pb::LabelSelector| pb::PlacementGroup {
        target: pb::PlacementTarget::Node as i32,
        required: true,
        anti: true,
        terms: vec![pb::WeightedSelector {
            weight: 1,
            selector: Some(selector),
        }],
        ..Default::default()
    };
    let mut conflicting = pb::SchedulingPolicy {
        placement_groups: vec![anti(node_selector(pb::SelectorOp::In, &["node-a"]))],
        ..Default::default()
    };
    assert_eq!(
        prefer_node(&mut conflicting, "node-a").unwrap_err().code(),
        Code::InvalidArgument
    );
    // Another label cannot be proven to match, so the request stays schedulable.
    let mut unproven = pb::SchedulingPolicy {
        placement_groups: vec![anti(pb::LabelSelector {
            expressions: vec![
                pb::LabelRequirement {
                    key: "NODE_ID".into(),
                    op: pb::SelectorOp::In as i32,
                    values: vec!["node-a".into()],
                },
                pb::LabelRequirement {
                    key: "zone".into(),
                    op: pb::SelectorOp::In as i32,
                    values: vec!["a".into()],
                },
            ],
            ..Default::default()
        })],
        ..Default::default()
    };
    prefer_node(&mut unproven, "node-a").unwrap();
}

#[test]
fn explicit_node_constraints_must_admit_the_owner_node() {
    let requirement = |op: pb::SelectorOp, values: &[&str]| pb::SchedulingPolicy {
        required_node: vec![pb::LabelSelector {
            expressions: vec![pb::LabelRequirement {
                key: "NODE_ID".into(),
                op: op as i32,
                values: values.iter().map(|value| (*value).into()).collect(),
            }],
            ..Default::default()
        }],
        ..Default::default()
    };

    let mut allowed = requirement(pb::SelectorOp::In, &["node-a", "node-b"]);
    prefer_node(&mut allowed, "node-a").unwrap();
    assert_eq!(allowed.required_node[0].expressions.len(), 1);
    assert_eq!(allowed.preferred_node.len(), 1);

    for mut policy in [
        requirement(pb::SelectorOp::In, &["node-b"]),
        requirement(pb::SelectorOp::NotIn, &["node-a"]),
        requirement(pb::SelectorOp::DoesNotExist, &[]),
    ] {
        assert_eq!(
            prefer_node(&mut policy, "node-a").unwrap_err().code(),
            Code::InvalidArgument
        );
    }
}

fn resolver(endpoints: Vec<String>) -> WorkspaceAffinityResolver {
    resolver_with(WorkspaceAffinityErrorPolicy::FailClosed, endpoints)
}

fn resolver_with(
    on_error: WorkspaceAffinityErrorPolicy,
    endpoints: Vec<String>,
) -> WorkspaceAffinityResolver {
    adx_transport::install_crypto_provider();
    let mut config = api_config(None);
    config.workspace_affinity = Some(WorkspaceAffinity {
        enabled: true,
        root: ROOT.into(),
        endpoints,
        timeout_seconds: 2,
        on_error,
    });
    WorkspaceAffinityResolver::from_config(&config).unwrap()
}

fn response(status: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn serve(response: Vec<u8>) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        let _ = stream.write_all(&response);
    });
    format!("http://{address}")
}

fn unreachable() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{address}")
}

fn api_config(affinity: Option<Value>) -> adx_apiserver::config::Config {
    adx_transport::install_crypto_provider();
    let mut settings = json!({
        "listen": "127.0.0.1:0",
        "coordinator_address": "http://127.0.0.1:1",
        "internal_security": "network",
        "ingress_mode": "standalone",
        "rpc_timeout_seconds": 1,
        "cache_entries": 16,
        "auth_cache_ttl_seconds": 1,
        "allowed_host_paths": [ROOT]
    });
    if let Some(affinity) = affinity {
        settings["workspace_affinity"] = affinity;
    }
    serde_json::from_value(settings).unwrap()
}

fn create_service(affinity: Option<Value>) -> std::sync::Arc<EnvironmentService> {
    EnvironmentService::new(Clients::new(api_config(affinity)).unwrap())
}

fn caller() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    }
}

fn create_request(source: &str) -> Value {
    json!({
        "image": "app:v1",
        "mounts": [{"type": "bind", "host_path": source, "target": "/work"}],
        "scheduleAffinities": [
            {"kind": 0, "affinity": 0, "weight": 10,
             "labelOps": [{"type": 0, "labelKey": "NODE_ID", "labelValues": ["node-a"]}]},
            {"kind": 0, "affinity": 2,
             "labelOps": [{"type": 0, "labelKey": "NODE_ID", "labelValues": ["node-a", "node-b"]}]},
            {"kind": 0, "affinity": 3,
             "labelOps": [{"type": 0, "labelKey": "NODE_ID", "labelValues": ["node-c"]}]}
        ]
    })
}

#[tokio::test]
async fn disabled_or_absent_affinity_skips_lookup_and_preserves_caller_policy() {
    let directory = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    directory.set_nonblocking(true).unwrap();
    let disabled = json!({
        "enabled": false, "root": ROOT, "on_error": "fail_closed", "timeout_seconds": 1,
        "endpoints": [format!("http://{}", directory.local_addr().unwrap())]
    });
    let input = create_request("/home/agentos/users/alice");
    let expected = create_service(None)
        .prepare_create_with_request(input.clone(), &caller(), "request")
        .unwrap()
        .scheduling
        .unwrap();
    assert_eq!(expected.placement_groups.len(), 3);
    assert_eq!(expected.placement_groups[0].terms[0].weight, 10);
    for affinity in [None, Some(disabled)] {
        let spec = create_service(affinity)
            .prepare_create_with_workspace_affinity(input.clone(), &caller(), "request")
            .await
            .unwrap();
        assert_eq!(spec.scheduling.as_ref(), Some(&expected));
    }
    assert_eq!(
        directory.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn disabled_affinity_still_enforces_both_host_path_policies() {
    let service = create_service(Some(json!({"enabled": false, "root": ROOT})));
    service
        .host_path_policy()
        .apply(pb::HostPathPolicyFrame {
            epoch: 1,
            revision: 1,
            entries: vec![pb::DeniedHostPath {
                path: "/home/agentos/users/alice".into(),
                ..Default::default()
            }],
        })
        .unwrap();
    for path in ["/outside", "/home/agentos/users/alice/project"] {
        let error = service
            .prepare_create_with_workspace_affinity(create_request(path), &caller(), "request")
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::PermissionDenied, "{path}");
    }
}

#[tokio::test]
async fn enabled_and_default_affinity_append_only_the_owner_preference() {
    for enabled in [None, Some(true)] {
        let endpoint = serve(response(
            "200 OK",
            r#"{"node_id":"node-b","node_ip":"10.0.0.9","state":"ready"}"#,
        ));
        let mut affinity = json!({"root": ROOT, "endpoints": [endpoint]});
        if let Some(enabled) = enabled {
            affinity["enabled"] = json!(enabled);
        }
        let service = create_service(Some(affinity));
        let input = create_request("/home/agentos/users/alice");
        let expected = service
            .prepare_create_with_request(input.clone(), &caller(), "request")
            .unwrap()
            .scheduling
            .unwrap();
        let spec = service
            .prepare_create_with_workspace_affinity(input, &caller(), "request")
            .await
            .unwrap();
        let mut actual = spec.scheduling.unwrap();
        let owner = actual.preferred_node.pop().unwrap();
        assert_eq!(owner.weight, 1);
        let selector = owner.selector.unwrap();
        assert_eq!(selector.expressions.len(), 1);
        let rule = &selector.expressions[0];
        assert_eq!(rule.key, "NODE_ID");
        assert_eq!(rule.op, pb::SelectorOp::In as i32);
        assert_eq!(rule.values, ["node-b"]);
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn enabled_affinity_honors_lookup_error_policy_during_create() {
    for policy in ["fail_open", "fail_closed"] {
        let endpoint = serve(response("503 Service Unavailable", "{}"));
        let service = create_service(Some(json!({
            "enabled": true, "root": ROOT, "endpoints": [endpoint], "on_error": policy
        })));
        let input = create_request("/home/agentos/users/alice");
        let result = service
            .prepare_create_with_workspace_affinity(input.clone(), &caller(), "request")
            .await;
        if policy == "fail_closed" {
            assert_eq!(result.unwrap_err().code(), Code::Unavailable);
        } else {
            let expected = service.prepare_create(input, &caller()).unwrap();
            assert_eq!(result.unwrap().scheduling, expected.scheduling);
            assert!(service
                .metrics()
                .contains("adx_environment_create_workspace_affinity_fallbacks_total 1\n"));
        }
    }
}

fn node_group(op: pb::SelectorOp, values: &[&str]) -> pb::PlacementGroup {
    pb::PlacementGroup {
        target: pb::PlacementTarget::Node as i32,
        required: true,
        terms: vec![pb::WeightedSelector {
            weight: 1,
            selector: Some(pb::LabelSelector {
                expressions: vec![pb::LabelRequirement {
                    key: "NODE_ID".into(),
                    op: op as i32,
                    values: values.iter().map(|value| (*value).into()).collect(),
                }],
                ..Default::default()
            }),
        }],
        ..Default::default()
    }
}

#[test]
fn required_placement_groups_are_checked_for_conflicts() {
    let mut conflicting = pb::SchedulingPolicy {
        placement_groups: vec![node_group(pb::SelectorOp::In, &["node-b"])],
        ..Default::default()
    };
    assert_eq!(
        prefer_node(&mut conflicting, "node-a").unwrap_err().code(),
        Code::InvalidArgument,
        "explicit node_id is encoded as a required placement group"
    );

    let mut allowed = pb::SchedulingPolicy {
        placement_groups: vec![node_group(pb::SelectorOp::In, &["node-a"])],
        ..Default::default()
    };
    prefer_node(&mut allowed, "node-a").unwrap();
    assert!(allowed.required_node.is_empty());
    assert_eq!(allowed.preferred_node.len(), 1);
    let selector = allowed.preferred_node[0].selector.as_ref().unwrap();
    assert_eq!(selector.expressions[0].values, ["node-a"]);
}

#[tokio::test]
async fn ready_workspace_returns_its_node() {
    let endpoint = serve(response(
        "200 OK",
        r#"{"owner":"alice","node_id":"node-a","node_ip":"10.0.0.8","state":"ready"}"#,
    ));
    assert_eq!(
        resolver(vec![endpoint]).node_id("alice").await.unwrap(),
        "node-a"
    );
}

#[tokio::test]
async fn unready_workspace_is_a_precondition_failure() {
    let endpoint = serve(response(
        "200 OK",
        r#"{"owner":"alice","node_id":"node-a","state":"pending"}"#,
    ));
    assert_eq!(
        resolver(vec![endpoint])
            .node_id("alice")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[tokio::test]
async fn unregistered_workspace_is_a_precondition_failure() {
    let endpoint = serve(response("404 Not Found", r#"{"error":"missing"}"#));
    assert_eq!(
        resolver(vec![endpoint])
            .node_id("alice")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[tokio::test]
async fn rejected_credentials_are_unavailable_without_failover() {
    let endpoint = serve(response("401 Unauthorized", "{}"));
    assert_eq!(
        resolver(vec![endpoint])
            .node_id("alice")
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn malformed_or_nodeless_responses_are_internal() {
    for body in [r#"not-json"#, r#"{"state":"ready","node_ip":"10.0.0.8"}"#] {
        let endpoint = serve(response("200 OK", body));
        assert_eq!(
            resolver(vec![endpoint])
                .node_id("alice")
                .await
                .unwrap_err()
                .code(),
            Code::Internal
        );
    }
}

#[tokio::test]
async fn ready_record_without_home_address_is_not_a_placement_target() {
    for body in [
        r#"{"node_id":"dead-home","state":"ready"}"#,
        r#"{"node_id":"dead-home","node_ip":null,"state":"ready"}"#,
        r#"{"node_id":"dead-home","node_ip":"  ","state":"ready"}"#,
        r#"{"node_id":"dead-home","node_ip":"10.0.0.9","state":"unavailable"}"#,
    ] {
        let endpoint = serve(response("200 OK", body));
        let error = resolver(vec![endpoint]).node_id("alice").await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition, "{body}: {error}");
        assert!(
            !error.message().contains("dead-home"),
            "affinity must not adopt the dead node id: {error}"
        );
    }
}

#[tokio::test]
async fn unavailable_lookup_does_not_adopt_a_node_id_from_the_error_body() {
    let down = serve(response(
        "503 Service Unavailable",
        r#"{"node_id":"dead-home","node_ip":"10.0.0.9","state":"ready"}"#,
    ));
    let error = resolver(vec![down]).node_id("alice").await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(!error.message().contains("dead-home"), "{error}");
}

#[tokio::test]
async fn transport_and_server_errors_fail_over() {
    let failing = serve(response("500 Internal Server Error", "{}"));
    let ready = serve(response(
        "200 OK",
        r#"{"node_id":"node-b","node_ip":"10.0.0.9","state":"ready"}"#,
    ));
    assert_eq!(
        resolver(vec![unreachable(), failing, ready])
            .node_id("alice")
            .await
            .unwrap(),
        "node-b"
    );
}

#[tokio::test]
async fn exhausted_endpoints_are_unavailable() {
    let failing = serve(response("503 Service Unavailable", "{}"));
    assert_eq!(
        resolver(vec![unreachable(), failing])
            .node_id("alice")
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn fail_open_downgrades_directory_outages() {
    let resolver = resolver_with(WorkspaceAffinityErrorPolicy::FailOpen, vec![unreachable()]);
    let error = resolver.node_id("alice").await.unwrap_err();
    assert!(resolver.may_fall_back(&error));
}

#[tokio::test]
async fn fail_open_downgrades_every_ownership_failure() {
    let unregistered = resolver_with(
        WorkspaceAffinityErrorPolicy::FailOpen,
        vec![serve(response("404 Not Found", r#"{"error":"missing"}"#))],
    );
    let error = unregistered.node_id("alice").await.unwrap_err();
    assert!(
        unregistered.may_fall_back(&error),
        "an unregistered owner must not block creation under fail_open"
    );

    let unready = resolver_with(
        WorkspaceAffinityErrorPolicy::FailOpen,
        vec![serve(response(
            "200 OK",
            r#"{"node_id":"node-a","state":"pending"}"#,
        ))],
    );
    let error = unready.node_id("alice").await.unwrap_err();
    assert!(unready.may_fall_back(&error));

    let malformed = resolver_with(
        WorkspaceAffinityErrorPolicy::FailOpen,
        vec![serve(response("200 OK", "not-json"))],
    );
    let error = malformed.node_id("alice").await.unwrap_err();
    assert!(malformed.may_fall_back(&error));

    let unreachable_home = resolver_with(
        WorkspaceAffinityErrorPolicy::FailOpen,
        vec![serve(response(
            "200 OK",
            r#"{"node_id":"dead-home","node_ip":null,"state":"ready"}"#,
        ))],
    );
    let error = unreachable_home.node_id("alice").await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(
        unreachable_home.may_fall_back(&error),
        "a Home without an address must not block creation under fail_open"
    );
}

#[tokio::test]
async fn fail_closed_never_downgrades() {
    let resolver = resolver(vec![unreachable()]);
    let error = resolver.node_id("alice").await.unwrap_err();
    assert!(!resolver.may_fall_back(&error));
}

fn path_service(endpoints: Vec<String>, policy: &str) -> std::sync::Arc<EnvironmentService> {
    let mut config = api_config(Some(json!({
        "root": ROOT, "endpoints": endpoints, "on_error": policy, "timeout_seconds": 1
    })));
    config.allowed_host_paths = vec!["*".into()];
    EnvironmentService::new(Clients::new(config).unwrap())
}

const REAL: &str = "/run/afs/imports/node-b/users/alice";
const READY: &str = r#"{"owner":"alice","state":"ready","node_id":"node-b"}"#;

#[tokio::test]
async fn resolve_paths_adds_only_the_home_preference_after_failover() {
    for policy in ["fail_closed", "fail_open"] {
        let endpoints = vec![
            serve(response("503 Service Unavailable", "{}")),
            serve(response("200 OK", READY)),
        ];
        let service = path_service(endpoints, policy);
        let input = create_request(REAL);
        let mut expected = service
            .prepare_create_with_request(input.clone(), &caller(), "request")
            .unwrap();
        prefer_node(expected.scheduling.as_mut().unwrap(), "node-b").unwrap();
        let actual = service
            .prepare_create_with_workspace_affinity(input, &caller(), "request")
            .await
            .unwrap();
        assert_eq!(actual, expected);
        assert_resolution(&service, "hit");
    }
}

fn assert_resolution(service: &EnvironmentService, outcome: &str) {
    let metrics = service.metrics();
    let series = "adx_environment_create_workspace_resolutions_total";
    let samples: Vec<_> = metrics
        .lines()
        .filter(|line| line.starts_with(series) && !line.ends_with(" 0"))
        .collect();
    assert_eq!(samples, [format!("{series}{{result=\"{outcome}\"}} 1")]);
    assert!(metrics.contains("adx_environment_create_workspace_affinity_fallbacks_total 0\n"));
}

#[tokio::test]
async fn resolve_paths_failures_never_reject_or_change_placement() {
    for policy in ["fail_open", "fail_closed"] {
        for (status, body, result) in [
            ("404 Not Found", r#"{"error":"not_found"}"#, "miss"),
            ("404 Not Found", "", "unsupported"),
            ("409 Conflict", r#"{"error":"owner_conflict"}"#, "conflict"),
            (
                "200 OK",
                r#"{"owner":"alice","state":"ready","node_id":"node-c"}"#,
                "conflict",
            ),
            ("200 OK", r#"{"state":"ready","node_id":"node-a"}"#, "error"),
            ("503 Service Unavailable", "{}", "error"),
        ] {
            let service = path_service(vec![serve(response(status, body))], policy);
            let input = create_request(REAL);
            let expected = service
                .prepare_create_with_request(input.clone(), &caller(), "request")
                .unwrap();
            let actual = service
                .prepare_create_with_workspace_affinity(input, &caller(), "request")
                .await
                .unwrap();
            assert_eq!(actual, expected);
            assert_resolution(&service, result);
        }
    }
}

#[tokio::test]
async fn resolve_paths_posts_all_local_sources_once_with_request_id() {
    use http_body_util::{BodyExt, Full};
    use hyper::{server::conn::http1, service::service_fn, Response};
    use hyper_util::rt::TokioIo;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/afs", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        http1::Builder::new()
            .keep_alive(false)
            .serve_connection(
                TokioIo::new(socket),
                service_fn(
                    |request: hyper::Request<hyper::body::Incoming>| async move {
                        assert_eq!(request.method(), "POST");
                        assert_eq!(request.uri().path(), "/afs/v1/workspace-locations/resolve");
                        assert_eq!(request.headers()["x-request-id"], "batch");
                        let body = request.into_body().collect().await.unwrap().to_bytes();
                        assert_eq!(
                            serde_json::from_slice::<Value>(&body).unwrap(),
                            json!({"paths":["/etc/ssl",REAL,"/etc/config"]})
                        );
                        Ok::<_, std::convert::Infallible>(Response::new(Full::new(
                            bytes::Bytes::from_static(READY.as_bytes()),
                        )))
                    },
                ),
            )
            .await
            .unwrap();
    });
    let service = path_service(vec![endpoint], "fail_closed");
    let mut input = create_request("/etc/ssl");
    input["mounts"].as_array_mut().unwrap().extend([
        json!({"type":"bind","host_path":REAL,"target":"/home"}),
        json!({"type":"bind","host_path":"/etc/config","target":"/config"}),
    ]);
    let spec = service
        .prepare_create_with_workspace_affinity(input, &caller(), "batch")
        .await
        .unwrap();
    assert_resolution(&service, "hit");
    assert_eq!(spec.execution.unwrap().mounts.len(), 3);
    server.await.unwrap();
}

#[tokio::test]
async fn resolve_paths_timeout_keeps_placement_even_when_fail_closed() {
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn receive_request(listener: &TcpListener) -> tokio::net::TcpStream {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = [0; 1024];
        assert!(socket.read(&mut buf).await.unwrap() > 0);
        socket
    }

    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoints =
        [&first, &second].map(|listener| format!("http://{}", listener.local_addr().unwrap()));
    let service = path_service(endpoints.into(), "fail_closed");
    let input = create_request(REAL);
    let expected = service
        .prepare_create_with_request(input.clone(), &caller(), "slow")
        .unwrap();

    // Freeze time before either lookup starts its deadline. The blocking task
    // prevents Tokio from auto-advancing while we wait for real TCP I/O.
    let (release, wait) = std::sync::mpsc::channel();
    let guard = tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(5)));
    tokio::time::pause();

    let first_server = path_service(vec![serve(response("200 OK", READY))], "fail_closed");
    let initial = first_server
        .prepare_create_with_workspace_affinity(create_request(REAL), &caller(), "slow")
        .await
        .unwrap();
    let mut with_home = expected.clone();
    prefer_node(with_home.scheduling.as_mut().unwrap(), "node-b").unwrap();
    assert_eq!(initial, with_home);
    let caller = caller();
    let request = service.prepare_create_with_workspace_affinity(input, &caller, "slow");
    tokio::pin!(request);
    let mut socket = tokio::select! {
        socket = receive_request(&first) => socket,
        result = &mut request => panic!("first endpoint skipped: {result:?}"),
    };
    tokio::time::advance(Duration::from_millis(800)).await;
    socket
        .write_all(&response("503 Service Unavailable", "{}"))
        .await
        .unwrap();
    let _blocked = tokio::select! {
        socket = receive_request(&second) => socket,
        result = &mut request => panic!("second endpoint skipped: {result:?}"),
    };
    tokio::time::advance(Duration::from_millis(201)).await;
    release.send(()).unwrap();
    guard.await.unwrap().unwrap();
    let actual = tokio::time::timeout(Duration::from_millis(10), request)
        .await
        .expect("second endpoint must not receive a fresh one-second budget");
    assert_eq!(actual.unwrap(), expected);
    assert_resolution(&service, "timeout");
}

#[tokio::test]
async fn resolve_paths_skips_non_local_public_and_unauthorized_mounts() {
    let service = create_service(Some(
        json!({"root":ROOT, "endpoints":[serve(response("200 OK",READY))]}),
    ));
    for input in [
        json!({"image":"app:v1"}),
        create_request("/home/agentos/users/alice"),
    ] {
        service
            .prepare_create_with_workspace_affinity(input, &caller(), "skip")
            .await
            .unwrap();
    }
    let error = service
        .prepare_create_with_workspace_affinity(create_request(REAL), &caller(), "deny")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    assert!(!service.metrics().contains("workspace_resolutions_total{"));
}
