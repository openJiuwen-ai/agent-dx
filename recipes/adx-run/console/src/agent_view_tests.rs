use crate::{agent_view::OperationContext, test_upstream::TestUpstream};
use adx_agent_core::{Scope, TemplateRef};

fn binding_scope() -> Scope {
    Scope {
        tenant: "t".into(),
        template: "app".into(),
        template_ref: TemplateRef::Version("1".into()),
        binding_id: "user".into(),
    }
}

fn admin() -> crate::session::SessionRecord {
    crate::session::SessionRecord {
        session_id: "s".into(),
        subject_id: "admin".into(),
        role: crate::session::Role::PlatformAdmin,
        tenant_id: None,
        created_at: 0,
        expires_at: u64::MAX,
    }
}

#[test]
fn context_check_rejects_changed_generation_or_slot_without_retargeting() {
    let scope = binding_scope();
    let value: adx_agent_core::AgentBinding = serde_json::from_value(serde_json::json!({
        "scope":scope,"generation":"7","phase":"active", "current":{"version":"1","environment_id":"env-a"},
        "secondary":null,"parameters":{},"volumes":{},"creation_attempts":{}})).unwrap();
    assert!(crate::agent_view::check_context(&value, &scope, "7", ("current", "env-a")).is_ok());
    assert_eq!(
        crate::agent_view::check_context(&value, &scope, "8", ("current", "env-a")).unwrap_err(),
        "generation_conflict"
    );
    assert_eq!(
        crate::agent_view::check_context(&value, &scope, "7", ("current", "env-b")).unwrap_err(),
        "environment_context_conflict"
    );
}

#[tokio::test]
async fn binding_delete_sends_one_conditional_request_and_checks_the_receipt() {
    use axum::{
        extract::Request,
        http::{Method, StatusCode},
        Router,
    };
    let (sent, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let upstream = Router::new().fallback(move |request: Request| {
        let (parts, _) = request.into_parts();
        let uri = parts.uri.clone();
        sent.send(parts).unwrap();
        async move {
            match uri.query() {
                Some("expected_generation=stale") => (StatusCode::CONFLICT, ""),
                Some("expected_generation=unavailable") => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"code":503,"error":{"kind":"unavailable","message":"offline"}}"#,
                ),
                Some("expected_generation=pending") => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"code":503,"error":{"kind":"outcome_unknown","message":"pending"}}"#,
                ),
                Some("expected_generation=proxy") => (StatusCode::BAD_GATEWAY, "proxy error"),
                Some("expected_generation=invalid") => (StatusCode::OK, "incomplete"),
                Some("expected_generation=empty") => (StatusCode::OK, "{}"),
                Some("expected_generation=timeout") => std::future::pending().await,
                Some("expected_generation=8") => (StatusCode::OK, r#"{"status":"deleted"}"#),
                _ => (StatusCode::BAD_REQUEST, ""),
            }
        }
    });
    let upstream = TestUpstream::start(upstream).await;
    let clients = crate::clients::Clients::new().unwrap();
    let target = crate::authorization::AuthorizedTenant {
        tenant_id: "t".into(),
    };
    let actor = admin();
    let scope = binding_scope();
    let config = &upstream.config;
    for (generation, expected) in [
        ("stale", Err((409, "binding_delete_conflict"))),
        ("unavailable", Err((503, "upstream_request_failed"))),
        ("pending", Ok("unknown")),
        ("proxy", Ok("unknown")),
        ("invalid", Ok("unknown")),
        ("empty", Ok("unknown")),
        ("8", Ok("deleted")),
        ("timeout", Ok("unknown")),
    ] {
        let result = crate::agent_view::delete_binding(
            &clients,
            &config.agent_api,
            &config.tenants[0],
            &target,
            &actor,
            &scope,
            generation,
        )
        .await;
        let request = requests.try_recv().unwrap();
        assert_eq!(request.method, Method::DELETE);
        assert_eq!(
            request.uri.to_string(),
            format!("/templates/app/versions/1/bindings/user?expected_generation={generation}")
        );
        assert_eq!(request.headers["x-adx-auth"], "Bearer test-tenant-key");
        assert!(!request.headers.contains_key("authorization"));
        assert!(
            requests.try_recv().is_err(),
            "unexpected extra request for {generation}"
        );
        assert_eq!(
            result
                .as_ref()
                .map(|body| body["status"].as_str().unwrap())
                .map_err(|e| (e.status.as_u16(), e.kind)),
            expected,
            "{generation}"
        );
    }
}

#[tokio::test]
async fn environment_query_failure_is_unknown_and_only_404_is_absent() {
    use axum::{extract::Query, http::StatusCode, routing::get, Json, Router};
    use std::collections::HashMap;
    let app = Router::new().route(
        "/api/instances",
        get(|Query(params): Query<HashMap<String, String>>| async move {
            match params.get("instance_id").map(String::as_str) {
                Some("missing") => (StatusCode::NOT_FOUND, Json(serde_json::json!({}))),
                Some("outage") => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({"error":"internal secret"})),
                ),
                Some("running") => (
                    StatusCode::OK,
                    Json(serde_json::json!([{"id":"running","tenant_id":"t","status":"running"}])),
                ),
                _ => (StatusCode::OK, Json(serde_json::json!([]))),
            }
        }),
    );
    let upstream = TestUpstream::start(app).await;
    let tenant = &upstream.config.tenants[0];
    let clients = crate::clients::Clients::new().unwrap();
    let endpoint = &upstream.config.apiserver;
    for (id, status) in [
        ("missing", "absent"),
        ("outage", "unknown"),
        ("running", "running"),
        ("empty", "unknown"),
    ] {
        let result =
            crate::agent_view::environment_status(&clients, endpoint, tenant, id, "1").await;
        assert_eq!(result["environment_id"], id);
        assert_eq!(result["status"], status);
        assert!(!result.to_string().contains("internal secret"));
    }
}

#[tokio::test]
async fn publish_uses_existing_management_api_and_returns_assigned_version() {
    use axum::{routing::post, Json, Router};
    let app = Router::new().route("/templates",post(|headers:axum::http::HeaderMap,Json(value): Json<serde_json::Value>| async move {
        assert_eq!(headers["x-adx-auth"],"Bearer test-tenant-key");
        assert!(!headers.contains_key("authorization"));
        assert_eq!(value["name"],"app");
        assert!(value.get("version").is_none());
        assert_eq!(value["env"]["API_KEY"],"new-secret");
        assert_eq!(value["env"]["PASSWORD"],"********");
        Json(serde_json::json!({"template":{"name":"app","version":"3","env":{"API_KEY":"new-secret","PASSWORD":"********"}}}))
    }));
    let upstream = TestUpstream::start(app).await;
    let tenant = &upstream.config.tenants[0];
    let clients = crate::clients::Clients::new().unwrap();
    let endpoint = &upstream.config.agent_api;
    let target = crate::authorization::AuthorizedTenant {
        tenant_id: tenant.tenant_id.clone(),
    };
    let actor = admin();
    let draft = serde_json::json!({"name":"app","image":"app:3","isolation_runtime":"runc","resources":{"cpu_millis":100,"memory_mib":128},"env":{"API_KEY":"new-secret","PASSWORD":"********"}});
    let result = crate::agent_view::publish_version(
        &clients,
        endpoint,
        tenant,
        OperationContext {
            target: &target,
            actor: &actor,
        },
        "app",
        draft,
        Some("2"),
    )
    .await
    .unwrap_or_else(|error| panic!("{}", error.kind));
    assert_eq!(result["template"]["version"], "3");
    assert_eq!(result["template"]["env"]["API_KEY"], "new-secret");
    assert_eq!(result["template"]["env"]["PASSWORD"], "********");
}

#[tokio::test]
async fn alias_update_authenticates_and_preserves_rules_under_revision_check() {
    use axum::{routing::get, Json, Router};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let writes = Arc::new(AtomicUsize::new(0));
    let counter = writes.clone();
    use axum::http::HeaderMap;
    use serde_json::{json, Value};
    fn check_agent(headers: &HeaderMap) {
        assert_eq!(
            headers.get("x-adx-auth").and_then(|h| h.to_str().ok()),
            Some("Bearer test-tenant-key")
        );
        assert!(!headers.contains_key("authorization"));
    }
    let app = Router::new().route("/templates/app/aliases/stable",get(|headers: HeaderMap| async move {
        check_agent(&headers);
        Json(json!({"alias":{"config":{"tenant":"t","template":"app","alias":"stable","seed":"original",
            "versions":[{"version":"1","weight":100},{"version":"2","weight":0}],
            "rules":[{"pattern":"^canary.*$","version":"2"},{"pattern":"^other$","version":"1"}]},"revision":"rev-1"}}))
    }).put(move |headers: HeaderMap, Json(body): Json<Value>| { let counter = counter.clone(); async move {
        check_agent(&headers);
        let rules = match counter.fetch_add(1,Ordering::SeqCst) {
            0 => json!([{"pattern":"^canary.*$","version":"2"},{"pattern":"^other$","version":"1"}]),
            1 => json!([{"pattern":"^other$","version":"2"},{"pattern":"^(a|b)$","version":"1"}]),
            2 => json!([]),
            _ => panic!("unexpected alias write"),
        };
        assert_eq!(body,json!({"seed":"original","expected_revision":"rev-1",
          "versions":[{"version":"1","weight":80},{"version":"2","weight":20}],
          "rules":rules}));
        Json(json!({"alias":{"revision":"rev-2"}}))
    } }));
    let upstream = TestUpstream::start(app).await;
    let tenant = &upstream.config.tenants[0];
    let clients = crate::clients::Clients::new().unwrap();
    let endpoint = &upstream.config.agent_api;
    let target = crate::authorization::AuthorizedTenant {
        tenant_id: tenant.tenant_id.clone(),
    };
    let actor = admin();
    let mut input: crate::agent_view::AliasInput = serde_json::from_value(json!({
        "seed":"changed","expected_revision":"rev-1","versions":[{"version":"1","weight":80}]
    }))
    .unwrap();
    let save = async |input: &crate::agent_view::AliasInput| {
        crate::agent_view::update_alias(
            &clients,
            endpoint,
            tenant,
            OperationContext {
                target: &target,
                actor: &actor,
            },
            "app",
            "stable",
            input,
        )
        .await
        .map_err(|e| (e.status.as_u16(), e.kind))
    };
    assert_eq!(save(&input).await.unwrap_err(), (409, "seed_immutable"));
    input.seed = "original".into();
    input.expected_revision = Some("stale".into());
    assert_eq!(save(&input).await.unwrap_err(), (409, "revision_conflict"));
    input.expected_revision = Some("rev-1".into());
    assert_eq!(
        save(&input).await.unwrap_err(),
        (400, "alias_rule_version_required")
    );
    assert_eq!(writes.load(Ordering::SeqCst), 0);
    input.versions.push(adx_agent_core::alias::VersionWeight {
        version: "2".into(),
        weight: 20,
    });
    assert_eq!(save(&input).await.unwrap()["alias"]["revision"], "rev-2");
    let mut request = json!({"seed":"original","expected_revision":"rev-1","versions": input.versions, "rules":null});
    assert!(serde_json::from_value::<crate::agent_view::AliasInput>(request.clone()).is_err());
    for (rules, expected) in [
        (
            json!([{"pattern":"^unescaped+$","version":"2"}]),
            Some("invalid_alias_rules"),
        ),
        (
            json!([{"pattern":"^other$","version":"3"}]),
            Some("alias_rule_version_required"),
        ),
        (
            json!([{"pattern":"","version":"2"}]),
            Some("invalid_alias_rules"),
        ),
        (
            json!([{"pattern":"^other$","version":"2"},{"pattern":"^(a|b)$","version":"1"}]),
            None,
        ),
        (json!([]), None),
    ] {
        request["rules"] = rules;
        let input = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(save(&input).await.err().map(|e| e.1), expected);
    }
    assert_eq!(writes.load(Ordering::SeqCst), 3);
}

#[test]
fn platform_resume_decodes_envelope_and_preserves_fixed_identity() {
    use base64::Engine;
    let wire = serde_json::json!({"code":200,"message":"","data":base64::engine::general_purpose::STANDARD.encode(br#"{"environmentId":"env-a","state":"running"}"#)});
    let result = crate::agent_view::resume_result(wire, "env-a").unwrap();
    assert_eq!(result["environment_id"], "env-a");
    assert_eq!(result["status"], "running");
    let wrong = serde_json::json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(br#"{"environmentId":"env-b","state":"running"}"#)});
    assert!(crate::agent_view::resume_result(wrong, "env-a").is_err());
}

#[test]
fn deleting_binding_rejects_environment_access_but_allows_status() {
    let scope = binding_scope();
    let binding = serde_json::from_value(serde_json::json!({"scope":scope,"generation":"7","phase":"deleting","current":{"version":"1","environment_id":"env-a"}})).unwrap();
    assert_eq!(
        crate::agent_view::check_active_context(&binding, &scope, "7", ("current", "env-a")),
        Err("binding_deleting")
    );
    assert!(crate::agent_view::check_context(&binding, &scope, "7", ("current", "env-a")).is_ok());
}

#[test]
fn resume_rejection_preserves_platform_code_and_unknown_outcome() {
    let value = crate::agent_view::resume_rejection(
        serde_json::json!({"code":409,"message":"secret internal details", "error":{"code":"CONFLICT","outcome":"not_started","retry":"never"}}),
        "env-a",
    );
    assert_eq!(value["error"]["kind"], "conflict");
    assert_eq!(value["error"]["outcome"], "not_started");
    assert!(!value.to_string().contains("secret"));
    let value = crate::agent_view::resume_rejection(
        serde_json::json!({"error":{"code":"OUTCOME_UNKNOWN","outcome":"unknown","retry":"same_operation"}}),
        "env-a",
    );
    assert_eq!(value["error"]["kind"], "outcome_unknown");
    assert_eq!(value["environment_id"], "env-a");
}
