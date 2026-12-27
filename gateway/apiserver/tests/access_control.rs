#![allow(dead_code)]
//! HTTP boundary tests for policy-access publication, grant/revoke and view
//! routes: cross-tenant 404, request ID rules, and unknown outcomes after a
//! committed Coordinator call loses its response.
#[path = "support/http.rs"]
mod http;

use adx_apiserver::{
    clients::Clients, config::Config, contract, environment_service::EnvironmentService, http::Api,
};
use adx_protocol::control as pb;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

include!("support/create_fixture.rs");

fn auth(key: &str) -> Vec<(&str, String)> {
    vec![
        ("Authorization", format!("Bearer {key}")),
        ("Content-Type", "application/json".into()),
    ]
}

fn body_json(response: &hyper::Response<Vec<u8>>) -> Value {
    serde_json::from_slice(response.body()).expect("JSON response body")
}

#[tokio::test]
async fn access_view_returns_404_for_cross_tenant_reads() {
    let fixture = Fixture::new().await;
    fixture
        .state
        .access_tenants
        .lock()
        .unwrap()
        .insert("env-a".into(), "tenant".into());
    fixture.state.access_views.lock().unwrap().insert(
        "env-a".into(),
        pb::EnvironmentAccessView {
            environment_id: "env-a".into(),
            creation_request_id: "create-a".into(),
            revision: 2,
            policy_refs: vec![pb::AccessPolicyRef {
                id: "code-pr".into(),
                version: 1,
                expires_at_unix_ms: None,
            }],
            applied_revision: 0,
            state: pb::AccessUpdateState::Persisted as i32,
            runtime_identity: None,
        },
    );
    let path = "/api/environment/v1/environments/env-a/access";
    let owner = http::request(fixture.api.clone(), "GET", path, &auth(&"k".repeat(32)), "").await;
    assert_eq!(owner.status().as_u16(), 200, "{:?}", owner.body());
    assert_eq!(body_json(&owner)["revision"], 2);

    let foreign = http::request(
        fixture.api.clone(),
        "GET",
        path,
        &auth("foreign-key-00000000000000000000"),
        "",
    )
    .await;
    assert_eq!(foreign.status().as_u16(), 404, "{:?}", foreign.body());
    assert_eq!(body_json(&foreign)["error"]["code"], "NOT_FOUND");

    let admin = http::request(
        fixture.api.clone(),
        "GET",
        path,
        &auth("admin-detail-key-00000000000000000000"),
        "",
    )
    .await;
    assert_eq!(admin.status().as_u16(), 200, "{:?}", admin.body());
}

#[tokio::test]
async fn ordinary_and_inline_creates_keep_the_baseline_request_id_rule() {
    let admin = "admin-detail-key-00000000000000000000";
    for (name, body) in [
        (
            "job-plain",
            json!({"image":"tools:1","name":"job-plain"}).to_string(),
        ),
        (
            "job-inline",
            json!({
                "image":"tools:1","name":"job-inline",
                "access":{"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"}}]}}
            })
            .to_string(),
        ),
    ] {
        let fixture = Fixture::new().await;
        let mut headers = auth(admin);
        headers.push(("X-Request-Id", "job 42".into()));
        let response = http::request(
            fixture.api.clone(),
            "POST",
            "/api/environment/v1/environments",
            &headers,
            &body,
        )
        .await;
        assert_eq!(
            response.status().as_u16(),
            200,
            "{name}: {:?}",
            String::from_utf8_lossy(response.body())
        );
        assert_eq!(
            fixture.state.create_calls.load(Ordering::SeqCst),
            1,
            "{name}"
        );
    }
}

#[tokio::test]
async fn managed_create_rejects_request_ids_that_are_illegal_access_operation_ids() {
    let fixture = Fixture::new().await;
    let admin = "admin-detail-key-00000000000000000000";
    for request_id in ["job 42", "bad/id", "bad\\id", ".", ".."] {
        let mut headers = auth(admin);
        headers.push(("X-Request-Id", request_id.into()));
        let body = json!({
            "image":"tools:1",
            "name":"policy-create",
            "policyAccess":{"policyRefs":[]}
        })
        .to_string();
        let response = http::request(
            fixture.api.clone(),
            "POST",
            "/api/environment/v1/environments",
            &headers,
            &body,
        )
        .await;
        assert_eq!(
            response.status().as_u16(),
            400,
            "{request_id}: {:?}",
            String::from_utf8_lossy(response.body())
        );
        assert_eq!(body_json(&response)["error"]["outcome"], "not_started");
    }
    assert_eq!(fixture.state.create_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn grant_losing_its_committed_response_reports_unknown_and_view_shows_it() {
    let fixture = Fixture::new().await;
    let key = "k".repeat(32);
    fixture
        .state
        .access_error
        .store(tonic::Code::Unavailable as usize, Ordering::SeqCst);
    let path = "/api/environment/v1/environments/env-a/access:grant";
    let body = json!({
        "requestId":"grant-1",
        "creationRequestId":"create-1",
        "expectedRevision":1,
        "policyRef":"code-pr@1"
    })
    .to_string();
    let response = http::request(fixture.api.clone(), "POST", path, &auth(&key), &body).await;
    assert_eq!(response.status().as_u16(), 503, "{:?}", response.body());
    let value = body_json(&response);
    assert_eq!(value["error"]["outcome"], "unknown");
    assert_eq!(value["error"]["retry"], "same_operation");
    assert_eq!(value["error"]["operationId"], "grant-1");
    assert_eq!(fixture.state.access_grants.lock().unwrap().len(), 1);

    // The injected failure happened after the mock committed revision 2, so
    // the access view exposes the committed expected side.
    let view = http::request(
        fixture.api.clone(),
        "GET",
        "/api/environment/v1/environments/env-a/access",
        &auth(&key),
        "",
    )
    .await;
    assert_eq!(view.status().as_u16(), 200, "{:?}", view.body());
    let value = body_json(&view);
    assert_eq!(value["revision"], 2);
    assert_eq!(value["policyRefs"][0]["id"], "code-pr");
    assert_eq!(value["state"], "persisted");
}

#[tokio::test]
async fn access_changes_reject_illegal_request_ids_before_calling_the_coordinator() {
    let fixture = Fixture::new().await;
    let key = "k".repeat(32);
    for (path, request_id) in [
        (
            "/api/environment/v1/environments/env-a/access:grant",
            "bad/id",
        ),
        ("/api/environment/v1/environments/env-a/access:revoke", ".."),
        (
            "/api/environment/v1/environments/env-a/access:revoke",
            "bad\\id",
        ),
    ] {
        let body = json!({
            "requestId":request_id,
            "creationRequestId":"create-1",
            "expectedRevision":1,
            "policyRef":"code-pr@1"
        })
        .to_string();
        let response = http::request(fixture.api.clone(), "POST", path, &auth(&key), &body).await;
        assert_eq!(
            response.status().as_u16(),
            400,
            "{request_id}: {:?}",
            String::from_utf8_lossy(response.body())
        );
        let value = body_json(&response);
        assert_eq!(value["error"]["outcome"], "not_started");
    }
    assert!(fixture.state.access_grants.lock().unwrap().is_empty());
    assert!(fixture.state.access_revokes.lock().unwrap().is_empty());

    // A legal printable operation ID is echoed unchanged through the change.
    let path = "/api/environment/v1/environments/env-a/access:grant";
    let request_id = "op?x=1&y=2%3D";
    let body = json!({
        "requestId":request_id,
        "creationRequestId":"create-1",
        "expectedRevision":1,
        "policyRef":"code-pr@1"
    })
    .to_string();
    let response = http::request(fixture.api.clone(), "POST", path, &auth(&key), &body).await;
    assert_eq!(response.status().as_u16(), 201, "{:?}", response.body());
    let value = body_json(&response);
    assert_eq!(value["operationId"], request_id);
    assert_eq!(value["desiredRevision"], 2);
    assert_eq!(value["appliedRevision"], 0);
}

#[tokio::test]
async fn policy_publication_distinguishes_precheck_and_unknown_outcomes() {
    let fixture = Fixture::new().await;
    let key = "k".repeat(32);
    fixture
        .state
        .publish_error
        .store(tonic::Code::Unavailable as usize, Ordering::SeqCst);
    let body = json!({
        "id":"code-pr",
        "rules":[{
            "id":"create-pr",
            "match":{"scheme":"http","host":"code.example.com","port":80,"method":"POST","pathExact":"/repos/demo/app/pulls"}
        }]
    })
    .to_string();
    let response = http::request(
        fixture.api.clone(),
        "POST",
        "/api/access/v1/policies",
        &auth(&key),
        &body,
    )
    .await;
    assert_eq!(response.status().as_u16(), 503, "{:?}", response.body());
    let value = body_json(&response);
    assert_eq!(value["error"]["outcome"], "unknown");
    assert_eq!(fixture.state.publish_committed.load(Ordering::SeqCst), 1);

    let invalid = json!({"id":"CODE-PR","rules":[]}).to_string();
    let response = http::request(
        fixture.api.clone(),
        "POST",
        "/api/access/v1/policies",
        &auth(&key),
        &invalid,
    )
    .await;
    assert_eq!(response.status().as_u16(), 400, "{:?}", response.body());
    assert_eq!(body_json(&response)["error"]["outcome"], "not_started");
    assert_eq!(fixture.state.publish_committed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn policy_managed_create_rejects_reuse_of_unmanaged_environment() {
    let fixture = Fixture::new().await;
    let admin = "admin-detail-key-00000000000000000000";
    let mut headers = auth(admin);
    headers.push(("X-Request-Id", "create-plain".into()));
    let first = http::request(
        fixture.api.clone(),
        "POST",
        "/api/environment/v1/environments",
        &headers,
        &json!({"image":"tools:1","name":"policy-reuse"}).to_string(),
    )
    .await;
    assert_eq!(
        first.status().as_u16(),
        200,
        "{:?}",
        String::from_utf8_lossy(first.body())
    );

    let mut headers = auth(admin);
    headers.push(("X-Request-Id", "create-policy".into()));
    let response = http::request(
        fixture.api.clone(),
        "POST",
        "/api/environment/v1/environments",
        &headers,
        &json!({
            "image":"tools:1",
            "name":"policy-reuse",
            "policyAccess":{"policyRefs":[]}
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        response.status().as_u16(),
        409,
        "{:?}",
        String::from_utf8_lossy(response.body())
    );
    assert_eq!(body_json(&response)["error"]["code"], "CONFLICT");
    assert_eq!(fixture.state.create_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn policy_publication_accepts_a_body_near_the_core_budget() {
    let fixture = Fixture::new().await;
    let key = "k".repeat(32);
    let padding = adx_core::access_control::MAX_MONITOR_CONFIG_BYTES - r#"{"x":""}"#.len();
    let config = format!(r#"{{"x":"{}"}}"#, "a".repeat(padding));
    let path = format!(
        "/{}",
        "p".repeat(adx_core::access_control::MAX_PATH_BYTES - 1)
    );
    let mut body = String::from(r#"{"id":"near-limit","rules":["#);
    for index in 0..adx_core::access_control::MAX_RULES {
        if index > 0 {
            body.push(',');
        }
        body.push_str(&format!(
            r#"{{"id":"rule-{index}","match":{{"scheme":"http","host":"example.com","port":80,"pathExact":"{path}"}},"monitors":["#
        ));
        for monitor in 0..adx_core::access_control::MAX_MONITORS_PER_RULE {
            if monitor > 0 {
                body.push(',');
            }
            body.push_str(r#"{"name":"byte_budget","config":"#);
            body.push_str(&config);
            body.push('}');
        }
        body.push_str("]}");
    }
    body.push_str("]}");
    let limit = adx_core::access_control::MAX_POLICY_BODY_BYTES;
    assert!(
        body.len() <= limit,
        "fixture {} > budget {}",
        body.len(),
        limit
    );
    assert!(
        body.len() > limit * 9 / 10,
        "fixture should be near the budget: {} / {}",
        body.len(),
        limit
    );
    let response = http::request(
        fixture.api.clone(),
        "POST",
        "/api/access/v1/policies",
        &auth(&key),
        &body,
    )
    .await;
    assert_eq!(
        response.status().as_u16(),
        201,
        "{:?}",
        String::from_utf8_lossy(response.body())
    );
    let published = fixture.state.access_publishes.lock().unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(
        published[0].rules.len(),
        adx_core::access_control::MAX_RULES
    );
    assert_eq!(
        published[0].rules[0].monitors[0].config_json.len(),
        adx_core::access_control::MAX_MONITOR_CONFIG_BYTES
    );
}

#[tokio::test]
async fn removed_access_update_receipt_route_is_not_served() {
    let fixture = Fixture::new().await;
    let response = http::request(
        fixture.api.clone(),
        "GET",
        "/api/environment/v1/environments/env-a/access/updates/old-op",
        &auth(&"k".repeat(32)),
        "",
    )
    .await;
    assert_eq!(response.status().as_u16(), 404, "{:?}", response.body());
}
