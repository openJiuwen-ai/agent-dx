use adx_activator::transport::HttpEnvironment;
use adx_agent_core::environment::*;
use axum::{routing::get, Json, Router};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
fn credentials() -> std::collections::BTreeMap<String, String> {
    [("tenant".into(), TOKEN.into())].into()
}
const TOKEN: &str = "test-service-token-at-least-32-bytes";

#[tokio::test]
async fn empty_credentials_support_environment_lifecycle_and_backend_authentication() {
    use axum::http::{Method, StatusCode};
    use base64::Engine;
    let router = Router::new().fallback(|request: axum::extract::Request| async move {
        assert!(!request.headers().contains_key("authorization"));
        if request.uri().path().ends_with("/denied") {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"message":"authentication required"})),
            );
        }
        let body = if request.uri().path() == "/api/instances" {
            serde_json::json!([{"id":"adx-id","status":"running"}])
        } else if request.method() == Method::POST {
            serde_json::json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(
                r#"{"environmentId":"adx-id","status":"running"}"#
            )})
        } else {
            serde_json::json!({"code":200,"data":null})
        };
        (StatusCode::OK, Json(body))
    });
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        Default::default(),
        Duration::from_secs(2),
        None,
        true,
        None,
    )
    .unwrap();
    let create: CreateEnvironment = serde_json::from_value(serde_json::json!({
        "id":"adx-id", "tenant":"tenant", "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true, "entrypoint":[],
            "working_dir":"", "user":null, "env":{}, "resources":{"cpu_millis":1000,"memory_mib":128}, "service":[]
        }
    })).unwrap();
    assert_eq!(
        client.create(&create).await.unwrap().phase,
        EnvironmentPhase::Running
    );
    assert!(client.get("tenant", "adx-id").await.unwrap().unwrap().ready);
    assert_eq!(
        client.delete("tenant", "adx-id").await.unwrap().phase,
        EnvironmentPhase::Deleted
    );
    assert!(matches!(
        client.delete("tenant", "denied").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    task.abort();
}

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{address}"), task)
}
#[tokio::test]
async fn environment_client_rejects_mismatched_identity_and_never_replays_or_redirects() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let router = Router::new()
        .route(
            "/api/instances",
            get(move || {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Json(serde_json::json!([{ "id":"wrong-id", "status":"running" }]))
                }
            }),
        )
        .route(
            "/api/environment/v1/environments/adx-id",
            axum::routing::delete(|| async { axum::response::Redirect::temporary("/wrong-place") }),
        );
    let (url, task) = serve(router).await;
    assert!(HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        false,
        None
    )
    .is_err());
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    assert!(matches!(
        client.get("tenant", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        client.delete("tenant", "adx-id").await,
        Err(EnvironmentError::OutcomeUnknown(_))
    ));
    task.abort();
}

#[tokio::test]
async fn environment_connect_failure_is_unavailable_even_for_writes() {
    // Release a listener immediately so the connect is refused before HTTP submission.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    let create: CreateEnvironment = serde_json::from_value(serde_json::json!({
        "id":"adx-id", "tenant":"tenant", "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true, "entrypoint":[],
            "working_dir":"", "user":null, "env":{}, "resources":{"cpu_millis":1000,"memory_mib":128}, "service":[]
        }
    })).unwrap();
    let result = client.create(&create).await;
    assert!(
        matches!(result, Err(EnvironmentError::Unavailable(_))),
        "unexpected create result: {result:?}"
    );
    assert!(matches!(
        client.delete("tenant", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    assert!(matches!(
        client.get("tenant", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
}

#[tokio::test]
async fn lost_http_reply_is_unknown_only_for_writes() {
    use tokio::io::AsyncReadExt;
    for write in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 4096];
            assert!(socket.read(&mut bytes).await.unwrap() > 0);
            // The peer received the request, then lost the reply.
        });
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        if write {
            assert!(matches!(
                client.delete("tenant", "adx-id").await,
                Err(EnvironmentError::OutcomeUnknown(_))
            ));
        } else {
            assert!(matches!(
                client.get("tenant", "adx-id").await,
                Err(EnvironmentError::Unavailable(_))
            ));
        }
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn environment_create_uses_the_callers_remaining_deadline() {
    let calls = Arc::new(AtomicUsize::new(0));
    let received = Arc::new(std::sync::Mutex::new(None));
    let count = calls.clone();
    let seen = received.clone();
    let (url, task) = serve(Router::new().route(
        "/api/environment/v1/environments",
        axum::routing::post(move |Json(body): Json<serde_json::Value>| {
            let count = count.clone();
            let seen = seen.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                *seen.lock().unwrap() = Some(body);
                tokio::time::sleep(Duration::from_secs(2)).await;
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            }
        }),
    ))
    .await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(5),
        None,
        true,
        None,
    )
    .unwrap();
    let deadline = adx_agent_core::unix_time_millis() + 250;
    let body = serde_json::json!({
        "id":"adx-id", "tenant":"tenant", "deadline_unix_ms":deadline, "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true, "entrypoint":[],
            "working_dir":"", "user":null, "env":{}, "resources":{"cpu_millis":1000,"memory_mib":128}, "service":[]
        }
    });
    let create: CreateEnvironment = serde_json::from_value(body.clone()).unwrap();
    let started = std::time::Instant::now();
    assert!(matches!(
        client.create(&create).await,
        Err(EnvironmentError::OutcomeUnknown(_))
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        received.lock().unwrap().as_ref().unwrap()["createTimeoutSeconds"],
        5
    );
    let mut expired = body;
    expired["deadline_unix_ms"] =
        serde_json::json!(adx_agent_core::unix_time_millis().saturating_sub(1));
    let expired: CreateEnvironment = serde_json::from_value(expired).unwrap();
    assert!(matches!(
        client.create(&expired).await,
        Err(EnvironmentError::Unavailable(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn apiserver_contract_preserves_identity_tenant_credentials_and_idempotency() {
    use axum::{
        extract::Query,
        http::HeaderMap,
        routing::{delete, post},
    };
    use base64::Engine;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = seen.clone();
    let router = Router::new()
        .route("/api/environment/v1/environments", post(move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
            let capture = capture.clone();
            async move {
                assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
                assert_eq!(body["namespace"], "adx");
                assert_eq!(body["name"], "id");
                assert_eq!(body["image"], "app:1");
                assert_eq!(body["runtime"], "runc");
                assert_eq!(body["cpu"], 1000);
                assert_eq!(body["memory"], 128);
                assert_eq!(body["inheritEntrypoint"], true);
                assert!(body.get("network").is_none());
                assert_eq!(body["env"]["MODEL_KEY"], "test-model-key");
                assert!(body.get("tenant").is_none());
                capture.lock().unwrap().push((headers["x-request-id"].to_str().unwrap().to_string(), body));
                Json(serde_json::json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(
                    r#"{"environmentId":"adx-id","status":"running"}"#
                )}))
            }
        }))
        .route("/api/instances", get(|headers: HeaderMap, Query(query): Query<std::collections::HashMap<String, String>>| async move {
            assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
            assert_eq!(query.len(), 1);
            assert_eq!(query["instance_id"], "adx-id");
            Json(serde_json::json!([{
                "id":"adx-id", "tenant_id":"tenant", "status":"running", "runtime_id":"adx-id-7"
            }]))
        }))
        .route("/api/environment/v1/environments/adx-id", delete(|headers: HeaderMap| async move {
            assert!(headers["x-request-id"].to_str().unwrap().starts_with("activator-delete-"));
            Json(serde_json::json!({"code":200,"data":null}))
        }));
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(5),
        None,
        true,
        None,
    )
    .unwrap();
    let mut create: CreateEnvironment = serde_json::from_value(serde_json::json!({
        "id":"adx-id", "tenant":"tenant", "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true, "entrypoint":[],
            "working_dir":"", "user":null, "env":{"MODEL_KEY":"test-model-key"}, "resources":{"cpu_millis":1000,"memory_mib":128}, "service":[]
        }
    })).unwrap();
    assert_eq!(
        client.create(&create).await.unwrap().phase,
        EnvironmentPhase::Running
    );
    create.deadline_unix_ms = Some(adx_agent_core::unix_time_millis() + 1000);
    assert_eq!(client.create(&create).await.unwrap().id, "adx-id");
    {
        let calls = seen.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
    }
    let observed = client.get("tenant", "adx-id").await.unwrap().unwrap();
    assert!(observed.ready);
    assert_eq!(observed.runtime_id.as_deref(), Some("adx-id-7"));
    assert_eq!(
        client.delete("tenant", "adx-id").await.unwrap().phase,
        EnvironmentPhase::Deleted
    );
    assert!(matches!(
        client.get("unconfigured", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    task.abort();
}

#[tokio::test]
async fn apiserver_delete_absence_is_explicit_not_found() {
    let (url, task) =
        serve(Router::new().fallback(|| async { axum::http::StatusCode::NOT_FOUND })).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    assert!(matches!(
        client.delete("tenant", "adx-id").await,
        Err(EnvironmentError::NotFound)
    ));
    task.abort();
}

#[tokio::test]
async fn environment_get_requires_authoritative_not_found() {
    use adx_activator::Activator;
    use adx_agent_core::{Scope, TemplateDraft, TemplateRef};
    use adx_agent_store::{AgentState, MemoryRepository};
    use axum::{
        http::{Method, StatusCode},
        response::IntoResponse,
    };
    use base64::{engine::general_purpose::STANDARD, Engine};
    use std::{collections::BTreeSet, sync::Mutex};
    let absent = serde_json::json!({
        "code": 404, "message": "Environment not found", "data": null,
        "error": {
            "code": "NOT_FOUND", "retry": "never", "outcome": "terminal",
            "requestId": "read-1", "environmentId": "adx-id"
        }
    });
    let mut cases = vec![
        ("empty", String::new(), false),
        ("plain", "404 page not found".into(), false),
        ("malformed", "{invalid json".into(), false),
        (
            "unstructured",
            serde_json::json!({"code":404}).to_string(),
            false,
        ),
        ("authoritative", absent.to_string(), true),
    ];
    for (name, field, value) in [
        ("wrong identity", "environmentId", "another-id"),
        ("wrong error code", "code", "PERMISSION_DENIED"),
        ("uncertain outcome", "outcome", "unknown"),
        ("retryable", "retry", "same_operation"),
    ] {
        let mut body = absent.clone();
        body["error"][field] = value.into();
        cases.push((name, body.to_string(), false));
    }
    for field in ["environmentId", "code", "retry", "outcome"] {
        let mut body = absent.clone();
        body["error"].as_object_mut().unwrap().remove(field);
        cases.push((field, body.to_string(), false));
    }
    for code in [
        serde_json::json!(200),
        serde_json::json!("404"),
        serde_json::Value::Null,
    ] {
        let mut body = absent.clone();
        body["code"] = code;
        cases.push(("invalid HTTP code envelope", body.to_string(), false));
    }
    // Even a valid absence envelope must pass the existing response size limit.
    let mut oversized = absent.clone();
    oversized["message"] = "x".repeat(adx_agent_core::limits::HTTP_JSON_BYTES).into();
    cases.push(("oversized", oversized.to_string(), false));
    for (name, body, confirmed) in cases {
        let reject_create = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let reject = reject_create.clone();
        let original = Arc::new(Mutex::new("adx-id".to_string()));
        let created = Arc::new(Mutex::new(BTreeSet::new()));
        let writes = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
        let (old, executions, counts) = (original.clone(), created.clone(), writes.clone());
        let (url, task) = serve(
            Router::new().fallback(move |request: axum::extract::Request| {
                let reject = reject.clone();
                let (old, executions, counts, body) = (
                    old.clone(),
                    executions.clone(),
                    counts.clone(),
                    body.clone(),
                );
                async move {
                    if request.method() == Method::POST && reject.load(Ordering::SeqCst) {
                        return (StatusCode::NOT_FOUND, body).into_response();
                    }
                    if request.method() == Method::POST {
                        let input: serde_json::Value = serde_json::from_slice(
                            &axum::body::to_bytes(request.into_body(), usize::MAX)
                                .await
                                .unwrap(),
                        )
                        .unwrap();
                        let id = format!(
                            "{}-{}",
                            input["namespace"].as_str().unwrap(),
                            input["name"].as_str().unwrap()
                        );
                        executions.lock().unwrap().insert(id.clone());
                        counts.0.fetch_add(1, Ordering::SeqCst);
                        return Json(serde_json::json!({"code":200, "data":STANDARD.encode(
                            serde_json::json!({"environmentId":id,"status":"running"}).to_string()
                        )}))
                        .into_response();
                    }
                    if request.method() == Method::DELETE {
                        if request
                            .uri()
                            .path()
                            .starts_with("/api/environment/v1/volume-owners/")
                        {
                            return Json(serde_json::json!({"code":200,"data":null}))
                                .into_response();
                        }
                        let id = request.uri().path().rsplit('/').next().unwrap();
                        assert!(executions.lock().unwrap().remove(id));
                        counts.1.fetch_add(1, Ordering::SeqCst);
                        return Json(serde_json::json!({"code":200,"data":null})).into_response();
                    }
                    let query =
                        reqwest::Url::parse(&format!("http://localhost{}", request.uri())).unwrap();
                    let id = query
                        .query_pairs()
                        .find(|(key, _)| key == "instance_id")
                        .unwrap()
                        .1;
                    let original = old.lock().unwrap().clone();
                    if id == original {
                        return (StatusCode::NOT_FOUND, body.replace("adx-id", &original))
                            .into_response();
                    }
                    if executions.lock().unwrap().contains(id.as_ref()) {
                        return Json(serde_json::json!([{"id":id,"status":"running"}]))
                            .into_response();
                    }
                    (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({
                            "code":404,"message":"Environment not found","data":null,
                            "error":{
                                "code":"NOT_FOUND","retry":"never","outcome":"terminal",
                                "requestId":"read-1","environmentId":id
                            }
                        })),
                    )
                        .into_response()
                }
            }),
        )
        .await;
        let client = Arc::new(
            HttpEnvironment::new(
                &url,
                credentials(),
                Duration::from_secs(1),
                None,
                true,
                None,
            )
            .unwrap(),
        );
        let draft: TemplateDraft = serde_json::from_value(serde_json::json!({
            "name":"app", "image":"app:1", "isolation_runtime":"runc",
            "resources":{"cpu_millis":1000,"memory_mib":128},
            "service":[{"protocol":"http","port":8080}]
        }))
        .unwrap();
        let create = CreateEnvironment {
            id: "adx-id".into(),
            tenant: "tenant".into(),
            execution: ExecutionSpec::from(&draft.with_version("1".into())),
            deadline_unix_ms: None,
            creation_attempt: 0,
        };
        let rejected = client.create(&create).await;
        if confirmed {
            assert!(
                matches!(rejected, Err(EnvironmentError::NotFound)),
                "{name}: {rejected:?}"
            );
        } else {
            assert!(
                matches!(rejected, Err(EnvironmentError::OutcomeUnknown(_))),
                "{name}: {rejected:?}"
            );
        }
        reject_create.store(false, Ordering::SeqCst);
        let result = client.get("tenant", "adx-id").await;
        let activator = Activator::new(
            AgentState::new(Arc::new(MemoryRepository::default())),
            client,
        );
        let published = activator.publish("tenant", &draft).await.unwrap();
        let scope = Scope {
            tenant: "tenant".into(),
            template: "app".into(),
            template_ref: TemplateRef::Version(published.version),
            binding_id: "binding".into(),
        };
        let deadline = adx_agent_core::unix_time_millis() + 10_000;
        activator.activate(&scope, None, deadline).await.unwrap();
        let before = activator.binding(&scope).await.unwrap();
        assert!(before.creation_attempts[&before.current.environment_id].acknowledged);
        assert!(before.secondary.is_none());
        *original.lock().unwrap() = before.current.environment_id.clone();
        writes.0.store(0, Ordering::SeqCst);
        let activation = activator
            .activate_with_cache(&scope, None, deadline, true)
            .await;
        let after = activator.binding(&scope).await.unwrap();
        if confirmed {
            assert_eq!(result, Ok(None), "{name}");
            activation.unwrap();
            assert_ne!(after.current.environment_id, before.current.environment_id);
            assert_eq!(
                after.secondary.as_ref().unwrap().environment.environment_id,
                before.current.environment_id
            );
            assert_eq!(writes.0.load(Ordering::SeqCst), 1);
            assert_eq!(writes.1.load(Ordering::SeqCst), 0);
            activator.reconcile_binding(&scope, deadline).await.unwrap();
            let cleaned = activator.binding(&scope).await.unwrap();
            assert!(cleaned.secondary.is_none());
            assert_eq!(cleaned.current, after.current);
            assert_eq!(writes.0.load(Ordering::SeqCst), 1);
            assert_eq!(writes.1.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(writes.0.load(Ordering::SeqCst), 0, "{name}: Create");
            assert_eq!(writes.1.load(Ordering::SeqCst), 0, "{name}: Delete");
            assert_eq!(after, before, "{name}: Binding changed");
            assert!(after.secondary.is_none(), "{name}: secondary created");
            assert!(
                matches!(activation, Err(adx_activator::Error::Unavailable(_))),
                "{name}: {activation:?}"
            );
            assert!(
                matches!(result, Err(EnvironmentError::Unavailable(_))),
                "{name}: {result:?}"
            );
        }
        task.abort();
    }
}

#[tokio::test]
async fn tenant_keys_are_selected_without_forwarding_tenant_query() {
    use axum::{extract::Query, http::HeaderMap};
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (url, task) = serve(Router::new().route(
        "/api/instances",
        get(
            move |headers: HeaderMap,
                  Query(query): Query<std::collections::BTreeMap<String, String>>| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(query.len(), 1);
                    let id = query.get("instance_id").unwrap();
                    assert_eq!(headers["authorization"], format!("Bearer key-{id}"));
                    Json(serde_json::json!([{"id":id,"status":"running"}]))
                }
            },
        ),
    ))
    .await;
    let client = HttpEnvironment::new(
        &url,
        [
            ("a".into(), "key-adx-a".into()),
            ("b".into(), "key-adx-b".into()),
        ]
        .into(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    for tenant in ["a", "b"] {
        let value = client
            .get(tenant, &format!("adx-{tenant}"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.tenant, tenant);
        assert!(value.ready);
    }
    assert!(matches!(
        client.delete("unknown", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    task.abort();
}

#[tokio::test]
async fn invalid_or_incomplete_write_success_is_never_confirmed() {
    use axum::routing::delete;
    for body in [
        serde_json::json!({"code":200}),
        serde_json::json!({"code":200,"data":{}}),
        serde_json::json!({"code":503,"data":null}),
    ] {
        let (url, task) = serve(Router::new().route(
            "/api/environment/v1/environments/adx-id",
            delete(move || {
                let body = body.clone();
                async move { Json(body) }
            }),
        ))
        .await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        assert!(matches!(
            client.delete("tenant", "adx-id").await,
            Err(EnvironmentError::OutcomeUnknown(_))
        ));
        task.abort();
    }
}

#[tokio::test]
async fn forbidden_queries_do_not_become_absence_or_leak_server_details() {
    use axum::http::StatusCode;
    let (url, task) = serve(
        Router::new().fallback(|| async { (StatusCode::FORBIDDEN, "private upstream detail") }),
    )
    .await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    assert_eq!(
        client.get("tenant", "adx-id").await.unwrap_err(),
        EnvironmentError::Unavailable("API Server permission denied".into())
    );
    assert!(matches!(
        client.delete("tenant", "adx-id").await,
        Err(EnvironmentError::Unavailable(_))
    ));
    task.abort();
}

#[tokio::test]
async fn pause_posts_the_checkpoint_budget_with_a_prefixed_idempotency_key() {
    use axum::{http::HeaderMap, routing::post};
    use base64::{engine::general_purpose::STANDARD, Engine};
    let seen = Arc::new(std::sync::Mutex::new(None));
    let capture = seen.clone();
    let router = Router::new().route(
        "/api/environment/v1/environments/adx-id/pause",
        post(move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
            let capture = capture.clone();
            async move {
                assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
                let request_id = headers["x-adx-request-id"].to_str().unwrap().to_string();
                assert!(
                    request_id.starts_with("pause-activator-"),
                    "pause idempotency key must carry the pause- prefix: {request_id}"
                );
                assert_eq!(body, serde_json::json!({"timeoutSeconds":300}));
                assert!(body.get("retention").is_none());
                *capture.lock().unwrap() = Some(request_id);
                Json(serde_json::json!({"code":200,"data":STANDARD.encode(
                    r#"{"environmentId":"adx-id","snapshotId":"pause-activator-x","size":1024,"state":"paused","expiresAt":null}"#
                )}))
            }
        }),
    );
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(5),
        None,
        true,
        None,
    )
    .unwrap();
    let observed = client.pause("tenant", "adx-id", 300).await.unwrap();
    assert_eq!(observed.id, "adx-id");
    assert_eq!(observed.phase, EnvironmentPhase::Paused);
    assert!(!observed.ready);
    // Replaying the same tenant/id reuses the deterministic operation identity.
    let first = seen.lock().unwrap().clone().unwrap();
    client.pause("tenant", "adx-id", 300).await.unwrap();
    assert_eq!(seen.lock().unwrap().as_ref().unwrap(), &first);
    let candidate = format!("{first}-a0");
    for _ in 0..2 {
        client
            .pause_candidate("tenant", "adx-id", 300)
            .await
            .unwrap();
        assert_eq!(seen.lock().unwrap().as_ref().unwrap(), &candidate);
    }
    task.abort();
}

#[tokio::test]
async fn explicit_pauses_of_one_environment_use_distinct_operation_identities() {
    use axum::{http::HeaderMap, routing::post};
    use base64::{engine::general_purpose::STANDARD, Engine};
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = seen.clone();
    let router = Router::new().route(
        "/api/environment/v1/environments/adx-id/pause",
        post(
            move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                let capture = capture.clone();
                async move {
                    assert_eq!(body, serde_json::json!({"timeoutSeconds":30}));
                    capture
                        .lock()
                        .unwrap()
                        .push(headers["x-adx-request-id"].to_str().unwrap().to_string());
                    Json(serde_json::json!({"code":200,"data":STANDARD.encode(
                        r#"{"environmentId":"adx-id","state":"paused"}"#
                    )}))
                }
            },
        ),
    );
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(5),
        None,
        true,
        None,
    )
    .unwrap();
    // The platform accepts an operation identity once per state transition, so a pause
    // that follows a resume must not repeat the identity of the earlier pause.
    client
        .pause_with_new_identity("tenant", "adx-id", 30)
        .await
        .unwrap();
    client
        .pause_with_new_identity("tenant", "adx-id", 30)
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_ne!(seen[0], seen[1]);
    for id in seen.iter() {
        let identifier = id.strip_prefix("pause-").expect("platform pause prefix");
        assert!(identifier.starts_with("activator-"), "{id}");
        assert!(identifier.len() <= 128, "{id}");
        assert!(
            identifier
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte)),
            "{id}"
        );
    }
    // The deterministic pause keeps one identity, for replays of the same operation.
    assert_eq!(
        adx_activator::environment_request::pause_operation_id("tenant", "adx-id").unwrap(),
        adx_activator::environment_request::pause_operation_id("tenant", "adx-id").unwrap()
    );
    task.abort();
}

#[tokio::test]
async fn pause_failure_statuses_map_to_structured_environment_errors() {
    use axum::http::StatusCode;
    for (status, kind) in [
        (StatusCode::BAD_REQUEST, "invalid"),
        // A pause is a write: a missing target is unknown, not confirmed absence, so the
        // orchestrator re-queries the original ID and converges on the next pass.
        (StatusCode::NOT_FOUND, "outcome_unknown"),
        (StatusCode::UNAUTHORIZED, "unavailable"),
        (StatusCode::FORBIDDEN, "unavailable"),
        (StatusCode::CONFLICT, "conflict"),
        (StatusCode::NOT_IMPLEMENTED, "unsupported"),
        (StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown"),
    ] {
        let (url, task) = serve(Router::new().fallback(move || async move { (status, "") })).await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        let error = client.pause("tenant", "adx-id", 1).await.unwrap_err();
        let ok = match kind {
            "invalid" => matches!(error, EnvironmentError::Invalid(_)),
            "unavailable" => matches!(error, EnvironmentError::Unavailable(_)),
            "conflict" => matches!(error, EnvironmentError::Conflict(_)),
            "unsupported" => matches!(error, EnvironmentError::Unsupported(_)),
            _ => matches!(error, EnvironmentError::OutcomeUnknown(_)),
        };
        assert!(ok, "{status}: {error:?}");
        task.abort();
    }
}

#[tokio::test]
async fn pause_rejects_timeout_seconds_outside_the_api_bound() {
    // The trait method is pub: an unbounded budget must be rejected at the entry,
    // not forwarded to the Platform as a multi-year capture or wrapped in an
    // overflowing Duration add. Bounds mirror the API Server pause contract.
    let (url, task) = serve(Router::new().fallback(|| async { axum::http::StatusCode::OK })).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(1),
        None,
        true,
        None,
    )
    .unwrap();
    for budget in [0_u64, 3601] {
        assert!(
            matches!(
                client.pause("tenant", "adx-id", budget).await,
                Err(EnvironmentError::Invalid(_))
            ),
            "budget {budget} must be rejected before any request is sent"
        );
    }
    task.abort();
}

#[tokio::test]
async fn pause_client_waits_for_publication_after_the_capture_budget() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let router = Router::new().fallback(|Json(input): Json<serde_json::Value>| async move {
        assert_eq!(input["timeoutSeconds"], 1);
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        Json(serde_json::json!({
            "code": 200,
            "data": STANDARD.encode(r#"{"environmentId":"adx-id","state":"paused"}"#)
        }))
    });
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_millis(50),
        None,
        true,
        None,
    )
    .unwrap();
    let result = client.pause("tenant", "adx-id", 1).await.unwrap();
    assert_eq!(result.phase, EnvironmentPhase::Paused);
    task.abort();
}

#[tokio::test]
async fn resume_posts_a_prefixed_idempotency_key_and_requires_committed_running() {
    use axum::{http::HeaderMap, routing::post};
    use base64::{engine::general_purpose::STANDARD, Engine};
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = seen.clone();
    let router = Router::new().route(
        "/api/environment/v1/environments/adx-id/resume",
        post(move |headers: HeaderMap| {
            let capture = capture.clone();
            async move {
                assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
                capture
                    .lock()
                    .unwrap()
                    .push(headers["x-adx-request-id"].to_str().unwrap().to_string());
                Json(serde_json::json!({"code":200,"data":STANDARD.encode(
                    r#"{"environmentId":"adx-id","state":"running"}"#
                )}))
            }
        }),
    );
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        credentials(),
        Duration::from_secs(5),
        None,
        true,
        None,
    )
    .unwrap();
    let observed = client.resume("tenant", "adx-id").await.unwrap();
    assert_eq!(observed.id, "adx-id");
    assert_eq!(observed.phase, EnvironmentPhase::Running);
    assert!(observed.ready);
    client.resume("tenant", "adx-id").await.unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(
        seen[0].starts_with("resume-activator-"),
        "Platform requires the resume- prefix on x-adx-request-id: {}",
        seen[0]
    );
    assert_eq!(
        seen[0], seen[1],
        "retries replay the same operation identity"
    );
    task.abort();
}

#[tokio::test]
async fn resume_failure_statuses_map_to_structured_environment_errors() {
    use axum::http::StatusCode;
    for (status, kind) in [
        (StatusCode::BAD_REQUEST, "invalid"),
        // The Activator confirms the Environment before sending the request, so an
        // explicit missing target is a definite rejection, not an unknown outcome.
        (StatusCode::NOT_FOUND, "conflict"),
        (StatusCode::UNAUTHORIZED, "unavailable"),
        (StatusCode::FORBIDDEN, "unavailable"),
        (StatusCode::CONFLICT, "conflict"),
        (StatusCode::NOT_IMPLEMENTED, "unsupported"),
        (StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown"),
    ] {
        let (url, task) = serve(Router::new().fallback(move || async move { (status, "") })).await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        let error = client.resume("tenant", "adx-id").await.unwrap_err();
        let ok = match kind {
            "invalid" => matches!(error, EnvironmentError::Invalid(_)),
            "unavailable" => matches!(error, EnvironmentError::Unavailable(_)),
            "conflict" => matches!(error, EnvironmentError::Conflict(_)),
            "unsupported" => matches!(error, EnvironmentError::Unsupported(_)),
            _ => matches!(error, EnvironmentError::OutcomeUnknown(_)),
        };
        assert!(ok, "{status}: {error:?}");
        task.abort();
    }
}

#[tokio::test]
async fn resume_success_that_is_not_the_committed_running_state_is_unknown() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    for payload in [
        // Running was not committed.
        r#"{"environmentId":"adx-id","state":"paused"}"#,
        // Another Environment answered.
        r#"{"environmentId":"adx-other","state":"running"}"#,
    ] {
        let router = Router::new().fallback(move || async move {
            Json(serde_json::json!({"code":200,"data":STANDARD.encode(payload)}))
        });
        let (url, task) = serve(router).await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        assert!(
            matches!(
                client.resume("tenant", "adx-id").await,
                Err(EnvironmentError::OutcomeUnknown(_))
            ),
            "{payload}"
        );
        task.abort();
    }
}

#[tokio::test]
async fn instance_reads_return_the_platform_failure_and_reject_a_malformed_one() {
    use axum::routing::get;
    for (failure, expected) in [
        (
            // Field names are those of the Platform instance view.
            serde_json::json!({"reason":"OomKilled","exit_code":137,"message":"out of memory"}),
            Ok(adx_core::RuntimeFailure {
                probe_failure: None,
                reason: adx_core::RuntimeFailureReason::OomKilled,
                exit_code: Some(137),
                message: "out of memory".into(),
                quota: None,
            }),
        ),
        // Present but not a Platform failure record.
        (
            serde_json::json!({"reason":"SomethingNew"}),
            Err(EnvironmentError::Unavailable(
                "invalid API Server instance failure".into(),
            )),
        ),
    ] {
        let row = failure.clone();
        let router = Router::new().route(
            "/api/instances",
            get(move || {
                let row = row.clone();
                async move {
                    Json(serde_json::json!([{
                        "id":"adx-id", "tenant_id":"tenant", "status":"failed", "failure":row
                    }]))
                }
            }),
        );
        let (url, task) = serve(router).await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        let observed = client.get("tenant", "adx-id").await;
        match expected {
            Ok(failure) => {
                let observed = observed.unwrap().unwrap();
                assert_eq!(observed.phase, EnvironmentPhase::Failed);
                assert!(!observed.ready);
                assert_eq!(observed.failure, Some(failure));
            }
            Err(error) => assert_eq!(observed, Err(error)),
        }
        task.abort();
    }
}

#[tokio::test]
async fn volume_management_explicit_refusals_keep_deterministic_errors() {
    use adx_agent_core::volumes::{VolumeSource, VolumeSpec};
    use axum::http::StatusCode;
    let spec = VolumeSpec {
        id: "workspace".into(),
        source: VolumeSource::Directory {
            storage_domain: "sfs".into(),
            path: "workspaces/user".into(),
        },
        access_mode: Default::default(),
        create_if_missing: false,
        create_options: None,
    };
    for status in [
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::NOT_FOUND,
    ] {
        let (url, task) = serve(
            Router::new().fallback(move || async move { (status, "private upstream detail") }),
        )
        .await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        for result in [
            client
                .ensure_volume("tenant", "adx-owner", &spec)
                .await
                .map(|_| ()),
            client.release_volumes("tenant", "adx-owner").await,
        ] {
            if status == StatusCode::NOT_FOUND {
                assert_eq!(result, Err(EnvironmentError::NotFound));
            } else {
                assert!(
                    matches!(result, Err(EnvironmentError::Invalid(_))),
                    "{result:?}"
                );
                assert!(!result
                    .unwrap_err()
                    .to_string()
                    .contains("private upstream detail"));
            }
        }
        task.abort();
    }
}

#[tokio::test]
async fn volume_ensure_identity_conflict_is_distinct_from_a_missing_uid() {
    use adx_agent_core::volumes::{VolumeSource, VolumeSpec};
    use base64::{engine::general_purpose::STANDARD, Engine};
    let spec = VolumeSpec {
        id: "workspace".into(),
        source: VolumeSource::Directory {
            storage_domain: "sfs".into(),
            path: "workspaces/user".into(),
        },
        access_mode: Default::default(),
        create_if_missing: false,
        create_options: None,
    };
    for (value, conflict) in [
        (
            serde_json::json!({"uid":"uid", "spec":{"tenant_id":"other", "id":"workspace"}}),
            true,
        ),
        (
            serde_json::json!({"uid":"uid", "spec":{"tenant_id":"tenant", "id":"other"}}),
            true,
        ),
        (
            serde_json::json!({"spec":{"tenant_id":"tenant", "id":"workspace"}}),
            false,
        ),
    ] {
        let encoded = STANDARD.encode(serde_json::to_vec(&value).unwrap());
        let (url, task) = serve(Router::new().fallback(move || {
            let encoded = encoded.clone();
            async move { Json(serde_json::json!({"code":200,"data":encoded})) }
        }))
        .await;
        let client = HttpEnvironment::new(
            &url,
            credentials(),
            Duration::from_secs(1),
            None,
            true,
            None,
        )
        .unwrap();
        let result = client.ensure_volume("tenant", "adx-owner", &spec).await;
        if conflict {
            assert!(
                matches!(result, Err(EnvironmentError::Conflict(_))),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(result, Err(EnvironmentError::OutcomeUnknown(_))),
                "{result:?}"
            );
        }
        task.abort();
    }
}

#[tokio::test]
async fn delegated_service_token_authenticates_dynamic_tenants_without_static_keys() {
    use axum::http::{HeaderMap, Method, StatusCode};
    use base64::Engine;
    let router = Router::new().fallback(|headers: HeaderMap, request: axum::extract::Request| async move {
        assert!(!headers.contains_key("authorization"));
        assert_eq!(
            headers.get_all("x-adx-agent-authorization").iter().count(),
            1
        );
        assert_eq!(
            headers["x-adx-agent-authorization"],
            format!("Bearer {TOKEN}")
        );
        assert_eq!(headers["x-adx-tenant"], "dynamic-tenant-1");
        let body = if request.uri().path() == "/api/instances" {
            serde_json::json!([{"id":"adx-id","status":"running"}])
        } else if request.method() == Method::POST {
            serde_json::json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(
                r#"{"environmentId":"adx-id","status":"running"}"#
            )})
        } else {
            serde_json::json!({"code":200,"data":null})
        };
        (StatusCode::OK, Json(body))
    });
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        Default::default(),
        Duration::from_secs(2),
        None,
        true,
        None,
    )
    .unwrap()
    .with_service_token(TOKEN.into())
    .unwrap();
    let create: CreateEnvironment = serde_json::from_value(serde_json::json!({
        "id":"adx-id", "tenant":"dynamic-tenant-1", "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true, "entrypoint":[],
            "working_dir":"", "user":null, "env":{}, "resources":{"cpu_millis":1000,"memory_mib":128}, "service":[]
        }
    }))
    .unwrap();
    assert_eq!(
        client.create(&create).await.unwrap().phase,
        EnvironmentPhase::Running
    );
    assert!(
        client
            .get("dynamic-tenant-1", "adx-id")
            .await
            .unwrap()
            .unwrap()
            .ready
    );
    client
        .update_snapshot_reference("dynamic-tenant-1", "snap-1", &SnapshotChange::Retire)
        .await
        .unwrap();
    assert_eq!(
        client
            .delete("dynamic-tenant-1", "adx-id")
            .await
            .unwrap()
            .phase,
        EnvironmentPhase::Deleted
    );
    task.abort();
}

#[tokio::test]
async fn delegated_service_token_preserves_unicode_and_percent_tenants_over_http() {
    use axum::http::{HeaderMap, StatusCode};
    use std::sync::{Arc, Mutex};

    let observed: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = observed.clone();
    let router = Router::new().fallback(move |headers: HeaderMap| {
        let seen = seen.clone();
        async move {
            let raw = headers["x-adx-tenant"]
                .to_str()
                .expect("encoded x-adx-tenant must be pure ASCII")
                .to_owned();
            seen.lock().unwrap().push(raw);
            (
                StatusCode::OK,
                Json(serde_json::json!([{"id":"adx-id","status":"running"}])),
            )
        }
    });
    let (url, task) = serve(router).await;
    let client = HttpEnvironment::new(
        &url,
        Default::default(),
        Duration::from_secs(2),
        None,
        true,
        None,
    )
    .unwrap()
    .with_service_token(TOKEN.into())
    .unwrap();

    for (tenant, expected_wire) in [
        ("租户甲", "%E7%A7%9F%E6%88%B7%E7%94%B2"),
        ("café", "caf%C3%A9"),
        ("100%team", "100%25team"),
        ("org:team", "org:team"),
    ] {
        let obs = client.get(tenant, "adx-id").await.unwrap().unwrap();
        assert!(obs.ready);
        assert_eq!(obs.tenant, tenant);
        let wire = observed.lock().unwrap().pop().unwrap();
        assert_eq!(wire, expected_wire);
        assert_eq!(
            adx_core::decode_delegated_tenant_header(wire.as_bytes()).as_deref(),
            Some(tenant)
        );
    }
    task.abort();
}
