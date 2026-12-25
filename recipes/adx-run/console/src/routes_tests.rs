use crate::{config::ConsoleConfig, routes::router, test_upstream::TestUpstream};
use axum::{
    body::Body,
    http::{request::Builder, Request, StatusCode},
    response::Response,
};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const ORIGIN: &str = "https://console.example.com";

async fn tenant_get(app: &axum::Router, cookie: &str, path: &str) -> Response {
    let request = Request::get(format!("/api/console/v1/tenants{path}"))
        .header("cookie", cookie)
        .body(Body::empty())
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

async fn send_json(app: &axum::Router, request: Builder, origin: &str, body: Value) -> Response {
    let request = request
        .header("content-type", "application/json")
        .header("origin", origin)
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

async fn json_body(response: Response) -> Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn tenant_test_console(upstream: axum::Router) -> (axum::Router, String, TestUpstream) {
    use sha2::{Digest, Sha256};
    let upstream = TestUpstream::start(upstream).await;
    let mut config = upstream.config.clone();
    config.tenants[0].admin_token_sha256 = hex::encode(Sha256::digest(b"secret"));
    let app = crate::routes::build_router(config, vec![1; 32]).unwrap();
    let cookie = login(&app, "t", "T").await;
    (app, cookie, upstream)
}

async fn login(app: &axum::Router, tenant: &str, display_name: &str) -> String {
    let input = json!({"login_type":"tenant_admin","tenant_id":tenant,"token":"secret"});
    let response = send_json(app, Request::post("/api/console/v1/session"), ORIGIN, input).await;
    assert_eq!(response.status(), StatusCode::OK);
    let cookie = response.headers()["set-cookie"].to_str().unwrap();
    assert!(cookie.contains("HttpOnly"));
    let cookie = cookie.split(';').next().unwrap().to_owned();
    let payload = json_body(response).await;
    assert_eq!(payload["tenant_display_name"], display_name);
    cookie
}

#[tokio::test]
async fn batch_environment_statuses_only_return_current_page_targets() {
    use axum::{
        http::{HeaderMap, Uri},
        routing::get,
        Json, Router,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let upstream=Router::new()
        .route("/bindings",get(|uri:Uri,headers:HeaderMap| async move {
            assert_eq!(headers["x-adx-auth"],"Bearer test-tenant-key");
            if uri.query()==Some("template=pending"){return Json(json!({"bindings":[{
              "scope":{"tenant":"t","template":"pending","template_ref":{"alias":"prod"},"binding_id":"p"},
              "generation":"7","phase":"active","current":{"environment_id":"","version":"1"}
            }]}));}
            if uri.query()==Some("template=empty"){ return Json(json!({"bindings":[]})); }
            assert_eq!(uri.query(),Some("template=app&ref_kind=aliases&ref=prod&page_token=x"));
            let bindings:Vec<_>=["a","b","c"].into_iter().map(|id| json!({
              "scope":{"tenant":"t","template":"app","template_ref":{"alias":"prod"},"binding_id":id},
              "generation":"7","phase":"active","current":{"environment_id":format!("env-{id}"),"version":"1"}
            })).collect();
            Json(json!({"bindings":bindings}))
        }))
        .route("/api/instances",get(move |uri:Uri,headers:HeaderMap| {
            let counter=counter.clone();
            async move {
                assert_eq!(headers["authorization"],"Bearer test-tenant-key");
                let step=counter.fetch_add(1,Ordering::SeqCst);
                if step==0 {
                    assert_eq!(uri.query(),Some("pageSize=250"));
                    return Json(json!({"items":[
                        {"tenant_id":"t","id":"env-b","status":"paused","image":"private"},
                        {"tenant_id":"t","id":"unrelated","status":"running"}
                    ],"nextPageToken":"cursor+/="}));
                }
                if step==1 {
                    assert_eq!(uri.query(),Some("pageSize=250&pageToken=cursor%2B%2F%3D"));
                    return Json(json!({"items":[{"tenant_id":"t","id":"env-a","status":"running"}],"nextPageToken":""}));
                }
                if step==2 {
                    return Json(json!({"items":[{"tenant_id":"t","id":"env-b","status":"paused"}],"nextPageToken":"2"}));
                }
                if step==6 {
                    return Json(json!({"items":[{"tenant_id":"other","id":"env-a","status":"running"}],"nextPageToken":""}));
                }
                if step==7 {
                    return Json(json!({"items":["bad data"],"nextPageToken":""}));
                }
                if step==8 {
                    let items: Vec<_> = ["a","b","c"].into_iter().map(|id|json!({"tenant_id":"t","id":format!("env-{id}"),"status":"running"})).collect();
                    return Json(json!({"items":items,"nextPageToken":"unused"}));
                }
                Json(match step {
                    9 => json!({}),
                    10 => json!({"items":[]}),
                    11 => json!({"nextPageToken":""}),
                    12 => json!({"items":[],"nextPageToken":""}),
                    13.. => json!({"items":[],"nextPageToken":if step.is_multiple_of(2) {"a"} else {"b"}}),
                    _ => json!({"items":[],"nextPageToken":step.to_string()}),
                })
            }
        }));
    let (app, cookie, _upstream) = tenant_test_console(upstream).await;
    let fetch = async |query: &str| {
        tenant_get(
            &app,
            &cookie,
            &format!("/t/bindings/environment-statuses?{query}"),
        )
        .await
    };
    let query = "template=app&ref_kind=aliases&ref=prod&page_token=x";
    let response = fetch(query).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        body,
        json!({"partial":false,"items":[
            {"template":"app","template_ref":{"alias":"prod"},"binding_id":"a","environment_id":"env-a","generation":"7","status":"running"},
            {"template":"app","template_ref":{"alias":"prod"},"binding_id":"b","environment_id":"env-b","generation":"7","status":"paused"},
            {"template":"app","template_ref":{"alias":"prod"},"binding_id":"c","environment_id":"env-c","generation":"7","status":"absent"}
        ]})
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let response = fetch(query).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    assert_eq!(body["partial"], true);
    assert_eq!(body["items"][0]["status"], "unknown");
    assert_eq!(body["items"][1]["status"], "paused");
    assert_eq!(body["items"][2]["status"], "unknown");
    assert_eq!(fetch(query).await.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(fetch(query).await.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(fetch(query).await.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 9);
    let empty = fetch("template=empty").await;
    assert_eq!(empty.status(), StatusCode::OK);
    let pending = fetch("template=pending").await;
    assert_eq!(pending.status(), StatusCode::OK);
    let body = json_body(pending).await;
    assert_eq!(body["items"][0]["status"], "unknown");
    assert_eq!(calls.load(Ordering::SeqCst), 9);
    for _ in 0..3 {
        let invalid = fetch(query).await;
        assert_eq!(invalid.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(
            json_body(invalid).await["error"]["kind"],
            "upstream_response_invalid"
        );
    }
    let last = json_body(fetch(query).await).await;
    assert_eq!(last["partial"], false);
    assert_eq!(last["items"][0]["status"], "absent");
    assert_eq!(fetch(query).await.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(calls.load(Ordering::SeqCst), 16);
}

#[tokio::test]
async fn environment_http_pins_read_and_write_targets_before_platform_requests() {
    use axum::{routing::get, Json, Router};
    let upstream=Router::new().route("/templates/app/versions/1/bindings/user",get(||async {
        Json(json!({"binding":{"scope":{"tenant":"t","template":"app","template_ref":{"version":"1"},"binding_id":"user"},"generation":"7","phase":"active","current":{"version":"1","environment_id":"env-a"},"secondary":{"environment":{"version":"2","environment_id":"env-b"},"intent":"retiring"}}}))
    }));
    use base64::Engine;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let reads = Arc::new(AtomicUsize::new(0));
    let statuses = reads.clone();
    let writes = Arc::new(AtomicUsize::new(0));
    let pauses = writes.clone();
    let deletes = writes.clone();
    let upstream=upstream
        .route("/templates/app/versions",get(||async{Json(json!({"versions":[{"version":"1"}],"total":1}))}))
        .route("/api/instances",get(move |uri:axum::http::Uri|{
            statuses.fetch_add(1,Ordering::SeqCst);
            async move{
            let (id,status)=if uri.query()==Some("instance_id=env-b"){("env-b","paused")}else{("env-a","running")};
            Json(json!([{"id":id,"tenant_id":"t","status":status}]))
        }}))
        .route("/api/environment/v1/environments/env-a/pause",axum::routing::post(move |headers:axum::http::HeaderMap,Json(body):Json<Value>|async move{
            assert_eq!(headers["authorization"],"Bearer test-tenant-key");
            let request=headers["x-adx-request-id"].to_str().unwrap();
            assert!(request.starts_with("pause-"));
            assert_eq!(body,json!({"timeoutSeconds":120}));
            pauses.fetch_add(1,Ordering::SeqCst);
            let receipt=json!({"environmentId":"env-a","state":"paused","snapshotId":request});
            Json(json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(receipt.to_string())}))
        }))
        .route("/api/environment/v1/environments/{env}",axum::routing::delete(move |headers:axum::http::HeaderMap|async move{
            assert_eq!(headers["authorization"],"Bearer test-tenant-key");
            assert!(!headers["x-request-id"].is_empty());
            deletes.fetch_add(1,Ordering::SeqCst);
            Json(json!({"code":200,"data":null}))
        }));
    let (app, cookie, _upstream) = tenant_test_console(upstream).await;
    let cookie = cookie.as_str();
    let current = "/t/bindings/app/versions/1/user/environment/current";
    for (query, status, kind) in [
        (
            "expected_generation=8&environment_id=env-a",
            409,
            "generation_conflict",
        ),
        (
            "expected_generation=7&environment_id=env-b",
            409,
            "environment_context_conflict",
        ),
        ("expected_generation=7", 400, "invalid_context"),
    ] {
        let result = tenant_get(&app, cookie, &format!("{current}?{query}")).await;
        assert_eq!(result.status().as_u16(), status);
        let value = json_body(result).await;
        assert_eq!(value["error"]["kind"], kind);
    }
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    let duplicate = send_json(&app, Request::post("/api/console/v1/tenants/t/templates/app/versions").header("cookie",cookie), ORIGIN,
        json!({"template":{"name":"app","image":"demo:1","isolation_runtime":"runsc","resources":{"cpu_millis":100,"memory_mib":128}}})).await;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let change = async |method: &str, path: String, id: &str, generation: &str, origin: &str| {
        let request = Request::builder()
            .method(method)
            .uri(format!("/api/console/v1/tenants{path}"))
            .header("cookie", cookie);
        send_json(
            &app,
            request,
            origin,
            json!({"expected_generation":generation,"environment_id":id}),
        )
        .await
    };
    for (method, suffix) in [("POST", "/pause"), ("DELETE", "")] {
        let uri = format!("{current}{suffix}");
        for (path, id, generation, source, status) in [
            (
                uri.clone(),
                "env-a",
                "7",
                "https://invalid.example.com",
                403,
            ),
            (uri.replace("/t/", "/other/"), "env-a", "7", ORIGIN, 403),
            (uri.clone(), "env-b", "7", ORIGIN, 409),
            (uri.clone(), "env-a", "8", ORIGIN, 409),
            (uri.clone(), "env-a", "7", ORIGIN, 200),
        ] {
            let response = change(method, path, id, generation, source).await;
            assert_eq!(response.status().as_u16(), status, "{method} {uri}");
            if status == 200 {
                let result = json_body(response).await;
                assert_eq!(result["environment_id"], "env-a");
                assert_eq!(
                    result["status"],
                    if method == "POST" {
                        "paused"
                    } else {
                        "deleted"
                    }
                );
            }
        }
    }
    let secondary = current.replace("/current", "/secondary");
    let paused = change("POST", format!("{secondary}/pause"), "env-b", "7", ORIGIN).await;
    assert_eq!(paused.status(), StatusCode::CONFLICT);
    let deleted = change("DELETE", secondary, "env-b", "7", ORIGIN).await;
    assert_eq!(deleted.status(), StatusCode::OK);
    assert_eq!(reads.load(Ordering::SeqCst), 4);
    assert_eq!(writes.load(Ordering::SeqCst), 3);
}

#[test]
fn environment_query_requires_paired_nonempty_context() {
    use crate::routes::EnvironmentQuery;
    for raw in [
        r#"{"expected_generation":"7"}"#,
        r#"{"environment_id":"env-a"}"#,
        r#"{"expected_generation":"","environment_id":"env-a"}"#,
    ] {
        let input: EnvironmentQuery = serde_json::from_str(raw).unwrap();
        assert!(input.context().is_err());
    }
    let input: EnvironmentQuery =
        serde_json::from_str(r#"{"expected_generation":"7","environment_id":"env-a"}"#).unwrap();
    assert_eq!(input.context().unwrap(), Some(("7", "env-a")));
    assert_eq!(
        serde_json::from_str::<EnvironmentQuery>("{}")
            .unwrap()
            .context()
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn session_routes_enforce_authorized_tenant() {
    use sha2::{Digest, Sha256};
    let config: ConsoleConfig = serde_json::from_value(json!({
        "listen":"127.0.0.1:8088","public_origin":"https://console.example.com",
        "agent_api":{"base_url":"https://gateway/api/agent/v2","timeout_ms":1000},
        "apiserver":{"base_url":"https://platform","timeout_ms":1000},
        "ingress":{"base_url":"https://gateway","connect_timeout_ms":1000},
        "cookie_secret_file":"/secret","platform_admins":[],
        "tenants":[{"tenant_id":"std","display_name":"Standard",
            "upstream_token_file":"/token",
            "admin_token_sha256":hex::encode(Sha256::digest(b"secret"))}]}))
    .unwrap();
    let app = router(config, vec![1; 32]).unwrap();
    for (path, content_type, expected) in [
        ("/console/", "text/html", "ADX 管理台"),
        ("/console/console.js", "text/javascript", "/api/console/v1"),
        ("/console/console.css", "text/css", ":root"),
    ] {
        let response = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert!(response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with(content_type));
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(std::str::from_utf8(&body).unwrap().contains(expected));
    }
    let response = app
        .clone()
        .oneshot(
            Request::get("/api/console/v1/tenants")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let cookie = login(&app, "std", "Standard").await;
    let filtered = tenant_get(&app, &cookie, "?name=missing&page_size=1").await;
    assert_eq!(json_body(filtered).await["total"], 0);
    for (path, status) in [
        ("/std", 200),
        ("/other", 403),
        ("/other/templates", 403),
        ("/other/templates/app/versions", 403),
        ("/other/templates/app/versions/1", 403),
        ("/other/templates/app", 403),
        ("/other/templates/app/versions/1/bindings", 403),
        ("/other/templates/app/versions/1/alias-usage", 403),
        ("/other/templates/app/aliases", 403),
        ("/other/templates/app/aliases/stable", 403),
        ("/other/bindings", 403),
        ("/other/bindings/environment-statuses", 403),
        ("/other/bindings/app/versions/1/user", 403),
        ("/other/bindings/app/versions/1/user/files/mounts?slot=current&expected_generation=7&environment_id=env-a", 403),
        ("/other/bindings/app/versions/1/user/files?slot=current&expected_generation=7&environment_id=env-a&mount_id=fixed&path=private&mode=read", 403),
        ("/other/bindings/app/versions/1/user/files/download?slot=current&expected_generation=7&environment_id=env-a&mount_id=fixed&path=private", 403),
        ("/other/bindings/app/versions/1/user/terminal/current?expected_generation=7&environment_id=env-a", 403),
        ("/std/bindings/app/versions/1/user/terminal/current?expected_generation=7&environment_id=env-a", 403),
        ("/other/bindings/app/versions/1/user/environment/current", 403),
    ] {
        let response = tenant_get(&app, &cookie, path).await;
        assert_eq!(response.status().as_u16(), status, "{path}");
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(!String::from_utf8_lossy(&body).contains("secret"));
    }
    let wake = Request::post(
        "/api/console/v1/tenants/other/bindings/app/versions/1/user/environment/current/wake",
    )
    .header("cookie", &cookie);
    let response = send_json(
        &app,
        wake,
        ORIGIN,
        json!({"expected_generation":"7","environment_id":"env-a"}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[test]
fn environment_receipts_must_confirm_the_requested_action() {
    use crate::routes::valid_instance_receipt;
    use base64::Engine;
    for value in [
        json!({"environmentId":"other","state":"paused","snapshotId":"pause-1"}),
        json!({"environmentId":"env","state":"running","snapshotId":"pause-1"}),
        json!({"environmentId":"env","state":"paused","snapshotId":"pause-2"}),
    ] {
        let wire = json!({"code":200,"data":base64::engine::general_purpose::STANDARD.encode(value.to_string())});
        assert!(!valid_instance_receipt(&wire, "env", Some("pause-1")));
        assert!(!valid_instance_receipt(&wire, "env", None));
    }
    for wire in [
        json!({"code":200}),
        json!({"code":500,"data":null}),
        json!({"code":200,"data":"%"}),
    ] {
        assert!(!valid_instance_receipt(&wire, "env", None));
        assert!(!valid_instance_receipt(&wire, "env", Some("pause-1")));
    }
}

#[tokio::test]
async fn template_list_and_detail_each_read_once_and_disabled_mounts_do_not_query() {
    use axum::{http::Uri, routing::get, Json, Router};
    let detail = json!({"template":{
        "env":{"TOKEN":"value","API_KEYS":"one,two","PASSWORD":"********"},
        "labels":[{"secret":"literal"}]
    }});
    let version = detail.clone();
    let (sent, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let upstream = Router::new().fallback(get(move |uri: Uri| {
        let body = match uri.path() {
            "/templates" => json!({"templates":[{"name":"app","latest_version":"2",
                "configuration_summary":{"cpu_millis":500,"memory_mib":128,"service_count":0}}],"total":1}),
            "/templates/app/versions/2" => version.clone(),
            _ => Value::Null,
        };
        sent.send(uri).unwrap();
        async move { Json(body) }
    }));
    let (app, cookie, _upstream) = tenant_test_console(upstream).await;
    let mut read = async |path: &str| {
        let response = tenant_get(&app, &cookie, &format!("/t/{path}")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(calls.try_recv().unwrap().path(), format!("/{path}"));
        assert!(calls.try_recv().is_err());
        json_body(response).await
    };
    let page = read("templates").await;
    assert_eq!(
        page["templates"][0]["configuration_summary"]["cpu_millis"],
        500
    );
    assert_eq!(read("templates/app/versions/2").await, detail);
    let files=tenant_get(&app,&cookie,"/t/bindings/app/versions/2/user/files/mounts?slot=current&expected_generation=7&environment_id=env").await;
    assert_eq!(files.status(), StatusCode::CONFLICT);
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn review_upstream_auth_status_and_action_contracts() {
    use axum::{
        routing::{get, post},
        Json, Router,
    };
    let states = std::sync::Arc::new(std::sync::Mutex::new(
        ["absent", "unknown", "running", "paused"].into_iter(),
    ));
    let upstream=Router::new().route("/templates", get(||async {StatusCode::UNAUTHORIZED}))
        .route("/templates/app/versions/1/bindings/{id}",get(|axum::extract::Path(id):axum::extract::Path<String>|async move {
          Json(json!({"binding":{"scope":{"tenant":"t","template":"app","template_ref":{"version":"1"},"binding_id":id},"generation":"7","phase":id,"current":{"version":"1","environment_id":"env"}}}))
        })).route("/api/instances",get(move ||{
            let status=states.lock().unwrap().next().unwrap();
            async move {
              let code = match status {
                  "absent"=>StatusCode::NOT_FOUND,
                  "unknown"=>StatusCode::SERVICE_UNAVAILABLE,
                  _=>StatusCode::OK
              };
              (code, Json(json!([{"id":"env","tenant_id":"t","status":status}])))
            }
        }))
        .route("/api/environment/v1/environments/env/resume",post(||async{StatusCode::UNAUTHORIZED}));
    let (app, cookie, _upstream) = tenant_test_console(upstream).await;
    let wake = "bindings/app/versions/1/active/environment/current/wake";
    for (path, expected, kind) in [
        ("templates", 502, "upstream_unauthorized"),
        (wake, 404, "environment_absent"),
        (wake, 503, "environment_status_unknown"),
        (wake, 409, "environment_state_conflict"),
        ("bindings/app/versions/1/deleting/terminal/current?expected_generation=7&environment_id=env",409,"binding_deleting"),
        ("bindings/app/versions/1/deleting/environment/current/wake", 409, "binding_deleting"),
        (wake, 502, "upstream_unauthorized"),
    ] {
        let uri = format!("/api/console/v1/tenants/t/{path}");
        let result = if path.ends_with("/wake") {
            let request = Request::post(uri).header("cookie",&cookie);
            send_json(&app, request, ORIGIN, json!({"expected_generation":"7","environment_id":"env"})).await
        } else {
            let request = Request::get(uri).header("cookie",&cookie).header("origin",ORIGIN)
                .body(Body::empty()).unwrap();
            app.clone().oneshot(request).await.unwrap()
        };
        assert_eq!(result.status().as_u16(), expected);
        assert_eq!(result.headers()["x-frame-options"], "DENY");
        assert_eq!(result.headers()["referrer-policy"],"no-referrer");
        assert!(result.headers()["content-security-policy"].to_str().unwrap().contains("frame-ancestors 'none'"));
        assert!(result.headers().contains_key("strict-transport-security"));
        assert_eq!(result.headers()["x-content-type-options"], "nosniff");
        let data = json_body(result).await;
        assert_eq!(data["error"]["kind"], kind);
    }
}

#[test]
fn download_name_is_encoded_and_uses_only_the_last_component() {
    let name = crate::routes::download_disposition("a/b/文 件+\".log");
    assert!(name.starts_with("attachment; filename=\"download.log\"; "));
    assert!(crate::routes::download_disposition("path/report-1.txt")
        .contains("filename=\"report-1.txt\";"));
    assert!(!crate::routes::download_disposition("evil\r\n.log").contains(['\r', '\n']));
    assert!(name.ends_with("filename*=UTF-8''%E6%96%87%20%E4%BB%B6%2B%22.log"));
}

#[tokio::test]
async fn login_budget_reports_seconds_until_next_attempt() {
    let (app, _, _upstream) = tenant_test_console(axum::Router::new()).await;
    for n in 1..=31 {
        let response = send_json(
            &app,
            Request::post("/api/console/v1/session"),
            ORIGIN,
            json!({}),
        )
        .await;
        if n <= 30 {
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        } else {
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            let seconds = response.headers()["retry-after"]
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!((1..=60).contains(&seconds));
        }
    }
}

#[tokio::test]
async fn service_alias_retries_use_the_same_operation_id_only_for_the_same_intent() {
    use axum::{routing::get, Json, Router};
    let upstream=Router::new().route("/templates/app/aliases/stable",get(||async {
        Json(json!({"alias":{"config":{"tenant":"t","template":"app","alias":"stable","seed":"seed",
            "versions":[{"version":"1","weight":100}],"rules":[]},"revision":"rev-1",
            "service_pool":{"reserved_replicas":1,"max_replicas":2,"target_concurrency":1}}}))
    }).put(|Json(value):Json<Value>| async move {Json(json!({"alias":{"revision":"rev-2"},"operation_id":value["operation_id"]}))}));
    let (app, cookie, _upstream) = tenant_test_console(upstream).await;
    let write = async |version: &str| {
        let body = json!({"seed":"seed","expected_revision":"rev-1","versions":[{"version":version,"weight":100}]});
        let request = Request::put("/api/console/v1/tenants/t/templates/app/aliases/stable")
            .header("cookie", &cookie);
        let response = send_json(&app, request, ORIGIN, body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let data = json_body(response).await;
        data["operation_id"].as_str().unwrap().to_owned()
    };
    let first = write("2").await;
    assert!(!first.is_empty());
    assert_eq!(first, write("2").await);
    assert_ne!(first, write("3").await);
}
