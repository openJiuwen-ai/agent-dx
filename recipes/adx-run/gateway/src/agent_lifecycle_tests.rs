//! Management routes for explicit activation, status, pause, resume, capabilities and
//! listings, plus the admission and forwarding of the Execd file and command proxies.
use super::*;
use adx_agent_api::activator::Control;
use adx_agent_api::Error;
use hyper::client::conn::http1::SendRequest;

type Sender = SendRequest<Full<Bytes>>;

async fn lifecycle_gateway(
    backend: Arc<dyn Environment>,
    request_timeout: std::time::Duration,
    execd_access: bool,
) -> (Arc<Ingress>, Arc<AgentApi>, AgentState) {
    let (gateway, _, _) = fixture_with_backend(backend.clone()).await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let api = Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(state.clone(), backend)).await,
        ))),
        request_timeout,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access,
    });
    let gateway = Arc::new(
        Arc::try_unwrap(gateway)
            .ok()
            .unwrap()
            .with_extension(Arc::new(AgentExtension::new(api.clone()))),
    );
    (gateway, api, state)
}

fn draft(name: &str) -> adx_agent_core::TemplateDraft {
    serde_json::from_value(serde_json::json!({
        "name":name, "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"http","port":8080}]
    }))
    .unwrap()
}

fn scope(binding: &str) -> adx_agent_core::Scope {
    adx_agent_core::Scope {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: binding.into(),
    }
}

async fn publish(sender: &mut Sender, draft: &adx_agent_core::TemplateDraft) {
    let response = sender
        .send_request(request(
            "POST",
            "/api/agent/v2/templates",
            "tenant",
            "publish",
            serde_json::to_value(draft).unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    json(response).await;
}

/// Send a management request and return the status with the decoded JSON body.
async fn call(
    sender: &mut Sender,
    method: &str,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = sender
        .send_request(request(method, path, "tenant", "call", body))
        .await
        .unwrap();
    let status = response.status();
    (status, json(response).await)
}

#[tokio::test]
async fn managed_lifecycle_routes_report_binding_and_platform_state() {
    let backend = Arc::new(Backend::default());
    let (gateway, _, state) = lifecycle_gateway(
        backend,
        adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        false,
    )
    .await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    let mut template = draft("demo");
    template.env.insert("MODEL".into(), "${model}".into());
    publish(&mut sender, &template).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";

    // Reading the status of a missing Binding is a plain 404: nothing is created.
    let (status, body) = call(
        &mut sender,
        "GET",
        &format!("{path}/status"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["kind"], "not_found");
    assert!(state.binding(&scope("agent")).await.unwrap().is_none());

    // Explicit activation creates the Binding with the supplied parameters.
    let (status, created) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({"parameters":{"model":"large"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(created["binding"]["parameters"]["model"], "large");
    assert_eq!(created["runtime_phase"], "running");
    assert_eq!(created["ready"], true);
    assert_eq!(created["failure"], serde_json::Value::Null);
    let binding = state.binding(&scope("agent")).await.unwrap().unwrap();
    assert_eq!(created["binding"], serde_json::to_value(&binding).unwrap());

    // A repeated activation returns the saved Binding and ignores the new parameters.
    let (status, again) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({"parameters":{"model":"small"}, "wait_ready":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again, created);
    assert_eq!(
        state.binding(&scope("agent")).await.unwrap().unwrap(),
        binding
    );

    let (status, current) = call(
        &mut sender,
        "GET",
        &format!("{path}/status"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(current, created);

    // Another tenant cannot observe the Binding.
    let response = sender
        .send_request(request(
            "GET",
            &format!("{path}/status"),
            "other",
            "other",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    json(response).await;

    // A pause without `timeout_seconds` uses the budget derived from the template or the
    // default of 300 seconds. That budget is narrowed to the request deadline, so a request
    // with an empty body pauses the Environment under the default 60 second request timeout.
    let response = sender
        .send_request(
            Request::builder()
                .method("POST")
                .uri(format!("{path}/pause"))
                .header("x-adx-auth", "Bearer tenant")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["runtime_phase"], "paused");
    let (status, _) = call(
        &mut sender,
        "POST",
        &format!("{path}/resume"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Pause keeps the Binding identity; the runtime phase comes from Platform.
    let (status, paused) = call(
        &mut sender,
        "POST",
        &format!("{path}/pause"),
        serde_json::json!({"timeout_seconds":5}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paused["runtime_phase"], "paused");
    assert_eq!(paused["ready"], false);
    assert_eq!(paused["binding"], created["binding"]);
    // A request without a body repeats the pause of an already paused Environment.
    let response = sender
        .send_request(
            Request::builder()
                .method("POST")
                .uri(format!("{path}/pause"))
                .header("x-adx-auth", "Bearer tenant")
                .header("x-trace-id", "pause-again")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-trace-id"], "pause-again");
    assert_eq!(json(response).await, paused);

    let (status, resumed) = call(
        &mut sender,
        "POST",
        &format!("{path}/resume"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resumed["runtime_phase"], "running");
    assert_eq!(resumed["ready"], true);
    assert_eq!(resumed["binding"], created["binding"]);

    for (method, action, body, expected) in [
        (
            "POST",
            "activate",
            serde_json::json!({"unexpected":true}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            "activate",
            serde_json::json!({"parameters":"text"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            "pause",
            serde_json::json!({"timeout_seconds":0}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            "pause",
            serde_json::json!({"timeout_seconds":3601}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            "pause",
            serde_json::json!({"extra":1}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            "status",
            serde_json::json!({}),
            StatusCode::NOT_FOUND,
        ),
        ("GET", "pause", serde_json::json!({}), StatusCode::NOT_FOUND),
    ] {
        let (status, body) = call(&mut sender, method, &format!("{path}/{action}"), body).await;
        assert_eq!(status, expected, "{method} {action}");
        assert_eq!(
            body["error"]["kind"],
            if expected == StatusCode::BAD_REQUEST {
                "invalid"
            } else {
                "not_found"
            }
        );
    }
    // An unauthenticated caller is rejected before any route logic runs.
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/resume"),
            "invalid",
            "auth",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    response.collect().await.unwrap();
    server.abort();
    client.abort();
}

#[tokio::test]
async fn activation_reports_a_creating_environment_unless_asked_to_wait() {
    let backend = Arc::new(Backend::default());
    backend.2.store(true, Ordering::SeqCst);
    let (gateway, _, state) =
        lifecycle_gateway(backend.clone(), std::time::Duration::from_secs(1), false).await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("demo")).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";

    // Without `wait_ready`, a Creating Environment is a successful immediate result.
    let (status, created) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(created["runtime_phase"], "creating");
    assert_eq!(created["ready"], false);

    // With `wait_ready`, the request waits until the deadline approaches and then
    // reports `not_ready`; the Binding it created is preserved.
    let started = std::time::Instant::now();
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/activate"),
            "tenant",
            "wait",
            serde_json::json!({"wait_ready":true}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["x-trace-id"], "wait");
    assert_eq!(json(response).await["error"]["kind"], "not_ready");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    let binding = state.binding(&scope("agent")).await.unwrap().unwrap();
    assert_eq!(binding.phase, adx_agent_core::BindingPhase::Active);

    // Once Platform finishes, the same request returns the ready Environment.
    backend
        .resume("tenant", &binding.current.environment_id)
        .await
        .unwrap();
    let (status, ready) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({"wait_ready":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ready["runtime_phase"], "running");
    assert_eq!(ready["ready"], true);
    assert_eq!(ready["binding"], created["binding"]);
    server.abort();
    client.abort();
}

#[tokio::test]
async fn waiting_activation_after_a_cache_hit_follows_platform_state() {
    let backend = Arc::new(Backend::default());
    let (gateway, _, state) =
        lifecycle_gateway(backend.clone(), std::time::Duration::from_secs(3), false).await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("demo")).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";

    // The first activation finds a ready Environment, and the Binding enters the cache.
    let (status, ready) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ready["ready"], true);
    let binding = state.binding(&scope("agent")).await.unwrap().unwrap();
    let id = binding.current.environment_id.clone();

    // Platform then reports that the Environment of the cached Binding is being created.
    backend.0.lock().unwrap().insert(
        ("tenant".to_owned(), id.clone()),
        adx_agent_core::environment::EnvironmentObservation {
            id: id.clone(),
            tenant: "tenant".into(),
            phase: adx_agent_core::environment::EnvironmentPhase::Creating,
            ready: false,
            runtime_id: None,
            message: None,
            failure: None,
        },
    );
    let (status, creating) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(creating["runtime_phase"], "creating");
    assert_eq!(creating["ready"], false);

    // With `wait_ready`, the same request stays open until Platform reports it ready.
    let waker = backend.clone();
    let waking = id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(450)).await;
        waker.resume("tenant", &waking).await.unwrap();
    });
    let started = std::time::Instant::now();
    let (status, waited) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({"wait_ready":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(waited["runtime_phase"], "running");
    assert_eq!(waited["ready"], true);
    assert_eq!(waited["binding"], ready["binding"]);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(400),
        "the request waits for Platform instead of trusting the cache"
    );
    server.abort();
    client.abort();
}

#[tokio::test]
async fn resolve_reports_no_resume_because_it_does_not_wake_the_environment() {
    let backend = Arc::new(Backend::default());
    let (gateway, _, state) = lifecycle_gateway(
        backend.clone(),
        adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        false,
    )
    .await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("demo")).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";
    let (status, _) = call(
        &mut sender,
        "POST",
        &format!("{path}/activate"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &mut sender,
        "POST",
        &format!("{path}/pause"),
        serde_json::json!({"timeout_seconds":5}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = state
        .binding(&scope("agent"))
        .await
        .unwrap()
        .unwrap()
        .current
        .environment_id;

    // A cache hit only means that the Binding was reused. Reading Platform instead finds
    // a paused Environment, which resolve leaves as it is: neither answer is a resume.
    for (bypass, expected) in [(false, "binding_reuse"), (true, "unknown")] {
        let (status, resolved) = call(
            &mut sender,
            "POST",
            &format!("{path}/resolve"),
            serde_json::json!({"protocol":"http", "bypasscache": bypass}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resolved["activation"], expected);
        assert_eq!(resolved["environment_id"], id.as_str());
        assert_eq!(
            backend.0.lock().unwrap()[&("tenant".to_owned(), id.clone())].phase,
            adx_agent_core::environment::EnvironmentPhase::Paused,
            "resolve must not wake the Environment"
        );
    }
    let (status, current) = call(
        &mut sender,
        "GET",
        &format!("{path}/status"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(current["runtime_phase"], "paused");
    assert_eq!(current["ready"], false);
    server.abort();
    client.abort();
}

#[tokio::test]
async fn alias_pages_fit_the_gateway_limit_for_large_configurations() {
    let (gateway, _, _) = lifecycle_gateway(
        Arc::new(Backend::default()),
        adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        false,
    )
    .await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("wide")).await;
    // Fifty Aliases of fifty prefix rules each. One page of all of them is larger than the
    // 1 MiB the Gateway accepts from a single Activator response.
    for alias in 0..50 {
        let rules: Vec<_> = (0..50)
            .map(|rule| {
                serde_json::json!({
                    "pattern": format!("^user-{alias:02}-{rule:02}-{}.*$", "x".repeat(400)),
                    "version": "1"
                })
            })
            .collect();
        let (status, body) = call(
            &mut sender,
            "PUT",
            &format!("/api/agent/v2/templates/wide/aliases/wide-{alias:02}"),
            serde_json::json!({"seed":"stable", "versions":[{"version":"1","weight":1}], "rules": rules}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let mut names = Vec::new();
    let mut query = String::new();
    let mut pages = 0;
    loop {
        let (status, page) = call(
            &mut sender,
            "GET",
            &format!("/api/agent/v2/templates/wide/aliases{query}"),
            serde_json::json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "page {pages} was rejected: {page}");
        pages += 1;
        names.extend(
            page["aliases"]
                .as_array()
                .unwrap()
                .iter()
                .map(|alias| alias["config"]["alias"].as_str().unwrap().to_owned()),
        );
        if page["next_page_token"].is_null() {
            break;
        }
        query = format!(
            "?page_size=50&page_token={}",
            page["next_page_token"].as_str().unwrap()
        );
    }
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), 50, "every Alias is listed exactly once");
    assert!(pages > 1, "large pages are cut before `page_size` records");
    server.abort();
    client.abort();
}

#[tokio::test]
async fn capabilities_follow_the_execd_access_of_the_deployment() {
    for execd_access in [false, true] {
        let (gateway, _, _) = lifecycle_gateway(
            Arc::new(Backend::default()),
            adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
            execd_access,
        )
        .await;
        let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
        let (status, body) = call(
            &mut sender,
            "GET",
            "/api/agent/v2/capabilities",
            serde_json::json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let capabilities: Vec<String> =
            serde_json::from_value(body["capabilities"].clone()).unwrap();
        assert_eq!(
            capabilities,
            adx_agent_core::capabilities::agent_v2_capabilities(execd_access)
        );
        assert_eq!(
            capabilities.contains(&"agent-files".to_owned()),
            execd_access
        );
        // The capability set is fixed: it rejects query parameters and other methods.
        for (method, path, expected) in [
            (
                "GET",
                "/api/agent/v2/capabilities?verbose=1",
                StatusCode::BAD_REQUEST,
            ),
            ("POST", "/api/agent/v2/capabilities", StatusCode::NOT_FOUND),
            (
                "GET",
                "/api/agent/v2/capabilities/extra",
                StatusCode::NOT_FOUND,
            ),
        ] {
            let (status, _) = call(&mut sender, method, path, serde_json::json!({})).await;
            assert_eq!(status, expected, "{method} {path}");
        }
        server.abort();
        client.abort();
    }
}

#[tokio::test]
async fn resolve_reports_the_start_mode_version_and_generation() {
    let (gateway, _, state) = lifecycle_gateway(
        Arc::new(Backend::default()),
        adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        false,
    )
    .await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("demo")).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";
    let mut resolved_ids = None;
    for activation in ["cold", "binding_reuse"] {
        let (status, resolved) = call(
            &mut sender,
            "POST",
            &format!("{path}/resolve"),
            serde_json::json!({"protocol":"http"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resolved["port"], 8080);
        assert_eq!(resolved["protocol"], "http");
        assert_eq!(resolved["activation"], activation);
        assert_eq!(resolved["resolved_version"], "1");
        let binding = state.binding(&scope("agent")).await.unwrap().unwrap();
        assert_eq!(
            resolved["environment_id"],
            binding.current.environment_id.as_str()
        );
        assert_eq!(resolved["generation"], binding.generation.as_str());
        // Only the start mode differs between the two calls.
        let identity = serde_json::json!({
            "environment_id": resolved["environment_id"],
            "port": resolved["port"],
            "protocol": resolved["protocol"],
            "resolved_version": resolved["resolved_version"],
            "generation": resolved["generation"],
        });
        if let Some(first) = &resolved_ids {
            assert_eq!(&identity, first);
        } else {
            resolved_ids = Some(identity);
        }
    }
    server.abort();
    client.abort();
}

#[tokio::test]
async fn template_version_and_alias_lists_are_paginated_and_scoped() {
    let (gateway, _, _) = lifecycle_gateway(
        Arc::new(Backend::default()),
        adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        false,
    )
    .await;
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    publish(&mut sender, &draft("beta")).await;
    publish(&mut sender, &draft("alpha")).await;
    publish(&mut sender, &draft("alpha")).await;
    for alias in ["prod", "dev"] {
        let (status, _) = call(
            &mut sender,
            "PUT",
            &format!("/api/agent/v2/templates/alpha/aliases/{alias}"),
            serde_json::json!({"seed":"stable","versions":[{"version":"2","weight":1}]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
    let (status, page) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        page,
        serde_json::json!({
            "templates":[{"name":"alpha","latest_version":"2"},{"name":"beta","latest_version":"1"}],
            "next_page_token":null
        })
    );
    let (status, first) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates?page_size=1",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["templates"].as_array().unwrap().len(), 1);
    let template_token = first["next_page_token"].as_str().unwrap();
    let (status, last) = call(
        &mut sender,
        "GET",
        &format!("/api/agent/v2/templates?page_size=1&page_token={template_token}"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(last["templates"][0]["name"], "beta");
    assert!(last["next_page_token"].is_null());

    let (status, versions) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates/alpha/versions",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        versions,
        serde_json::json!({"versions":["1","2"], "next_page_token":null})
    );
    let (status, versions) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates/alpha/versions?page_size=1",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(versions["versions"], serde_json::json!(["1"]));
    let version_token = versions["next_page_token"].as_str().unwrap();

    let (status, aliases) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates/alpha/aliases?page_size=1",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(aliases["aliases"].as_array().unwrap().len(), 1);
    assert_eq!(aliases["aliases"][0]["config"]["alias"], "dev");
    assert!(aliases["next_page_token"].is_string());
    let alias_token = aliases["next_page_token"].as_str().unwrap();
    let (status, aliases) = call(
        &mut sender,
        "GET",
        "/api/agent/v2/templates/alpha/aliases",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        aliases,
        serde_json::json!({
            "aliases":[
                {"config":{"tenant":"tenant","template":"alpha","alias":"dev","seed":"stable",
                           "rules":[],"versions":[{"version":"2","weight":1}]},
                 "revision":aliases["aliases"][0]["revision"]},
                {"config":{"tenant":"tenant","template":"alpha","alias":"prod","seed":"stable",
                           "rules":[],"versions":[{"version":"2","weight":1}]},
                 "revision":aliases["aliases"][1]["revision"]}
            ],
            "next_page_token":null
        })
    );
    assert!(aliases["aliases"][0]["revision"]
        .as_str()
        .is_some_and(|revision| uuid::Uuid::parse_str(revision).is_ok()));

    let mut rejected = Vec::new();
    for path in [
        "/api/agent/v2/templates?page_size=0",
        "/api/agent/v2/templates?page_size=101",
        "/api/agent/v2/templates?page_size=1&page_size=2",
        "/api/agent/v2/templates?unknown=1",
        "/api/agent/v2/templates?page_token=invalid",
        "/api/agent/v2/templates/alpha/versions?unknown=1",
        "/api/agent/v2/templates/alpha/versions?page_size=1&page_size=1",
    ] {
        rejected.push(("GET", path.to_owned(), StatusCode::BAD_REQUEST));
    }
    // A page token belongs to the listing that issued it.
    for path in [
        format!("/api/agent/v2/templates/beta/versions?page_token={version_token}"),
        format!("/api/agent/v2/templates/beta/aliases?page_token={alias_token}"),
        format!("/api/agent/v2/templates/alpha/versions?page_token={alias_token}"),
    ] {
        rejected.push(("GET", path, StatusCode::BAD_REQUEST));
    }
    for path in [
        "/api/agent/v2/templates/unknown/versions",
        "/api/agent/v2/templates/unknown/aliases",
        "/api/agent/v2/templates/alpha/unknown",
        "/api/agent/v2/templates/alpha/versions/3",
    ] {
        rejected.push(("GET", path.to_owned(), StatusCode::NOT_FOUND));
    }
    // A list path only answers GET; its request body and other methods are not routes.
    for method in ["PUT", "POST", "DELETE"] {
        rejected.push((
            method,
            "/api/agent/v2/templates/alpha/versions".to_owned(),
            StatusCode::NOT_FOUND,
        ));
    }
    rejected.push((
        "POST",
        "/api/agent/v2/templates/alpha/aliases".to_owned(),
        StatusCode::NOT_FOUND,
    ));
    rejected.push((
        "DELETE",
        "/api/agent/v2/templates".to_owned(),
        StatusCode::NOT_FOUND,
    ));
    for (method, path, expected) in rejected {
        let (status, body) = call(&mut sender, method, &path, serde_json::json!({})).await;
        assert_eq!(status, expected, "{method} {path}");
        assert_eq!(
            body["error"]["kind"],
            if expected == StatusCode::BAD_REQUEST {
                "invalid"
            } else {
                "not_found"
            }
        );
    }
    // Listings only contain the authenticated tenant's records.
    let response = sender
        .send_request(request(
            "GET",
            "/api/agent/v2/templates",
            "other",
            "other",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["templates"], serde_json::json!([]));
    server.abort();
    client.abort();
}

/// An Activator that never answers lifecycle requests, to exercise the Gateway deadline.
/// Every other operation is outside this fixture and reports itself unsupported.
struct StalledControl;
#[async_trait::async_trait]
impl Control for StalledControl {
    async fn resolve(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::activator::ResolveRequest,
    ) -> adx_agent_api::Result<adx_agent_core::activator::ResolvedTarget> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn binding_view(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::Scope,
    ) -> adx_agent_api::Result<adx_agent_core::activator::BindingView> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn update_alias(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::activator::AliasUpdate,
    ) -> adx_agent_api::Result<adx_agent_core::activator::AliasSnapshot> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn publish(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &str,
        _: &adx_agent_core::TemplateDraft,
    ) -> adx_agent_api::Result<adx_agent_core::TemplateVersion> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn template(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &str,
        _: &str,
        _: &str,
    ) -> adx_agent_api::Result<adx_agent_core::TemplateVersion> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn binding(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::Scope,
    ) -> adx_agent_api::Result<adx_agent_core::AgentBinding> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn list_bindings(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::activator::BindingList,
    ) -> adx_agent_api::Result<adx_agent_core::activator::BindingPage> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn delete_binding(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::Scope,
    ) -> adx_agent_api::Result<()> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn activate(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::Scope,
        _: Option<&str>,
    ) -> adx_agent_api::Result<adx_agent_core::activator::Target> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn activate_with_cache(
        &self,
        _: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::Scope,
        _: Option<&str>,
        _: bool,
    ) -> adx_agent_api::Result<adx_agent_core::activator::Target> {
        Err(Error::Unsupported("not part of this fixture".into()))
    }
    async fn pause(
        &self,
        ctx: &adx_agent_api::request::RequestContext,
        _: &adx_agent_core::activator::PauseRequest,
    ) -> adx_agent_api::Result<adx_agent_core::activator::BindingStatus> {
        // The real client marks the write before sending the request.
        ctx.start_write();
        std::future::pending().await
    }
    async fn binding_status(
        &self,
        _ctx: &adx_agent_api::request::RequestContext,
        _scope: &adx_agent_core::Scope,
    ) -> adx_agent_api::Result<adx_agent_core::activator::BindingStatus> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_lifecycle_request_cut_by_the_deadline_keeps_its_trace() {
    let gateway = Ingress::new(
        Arc::new(IngressRouteResolver::new(Arc::new(RouteStore::new()))),
        DataPlaneL4Connector::new(H2PoolConfig::default()),
        IngressAuthenticator::with_verifier(Arc::new(Identity)),
        50090,
        8765,
        "127.0.0.1:1",
        vec![],
    )
    .with_extension(Arc::new(AgentExtension::new(Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            StalledControl,
        ))),
        request_timeout: std::time::Duration::from_millis(300),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    }))));
    let (mut sender, server, client) = connection(Arc::new(gateway), IngressSecurity::Tls).await;
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/agent";
    // A lifecycle request may have reached Platform: its interruption is an unknown outcome.
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/pause"),
            "tenant",
            "pause-trace",
            serde_json::json!({"timeout_seconds":5}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["x-trace-id"], "pause-trace");
    assert_eq!(json(response).await["error"]["kind"], "outcome_unknown");
    // A read that expires is merely unavailable.
    let response = sender
        .send_request(request(
            "GET",
            &format!("{path}/status"),
            "tenant",
            "status-trace",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["x-trace-id"], "status-trace");
    assert_eq!(json(response).await["error"]["kind"], "unavailable");
    server.abort();
    client.abort();
}

fn runtime_request(method: &str, uri: &str, binding: Option<&str>) -> Request<()> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-adx-auth", "Bearer tenant");
    if let Some(binding) = binding {
        builder = builder.header("x-adx-binding-id", binding);
    }
    builder.body(()).unwrap()
}

#[tokio::test]
async fn runtime_access_admits_only_listed_execd_paths_of_an_active_binding() {
    let (gateway, backend) = fixture().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    state.publish("tenant", &draft("demo")).await.unwrap();
    state.create_binding(scope("env")).await.unwrap();
    let binding = state.binding(&scope("env")).await.unwrap().unwrap();
    let api = Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(state.clone(), backend)).await,
        ))),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: true,
    });
    let ext = AgentExtension::new(api.clone());
    const TARGET: &str = "target=urn:adx:template:demo:1";
    let mut rejected = vec![
        // The Binding ID is mandatory.
        (
            "POST",
            format!("/agent/files/invoke?{TARGET}"),
            false,
            false,
            StatusCode::BAD_REQUEST,
        ),
        // The Execd port is decided by the deployment, not by the caller.
        (
            "POST",
            format!("/agent/files/invoke?{TARGET}&port=80"),
            true,
            false,
            StatusCode::BAD_REQUEST,
        ),
        (
            "GET",
            format!("/agent/files/download?{TARGET}&port="),
            true,
            false,
            StatusCode::BAD_REQUEST,
        ),
        // WebSocket is reserved for the command watch.
        (
            "GET",
            format!("/agent/exec/commands/watch?{TARGET}"),
            true,
            false,
            StatusCode::BAD_REQUEST,
        ),
        (
            "POST",
            format!("/agent/files/invoke?{TARGET}"),
            true,
            true,
            StatusCode::BAD_REQUEST,
        ),
        (
            "GET",
            format!("/agent/files/download?{TARGET}"),
            true,
            true,
            StatusCode::BAD_REQUEST,
        ),
    ];
    // Only the listed Execd paths are reachable.
    for (method, path) in [
        ("GET", "/agent/files/pty"),
        ("GET", "/agent/files/control/v1/status"),
        ("POST", "/agent/files/control/v1/checkpoint/prepare"),
        ("GET", "/agent/files/healthz"),
        ("GET", "/agent/files/metrics"),
        ("GET", "/agent/exec/pty"),
        ("GET", "/agent/files"),
        ("POST", "/agent/files/download"),
        ("GET", "/agent/files/upload"),
        ("POST", "/agent/exec/commands/watch"),
        ("GET", "/agent/exec/invoke"),
        ("POST", "/agent/files/invoke/"),
        ("GET", "/agent/files/%69nvoke"),
    ] {
        rejected.push((
            method,
            format!("{path}?{TARGET}"),
            true,
            false,
            StatusCode::NOT_FOUND,
        ));
    }
    for (method, uri, with_binding, upgrade, expected) in rejected {
        let mut request = runtime_request(method, &uri, with_binding.then_some("env"));
        if upgrade {
            request
                .headers_mut()
                .insert("upgrade", "websocket".parse().unwrap());
        }
        let error = prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
            .await
            .unwrap_err();
        assert_eq!(error.status(), expected, "{method} {uri} upgrade={upgrade}");
    }
    // An Environment target cannot be combined with a Binding.
    let error = prepare_agent_data(
        &ext,
        &gateway,
        &mut runtime_request(
            "POST",
            "/agent/files/invoke?target=urn:adx:instance:api",
            Some("env"),
        ),
        IngressSecurity::Tls,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::BAD_REQUEST);

    // An admitted request targets the Binding's Environment on the Execd port and keeps
    // its business query byte for byte.
    let mut request = runtime_request(
        "POST",
        "/agent/files/upload?target=urn:adx:template:demo:1&path=%2Ftmp%2Fa+b&name=x%20y&&flag",
        Some("env"),
    );
    prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
        .await
        .unwrap();
    let direct = direct_route(&request).unwrap();
    assert_eq!(direct.instance_id, binding.current.environment_id);
    assert_eq!(
        direct.target_port,
        crate::agent_api::DEFAULT_EXECD_HTTP_PORT
    );
    assert_eq!(direct.stripped_path, "/upload");
    assert_eq!(
        direct.access_kind,
        data_plane_gateway::ingress::AccessKind::Direct
    );
    assert_eq!(
        request.uri().to_string(),
        "/upload?path=%2Ftmp%2Fa+b&name=x%20y&&flag"
    );
    assert!(request
        .extensions()
        .get::<crate::agent_access::BindingNotice>()
        .is_none());
    let invoke = format!("/agent/exec/invoke?{TARGET}");

    // A missing Binding is not created by data-plane access.
    let error = prepare_agent_data(
        &ext,
        &gateway,
        &mut runtime_request("POST", &invoke, Some("missing")),
        IngressSecurity::Tls,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::NOT_FOUND);
    assert!(state.binding(&scope("missing")).await.unwrap().is_none());
    // Another tenant has no such Binding either.
    let error = prepare_agent_data(
        &ext,
        &gateway,
        &mut {
            let mut request = runtime_request("POST", &invoke, Some("env"));
            request
                .headers_mut()
                .insert("x-adx-auth", "Bearer other".parse().unwrap());
            request
        },
        IngressSecurity::Tls,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::NOT_FOUND);

    // A Binding that is being deleted refuses runtime access.
    state.begin_delete(&scope("env")).await.unwrap();
    let error = prepare_agent_data(
        &ext,
        &gateway,
        &mut runtime_request("POST", &invoke, Some("env")),
        IngressSecurity::Tls,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::CONFLICT);

    // Plaintext listeners never carry these requests.
    state.finish_delete(&binding).await.unwrap();
    state.create_binding(scope("env")).await.unwrap();
    let error = prepare_agent_data(
        &ext,
        &gateway,
        &mut runtime_request("POST", &invoke, Some("env")),
        IngressSecurity::Plaintext,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::UPGRADE_REQUIRED);

    // Without Execd access the proxies are not offered.
    let unconfigured = AgentExtension::new(Arc::new(AgentApi {
        managed: api.managed.clone(),
        request_timeout: api.request_timeout,
        execd_http_port: api.execd_http_port,
        execd_access: false,
    }));
    let error = prepare_agent_data(
        &unconfigured,
        &gateway,
        &mut runtime_request("POST", &invoke, Some("env")),
        IngressSecurity::Tls,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status(), StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn runtime_access_proxies_to_execd_with_the_injected_token() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Execd decodes its query with plain percent decoding: the Gateway must not
    // re-encode it, or "a+b" would silently become a different path.
    const QUERY: &str = "path=%2Ftmp%2Fa+b&name=x%20y";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen_tx, mut seen) = mpsc::unbounded_channel();
    let execd_task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let seen_tx = seen_tx.clone();
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |mut req: Request<Incoming>| {
                            let seen_tx = seen_tx.clone();
                            async move {
                                let uri = req.uri().to_string();
                                let method = req.method().to_string();
                                let headers = req.headers().clone();
                                // Execd authenticates the token the Ingress injects. None of
                                // the caller's credentials may survive to the Environment.
                                assert_eq!(headers["x-auth"], "runtime-secret");
                                for name in [
                                    "authorization",
                                    "x-adx-auth",
                                    "x-adx-binding-id",
                                    "x-adx-parameters",
                                ] {
                                    assert!(!headers.contains_key(name), "{name} reached Execd");
                                }
                                let response = if req.headers().contains_key("upgrade") {
                                    let upgrade = hyper::upgrade::on(&mut req);
                                    tokio::spawn(async move {
                                        let mut stream = TokioIo::new(upgrade.await.unwrap());
                                        let mut bytes = [0; 5];
                                        stream.read_exact(&mut bytes).await.unwrap();
                                        stream.write_all(&bytes).await.unwrap();
                                    });
                                    Response::builder()
                                        .status(101)
                                        .header("connection", "upgrade")
                                        .header("upgrade", "websocket")
                                        .header("sec-websocket-accept", "test-accept")
                                        .body(Full::new(Bytes::new()))
                                        .unwrap()
                                } else {
                                    let body = req.into_body().collect().await.unwrap().to_bytes();
                                    Response::builder()
                                        .status(200)
                                        .body(Full::new(body))
                                        .unwrap()
                                };
                                seen_tx.send((method, uri)).unwrap();
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        }),
                    )
                    .with_upgrades()
                    .await;
            });
        }
    });
    let node = Arc::new(
        Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
            .parse()
            .unwrap()]))
        .with_route_enforcement(),
    );
    let node_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node_listener.local_addr().unwrap();
    let node_task = {
        let node = node.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = node_listener.accept().await.unwrap();
                let node = node.clone();
                tokio::spawn(async move {
                    let _ = node.serve_h2(stream).await;
                });
            }
        })
    };
    let (_gateway, _, routes) = fixture_with_routes().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    state.publish("tenant", &draft("demo")).await.unwrap();
    let binding = state.create_binding(scope("env")).await.unwrap();
    let route: RouteInfo = serde_json::from_value(serde_json::json!({
        "instanceID":binding.current.environment_id,"instanceStatus":{"code":3},"tenantID":"tenant",
        "environmentID":"runtime","environmentIP":"127.0.0.1","nodeProxyAddress":node_address.to_string()
    }))
    .unwrap();
    node.activate_route(
        route.instance_id.clone(),
        route.environment_id.clone(),
        route.environment_ip.parse().unwrap(),
    )
    .await;
    routes.put(route);
    let gateway = Arc::new(
        Ingress::new(
            Arc::new(IngressRouteResolver::new(routes.clone())),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::with_verifier(Arc::new(Identity)),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        )
        .with_execd_access(Arc::new(
            data_plane_gateway::ingress::environment_files::ExecdAccess::new(
                port,
                "runtime-secret".into(),
            )
            .unwrap(),
        ))
        .with_extension(Arc::new(AgentExtension::new(Arc::new(AgentApi {
            managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
                remote_control(adx_activator::Activator::new(
                    state.clone(),
                    Arc::new(Backend::default()),
                ))
                .await,
            ))),
            request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
            execd_http_port: port,
            execd_access: true,
        })))),
    );
    let (mut sender, server, client) = connection(gateway, IngressSecurity::Tls).await;
    let caller = |method: &str, path: &str, binding: &str, body: Full<Bytes>| {
        Request::builder()
            .method(method)
            .uri(format!("{path}?target=urn:adx:template:demo:1&{QUERY}"))
            .header("x-adx-auth", "Bearer tenant")
            .header("x-adx-binding-id", binding)
            .header("authorization", "Bearer caller-secret")
            .header("x-auth", "caller-x-auth")
            .header("x-adx-parameters", "llm_api_key=sk-leak")
            .header("x-business", "kept")
            .body(body)
            .unwrap()
    };

    // A missing Binding is refused before anything reaches Execd.
    let response = sender
        .send_request(caller(
            "POST",
            "/agent/exec/invoke",
            "missing",
            Full::new(Bytes::new()),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(json(response).await["error"]["kind"], "not_found");
    assert!(seen.try_recv().is_err());

    // Upload: the request body is forwarded unchanged and the query is not re-encoded.
    let payload = Bytes::from_static(b"file-contents\x00\xff");
    let response = sender
        .send_request(caller(
            "POST",
            "/agent/files/upload",
            "env",
            Full::new(payload.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.collect().await.unwrap().to_bytes(), payload);
    assert_eq!(
        seen.recv().await.unwrap(),
        ("POST".to_owned(), format!("/upload?{QUERY}"))
    );

    // Every listed path reaches its Execd counterpart with the same method and query.
    for (method, path, execd) in [
        ("GET", "/agent/files/download", "/download"),
        ("GET", "/agent/files/upload/status", "/upload/status"),
        ("POST", "/agent/files/upload/commit", "/upload/commit"),
        ("POST", "/agent/files/invoke", "/invoke"),
        ("POST", "/agent/exec/invoke", "/invoke"),
    ] {
        let response = sender
            .send_request(caller(
                method,
                path,
                "env",
                Full::new(Bytes::from_static(b"body")),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.collect().await.unwrap().to_bytes(),
            Bytes::from_static(b"body")
        );
        assert_eq!(
            seen.recv().await.unwrap(),
            (method.to_owned(), format!("{execd}?{QUERY}"))
        );
    }

    // The command watch is tunnelled as a WebSocket; frames are not inspected.
    let mut watch = caller(
        "GET",
        "/agent/exec/commands/watch",
        "env",
        Full::new(Bytes::new()),
    );
    watch
        .headers_mut()
        .insert("connection", "upgrade".parse().unwrap());
    watch
        .headers_mut()
        .insert("upgrade", "websocket".parse().unwrap());
    let mut response = sender.send_request(watch).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let mut upgraded = TokioIo::new(hyper::upgrade::on(&mut response).await.unwrap());
    upgraded.write_all(b"\x82\x03abc").await.unwrap();
    let mut echoed = [0; 5];
    upgraded.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"\x82\x03abc");
    assert_eq!(
        seen.recv().await.unwrap(),
        ("GET".to_owned(), format!("/commands/watch?{QUERY}"))
    );
    execd_task.abort();
    node_task.abort();
    server.abort();
    client.abort();
}
