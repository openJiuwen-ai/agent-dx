use adx_observability::trace::{self, Trace};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

#[tokio::test]
async fn nonstandard_traceparent_flags_reach_adx_without_losing_parent() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    let trace_id = "11111111111111111111111111111111";
    let parent_span = "2222222222222222";
    let parent = format!("00-{trace_id}-{parent_span}-03");

    let http_trace = Trace::http_with_correlation(
        "POST",
        "/api/environment/v1/environments",
        Some(&parent),
        None,
        Some("e2e-correlation"),
    );
    let (http_trace_id, http_parent) = http_trace
        .run(async { (trace::trace_id(), trace::traceparent().unwrap_or_default()) })
        .await;
    assert_eq!(http_trace_id.as_deref(), Some(trace_id));
    assert!(http_parent.contains(&format!("-{trace_id}-")));

    let mut request = tonic::Request::new(());
    request.metadata_mut().insert(
        "traceparent",
        format!("00-{trace_id}-3333333333333333-05")
            .parse()
            .unwrap(),
    );
    let rpc_trace_id = Trace::rpc("coordinator.create_environment", &request)
        .run(async { trace::trace_id() })
        .await;
    assert_eq!(rpc_trace_id.as_deref(), Some(trace_id));

    // flags=02 carries an explicit unsampled parent decision: keep the trace
    // id, but do not export spans under it.
    let unsampled = format!("00-{trace_id}-4444444444444444-02");
    let unsampled_trace_id = Trace::http_with_correlation(
        "POST",
        "/api/environment/v1/environments",
        Some(&unsampled),
        None,
        Some("e2e-correlation"),
    )
    .run(async { trace::trace_id() })
    .await;
    assert_eq!(unsampled_trace_id.as_deref(), Some(trace_id));

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2, "sampled spans only: {spans:?}");
    let http = spans
        .iter()
        .find(|span| span.name == "POST /api/environment/v1/environments")
        .expect("http span");
    assert_eq!(http.span_context.trace_id().to_string(), trace_id);
    assert_eq!(http.parent_span_id.to_string(), parent_span);
    let rpc = spans
        .iter()
        .find(|span| span.name == "coordinator.create_environment")
        .expect("rpc span");
    assert_eq!(rpc.span_context.trace_id().to_string(), trace_id);
    assert_eq!(rpc.parent_span_id.to_string(), "3333333333333333");

    let active = Trace::remote(
        "test.inject",
        Some("00-55555555555555555555555555555555-6666666666666666-01"),
        Some("vendor=value"),
    );
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
            .parse()
            .unwrap(),
    );
    headers.insert("tracestate", "stale=stale".parse().unwrap());
    active.scope(|| trace::inject_headers(&mut headers));
    assert!(headers["traceparent"]
        .to_str()
        .unwrap()
        .contains("55555555555555555555555555555555"));
    assert_ne!(headers["tracestate"].to_str().unwrap(), "stale=stale");

    let mut request = tonic::Request::new(());
    request.metadata_mut().insert(
        "traceparent",
        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
            .parse()
            .unwrap(),
    );
    request
        .metadata_mut()
        .insert("tracestate", "stale=stale".parse().unwrap());
    active.scope(|| trace::inject_metadata(request.metadata_mut()));
    assert!(request
        .metadata()
        .get("traceparent")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("55555555555555555555555555555555"));
    assert_ne!(
        request
            .metadata()
            .get("tracestate")
            .unwrap()
            .to_str()
            .unwrap(),
        "stale=stale"
    );
    provider.shutdown().unwrap();
}
