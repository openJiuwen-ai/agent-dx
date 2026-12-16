use adx_observability::trace::{self, Trace};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

#[tokio::test]
async fn correlation_ids_seed_deterministic_traces_and_traceparent_wins() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    assert_eq!(trace::correlation_id(Some("t"), Some("r")), Some("t"));
    assert_eq!(trace::correlation_id(None, Some("r")), Some("r"));
    assert_eq!(trace::correlation_id(Some("  "), Some("r")), Some("r"));
    assert_eq!(trace::correlation_id(None, None), None);

    let derived = trace::derived_trace_id("e2e-invoke-0007");
    assert_eq!(derived.len(), 32);
    assert_eq!(derived, trace::derived_trace_id("e2e-invoke-0007"));
    assert_ne!(derived, trace::derived_trace_id("e2e-invoke-0008"));
    assert_ne!(
        trace::derived_trace_id("00000000000000000000000000000000"),
        "00000000000000000000000000000000"
    );

    let empty_parent = Trace::http_with_correlation(
        "POST",
        "/api/agent",
        Some("  "),
        None,
        Some("e2e-invoke-0007"),
    )
    .run(async { trace::trace_id() })
    .await
    .expect("derived trace id");
    assert_eq!(empty_parent, derived);

    let from_correlation =
        Trace::http_with_correlation("POST", "/api/agent", None, None, Some("e2e-invoke-0007"))
            .run(async { trace::trace_id() })
            .await
            .expect("derived trace id");
    assert_eq!(from_correlation, derived);

    let parent = "00-11111111111111111111111111111111-2222222222222222-01";
    let (trace_id, traceparent) = Trace::http_with_correlation(
        "POST",
        "/api/agent",
        Some(parent),
        None,
        Some("e2e-invoke-0007"),
    )
    .run(async { (trace::trace_id(), trace::traceparent()) })
    .await;
    assert_eq!(
        trace_id.as_deref(),
        Some("11111111111111111111111111111111")
    );
    assert!(traceparent
        .unwrap()
        .contains("11111111111111111111111111111111"));

    // A malformed traceparent cannot provide a parent; the correlation id must
    // still seed the trace instead of starting an unrelated random root.
    let (invalid_trace_id, invalid_span_id) = Trace::http_with_correlation(
        "POST",
        "/api/agent",
        Some("00-not-a-w3c-traceparent-01"),
        None,
        Some("e2e-invoke-0007"),
    )
    .run(async { trace::log_context() })
    .await;
    assert_eq!(invalid_trace_id, derived);
    assert!(!invalid_span_id.is_empty());

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let derived_spans = spans
        .iter()
        .filter(|span| span.span_context.trace_id().to_string() == derived)
        .collect::<Vec<_>>();
    assert_eq!(derived_spans.len(), 3);
    for span in &derived_spans {
        assert_ne!(span.parent_span_id.to_string(), "0000000000000000");
    }
    assert_eq!(
        derived_spans[0].parent_span_id,
        derived_spans[1].parent_span_id
    );
    assert_eq!(
        derived_spans[0].parent_span_id,
        derived_spans[2].parent_span_id
    );

    let forwarded = spans
        .iter()
        .find(|span| span.span_context.trace_id().to_string() == "11111111111111111111111111111111")
        .expect("forwarded span");
    assert_eq!(forwarded.parent_span_id.to_string(), "2222222222222222");

    let headers = Trace::remote("handshake", Some(parent), None)
        .run(async { trace::propagation_headers() })
        .await;
    assert!(headers
        .iter()
        .any(|(key, value)| key == "traceparent"
            && value.contains("11111111111111111111111111111111")));
    assert!(trace::propagation_headers().is_empty());

    let trace = "33333333333333333333333333333333";
    let parent_span = "4444444444444444";
    let unsupported = format!("00-{trace}-{parent_span}-03");
    let (trace_id, span_id) =
        Trace::http_with_correlation("GET", "/api/instances", Some(&unsupported), None, None)
            .run(async { (trace::trace_id(), trace::log_context()) })
            .await;
    assert_eq!(trace_id.as_deref(), Some(trace));
    assert!(!span_id.1.is_empty());

    // gRPC metadata takes the same extraction path.
    let mut request = tonic::Request::new(());
    request
        .metadata_mut()
        .insert("traceparent", unsupported.parse().unwrap());
    let grpc = Trace::rpc("node.status", &request);
    let grpc_trace = grpc.trace_id();
    assert_eq!(grpc_trace.as_deref(), Some(trace));
    drop(grpc);

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    for name in ["GET /api/instances", "node.status"] {
        let span = spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| panic!("{name} span missing"));
        assert_eq!(span.span_context.trace_id().to_string(), trace);
        assert_eq!(span.parent_span_id.to_string(), parent_span);
        assert!(span.span_context.is_sampled());
    }

    // 0x02 keeps the caller's unsampled decision: no ADX span is exported.
    let before = spans.len();
    let unsampled = format!("00-{trace}-{parent_span}-02");
    let (unsampled_trace, _) =
        Trace::http_with_correlation("GET", "/api/instances", Some(&unsampled), None, None)
            .run(async { (trace::trace_id(), trace::log_context()) })
            .await;
    assert_eq!(unsampled_trace.as_deref(), Some(trace));
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(
        spans.len(),
        before,
        "unsampled parent must not export spans"
    );
}
