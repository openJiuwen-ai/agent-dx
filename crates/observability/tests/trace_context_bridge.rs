use adx_observability::trace::{self, Trace};
use http::HeaderValue;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

fn span_attribute(span: &opentelemetry_sdk::trace::SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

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
    assert_eq!(
        trace::derived_trace_id("0123456789abcdef0123456789abcdef"),
        "0123456789abcdef0123456789abcdef"
    );
    assert_eq!(
        trace::derived_trace_id("0123456789ABCDEF0123456789ABCDEF"),
        "0123456789abcdef0123456789abcdef"
    );
    assert_eq!(
        trace::derived_trace_id("123"),
        "a665a45920422f9d417e4867efdc4fb8"
    );
    assert_eq!(
        trace::derived_trace_id("123456789abc"),
        "439087482d21d57584b6d1a26cc9e384"
    );

    let undecodable = HeaderValue::from_bytes(b"\xff").unwrap();
    assert_eq!(trace::traceparent_header(None), None);
    assert_eq!(trace::traceparent_header(Some(&undecodable)), Some(""));
    assert_eq!(
        trace::traceparent_header(Some(&HeaderValue::from_static("abc"))),
        Some("abc")
    );
    let cases = [
        ("missing", None, "e2e-invoke-0007", "missing_traceparent"),
        (
            "empty",
            Some(""),
            "correlation-empty",
            "invalid_traceparent",
        ),
        (
            "blank",
            Some("   "),
            "correlation-blank",
            "invalid_traceparent",
        ),
        (
            "undecodable",
            trace::traceparent_header(Some(&undecodable)),
            "correlation-undecodable",
            "invalid_traceparent",
        ),
        (
            "malformed",
            Some("00-not-a-w3c-traceparent-01"),
            "correlation-malformed",
            "invalid_traceparent",
        ),
    ];
    let mut expected_cases = Vec::new();
    for (name, parent, correlation, source) in cases {
        let trace =
            Trace::http_with_correlation("POST", "/api/agent", parent, None, Some(correlation));
        let trace_id = trace.run(async { trace::trace_id() }).await;
        let expected_trace_id = trace::derived_trace_id(correlation);
        assert_eq!(
            trace_id.as_deref(),
            Some(expected_trace_id.as_str()),
            "{name}: derived trace id"
        );
        expected_cases.push((name, correlation, source, expected_trace_id));
    }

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

    let _ = Trace::http_with_correlation("GET", "/healthz", None, None, None)
        .run(async {})
        .await;
    let _ = Trace::http_with_correlation(
        "GET",
        "/metrics",
        Some("00-not-a-w3c-traceparent-01"),
        None,
        None,
    )
    .run(async {})
    .await;

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    for (name, correlation, source, expected_trace_id) in expected_cases {
        let span = spans
            .iter()
            .find(|span| span_attribute(span, "adx.correlation_id").as_deref() == Some(correlation))
            .unwrap_or_else(|| panic!("{name}: derived span missing"));
        assert_eq!(span.name, "POST /api/agent", "{name}");
        assert_eq!(
            span.parent_span_id.to_string(),
            "0000000000000000",
            "{name}"
        );
        assert!(!span.parent_span_is_remote, "{name}");
        assert_eq!(
            span_attribute(span, "adx.parent.source").as_deref(),
            Some(source),
            "{name}"
        );
        assert_eq!(
            span.span_context.trace_id().to_string(),
            expected_trace_id,
            "{name}"
        );
    }

    let root = spans
        .iter()
        .find(|span| span.name == "GET /healthz")
        .expect("root span");
    assert_eq!(root.parent_span_id.to_string(), "0000000000000000");
    assert!(!root.parent_span_is_remote);
    assert_eq!(
        span_attribute(root, "adx.parent.source").as_deref(),
        Some("missing_traceparent")
    );
    assert!(span_attribute(root, "adx.correlation_id").is_none());

    let invalid_root = spans
        .iter()
        .find(|span| span.name == "GET /metrics")
        .expect("invalid root span");
    assert_eq!(invalid_root.parent_span_id.to_string(), "0000000000000000");
    assert!(!invalid_root.parent_span_is_remote);
    assert_eq!(
        span_attribute(invalid_root, "adx.parent.source").as_deref(),
        Some("invalid_traceparent")
    );
    assert!(span_attribute(invalid_root, "adx.correlation_id").is_none());

    let forwarded = spans
        .iter()
        .find(|span| {
            span.name == "POST /api/agent"
                && span.span_context.trace_id().to_string() == "11111111111111111111111111111111"
        })
        .expect("forwarded span");
    assert_eq!(forwarded.parent_span_id.to_string(), "2222222222222222");
    assert_eq!(
        span_attribute(forwarded, "adx.parent.source").as_deref(),
        Some("traceparent")
    );
    assert!(span_attribute(forwarded, "adx.correlation_id").is_none());

    let headers = Trace::remote("handshake", Some(parent), None)
        .run(async { trace::propagation_headers() })
        .await;
    assert!(headers
        .iter()
        .any(|(key, value)| key == "traceparent"
            && value.contains("11111111111111111111111111111111")));
    assert!(trace::propagation_headers().is_empty());
}
