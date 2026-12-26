use adx_observability::trace::{self, Trace};
use http::{HeaderMap, HeaderValue};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

fn assert_correlation(
    spans: &[SpanData],
    expected_parent: Option<&str>,
    expected_session: Option<&str>,
) {
    for span in spans {
        assert_eq!(
            attribute(span, "adx.parent_request_id").as_deref(),
            expected_parent,
            "{}",
            span.name
        );
        assert_eq!(
            attribute(span, "gen_ai.conversation.id").as_deref(),
            expected_session,
            "{}",
            span.name
        );
    }
}

#[tokio::test]
async fn request_correlation_flows_through_http_and_grpc_with_bounded_values() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    let mut headers = HeaderMap::new();
    headers.insert(
        trace::PARENT_REQUEST_ID_HEADER,
        HeaderValue::from_static("gw-request-1"),
    );
    headers.insert(
        trace::SESSION_ID_HEADER,
        HeaderValue::from_static("session-1"),
    );
    Trace::http_with_correlation("POST", "/invoke", None, None, None)
        .with_request_correlation_headers(&headers)
        .run(async {
            Trace::child("http_child").run(async {}).await;
            let mut outgoing = HeaderMap::new();
            trace::inject_headers(&mut outgoing);
            assert_eq!(
                outgoing
                    .get(trace::PARENT_REQUEST_ID_HEADER)
                    .and_then(|value| value.to_str().ok()),
                Some("gw-request-1")
            );
            assert_eq!(
                outgoing
                    .get(trace::SESSION_ID_HEADER)
                    .and_then(|value| value.to_str().ok()),
                Some("session-1")
            );
            let mut metadata = tonic::metadata::MetadataMap::new();
            trace::inject_metadata(&mut metadata);
            assert_eq!(
                metadata
                    .get(trace::PARENT_REQUEST_ID_HEADER)
                    .and_then(|value| value.to_str().ok()),
                Some("gw-request-1")
            );
            assert_eq!(
                metadata
                    .get(trace::SESSION_ID_HEADER)
                    .and_then(|value| value.to_str().ok()),
                Some("session-1")
            );
            let propagated = trace::propagation_headers();
            assert!(propagated.contains(&(
                trace::PARENT_REQUEST_ID_HEADER.to_owned(),
                "gw-request-1".to_owned()
            )));
            assert!(
                propagated.contains(&(trace::SESSION_ID_HEADER.to_owned(), "session-1".to_owned()))
            );
        })
        .await;
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert_correlation(&spans, Some("gw-request-1"), Some("session-1"));

    exporter.reset();
    let mut request = tonic::Request::new(());
    request.metadata_mut().insert(
        trace::PARENT_REQUEST_ID_HEADER,
        "gw-request-2".parse().unwrap(),
    );
    request
        .metadata_mut()
        .insert(trace::SESSION_ID_HEADER, "session-2".parse().unwrap());
    Trace::rpc("coordinator.create_environment", &request)
        .run(async {
            Trace::child("grpc_child").run(async {}).await;
        })
        .await;
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert_correlation(&spans, Some("gw-request-2"), Some("session-2"));

    exporter.reset();
    let long = "a".repeat(trace::MAX_CORRELATION_BYTES + 1);
    let mut invalid = HeaderMap::new();
    invalid.insert(
        trace::PARENT_REQUEST_ID_HEADER,
        HeaderValue::from_str(&long).unwrap(),
    );
    invalid.insert(
        trace::SESSION_ID_HEADER,
        HeaderValue::from_static("bad value"),
    );
    Trace::http_with_correlation("GET", "/api/instances", None, None, None)
        .with_request_correlation_headers(&invalid)
        .run(async {
            Trace::child("invalid_child").run(async {}).await;
        })
        .await;
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert_correlation(&spans, None, None);
}
