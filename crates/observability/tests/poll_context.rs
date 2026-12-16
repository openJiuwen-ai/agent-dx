use adx_observability::trace::Trace;
use opentelemetry::trace::Status;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

#[tokio::test]
async fn poll_context_marks_descendants_and_preserves_child_failures() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    let mut root = Trace::child("poll-entry");
    root.mark_poll(Some("env-1"));
    root.run(async {
        Trace::child("success-child").run(async {}).await;
        let failed = Trace::child("failing-child")
            .run_result(async { Err::<(), &'static str>("retryable") })
            .await;
        assert!(failed.is_err());
        Trace::child("retry-success").run(async {}).await;
    })
    .await;

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let find = |name: &str| {
        spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| panic!("{name} span missing"))
    };
    for name in [
        "poll-entry",
        "success-child",
        "failing-child",
        "retry-success",
    ] {
        let span = find(name);
        assert!(span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "telemetry.kind" && attribute.value.to_string() == "poll"
        }));
        assert!(span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "environment.id" && attribute.value.to_string() == "env-1"
        }));
    }
    let entry = find("poll-entry");
    assert!(entry.attributes.iter().any(|attribute| {
        attribute.key.as_str() == "telemetry.poll.failed"
            && matches!(attribute.value, opentelemetry::Value::Bool(true))
    }));
    assert!(matches!(find("failing-child").status, Status::Error { .. }));
}
