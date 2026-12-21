use adx_observability::trace::{self, Trace};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

#[tokio::test]
async fn suppressed_flows_keep_trace_ids_but_export_no_spans_including_children() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    let trace_id = "11111111111111111111111111111111";
    let parent = format!("00-{trace_id}-2222222222222222-01");

    let (seen_trace, propagation) = Trace::http_suppressed(
        "GET",
        "/api/instances",
        Some(&parent),
        None,
        Some("e2e-correlation"),
    )
    .scope_future(async {
        let child = Trace::child("child.work");
        let propagation = child
            .run(async {
                let (log_trace, log_span) = trace::log_context();
                assert_eq!(log_trace, trace_id);
                assert!(!log_span.is_empty());
                trace::traceparent().unwrap_or_default()
            })
            .await;
        // Simulate a downstream service receiving the unsampled W3C parent.
        let downstream = Trace::remote("downstream.rpc", Some(&propagation), None);
        downstream.run(async {}).await;
        (trace::trace_id(), propagation)
    })
    .await;
    assert_eq!(seen_trace.as_deref(), Some(trace_id));
    assert!(propagation.starts_with("00-"));
    assert!(propagation.ends_with("-00"));

    Trace::suppressed_child("environment.authority_reconcile")
        .scope_future(async {
            Trace::child("environment.execute")
                .run(async {
                    Trace::child("environment.state.commit").run(async {}).await;
                })
                .await;
        })
        .await;

    let mut request = tonic::Request::new(());
    request.metadata_mut().insert(
        "traceparent",
        format!("00-{trace_id}-5555555555555555-01")
            .parse()
            .unwrap(),
    );
    let rpc_trace_id = Trace::rpc_suppressed("node.delete_environment", &request)
        .scope_future(async {
            Trace::child("environment.queue")
                .scope_future(async { Trace::child("environment.execute").run(async {}).await })
                .await;
            trace::trace_id()
        })
        .await;
    assert_eq!(rpc_trace_id.as_deref(), Some(trace_id));

    // Control: a normal sampled request still exports its span tree.
    Trace::remote("normal.request", Some(&parent), None)
        .scope_future(async {
            Trace::child("normal.child").run(async {}).await;
        })
        .await;

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(
        spans.len(),
        2,
        "only the normal tree is exported: {spans:?}"
    );
    assert!(spans.iter().all(|span| span.name.starts_with("normal.")));
    provider.shutdown().unwrap();
}
