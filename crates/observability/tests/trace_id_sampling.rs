use adx_observability::trace::Trace;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};

#[tokio::test]
async fn ratio_sampling_uses_hashed_trace_ids_for_short_correlation_values() {
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            0.01,
        ))))
        .build();
    opentelemetry::global::set_tracer_provider(provider);

    // Fixed decisions for ParentBased(TraceIdRatioBased(0.01)): both decimal and
    // short hexadecimal correlations must follow their hashed trace-id bits.
    let cases = [
        ("1", "6b86b273ff34fce19d6b804eff5a3f57", false),
        ("105", "1253e9373e781b7500266caa55150e08", true),
        ("123456789abc", "439087482d21d57584b6d1a26cc9e384", false),
        ("123456789abc0019", "1e46c186d90053da0117df9f1e2c22ce", true),
    ];
    for (correlation, expected_trace_id, expected_sampled) in cases {
        let trace = Trace::http_with_correlation("GET", "/healthz", None, None, Some(correlation));
        assert_eq!(
            trace.trace_id().as_deref(),
            Some(expected_trace_id),
            "{correlation}"
        );
        assert_eq!(trace.is_recording(), expected_sampled, "{correlation}");
        trace.run(async {}).await;
    }
}
