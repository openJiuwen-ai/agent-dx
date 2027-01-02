//! Shared buckets for the Meta service and DFS caller intervals.
use afs_metrics::{HistogramOpts, HistogramVec, MetricsError, Registry};

pub(crate) fn register(
    registry: &Registry,
    name: &str,
    help: &str,
) -> Result<HistogramVec, MetricsError> {
    let buckets = [
        0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
        0.05, 0.1, 0.25, 0.5, 1.0,
    ];
    let histogram = HistogramVec::new(
        HistogramOpts::new(name, help).buckets(buckets.to_vec()),
        &["method"],
    )?;
    afs_metrics::register_collector(registry, &histogram)?;
    Ok(histogram)
}
