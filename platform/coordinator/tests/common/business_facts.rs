//! Independent durable totals, shared by component and process failure tests.
use super::BusinessCounters;

// Sum object and retired-bucket facts instead of calling production summary
// aggregation. Ignore history coverage timestamps: they are not cumulative counts.
pub async fn totals(
    connection: &mut redis::aio::MultiplexedConnection,
    control_key: &str,
) -> BusinessCounters {
    let facts: Vec<String> = redis::cmd("HVALS")
        .arg(format!("{control_key}:business"))
        .query_async(connection)
        .await
        .unwrap();
    let mut total = BusinessCounters::default();
    for fact in facts {
        let value: BusinessCounters = serde_json::from_str(&fact).unwrap();
        for (sum, value) in total.creations.iter_mut().zip(value.creations) {
            *sum += value;
        }
        for (sum, value) in total
            .interruptions
            .iter_mut()
            .flatten()
            .zip(value.interruptions.into_iter().flatten())
        {
            *sum += value;
        }
        total.worker_incidents += value.worker_incidents;
        for (sum, value) in total.recoveries.iter_mut().zip(value.recoveries) {
            *sum += value;
        }
    }
    total
}
