use super::*;
use serde_json::json;

fn encoded(rows: serde_json::Value) -> serde_json::Value {
    json!({
        "creations": [2, 3, 4],
        "interruptions": rows,
        "worker_incidents": 5,
        "recoveries": [6, 7, 8],
    })
}

#[test]
fn legacy_interruption_counts_keep_their_original_reason_labels() {
    let old_row = vec![u64::MAX, 11, 12, 13, 14, 15, 16];
    let counters: BusinessCounters =
        serde_json::from_value(encoded(json!([old_row, old_row, old_row, old_row]))).unwrap();
    for row in counters.interruptions {
        assert_eq!(row.to_vec(), vec![u64::MAX, 11, 0, 12, 13, 14, 15, 16]);
    }
    assert_eq!(counters.creations, [2, 3, 4]);
    assert_eq!(counters.recoveries, [6, 7, 8]);
    let roundtrip: BusinessCounters =
        serde_json::from_value(serde_json::to_value(&counters).unwrap()).unwrap();
    assert_eq!(roundtrip, counters);
}

#[test]
fn all_current_interruption_reasons_roundtrip_without_relabeling() {
    let row = vec![10, 11, 12, 13, 14, 15, 16, u64::MAX];
    let counters: BusinessCounters =
        serde_json::from_value(encoded(json!([row, row, row, row]))).unwrap();
    for values in counters.interruptions {
        assert_eq!(values.to_vec(), row);
    }
    assert_eq!(
        serde_json::to_value(&counters).unwrap()["interruptions"],
        json!([row, row, row, row])
    );
}

#[test]
fn malformed_interruption_rows_remain_errors() {
    for width in [0, 6, 9] {
        let row = vec![0; width];
        assert!(
            serde_json::from_value::<BusinessCounters>(encoded(json!([row, row, row, row])))
                .is_err()
        );
    }
}
