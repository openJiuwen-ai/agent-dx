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

#[test]
fn deltas_preserve_u64_and_retirement_does_not_recount() {
    let mut update = CounterUpdate::new("environment:test".into(), None).unwrap();
    update.value.creations[0] = u64::MAX;
    let facts: serde_json::Value = serde_json::from_str(&update.argument().unwrap()).unwrap();
    assert_eq!(facts[6][0], json!(["0", u64::MAX.to_string()]));
    let encoded = encode(&update.value).unwrap();
    let mut retired = CounterUpdate::new("environment:test".into(), Some(encoded)).unwrap();
    retired.defer_retirement(7);
    let facts: serde_json::Value = serde_json::from_str(&retired.argument().unwrap()).unwrap();
    assert_eq!(facts[6], json!([]));
    assert_eq!(facts[3], "retired-pending:7:environment:test");
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn scale08_atomic_summary_handles_unsigned_precision_and_overflow() {
    let rig = crate::storage::transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let key = format!("{}:business", store.key);
    let script = format!("{} local facts=cjson.decode(ARGV[1]); business_apply(KEYS[1],facts); redis.call('HSET',KEYS[1],facts[1],facts[3]); return 1",crate::storage::business_summary::APPLY);
    let mut update = CounterUpdate::new("environment:unsigned".into(), None).unwrap();
    update.value.creations[0] = u64::MAX - 1;
    let mut command = redis::cmd("EVAL");
    command
        .arg(&script)
        .arg(1)
        .arg(&key)
        .arg(update.argument().unwrap());
    assert_eq!(store.query::<u8>(command).await.unwrap(), 1);
    let old = encode(&update.value).unwrap();
    let mut update = CounterUpdate::new("environment:unsigned".into(), Some(old)).unwrap();
    update.value.creations[0] = u64::MAX;
    let mut command = redis::cmd("EVAL");
    command
        .arg(&script)
        .arg(1)
        .arg(&key)
        .arg(update.argument().unwrap());
    assert_eq!(store.query::<u8>(command).await.unwrap(), 1);
    let mut read = redis::cmd("HGET");
    read.arg(format!("{key}:summary")).arg("0");
    assert_eq!(
        store.query::<String>(read).await.unwrap(),
        u64::MAX.to_string()
    );
    let mut overflow = CounterUpdate::new("environment:overflow".into(), None).unwrap();
    overflow.value.creations[0] = 1;
    let mut command = redis::cmd("EVAL");
    command
        .arg(&script)
        .arg(1)
        .arg(&key)
        .arg(overflow.argument().unwrap());
    assert_eq!(store.query::<u8>(command).await.unwrap(), 1);
    let mut read = redis::cmd("HEXISTS");
    read.arg(&key).arg("environment:overflow");
    assert_eq!(
        store.query::<u8>(read).await.unwrap(),
        1,
        "summary overflow must not reject an otherwise valid lifecycle commit"
    );
    let mut read = redis::cmd("HGET");
    read.arg(format!("{key}:summary")).arg("ready");
    assert_eq!(store.query::<String>(read).await.unwrap(), "0");
}
