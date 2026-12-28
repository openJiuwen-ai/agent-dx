use super::*;

fn key(id: &str) -> WriteKey {
    WriteKey::new("peer", "holder-session", "home-session", id).unwrap()
}

#[test]
fn query_never_claims_execution_or_replays_a_short_append() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"abc");
    assert!(receipts.query(&key("1"), digest).is_err());
    let result = receipts.execute(key("1"), digest, || {
        assert!(receipts.query(&key("1"), digest).is_err());
        assert!(
            receipts
                .execute(key("1"), digest, || unreachable!())
                .is_err()
        );
        Ok(1)
    });
    assert_eq!(result.unwrap(), 1);
    assert_eq!(receipts.query(&key("1"), digest).unwrap(), 1);
    assert_eq!(
        receipts
            .execute(key("1"), digest, || unreachable!())
            .unwrap(),
        1
    );
    let changed = blake3::hash(b"xyz");
    assert!(
        receipts
            .execute(key("1"), changed, || unreachable!())
            .is_err()
    );
    assert!(receipts.query(&key("1"), changed).is_err());
    for (peer, holder, home) in [
        ("other", "holder-session", "home-session"),
        ("peer", "old", "home-session"),
        ("peer", "holder-session", "old"),
    ] {
        let other = WriteKey::new(peer, holder, home, "1").unwrap();
        assert!(receipts.query(&other, digest).is_err());
    }
}

#[test]
fn capacity_never_advances_past_pending_and_eviction_fences_late_writes() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"abc");
    let next = (MAX_RECEIPTS + 1).to_string();
    receipts
        .execute(key("1"), digest, || {
            for seq in (2..=MAX_RECEIPTS).rev() {
                receipts.execute(key(&seq.to_string()), digest, || Ok(3))?;
            }
            assert!(
                receipts
                    .execute(key(&next), digest, || unreachable!())
                    .is_err()
            );
            Ok(3)
        })
        .unwrap();
    receipts.execute(key(&next), digest, || Ok(3)).unwrap();
    assert!(receipts.query(&key("1"), digest).is_err());
    assert!(
        receipts
            .execute(key("1"), digest, || unreachable!())
            .is_err()
    );
}

#[test]
fn sparse_out_of_order_ids_do_not_retire_unseen_writes() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"abc");
    for seq in 1..=MAX_RECEIPTS + 2 {
        receipts
            .execute(key(&(seq * 10).to_string()), digest, || Ok(3))
            .unwrap();
    }
    for id in ["1", "15", "11", "9"] {
        assert_eq!(receipts.execute(key(id), digest, || Ok(2)).unwrap(), 2);
    }
    for id in ["10", "20"] {
        assert!(
            receipts
                .execute(key(id), digest, || unreachable!())
                .is_err()
        );
    }
    for id in [
        "",
        "window-1",
        "write-1",
        "0",
        "01",
        "+1",
        "18446744073709551616",
    ] {
        assert!(WriteKey::new("peer", "holder", "home", id).is_err());
    }
}

#[test]
fn sparse_channels_advance_across_arbitrary_holes_but_never_replay() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"data");
    // More distinct sparse pages than the old bitmap could ever retain.
    for n in 0..=MAX_RECEIPTS * 3 {
        let id = 1 + n * MAX_RECEIPTS;
        receipts
            .execute(key(&id.to_string()), digest, || Ok(2))
            .unwrap();
    }
    assert_eq!(
        receipts
            .0
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .records
            .len(),
        1
    );
    assert_eq!(
        outcome_code(receipts.execute(key("1"), digest, || unreachable!())),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    assert_eq!(
        outcome_code(receipts.query(&key("1"), digest)),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    // An unrelated channel can arrive arbitrarily late.
    assert_eq!(receipts.execute(key("2"), digest, || Ok(1)).unwrap(), 1);
    assert_eq!(
        receipts
            .execute(key("2"), digest, || unreachable!())
            .unwrap(),
        1
    );
}

#[test]
#[ignore = "long regression: crosses the original 4096 sparse-page limit"]
fn alternating_homes_outlive_the_old_receipt_limit() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"append");
    let first = key("1");
    let second = WriteKey::new("peer", "holder-session", "other-home", "2").unwrap();
    let mut writes = 0_u64;
    for n in 0..8_392_710_u64 {
        for (session, id) in [(first.session, n * 2 + 1), (second.session, n * 2 + 2)] {
            receipts
                .execute(WriteKey { session, id }, digest, || {
                    writes += 1;
                    Ok(1)
                })
                .unwrap();
        }
    }
    assert_eq!(writes, 16_785_420);
    let sessions = receipts.0.lock().unwrap();
    assert_eq!(sessions.len(), 2);
    assert!(sessions.values().all(|s| s.records.len() <= MAX_RECEIPTS));
    eprintln!(
        "writes={writes}, channels per Home={:?}",
        sessions
            .values()
            .map(|s| s.records.len())
            .collect::<Vec<_>>()
    );
    drop(sessions);
    for old in [first, second] {
        assert_eq!(
            outcome_code(receipts.execute(old, digest, || unreachable!())),
            afs_error::NODE_OWNER_WRITE_UNKNOWN
        );
    }
}

fn holder_key(index: usize) -> WriteKey {
    WriteKey::new("peer", &format!("generation-{index}"), "home", "1").unwrap()
}

fn outcome_code(outcome: Outcome) -> afs_error::ErrorCode {
    afs_transport::grpc::error_status::status_to_error(outcome.unwrap_err()).code()
}

#[test]
fn expired_holders_release_capacity_without_replaying_late_appends() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"append");
    let live = Arc::new(());
    let old = Arc::new(());
    let late = Arc::downgrade(&old);
    for index in 0..MAX_SESSIONS {
        let lifetime = if index == 0 { &old } else { &live };
        receipts
            .execute_tracked(
                holder_key(index),
                digest,
                || Ok(Some(Arc::downgrade(lifetime))),
                || Ok(6),
            )
            .unwrap();
    }
    assert_eq!(
        outcome_code(receipts.execute(holder_key(MAX_SESSIONS), digest, || unreachable!())),
        afs_error::NODE_OWNER_WRITE_NOT_EXECUTED
    );
    drop(old);
    for index in MAX_SESSIONS..(MAX_SESSIONS * 3) {
        let next = Arc::new(());
        receipts
            .execute_tracked(
                holder_key(index),
                digest,
                || Ok(Some(Arc::downgrade(&next))),
                || Ok(6),
            )
            .unwrap();
    }
    assert_eq!(receipts.query(&holder_key(1), digest).unwrap(), 6);
    assert_eq!(
        outcome_code(receipts.query(&holder_key(0), digest)),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    assert_eq!(
        outcome_code(receipts.execute_tracked(
            holder_key(0),
            digest,
            || Ok(Some(late)),
            || unreachable!()
        )),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    assert_eq!(
        outcome_code(receipts.execute_tracked(
            holder_key(0),
            digest,
            || Err(unknown()),
            || unreachable!()
        )),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
    assert!(receipts.0.lock().unwrap().len() <= MAX_SESSIONS);
}

#[test]
fn session_pressure_never_evicts_a_pending_write_even_after_fencing() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"append");
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    receipts
        .execute_tracked(
            holder_key(0),
            digest,
            || Ok(Some(weak)),
            || {
                drop(owner);
                for index in 1..MAX_SESSIONS {
                    receipts.execute(holder_key(index), digest, || Ok(6))?;
                }
                assert_eq!(
                    outcome_code(receipts.execute(
                        holder_key(MAX_SESSIONS),
                        digest,
                        || unreachable!()
                    )),
                    afs_error::NODE_OWNER_WRITE_NOT_EXECUTED
                );
                Ok(6)
            },
        )
        .unwrap();
    receipts
        .execute(holder_key(MAX_SESSIONS), digest, || Ok(6))
        .unwrap();
    assert_eq!(
        outcome_code(receipts.query(&holder_key(0), digest)),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
}

#[test]
fn cold_admission_rechecks_the_table_after_registration() {
    let receipts = WriteReceipts::default();
    let digest = blake3::hash(b"append");
    let holder = Arc::new(());
    let old = Arc::downgrade(&holder);
    let result = receipts.execute_tracked(
        key("1"),
        digest,
        || {
            // Another transport won admission while the VFS was consulted.
            receipts.execute_tracked(key("1"), digest, || Ok(Some(old)), || Ok(2))?;
            Ok(Some(Arc::downgrade(&holder)))
        },
        || unreachable!(),
    );
    assert_eq!(result.unwrap(), 2);
    drop(holder);
    assert_eq!(
        outcome_code(receipts.execute(key("2"), digest, || unreachable!())),
        afs_error::NODE_OWNER_WRITE_UNKNOWN
    );
}
