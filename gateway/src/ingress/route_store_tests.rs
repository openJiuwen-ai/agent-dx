use super::*;
use std::sync::mpsc;
use std::time::Duration;

fn route(id: &str, execution: &str) -> RouteInfo {
    serde_json::from_value(serde_json::json!({"instanceID": id, "environmentID": execution}))
        .unwrap()
}

#[test]
fn replacement_preparation_does_not_block_admission_and_orders_incremental_changes() {
    let store = Arc::new(RouteStore::new());
    store.put(route("instance", "old"));
    let original = store.get_with_revision("instance").unwrap();
    let mut changes = store.subscribe();
    let fresh = RouteCache::default();
    fresh.put(route("instance", "replacement"));
    let (prepared_tx, prepared_rx) = mpsc::channel();
    let (publish_tx, publish_rx) = mpsc::channel();
    let replacing = store.clone();
    let replacement = std::thread::spawn(move || {
        replacing.replace_prepared(fresh, || {
            prepared_tx.send(()).unwrap();
            publish_rx.recv().unwrap();
        })
    });
    prepared_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let (admitted_tx, admitted_rx) = mpsc::channel();
    let reading = store.clone();
    let reader = std::thread::spawn(move || {
        admitted_tx
            .send(reading.get_with_revision("instance"))
            .unwrap()
    });
    let admitted = admitted_rx.recv_timeout(Duration::from_secs(2));
    // Incremental publication must also finish while preparation is paused.
    let (updated_tx, updated_rx) = mpsc::channel();
    let updating = store.clone();
    let update = std::thread::spawn(move || {
        updating.put(route("instance", "incremental"));
        updated_tx.send(()).unwrap();
    });
    let updated = updated_rx.recv_timeout(Duration::from_secs(2));
    // Always release preparation before asserting so a regression cannot hang.
    publish_tx.send(()).unwrap();
    replacement.join().unwrap();
    reader.join().unwrap();
    update.join().unwrap();
    assert_eq!(admitted.unwrap(), Some(original));
    updated.expect("incremental publication must not wait for full replacement preparation");
    let incremental = changes.try_recv().unwrap();
    assert_eq!(incremental.previous.unwrap().environment_id, "old");
    assert_eq!(incremental.current.unwrap().environment_id, "incremental");
    assert!(changes.try_recv().is_err());
    assert_eq!(
        store.get_with_revision("instance").unwrap(),
        (route("instance", "incremental"), incremental.revision)
    );
}

#[test]
fn replacement_retains_unchanged_revisions_and_revokes_deleted_aliases() {
    let store = RouteStore::new();
    store.put(route("user@host", "old"));
    store.put(route("kept", "same"));
    let retained = store.get_with_revision("kept").unwrap();
    let mut changes = store.subscribe();
    let fresh = RouteCache::default();
    fresh.put(route("kept", "same"));
    store.replace(fresh);
    assert_eq!(store.get_with_revision("kept"), Some(retained));
    assert!(store.get_with_revision("user-at-host").is_none());
    let deletion = changes.try_recv().unwrap();
    assert_eq!(deletion.previous.unwrap(), route("user@host", "old"));
    assert!(deletion.current.is_none());
    store.put(route("user@host", "new"));
    let (current, revision) = store.get_with_revision("user-at-host").unwrap();
    assert_eq!(current.environment_id, "new");
    assert!(revision > deletion.revision);
}

#[test]
fn admission_never_pairs_an_execution_with_another_publication_revision() {
    let store = Arc::new(RouteStore::new());
    store.put(route("instance", "1"));
    let writer = store.clone();
    let task = std::thread::spawn(move || {
        for revision in 2..=2000 {
            let next = route("instance", &revision.to_string());
            if revision % 10 == 0 {
                let fresh = RouteCache::default();
                fresh.put(next);
                writer.replace(fresh);
            } else {
                writer.put(next);
            }
        }
    });
    while !task.is_finished() {
        let (route, revision) = store.get_with_revision("instance").unwrap();
        assert_eq!(route.environment_id, revision.to_string());
    }
    task.join().unwrap();
    assert_eq!(store.get_with_revision("instance").unwrap().1, 2000);
}

#[test]
fn replacement_merges_intervening_deletions_and_new_execution_identities() {
    let store = RouteStore::new();
    for id in ["deleted", "rebound", "unchanged"] {
        store.put(route(id, "old"));
    }
    let unchanged = store.get_with_revision("unchanged");
    let fresh = RouteCache::default();
    fresh.put(route("deleted", "stale"));
    fresh.put(route("rebound", "stale"));
    fresh.put(route("unchanged", "old"));
    fresh.put(route("from-snapshot", "snapshot"));
    let mut changes = store.subscribe();
    store.replace_prepared(fresh, || {
        store.delete("deleted");
        store.put(route("rebound", "new"));
        store.put(route("from-increment", "new"));
    });
    assert!(store.get_with_revision("deleted").is_none());
    assert_eq!(store.get("rebound").unwrap().environment_id, "new");
    assert_eq!(store.get("from-increment").unwrap().environment_id, "new");
    assert_eq!(
        store.get("from-snapshot").unwrap().environment_id,
        "snapshot"
    );
    assert_eq!(store.get_with_revision("unchanged"), unchanged);
    let mut last = 0;
    for _ in 0..4 {
        let change = changes.try_recv().unwrap();
        assert!(change.revision > last);
        last = change.revision;
    }
    assert!(changes.try_recv().is_err());
}
