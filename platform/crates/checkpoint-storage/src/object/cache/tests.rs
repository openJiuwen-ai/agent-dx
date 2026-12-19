use super::*;
use std::os::unix::fs::PermissionsExt;

async fn verification_finished(store: &ObjectCheckpointStore) {
    let verification = store.cache.lock().await.verification.clone();
    let _finished = verification.lock().await;
}

#[tokio::test]
async fn a_large_retention_catalog_preserves_its_last_shared_reference() {
    let root = tempfile::tempdir().unwrap();
    let store = ObjectCheckpointStore::new(
        "shared".into(),
        Arc::new(object_store::memory::InMemory::new()),
        "test".into(),
        root.path().into(),
        1024 * 1024,
    )
    .unwrap();
    let capture = store.begin_capture().await.unwrap();
    std::fs::write(capture.join("memory"), b"retained").unwrap();
    let artifact = store.seal(&capture).await.unwrap();
    store.committed(&artifact).await.unwrap();
    let access = store.prepare_restore(&artifact).await.unwrap();
    let path = access.to_path_buf();
    drop(access);
    let mut retained: Vec<_> = (0..100_000)
        .map(|i| CheckpointArtifact {
            storage: if i % 2 == 0 { "shared" } else { "other" }.into(),
            scope: String::new(),
            location: format!("other-node-{i}"),
            size_bytes: 1,
        })
        .collect();
    retained.push(artifact.clone());
    store.reconcile_local(&retained).await.unwrap();
    assert!(store
        .cache
        .lock()
        .await
        .entries
        .contains_key(&artifact.location));
    assert_eq!(std::fs::read(path.join("memory")).unwrap(), b"retained");
}

#[tokio::test]
async fn interrupted_idle_verification_is_retried_without_rechecking_successes() {
    let root = tempfile::tempdir().unwrap();
    let store = ObjectCheckpointStore::new(
        "shared".into(),
        Arc::new(object_store::memory::InMemory::new()),
        "test".into(),
        root.path().into(),
        1024 * 1024,
    )
    .unwrap();
    let capture = store.begin_capture().await.unwrap();
    let memory = capture.join("memory");
    std::fs::write(&memory, b"idle").unwrap();
    let artifact = store.seal(&capture).await.unwrap();
    store.committed(&artifact).await.unwrap();
    std::fs::set_permissions(&memory, std::fs::Permissions::from_mode(0o0)).unwrap();
    // Privileged test runners may read mode 000. An execution pin exercises
    // the same deferred retry boundary there; ordinary runners get an I/O error.
    let privileged_pin = if tokio::fs::File::open(&memory).await.is_ok() {
        Some(store.retain_execution(&artifact).await.unwrap())
    } else {
        None
    };
    store.verify_idle(vec![artifact.location.clone()]).await;
    tokio::task::yield_now().await;
    verification_finished(&store).await;
    assert!(store
        .cache
        .lock()
        .await
        .unverified
        .contains(&artifact.location));
    std::fs::set_permissions(&memory, std::fs::Permissions::from_mode(0o600)).unwrap();
    drop(privileged_pin);
    store.maintain().await.unwrap();
    verification_finished(&store).await;
    assert!(!store
        .cache
        .lock()
        .await
        .unverified
        .contains(&artifact.location));
    std::fs::set_permissions(&memory, std::fs::Permissions::from_mode(0o0)).unwrap();
    store.maintain().await.unwrap();
    verification_finished(&store).await;
    assert!(store.cache.lock().await.unverified.is_empty());
    std::fs::set_permissions(&memory, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn shared_store(root: &Path) -> impl Fn() -> ObjectCheckpointStore + '_ {
    let remote = Arc::new(object_store::memory::InMemory::new());
    move || {
        ObjectCheckpointStore::new(
            "shared".into(),
            remote.clone(),
            "test".into(),
            root.into(),
            1024 * 1024,
        )
        .unwrap()
    }
}

#[tokio::test]
async fn rejected_idle_copy_is_not_reused_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let store = shared_store(root.path());
    let original = store();
    let capture = original.begin_capture().await.unwrap();
    std::fs::write(capture.join("memory"), b"good").unwrap();
    let artifact = original.seal(&capture).await.unwrap();
    original.committed(&artifact).await.unwrap();
    std::fs::write(capture.join("memory"), b"junk").unwrap();
    original.verify_idle(vec![artifact.location.clone()]).await;
    verification_finished(&original).await;
    let pin = original.protect_execution(&artifact).await.unwrap();
    assert!(matches!(
        original.prepare_restore(&artifact).await,
        Err(adx_core::Error::Conflict)
    ));
    assert_eq!(std::fs::read(capture.join("memory")).unwrap(), b"junk");
    drop(pin);
    drop(original);

    let restarted = store();
    let restored = restarted.prepare_restore(&artifact).await.unwrap();
    assert_eq!(std::fs::read(restored.join("memory")).unwrap(), b"good");
}

#[tokio::test]
async fn unindexed_copy_is_verified_before_reuse() {
    let root = tempfile::tempdir().unwrap();
    let store = shared_store(root.path());
    let original = store();
    let capture = original.begin_capture().await.unwrap();
    std::fs::write(capture.join("memory"), b"good").unwrap();
    let artifact = original.seal(&capture).await.unwrap();
    original.remove_index(&artifact.location).await.unwrap();
    std::fs::write(capture.join("memory"), b"junk").unwrap();
    drop(original);

    let restarted = store();
    let restored = restarted.prepare_restore(&artifact).await.unwrap();
    assert_eq!(std::fs::read(restored.join("memory")).unwrap(), b"good");
}

#[tokio::test]
async fn missing_copy_with_invalid_index_can_be_restored_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let store = shared_store(root.path());
    let original = store();
    let capture = original.begin_capture().await.unwrap();
    std::fs::write(capture.join("memory"), b"good").unwrap();
    let artifact = original.seal(&capture).await.unwrap();
    original.committed(&artifact).await.unwrap();
    original.evict_unreferenced(0).await.unwrap();
    let id = &artifact.location;
    drop(original.prepare_restore(&artifact).await.unwrap());
    let path = original.cache.lock().await.entries[id].path.clone();
    Cache::invalidate(&original.cache, id, &path).await.unwrap();
    std::fs::remove_dir_all(&path).unwrap();
    drop(original);

    {
        let retry = store();
        let _reference = retry.protect_execution(&artifact).await.unwrap();
        let _operation = retry.operation(id).await;
        assert!(retry.cached(&artifact).await.unwrap().is_none());
        // Crash after the verified download, before writing its new index.
        let manifest = retry.manifest(&artifact).await.unwrap();
        retry.download(&artifact, &manifest, &path).await.unwrap();
    }
    let restarted = store();
    let _reference = restarted.protect_execution(&artifact).await.unwrap();
    let restored = restarted.prepare_restore(&artifact).await.unwrap();
    assert_eq!(std::fs::read(restored.join("memory")).unwrap(), b"good");
}

#[tokio::test]
async fn lru_excludes_live_inputs_from_both_limits() {
    let root = tempfile::tempdir().unwrap();
    let store = ObjectCheckpointStore::new(
        "shared".into(),
        Arc::new(object_store::memory::InMemory::new()),
        "test".into(),
        root.path().into(),
        1024 * 1024,
    )
    .unwrap();
    let mut points = Vec::new();
    for _ in 0..3 {
        let capture = store.begin_capture().await.unwrap();
        std::fs::write(capture.join("memory"), b"data").unwrap();
        let artifact = store.seal(&capture).await.unwrap();
        store.committed(&artifact).await.unwrap();
        points.push(artifact);
    }
    let live = store.protect_execution(&points[0]).await.unwrap();
    drop(store.prepare_restore(&points[1]).await.unwrap());
    // The two idle copies fit exactly. Charging the live one would evict a copy.
    let budget = {
        let cache = store.cache.lock().await;
        points[1..]
            .iter()
            .map(|p| cache.entries[&p.location].resident.bytes)
            .sum()
    };
    Cache::trim(&store.cache, budget, usize::MAX).await.unwrap();
    assert_eq!(store.cache.lock().await.entries.len(), 3);
    Cache::trim(&store.cache, u64::MAX, 1).await.unwrap();
    {
        let cache = store.cache.lock().await;
        assert!(
            cache.references.is_empty(),
            "resident entries already own their pins"
        );
        assert!(cache.entries.contains_key(&points[0].location));
        assert!(cache.entries.contains_key(&points[1].location));
        assert!(!cache.entries.contains_key(&points[2].location));
    }
    store.evict_unreferenced(0).await.unwrap();
    assert_eq!(store.cache.lock().await.entries.len(), 1);
    let files = store.prepare_restore(&points[0]).await.unwrap();
    assert_eq!(std::fs::read(files.join("memory")).unwrap(), b"data");
    drop(files);
    drop(live);
    store.evict_unreferenced(0).await.unwrap();
    assert!(store.cache.lock().await.entries.is_empty());
}

#[tokio::test]
async fn failed_removal_keeps_execution_pin_acquired_during_io() {
    failed_eviction(false).await;
}

#[tokio::test]
async fn failed_index_removal_allows_pinned_redownload() {
    failed_eviction(true).await;
}

async fn failed_eviction(index_only: bool) {
    let root = tempfile::tempdir().unwrap();
    let store = ObjectCheckpointStore::new(
        "shared".into(),
        Arc::new(object_store::memory::InMemory::new()),
        "test".into(),
        root.path().into(),
        1024 * 1024,
    )
    .unwrap();
    let capture = store.begin_capture().await.unwrap();
    std::fs::write(capture.join("memory"), b"data").unwrap();
    let artifact = store.seal(&capture).await.unwrap();
    store.committed(&artifact).await.unwrap();
    let id = &artifact.location;
    let op = store.operation(id).await;
    // Hold invalidation behind eviction after the idle hash has detected damage.
    std::fs::write(capture.join("memory"), b"junk").unwrap();
    let invalidating = store.cache.lock().await.invalidating.clone();
    store.verify_idle(vec![id.clone()]).await;
    tokio::time::timeout(std::time::Duration::from_secs(10), invalidating.notified())
        .await
        .expect("idle verification did not detect corruption");
    // Force ENOTDIR even as root, restoring the blocked directory before retry.
    let blocked = if index_only {
        &store.index_root
    } else {
        &capture
    };
    let saved = root.path().join("saved");
    std::fs::rename(blocked, &saved).unwrap();
    std::fs::write(blocked, b"").unwrap();
    let cache = store.cache.lock().await;
    // Queue protection on the FIFO mutex ahead of the rollback.
    let mut removal = Box::pin(Cache::remove(&store.cache, id));
    let mut protection = store.protect_execution(&artifact);
    assert!(futures_util::poll!(&mut removal).is_pending());
    assert!(futures_util::poll!(&mut protection).is_pending());
    drop(cache);
    let (result, pin) = tokio::join!(removal, protection);
    assert!(result.is_err());
    let pin = pin.unwrap();
    std::fs::remove_file(blocked).unwrap();
    std::fs::rename(saved, blocked).unwrap();
    drop(op);
    verification_finished(&store).await;
    if index_only {
        assert!(!capture.exists());
        let index = store.index_root.join(format!("{id}.json"));
        assert!(store.cache.lock().await.cleanup.contains(&index));
        let path = store
            .retain_execution(&artifact)
            .await
            .unwrap()
            .to_path_buf();
        store.maintain_cache().await.unwrap();
        assert!(index.is_file());
        assert!(!store.cache.lock().await.cleanup.contains(&index));
        store.evict_unreferenced(0).await.unwrap();
        assert_eq!(std::fs::read(path.join("memory")).unwrap(), b"data");
        drop(pin);
        store.evict_unreferenced(0).await.unwrap();
        assert!(!path.exists());
        return;
    }
    store.evict_unreferenced(0).await.unwrap();
    assert_eq!(std::fs::read(capture.join("memory")).unwrap(), b"junk");
    drop(pin);
    // A same-length corrupt copy must be replaced, even after the pin changed.
    let restored = store.prepare_restore(&artifact).await.unwrap();
    assert_eq!(std::fs::read(restored.join("memory")).unwrap(), b"data");
    let checked = store.cache.lock().await.entries[id].path.clone();
    drop(restored);
    store.evict_unreferenced(0).await.unwrap();
    assert!(!checked.exists());
    // A late result for a removed copy must not invalidate its replacement.
    let replacement = store.prepare_restore(&artifact).await.unwrap();
    assert_eq!(&*replacement, &*checked);
    Cache::invalidate(&store.cache, id, &checked).await.unwrap();
    assert!(!store.cache.lock().await.entries[id].record.invalid);
}
