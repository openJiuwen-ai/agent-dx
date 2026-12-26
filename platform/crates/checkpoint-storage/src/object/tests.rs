use super::*;

#[tokio::test(start_paused = true)]
async fn idle_verification_is_paced_and_yields_to_execution() {
    let root = tempfile::tempdir().unwrap();
    let data = vec![42; 512 * 1024];
    std::fs::write(root.path().join("memory"), &data).unwrap();
    let manifest = Manifest {
        version: 1,
        size: data.len() as u64,
        directories: vec![],
        files: vec![FileEntry {
            path: "memory".into(),
            size: data.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&data)),
            mode: 0o600,
        }],
    };
    let pin = Arc::new(());
    let idle = Arc::downgrade(&pin);
    let started = tokio::time::Instant::now();
    assert_eq!(
        ObjectCheckpointStore::valid_cached(root.path(), &manifest, CacheValidation::Idle(&idle))
            .await
            .unwrap(),
        Some(true)
    );
    assert!(started.elapsed() >= std::time::Duration::from_micros(data.len() as u64 / 16));
    let _execution = pin.clone();
    assert_eq!(
        ObjectCheckpointStore::valid_cached(root.path(), &manifest, CacheValidation::Idle(&idle))
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        ObjectCheckpointStore::valid_cached(root.path(), &manifest, CacheValidation::Metadata)
            .await
            .unwrap(),
        Some(true)
    );
}

#[tokio::test]
async fn bounded_read_checks_the_stream_even_when_metadata_understates_size() {
    let remote = object_store::memory::InMemory::new();
    let key = Key::from("manifest.json");
    remote.put(&key, b"abcd".to_vec().into()).await.unwrap();
    let read = |object| read_limited(object, 4, || invalid("manifest too large"));
    assert_eq!(
        read(remote.get(&key).await.unwrap()).await.unwrap(),
        b"abcd"
    );
    remote.put(&key, b"abcde".to_vec().into()).await.unwrap();
    let mut object = remote.get(&key).await.unwrap();
    object.meta.size = 4;
    assert!(matches!(read(object).await, Err(Error::Invalid(_))));
}

#[tokio::test]
async fn incomplete_upload_on_one_worker_is_not_restorable_on_another() {
    let source_root = tempfile::tempdir().unwrap();
    let target_root = tempfile::tempdir().unwrap();
    let remote = Arc::new(object_store::memory::InMemory::new());
    let open = |root: &Path| {
        ObjectCheckpointStore::new_scoped(
            "shared".into(),
            "test-scope".into(),
            remote.clone(),
            "checkpoints".into(),
            root.into(),
            1_048_576,
        )
        .unwrap()
    };
    let source = open(source_root.path());
    let target = open(target_root.path());
    let staged = source.begin_capture().await.unwrap();
    let id = staged.file_name().unwrap().to_str().unwrap();
    let descriptor = b"filesystem descriptor";
    let pages = b"filesystem pages";
    std::fs::write(staged.join("fscheckpoint.pb"), descriptor).unwrap();
    std::fs::write(staged.join("pages.img"), pages).unwrap();
    let expected = CheckpointArtifact {
        storage: "shared".into(),
        scope: "test-scope".into(),
        location: id.into(),
        size_bytes: (descriptor.len() + pages.len()) as u64,
    };
    remote
        .put(
            &source.key(id, "files/fscheckpoint.pb"),
            descriptor.to_vec().into(),
        )
        .await
        .unwrap();
    assert!(target.prepare_restore(&expected).await.is_err());
    assert_eq!(std::fs::read_dir(&target.cache_root).unwrap().count(), 0);

    let complete = source.seal(&staged).await.unwrap();
    assert_eq!(complete, expected);
    let restored = target.prepare_restore(&complete).await.unwrap();
    assert_eq!(
        std::fs::read(restored.join("fscheckpoint.pb")).unwrap(),
        descriptor
    );
    assert_eq!(std::fs::read(restored.join("pages.img")).unwrap(), pages);
}
