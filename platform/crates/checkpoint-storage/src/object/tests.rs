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
    let mut wire = serde_json::to_value(manifest).unwrap();
    wire["future"] = true.into();
    wire["files"][0]["future"] = true.into();
    let manifest = serde_json::from_value(wire).unwrap();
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
