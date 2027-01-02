use super::*;
use adxlet::checkpoint::{CheckpointAccess, ObjectCheckpointStore};

#[tokio::test]
async fn deleted_cache_pin_does_not_block_a_new_assignment() {
    for budget in [1, 1024 * 1024] {
        let (root, backend, _, spec, mut assignment) = fixture();
        let store = Arc::new(
            ObjectCheckpointStore::new(
                "shared".into(),
                Arc::new(object_store::memory::InMemory::new()),
                "test".into(),
                root.path().into(),
                budget,
            )
            .unwrap(),
        );
        let node = Adxlet::new(
            "node".into(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
        )
        .with_checkpointing(store.clone(), backend)
        .unwrap();
        node.update_capacity(spec.resources, Duration::from_secs(300))
            .unwrap();
        let handle = node.environment(spec.clone(), assignment.clone()).unwrap();
        let created = handle.create().await.unwrap();
        let paused = handle.pause(pause(created.record.revision)).await.unwrap();
        let artifact = &paused.record.checkpoint.as_ref().unwrap().artifact;
        let pin = store.prepare_restore(artifact).await.unwrap();
        let path = pin.to_path_buf();
        let memory = std::fs::read(path.join("memory")).unwrap();
        handle.resume(resume(paused.record.revision)).await.unwrap();

        let deleted = handle.delete().await.unwrap();
        assert_eq!(deleted.record.state, EnvironmentState::Deleted);
        assert_eq!(deleted.durability, Durability::Published);
        node.sample_metrics().await.unwrap();
        assignment.generation += 1;
        let replacement = node.environment(spec, assignment).unwrap();
        assert_eq!(
            replacement.create().await.unwrap().record.state,
            EnvironmentState::Running
        );
        store.maintain_cache().await.unwrap();
        assert_eq!(std::fs::read(path.join("memory")).unwrap(), memory);

        drop(pin);
        store.maintain_cache().await.unwrap();
        assert_eq!(
            path.exists(),
            budget > 1,
            "unpinned copies follow the cache quota, independently of deletion"
        );
        replacement.delete().await.unwrap();
    }
}
