use super::*;
use prost::Message;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn delta() -> pb::ArtifactReferenceDelta {
    pb::ArtifactReferenceDelta {
        upsert: (0..100_000)
            .map(|i| pb::CheckpointArtifact {
                storage: "shared".into(),
                location: format!("point-{i}"),
                size_bytes: 1,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

// The executable uses current_thread. An independent reporter can run only if
// inspection's CPU work yields that thread; no network wait is included here.
async fn responsive<T>(work: impl std::future::Future<Output = T>) -> T {
    let progress = Arc::new(AtomicUsize::new(0));
    let heartbeat = tokio::spawn({
        let progress = progress.clone();
        async move {
            loop {
                tokio::task::yield_now().await;
                progress.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    tokio::task::yield_now().await;
    let before = progress.load(Ordering::Relaxed);
    let started = std::time::Instant::now();
    let result = work.await;
    let ticks = progress.load(Ordering::Relaxed) - before;
    heartbeat.abort();
    eprintln!(
        "inspection CPU phase: elapsed_us={} event_loop_progress={ticks}",
        started.elapsed().as_micros()
    );
    assert!(
        ticks > 0,
        "inspection CPU work blocked the single-thread event loop"
    );
    result
}

#[tokio::test]
async fn full_reference_decode_keeps_the_event_loop_responsive() {
    let bytes = delta().encode_to_vec();
    let chunks = bytes.chunks(256 * 1024).collect::<Vec<_>>();
    let mut assembly = adx_protocol::inspection::Assembly::default();
    let mut last = None;
    for (i, chunk) in chunks.iter().enumerate() {
        let frame = pb::InspectNodeResponse {
            chunk_index: i as u32,
            references_version: "1/2/3".into(),
            coordinator_epoch: 1,
            references_reset: true,
            complete: i + 1 == chunks.len(),
            reference_chunk: chunk.to_vec(),
            ..Default::default()
        };
        if frame.complete {
            last = Some(frame);
        } else {
            assert!(assembly.push(frame).unwrap().is_none());
        }
    }
    let complete = responsive(decode(assembly, last.unwrap())).await.unwrap();
    assert_eq!(complete.delta.upsert.len(), 100_000);
    assert!(complete.references_reset);
    assert_eq!(complete.references_version, "1/2/3");
}

#[tokio::test]
async fn full_reference_build_keeps_the_event_loop_responsive() {
    let base = Arc::new(Published::default());
    let complete = adx_protocol::inspection::Complete {
        records: vec![],
        snapshots: vec![],
        access: vec![],
        delta: delta(),
        coordinator_epoch: 1,
        references_version: "1/2/3".into(),
        references_reset: true,
        node_directory_version: 0,
        snapshot_directory_version: 0,
        recovery_generation: 0,
    };
    let catalog = responsive(stage(complete, base.clone(), "boot".into(), String::new()))
        .await
        .unwrap();
    assert!(
        base.artifacts.is_empty(),
        "staging changed the published base"
    );
    assert_eq!(catalog.retained.artifacts.len(), 100_000);
    assert_eq!(catalog.retained.epoch, 1);
    assert_eq!(catalog.retained.version, "1/2/3");
    assert_eq!(catalog.retained.session, "boot");
}

#[tokio::test(flavor = "current_thread")]
async fn journal_assignment_scan_keeps_the_event_loop_responsive() {
    let record: adx_core::EnvironmentRecord = serde_json::from_value(serde_json::json!({
        "spec":{"id":"source","tenant_id":"t","image":"image","runtime_class":"runc","priority":0,"resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
        "assignment":{"environment_id":"source","node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":"source-1","ip":"10.0.0.2"},"state":"Running","revision":1,"resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap();
    let expected = record.assignment.clone();
    let template: pb::EnvironmentRecord = record.try_into().unwrap();
    let records = (0..100_000)
        .map(|i| {
            let mut record = template.clone();
            let id = format!("environment-{i}");
            record.spec.as_mut().unwrap().id = id.clone();
            record.assignment.as_mut().unwrap().environment_id = id.clone();
            record.runtime.as_mut().unwrap().id = format!("{id}-1");
            record
        })
        .collect();
    let catalog = adx_protocol::inspection::Complete {
        records,
        snapshots: vec![],
        access: vec![],
        delta: Default::default(),
        coordinator_epoch: 1,
        references_version: "1/2/3".into(),
        references_reset: true,
        node_directory_version: 0,
        snapshot_directory_version: 0,
        recovery_generation: 0,
    };
    let (found, version) = responsive(lookup_assignment(catalog, expected))
        .await
        .unwrap();
    assert!(!found);
    assert_eq!(version, "1/2/3");
}
