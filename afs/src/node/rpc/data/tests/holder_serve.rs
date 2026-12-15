//! H2 step 2b: the holder form of `ReadRanges` (plan/15 v3 §1.3, §2.2.2–§2.2.4).
mod duplicate;

use super::*;
use crate::dfs::{
    DfsAuthorizedHolderRead, DfsHolderGrant, Extent, FileVersionId, LayoutRoot, LayoutRootId,
    NamespaceId, ValidateDfsHolderGrant,
};
use crate::node::chunk::StagedChunk;
use crate::node::read::holders::{HolderInFlight, HolderRegistry};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_stream::StreamExt;

const TOKEN: &str =
    "dfs-read-holder-v1:0000000000000000000000000000000000000000000000000000000000000000";

/// Meta for the holder: answers for the one grant it was told is genuine.
struct FakeMeta {
    genuine: Mutex<Option<DfsHolderGrant>>,
    calls: AtomicUsize,
    /// Answer with this long a validity (ms).
    keep_ms: u64,
}

impl DfsHolderGrantValidator for FakeMeta {
    fn validate(
        &self,
        request: ValidateDfsHolderGrant,
    ) -> afs_error::Result<DfsAuthorizedHolderRead> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let genuine = self.genuine.lock().unwrap().clone();
        if genuine.as_ref() == Some(&request.grant) && request.peer_node_id == "reader" {
            Ok(DfsAuthorizedHolderRead {
                grant: request.grant,
                expires_at_unix_ms: crate::clock::now_unix_ms() + self.keep_ms,
            })
        } else {
            Err(afs_error::Error::new(
                afs_error::CLIENT_REMOTE_STATUS,
                afs_error::ErrorKind::PermissionDenied,
                "holder grant is not valid",
            ))
        }
    }
}

struct Holder {
    _temp: tempfile::TempDir,
    metrics: afs_metrics::Registry,
    local: Arc<LocalChunkStore>,
    meta: Arc<FakeMeta>,
    registry: Arc<HolderRegistry>,
    in_flight: Arc<HolderInFlight>,
    service: DfsChunksService,
    present: StagedChunk,
    absent: StagedChunk,
    version: FileVersionId,
    layout: LayoutRoot,
}

fn grant(version: &str, layout: &str) -> DfsHolderGrant {
    DfsHolderGrant {
        namespace_id: NamespaceId::new("namespace"),
        file_version_id: FileVersionId::new(version),
        layout_root_id: LayoutRootId::new(layout),
        caller_node_id: "reader".into(),
        caller_node_epoch: 1,
        holder_node_id: "holder".into(),
        holder_node_epoch: 9,
        // Fixed, so every call builds the same grant (2096-10-02).
        expires_at_unix_ms: 4_000_000_000_000,
        token: TOKEN.into(),
    }
}

/// A holder sharing version "v" (layout "l") of two 64 KiB Chunks, one of
/// them installed here; the file ends 1 KiB into the second Chunk... no: the
/// file is 128 KiB, the second Chunk's extent is cut at 96 KiB.
fn holder(keep_ms: u64) -> Holder {
    let temp = tempfile::tempdir().unwrap();
    // The longest product admission wait, so T19 can tell a fresh deadline
    // (taken after the wait) from one taken when the request arrived.
    let local = Arc::new(
        LocalChunkStore::open(temp.path(), "holder")
            .unwrap()
            .with_peer_serve_wait(std::time::Duration::from_millis(50))
            .unwrap(),
    );
    let registry_metrics = afs_metrics::Registry::new();
    let metrics = crate::node::metrics::work::ReadWorkMetrics::register(&registry_metrics);
    let local = match metrics {
        Ok(metrics) => Arc::new(
            Arc::try_unwrap(local)
                .ok()
                .unwrap()
                .with_read_work_metrics(metrics),
        ),
        Err(_) => local,
    };
    let present = StagedChunk::new(crate::dfs::OperationId::new("present"), vec![5; 65536]);
    let absent = StagedChunk::new(crate::dfs::OperationId::new("absent"), vec![6; 65536]);
    local.put(present.clone()).unwrap();
    let layout = LayoutRoot {
        id: LayoutRootId::new("l"),
        file_length: 65536 + 32768,
        inline_extents: vec![
            Extent {
                file_offset: 0,
                length: 65536,
                chunk_id: present.chunk.id.clone(),
                chunk_offset: 0,
            },
            Extent {
                file_offset: 65536,
                length: 65536,
                chunk_id: absent.chunk.id.clone(),
                chunk_offset: 0,
            },
        ],
    };
    let version = FileVersionId::new("v");
    let registry = HolderRegistry::new();
    registry.retain(&version, 1);
    registry.attach(&version, &layout);
    let in_flight = HolderInFlight::new();
    let meta = Arc::new(FakeMeta {
        genuine: Mutex::new(Some(grant("v", "l"))),
        calls: AtomicUsize::new(0),
        keep_ms,
    });
    let mut service = dfs_reuse_test_service(local.clone(), Arc::new(DenyDfsReadAuthorizer));
    service.holders = Some(crate::node::rpc::data::HolderServe::new(
        meta.clone(),
        registry.clone(),
        in_flight.clone(),
        "holder".into(),
        9,
    ));
    Holder {
        _temp: temp,
        metrics: registry_metrics,
        local,
        meta,
        registry,
        in_flight,
        service,
        present,
        absent,
        version,
        layout,
    }
}

fn holder_op(
    index: u32,
    chunk: &str,
    offset: u64,
    length: u64,
    grant: &DfsHolderGrant,
) -> afs_protocol::node_data::DfsChunkReadOp {
    afs_protocol::node_data::DfsChunkReadOp {
        operation_index: index,
        chunk_id: chunk.into(),
        chunk_offset: offset,
        length,
        destination_offset: 0,
        source_copy_id: "holder:holder:9".into(),
        grant: None,
        holder_grant: Some(grant.clone().into()),
        wait_ms: 0,
        fetch_if_absent: false,
    }
}

fn holder_request(ops: Vec<afs_protocol::node_data::DfsChunkReadOp>) -> DfsReadRangesRequest {
    DfsReadRangesRequest {
        include_blake3_outboard: false,
        read_id: "read".into(),
        attempt_id: "attempt".into(),
        file_version_id: "v".into(),
        layout_root_id: "l".into(),
        operations: ops,
    }
}

async fn read(
    service: &DfsChunksService,
    request: DfsReadRangesRequest,
) -> Result<Vec<u8>, Status> {
    let mut stream = service
        .read_ranges(Request::new(request))
        .await?
        .into_inner();
    let mut received = Vec::new();
    while let Some(frame) = stream.next().await {
        if let dfs_read_ranges_frame::Body::Data(data) = frame?.body.unwrap() {
            received.extend(data);
        }
    }
    Ok(received)
}

fn denied(result: Result<Vec<u8>, Status>) -> String {
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status:?}");
    status.message().to_owned()
}

fn not_ready(result: Result<Vec<u8>, Status>) {
    let error = afs_transport::grpc::error_status::status_to_error(result.unwrap_err());
    assert_eq!(
        error.code(),
        afs_error::NODE_TRANSFER_NOT_READY,
        "{error:?}"
    );
}

#[tokio::test]
async fn h2_holder_serves_an_authorized_range_of_a_shared_version() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let bytes = read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 65536, &g)]),
    )
    .await
    .unwrap();
    assert_eq!(bytes, h.present.bytes());
    // A second read within the authorization asks Meta no more.
    read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await
    .unwrap();
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 1);
}

/// T1, T2: an invalid grant is refused before anything about this Node is
/// looked at: no wait, no in-flight registration, the same error for a
/// present, an in-flight and an absent Chunk, and `fetch_if_absent` changes
/// nothing.
#[tokio::test]
async fn h2_t1_t2_invalid_grant_reveals_nothing_and_starts_nothing() {
    let h = holder(30_000);
    let mut forged = grant("v", "l");
    forged.token = TOKEN.replace('0', "1");
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    let unknown = StagedChunk::new(crate::dfs::OperationId::new("unknown"), vec![1; 4096]);
    let mut messages = Vec::new();
    for chunk in [
        &h.present.chunk.id.0,
        &h.absent.chunk.id.0,
        &unknown.chunk.id.0,
    ] {
        let mut op = holder_op(0, chunk, 0, 4096, &forged);
        op.wait_ms = 400;
        op.fetch_if_absent = true;
        let started = std::time::Instant::now();
        messages.push(denied(read(&h.service, holder_request(vec![op])).await));
        assert!(
            started.elapsed() < std::time::Duration::from_millis(300),
            "it waited"
        );
    }
    assert!(
        messages.windows(2).all(|pair| pair[0] == pair[1]),
        "{messages:?}"
    );
    // Only the one in-flight mark this test made.
    drop(_fetching);
    assert!(!h.in_flight.contains(&h.absent.chunk.id));
}

/// T3: waiters beyond the per-peer limit are answered not ready at once and
/// never hold a read slot.
#[tokio::test]
async fn h2_t3_waiters_are_bounded_and_hold_no_read_slot() {
    use crate::node::rpc::data::dfs_holder_serve::MAX_WAITERS_PER_PEER;
    let h = holder(30_000);
    let g = grant("v", "l");
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    let service = Arc::new(h.service.clone());
    let mut waiting = Vec::new();
    for _ in 0..MAX_WAITERS_PER_PEER {
        let service = service.clone();
        let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
        op.wait_ms = 500;
        waiting.push(tokio::spawn(async move {
            read(&service, holder_request(vec![op])).await
        }));
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        service.read_permits.available_permits(),
        8,
        "a waiter holds a slot"
    );
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
    op.wait_ms = 500;
    let started = std::time::Instant::now();
    not_ready(read(&service, holder_request(vec![op])).await);
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    for task in waiting {
        not_ready(task.await.unwrap());
    }
}

/// T4: a wait that outlasts the authorization re-validates before a slot;
/// a caller Meta no longer accepts is then refused.
#[tokio::test]
async fn h2_t4_authorization_expired_during_the_wait_is_validated_again() {
    let h = holder(150);
    let g = grant("v", "l");
    let fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
    op.wait_ms = 500;
    let service = Arc::new(h.service.clone());
    let task = {
        let service = service.clone();
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    // The caller is fenced, then the Chunk arrives.
    *h.meta.genuine.lock().unwrap() = None;
    h.local.put(h.absent.clone()).unwrap();
    drop(fetching);
    denied(task.await.unwrap());
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 2);
}

/// T5, T20: request ids that differ from the grant's, and a request that
/// mixes a holder grant with a per-copy grant, are refused.
#[tokio::test]
async fn h2_t5_t20_mismatched_ids_and_mixed_grants_are_refused() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let mut other_layout = holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]);
    other_layout.layout_root_id = "other".into();
    denied(read(&h.service, other_layout).await);
    let mut other_version = holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]);
    other_version.file_version_id = "other".into();
    denied(read(&h.service, other_version).await);
    let per_copy = dfs_read_request(h.present.chunk.id.0.clone(), 4096)
        .operations
        .remove(0);
    let mut mixed = holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]);
    let mut second = per_copy.clone();
    second.operation_index = 1;
    mixed.operations.push(second);
    denied(read(&h.service, mixed).await);
    // Both grants on one operation.
    let mut both = holder_op(0, &h.present.chunk.id.0, 0, 4096, &g);
    both.grant = per_copy.grant.clone();
    denied(read(&h.service, holder_request(vec![both])).await);
}

/// T8, T10, T10b: not shared here (or the empty sentinel) is not ready; a
/// range past the version's intervals or a Chunk outside its layout is
/// refused even with a cached authorization.
#[tokio::test]
async fn h2_t8_t10_ranges_are_checked_on_every_request() {
    let h = holder(30_000);
    let g = grant("v", "l");
    read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await
    .unwrap();
    // Cached now. The second Chunk ends at 32 KiB in this version (T7/T10).
    h.local.put(h.absent.clone()).unwrap();
    read(
        &h.service,
        holder_request(vec![holder_op(0, &h.absent.chunk.id.0, 0, 32768, &g)]),
    )
    .await
    .unwrap();
    denied(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &h.absent.chunk.id.0, 0, 32769, &g)]),
        )
        .await,
    );
    let other = StagedChunk::new(crate::dfs::OperationId::new("other"), vec![2; 4096]);
    h.local.put(other.clone()).unwrap();
    denied(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &other.chunk.id.0, 0, 4096, &g)]),
        )
        .await,
    );
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 1);
    // Not shared any more: not ready (the caller is authorized).
    h.registry.release(&h.version, 1);
    not_ready(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
        )
        .await,
    );
    // The empty sentinel is never shared.
    *h.meta.genuine.lock().unwrap() = Some(grant("empty", "empty"));
    let sentinel = grant("empty", "empty");
    let mut request = holder_request(vec![holder_op(
        0,
        &h.present.chunk.id.0,
        0,
        4096,
        &sentinel,
    )]);
    request.file_version_id = "empty".into();
    request.layout_root_id = "empty".into();
    not_ready(read(&h.service, request).await);
    let _ = &h.layout;
}

/// T11, T12: per-copy entries refuse a holder token, and a holder token
/// never reaches the per-copy authorizer.
#[tokio::test]
async fn h2_t11_t12_grant_kinds_do_not_cross_entries() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let holder_form = holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]);
    // RDMA-style validation of the per-copy path refuses the holder form.
    assert_eq!(
        validate_dfs_read_request(&holder_form).unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    assert!(dfs_read_caller_epoch("reader", &holder_form).is_err());
    // An operation with a valid per-copy grant that also carries a holder
    // grant is refused by the per-copy entries too (gRPC and RDMA).
    let mut both = dfs_read_request(h.present.chunk.id.0.clone(), 4096);
    both.operations[0].holder_grant = Some(g.clone().into());
    assert_eq!(
        validate_dfs_read_request(&both).unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    assert!(dfs_read_caller_epoch("reader", &both).is_err());
    // A per-copy token sent as a holder grant is refused by the holder path.
    let mut per_copy_token = g.clone();
    per_copy_token.token = format!("dfs-read-v1:{}", "0".repeat(64));
    denied(
        read(
            &h.service,
            holder_request(vec![holder_op(
                0,
                &h.present.chunk.id.0,
                0,
                4096,
                &per_copy_token,
            )]),
        )
        .await,
    );
    // A holder-looking copy id with a per-copy grant takes the per-copy path.
    let mut request = dfs_read_request(h.present.chunk.id.0.clone(), 4096);
    request.operations[0].source_copy_id = "holder:holder:9".into();
    assert!(read(&h.service, request).await.is_err());
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 0);
}

/// T14: the holder keeps an authorization at most 2 s; after that a fenced
/// caller is refused.
#[tokio::test]
async fn h2_t14_holder_authorization_is_kept_at_most_two_seconds() {
    let h = holder(30_000);
    let g = grant("v", "l");
    read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await
    .unwrap();
    *h.meta.genuine.lock().unwrap() = None;
    read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2_050)).await;
    denied(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
        )
        .await,
    );
}

/// T19 (R2): a 300 ms wait for an in-flight Chunk ends in a served read.
/// Every read slot is busy when the Chunk arrives and frees 10 ms later: the
/// admission deadline must start after the wait, or the read is refused as
/// busy at once.
#[tokio::test]
async fn h2_t19_served_after_waiting_for_an_in_flight_chunk() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let slots = h
        .service
        .read_permits
        .clone()
        .acquire_many_owned(8)
        .await
        .unwrap();
    let fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 32768, &g);
    op.wait_ms = 500;
    let service = Arc::new(h.service.clone());
    let task = {
        let service = service.clone();
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    h.local.put(h.absent.clone()).unwrap();
    drop(fetching);
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    drop(slots);
    let bytes = task.await.unwrap().unwrap();
    assert_eq!(bytes, h.absent.bytes()[..32768]);
    // review/18 §8.3: the wait, the waiters, the stages are measured.
    let count = |name: &str, label: &str| histogram_count(&h.metrics, name, label);
    assert_eq!(
        count("afs_dfs_read_holder_wait_seconds", "outcome=\"ready\""),
        1
    );
    assert_eq!(count("afs_dfs_read_holder_waiters", ""), 1);
    for stage in ["authorize", "slot", "serve"] {
        assert_eq!(
            count(
                "afs_dfs_read_holder_request_seconds",
                &format!("stage=\"{stage}\"")
            ),
            1,
            "{stage}"
        );
    }
    // The slot wait covers the 8 slots held until the Chunk arrived.
    let slot = histogram_sum(
        &h.metrics,
        "afs_dfs_read_holder_request_seconds",
        "stage=\"slot\"",
    );
    assert!(slot >= 0.005, "{slot}");
}

/// `_count` of a histogram series whose labels contain `label`.
fn histogram_count(registry: &afs_metrics::Registry, name: &str, label: &str) -> u64 {
    histogram_value(registry, &format!("{name}_count"), label) as u64
}

fn histogram_sum(registry: &afs_metrics::Registry, name: &str, label: &str) -> f64 {
    histogram_value(registry, &format!("{name}_sum"), label)
}

fn histogram_value(registry: &afs_metrics::Registry, series: &str, label: &str) -> f64 {
    afs_metrics::encode_text(registry)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with(series) && line.contains(label))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

/// An in-flight Chunk that never arrives exhausts the requested wait.
#[tokio::test(start_paused = true)]
async fn h2_holder_times_out_at_the_requested_wait() {
    let h = holder(30_000);
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &grant("v", "l"));
    op.wait_ms = 200;
    let started = tokio::time::Instant::now();
    not_ready(read(&h.service, holder_request(vec![op])).await);
    // Tokio timers may round up to the next millisecond.
    assert!((200..=201).contains(&started.elapsed().as_millis()));
    assert_eq!(cache_event_count(&h.metrics, "holder_wait_timeout"), 1);
}

/// Absent and not in flight, or `wait_ms` 0: not ready at once.
#[tokio::test]
async fn h2_absent_chunk_is_not_ready_without_waiting() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
    op.wait_ms = 500;
    op.fetch_if_absent = true;
    let started = std::time::Instant::now();
    not_ready(read(&h.service, holder_request(vec![op])).await);
    assert!(started.elapsed() < std::time::Duration::from_millis(100));
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    not_ready(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g)]),
        )
        .await,
    );
}

/// Reader-side Meta for the end-to-end test: one Chunk, a writer that cannot
/// be reached, and one holder.
struct E2eMeta {
    reply: crate::dfs::DfsChunkSourcesReply,
    holder: crate::dfs::VersionHolder,
    holder_lookups: AtomicUsize,
}

impl crate::node::read::engine::ReadSourceProvider for E2eMeta {
    fn sources_for(
        &self,
        _: crate::dfs::DfsChunkSourcesRequest,
    ) -> afs_error::Result<crate::dfs::DfsChunkSourcesReply> {
        Ok(self.reply.clone())
    }

    fn version_holders_async(
        &self,
        _: crate::dfs::DfsVersionHoldersRequest,
    ) -> crate::node::read::admission::ReadFuture<'_, Vec<crate::dfs::VersionHolder>> {
        Box::pin(async move {
            self.holder_lookups.fetch_add(1, Ordering::SeqCst);
            Ok(vec![self.holder.clone()])
        })
    }
}

/// P1 (code review): a CRC-segment Chunk — what native DFS writes — read by a
/// real reader engine over the real gRPC transfer from a real holder service.
/// The writer is unreachable, so the bytes can only come from the holder.
#[tokio::test(flavor = "multi_thread")]
async fn h2_p1_crc_chunk_is_read_from_a_holder_end_to_end() {
    use crate::node::read::engine::{ChunkReadOp, DfsReadConfig, DfsReadEngine, ReadBatch};
    let temp = tempfile::tempdir().unwrap();
    // Holder: the CRC Chunk installed, the version shared with its layout.
    let holder_local =
        Arc::new(LocalChunkStore::open(temp.path().join("holder"), "holder").unwrap());
    let bytes: Vec<u8> = (0..(3 * 65536 + 17)).map(|i| (i % 251) as u8).collect();
    let staged = crc_chunk_designating_holder("crc", bytes.clone(), &["holder"]);
    assert!(staged.chunk.is_segment_crc32c());
    holder_local.put(staged.clone()).unwrap();
    let layout = LayoutRoot {
        id: LayoutRootId::new("l"),
        file_length: staged.chunk.length,
        inline_extents: vec![Extent {
            file_offset: 0,
            length: staged.chunk.length,
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
        }],
    };
    let registry = HolderRegistry::new();
    let version = FileVersionId::new("v");
    registry.retain(&version, 1);
    registry.attach(&version, &layout);
    let meta = Arc::new(FakeMeta {
        genuine: Mutex::new(Some(grant("v", "l"))),
        calls: AtomicUsize::new(0),
        keep_ms: 30_000,
    });
    let mut service = dfs_reuse_test_service(holder_local.clone(), Arc::new(DenyDfsReadAuthorizer));
    service.holders = Some(crate::node::rpc::data::HolderServe::new(
        meta.clone(),
        registry,
        HolderInFlight::new(),
        "holder".into(),
        9,
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(
        Server::builder()
            .add_service(afs_protocol::node_data::dfs_chunks_server::DfsChunksServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    // Reader: Meta offers the unreachable writer and the holder.
    let writer = crate::dfs::SourceCandidate {
        copy_id: crate::dfs::CopyId::new("writer-copy"),
        chunk_id: staged.chunk.id.clone(),
        role: crate::dfs::CopyRole::DurableReplica,
        state: crate::dfs::CopyState::Ready,
        location: crate::dfs::CopyLocation::Node {
            node_id: "writer".into(),
            node_epoch: 1,
            device_id: "d".into(),
            device_epoch: 1,
            catalog_revision: 1,
        },
        data_endpoint: Some("http://127.0.0.1:9".into()),
        load_hint: 0,
        grant: crate::dfs::SourceGrant::Copy(crate::dfs::DfsReadGrant {
            namespace_id: NamespaceId::new("namespace"),
            file_version_id: FileVersionId::new("v"),
            layout_root_id: LayoutRootId::new("l"),
            caller_node_id: "reader".into(),
            caller_node_epoch: 1,
            expires_at_unix_ms: 4_000_000_000_000,
            fence: 1,
            token: "per-copy".into(),
        }),
    };
    let reader_meta = Arc::new(E2eMeta {
        reply: crate::dfs::DfsChunkSourcesReply {
            revision: 1,
            chunks: vec![crate::dfs::ChunkSources {
                chunk_id: staged.chunk.id.clone(),
                chunk: Some(staged.chunk.clone()),
                allowed_ranges: vec![(0, staged.chunk.length)],
                sources: vec![writer],
            }],
        },
        holder: crate::dfs::VersionHolder {
            node_id: "holder".into(),
            node_epoch: 9,
            data_endpoint: endpoint,
            grant: grant("v", "l"),
        },
        holder_lookups: AtomicUsize::new(0),
    });
    let registry_metrics = afs_metrics::Registry::new();
    let metrics = crate::node::metrics::work::ReadWorkMetrics::register(&registry_metrics).unwrap();
    let pool = Arc::new(
        crate::node::rpc::peer::PeerConnectionPool::new(
            afs_transport::GrpcConfig::default(),
            afs_transport::TlsConfig::Disabled,
            1,
        )
        .unwrap(),
    );
    let transfer = Arc::new(
        crate::node::rpc::peer::GrpcChunkTransfer::new(pool, std::time::Duration::from_secs(5))
            .unwrap(),
    );
    let reader_local = Arc::new(
        LocalChunkStore::open(temp.path().join("reader"), "reader")
            .unwrap()
            .with_read_work_metrics(metrics),
    );
    let engine = Arc::new(
        DfsReadEngine::new(
            NamespaceId::new("namespace"),
            "reader".into(),
            reader_local,
            reader_meta.clone(),
            transfer,
            DfsReadConfig::default(),
        )
        .with_read_authority(Arc::new(
            crate::node::read::engine::LocalReadAuthority::new(
                1,
                std::time::Instant::now() + std::time::Duration::from_secs(30),
            ),
        ))
        .with_holder_lists(std::time::Duration::from_secs(60)),
    );
    let batch = ReadBatch {
        file_version_id: Some(FileVersionId::new("v")),
        layout_root_id: LayoutRootId::new("l"),
        ops: vec![ChunkReadOp {
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
            length: staged.chunk.length,
            output_offset: 0,
        }],
        lookahead: Vec::new(),
    };
    for _ in 0..2 {
        let engine = engine.clone();
        let batch = batch.clone();
        let read = tokio::task::spawn_blocking(move || {
            let mut out = vec![0; batch.ops[0].length as usize];
            engine.read_batch(&batch, &mut out).map(|_| out)
        })
        .await
        .unwrap();
        assert_eq!(read.expect("the holder serves the CRC Chunk"), bytes);
    }
    assert_eq!(reader_meta.holder_lookups.load(Ordering::SeqCst), 1);
    assert_eq!(
        meta.calls.load(Ordering::SeqCst),
        1,
        "one validation, then the cache"
    );
    let text = afs_metrics::encode_text(&registry_metrics).unwrap();
    let served = text
        .lines()
        .find_map(|line| {
            line.strip_prefix("afs_dfs_read_source_bytes_total{role=\"peer_holder\"} ")
        })
        .unwrap();
    assert_eq!(served.parse::<u64>().unwrap(), 2 * staged.chunk.length);
    // review/18 §8.3: each attempt by source role and outcome; route stages.
    let count = |name: &str, label: &str| histogram_count(&registry_metrics, name, label);
    let attempts = "afs_dfs_read_peer_attempt_seconds";
    let holder_ok = afs_metrics::encode_text(&registry_metrics)
        .unwrap()
        .lines()
        .filter(|line| {
            line.starts_with(&format!("{attempts}_count"))
                && line.contains("role=\"peer_holder\"")
                && line.contains("outcome=\"ok\"")
        })
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum::<u64>();
    assert_eq!(holder_ok, 2);
    assert_eq!(
        count(attempts, "role=\"durable\""),
        0,
        "the writer is never tried"
    );
    for stage in ["sources", "holder_list", "remote", "staging"] {
        assert_eq!(
            count("afs_dfs_read_route_seconds", &format!("stage=\"{stage}\"")),
            2,
            "{stage}"
        );
    }
    server.abort();
}

/// T1 (local branches): a grant that is expired, names another holder or
/// another holder epoch, or another caller is refused before Meta is asked,
/// with the same denial, and no read slot is taken: every slot is held while
/// the requests run, so one that needed a slot would end busy instead.
#[tokio::test]
async fn h2_t1_local_grant_checks_refuse_without_meta_or_a_slot() {
    let h = holder(30_000);
    let slots = h
        .service
        .read_permits
        .clone()
        .acquire_many_owned(8)
        .await
        .unwrap();
    let mut expired = grant("v", "l");
    expired.expires_at_unix_ms = 1;
    let mut other_holder = grant("v", "l");
    other_holder.holder_node_id = "someone-else".into();
    let mut other_epoch = grant("v", "l");
    other_epoch.holder_node_epoch = 10;
    let mut other_caller = grant("v", "l");
    other_caller.caller_node_id = "intruder".into();
    let mut messages = Vec::new();
    for bad in [expired, other_holder, other_epoch, other_caller] {
        messages.push(denied(
            read(
                &h.service,
                holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &bad)]),
            )
            .await,
        ));
    }
    assert!(
        messages.windows(2).all(|pair| pair[0] == pair[1]),
        "{messages:?}"
    );
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 0);
    drop(slots);
}

/// Polls `ready` until it holds, failing after 5 s.
async fn until(what: &str, ready: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !ready() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

fn holder_serve(h: &Holder) -> Arc<crate::node::rpc::data::HolderServe> {
    h.service.holders.clone().unwrap()
}

/// S3 (code review): the version stops being shared while a request waits:
/// the request ends not ready, even though the Chunk then arrives. Every
/// read slot stays taken, so only the check before the slot can answer
/// `NOT_READY` (a request reaching the slot queue would end busy instead).
#[tokio::test]
async fn h2_s3_version_unshared_during_the_wait_is_not_served() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let _slots = h
        .service
        .read_permits
        .clone()
        .acquire_many_owned(8)
        .await
        .unwrap();
    let fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
    op.wait_ms = 500;
    let service = Arc::new(h.service.clone());
    let task = {
        let service = service.clone();
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    let serve = holder_serve(&h);
    until("the request to wait", || serve.waiting() == 1).await;
    h.registry.release(&h.version, 1);
    h.local.put(h.absent.clone()).unwrap();
    drop(fetching);
    not_ready(task.await.unwrap());
}

/// S3 (code review), !318 P3-3: the version's last shared reader leaves
/// while a request waits for a Chunk still in flight: the release itself
/// wakes the wait, which ends at once (nothing else changes meanwhile).
#[tokio::test]
async fn h2_s3_wakeup_after_unsharing_ends_the_wait() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
    op.wait_ms = 500;
    let service = Arc::new(h.service.clone());
    let task = {
        let service = service.clone();
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    let serve = holder_serve(&h);
    until("the request to wait", || serve.waiting() == 1).await;
    let released = std::time::Instant::now();
    h.registry.release(&h.version, 1);
    not_ready(
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("the wait ends")
            .unwrap(),
    );
    assert!(
        released.elapsed() < std::time::Duration::from_millis(300),
        "the release did not wake the wait: {:?}",
        released.elapsed()
    );
}

/// S3 (code review): the version stops being shared while the request
/// waits for a read slot: nothing is served from inside the slot.
#[tokio::test]
async fn h2_s3_version_unshared_before_the_slot_is_not_served() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let slots = h
        .service
        .read_permits
        .clone()
        .acquire_many_owned(8)
        .await
        .unwrap();
    let (queued, at_slot) = tokio::sync::oneshot::channel();
    holder_serve(&h).on(
        crate::node::rpc::data::HolderTestPoint::SlotQueue,
        move || {
            let _ = queued.send(());
        },
    );
    let op = holder_op(0, &h.present.chunk.id.0, 0, 4096, &g);
    let service = Arc::new(h.service.clone());
    let task = {
        let service = service.clone();
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), at_slot)
        .await
        .expect("the request reaches the slot queue")
        .unwrap();
    h.registry.release(&h.version, 1);
    drop(slots);
    not_ready(task.await.unwrap());
}

/// N2 (code review): one Chunk in flight, another missing and not expected:
/// not ready at once instead of waiting for the first.
#[tokio::test]
async fn h2_n2_waits_only_when_every_missing_chunk_is_in_flight() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let other = StagedChunk::new(crate::dfs::OperationId::new("never"), vec![3; 4096]);
    let layout = LayoutRoot {
        id: LayoutRootId::new("l2"),
        file_length: 65536 + 4096,
        inline_extents: vec![
            Extent {
                file_offset: 0,
                length: 65536,
                chunk_id: h.absent.chunk.id.clone(),
                chunk_offset: 0,
            },
            Extent {
                file_offset: 65536,
                length: 4096,
                chunk_id: other.chunk.id.clone(),
                chunk_offset: 0,
            },
        ],
    };
    let version = FileVersionId::new("v2");
    h.registry.retain(&version, 2);
    h.registry.attach(&version, &layout);
    let g2 = grant("v2", "l2");
    *h.meta.genuine.lock().unwrap() = Some(g2.clone());
    let _fetching = h.in_flight.begin(&h.absent.chunk.id);
    let mut first = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g2);
    first.wait_ms = 500;
    let mut second = holder_op(1, &other.chunk.id.0, 0, 4096, &g2);
    second.wait_ms = 500;
    let mut request = holder_request(vec![first, second]);
    request.file_version_id = "v2".into();
    request.layout_root_id = "l2".into();
    let started = std::time::Instant::now();
    not_ready(read(&h.service, request).await);
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    let _ = g;
}

/// S1 (code review): presence before a slot comes from the catalog only. A
/// cataloged Chunk whose file is damaged is not "absent" (NOT_READY): the
/// holder goes on to serve it and the damage surfaces only when serving.
#[tokio::test]
async fn h2_s1_presence_is_decided_by_the_catalog_not_by_opening_the_file() {
    let h = holder(30_000);
    let g = grant("v", "l");
    let hash = &h.present.chunk.id.0;
    let mut damaged = 0;
    for entry in walk(h._temp.path()) {
        if entry
            .file_name()
            .is_some_and(|name| name.to_string_lossy() == hash.as_str())
        {
            std::fs::write(&entry, b"x").unwrap();
            damaged += 1;
        }
    }
    assert!(damaged > 0, "the Chunk file was not found");
    let result = read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await;
    // Serving fails on the damaged file: neither served nor NOT_READY.
    let error = afs_transport::grpc::error_status::status_to_error(
        result.expect_err("a damaged copy is not served"),
    );
    assert_ne!(
        error.code(),
        afs_error::NODE_TRANSFER_NOT_READY,
        "{error:?}"
    );
}

fn walk(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

/// The authenticated peer of a test server is always this Node.
struct FixedPeer(&'static str);
impl crate::node::rpc::data::PeerAuthenticator for FixedPeer {
    fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> afs_error::Result<String> {
        Ok(self.0.into())
    }
}

/// The writer of the P2 test: accepts its own per-copy grants and counts
/// reads; with a gate, each read waits (at most 10 s) until it opens.
#[derive(Default)]
struct CountingWriter {
    reads: AtomicUsize,
    gate: Option<(Mutex<usize>, std::sync::Condvar)>,
}
impl CountingWriter {
    fn gated() -> Self {
        Self {
            gate: Some((Mutex::new(0), std::sync::Condvar::new())),
            ..Default::default()
        }
    }
    fn open(&self) {
        self.release_through(usize::MAX);
    }
    fn release_through(&self, count: usize) {
        if let Some((released, changed)) = &self.gate {
            *released.lock().unwrap() = count;
            changed.notify_all();
        }
    }
    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}
impl DfsReadAuthorizer for CountingWriter {
    fn authorize(&self, _: &str, request: &DfsReadRangesRequest) -> afs_error::Result<()> {
        let call = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((released, changed)) = &self.gate {
            let released = released.lock().unwrap();
            let (_released, timeout) = changed
                .wait_timeout_while(released, std::time::Duration::from_secs(10), |done| {
                    *done < call
                })
                .unwrap();
            if timeout.timed_out() {
                return Err(afs_error::Error::coded(
                    afs_error::CLIENT_DEADLINE_EXCEEDED,
                    "test writer gate did not open",
                ));
            }
        }
        if request.operations.iter().all(|op| {
            op.grant
                .as_ref()
                .is_some_and(|grant| grant.token == "per-copy")
        }) {
            Ok(())
        } else {
            Err(afs_error::Error::coded(
                afs_error::IO_PERMISSION_DENIED,
                "not a writer grant",
            ))
        }
    }
}
impl std::fmt::Debug for CountingWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingWriter")
    }
}

/// Meta for one holder of the P2 test: any well-formed holder grant is good.
struct AnyHolderGrant;
impl DfsHolderGrantValidator for AnyHolderGrant {
    fn validate(
        &self,
        request: ValidateDfsHolderGrant,
    ) -> afs_error::Result<DfsAuthorizedHolderRead> {
        Ok(DfsAuthorizedHolderRead {
            grant: request.grant,
            expires_at_unix_ms: crate::clock::now_unix_ms() + 30_000,
        })
    }
}

/// Reader-side Meta of the P2 test: the writer, and the other reader as the
/// one holder.
struct PairMeta {
    reply: crate::dfs::DfsChunkSourcesReply,
    holder: Option<crate::dfs::VersionHolder>,
}
impl crate::node::read::engine::ReadSourceProvider for PairMeta {
    fn sources_for(
        &self,
        _: crate::dfs::DfsChunkSourcesRequest,
    ) -> afs_error::Result<crate::dfs::DfsChunkSourcesReply> {
        Ok(self.reply.clone())
    }
    fn sources_for_async(
        &self,
        request: crate::dfs::DfsChunkSourcesRequest,
    ) -> crate::node::read::admission::ReadFuture<'_, crate::dfs::DfsChunkSourcesReply> {
        Box::pin(async move {
            let mut reply = self.sources_for(request.clone())?;
            reply
                .chunks
                .retain(|set| request.chunk_ids.contains(&set.chunk_id));
            Ok(reply)
        })
    }
    fn version_holders_async(
        &self,
        _: crate::dfs::DfsVersionHoldersRequest,
    ) -> crate::node::read::admission::ReadFuture<'_, Vec<crate::dfs::VersionHolder>> {
        Box::pin(async move { Ok(self.holder.iter().cloned().collect()) })
    }
}

async fn serve(service: DfsChunksService) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(afs_protocol::node_data::dfs_chunks_server::DfsChunksServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (endpoint, server)
}

/// P2 with the holder wait restored (as 2c will use it, review/18 a5): a
/// reader waits only for a holder ranked above it for the Chunk. The
/// higher-ranked reader starts first and is held fetching at the writer:
/// the other one waits for it and reads its copy, the writer serves once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real gRPC fetch and cache publication can exceed the holder wait under load"]
async fn h2_p2_a_reader_waits_for_a_higher_ranked_holder() {
    // Ordering is fixed by the gate, but the real gRPC fetch and cache
    // publication still run inside the wait. Use the full holder budget.
    let pair = pair_read(|pool| pool.with_holder_wait_ms(500), Start::HigherFirst).await;
    assert_eq!(pair.timeouts, 0, "{:?}", pair.elapsed);
    assert_eq!(pair.waited_at_lower, 0);
    assert!(pair.waited_at_higher >= 1, "{:?}", pair.elapsed);
    assert_eq!(pair.writer_reads, 1, "{:?}", pair.elapsed);
    assert_eq!(pair.holder_bytes, PAIR_CHUNK_BYTES as u64);
}

/// P2: the lower-ranked reader starts first; the higher-ranked one never
/// waits for it (no cycle can form) and reads the writer itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_p2_a_reader_never_waits_for_a_lower_ranked_holder() {
    let pair = pair_read(|pool| pool.with_holder_wait_ms(200), Start::LowerFirst).await;
    assert_eq!(pair.timeouts, 0, "{:?}", pair.elapsed);
    assert_eq!(pair.waited_at_lower, 0, "{:?}", pair.elapsed);
    assert_eq!(pair.writer_reads, 2);
}

/// Plan 27 T2. Only the higher-ranked reader sees the lower-ranked one
/// in its list. Seeing a lower-ranked peer does not cause a holder RPC.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_asymmetric_holder_lists_do_not_wait_on_each_other() {
    let pair = pair_read(|pool| pool.with_holder_wait_ms(200), Start::Asymmetric).await;
    assert_eq!(pair.waited_at_higher + pair.waited_at_lower, 0);
    assert_eq!(pair.timeouts, 0);
    assert_eq!(pair.writer_reads, 2);
    assert_eq!(pair.not_ready_at_lower, 0);
}

/// Plan 27 T11: synchronized sequential reads over real gRPC. The writer
/// gate holds each fetch until the second reader reaches its holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_two_grpc_readers_share_eight_chunks_by_segment() {
    let pair = pair_read(|pool| pool.with_holder_wait_ms(400), Start::Segments).await;
    const FILE_BYTES: u64 = 8 * 4 * 1024 * 1024;
    eprintln!(
        "writer_bytes={} file_bytes={FILE_BYTES} holder_wait_timeouts={}",
        pair.writer_bytes, pair.timeouts
    );
    assert!(
        pair.writer_bytes <= 5 * FILE_BYTES / 4,
        "{} bytes",
        pair.writer_bytes
    );
    assert_eq!(pair.timeouts, 0);
    eprintln!(
        "holder_served_partial={} partial_bytes={}",
        pair.partial_ops, pair.partial_bytes
    );
    assert!(pair.partial_ops > 0, "no holder served from a partial body");
    assert!(pair.partial_bytes > 0, "no verified partial bytes sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_dup_two_grpc_readers_under_partial_pressure() {
    const RECEIVED: u64 = (2 * 8 * 4) << 20;
    for mib in [4, 32] {
        let p = pair_read(
            |pool| pool.with_holder_wait_ms(30),
            Start::Pressure(mib << 20),
        )
        .await;
        let sent = p.writer_bytes + p.holder_bytes;
        eprintln!(
            "partial_budget_mib={mib} writer_bytes={} holder_bytes={} received={RECEIVED} duplicate={} writer_ratio={:.5} holder_served_partial={} holder_answered_not_ready={} designated_self={} designated_remote={} dropped_partial={} abandoned={} abandoned_bytes={}",
            p.writer_bytes,
            p.holder_bytes,
            sent as i64 - RECEIVED as i64,
            p.writer_bytes as f64 / RECEIVED as f64,
            p.partial_ops,
            p.not_ready,
            p.designated_self,
            p.designated_remote,
            p.displaced,
            p.abandoned,
            p.abandoned_bytes
        );
        assert_eq!(sent, RECEIVED);
        assert_eq!((p.abandoned, p.abandoned_bytes), (0, 0));
        if mib == 4 {
            assert!(p.displaced > 0, "partial pressure was not exercised");
        }
    }
}

/// review/18 a5: with no holder wait (`dfs_holder_wait_ms = 0`, also a bare
/// pool) a reader asks a holder for nothing it does not have yet: no holder
/// ever waits, whoever starts first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_a5_readers_without_a_holder_wait_ask_none() {
    for start in [Start::Together, Start::HigherFirst] {
        let pair = pair_read(|pool| pool, start).await;
        assert_eq!(
            pair.waited_at_higher + pair.waited_at_lower,
            0,
            "{start:?} {:?}",
            pair.elapsed
        );
        assert_eq!(pair.timeouts, 0);
    }
}

/// !318 P2-4: two readers, two Chunks ranked oppositely (A above B for X, B
/// above A for Y). Each reads both in one batch, A as [X, Y] and B as
/// [Y, X]; each sees a published cache copy of its own top Chunk, so it
/// fetches that one first (both held at the gate until both are there) and
/// keeps it in flight until the batch ends. Then each asks the other, as
/// the higher-ranked holder, for its second Chunk. A reader whose batch
/// covers more than one Chunk asks no holder to wait, so neither waits for
/// a Chunk the other can only install after its own wait: no wait, no
/// timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_readers_of_crossed_chunks_never_wait_for_each_other() {
    let pair = pair_read(|pool| pool.with_holder_wait_ms(400), Start::Crossed).await;
    assert_eq!(pair.timeouts, 0, "{:?}", pair.elapsed);
    assert_eq!(
        pair.waited_at_higher + pair.waited_at_lower,
        0,
        "{:?}",
        pair.elapsed
    );
    // One reader may finish and publish its first Chunk before the other
    // asks for it. That ready holder copy legitimately avoids a writer read.
    assert_eq!(
        pair.writer_bytes + pair.holder_bytes,
        4 * PAIR_CHUNK_BYTES as u64
    );
}

#[derive(Clone, Copy, Debug)]
enum Start {
    Together,
    /// The reader ranked higher for the Chunk starts and is held fetching
    /// it from the writer when the other one starts.
    HigherFirst,
    LowerFirst,
    /// The lower-ranked reader sees an empty holder list and starts first.
    Asymmetric,
    /// Eight 4 MiB Chunks, read by both readers in four 1 MiB requests each.
    Segments,
    Pressure(u64),
    /// Two Chunks ranked oppositely; each reader reads both, its own top
    /// Chunk first (!318 P2-4).
    Crossed,
}

struct PairOutcome {
    elapsed: std::time::Duration,
    /// Waits each reader's holder service let the other one do.
    waited_at_higher: u64,
    waited_at_lower: u64,
    not_ready_at_lower: u64,
    timeouts: u64,
    partial_ops: u64,
    partial_bytes: u64,
    writer_reads: usize,
    writer_bytes: u64,
    holder_bytes: u64,
    not_ready: u64,
    designated_self: u64,
    designated_remote: u64,
    displaced: u64,
    abandoned: u64,
    abandoned_bytes: u64,
}

fn cache_event_count(registry: &afs_metrics::Registry, event: &str) -> u64 {
    let sample = format!("afs_dfs_read_cache_events_total{{event=\"{event}\"}} ");
    metric_value(registry, &sample)
}

fn partial_bytes_count(registry: &afs_metrics::Registry) -> u64 {
    metric_value(registry, "afs_dfs_holder_served_partial_bytes_total ")
}

fn metric_value(registry: &afs_metrics::Registry, sample: &str) -> u64 {
    afs_metrics::encode_text(registry)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(sample))
        .map_or(0, |value| value.trim().parse().unwrap())
}

const PAIR_CHUNK_BYTES: usize = 3 * 65536 + 17;

/// CRC Chunks for the pair test: one, or two ranked oppositely for r1 and
/// r2 (r1 above r2 for the first).
fn pair_chunks(two: bool) -> Vec<(StagedChunk, Vec<u8>)> {
    let make = |seed: u32| {
        let bytes: Vec<u8> = (0..PAIR_CHUNK_BYTES as u32)
            .map(|i: u32| (i.wrapping_add(seed) % 249) as u8)
            .collect();
        let staged =
            StagedChunk::new_crc32c(crate::dfs::OperationId::new("pair"), bytes.clone()).unwrap();
        (staged, bytes)
    };
    let r1_above = |staged: &StagedChunk| {
        crate::node::read::engine::holder_ranks_above(&staged.chunk.id, "r1", "r2")
    };
    if !two {
        return vec![make(0)];
    }
    let mut first = None;
    let mut second = None;
    for seed in 0.. {
        let chunk = make(seed);
        if r1_above(&chunk.0) {
            first.get_or_insert(chunk);
        } else {
            second.get_or_insert(chunk);
        }
        if first.is_some() && second.is_some() {
            break;
        }
    }
    vec![first.unwrap(), second.unwrap()]
}

/// Two readers, each the other's holder, over real transfers and holder
/// services; `configure` sets up both readers' peer connection pools. The
/// writer's gate orders the readers (no sleeps); every wait is bounded.
async fn pair_read(
    configure: fn(
        crate::node::rpc::peer::PeerConnectionPool,
    ) -> crate::node::rpc::peer::PeerConnectionPool,
    start: Start,
) -> PairOutcome {
    use crate::node::read::engine::{ChunkReadOp, DfsReadConfig, DfsReadEngine, ReadBatch};
    let temp = tempfile::tempdir().unwrap();
    const PART: usize = 1024 * 1024;
    let chunks = if matches!(start, Start::Segments | Start::Pressure(_)) {
        (0..8)
            .map(|index| {
                let bytes: Vec<_> = (0..4 * PART)
                    .map(|offset| ((offset + index * 11) % 251) as u8)
                    .collect();
                let chunk = StagedChunk::new_crc32c(
                    crate::dfs::OperationId::new("pair-segments"),
                    bytes.clone(),
                )
                .unwrap();
                (chunk, bytes)
            })
            .collect()
    } else {
        pair_chunks(matches!(start, Start::Crossed))
    };
    let mut layout = LayoutRoot {
        id: LayoutRootId::new("l"),
        file_length: 0,
        inline_extents: Vec::new(),
    };
    for (staged, _) in &chunks {
        layout.inline_extents.push(Extent {
            file_offset: layout.file_length,
            length: staged.chunk.length,
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
        });
        layout.file_length += staged.chunk.length;
    }
    // The writer.
    let writer_local =
        Arc::new(LocalChunkStore::open(temp.path().join("writer"), "writer").unwrap());
    for (staged, _) in &chunks {
        writer_local.put(staged.clone()).unwrap();
    }
    let writer_reads = Arc::new(if matches!(start, Start::Together) {
        CountingWriter::default()
    } else {
        CountingWriter::gated()
    });
    // One writer endpoint per reader, so the per-copy grants' caller matches
    // the peer each server authenticates; one store, one counter.
    let writer_metrics = DfsPayloadMetrics::register(&afs_metrics::Registry::new()).unwrap();
    let mut writer_endpoints = Vec::new();
    let mut writer_servers = Vec::new();
    for name in ["r1", "r2"] {
        let mut writer = dfs_reuse_test_service(writer_local.clone(), writer_reads.clone());
        writer.authenticator = Arc::new(FixedPeer(name));
        writer.payload_metrics = Some(writer_metrics.clone());
        let (endpoint, server) = serve(writer).await;
        writer_endpoints.push(endpoint);
        writer_servers.push(server);
    }
    // Two reader Nodes, each a read engine and a holder service on one store.
    struct Node {
        engine: Arc<DfsReadEngine>,
        registry: afs_metrics::Registry,
        server: tokio::task::JoinHandle<()>,
    }
    let names = ["r1", "r2"];
    // r1 ranks above r2 for chunks[0] in the crossed case. For one Chunk,
    // derive the ordering before configuring the possibly asymmetric lists.
    let higher = usize::from(!crate::node::read::engine::holder_ranks_above(
        &chunks[0].0.chunk.id,
        names[0],
        names[1],
    ));
    let locals: Vec<_> = names
        .iter()
        .map(|name| {
            let registry = afs_metrics::Registry::new();
            let metrics = crate::node::metrics::work::ReadWorkMetrics::register(&registry).unwrap();
            (
                Arc::new(
                    LocalChunkStore::open(temp.path().join(name), *name)
                        .unwrap()
                        .with_read_work_metrics(metrics),
                ),
                registry,
            )
        })
        .collect();
    // Bind both listeners first: each reader needs the other's endpoint.
    let mut listeners = Vec::new();
    let mut endpoints = Vec::new();
    for _ in names {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        endpoints.push(format!("http://{}", listener.local_addr().unwrap()));
        listeners.push(Some(listener));
    }
    let mut nodes = Vec::new();
    // The read-cache install loops, as the Node assembly starts them.
    let mut services = crate::runtime::Services::new();
    for (index, name) in names.iter().enumerate() {
        let other = names[1 - index];
        let (local, registry) = locals[index].clone();
        let per_copy = crate::dfs::DfsReadGrant {
            namespace_id: NamespaceId::new("namespace"),
            file_version_id: FileVersionId::new("v"),
            layout_root_id: LayoutRootId::new("l"),
            caller_node_id: (*name).into(),
            caller_node_epoch: 1,
            expires_at_unix_ms: 4_000_000_000_000,
            fence: 1,
            token: "per-copy".into(),
        };
        // Crossed: this reader's own top Chunk has a published cache copy
        // (served by the writer here), read before any holder; the other
        // Chunk only the durable copy, read after the holder.
        let own_top = |staged: &StagedChunk| {
            matches!(start, Start::Crossed) && chunks[index].0.chunk.id == staged.chunk.id
        };
        let writer_copy = |staged: &StagedChunk| crate::dfs::SourceCandidate {
            copy_id: crate::dfs::CopyId::new(if own_top(staged) {
                "cache-copy"
            } else {
                "writer-copy"
            }),
            chunk_id: staged.chunk.id.clone(),
            role: if own_top(staged) {
                crate::dfs::CopyRole::VerifiedCache
            } else {
                crate::dfs::CopyRole::DurableReplica
            },
            state: crate::dfs::CopyState::Ready,
            location: crate::dfs::CopyLocation::Node {
                node_id: "writer".into(),
                node_epoch: 1,
                device_id: "d".into(),
                device_epoch: 1,
                catalog_revision: 1,
            },
            data_endpoint: Some(writer_endpoints[index].clone()),
            load_hint: 0,
            grant: crate::dfs::SourceGrant::Copy(per_copy.clone()),
        };
        let mut holder_grant = grant("v", "l");
        holder_grant.caller_node_id = (*name).into();
        holder_grant.holder_node_id = other.into();
        holder_grant.holder_node_epoch = 1;
        let meta = Arc::new(PairMeta {
            reply: crate::dfs::DfsChunkSourcesReply {
                revision: 1,
                chunks: chunks
                    .iter()
                    .map(|(staged, _)| crate::dfs::ChunkSources {
                        chunk_id: staged.chunk.id.clone(),
                        chunk: Some(staged.chunk.clone()),
                        allowed_ranges: vec![(0, staged.chunk.length)],
                        sources: vec![writer_copy(staged)],
                    })
                    .collect(),
            },
            holder: (!matches!(start, Start::Asymmetric) || index == higher).then(|| {
                crate::dfs::VersionHolder {
                    node_id: other.into(),
                    node_epoch: 1,
                    data_endpoint: endpoints[1 - index].clone(),
                    grant: holder_grant,
                }
            }),
        });
        let pool = Arc::new(configure(
            crate::node::rpc::peer::PeerConnectionPool::new(
                afs_transport::GrpcConfig::default(),
                afs_transport::TlsConfig::Disabled,
                4,
            )
            .unwrap(),
        ));
        let transfer = Arc::new(
            crate::node::rpc::peer::GrpcChunkTransfer::new(pool, std::time::Duration::from_secs(5))
                .unwrap(),
        );
        let engine = Arc::new(
            DfsReadEngine::new(
                NamespaceId::new("namespace"),
                (*name).into(),
                local.clone(),
                meta,
                transfer,
                DfsReadConfig::default(),
            )
            .with_read_authority(Arc::new(
                crate::node::read::engine::LocalReadAuthority::new(
                    1,
                    std::time::Instant::now() + std::time::Duration::from_secs(30),
                ),
            ))
            .with_distributed_cache_budgets(
                "session".into(),
                if matches!(start, Start::Segments | Start::Pressure(_)) {
                    6 * PART as u64
                } else {
                    1 << 30
                },
                crate::node::read::engine::ReadCacheBudgets {
                    partial_bytes: if let Start::Pressure(bytes) = start {
                        bytes
                    } else {
                        32 << 20
                    },
                    ..Default::default()
                },
            )
            .unwrap()
            .with_holder_lists(std::time::Duration::from_secs(60)),
        );
        engine.start_distributed_cache(&mut services);
        let shared = HolderRegistry::new();
        shared.retain(&FileVersionId::new("v"), 1);
        shared.attach(&FileVersionId::new("v"), &layout);
        let mut service = dfs_reuse_test_service(local, Arc::new(DenyDfsReadAuthorizer));
        service.payload_metrics = Some(DfsPayloadMetrics::register(&registry).unwrap());
        service.authenticator = Arc::new(FixedPeer(other));
        let holder = crate::node::rpc::data::HolderServe::new(
            Arc::new(AnyHolderGrant),
            shared,
            engine.holder_in_flight().unwrap(),
            (*name).into(),
            1,
        );
        if matches!(start, Start::HigherFirst) && index == higher {
            // Release at the actual wait boundary. Polling the metric from
            // the test task can consume the wait budget on a busy worker.
            let writer = writer_reads.clone();
            holder.on(
                crate::node::rpc::data::HolderTestPoint::Waiting,
                move || {
                    writer.open();
                },
            );
        }
        service.holders = Some(holder);
        let listener = listeners[index].take().unwrap();
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(
                    afs_protocol::node_data::dfs_chunks_server::DfsChunksServer::new(service),
                )
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        nodes.push(Node {
            engine,
            registry,
            server,
        });
    }
    // Each reader's batch (its own top Chunk first) and expected bytes.
    let batch_of = |order: &[usize]| {
        let mut ops = Vec::new();
        let mut expected = Vec::new();
        for &chunk in order {
            let (staged, bytes) = &chunks[chunk];
            ops.push(ChunkReadOp {
                chunk_id: staged.chunk.id.clone(),
                chunk_offset: 0,
                length: staged.chunk.length,
                output_offset: expected.len(),
            });
            expected.extend_from_slice(bytes);
        }
        (
            ReadBatch {
                file_version_id: Some(FileVersionId::new("v")),
                layout_root_id: LayoutRootId::new("l"),
                ops,
                lookahead: Vec::new(),
            },
            expected,
        )
    };
    let order = match start {
        Start::Together
        | Start::HigherFirst
        | Start::Crossed
        | Start::Segments
        | Start::Pressure(_) => [higher, 1 - higher],
        Start::LowerFirst | Start::Asymmetric => [1 - higher, higher],
    };
    let read_of = |index: usize| {
        let engine = nodes[index].engine.clone();
        let own_first: Vec<usize> = if chunks.len() == 1 {
            vec![0]
        } else if index == 0 {
            vec![0, 1]
        } else {
            vec![1, 0]
        };
        let (batch, expected) = batch_of(&own_first);
        tokio::task::spawn_blocking(move || {
            let mut out = vec![0; expected.len()];
            engine
                .read_batch(&batch, &mut out)
                .map(|()| out == expected)
        })
    };
    let started = std::time::Instant::now();
    let deadline = started
        + std::time::Duration::from_secs(
            if matches!(start, Start::Segments | Start::Pressure(_)) {
                30
            } else {
                10
            },
        );
    // Bounded until-loops that stop early when a read already ended (its
    // result then decides the test instead of a hang).
    async fn until_or_ended(
        what: &str,
        deadline: std::time::Instant,
        reads: &[tokio::task::JoinHandle<afs_error::Result<bool>>],
        ready: impl Fn() -> bool,
    ) {
        while !ready() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            if reads.iter().any(|read| read.is_finished()) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
    let mut reads = Vec::new();
    match start {
        Start::Together => {
            reads.push(read_of(order[0]));
            reads.push(read_of(order[1]));
        }
        Start::HigherFirst | Start::LowerFirst | Start::Asymmetric => {
            reads.push(read_of(order[0]));
            // The first reader is at the writer: its Chunk is in flight.
            until_or_ended("the first fetch", deadline, &reads, || {
                writer_reads.reads() >= 1
            })
            .await;
            reads.push(read_of(order[1]));
            // The second one waits at the first, or reads the writer too.
            let first = &nodes[order[0]].registry;
            until_or_ended("the second reader", deadline, &reads, || {
                writer_reads.reads() >= 2 || cache_event_count(first, "holder_waited") >= 1
            })
            .await;
        }
        Start::Segments | Start::Pressure(_) => {
            let mut schedule = Vec::new();
            for chunk in 0..chunks.len() {
                for offset in (0..4 * PART).step_by(PART) {
                    schedule.push((chunk, offset));
                }
            }
            if matches!(start, Start::Pressure(_)) {
                schedule.sort_by_key(|&(chunk, offset)| (offset, chunk));
            }
            for (chunk_index, offset) in schedule {
                let (chunk, expected) = &chunks[chunk_index];
                let provider = usize::from(!crate::node::read::engine::holder_ranks_above(
                    &chunk.chunk.id,
                    names[0],
                    names[1],
                ));
                {
                    let launch = |reader: usize| {
                        let engine = nodes[reader].engine.clone();
                        let bytes = expected[offset..offset + PART].to_vec();
                        let batch = ReadBatch {
                            file_version_id: Some(FileVersionId::new("v")),
                            layout_root_id: LayoutRootId::new("l"),
                            ops: vec![ChunkReadOp {
                                chunk_id: chunk.chunk.id.clone(),
                                chunk_offset: offset as u64,
                                length: PART as u64,
                                output_offset: 0,
                            }],
                            lookahead: Vec::new(),
                        };
                        tokio::task::spawn_blocking(move || {
                            let mut output = vec![0; PART];
                            engine
                                .read_batch(&batch, &mut output)
                                .map(|()| output == bytes)
                        })
                    };
                    // Alternate a designated fetch already in flight with a designated reader
                    // that has not started. The writer gate fixes the ordering on both versions.
                    let provider = if matches!(start, Start::Pressure(_)) && chunk_index % 2 == 1 {
                        1 - provider
                    } else {
                        provider
                    };
                    let waiting = cache_event_count(&nodes[provider].registry, "holder_waited");
                    let prior = writer_reads.reads();
                    let first = launch(provider);
                    until_or_ended(
                        "designated reader fetch",
                        deadline,
                        std::slice::from_ref(&first),
                        || writer_reads.reads() > prior,
                    )
                    .await;
                    let second = launch(1 - provider);
                    let both = [first, second];
                    until_or_ended("peer waiter", deadline, &both, || {
                        cache_event_count(&nodes[provider].registry, "holder_waited") > waiting
                            || writer_reads.reads() > prior + 1
                    })
                    .await;
                    let released = writer_reads.reads();
                    writer_reads.release_through(released);
                    until_or_ended(
                        "peer read or durable fallback",
                        deadline,
                        std::slice::from_ref(&both[1]),
                        || writer_reads.reads() > released,
                    )
                    .await;
                    writer_reads.release_through(writer_reads.reads());
                    for reader in both {
                        let result = tokio::time::timeout_at(deadline.into(), reader)
                            .await
                            .expect("segment read deadline")
                            .unwrap()
                            .unwrap();
                        assert!(result, "segment returned incorrect bytes");
                    }
                }
            }
        }
        Start::Crossed => {
            reads.push(read_of(order[0]));
            reads.push(read_of(order[1]));
            until_or_ended("both first fetches", deadline, &reads, || {
                writer_reads.reads() >= 2
            })
            .await;
        }
    }
    writer_reads.open();
    for read in reads {
        let result = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), read)
            .await
            .expect("a read hangs")
            .unwrap();
        assert!(result.expect("both readers read"), "wrong bytes");
    }
    let elapsed = started.elapsed();
    let timeouts: u64 = nodes
        .iter()
        .map(|node| cache_event_count(&node.registry, "holder_wait_timeout"))
        .sum();
    let waited_at_higher = cache_event_count(&nodes[higher].registry, "holder_waited");
    let lower_metrics = &nodes[1 - higher].registry;
    let waited_at_lower = cache_event_count(lower_metrics, "holder_waited");
    let not_ready_at_lower = cache_event_count(lower_metrics, "holder_not_ready");
    let partial_ops = nodes
        .iter()
        .map(|node| cache_event_count(&node.registry, "holder_served_partial"))
        .sum();
    let partial_bytes = nodes
        .iter()
        .map(|node| partial_bytes_count(&node.registry))
        .sum();
    let sum_event = |event| {
        nodes
            .iter()
            .map(|node| cache_event_count(&node.registry, event))
            .sum()
    };
    let holder_bytes = nodes.iter().map(|node| metric_value(&node.registry, "afs_dfs_payload_bytes_total{direction=\"send\",operation=\"read\",transport=\"grpc\"} ")).sum();
    let not_ready = sum_event("holder_answered_not_ready");
    let designated_self = sum_event("designated_self");
    let designated_remote = sum_event("designated_remote");
    let displaced = sum_event("dropped_partial");
    let abandoned = sum_event("holder_abandoned_after_send");
    let abandoned_bytes = nodes
        .iter()
        .map(|node| {
            metric_value(
                &node.registry,
                "afs_dfs_holder_abandoned_after_send_bytes_total ",
            )
        })
        .sum();
    for node in nodes {
        node.server.abort();
    }
    for server in writer_servers {
        server.abort();
    }
    PairOutcome {
        holder_bytes,
        not_ready,
        designated_self,
        designated_remote,
        displaced,
        abandoned,
        abandoned_bytes,
        elapsed,
        waited_at_higher,
        waited_at_lower,
        not_ready_at_lower,
        partial_ops,
        partial_bytes,
        timeouts,
        writer_reads: writer_reads.reads(),
        writer_bytes: writer_metrics
            .bytes
            .with_label_values(&["grpc", "send", "read"])
            .get(),
    }
}

// ---- !318 review fixes ----------------------------------------------------

/// Reader-side Meta of the !318 tests: each Chunk's durable copy, and one
/// holder whose lookup takes `holder_delay_ms`.
struct ReviewMeta {
    reply: crate::dfs::DfsChunkSourcesReply,
    holder: crate::dfs::VersionHolder,
    holder_delay_ms: u64,
    /// Each lookup names another holder Node (same endpoint), so a holder
    /// demoted by one part is not the one the next part gets.
    rotate_holders: bool,
    holder_lookups: AtomicUsize,
}

impl crate::node::read::engine::ReadSourceProvider for ReviewMeta {
    fn sources_for(
        &self,
        request: crate::dfs::DfsChunkSourcesRequest,
    ) -> afs_error::Result<crate::dfs::DfsChunkSourcesReply> {
        let mut reply = self.reply.clone();
        reply
            .chunks
            .retain(|set| request.chunk_ids.contains(&set.chunk_id));
        Ok(reply)
    }

    fn version_holders_async(
        &self,
        _: crate::dfs::DfsVersionHoldersRequest,
    ) -> crate::node::read::admission::ReadFuture<'_, Vec<crate::dfs::VersionHolder>> {
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(self.holder_delay_ms)).await;
            let n = self.holder_lookups.fetch_add(1, Ordering::SeqCst);
            let mut holder = self.holder.clone();
            if self.rotate_holders {
                holder.node_id = format!("holder-{n}");
                holder.grant.holder_node_id = holder.node_id.clone();
            }
            Ok(vec![holder])
        })
    }
}

fn review_chunk(seed: u8) -> StagedChunk {
    let bytes: Vec<u8> = (0..(2 * 65536 + 5))
        .map(|i: u32| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect();
    crc_chunk_designating_holder(
        &format!("review-{seed}"),
        bytes,
        &["holder", "holder-0", "holder-1"],
    )
}

fn crc_chunk_designating_holder(operation: &str, bytes: Vec<u8>, holders: &[&str]) -> StagedChunk {
    use crate::dfs::{ChunkId, ChunkObject, OperationId};
    let operation = OperationId::new(operation);
    let generation = ChunkObject::generation_id(&operation);
    let id = (0..128)
        .map(|index| ChunkId::new(format!("crc32c-v2-{generation}-{index:032x}")))
        .find(|id| {
            holders
                .iter()
                .all(|holder| crate::node::read::engine::holder_ranks_above(id, holder, "reader"))
        })
        .expect("fixture needs a designated remote holder");
    StagedChunk::from_shared_crc32c_id(operation, bytes.into(), id).unwrap()
}

fn review_layout(chunks: &[StagedChunk]) -> LayoutRoot {
    let mut layout = LayoutRoot {
        id: LayoutRootId::new("l"),
        file_length: 0,
        inline_extents: Vec::new(),
    };
    for staged in chunks {
        layout.inline_extents.push(Extent {
            file_offset: layout.file_length,
            length: staged.chunk.length,
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
        });
        layout.file_length += staged.chunk.length;
    }
    layout
}

/// A holder endpoint that accepts connections and never answers.
async fn silent_holder() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    (endpoint, server)
}

/// A real holder ("holder", epoch 9) of `chunks`, sharing version "v".
async fn review_holder(
    temp: &std::path::Path,
    chunks: &[StagedChunk],
) -> (
    String,
    tokio::task::JoinHandle<()>,
    Arc<crate::node::rpc::data::HolderServe>,
    Arc<LocalChunkStore>,
) {
    let local = Arc::new(LocalChunkStore::open(temp.join("holder"), "holder").unwrap());
    for staged in chunks {
        local.put(staged.clone()).unwrap();
    }
    let registry = HolderRegistry::new();
    registry.retain(&FileVersionId::new("v"), 1);
    registry.attach(&FileVersionId::new("v"), &review_layout(chunks));
    let meta = Arc::new(FakeMeta {
        genuine: Mutex::new(Some(grant("v", "l"))),
        calls: AtomicUsize::new(0),
        keep_ms: 30_000,
    });
    let holders = crate::node::rpc::data::HolderServe::new(
        meta,
        registry,
        HolderInFlight::new(),
        "holder".into(),
        9,
    );
    let mut service = dfs_reuse_test_service(local.clone(), Arc::new(DenyDfsReadAuthorizer));
    service.holders = Some(holders.clone());
    let (endpoint, server) = serve(service).await;
    (endpoint, server, holders, local)
}

/// A reader ("reader", epoch 1) of `chunks` over the real gRPC transfer: each
/// Chunk's durable copy at a writer that answers at once, and `holder` as
/// the version's one holder.
struct ReviewReader {
    writer_payload: DfsPayloadMetrics,
    engine: Arc<crate::node::read::engine::DfsReadEngine>,
    writer: Arc<CountingWriter>,
    metrics: afs_metrics::Registry,
    _servers: Vec<tokio::task::JoinHandle<()>>,
}

/// Reader options of the !318 round 3 tests.
#[derive(Clone, Copy)]
struct ReaderShape {
    max_ops_per_batch: Option<usize>,
    holder_ttl: std::time::Duration,
    rotate_holders: bool,
}

impl Default for ReaderShape {
    fn default() -> Self {
        Self {
            max_ops_per_batch: None,
            holder_ttl: std::time::Duration::from_secs(60),
            rotate_holders: false,
        }
    }
}

async fn review_reader(
    temp: &std::path::Path,
    chunks: &[StagedChunk],
    holder: &str,
    holder_delay_ms: u64,
) -> ReviewReader {
    review_reader_shaped(
        temp,
        chunks,
        holder,
        holder_delay_ms,
        ReaderShape::default(),
    )
    .await
}

async fn review_reader_shaped(
    temp: &std::path::Path,
    chunks: &[StagedChunk],
    holder: &str,
    holder_delay_ms: u64,
    shape: ReaderShape,
) -> ReviewReader {
    use crate::node::read::engine::{DfsReadConfig, DfsReadEngine};
    let writer_local = Arc::new(LocalChunkStore::open(temp.join("writer"), "writer").unwrap());
    for staged in chunks {
        writer_local.put(staged.clone()).unwrap();
    }
    let writer = Arc::new(CountingWriter::default());
    let writer_payload = DfsPayloadMetrics::register(&afs_metrics::Registry::new()).unwrap();
    let mut service = dfs_reuse_test_service(writer_local, writer.clone());
    service.payload_metrics = Some(writer_payload.clone());
    service.authenticator = Arc::new(FixedPeer("reader"));
    let (writer_endpoint, writer_server) = serve(service).await;
    let source = |staged: &StagedChunk| crate::dfs::SourceCandidate {
        copy_id: crate::dfs::CopyId::new("writer-copy"),
        chunk_id: staged.chunk.id.clone(),
        role: crate::dfs::CopyRole::DurableReplica,
        state: crate::dfs::CopyState::Ready,
        location: crate::dfs::CopyLocation::Node {
            node_id: "writer".into(),
            node_epoch: 1,
            device_id: "d".into(),
            device_epoch: 1,
            catalog_revision: 1,
        },
        data_endpoint: Some(writer_endpoint.clone()),
        load_hint: 0,
        grant: crate::dfs::SourceGrant::Copy(crate::dfs::DfsReadGrant {
            namespace_id: NamespaceId::new("namespace"),
            file_version_id: FileVersionId::new("v"),
            layout_root_id: LayoutRootId::new("l"),
            caller_node_id: "reader".into(),
            caller_node_epoch: 1,
            expires_at_unix_ms: 4_000_000_000_000,
            fence: 1,
            token: "per-copy".into(),
        }),
    };
    let meta = Arc::new(ReviewMeta {
        reply: crate::dfs::DfsChunkSourcesReply {
            revision: 1,
            chunks: chunks
                .iter()
                .map(|staged| crate::dfs::ChunkSources {
                    chunk_id: staged.chunk.id.clone(),
                    chunk: Some(staged.chunk.clone()),
                    allowed_ranges: vec![(0, staged.chunk.length)],
                    sources: vec![source(staged)],
                })
                .collect(),
        },
        holder: crate::dfs::VersionHolder {
            node_id: "holder".into(),
            node_epoch: 9,
            data_endpoint: holder.into(),
            grant: grant("v", "l"),
        },
        holder_delay_ms,
        rotate_holders: shape.rotate_holders,
        holder_lookups: AtomicUsize::new(0),
    });
    let metrics = afs_metrics::Registry::new();
    let work = crate::node::metrics::work::ReadWorkMetrics::register(&metrics).unwrap();
    let pool = Arc::new(
        crate::node::rpc::peer::PeerConnectionPool::new(
            afs_transport::GrpcConfig::default(),
            afs_transport::TlsConfig::Disabled,
            2,
        )
        .unwrap(),
    );
    let transfer = Arc::new(
        crate::node::rpc::peer::GrpcChunkTransfer::new(pool, std::time::Duration::from_secs(5))
            .unwrap(),
    );
    let local = Arc::new(
        LocalChunkStore::open(temp.join("reader"), "reader")
            .unwrap()
            .with_read_work_metrics(work),
    );
    let engine = Arc::new(
        DfsReadEngine::new(
            NamespaceId::new("namespace"),
            "reader".into(),
            local,
            meta,
            transfer,
            DfsReadConfig {
                max_ops_per_batch: shape
                    .max_ops_per_batch
                    .unwrap_or(DfsReadConfig::default().max_ops_per_batch),
                ..DfsReadConfig::default()
            },
        )
        .with_read_authority(Arc::new(
            crate::node::read::engine::LocalReadAuthority::new(
                1,
                std::time::Instant::now() + std::time::Duration::from_secs(60),
            ),
        ))
        .with_holder_lists(shape.holder_ttl),
    );
    ReviewReader {
        writer_payload,
        engine,
        writer,
        metrics,
        _servers: vec![writer_server],
    }
}

/// Reads all of `staged` as the FUSE path does: within `budget` from now.
async fn read_within(
    reader: &ReviewReader,
    staged: &StagedChunk,
    budget: std::time::Duration,
) -> afs_error::Result<Vec<u8>> {
    let batch = crate::node::read::engine::ReadBatch {
        file_version_id: Some(FileVersionId::new("v")),
        layout_root_id: LayoutRootId::new("l"),
        ops: vec![crate::node::read::engine::ChunkReadOp {
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
            length: staged.chunk.length,
            output_offset: 0,
        }],
        lookahead: Vec::new(),
    };
    reader
        .engine
        .read_native_unified_async(
            batch,
            staged.chunk.length as usize,
            std::time::Instant::now() + budget,
            Arc::new(()),
        )
        .await
        .map(|bytes| bytes.to_vec())
}

/// !318 P1 (reproduced by the reviewer): 100 ms are left and Meta takes
/// 500 ms to list the version's holders. The holder lookup takes only a
/// share of the time left: the durable copy is read, correctly, in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_slow_holder_list_leaves_the_read_time_for_its_copy() {
    let temp = tempfile::tempdir().unwrap();
    let staged = review_chunk(1);
    let (holder, _silent) = silent_holder().await;
    let reader = review_reader(temp.path(), std::slice::from_ref(&staged), &holder, 500).await;
    let budget = std::time::Duration::from_millis(100);
    let started = std::time::Instant::now();
    let read = read_within(&reader, &staged, budget).await;
    let took = started.elapsed();
    assert_eq!(read.expect("read from the durable copy"), staged.bytes());
    assert_eq!(reader.writer.reads(), 1, "the durable copy got the request");
    assert!(took < budget, "{took:?}");
    let count = |name: &str, label: &str| histogram_count(&reader.metrics, name, label);
    assert_eq!(
        count("afs_dfs_read_route_seconds", "stage=\"holder_list\""),
        1
    );
    assert_eq!(
        count("afs_dfs_read_peer_attempt_seconds", "role=\"peer_holder\""),
        0,
        "no holder in time, none asked"
    );
}

/// !318 P1 (code-derived): the holder list is at hand, the read runs one
/// attempt at a time (parallelism 1) and the holder never answers. The
/// holder attempt takes only a share of the time left: the durable copy,
/// which answers at once, is read correctly within the read's deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_unresponsive_holder_leaves_the_read_time_for_its_copy() {
    let temp = tempfile::tempdir().unwrap();
    let staged = review_chunk(2);
    let (holder, _silent) = silent_holder().await;
    let reader = review_reader(temp.path(), std::slice::from_ref(&staged), &holder, 0).await;
    let budget = std::time::Duration::from_millis(400);
    let started = std::time::Instant::now();
    let read = read_within(&reader, &staged, budget).await;
    let took = started.elapsed();
    assert_eq!(read.expect("read from the durable copy"), staged.bytes());
    assert_eq!(reader.writer.reads(), 1, "the durable copy got the request");
    assert!(took < budget, "{took:?}");
    let count = |name: &str, label: &str| histogram_count(&reader.metrics, name, label);
    assert_eq!(
        count("afs_dfs_read_peer_attempt_seconds", "role=\"peer_holder\""),
        1,
        "the holder was asked first"
    );
}

/// !318 P2-3: the holder has X and Y. While serving X, after every check,
/// X is evicted as a cache would. The holder answers NOT_READY for X (the
/// read falls back to the durable copy) and is not demoted: the next read,
/// of Y, is still served by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_chunk_evicted_while_served_is_not_ready_not_a_bad_holder() {
    let temp = tempfile::tempdir().unwrap();
    let x = review_chunk(3);
    let y = review_chunk(4);
    let chunks = [x.clone(), y.clone()];
    let (endpoint, _server, serve, holder_local) = review_holder(temp.path(), &chunks).await;
    let evict = x.chunk.id.clone();
    serve.on(crate::node::rpc::data::HolderTestPoint::Serve, move || {
        assert_eq!(holder_local.collect_generation(1, &[evict]).unwrap(), 1);
    });
    let reader = review_reader(temp.path(), &chunks, &endpoint, 0).await;
    let budget = std::time::Duration::from_secs(5);
    assert_eq!(read_within(&reader, &x, budget).await.unwrap(), x.bytes());
    assert_eq!(reader.writer.reads(), 1, "X from the durable copy");
    assert_eq!(read_within(&reader, &y, budget).await.unwrap(), y.bytes());
    assert_eq!(reader.writer.reads(), 1, "Y from the holder, not demoted");
    let text = afs_metrics::encode_text(&reader.metrics).unwrap();
    let event = |name: &str| {
        text.lines()
            .find_map(|line| {
                line.strip_prefix(&format!(
                    "afs_dfs_read_cache_events_total{{event=\"{name}\"}} "
                ))?
                .parse::<u64>()
                .ok()
            })
            .unwrap_or(0)
    };
    assert_eq!(event("holder_answered_not_ready"), 1);
}

/// !318 P3-2: holder request stages are timed whatever their end. A denied
/// authorization, a slot wait that ends busy, a request cancelled in the
/// slot queue and a wait cancelled by its caller each leave a sample, and
/// the re-validation before a slot is timed as `authorize` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_holder_stages_are_timed_on_failure_and_cancellation() {
    let count = |h: &Holder, name: &str, label: &str| histogram_count(&h.metrics, name, label);
    let stage = |h: &Holder, stage: &str| {
        count(
            h,
            "afs_dfs_read_holder_request_seconds",
            &format!("stage=\"{stage}\""),
        )
    };
    // Denied by Meta.
    let h = holder(30_000);
    *h.meta.genuine.lock().unwrap() = None;
    let g = grant("v", "l");
    denied(
        read(
            &h.service,
            holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
        )
        .await,
    );
    assert_eq!(stage(&h, "authorize"), 1, "denied authorization");
    // Busy: every slot taken past the admission deadline.
    let h = holder(30_000);
    let slots = h
        .service
        .read_permits
        .clone()
        .acquire_many_owned(8)
        .await
        .unwrap();
    let busy = read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await;
    assert_eq!(busy.unwrap_err().code(), tonic::Code::ResourceExhausted);
    assert_eq!(stage(&h, "slot"), 1, "slot wait that ended busy");
    // Cancelled in the slot queue.
    let (queued, at_slot) = tokio::sync::oneshot::channel();
    holder_serve(&h).on(
        crate::node::rpc::data::HolderTestPoint::SlotQueue,
        move || {
            let _ = queued.send(());
        },
    );
    let task = {
        let service = Arc::new(h.service.clone());
        let op = holder_op(0, &h.present.chunk.id.0, 0, 4096, &g);
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), at_slot)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    // Cancelled, or (on a slow machine) busy first: a sample either way.
    let _ = task.await;
    assert_eq!(stage(&h, "slot"), 2, "cancelled slot wait");
    drop(slots);
    // A wait cancelled by its caller.
    let fetching = h.in_flight.begin(&h.absent.chunk.id);
    let task = {
        let service = Arc::new(h.service.clone());
        let mut op = holder_op(0, &h.absent.chunk.id.0, 0, 4096, &g);
        op.wait_ms = 500;
        tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
    };
    let serve = holder_serve(&h);
    until("the request to wait", || serve.waiting() == 1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        count(
            &h,
            "afs_dfs_read_holder_wait_seconds",
            "outcome=\"cancelled\""
        ),
        1
    );
    drop(fetching);
    // Re-validated before the slot: two authorizations, both timed.
    let h = holder(50);
    let served = read(
        &h.service,
        holder_request(vec![holder_op(0, &h.present.chunk.id.0, 0, 4096, &g)]),
    )
    .await;
    assert!(served.is_ok(), "{served:?}");
    assert_eq!(h.meta.calls.load(Ordering::SeqCst), 2);
    assert_eq!(stage(&h, "authorize"), 2, "re-validation timed");
}

/// !318 P3-2: a reader's read cancelled while it waits on a holder leaves a
/// `cancelled` attempt and a `remote` stage sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_pr318_cancelled_reads_are_timed_at_the_reader() {
    let temp = tempfile::tempdir().unwrap();
    let staged = review_chunk(5);
    let (holder, _silent) = silent_holder().await;
    let reader = review_reader(temp.path(), std::slice::from_ref(&staged), &holder, 0).await;
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        read_within(&reader, &staged, std::time::Duration::from_secs(10)),
    )
    .await;
    assert!(cancelled.is_err(), "the read was not cancelled");
    let count = |name: &str, label: &str| histogram_count(&reader.metrics, name, label);
    assert_eq!(
        count("afs_dfs_read_peer_attempt_seconds", "outcome=\"cancelled\""),
        1
    );
    assert_eq!(count("afs_dfs_read_route_seconds", "stage=\"remote\""), 1);
    assert_eq!(count("afs_dfs_read_route_seconds", "stage=\"sources\""), 1);
}

/// !318 round 2 item 2: four CRC Chunks read in one batch, one at a time
/// (parallelism 1); the version's one holder never answers, every durable
/// copy answers at once. The holder attempts of the whole read share one
/// deadline (half the read's time): they cannot eat the time the copies
/// need one Chunk after another. Everything is read, in time, and the
/// holder is not asked again once that deadline passed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_round2_silent_holder_leaves_a_multi_chunk_read_its_copies() {
    let temp = tempfile::tempdir().unwrap();
    let chunks: Vec<StagedChunk> = (10..14).map(review_chunk).collect();
    let (holder, _silent) = silent_holder().await;
    let reader = review_reader(temp.path(), &chunks, &holder, 0).await;
    let mut ops = Vec::new();
    let mut expected = Vec::new();
    for staged in &chunks {
        ops.push(crate::node::read::engine::ChunkReadOp {
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
            length: staged.chunk.length,
            output_offset: expected.len(),
        });
        expected.extend_from_slice(staged.bytes());
    }
    let batch = crate::node::read::engine::ReadBatch {
        file_version_id: Some(FileVersionId::new("v")),
        layout_root_id: LayoutRootId::new("l"),
        ops,
        lookahead: Vec::new(),
    };
    let budget = std::time::Duration::from_millis(800);
    let started = std::time::Instant::now();
    let read = reader
        .engine
        .read_native_unified_async(
            batch,
            expected.len(),
            std::time::Instant::now() + budget,
            Arc::new(()),
        )
        .await;
    let took = started.elapsed();
    assert_eq!(
        read.expect("every Chunk from its durable copy").to_vec(),
        expected
    );
    assert_eq!(
        reader.writer.reads(),
        4,
        "each durable copy got its request"
    );
    assert!(took < budget, "{took:?}");
    let holder_time = histogram_sum(
        &reader.metrics,
        "afs_dfs_read_peer_attempt_seconds",
        "role=\"peer_holder\"",
    );
    assert!(
        holder_time <= budget.as_secs_f64() * 0.6,
        "holder attempts took {holder_time:.3} s of a {budget:?} read"
    );
}

/// !318 round 3 item 1: one logical read of four CRC Chunks split into four
/// parts (one operation per batch). Holders change between parts (a 50 ms
/// holder list TTL, a new holder identity per lookup, all silent), so a
/// demotion cannot hide the problem. Every part's holder RPCs run under the
/// one holder deadline the logical read fixed, none starts after it, and
/// every Chunk comes back from its durable copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_round3_parts_of_one_read_share_its_holder_deadline() {
    let temp = tempfile::tempdir().unwrap();
    let chunks: Vec<StagedChunk> = (20..24).map(review_chunk).collect();
    let (holder, _silent) = silent_holder().await;
    let reader = review_reader_shaped(
        temp.path(),
        &chunks,
        &holder,
        0,
        ReaderShape {
            max_ops_per_batch: Some(1),
            holder_ttl: std::time::Duration::from_millis(50),
            rotate_holders: true,
        },
    )
    .await;
    let mut ops = Vec::new();
    let mut expected = Vec::new();
    for staged in &chunks {
        ops.push(crate::node::read::engine::ChunkReadOp {
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
            length: staged.chunk.length,
            output_offset: expected.len(),
        });
        expected.extend_from_slice(staged.bytes());
    }
    let batch = crate::node::read::engine::ReadBatch {
        file_version_id: Some(FileVersionId::new("v")),
        layout_root_id: LayoutRootId::new("l"),
        ops,
        lookahead: Vec::new(),
    };
    let budget = std::time::Duration::from_millis(800);
    let read = reader
        .engine
        .read_native_unified_async(
            batch,
            expected.len(),
            std::time::Instant::now() + budget,
            Arc::new(()),
        )
        .await;
    assert_eq!(
        read.expect("every Chunk from its durable copy").to_vec(),
        expected
    );
    assert_eq!(reader.writer.reads(), 4);
    let attempts = reader.engine.holder_attempt_log();
    assert!(!attempts.is_empty(), "no holder was asked");
    let deadlines: std::collections::BTreeSet<_> = attempts.iter().map(|(_, d)| *d).collect();
    assert_eq!(
        deadlines.len(),
        1,
        "parts ran under {} holder deadlines",
        deadlines.len()
    );
    assert!(
        attempts
            .iter()
            .all(|(started, deadline)| started < deadline),
        "a holder RPC started after the read's holder deadline"
    );
}

fn partial_holder(chunks: &[StagedChunk], visible: u64) -> Holder {
    let mut h = holder(30_000);
    h.layout = review_layout(chunks);
    h.layout.file_length = visible;
    h.registry = HolderRegistry::new();
    h.registry.retain(&h.version, 1);
    h.registry.attach(&h.version, &h.layout);
    h.service.holders = Some(crate::node::rpc::data::HolderServe::new(
        h.meta.clone(),
        h.registry.clone(),
        h.in_flight.clone(),
        "holder".into(),
        9,
    ));
    h
}

fn partial_body(
    h: &Holder,
    staged: &StagedChunk,
    filled: usize,
) -> crate::node::read::holder_partial::RegisteredPartial {
    use crate::node::{chunk_crc32c::CrcTable, read::holder_partial::PartialBytes};
    h.in_flight.partials.register(
        staged.chunk.id.clone(),
        9,
        Arc::new(CrcTable::build(staged.bytes()).unwrap()),
        PartialBytes {
            data: staged.bytes()[..filled].to_vec(),
            coverage: vec![std::ops::Range {
                start: 0,
                end: filled,
            }],
            ..Default::default()
        },
    )
}

/// Plan 27 T4/T6: byte coverage, bounded waiting for the current range and
/// immediate NOT_READY for an unrelated range or an abandoned fetch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_holder_waits_only_for_the_requested_segment() {
    const PART: usize = crate::node::chunk_crc32c::SEGMENT;
    let data: Vec<_> = (0..PART * 4).map(|i| (i % 251) as u8).collect();
    let staged = crc_chunk_designating_holder("holder-parts", data.clone(), &["holder"]);
    let h = partial_holder(std::slice::from_ref(&staged), staged.chunk.length);
    let partial = partial_body(&h, &staged, 2 * PART);
    let g = grant("v", "l");
    let request = |offset, size, wait_ms| {
        let mut op = holder_op(0, &staged.chunk.id.0, offset, size, &g);
        op.wait_ms = wait_ms;
        holder_request(vec![op])
    };
    let pending = h
        .in_flight
        .begin_range(&staged.chunk.id, 9, 2 * PART as u64, PART as u64);
    assert_eq!(
        read(&h.service, request(7, 137, 400)).await.unwrap(),
        data[7..144]
    );
    assert_eq!(cache_event_count(&h.metrics, "holder_waited"), 0);
    not_ready(read(&h.service, request(3 * PART as u64, 1, 400)).await);
    assert_eq!(cache_event_count(&h.metrics, "holder_waited"), 0);

    let armed = || {
        let (reached, armed) = tokio::sync::oneshot::channel();
        holder_serve(&h).on(
            crate::node::rpc::data::HolderTestPoint::Waiting,
            move || {
                let _ = reached.send(());
            },
        );
        armed
    };
    let first_arm = armed();
    let waiting = tokio::spawn({
        let service = h.service.clone();
        let req = request(2 * PART as u64, PART as u64, 400);
        async move { read(&service, req).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), first_arm)
        .await
        .unwrap()
        .unwrap();
    {
        let mut body = partial.body.lock();
        body.data.extend_from_slice(&data[2 * PART..3 * PART]);
        body.coverage[0].end = 3 * PART;
    }
    drop(pending);
    let received = tokio::time::timeout(std::time::Duration::from_millis(200), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(received, data[2 * PART..3 * PART]);
    assert_eq!(cache_event_count(&h.metrics, "holder_wait_timeout"), 0);

    let second_arm = armed();
    let abandoned = h
        .in_flight
        .begin_range(&staged.chunk.id, 9, 3 * PART as u64, PART as u64);
    let waiting = tokio::spawn({
        let service = h.service.clone();
        let req = request(3 * PART as u64, PART as u64, 400);
        async move { read(&service, req).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), second_arm)
        .await
        .unwrap()
        .unwrap();
    drop(partial);
    drop(abandoned);
    not_ready(
        tokio::time::timeout(std::time::Duration::from_millis(200), waiting)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(cache_event_count(&h.metrics, "holder_wait_timeout"), 0);
}

/// Plan 27 T8/T10: authorization cannot probe a partial; corruption
/// discovered while serving remains a data integrity error.
#[tokio::test]
async fn h2_2c1_partial_ranges_respect_authorization_and_integrity() {
    let staged = review_chunk(27);
    let visible = crate::node::chunk_crc32c::SEGMENT as u64 / 2;
    let h = partial_holder(std::slice::from_ref(&staged), visible);
    let g = grant("v", "l");
    let mut wrong_peer = g.clone();
    wrong_peer.caller_node_id = "another-reader".into();
    let unauthorized = holder_request(vec![holder_op(0, &staged.chunk.id.0, 0, 1, &wrong_peer)]);
    let out_of_bounds = holder_request(vec![holder_op(0, &staged.chunk.id.0, visible, 1, &g)]);
    let lacks_grant = denied(read(&h.service, unauthorized.clone()).await);
    let exceeds_range = denied(read(&h.service, out_of_bounds.clone()).await);
    assert_eq!(lacks_grant, exceeds_range);
    let partial = partial_body(&h, &staged, crate::node::chunk_crc32c::SEGMENT);
    assert_eq!(denied(read(&h.service, unauthorized).await), lacks_grant);
    assert_eq!(denied(read(&h.service, out_of_bounds).await), exceeds_range);
    assert_eq!(h.in_flight.partials.queries_for_test(), 0);
    partial.body.lock().data[0] ^= 1;
    let req = holder_request(vec![holder_op(0, &staged.chunk.id.0, 0, 1, &g)]);
    let status = read(&h.service, req).await.unwrap_err();
    assert_eq!(
        afs_transport::grpc::error_status::status_to_error(status).code(),
        afs_error::NODE_TRANSFER_CORRUPT_DATA
    );
}

/// Plan 27 T6: a lost partial follows the same reader fallback contract as
/// an evicted installed copy, without demoting that holder for the next Chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_partial_reclaimed_before_serve_preserves_holder_for_next_chunk() {
    let temp = tempfile::tempdir().unwrap();
    let chunks = [review_chunk(30), review_chunk(31)];
    let h = partial_holder(&chunks, chunks.iter().map(|chunk| chunk.chunk.length).sum());
    let lost = partial_body(&h, &chunks[0], chunks[0].bytes().len());
    let _next = partial_body(&h, &chunks[1], chunks[1].bytes().len());
    holder_serve(&h).on(
        crate::node::rpc::data::HolderTestPoint::SlotQueue,
        move || drop(lost),
    );
    let (endpoint, server) = serve(h.service.clone()).await;
    let reader = review_reader(temp.path(), &chunks, &endpoint, 0).await;
    for chunk in &chunks {
        let bytes = read_within(&reader, chunk, std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(bytes, chunk.bytes());
    }
    assert_eq!(reader.writer.reads(), 1);
    assert_eq!(
        cache_event_count(&reader.metrics, "holder_answered_not_ready"),
        1
    );
    assert_eq!(cache_event_count(&reader.metrics, "holder_demoted"), 0);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_holder_requests_at_every_handoff() {
    const PART: usize = crate::node::chunk_crc32c::SEGMENT;
    let data: Vec<_> = (0..PART * 4).map(|i| (i % 247) as u8).collect();
    let chunk = crc_chunk_designating_holder("checkpoint", data.clone(), &["holder"]);
    let (h, engine) = checkpoint_holder(&chunk);

    let wait_for = |offset: usize| {
        let (reached, entered) = tokio::sync::oneshot::channel();
        holder_serve(&h).on(
            crate::node::rpc::data::HolderTestPoint::Waiting,
            move || {
                let _ = reached.send(());
            },
        );
        (entered, request_checkpoint(&h, &chunk, offset))
    };
    let stage = |offset| {
        engine.checkpoint_stage(&chunk.chunk, &h.version, &h.layout.id, &data, offset, PART)
    };
    let request = |offset| request_checkpoint(&h, &chunk, offset);
    let check = |name: &'static str,
                 offset: usize,
                 request: tokio::task::JoinHandle<Result<Vec<u8>, Status>>| {
        let expected = data[offset..offset + PART].to_vec();
        async move {
            let bytes = tokio::time::timeout(std::time::Duration::from_secs(2), request)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(bytes, expected, "{name}");
            eprintln!("checkpoint {name}: served {} B", bytes.len());
        }
    };

    let in_read = h.in_flight.begin_range(&chunk.chunk.id, 9, 0, PART as u64);
    let (entered, waiting) = wait_for(0);
    tokio::time::timeout(std::time::Duration::from_secs(1), entered)
        .await
        .unwrap()
        .unwrap();
    stage(0);
    drop(in_read);
    engine.checkpoint_assemble();
    check("fetch-complete", 0, waiting).await;

    stage(PART);
    let (entered, waiting) = wait_for(PART);
    tokio::time::timeout(std::time::Duration::from_secs(1), entered)
        .await
        .unwrap()
        .unwrap();
    engine.checkpoint_assemble();
    check("segment-queued", PART, waiting).await;
    check("segment-assembled", PART, request(PART)).await;

    stage(2 * PART);
    engine.checkpoint_assemble();
    let (frozen, reached) = tokio::sync::oneshot::channel();
    let (resume, hold) = std::sync::mpsc::channel();
    engine.checkpoint_after_freeze(move || {
        let _ = frozen.send(());
        hold.recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
    });
    stage(3 * PART);
    let assemble = tokio::task::spawn_blocking({
        let engine = engine.clone();
        move || engine.checkpoint_assemble()
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), reached)
        .await
        .unwrap()
        .unwrap();
    assert!(!h.local.has_servable_record(&chunk.chunk.id));
    check("body-frozen-not-yet-queued", 3 * PART, request(3 * PART)).await;
    resume.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), assemble)
        .await
        .unwrap()
        .unwrap();

    assert!(!h.local.has_servable_record(&chunk.chunk.id));
    check("install-queued", 3 * PART, request(3 * PART)).await;
    let timeout = std::time::Duration::from_secs(2);
    tokio::time::timeout(timeout, engine.checkpoint_install())
        .await
        .unwrap();
    assert!(h.local.has_servable_record(&chunk.chunk.id));
    let partial_ops = cache_event_count(&h.metrics, "holder_served_partial");
    let partial_bytes = partial_bytes_count(&h.metrics);
    assert_eq!((partial_ops, partial_bytes), (5, 5 * PART as u64));
    check("installed", 3 * PART, request(3 * PART)).await;
    assert_eq!(
        cache_event_count(&h.metrics, "holder_served_partial"),
        partial_ops
    );
    assert_eq!(partial_bytes_count(&h.metrics), partial_bytes);
    assert!(!h.in_flight.contains(&chunk.chunk.id));
    assert_eq!(cache_event_count(&h.metrics, "holder_not_ready"), 0);
    assert_eq!(cache_event_count(&h.metrics, "holder_wait_timeout"), 0);
}

fn request_checkpoint(
    h: &Holder,
    chunk: &StagedChunk,
    offset: usize,
) -> tokio::task::JoinHandle<Result<Vec<u8>, Status>> {
    let mut op = holder_op(
        0,
        &chunk.chunk.id.0,
        offset as u64,
        crate::node::chunk_crc32c::SEGMENT as u64,
        &grant("v", "l"),
    );
    op.wait_ms = 400;
    let service = h.service.clone();
    tokio::spawn(async move { read(&service, holder_request(vec![op])).await })
}

fn checkpoint_engine(
    local: Arc<LocalChunkStore>,
    namespace: NamespaceId,
    name: &str,
    epoch: u64,
) -> Arc<crate::node::read::engine::DfsReadEngine> {
    checkpoint_engine_with_partial_budget(local, namespace, name, epoch, 32 << 20)
}

fn checkpoint_engine_with_partial_budget(
    local: Arc<LocalChunkStore>,
    namespace: NamespaceId,
    name: &str,
    epoch: u64,
    partial_bytes: u64,
) -> Arc<crate::node::read::engine::DfsReadEngine> {
    use crate::node::read::engine::{
        DfsReadConfig, DfsReadEngine, LocalReadAuthority, ReadCacheBudgets,
    };
    let meta = Arc::new(PairMeta {
        reply: Default::default(),
        holder: None,
    });
    let pool = crate::node::rpc::peer::PeerConnectionPool::new(
        afs_transport::GrpcConfig::default(),
        afs_transport::TlsConfig::Disabled,
        2,
    )
    .unwrap();
    let transfer = crate::node::rpc::peer::GrpcChunkTransfer::new(
        Arc::new(pool),
        std::time::Duration::from_secs(2),
    )
    .unwrap();
    Arc::new(
        DfsReadEngine::new(
            namespace,
            name.into(),
            local,
            meta,
            Arc::new(transfer),
            DfsReadConfig::default(),
        )
        .with_read_authority(Arc::new(LocalReadAuthority::new(
            epoch,
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        )))
        .with_distributed_cache_budgets(
            "checkpoints".into(),
            64 << 20,
            ReadCacheBudgets {
                partial_bytes,
                ..Default::default()
            },
        )
        .unwrap()
        .with_holder_lists(std::time::Duration::from_secs(1)),
    )
}

fn checkpoint_holder(
    chunk: &StagedChunk,
) -> (Holder, Arc<crate::node::read::engine::DfsReadEngine>) {
    let mut h = partial_holder(std::slice::from_ref(chunk), chunk.chunk.length);
    let engine = checkpoint_engine(h.local.clone(), NamespaceId::new("namespace"), "holder", 9);
    h.in_flight = engine.holder_in_flight().unwrap();
    h.service.holders = Some(crate::node::rpc::data::HolderServe::new(
        h.meta.clone(),
        h.registry.clone(),
        h.in_flight.clone(),
        "holder".into(),
        9,
    ));
    (h, engine)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_busy_partial_preserves_holder_for_next_chunk() {
    let temp = tempfile::tempdir().unwrap();
    let chunks = [review_chunk(40), review_chunk(41)];
    let h = partial_holder(&chunks, chunks.iter().map(|chunk| chunk.chunk.length).sum());
    let _partials = chunks
        .each_ref()
        .map(|chunk| partial_body(&h, chunk, chunk.bytes().len()));
    let (endpoint, server) = serve(h.service.clone()).await;
    let reader = review_reader(temp.path(), &chunks, &endpoint, 0).await;
    let held = h.local.occupy_peer_payload_budget().unwrap();
    let budget = std::time::Duration::from_secs(2);
    assert_eq!(
        read_within(&reader, &chunks[0], budget).await.unwrap(),
        chunks[0].bytes()
    );
    assert_eq!(reader.writer.reads(), 1);
    let event = |name| cache_event_count(&reader.metrics, name);
    assert_eq!(
        event("holder_answered_not_ready") + event("holder_answered_busy"),
        1,
        "temporary payload pressure must reach the reader as not ready or busy"
    );
    assert_eq!(event("holder_demoted"), 0);
    drop(held);
    assert_eq!(
        read_within(&reader, &chunks[1], budget).await.unwrap(),
        chunks[1].bytes()
    );
    assert_eq!(
        reader.writer.reads(),
        1,
        "the next Chunk must come from the holder"
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_partial_verification_allows_the_next_segment_to_assemble() {
    const PART: usize = crate::node::chunk_crc32c::SEGMENT;
    let data = vec![123; 4 * PART];
    let chunk = crc_chunk_designating_holder("verify-concurrently", data.clone(), &["holder"]);
    let (h, engine) = checkpoint_holder(&chunk);
    let stage = |offset| {
        engine.checkpoint_stage(&chunk.chunk, &h.version, &h.layout.id, &data, offset, PART)
    };
    stage(0);
    engine.checkpoint_assemble();
    let view = h
        .in_flight
        .partials
        .covering(&chunk.chunk.id, 9, 0, PART as u64)
        .unwrap();
    let (entered, at_verify) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    *view.verify_gate.lock().unwrap() = Some((entered, paused));
    let request = request_checkpoint(&h, &chunk, 0);
    let timeout = std::time::Duration::from_secs(2);
    tokio::time::timeout(timeout, at_verify)
        .await
        .unwrap()
        .unwrap();
    stage(PART);
    let assemble = tokio::task::spawn_blocking(move || {
        engine.checkpoint_assemble();
        view.covers(PART as u64, PART as u64)
    });
    let progress = tokio::time::timeout(timeout, assemble).await;
    resume.send(()).unwrap();
    assert!(
        progress
            .expect("assembler blocked behind range verification")
            .unwrap()
    );
    assert_eq!(
        tokio::time::timeout(timeout, request)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        data[..PART]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_2c1_open_reader_grant_matches_the_assembled_partial_epoch() {
    struct MetaValidator(crate::meta::dfs::DfsService, tokio::runtime::Handle);
    impl DfsHolderGrantValidator for MetaValidator {
        fn validate(
            &self,
            request: ValidateDfsHolderGrant,
        ) -> afs_error::Result<DfsAuthorizedHolderRead> {
            self.1.block_on(self.0.validate_holder_grant(request))
        }
    }

    const PART: usize = crate::node::chunk_crc32c::SEGMENT;
    let chunk = review_chunk(42);
    let timeout = std::time::Duration::from_secs(5);
    let (meta, epoch, lookup) = tokio::time::timeout(
        timeout,
        crate::meta::dfs::open_partial_readers(chunk.clone()),
    )
    .await
    .expect("open shared readers");
    let (version, layout_id) = (
        lookup.file_version_id.clone(),
        lookup.layout_root_id.clone(),
    );
    let h = holder(30_000);
    let engine = checkpoint_engine(
        h.local.clone(),
        lookup.namespace_id.clone(),
        "holder",
        epoch,
    );
    engine.checkpoint_stage(&chunk.chunk, &version, &layout_id, chunk.bytes(), 0, PART);
    engine.checkpoint_assemble();
    let flight = engine.holder_in_flight().unwrap();
    assert!(!h.local.has_servable_record(&chunk.chunk.id));
    let mut holders = tokio::time::timeout(timeout, meta.version_holders(lookup))
        .await
        .expect("issue holder grant")
        .unwrap();
    assert_eq!(holders.len(), 1);
    let grant = holders.pop().unwrap().grant;
    let registered = flight.partials.registered_epochs(&chunk.chunk.id);
    eprintln!(
        "registered_epochs={registered:?} holder_node_epoch={}",
        grant.holder_node_epoch
    );
    assert_eq!(registered, [grant.holder_node_epoch]);
    let registry = HolderRegistry::new();
    registry.retain(&version, 1);
    let mut layout = review_layout(std::slice::from_ref(&chunk));
    layout.id = layout_id.clone();
    registry.attach(&version, &layout);
    let mut service = h.service;
    service.holders = Some(crate::node::rpc::data::HolderServe::new(
        Arc::new(MetaValidator(meta, tokio::runtime::Handle::current())),
        registry,
        flight,
        "holder".into(),
        epoch,
    ));
    let mut op = holder_op(0, &chunk.chunk.id.0, 0, PART as u64, &grant);
    op.source_copy_id = format!(
        "holder:{}:{}",
        grant.holder_node_id, grant.holder_node_epoch
    );
    let mut request = holder_request(vec![op]);
    request.file_version_id = version.0;
    request.layout_root_id = layout_id.0;
    let received = tokio::time::timeout(timeout, read(&service, request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, chunk.bytes()[..PART]);
    assert_eq!(cache_event_count(&h.metrics, "holder_served_partial"), 1);
}
