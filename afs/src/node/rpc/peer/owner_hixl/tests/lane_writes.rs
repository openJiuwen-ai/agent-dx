use super::*;
use afs_protocol::node_data::OwnerNegotiateHixlRequest;
use prost::Message;

// The Home and Writer have separate SDK counters and export pools. Exercise
// the real control RPC and transfer implementation, not a synthesized reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn buffered_write_uses_only_home_read_and_preserves_short_writes() {
    for mode in [DataMode::Auto, DataMode::Hixl] {
        check_buffered_write(mode).await;
    }
}

async fn check_buffered_write(mode: DataMode) {
    let mut policy = policy(mode);
    policy.receive_slots = 1;
    policy.min_write_bytes = 3;
    let source = Arc::new(MemorySource::new(content(), 3));
    let writer_engine = "127.0.0.1:7940";
    let writer_exports = Arc::new(MemoryExports::with_info(engine(writer_engine, 3, SLOT), 8));
    let home_exports = Arc::new(MemoryExports::new(SLOT, 8));
    let home_native = memory_reader(
        writer_exports.clone(),
        engine(HOME_ENGINE, 7, SLOT),
        writer_engine,
    );
    let writer_native = memory_reader(
        home_exports.clone(),
        engine(writer_engine, 3, SLOT),
        HOME_ENGINE,
    );
    let home = OwnerHixlService::from_parts(home_exports, source.clone())
        .with_reverse_native_for_test(Arc::new(MemoryRuntime(home_native.clone())))
        .with_reverse_policy(true, true);
    let handler = Arc::new(FileHandler {
        source: source.clone(),
        grpc_reads: AtomicUsize::new(0),
        grpc_writes: AtomicUsize::new(0),
        opens: AtomicUsize::new(0),
        disable_prefetch: AtomicBool::new(false),
        provide_open_prefetch: AtomicBool::new(false),
    });
    let home = Arc::new(home);
    let service =
        OwnerFilesService::new(handler.clone(), Arc::new(AllowPeer)).with_hixl(home.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(tower::layer::layer_fn(
                move |inner: tonic::service::Routes| {
                    let home = home.clone();
                    tower::service_fn(move |request: axum::http::Request<tonic::body::Body>| {
                        use tower::ServiceExt;
                        let home = home.clone();
                        let inner = inner.clone();
                        async move {
                            if !request.uri().path().ends_with("/NegotiateHixl") {
                                return inner.oneshot(request).await;
                            }
                            // Inject authenticated identity for this plaintext loopback only.
                            let frame = axum::body::to_bytes(
                                axum::body::Body::new(request.into_body()),
                                4096,
                            )
                            .await
                            .unwrap();
                            let hello = OwnerNegotiateHixlRequest::decode(&frame[5..]).unwrap();
                            Ok(match home.negotiate("node-b".to_owned(), hello).await {
                                Ok(reply) => push_pipeline::grpc_reply(reply.into_inner()),
                                Err(status) => status.into_http(),
                            })
                        }
                    })
                },
            ))
            .add_service(OwnerFilesServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let channel = Channel::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut writer = OwnerHixlReader::from_runtime(
        Arc::new(MemoryRuntime(writer_native.clone())),
        "node-b".to_owned(),
        policy,
        Duration::from_secs(5),
    )
    .unwrap();
    writer.reverse_exports = Some(writer_exports.clone());
    writer = writer.with_reverse_policy(true, true);
    let client = owner_files_client_from_channel_with_runtime_and_metrics(
        channel,
        tokio::runtime::Handle::current(),
        None,
    )
    .with_data_transport(mode, None, Duration::from_secs(5))
    .with_hixl(Arc::new(writer), "node-a".to_owned());
    let home_corruption = home_native.clone();
    let (client, file) = tokio::task::spawn_blocking(move || {
        let file = open(&client, libc::O_WRONLY);
        let offset = FILE_BYTES as u64;
        let oversized = client.write(&grant(), &file, offset, &vec![0x5a; SLOT + 1]);
        if mode == DataMode::Auto {
            assert_eq!(oversized.unwrap(), 3, "one unsplit gRPC write");
            assert_eq!(client.write(&grant(), &file, offset, b"x").unwrap(), 1);
        } else {
            assert_eq!(
                oversized.unwrap_err().code(),
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
            );
        }
        home_corruption.corrupt.store(true, Ordering::SeqCst);
        let failure = client.write(&grant(), &file, offset, b"bad").unwrap_err();
        assert_eq!(
            failure.code(),
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM,
        );
        home_corruption.corrupt.store(false, Ordering::SeqCst);
        (client, file)
    })
    .await
    .unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let resume = source.pause_next_write(entered.clone());
    let write = tokio::task::spawn_blocking(move || {
        assert_eq!(
            client
                .write(&grant(), &file, FILE_BYTES as u64, b"abcdef")
                .unwrap(),
            3
        );
        client.release(&grant(), file).unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert_eq!(home_native.batches.load(Ordering::SeqCst), 2);
    assert!(
        !write.is_finished(),
        "completed DMA is not a file write receipt"
    );
    resume.send(()).unwrap();
    write.await.unwrap();
    assert_eq!(home_native.batches.load(Ordering::SeqCst), 2);
    assert_eq!(home_native.writes.load(Ordering::SeqCst), 0);
    assert_eq!(writer_native.batches.load(Ordering::SeqCst), 0);
    assert_eq!(writer_native.writes.load(Ordering::SeqCst), 0);
    assert_eq!(
        handler.grpc_writes.load(Ordering::SeqCst),
        if mode == DataMode::Auto { 2 } else { 0 },
    );
    assert_eq!(writer_exports.active(), 0);
    assert_eq!(&source.data.lock().unwrap()[FILE_BYTES..], b"abc");
    server.abort();
}
