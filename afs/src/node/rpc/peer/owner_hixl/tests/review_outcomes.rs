use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_read_prepare_counts_once_then_bypasses_and_probes() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    f.lost_read_prepare_replies
        .store(3 * PREPARE_ATTEMPTS, Ordering::SeqCst);
    let replies = f.lost_read_prepare_replies.clone();
    let exports = f.exports.clone();
    let file = f
        .with_open(libc::O_RDONLY, move |client, file| {
            for left in (0..3).rev() {
                let error = read(&client, &file, 0, 1000).unwrap_err();
                assert_eq!(error.kind(), afs_error::ErrorKind::Unavailable);
                assert_eq!(replies.load(Ordering::SeqCst), left * PREPARE_ATTEMPTS);
                assert_eq!(exports.active(), 0);
            }
            assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
            file
        })
        .await;
    let pool = f.reader.home_pool("node-a").unwrap();
    assert!(pool.health().paused(Scope::Read));
    assert!(!pool.health().paused(Scope::Write));
    assert_eq!(f.native_read_batches(), 0);
    assert_eq!(f.grpc_reads(), 1);
    tokio::time::timeout(Duration::from_secs(12), async {
        while pool.health().paused(Scope::Read) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(f.native_read_batches(), 2);
    f.with_client(move |client| {
        assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
    })
    .await;
    assert_eq!(f.native_read_batches(), 3);
    assert_eq!(f.grpc_reads(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_dma_with_rejected_checksum_trips_only_writes() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    let native = f.native.clone();
    f.with_open(libc::O_RDWR, move |client, file| {
        for _ in 0..3 {
            native.corrupt_next_write.store(true, Ordering::SeqCst);
            let error = client.write(&grant(), &file, 0, b"bad").unwrap_err();
            assert_eq!(
                error.code(),
                afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM
            );
        }
        assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
        assert_eq!(client.write(&grant(), &file, 0, b"ok").unwrap(), 2);
    })
    .await;
    assert_eq!(f.native_writes(), 3);
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 1);
    assert_eq!(f.native_read_batches(), 1);
    assert_eq!(f.grpc_reads(), 0);
    let mut expected = content();
    expected[..2].copy_from_slice(b"ok");
    assert_eq!(*f.source.data.lock().unwrap(), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_write_prepare_counts_once_and_never_replays_the_failed_write() {
    let mut f = fixture(policy(DataMode::Hixl), true).await;
    // Only discard the reply, after the real Home has admitted the ticket.
    let service =
        OwnerFilesService::new(f.handler.clone(), Arc::new(AllowPeer)).with_hixl(f.home.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let attempts = f.write_prepares.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(tower::layer::layer_fn(
                move |inner: tonic::service::Routes| {
                    let attempts = attempts.clone();
                    tower::service_fn(move |request: axum::http::Request<tonic::body::Body>| {
                        use tower::ServiceExt;
                        let lose = request.uri().path().ends_with("/PrepareWriteHixl");
                        let inner = inner.clone();
                        let attempts = attempts.clone();
                        async move {
                            let reply = inner.oneshot(request).await?;
                            if lose {
                                attempts.fetch_add(1, Ordering::SeqCst);
                                let loss = tonic::Status::unavailable("lost PrepareWrite");
                                return Ok::<_, std::convert::Infallible>(loss.into_http());
                            }
                            Ok(reply)
                        }
                    })
                },
            ))
            .add_service(OwnerFilesServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    f.client = Arc::new(
        owner_files_client_from_channel_with_runtime_and_metrics(
            channel,
            tokio::runtime::Handle::current(),
            None,
        )
        .with_data_transport(DataMode::Hixl, None, Duration::from_secs(5))
        .with_hixl(f.reader.clone(), "node-a".to_owned()),
    );
    f.with_open(libc::O_WRONLY, |client, file| {
        for _ in 0..3 {
            let error = client.write(&grant(), &file, 0, b"bad").unwrap_err();
            assert_eq!(
                error.code(),
                afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_UNAVAILABLE
            );
        }
        assert_eq!(client.write(&grant(), &file, 0, b"ok").unwrap(), 2);
    })
    .await;
    assert_eq!(
        f.write_prepares.load(Ordering::SeqCst),
        3 * PREPARE_ATTEMPTS
    );
    assert_eq!(f.native_writes(), 0);
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 1);
    assert_eq!(f.exports.active(), 0);
    server.abort();
}

#[test]
fn prepare_ignores_cancellation_authorization_disk_and_pressure() {
    for error in [
        status_to_error(tonic::Status::cancelled("cancelled")),
        status_to_error(tonic::Status::permission_denied("denied")),
        afs_error::Error::coded(afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO, "disk"),
        afs_error::Error::coded(afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED, "busy"),
        afs_error::Error::coded(afs_error::NODE_OWNER_GRANT_UNAVAILABLE, "grant"),
    ] {
        assert!(!prepare_transport_failure(&error));
    }
}
