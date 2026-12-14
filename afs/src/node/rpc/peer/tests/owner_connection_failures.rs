//! Keep established sockets alive while refusing new connections to the same Home.
use super::*;
use std::net::{Shutdown, TcpStream};

#[derive(Default)]
struct Home {
    accepted: AtomicUsize,
    limit: AtomicUsize,
    primary: StdMutex<Option<TcpStream>>,
    reads: AtomicUsize,
    writes: StdMutex<Vec<u64>>,
    closed: StdMutex<Vec<u8>>,
    live: StdMutex<std::collections::HashSet<u8>>,
    denied: AtomicUsize,
}

impl OwnerFilesHandler for Home {
    fn read(&self, _: &str, req: OwnerReadRequest) -> afs_error::Result<OwnerReadReply> {
        self.reads.fetch_add(1, AtomicOrdering::Relaxed);
        if req.offset == 99 {
            return Err(afs_error::Error::coded(
                afs_error::NODE_OWNER_RIGHT_DENIED,
                "read denied",
            ));
        }
        Ok(OwnerReadReply {
            read: 3,
            data: b"abc".to_vec().into(),
            eof: true,
            data_checksum: Vec::new(),
        })
    }

    fn write(&self, _: &str, req: OwnerWriteRequest) -> afs_error::Result<OwnerWriteReply> {
        self.writes.lock().unwrap().push(req.offset);
        Ok(OwnerWriteReply {
            written: req.length,
        })
    }

    fn release(&self, _: &str, req: OwnerReleaseRequest) -> afs_error::Result<OwnerReleaseReply> {
        let id = req.handle.unwrap().opaque[0];
        if id == 98 {
            return Err(afs_error::Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "wrong session",
            ));
        }
        if id == 99 {
            self.denied.fetch_add(1, AtomicOrdering::Relaxed);
            return Err(afs_error::Error::coded(
                afs_error::NODE_OWNER_RIGHT_DENIED,
                "close denied",
            ));
        }
        assert!(self.live.lock().unwrap().remove(&id));
        self.closed.lock().unwrap().push(id);
        Ok(OwnerReleaseReply {})
    }

    fn release_dir(
        &self,
        _: &str,
        req: OwnerReleaseDirRequest,
    ) -> afs_error::Result<OwnerReleaseDirReply> {
        self.closed
            .lock()
            .unwrap()
            .push(req.handle.unwrap().opaque[0]);
        Ok(OwnerReleaseDirReply {})
    }
}

async fn fixture(limit: usize) -> (Arc<Home>, Arc<OwnerPeerClient>) {
    let home = Arc::new(Home {
        live: StdMutex::new((1..=10).collect()),
        ..Home::default()
    });
    home.limit.store(limit, AtomicOrdering::Relaxed);
    let sockets = home.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        futures_util::StreamExt::filter_map(TcpListenerStream::new(listener), move |socket| {
            let socket = socket.unwrap();
            let index = sockets.accepted.fetch_add(1, AtomicOrdering::Relaxed);
            let admitted = index < sockets.limit.load(AtomicOrdering::Relaxed);
            if index == 0 && admitted {
                let stream = socket.into_std().unwrap();
                *sockets.primary.lock().unwrap() = Some(stream.try_clone().unwrap());
                return std::future::ready(Some(tokio::net::TcpStream::from_std(stream)));
            }
            std::future::ready(admitted.then_some(Ok(socket)))
        });
    tokio::spawn(
        Server::builder()
            .add_service(make_owner_files_server_with_handler(
                home.clone(),
                Arc::new(AllowPeer),
            ))
            .serve_with_incoming(incoming),
    );
    let pool = owner_pool(1).with_owner_files_connections(5);
    let channels = pool
        .owner_files_channels("node-a", 1, &endpoint)
        .await
        .unwrap();
    let metrics =
        crate::node::rpc::OwnerRpcMetrics::register(&afs_metrics::Registry::new()).unwrap();
    let client = OwnerPeerClient::from_channels(
        channels,
        OwnerRuntime::Existing(tokio::runtime::Handle::current()),
        Some(metrics),
    );
    (home, Arc::new(client))
}

async fn drained(client: &OwnerPeerClient) {
    wait_until(Duration::from_secs(2), || {
        client.pending_releases.load(AtomicOrdering::Acquire) == 0
    })
    .await;
}

#[tokio::test]
async fn reads_recover_while_writes_stay_on_the_primary() {
    let (home, client) = fixture(1).await;
    let probe = home.clone();
    tokio::task::spawn_blocking(move || {
        let grant = test_grant();
        let file = test_remote_file(vec![1]);
        let (mut reads, mut writes) = (0, 0);
        for i in 1..=10 {
            if i == 2 || i == 7 {
                writes += usize::from(matches!(client.write(&grant, &file, i, b"xy"), Ok(2)));
            } else {
                reads += usize::from(
                    client
                        .read_reply(&grant, &file, i, 3)
                        .is_ok_and(|data| data.as_ref() == b"abc"),
                );
            }
        }
        let received = probe.writes.lock().unwrap().clone();
        eprintln!(
            "5/1 read={reads}/8 write={writes}/2 Home offsets={received:?} TCP attempts={}",
            probe.accepted.load(AtomicOrdering::Relaxed)
        );
        assert_eq!((reads, writes), (8, 2));
        assert_eq!(received, [2, 7]);
        assert_eq!(probe.reads.load(AtomicOrdering::Relaxed), 8);
        assert_eq!(client.channels.round_robin_position(), 8);
        let before = probe.accepted.load(AtomicOrdering::Relaxed);
        assert!(before > 1);
        probe.limit.store(usize::MAX, AtomicOrdering::Relaxed);
        let start = Instant::now();
        while client.channels.ready_reads() < 5 {
            assert!(
                start.elapsed() < Duration::from_secs(3),
                "read channels did not recover"
            );
            std::thread::sleep(Duration::from_millis(10));
            assert_eq!(
                client.read_reply(&grant, &file, 0, 3).unwrap().as_ref(),
                b"abc"
            );
        }
        assert!(probe.accepted.load(AtomicOrdering::Relaxed) >= before + 4);
        eprintln!("recovered {} read routes", client.channels.ready_reads());
        let before = probe.reads.load(AtomicOrdering::Relaxed);
        assert_eq!(
            client.read_reply(&grant, &file, 99, 3).unwrap_err().code(),
            afs_error::NODE_OWNER_RIGHT_DENIED
        );
        assert_eq!(probe.reads.load(AtomicOrdering::Relaxed), before + 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn all_releases_reach_home_when_one_connection_is_unavailable() {
    let (home, client) = fixture(4).await;
    for id in 1..=10 {
        client
            .release(&test_grant(), test_remote_file(vec![id]))
            .unwrap();
        drained(&client).await;
    }
    let received = home.closed.lock().unwrap().clone();
    assert!(home.live.lock().unwrap().is_empty());
    eprintln!("5/4 closed={received:?} remaining=0");
    assert_eq!(received, (1..=10).collect::<Vec<_>>());
}

#[tokio::test]
async fn file_and_directory_release_survive_primary_disconnect() {
    for directory in [false, true] {
        let (home, client) = fixture(5).await;
        let warm = client.clone();
        tokio::task::spawn_blocking(move || {
            for _ in 0..5 {
                assert_eq!(
                    warm.read_reply(&test_grant(), &test_remote_file(vec![1]), 0, 3)
                        .unwrap()
                        .as_ref(),
                    b"abc"
                );
            }
        })
        .await
        .unwrap();
        assert_eq!(home.accepted.load(AtomicOrdering::Relaxed), 5);
        home.primary
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .shutdown(Shutdown::Both)
            .unwrap();
        if directory {
            client
                .pending_releases
                .store(MAX_PENDING_RELEASES, AtomicOrdering::Release);
            let inline = client.clone();
            tokio::task::spawn_blocking(move || {
                inline.releasedir(&test_grant(), test_remote_directory(vec![9]))
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                client.pending_releases.load(AtomicOrdering::Acquire),
                MAX_PENDING_RELEASES
            );
        } else {
            client
                .release(&test_grant(), test_remote_file(vec![9]))
                .unwrap();
            drained(&client).await;
        }
        assert_eq!(*home.closed.lock().unwrap(), [9]);
    }
}

#[tokio::test]
async fn failed_background_and_inline_releases_record_one_failure_each() {
    let (home, client) = fixture(0).await;
    client
        .release(&test_grant(), test_remote_file(vec![1]))
        .unwrap();
    drained(&client).await;
    let attempts = home.accepted.load(AtomicOrdering::Relaxed);
    let failures = &client.metrics.as_ref().unwrap().release_failures_total;
    assert_eq!(failures.with_label_values(&["release"]).get(), 1);
    assert!((1..=RELEASE_MAX_ATTEMPTS).contains(&attempts));
    assert!(home.closed.lock().unwrap().is_empty());
    client
        .pending_releases
        .store(MAX_PENDING_RELEASES, AtomicOrdering::Release);
    let inline = client.clone();
    let result = tokio::task::spawn_blocking(move || {
        inline.releasedir(&test_grant(), test_remote_directory(vec![2]))
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert_eq!(failures.with_label_values(&["release_dir"]).get(), 1);
    eprintln!(
        "outage background TCP attempts={attempts} pending=0 final failures release=1 release_dir=1"
    );
    assert_eq!(
        client.pending_releases.load(AtomicOrdering::Acquire),
        MAX_PENDING_RELEASES
    );
    assert!(home.closed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn release_does_not_retry_denied_or_stale_handles() {
    for status in [
        tonic::Status::cancelled("cancelled"),
        tonic::Status::unknown("unknown"),
    ] {
        assert!(!is_connection_failure(&status));
    }
    let (home, client) = fixture(5).await;
    client
        .pending_releases
        .store(MAX_PENDING_RELEASES, AtomicOrdering::Release);
    tokio::task::spawn_blocking(move || {
        for (id, code) in [
            (99, afs_error::NODE_OWNER_RIGHT_DENIED),
            (98, afs_error::NODE_OWNER_STALE_HANDLE),
        ] {
            let error = client
                .release(&test_grant(), test_remote_file(vec![id]))
                .unwrap_err();
            assert_eq!(error.code(), code);
        }
    })
    .await
    .unwrap();
    assert_eq!(home.denied.load(AtomicOrdering::Relaxed), 1);
    assert!(home.closed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn release_budget_includes_waiting_for_a_reply() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let pool = owner_pool(1);
    let channels = pool
        .owner_files_channels("node-a", 1, &endpoint)
        .await
        .unwrap();
    let metrics =
        crate::node::rpc::OwnerRpcMetrics::register(&afs_metrics::Registry::new()).unwrap();
    let client = OwnerPeerClient::from_channels(
        channels,
        OwnerRuntime::Existing(tokio::runtime::Handle::current()),
        Some(metrics.clone()),
    )
    .with_data_transport(DataMode::Grpc, None, Duration::from_millis(100));
    // Accept TCP but never complete the HTTP/2 handshake.
    client
        .release(&test_grant(), test_remote_file(vec![1]))
        .unwrap();
    let _socket = tokio::time::timeout(Duration::from_secs(1), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drained(&client).await;
    assert_eq!(
        metrics
            .release_failures_total
            .with_label_values(&["release"])
            .get(),
        1
    );
}
