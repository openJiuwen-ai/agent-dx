use super::*;

#[cfg(feature = "dfs")]
struct CountingMetaLog {
    inner: Arc<dyn crate::meta::store::MetaLog>,
    commits: AtomicU64,
}

#[cfg(feature = "dfs")]
impl CountingMetaLog {
    fn new(inner: Arc<dyn crate::meta::store::MetaLog>) -> Self {
        Self {
            inner,
            commits: AtomicU64::new(0),
        }
    }

    fn commit_count(&self) -> u64 {
        self.commits.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "dfs")]
impl crate::meta::store::MetaLog for CountingMetaLog {
    fn health(&self) -> crate::meta::store::MetaFuture<'_, ()> {
        self.inner.health()
    }
    fn persistence(&self) -> crate::meta::store::BackendPersistence {
        self.inner.persistence()
    }
    fn limits(&self) -> crate::meta::store::journal::AppendLimits {
        self.inner.limits()
    }
    fn checkpoint_limits(&self) -> crate::meta::store::journal::CheckpointLimits {
        self.inner.checkpoint_limits()
    }
    /// This wrapper does not forward checkpoints, so Store schedules none.
    fn supports_checkpoint(&self) -> bool {
        false
    }
    fn status(&self) -> crate::meta::store::MetaFuture<'_, crate::meta::store::journal::LogStatus> {
        self.inner.status()
    }
    fn can_append(
        &self,
        expected: crate::meta::store::journal::LogCursor,
        bytes: usize,
    ) -> crate::meta::store::MetaFuture<'_, bool> {
        self.inner.can_append(expected, bytes)
    }
    fn install_checkpoint(
        &self,
        _: crate::meta::store::journal::LogTip,
        _: Vec<u8>,
    ) -> crate::meta::store::MetaFuture<'_, ()> {
        Box::pin(async {
            Err(afs_error::Error::coded(
                afs_error::IO_UNAVAILABLE,
                "test wrapper does not install checkpoints",
            ))
        })
    }
    fn recover(
        &self,
    ) -> crate::meta::store::MetaFuture<'_, crate::meta::store::journal::RecoveredLog> {
        self.inner.recover()
    }
    fn append_and_sync(
        &self,
        expected: crate::meta::store::journal::LogCursor,
        records: Vec<crate::meta::store::log::Record>,
    ) -> crate::meta::store::MetaFuture<'_, crate::meta::store::journal::LogTip> {
        Box::pin(async move {
            let tip = self.inner.append_and_sync(expected, records).await?;
            self.commits.fetch_add(1, Ordering::SeqCst);
            Ok(tip)
        })
    }
}

#[cfg(feature = "dfs")]
#[derive(Clone)]
struct HoldCommitRepliesLayer {
    gate: Arc<HoldCommitRepliesGate>,
}

#[cfg(feature = "dfs")]
struct HoldCommitRepliesGate {
    first_delay: Duration,
    hits: AtomicUsize,
    first_done: AtomicBool,
    first_done_notify: tokio::sync::Notify,
    second_reached: AtomicBool,
    second_reached_notify: tokio::sync::Notify,
    release_second: AtomicBool,
    release_second_notify: tokio::sync::Notify,
}

#[cfg(feature = "dfs")]
impl HoldCommitRepliesLayer {
    fn new(first_delay: Duration) -> Self {
        Self {
            gate: Arc::new(HoldCommitRepliesGate {
                first_delay,
                hits: AtomicUsize::new(0),
                first_done: AtomicBool::new(false),
                first_done_notify: tokio::sync::Notify::new(),
                second_reached: AtomicBool::new(false),
                second_reached_notify: tokio::sync::Notify::new(),
                release_second: AtomicBool::new(false),
                release_second_notify: tokio::sync::Notify::new(),
            }),
        }
    }

    async fn wait_first_committed(&self, timeout: Duration) {
        let notified = self.gate.first_done_notify.notified();
        if self.gate.first_done.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::timeout(timeout, notified)
            .await
            .expect("first CommitFileVersion did not reach post-handler delay");
    }

    async fn wait_second_reached(&self, timeout: Duration) {
        let notified = self.gate.second_reached_notify.notified();
        if self.gate.second_reached.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::timeout(timeout, notified)
            .await
            .expect("second CommitFileVersion replay did not reach explicit response gate");
    }

    fn release_second(&self) {
        self.gate.release_second.store(true, Ordering::SeqCst);
        self.gate.release_second_notify.notify_waiters();
    }
}

#[cfg(feature = "dfs")]
impl<S> tower::Layer<S> for HoldCommitRepliesLayer {
    type Service = HoldCommitRepliesService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        HoldCommitRepliesService {
            inner,
            gate: self.gate.clone(),
        }
    }
}

#[cfg(feature = "dfs")]
#[derive(Clone)]
struct HoldCommitRepliesService<S> {
    inner: S,
    gate: Arc<HoldCommitRepliesGate>,
}

#[cfg(feature = "dfs")]
impl<S, B> tower::Service<tonic::codegen::http::Request<B>> for HoldCommitRepliesService<S>
where
    S: tower::Service<tonic::codegen::http::Request<B>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Response: Send + 'static,
    S::Error: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>>
                + Send,
        >,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let path = request.uri().path().to_owned();
        let future = self.inner.call(request);
        let gate = self.gate.clone();
        Box::pin(async move {
            let response = future.await?;
            if path == "/afs.meta.v1.DfsMeta/CommitFileVersion" {
                match gate.hits.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        gate.first_done.store(true, Ordering::SeqCst);
                        gate.first_done_notify.notify_waiters();
                        tokio::time::sleep(gate.first_delay).await;
                    }
                    1 => {
                        gate.second_reached.store(true, Ordering::SeqCst);
                        gate.second_reached_notify.notify_waiters();
                        while !gate.release_second.load(Ordering::SeqCst) {
                            let notified = gate.release_second_notify.notified();
                            if gate.release_second.load(Ordering::SeqCst) {
                                break;
                            }
                            notified.await;
                        }
                    }
                    _ => {}
                }
            }
            Ok(response)
        })
    }
}

#[cfg(feature = "dfs")]
struct CapturingDfsMeta {
    inner: Arc<crate::node::rpc::meta::GrpcDfsMeta>,
    commits: Mutex<Vec<CommitFileVersion>>,
    next_commit_rejection: Mutex<Option<Error>>,
}

#[cfg(feature = "dfs")]
impl CapturingDfsMeta {
    fn new(inner: crate::node::rpc::meta::GrpcDfsMeta) -> Self {
        Self {
            inner: Arc::new(inner),
            commits: Mutex::new(Vec::new()),
            next_commit_rejection: Mutex::new(None),
        }
    }

    fn commits(&self) -> Vec<CommitFileVersion> {
        self.commits.lock().unwrap().clone()
    }
}

#[cfg(feature = "dfs")]
impl DfsMeta for CapturingDfsMeta {
    fn lookup(&self, parent: &InodeId, name: &[u8]) -> Result<Option<InodeRecord>> {
        DfsMeta::lookup(self.inner.as_ref(), parent, name)
    }

    fn create(
        &self,
        operation_id: &OperationId,
        parent: &InodeId,
        name: &[u8],
        attributes: InodeAttributes,
        first_generation: Option<&OperationId>,
        caller: CallerContext,
    ) -> Result<(InodeRecord, WriteLease)> {
        DfsMeta::create(
            self.inner.as_ref(),
            operation_id,
            parent,
            name,
            attributes,
            first_generation,
            caller,
        )
    }

    fn get_inode(&self, inode_id: &InodeId) -> Result<InodeRecord> {
        DfsMeta::get_inode(self.inner.as_ref(), inode_id)
    }

    fn get_file_version(&self, version_id: &FileVersionId) -> Result<(FileVersion, LayoutRoot)> {
        DfsMeta::get_file_version(self.inner.as_ref(), version_id)
    }

    fn open_write(&self, inode_id: &InodeId) -> Result<(InodeRecord, WriteLease)> {
        DfsMeta::open_write(self.inner.as_ref(), inode_id)
    }

    fn resolve_lock_authority(&self, inode_id: &InodeId) -> Result<(InodeRecord, WriteLease)> {
        DfsMeta::resolve_lock_authority(self.inner.as_ref(), inode_id)
    }

    fn resolve_write_authority(&self, inode_id: &InodeId) -> Result<(InodeRecord, WriteLease)> {
        DfsMeta::resolve_write_authority(self.inner.as_ref(), inode_id)
    }

    fn renew_write_lease(&self, lease: WriteLease) -> Result<WriteLease> {
        DfsMeta::renew_write_lease(self.inner.as_ref(), lease)
    }

    fn release_write_leases(&self, operation: &OperationId, leases: &[WriteLease]) -> Result<u64> {
        DfsMeta::release_write_leases(self.inner.as_ref(), operation, leases)
    }

    fn sync_inode_metadata(&self, sync: SyncInodeMetadata) -> Result<InodeRecord> {
        DfsMeta::sync_inode_metadata(self.inner.as_ref(), sync)
    }

    fn commit_file_version(&self, commit: CommitFileVersion) -> Result<InodeRecord> {
        self.commits.lock().unwrap().push(commit.clone());
        if let Some(error) = self.next_commit_rejection.lock().unwrap().take() {
            return Err(error);
        }
        DfsMeta::commit_file_version(self.inner.as_ref(), commit)
    }

    fn lookup_node_location(&self, node_id: &str) -> Result<Option<DfsNodeLocation>> {
        DfsMeta::lookup_node_location(self.inner.as_ref(), node_id)
    }

    fn current_node_session(&self, node_id: &str) -> Result<Option<String>> {
        DfsMeta::current_node_session(self.inner.as_ref(), node_id)
    }

    fn mkdir(
        &self,
        operation_id: &OperationId,
        parent: &InodeId,
        name: &[u8],
        attributes: InodeAttributes,
        caller: CallerContext,
    ) -> Result<InodeRecord> {
        DfsMeta::mkdir(
            self.inner.as_ref(),
            operation_id,
            parent,
            name,
            attributes,
            caller,
        )
    }

    fn read_dir_page(&self, parent: &InodeId, after: &[u8], limit: u32) -> Result<DirPage> {
        DfsMeta::read_dir_page(self.inner.as_ref(), parent, after, limit)
    }

    fn link(
        &self,
        operation_id: &OperationId,
        inode_id: &InodeId,
        expected_inode_revision: u64,
        parent: &InodeId,
        name: &[u8],
        caller: CallerContext,
    ) -> Result<InodeRecord> {
        DfsMeta::link(
            self.inner.as_ref(),
            operation_id,
            inode_id,
            expected_inode_revision,
            parent,
            name,
            caller,
        )
    }

    fn symlink(&self, request: SymlinkRequest) -> Result<InodeRecord> {
        DfsMeta::symlink(self.inner.as_ref(), request)
    }

    fn mknod(&self, request: MknodRequest) -> Result<InodeRecord> {
        DfsMeta::mknod(self.inner.as_ref(), request)
    }

    fn read_link(&self, request: ReadLinkRequest) -> Result<Vec<u8>> {
        DfsMeta::read_link(self.inner.as_ref(), request)
    }

    fn set_inode_attributes(&self, request: SetInodeAttrRequest) -> Result<InodeRecord> {
        DfsMeta::set_inode_attributes(self.inner.as_ref(), request)
    }

    fn get_xattr(&self, request: GetXattrRequest) -> Result<Vec<u8>> {
        DfsMeta::get_xattr(self.inner.as_ref(), request)
    }

    fn list_xattr(&self, request: ListXattrRequest) -> Result<Vec<Vec<u8>>> {
        DfsMeta::list_xattr(self.inner.as_ref(), request)
    }

    fn set_xattr(&self, request: SetXattrRequest) -> Result<InodeRecord> {
        DfsMeta::set_xattr(self.inner.as_ref(), request)
    }

    fn remove_xattr(&self, request: RemoveXattrRequest) -> Result<InodeRecord> {
        DfsMeta::remove_xattr(self.inner.as_ref(), request)
    }

    fn unlink(
        &self,
        operation_id: &OperationId,
        parent: &InodeId,
        name: &[u8],
        caller: CallerContext,
    ) -> Result<InodeRecord> {
        DfsMeta::unlink(self.inner.as_ref(), operation_id, parent, name, caller)
    }

    fn rmdir(
        &self,
        operation_id: &OperationId,
        parent: &InodeId,
        name: &[u8],
        caller: CallerContext,
    ) -> Result<InodeRecord> {
        DfsMeta::rmdir(self.inner.as_ref(), operation_id, parent, name, caller)
    }

    fn rename(
        &self,
        operation_id: &OperationId,
        old_parent: &InodeId,
        old_name: &[u8],
        new_parent: &InodeId,
        new_name: &[u8],
        mode: RenameMode,
        caller: CallerContext,
    ) -> Result<RenameOutcome> {
        DfsMeta::rename(
            self.inner.as_ref(),
            operation_id,
            old_parent,
            old_name,
            new_parent,
            new_name,
            mode,
            caller,
        )
    }
}

#[cfg(feature = "dfs")]
async fn grpc_dfs_test_fs(
    node_id: &str,
    session_id: &str,
    meta_endpoint: &str,
    local: Arc<LocalChunkStore>,
    timeout: Duration,
) -> (
    Arc<CapturingDfsMeta>,
    Arc<CountingChunkStore>,
    DistributedFs,
) {
    let meta = Arc::new(CapturingDfsMeta::new(
        crate::node::rpc::meta::GrpcDfsMeta::new(
            meta_endpoint,
            node_id.to_owned(),
            session_id.to_owned(),
            NamespaceId::new("default"),
            timeout,
            afs_transport::TlsConfig::Disabled,
        )
        .unwrap(),
    ));
    let peers = Arc::new(
        crate::node::rpc::peer::PeerConnectionPool::new(
            afs_transport::GrpcConfig::default(),
            afs_transport::TlsConfig::Disabled,
            4,
        )
        .unwrap(),
    );
    let data_plane =
        Arc::new(crate::node::rpc::peer::GrpcReplicaDataPlane::new(peers, timeout).unwrap());
    // Use the product R1 path and Meta placement authority. The test-only
    // LocalChunkStore trait adapter fabricates a group for mock Meta tests.
    let chunks = Arc::new(CountingChunkStore::new(Arc::new(
        crate::node::replication::DfsChunkSink::new_with_epoch(
            node_id.to_owned(),
            1,
            local.clone(),
            meta.inner.clone(),
            data_plane,
        ),
    )));
    let read_engine = Arc::new(crate::node::read::engine::DfsReadEngine::new(
        NamespaceId::new("default"),
        node_id.to_owned(),
        local,
        Arc::new(crate::node::read::engine::UnimplementedReadSourceProvider),
        Arc::new(crate::node::read::engine::UnimplementedChunkTransfer),
        crate::node::read::engine::DfsReadConfig::default(),
    ));
    (
        meta.clone(),
        chunks.clone(),
        test_dfs_new(
            NamespaceId::new("default"),
            node_id,
            session_id,
            meta,
            chunks,
            read_engine,
        ),
    )
}

#[cfg(feature = "dfs")]
async fn real_grpc_meta_fixture() -> (
    tempfile::TempDir,
    String,
    HoldCommitRepliesLayer,
    tokio::task::JoinHandle<()>,
    Arc<dyn crate::meta::store::MetaStore>,
    Arc<LocalChunkStore>,
    Arc<CountingMetaLog>,
) {
    use crate::meta::{
        Meta,
        store::{MetaRead, NodeSessionLease, RequestKey, Store, journal::MemoryLog},
    };
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    let temp = tempfile::tempdir().unwrap();
    let local_a = Arc::new(LocalChunkStore::open(temp.path().join("node-a"), "node-a").unwrap());
    let backend = Arc::new(CountingMetaLog::new(Arc::new(
        MemoryLog::new(Default::default()).unwrap(),
    )));
    let store: Arc<dyn crate::meta::store::MetaStore> =
        Arc::new(Store::open_log(backend.clone()).await.unwrap());
    store
        .register_node_session(
            RequestKey::new("node-a", "register-node-a"),
            NodeSessionLease {
                node_id: "node-a".into(),
                session_id: "session-a".into(),
                grpc_addr: "http://127.0.0.1:1".into(),
                data_addr: "http://127.0.0.1:1".into(),
                rest_addr: "http://127.0.0.1:1".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: vec![local_a.device_descriptor().unwrap()],
                lease_ttl: Duration::from_secs(30),
            },
        )
        .await
        .unwrap();
    let meta = Meta::with_store(
        "meta-unknown-file-ack".into(),
        crate::runtime::Observability::new().unwrap(),
        store.clone(),
    );
    meta.dfs
        .as_ref()
        .unwrap()
        .initialize_replication_config()
        .await
        .unwrap();
    // These tests create as an ordinary user directly under the namespace
    // root, which is root-owned 0755: open it as an administrator would. Meta
    // creates the root on the first namespace mutation, hence the probe.
    let dfs = meta.dfs.as_ref().unwrap();
    dfs.mkdir(crate::dfs::MkdirRequest {
        caller_id: "node-a".into(),
        operation_id: crate::dfs::OperationId::new("fixture-root-probe"),
        namespace_id: crate::dfs::NamespaceId::new("default"),
        parent_inode_id: crate::dfs::InodeId::new("1"),
        name: b".fixture-root-probe".to_vec(),
        attributes: crate::dfs::InodeAttributes {
            mode: 0o700,
            uid: 0,
            gid: 0,
            nlink: 2,
            atime_unix_ms: 1,
            mtime_unix_ms: 1,
            ctime_unix_ms: 1,
        },
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
    })
    .await
    .unwrap();
    dfs.rmdir(crate::dfs::RmdirRequest {
        caller_id: "node-a".into(),
        operation_id: crate::dfs::OperationId::new("fixture-root-probe-remove"),
        namespace_id: crate::dfs::NamespaceId::new("default"),
        parent_inode_id: crate::dfs::InodeId::new("1"),
        name: b".fixture-root-probe".to_vec(),
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
    })
    .await
    .unwrap();
    dfs.set_inode_attributes(crate::dfs::SetInodeAttrRequest {
        caller_id: "node-a".into(),
        operation_id: crate::dfs::OperationId::new("fixture-open-root"),
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
        inode_id: crate::dfs::InodeId::new("1"),
        expected_inode_revision: None,
        update: crate::dfs::InodeAttrUpdate {
            mode: Some(0o1777),
            ..Default::default()
        },
    })
    .await
    .unwrap();
    assert!(
        store
            .read(MetaRead::DfsReplicationConfig)
            .await
            .unwrap()
            .entity
            .is_some()
    );
    let meta = Arc::new(meta);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta_endpoint = format!("http://{}", listener.local_addr().unwrap());
    let gate = HoldCommitRepliesLayer::new(Duration::from_secs(3));
    let server_gate = gate.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .layer(server_gate)
            .add_service(afs_protocol::meta::dfs_meta_server::DfsMetaServer::new(
                crate::meta::rpc::DfsMetaRpc(meta),
            ))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (temp, meta_endpoint, gate, server, store, local_a, backend)
}

#[cfg(feature = "dfs")]
async fn pr93_resize_prepare_retry(new_length: usize) {
    use crate::meta::store::{MetaEntity, MetaRead};
    let (_temp, endpoint, gate, server, store, local, _backend) = real_grpc_meta_fixture().await;
    // This case injects a preparation failure, not a lost commit reply.
    gate.gate.hits.store(2, Ordering::SeqCst);
    let (meta, chunks, raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let references = crate::node::gc::GcReferences::new(meta.inner.clone());
    let fs = Arc::new(raw.with_gc_references(Some(references.clone())));
    let file = {
        let fs = fs.clone();
        run_blocking(move || {
            let file = fs
                .create(
                    &context(),
                    fs.root_inode(),
                    OsStr::new("pr93-resize"),
                    0o640,
                    libc::O_RDWR,
                )
                .unwrap();
            fs.write(&context(), file.handle, 0, &vec![11; 65549])
                .unwrap();
            fs.fsync(&context(), file.handle, SyncMode::Full).unwrap();
            file
        })
        .await
    };
    let handle = file.handle;
    let inode = file.entry.inode;
    let inode_id = fs.inode_id(inode).unwrap();
    let before = meta.commits();
    assert_eq!(before.len(), 1);
    assert!(
        before[0]
            .chunk_receipts
            .iter()
            .all(|receipt| receipt.chunk.is_segment_crc32c())
    );
    {
        let fs = fs.clone();
        let chunks = chunks.clone();
        run_blocking(move || {
            fs.setattr(
                &context(),
                inode,
                Some(handle),
                &AttributeChange {
                    size: Some(new_length as u64),
                    ..AttributeChange::default()
                },
            )
            .unwrap();
            chunks.fail_empty_prepare.store(true, Ordering::SeqCst);
            let error = fs.fsync(&context(), handle, SyncMode::Full).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("injected PR93 preparation failure")
            );
            assert!(!chunks.fail_empty_prepare.load(Ordering::SeqCst));
        })
        .await;
    }
    assert_eq!(
        meta.commits().len(),
        1,
        "failed preparation must not publish"
    );
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let active: Vec<_> = entities
        .into_iter()
        .filter_map(|entity| match entity {
            MetaEntity::DfsReference(reference)
                if reference.inode_id.as_ref() == Some(&inode_id)
                    && reference.publication
                    && reference.retired_at_unix_ms.is_none()
                    && reference.reference_id.starts_with("write:") =>
            {
                Some(reference)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        active.len(),
        1,
        "real Meta must have admitted one pending generation"
    );
    let admitted = active[0].clone();
    assert!(
        admitted.chunks.is_empty(),
        "per-chunk registration stays absent"
    );
    assert_eq!(
        store
            .read(MetaRead::DfsInode(inode_id.clone()))
            .await
            .unwrap()
            .entity
            .and_then(|entity| match entity {
                MetaEntity::DfsInode(inode) => inode.head_version,
                _ => None,
            }),
        Some(before[0].file_version.id.clone())
    );
    {
        let fs = fs.clone();
        run_blocking(move || fs.fsync(&context(), handle, SyncMode::Full))
            .await
            .unwrap();
    }
    let commits = meta.commits();
    assert_eq!(commits.len(), 2);
    let committed = &commits[1];
    assert_eq!(
        admitted.reference_id,
        format!(
            "write:{}",
            ChunkObject::generation_id(&committed.operation_id)
        ),
        "retry must use the identity admitted before the preparation failure"
    );
    assert_eq!(
        committed.gc_fence,
        Some(crate::dfs::GcFence::WriteGeneration)
    );
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let references_after: Vec<_> = entities
        .into_iter()
        .filter_map(|entity| match entity {
            MetaEntity::DfsReference(reference)
                if reference.inode_id.as_ref() == Some(&inode_id)
                    && reference.reference_id.starts_with("write:") =>
            {
                Some(reference)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        references_after.len(),
        2,
        "retry must not obtain a replacement generation"
    );
    assert!(
        references_after
            .iter()
            .any(|reference| reference.reference_id == admitted.reference_id
                && reference.retired_at_unix_ms.is_some())
    );
    let version = store
        .read(MetaRead::DfsFileVersion(committed.file_version.id.clone()))
        .await
        .unwrap();
    assert!(
        matches!(version.entity, Some(MetaEntity::DfsFileVersion(version)) if version.length == new_length as u64)
    );
    {
        let fs = fs.clone();
        run_blocking(move || {
            let mut got = vec![0; 80000];
            assert_eq!(
                fs.read(&context(), handle, 0, &mut got).unwrap(),
                new_length
            );
            let mut expected = vec![11; 65549];
            expected.resize(new_length, 0);
            assert_eq!(&got[..new_length], expected.as_slice());
            fs.release(&context(), handle).unwrap();
            references.flush().unwrap();
        })
        .await;
    }
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pr93_fix_truncate_prepare_retry_uses_real_meta_generation() {
    pr93_resize_prepare_retry(32775).await;
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pr93_fix_extend_prepare_retry_uses_real_meta_generation() {
    pr93_resize_prepare_retry(70001).await;
}

#[cfg(feature = "dfs")]
struct ReleaseCommitGateOnDrop(HoldCommitRepliesLayer);

#[cfg(feature = "dfs")]
impl Drop for ReleaseCommitGateOnDrop {
    fn drop(&mut self) {
        self.0.release_second();
    }
}

#[cfg(feature = "dfs")]
#[derive(Clone, Debug, Eq, PartialEq)]
struct InodeMutationSnapshot {
    logical_length: u64,
    dirty: bool,
    dirty_extent_count: usize,
    visible_write_seq: u64,
    durable_write_seq: u64,
    committed_write_seq: u64,
    pending_operation_id: OperationId,
    pending_version_id: FileVersionId,
    pending_layout_id: LayoutRootId,
}

/// A create that reaches Meta for a name another create already took (the
/// kernel's lookup lost the race, or the caller is not behind the kernel) must
/// surface as `EEXIST`: `open(O_CREAT | O_EXCL)` callers treat `EBUSY` as a
/// failure rather than "someone else holds the lock file".
#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_create_over_an_existing_name_is_eexist() {
    let (_temp, endpoint, _gate, server, _store, local, _backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs_raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs_raw);
    let create = |fs: Arc<DistributedFs>| {
        run_blocking(move || {
            fs.create(
                &context(),
                fs.root_inode(),
                OsStr::new("grpc-create-exclusive.lock"),
                0o640,
                libc::O_CREAT | libc::O_EXCL | libc::O_WRONLY,
            )
        })
    };
    let created = create(fs.clone()).await.unwrap();
    let error = match create(fs.clone()).await {
        Ok(_) => panic!("a second create of the same name must fail"),
        Err(error) => error,
    };
    assert_eq!(error.code(), afs_error::IO_ALREADY_EXISTS, "{error}");
    assert_eq!(crate::error::errno(&error), libc::EEXIST);
    {
        let fs = fs.clone();
        run_blocking(move || fs.release(&context(), created.handle))
            .await
            .unwrap();
    }
    server.abort();
}

#[cfg(feature = "dfs")]
fn pending_file_commit_snapshot(
    fs: &DistributedFs,
    inode_id: &InodeId,
) -> (PendingFileCommit, InodeMutationSnapshot) {
    let cell = fs.write_state(inode_id).unwrap().unwrap();
    let state = cell.lock().unwrap();
    let pending = match state.in_flight.as_ref().unwrap() {
        InFlightCommit::File(pending) => pending.as_ref().clone(),
        _ => panic!("expected pending file commit"),
    };
    let snapshot = InodeMutationSnapshot {
        logical_length: state.logical_length,
        dirty: state.dirty,
        dirty_extent_count: state.dirty_extents.iter_extents().count(),
        visible_write_seq: state.visible_write_seq,
        durable_write_seq: state.durable_write_seq,
        committed_write_seq: state.committed_write_seq,
        pending_operation_id: pending.batch.commit.operation_id.clone(),
        pending_version_id: pending.batch.commit.file_version.id.clone(),
        pending_layout_id: pending.batch.commit.layout_root.id.clone(),
    };
    (pending, snapshot)
}

#[cfg(feature = "dfs")]
fn read_exact_from(fs: &DistributedFs, handle: FileHandle, offset: u64, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    let read = fs.read(&context(), handle, offset, &mut bytes).unwrap();
    bytes.truncate(read);
    bytes
}

#[cfg(feature = "dfs")]
async fn run_blocking<T: Send + 'static>(action: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(action))
        .await
        .expect("blocking DFS test operation timed out")
        .unwrap()
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_lock_resolver_preserves_locks_without_meta_commits() {
    use crate::meta::store::{MetaEntity, MetaRead};
    let (_temp, endpoint, _gate, server, store, local, _backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs);
    let creating = fs.clone();
    let created = run_blocking(move || {
        creating.create(
            &context(),
            creating.root_inode(),
            OsStr::new("grpc-lock-resolver.bin"),
            0o640,
            libc::O_RDWR,
        )
    })
    .await
    .unwrap();
    let inode_id = fs.inode_id(created.entry.inode).unwrap();
    let before = store
        .read(MetaRead::DfsWriteLease(inode_id.clone()))
        .await
        .unwrap();
    let locking = fs.clone();
    run_blocking(move || {
        locking.setlk(
            &context(),
            created.entry.inode,
            created.handle,
            LockRequest::write(
                FileLockKind::Posix,
                lock_owner("mount-a", 71),
                71,
                lock_range(0, 99),
            ),
            None,
        )?;
        for _ in 0..32 {
            let conflict = locking.getlk(
                &context(),
                created.entry.inode,
                created.handle,
                LockRequest::write(
                    FileLockKind::Posix,
                    lock_owner("mount-b", 72),
                    72,
                    lock_range(0, 99),
                ),
            )?;
            assert!(conflict.is_some());
        }
        locking.release_locks(
            &context(),
            created.entry.inode,
            created.handle,
            lock_owner("mount-a", 71),
            ReleaseKind::PosixOwner,
        )?;
        assert!(
            locking
                .getlk(
                    &context(),
                    created.entry.inode,
                    created.handle,
                    LockRequest::write(
                        FileLockKind::Posix,
                        lock_owner("mount-b", 72),
                        72,
                        lock_range(0, 99)
                    )
                )?
                .is_none()
        );
        Ok::<(), Error>(())
    })
    .await
    .unwrap();
    let after = store.read(MetaRead::DfsWriteLease(inode_id)).await.unwrap();
    assert_eq!(
        after.revision, before.revision,
        "actual Node/Meta RPC lock path must not commit"
    );
    assert_eq!(after.entity, before.entity);
    assert!(matches!(after.entity, Some(MetaEntity::DfsWriteLease(_))));
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_writable_reopen_resolves_write_authority_without_meta_mutation() {
    use crate::meta::store::{MetaEntity, MetaRead, RequestKey};
    let (_temp, endpoint, _gate, server, store, local, backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs_raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs_raw);
    let created = {
        let fs = fs.clone();
        run_blocking(move || {
            fs.create(
                &context(),
                fs.root_inode(),
                OsStr::new("grpc-write-authority-reopen.bin"),
                0o640,
                libc::O_RDWR,
            )
        })
        .await
        .unwrap()
    };
    let inode = created.entry.inode;
    let inode_id = fs.inode_id(inode).unwrap();
    {
        let fs = fs.clone();
        run_blocking(move || fs.release(&context(), created.handle))
            .await
            .unwrap();
    }
    let before = store
        .read(MetaRead::DfsWriteLease(inode_id.clone()))
        .await
        .unwrap();
    let before_commits = backend.commit_count();
    for _ in 0..4 {
        let opening = fs.clone();
        let handle = run_blocking(move || opening.open(&context(), inode, libc::O_RDWR))
            .await
            .unwrap();
        let releasing = fs.clone();
        run_blocking(move || releasing.release(&context(), handle))
            .await
            .unwrap();
    }
    let after = store.read(MetaRead::DfsWriteLease(inode_id)).await.unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.entity, before.entity);
    assert!(matches!(after.entity, Some(MetaEntity::DfsWriteLease(_))));
    assert_eq!(
        backend.commit_count(),
        before_commits,
        "production GrpcDfsMeta writable reopen must be a fresh read, not CAS/outcome mutation"
    );
    for request_id in [
        "session-a-dfs-2",
        "session-a-dfs-3",
        "session-a-dfs-4",
        "session-a-dfs-5",
    ] {
        assert!(
            store
                .read(MetaRead::RequestOutcome(RequestKey::new(
                    "node-a", request_id
                )))
                .await
                .unwrap()
                .request_outcome
                .is_none(),
            "live write authority request {request_id} must not persist an outcome"
        );
    }
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r110_grpc_reopen_preserves_write_epoch_across_gc() {
    use crate::meta::{
        dfs::DfsService,
        store::{MetaEntity, MetaRead},
    };
    let (_temp, endpoint, _gate, server, store, local, _backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs);
    let creating = fs.clone();
    let created = run_blocking(move || {
        creating.create(
            &context(),
            creating.root_inode(),
            OsStr::new("r110-reopen"),
            0o640,
            libc::O_RDWR,
        )
    })
    .await
    .unwrap();
    let inode = created.entry.inode;
    let inode_id = fs.inode_id(inode).unwrap();
    let read_lease = || async {
        let entity = store
            .read(MetaRead::DfsWriteLease(inode_id.clone()))
            .await
            .unwrap()
            .entity;
        match entity {
            Some(MetaEntity::DfsWriteLease(lease)) => Some(lease),
            None => None,
            _ => panic!("unexpected entity for write lease key"),
        }
    };
    let first = read_lease().await.unwrap();
    assert_eq!(first.lease_epoch, 1);
    let closing = fs.clone();
    run_blocking(move || closing.release(&context(), created.handle))
        .await
        .unwrap();

    let service = DfsService::new(store.clone());
    // Release clamps expiry to now without removing the row. Use the same
    // lease expiry predicate as natural expiry without a wall-clock sleep.
    assert_eq!(
        service
            .release_write_leases(
                "node-a".into(),
                "session-a".into(),
                OperationId::new("r110-expire-first"),
                vec![first.clone()],
            )
            .await
            .unwrap(),
        1
    );
    let opening = fs.clone();
    let second_handle = run_blocking(move || opening.open(&context(), inode, libc::O_RDWR))
        .await
        .unwrap();
    let second = read_lease().await.unwrap();
    assert_eq!(second.lease_epoch, 2);
    let closing = fs.clone();
    run_blocking(move || closing.release(&context(), second_handle))
        .await
        .unwrap();
    let cell = fs.write_state(&inode_id).unwrap().unwrap();
    assert_eq!(cell.lock().unwrap().write_lease.lease_epoch, 2);
    assert_eq!(
        service
            .release_write_leases(
                "node-a".into(),
                "session-a".into(),
                OperationId::new("r110-expire-second"),
                vec![second.clone()],
            )
            .await
            .unwrap(),
        1
    );

    service
        .collect_garbage("node-a".into(), "session-a".into(), 0, Vec::new())
        .await
        .unwrap();
    let retained = read_lease().await.expect("linked inode keeps its epoch");
    assert_eq!(retained.lease_epoch, second.lease_epoch);
    assert!(retained.expires_at_unix_ms <= now_unix_ms());

    let opening = fs.clone();
    let handle = run_blocking(move || opening.open(&context(), inode, libc::O_RDWR))
        .await
        .expect("Node must accept the next epoch after GC");
    let reissued = read_lease().await.unwrap();
    assert_eq!(reissued.lease_epoch, 3);
    assert_eq!(reissued.owner_node_id, second.owner_node_id);
    assert_eq!(reissued.owner_session_id, second.owner_session_id);
    assert!(reissued.expires_at_unix_ms > now_unix_ms());
    assert_eq!(cell.lock().unwrap().write_lease, reissued);

    let writing = fs.clone();
    run_blocking(move || {
        let payload = b"write after lease GC";
        assert_eq!(
            writing.write(&context(), handle, 0, payload).unwrap(),
            payload.len()
        );
        assert_eq!(read_exact_from(&writing, handle, 0, payload.len()), payload);
        writing.release(&context(), handle).unwrap();
    })
    .await;
    eprintln!("r110: Meta and Node advanced to epoch 3; reopen and write succeeded");
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r106_handoff_respects_active_node_lock_authority() {
    use crate::meta::store::{MetaEntity, MetaRead};
    let (_temp, endpoint, _gate, server, store, local, _backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs.with_write_handoff_prototype(true));
    let probe = fs.clone();
    let locked = run_blocking(move || {
        [FileLockKind::Flock, FileLockKind::Posix].map(|kind| {
            let name = format!("r106-locked-{kind:?}");
            let created = probe
                .create(
                    &context(),
                    probe.root_inode(),
                    OsStr::new(&name),
                    0o640,
                    libc::O_RDWR,
                )
                .unwrap();
            let inode = created.entry.inode;
            probe.release(&context(), created.handle).unwrap();
            let reader = probe.open(&context(), inode, libc::O_RDONLY).unwrap();
            let request = LockRequest::read(
                kind,
                lock_owner("mount-a", 10),
                100,
                lock_range(0, u64::MAX),
            );
            probe
                .setlk(&context(), inode, reader, request.clone(), None)
                .unwrap();
            let id = probe.inode_id(inode).unwrap();
            let state = probe.write_state(&id).unwrap().unwrap();
            let state = state.lock().unwrap();
            assert_eq!(state.open_writers, 0, "only the lock protects the lease");
            let epoch = state.write_lease.lease_epoch;
            (id, epoch, inode, reader, request)
        })
    })
    .await;

    let probe = fs.clone();
    let targets = locked
        .each_ref()
        .map(|(id, epoch, _, _, _)| (id.clone(), *epoch));
    run_blocking(move || {
        for (id, epoch) in targets {
            assert!(!probe.expedite_idle_lease(&id, epoch).unwrap());
        }
        std::thread::sleep(Duration::from_millis(1100));
        assert_eq!(probe.release_idle_leases().unwrap(), 0);
    })
    .await;
    for (id, epoch, _, _, _) in &locked {
        let snapshot = store
            .read(MetaRead::DfsWriteLease(id.clone()))
            .await
            .unwrap();
        assert!(matches!(
            snapshot.entity,
            Some(MetaEntity::DfsWriteLease(lease))
                if lease.lease_epoch == *epoch && lease.expires_at_unix_ms > now_unix_ms()
        ));
    }

    let probe = fs.clone();
    run_blocking(move || {
        for (_, _, inode, reader, mut request) in locked {
            request.lock_type = FileLockType::Unlock;
            probe
                .setlk(&context(), inode, reader, request, None)
                .unwrap();
            probe.release(&context(), reader).unwrap();
        }
        probe.reclaim_idle_lock_authorities().unwrap();
        assert_eq!(probe.release_idle_leases().unwrap(), 2);
    })
    .await;
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_write_authority_foreign_owner_does_not_take_over_or_mutate() {
    use crate::meta::store::{MetaEntity, MetaRead, RequestKey};
    let (_temp, endpoint, _gate, server, store, local, backend) = real_grpc_meta_fixture().await;
    let (_meta_a, _chunks_a, fs_a_raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs_a = Arc::new(fs_a_raw);
    let created = {
        let fs = fs_a.clone();
        run_blocking(move || {
            fs.create(
                &context(),
                fs.root_inode(),
                OsStr::new("grpc-write-authority-foreign.bin"),
                0o640,
                libc::O_RDWR,
            )
        })
        .await
        .unwrap()
    };
    let inode_id = fs_a.inode_id(created.entry.inode).unwrap();
    let before = store
        .read(MetaRead::DfsWriteLease(inode_id.clone()))
        .await
        .unwrap();
    let before_commits = backend.commit_count();
    let (inode, lease) = {
        let endpoint = endpoint.clone();
        let inode_id = inode_id.clone();
        run_blocking(move || {
            let foreign = crate::node::rpc::meta::GrpcDfsMeta::new(
                &endpoint,
                "node-b".into(),
                "session-b".into(),
                NamespaceId::new("default"),
                Duration::from_secs(2),
                afs_transport::TlsConfig::Disabled,
            )
            .unwrap();
            DfsMeta::resolve_write_authority(&foreign, &inode_id)
        })
        .await
        .unwrap()
    };

    assert_eq!(inode.inode_id, inode_id);
    assert_eq!(lease.owner_node_id, "node-a");
    assert_eq!(lease.owner_session_id, "session-a");
    assert_eq!(
        backend.commit_count(),
        before_commits,
        "foreign live write authority resolution must not acquire or mutate Meta"
    );
    let after = store.read(MetaRead::DfsWriteLease(inode_id)).await.unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.entity, before.entity);
    assert!(matches!(after.entity, Some(MetaEntity::DfsWriteLease(_))));
    assert!(
        store
            .read(MetaRead::RequestOutcome(RequestKey::new(
                "node-b",
                "session-b-dfs-1",
            )))
            .await
            .unwrap()
            .request_outcome
            .is_none(),
        "foreign live write authority read must not persist an outcome"
    );
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_data_only_replay_after_close_publishes_mtime() {
    let (_temp, endpoint, gate, server, _store, local, _backend) = real_grpc_meta_fixture().await;
    let (meta, _chunks, fs) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs);
    let (inode, inode_id, mtime) = {
        let fs = fs.clone();
        run_blocking(move || {
            let file = fs
                .create(
                    &context(),
                    fs.root_inode(),
                    OsStr::new("data-only-lost-reply"),
                    0o640,
                    libc::O_RDWR,
                )
                .unwrap();
            let inode = file.entry.inode;
            fs.setattr(
                &context(),
                inode,
                Some(file.handle),
                &AttributeChange {
                    mtime: Some(std::time::UNIX_EPOCH + Duration::from_millis(42)),
                    ..AttributeChange::default()
                },
            )
            .unwrap();
            fs.write(&context(), file.handle, 0, b"body").unwrap();
            // Meta applies the file commit, but the client times out waiting
            // for the reply and has to replay the same operation.
            let error = fs.flush(&context(), file.handle).unwrap_err();
            assert_eq!(error.code(), afs_error::CLIENT_DEADLINE_EXCEEDED);
            let inode_id = fs.inode_id(inode).unwrap();
            let cell = fs.write_state(&inode_id).unwrap().unwrap();
            let mtime = cell.lock().unwrap().inode.attributes.mtime_unix_ms;
            fs.release(&context(), file.handle).unwrap();
            (inode, inode_id, mtime)
        })
        .await
    };
    gate.wait_first_committed(Duration::from_secs(1)).await;
    gate.release_second();

    run_blocking(move || {
        let original = meta.get_inode(&inode_id).unwrap();
        assert!(original.head_version.is_some());
        assert_eq!(original.attributes.mtime_unix_ms, 42);
        assert_ne!(mtime, original.attributes.mtime_unix_ms);

        assert_eq!(fs.progress_writeback().unwrap(), 1);
        fs.setxattr(&context(), inode, OsStr::new("user.replay"), b"kept", 0)
            .unwrap();
        assert_eq!(fs.progress_writeback().unwrap(), 1);
        assert!(!fs.writeback_ready().unwrap());

        let final_inode = meta.get_inode(&inode_id).unwrap();
        assert_eq!(final_inode.head_version, original.head_version);
        assert_eq!(final_inode.attributes.mtime_unix_ms, mtime);
        assert_eq!(
            final_inode.xattrs.get(b"user.replay".as_slice()).unwrap(),
            b"kept",
        );
        let commits = meta.commits();
        assert_eq!(commits.len(), 2);
        assert_eq!(commits[0].metadata_delta.mode, CommitMetadataMode::DataOnly);
        assert_eq!(commits[0].operation_id, commits[1].operation_id);
        assert_eq!(commits[0].file_version.id, commits[1].file_version.id);
        let reader = fs.open(&context(), inode, libc::O_RDONLY).unwrap();
        assert_eq!(read_exact_from(&fs, reader, 0, 4), b"body");
        fs.release(&context(), reader).unwrap();
    })
    .await;
    server.abort();
}

#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_unknown_file_commit_ack_blocks_inode_and_replays_exact_request() {
    use crate::meta::store::{MetaEntity, MetaRead, OperationResult, RequestKey, StoreOperation};

    let (_temp, meta_endpoint, gate, server, store, local_a, _backend) =
        real_grpc_meta_fixture().await;
    let (meta_a, chunks_a, fs_a_raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &meta_endpoint,
        local_a,
        Duration::from_secs(2),
    )
    .await;
    let fs_a = Arc::new(fs_a_raw);

    let created_a = {
        let fs = fs_a.clone();
        run_blocking(move || {
            fs.create(
                &context(),
                fs.root_inode(),
                OsStr::new("unknown-file-ack-a.bin"),
                0o640,
                libc::O_RDWR,
            )
        })
        .await
        .unwrap()
    };
    let inode_backend_a = created_a.entry.inode;
    let handle_a = created_a.handle;
    let inode_a = fs_a.inode_id(inode_backend_a).unwrap();
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.write(&context(), handle_a, 0, b"alpha"))
            .await
            .unwrap();
    }

    let created_b = {
        let fs = fs_a.clone();
        run_blocking(move || {
            fs.create(
                &context(),
                fs.root_inode(),
                OsStr::new("unknown-file-ack-b.bin"),
                0o640,
                libc::O_RDWR,
            )
        })
        .await
        .unwrap()
    };
    let handle_b = created_b.handle;

    let first_error = {
        let fs = fs_a.clone();
        run_blocking(move || fs.fsync(&context(), handle_a, SyncMode::Full))
            .await
            .unwrap_err()
    };
    assert_eq!(
        first_error.code(),
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "unexpected first commit error: {first_error:?}"
    );
    gate.wait_first_committed(Duration::from_secs(1)).await;

    let (pending, blocked_before_replay) = pending_file_commit_snapshot(&fs_a, &inode_a);
    assert_eq!(chunks_a.put_batch_count(), 1);
    assert_eq!(pending.frozen.through_seq, 1);
    assert_eq!(pending.frozen.logical_length, 5);
    assert_eq!(pending.batch.through_seq, 1);
    assert_eq!(pending.batch.commit.layout_root.file_length, 5);
    assert_eq!(pending.batch.commit.file_version.length, 5);
    assert_eq!(pending.batch.commit.chunk_receipts.len(), 1);

    let stored_inode = store
        .read(MetaRead::DfsInode(inode_a.clone()))
        .await
        .unwrap();
    let stored_inode = match stored_inode.entity.unwrap() {
        MetaEntity::DfsInode(inode) => inode,
        _ => panic!("expected stored inode"),
    };
    assert_eq!(
        stored_inode.head_version,
        Some(pending.batch.commit.file_version.id.clone())
    );
    let stored_version = store
        .read(MetaRead::DfsFileVersion(
            pending.batch.commit.file_version.id.clone(),
        ))
        .await
        .unwrap();
    let stored_version = match stored_version.entity.unwrap() {
        MetaEntity::DfsFileVersion(version) => version,
        _ => panic!("expected stored file version"),
    };
    assert_eq!(stored_version, pending.batch.commit.file_version);
    let stored_layout = store
        .read(MetaRead::DfsLayoutRoot(
            pending.batch.commit.layout_root.id.clone(),
        ))
        .await
        .unwrap();
    let stored_layout = match stored_layout.entity.unwrap() {
        MetaEntity::DfsLayoutRoot(layout) => layout,
        _ => panic!("expected stored layout root"),
    };
    assert_eq!(stored_layout.as_ref(), &pending.batch.commit.layout_root);
    let outcome = store
        .read(MetaRead::RequestOutcome(RequestKey::new(
            "node-a",
            pending.batch.commit.operation_id.0.clone(),
        )))
        .await
        .unwrap()
        .request_outcome
        .expect("commit outcome must be durable before reply release");
    assert_eq!(outcome.operation, StoreOperation::DfsCommitFileVersion);
    match outcome.result.clone() {
        OperationResult::DfsNamespace { result, .. }
            if matches!(
                result.as_ref(),
                OperationResult::DfsInode(inode)
                    if inode.head_version == Some(pending.batch.commit.file_version.id.clone())
            ) => {}
        other => panic!("unexpected commit outcome: {other:?}"),
    }
    let replay = {
        let fs = fs_a.clone();
        tokio::task::spawn_blocking(move || fs.fsync(&context(), handle_a, SyncMode::Full))
    };
    gate.wait_second_reached(Duration::from_secs(1)).await;
    let release_gate_on_drop = ReleaseCommitGateOnDrop(gate.clone());

    let replayed_inode = store
        .read(MetaRead::DfsInode(inode_a.clone()))
        .await
        .unwrap();
    assert_eq!(
        replayed_inode.entity,
        Some(MetaEntity::DfsInode(stored_inode))
    );
    let replayed_version = store
        .read(MetaRead::DfsFileVersion(
            pending.batch.commit.file_version.id.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        replayed_version.entity,
        Some(MetaEntity::DfsFileVersion(stored_version))
    );
    let replayed_layout = store
        .read(MetaRead::DfsLayoutRoot(
            pending.batch.commit.layout_root.id.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        replayed_layout.entity,
        Some(MetaEntity::DfsLayoutRoot(stored_layout))
    );
    let replayed_outcome = store
        .read(MetaRead::RequestOutcome(RequestKey::new(
            "node-a",
            pending.batch.commit.operation_id.0.clone(),
        )))
        .await
        .unwrap();
    assert_eq!(replayed_outcome.request_outcome, Some(outcome));

    let mut blocked_write = {
        let fs = fs_a.clone();
        tokio::task::spawn_blocking(move || fs.write(&context(), handle_a, 5, b"!"))
    };
    let mut blocked_resize = {
        let fs = fs_a.clone();
        tokio::task::spawn_blocking(move || {
            fs.setattr(
                &context(),
                inode_backend_a,
                Some(handle_a),
                &AttributeChange {
                    size: Some(7),
                    ..AttributeChange::default()
                },
            )
        })
    };
    let mut blocked_sync = {
        let fs = fs_a.clone();
        tokio::task::spawn_blocking(move || fs.fsync(&context(), handle_a, SyncMode::Full))
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut blocked_write)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut blocked_resize)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut blocked_sync)
            .await
            .is_err()
    );
    let (still_pending, blocked_after_wait) = pending_file_commit_snapshot(&fs_a, &inode_a);
    assert_eq!(still_pending.batch.commit, pending.batch.commit);
    assert_eq!(blocked_after_wait, blocked_before_replay);
    assert_eq!(chunks_a.put_batch_count(), 1);
    let captured_commits = meta_a.commits();
    assert_eq!(captured_commits.len(), 2);
    assert_eq!(&captured_commits[0], pending.batch.commit.as_ref());
    assert_eq!(&captured_commits[1], pending.batch.commit.as_ref());

    {
        let fs = fs_a.clone();
        run_blocking(move || fs.write(&context(), handle_b, 0, b"bravo"))
            .await
            .unwrap();
    }
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.fsync(&context(), handle_b, SyncMode::Full))
            .await
            .unwrap();
    }
    assert_eq!(chunks_a.put_batch_count(), 2);
    let b_bytes = {
        let fs = fs_a.clone();
        run_blocking(move || read_exact_from(&fs, handle_b, 0, 8)).await
    };
    assert_eq!(b_bytes, b"bravo".to_vec());
    let a_bytes = {
        let fs = fs_a.clone();
        run_blocking(move || read_exact_from(&fs, handle_a, 0, 8)).await
    };
    assert_eq!(a_bytes, b"alpha".to_vec());

    gate.release_second();
    drop(release_gate_on_drop);
    tokio::time::timeout(Duration::from_secs(2), replay)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), blocked_write)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        1
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), blocked_resize)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .size,
        7
    );
    tokio::time::timeout(Duration::from_secs(2), blocked_sync)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.fsync(&context(), handle_a, SyncMode::Full))
            .await
            .unwrap();
    }
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.flush(&context(), handle_a))
            .await
            .unwrap();
    }
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.release(&context(), handle_a))
            .await
            .unwrap();
    }

    let reopened = {
        let fs = fs_a.clone();
        run_blocking(move || fs.open(&context(), inode_backend_a, libc::O_RDONLY))
            .await
            .unwrap()
    };
    let final_read = {
        let fs = fs_a.clone();
        run_blocking(move || {
            let mut final_bytes = vec![0; 8];
            let read = fs.read(&context(), reopened, 0, &mut final_bytes).unwrap();
            final_bytes.truncate(read);
            let eof = fs
                .read(&context(), reopened, read as u64, &mut [0; 8])
                .unwrap();
            fs.release(&context(), reopened).unwrap();
            (final_bytes, eof)
        })
        .await
    };
    assert_eq!(final_read.0, b"alpha!\0".to_vec());
    assert_eq!(final_read.1, 0);
    {
        let fs = fs_a.clone();
        run_blocking(move || fs.release(&context(), handle_b))
            .await
            .unwrap();
    }
    server.abort();
}

/// Create carries the requesting identity to Meta like mkdir does: Meta, not
/// the kernel, refuses a caller without write permission on the parent (SDK
/// and usrbio callers never reach the kernel's check) and gives a file made in
/// a setgid directory the directory's group.
#[cfg(feature = "dfs")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_create_is_checked_and_grouped_by_meta() {
    let (_temp, endpoint, _gate, server, _store, local, _backend) = real_grpc_meta_fixture().await;
    let (_meta, _chunks, fs_raw) = grpc_dfs_test_fs(
        "node-a",
        "session-a",
        &endpoint,
        local,
        Duration::from_secs(2),
    )
    .await;
    let fs = Arc::new(fs_raw);
    let root = RequestContext {
        uid: 0,
        gid: 0,
        ..context()
    };
    let member = RequestContext {
        uid: 1000,
        gid: 1000,
        supplementary_gids: vec![2000],
        ..context()
    };
    let stranger = RequestContext {
        uid: 3000,
        gid: 3000,
        ..context()
    };
    let (group_owned, results) = {
        let fs = fs.clone();
        run_blocking(move || {
            let shared = fs
                .mkdir(&root, fs.root_inode(), OsStr::new("team"), 0o770)
                .unwrap();
            let sgid = AttributeChange {
                mode: Some(0o2770),
                gid: Some(2000),
                ..AttributeChange::default()
            };
            fs.setattr(&root, shared.inode, None, &sgid).unwrap();
            let create = |ctx: &RequestContext, name: &str| {
                fs.create(ctx, shared.inode, OsStr::new(name), 0o640, libc::O_WRONLY)
            };
            let created = create(&member, "member.txt").unwrap();
            let attributes = created.entry.attributes.clone();
            fs.release(&member, created.handle).unwrap();
            let denied = create(&stranger, "stranger.txt").map(|_| ());
            let locked = fs
                .mkdir(&root, fs.root_inode(), OsStr::new("locked"), 0o755)
                .unwrap();
            let read_only_parent = fs
                .create(
                    &stranger,
                    locked.inode,
                    OsStr::new("stranger.txt"),
                    0o640,
                    libc::O_WRONLY,
                )
                .map(|_| ());
            (attributes, [denied, read_only_parent])
        })
        .await
    };
    assert_eq!(group_owned.uid, 1000);
    assert_eq!(
        group_owned.gid, 2000,
        "a file created in a setgid directory takes the directory's group"
    );
    for result in results {
        let error = result.unwrap_err();
        assert_eq!(error.code(), afs_error::IO_PERMISSION_DENIED, "{error}");
        assert_eq!(crate::error::errno(&error), libc::EACCES);
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_grpc_meta_reclaims_rejected_write_after_other_node_unlinks() {
    use crate::meta::store::{MetaEntity, MetaRead};
    let (temp, endpoint, _gate, server, store, local_a, _backend) = real_grpc_meta_fixture().await;
    let timeout = Duration::from_secs(2);
    let (meta, _chunks, owner) =
        grpc_dfs_test_fs("node-a", "session-a", &endpoint, local_a, timeout).await;
    let local_b = Arc::new(LocalChunkStore::open(temp.path().join("node-b"), "node-b").unwrap());
    let (_peer_meta, _peer_chunks, peer) =
        grpc_dfs_test_fs("node-b", "session-b", &endpoint, local_b, timeout).await;
    let references = crate::node::gc::GcReferences::new(meta.inner.clone());
    let owner = Arc::new(owner.with_gc_references(Some(references.clone())));
    let owner_io = owner.clone();

    let inode_id = run_blocking(move || {
        let owner = owner_io;
        let name = OsStr::new("peer-unlink-terminal");
        let file = owner
            .create(&context(), owner.root_inode(), name, 0o640, libc::O_RDWR)
            .unwrap();
        let inode_id = owner.inode_id(file.entry.inode).unwrap();
        owner
            .write(&context(), file.handle, 0, &vec![0x4d; 4 * 1024 * 1024])
            .unwrap();
        peer.unlink(&context(), peer.root_inode(), name).unwrap();
        assert!(peer.lookup(&context(), peer.root_inode(), name).is_err());
        let cell = owner.write_state(&inode_id).unwrap().unwrap();
        assert_eq!(cell.lock().unwrap().inode.attributes.nlink, 1);
        drop(cell);
        *meta.next_commit_rejection.lock().unwrap() = Some(Error::coded(
            afs_error::META_DFS_CONFLICT,
            "injected definite commit rejection at the owner",
        ));
        assert_eq!(
            owner
                .fsync(&context(), file.handle, SyncMode::Full)
                .unwrap_err()
                .code(),
            afs_error::META_DFS_CONFLICT
        );
        owner.release(&context(), file.handle).unwrap();
        owner.writeback_pending().unwrap();
        assert!(
            !meta.commits().is_empty(),
            "owner reached the commit boundary"
        );
        assert!(owner.write_state(&inode_id).unwrap().is_some());
        inode_id
    })
    .await;

    // Let the actual service run its normal 5 s maintenance pass.
    let mut services = crate::runtime::Services::new();
    let registry = afs_metrics::Registry::new();
    let passes = crate::node::background::tick::WritebackPassMetrics::register(&registry).unwrap();
    crate::node::background::tick::DfsBackgroundTick::new(
        owner.clone(),
        Duration::from_secs(60),
        passes,
    )
    .start(&mut services);
    let pipeline = owner.write_resources.pipeline.as_ref().unwrap();
    let gone = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if owner.write_state(&inode_id).unwrap().is_none()
                && pipeline.budget.snapshot().leases == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    services.stop.send(true).unwrap();
    drop(services);
    gone.expect("owner maintenance must independently discover the peer unlink");
    run_blocking(move || references.flush().unwrap()).await;
    let budget = pipeline.budget.snapshot();
    eprintln!(
        "other-node unlink through Meta gRPC and scheduled maintenance, dirty_bytes={}",
        budget.live_bytes
    );
    assert_eq!(budget.live_bytes, 0);
    assert_eq!(budget.leases, 0);

    let inode = store
        .read(MetaRead::DfsInode(inode_id.clone()))
        .await
        .unwrap();
    assert!(
        matches!(inode.entity, Some(MetaEntity::DfsInode(record)) if record.attributes.nlink == 0)
    );
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let retired_reference = entities.iter().any(|entity| {
        matches!(entity,
            MetaEntity::DfsReference(reference)
                if reference.inode_id.as_ref() == Some(&inode_id)
                    && reference.reference_id.starts_with("write:")
                    && reference.retired_at_unix_ms.is_some()
        )
    });
    assert!(
        retired_reference,
        "Meta recorded the write generation release"
    );
    assert!(!entities.iter().any(|entity| matches!(entity,
        MetaEntity::DfsReference(reference)
            if reference.inode_id.as_ref() == Some(&inode_id)
                && reference.reference_id.starts_with("write:")
                && reference.retired_at_unix_ms.is_none()
    )));
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t9_dfs_meta_client_counts_each_unary_attempt() {
    let (_temp, endpoint, _gate, server, _store, _local, _log) = real_grpc_meta_fixture().await;
    let registry = afs_metrics::Registry::new();
    let client = Arc::new(
        crate::node::rpc::meta::GrpcDfsMeta::new(
            &endpoint,
            "node-a".into(),
            "session-a".into(),
            NamespaceId::new("default"),
            Duration::from_secs(2),
            afs_transport::TlsConfig::Disabled,
        )
        .unwrap()
        .with_read_work_metrics(
            crate::node::metrics::work::ReadWorkMetrics::register(&registry).unwrap(),
        ),
    );
    let sync_client = client.clone();
    run_blocking(move || {
        assert!(sync_client.get_inode(&InodeId::new("1")).is_ok());
        assert!(sync_client.get_inode(&InodeId::new("missing")).is_err());
    })
    .await;
    // Stop polling at the transport wait. Dropping the caller cancels this attempt.
    let mut cancelled = client.get_file_version_async(FileVersionId::new("unused"));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    server.abort();
    let metrics = afs_metrics::encode_text(&registry).unwrap();
    for (method, count) in [("GetInode", 2), ("GetFileVersion", 1)] {
        let expected = format!(
            r#"afs_dfs_meta_call_seconds_count{{method="afs.meta.v1.DfsMeta/{method}"}} {count}"#
        );
        assert!(
            metrics.lines().any(|line| line == expected),
            "missing {expected}"
        );
    }
}
