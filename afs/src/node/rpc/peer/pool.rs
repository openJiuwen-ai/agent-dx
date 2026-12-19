//! Reusable peer gRPC channels.

use super::*;

/// Node-owned connection resources shared by file reads, owner forwarding and
/// replica commands. Epoch changes invalidate cached channels; grant/handle
/// validity remains with the business operation, never with this pool.
/// One LRU slot per (node, epoch, endpoint, OwnerFiles profile).
pub(super) type PeerChannelKey = (String, u64, String, bool);

#[cfg(feature = "ownerfs")]
#[derive(Clone, Copy)]
enum ReadRoute {
    Untried,
    Ready,
    RetryAt(Instant),
}

pub(crate) struct PeerChannels {
    pub(super) primary: Channel,
    additional: Vec<Channel>,
    #[cfg(feature = "ownerfs")]
    next: AtomicUsize,
    #[cfg(feature = "ownerfs")]
    routes: StdMutex<Vec<ReadRoute>>,
}

impl PeerChannels {
    pub(super) fn single(primary: Channel) -> Self {
        Self {
            primary,
            additional: Vec::new(),
            #[cfg(feature = "ownerfs")]
            next: AtomicUsize::new(0),
            #[cfg(feature = "ownerfs")]
            routes: StdMutex::default(),
        }
    }

    #[cfg(feature = "ownerfs")]
    pub(super) fn next_read(&self) -> usize {
        let index = self.next.fetch_add(1, AtomicOrdering::Relaxed) % (1 + self.additional.len());
        let routes = self.routes.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(routes.get(index), Some(ReadRoute::RetryAt(at)) if Instant::now() < *at) {
            return routes
                .iter()
                .position(|r| matches!(r, ReadRoute::Ready))
                .unwrap_or(0);
        }
        index
    }

    #[cfg(feature = "ownerfs")]
    pub(super) fn unary_client(&self, index: usize) -> owner_unary::Client {
        let channel = match index {
            0 => &self.primary,
            n => &self.additional[n - 1],
        };
        OwnerFilesClient::new(owner_unary::unary(channel.clone()))
    }

    #[cfg(feature = "ownerfs")]
    pub(super) fn read_succeeded(&self, index: usize) {
        if let Some(route) = self
            .routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(index)
        {
            *route = ReadRoute::Ready;
        }
    }

    // Only a local transport failure puts a route on cooldown. The next
    // scheduled read after the cooldown probes it again, without a timer task.
    #[cfg(feature = "ownerfs")]
    pub(super) fn disconnected(&self, index: usize) -> Option<usize> {
        let mut routes = self.routes.lock().unwrap_or_else(|e| e.into_inner());
        *routes.get_mut(index)? = ReadRoute::RetryAt(Instant::now() + Duration::from_millis(250));
        routes.iter().position(|r| matches!(r, ReadRoute::Ready))
            // An OPEN or WRITE may have established the primary before any read.
            .or_else(|| (index != 0 && matches!(routes[0], ReadRoute::Untried)).then_some(0))
    }

    #[cfg(all(test, feature = "ownerfs"))]
    pub(super) fn ready_reads(&self) -> usize {
        self.routes
            .lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, ReadRoute::Ready))
            .count()
    }

    #[cfg(all(test, feature = "ownerfs"))]
    pub(super) fn round_robin_position(&self) -> usize {
        self.next.load(AtomicOrdering::Relaxed)
    }
}

pub struct PeerConnectionPool {
    #[cfg(feature = "dfs")]
    pub(super) read_crc_mode: crate::config::DfsReadCrcMode,
    #[cfg(feature = "dfs")]
    pub(super) read_work_metrics: Option<crate::node::metrics::work::ReadWorkMetrics>,
    /// H2 step 2: the wait a reader asks a higher-ranked holder for
    /// (`dfs_holder_wait_ms`; the Node sets it, a bare pool asks for none).
    #[cfg(feature = "dfs")]
    pub(super) holder_wait_ms: u32,
    pub(super) config: afs_transport::GrpcConfig,
    security: afs_transport::SecurityManager,
    capacity: usize,
    /// Runtime that drives every pooled channel's connection task (R82). A
    /// channel is shared by sync owner clients, which block on private
    /// current-thread runtimes, and by the async read path on the Node runtime;
    /// dialing under a private runtime would park the connection there.
    channel_runtime: Option<tokio::runtime::Handle>,
    owner_files_connections: u8,
    pub(super) state: tokio::sync::Mutex<PeerPoolState>,
    #[cfg(feature = "dfs")]
    pub(super) stream_work: Arc<PeerStreamWorkPool>,
}

#[derive(Default)]
pub(super) struct PeerPoolState {
    pub(super) channels: std::collections::HashMap<PeerChannelKey, CachedPeerChannel>,
    // An evicted group can still be in use by a workspace. Keep only a weak
    // reference so the last workspace releases its connections immediately.
    evicted_owners: std::collections::HashMap<PeerChannelKey, std::sync::Weak<PeerChannels>>,
    // A channel eviction does not erase the highest authority generation seen.
    pub(super) high_water_epochs: std::collections::HashMap<String, u64>,
}

pub(super) struct CachedPeerChannel {
    group: Arc<PeerChannels>,
    touched: std::time::Instant,
}

impl PeerConnectionPool {
    pub fn new(
        config: afs_transport::GrpcConfig,
        tls: afs_transport::TlsConfig,
        capacity: usize,
    ) -> afs_error::Result<Self> {
        if capacity == 0 {
            return Err(afs_error::Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "peer pool capacity must be positive",
            ));
        }
        let security = afs_transport::SecurityManager::new(tls).map_err(|error| {
            afs_error::Error::coded(afs_error::CLIENT_ARGUMENT_INVALID, error.to_string())
        })?;
        Ok(Self {
            config,
            security,
            capacity,
            channel_runtime: None,
            owner_files_connections: 1,
            state: tokio::sync::Mutex::new(PeerPoolState::default()),
            #[cfg(feature = "dfs")]
            read_crc_mode: crate::config::DfsReadCrcMode::Both,
            #[cfg(feature = "dfs")]
            stream_work: Arc::new(PeerStreamWorkPool::default()),
            #[cfg(feature = "dfs")]
            read_work_metrics: None,
            #[cfg(feature = "dfs")]
            holder_wait_ms: 0,
        })
    }

    /// Dial every pooled channel on `runtime`, normally the Node runtime that
    /// outlives every client of this pool. Only a Node with a backend builds a pool.
    #[cfg(any(feature = "ownerfs", feature = "dfs", test))]
    #[must_use]
    pub(crate) fn with_channel_runtime(mut self, runtime: tokio::runtime::Handle) -> Self {
        self.channel_runtime = Some(runtime);
        self
    }

    #[cfg(feature = "ownerfs")]
    #[must_use]
    pub(crate) fn with_owner_files_connections(mut self, connections: u8) -> Self {
        self.owner_files_connections = connections;
        self
    }

    #[cfg(feature = "dfs")]
    pub(crate) fn with_read_work_metrics(
        mut self,
        metrics: crate::node::metrics::work::ReadWorkMetrics,
    ) -> Self {
        self.read_work_metrics = Some(metrics);
        self
    }

    #[cfg(feature = "dfs")]
    pub(crate) fn with_read_crc_mode(mut self, mode: crate::config::DfsReadCrcMode) -> Self {
        self.read_crc_mode = mode;
        self
    }

    /// H2 step 2: how long a reader asks a holder ranked above it to wait
    /// for a Chunk it is fetching (0 = never ask to wait).
    #[cfg(feature = "dfs")]
    pub(crate) fn with_holder_wait_ms(mut self, wait_ms: u32) -> Self {
        self.holder_wait_ms = wait_ms;
        self
    }

    pub async fn channel(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
    ) -> afs_error::Result<Channel> {
        let group = self
            .channel_with_timeout(node_id, node_epoch, endpoint, true, false)
            .await?;
        Ok(group.primary.clone())
    }

    /// Return the primary OwnerFiles channel, with the same identity, epoch
    /// and transport errors as the default peer channel.
    #[cfg(feature = "ownerfs")]
    pub async fn owner_files_channel(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
    ) -> afs_error::Result<Channel> {
        let group = self
            .owner_files_channels(node_id, node_epoch, endpoint)
            .await?;
        Ok(group.primary.clone())
    }

    #[cfg(feature = "ownerfs")]
    pub(crate) async fn owner_files_channels(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
    ) -> afs_error::Result<Arc<PeerChannels>> {
        self.channel_with_timeout(node_id, node_epoch, endpoint, true, true)
            .await
    }

    #[cfg(any(feature = "ownerfs", feature = "dfs"))]
    pub async fn long_wait_channel(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
    ) -> afs_error::Result<Channel> {
        let group = self
            .channel_with_timeout(node_id, node_epoch, endpoint, false, false)
            .await?;
        Ok(group.primary.clone())
    }

    async fn channel_with_timeout(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
        request_timeout: bool,
        owner_files: bool,
    ) -> afs_error::Result<Arc<PeerChannels>> {
        if node_id.is_empty() || node_epoch == 0 || endpoint.is_empty() {
            return Err(afs_error::Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "peer identity or endpoint is incomplete",
            ));
        }
        let key = (
            node_id.to_owned(),
            node_epoch,
            endpoint.to_owned(),
            owner_files,
        );
        let mut state = self.state.lock().await;
        self.channel_locked(&mut state, &key, request_timeout)
    }

    // Both callers already hold the connection metadata lock. Stream admission
    // also holds its own short lock, so channel creation cannot race active work.
    fn channel_locked(
        &self,
        state: &mut PeerPoolState,
        key: &PeerChannelKey,
        request_timeout: bool,
    ) -> afs_error::Result<Arc<PeerChannels>> {
        let (node_id, node_epoch, endpoint, owner_files) = key;
        let node_epoch = *node_epoch;
        let owner_files = *owner_files;
        if state
            .high_water_epochs
            .get(node_id)
            .is_some_and(|epoch| node_epoch < *epoch)
        {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "peer candidate has an older Node epoch than the connection pool",
            ));
        }
        if request_timeout && let Some(entry) = state.channels.get_mut(key) {
            entry.touched = std::time::Instant::now();
            return Ok(entry.group.clone());
        }
        if owner_files
            && let Some(group) = state
                .evicted_owners
                .remove(key)
                .and_then(|weak| weak.upgrade())
        {
            self.publish_channel(state, key.clone(), group.clone());
            return Ok(group);
        }
        let endpoint =
            Endpoint::from_shared(self.security.endpoint_uri(endpoint)).map_err(|error| {
                afs_error::Error::coded(afs_error::CLIENT_ARGUMENT_INVALID, error.to_string())
            })?;
        let endpoint = if request_timeout {
            self.config.configure_client(endpoint)
        } else {
            self.config.configure_long_wait_client(endpoint)
        };
        // This bounds each incoming frame, not the message/flow-control window.
        // Smaller frames remain valid; TLS, deadlines and message limits remain.
        // This only changes the client's receive cap. Frames still consume the
        // existing flow-control windows; message limits, budgets and deadlines
        // remain unchanged. Peers may continue to send smaller frames.
        let endpoint = endpoint.max_frame_size(if owner_files {
            256 * 1024
        } else {
            DFS_PEER_RECEIVE_FRAME_BYTES
        });
        // tonic spawns the connection task where the channel is built.
        let _channel_runtime = self.channel_runtime.as_ref().map(|runtime| runtime.enter());
        let connect = || {
            self.security
                .connect_lazy(endpoint.clone())
                .map_err(|error| {
                    afs_error::Error::coded(afs_error::CLIENT_ARGUMENT_INVALID, error.to_string())
                })
        };
        let mut group = PeerChannels::single(connect()?);
        if owner_files {
            for _ in 1..self.owner_files_connections {
                group.additional.push(connect()?);
            }
            #[cfg(feature = "ownerfs")]
            if !group.additional.is_empty() {
                group.routes = StdMutex::new(vec![ReadRoute::Untried; 1 + group.additional.len()]);
            }
        }
        let group = Arc::new(group);
        if request_timeout {
            self.publish_channel(state, key.clone(), group.clone());
        } else {
            self.publish_epoch(state, node_id, node_epoch);
        }
        Ok(group)
    }

    #[cfg(feature = "dfs")]
    pub(super) async fn acquire_stream_work(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
    ) -> afs_error::Result<Arc<PeerStreamActive>> {
        self.acquire_stream_work_mode(node_id, node_epoch, endpoint, false)
            .await?
            .ok_or_else(|| dfs_protocol_error("Peer foreground stream admission stopped"))
    }

    #[cfg(feature = "dfs")]
    pub(super) async fn acquire_stream_work_mode(
        &self,
        node_id: &str,
        node_epoch: u64,
        endpoint: &str,
        background: bool,
    ) -> afs_error::Result<Option<Arc<PeerStreamActive>>> {
        let _waiting = if background {
            None
        } else {
            Some(PeerStreamWaiter::new(self.stream_work.clone())?)
        };
        if node_id.is_empty()
            || node_epoch == 0
            || endpoint.is_empty()
            || node_id.len().saturating_add(endpoint.len()) > STREAM_KEY_BYTES
        {
            return Err(dfs_protocol_error(
                "Peer stream connection identity exceeds its bound",
            ));
        }
        let key = (node_id.to_owned(), node_epoch, endpoint.to_owned(), false);
        if key.0.capacity().saturating_add(key.2.capacity()) > STREAM_KEY_BYTES {
            return Err(dfs_protocol_error(
                "Peer stream connection key allocation exceeds its bound",
            ));
        }
        loop {
            // Register before checking admission, so the last drop cannot be lost.
            let changed = self.stream_work.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // Fence and select under the connection metadata lock. Never ask
            // the LRU for a replacement while another Channel is active.
            let mut channels = if background {
                match self.state.try_lock() {
                    Ok(channels) => channels,
                    Err(_) => return Ok(None),
                }
            } else {
                self.state.lock().await
            };
            if channels
                .high_water_epochs
                .get(node_id)
                .is_some_and(|epoch| node_epoch < *epoch)
            {
                return Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_UNAVAILABLE,
                    "peer candidate has an older Node epoch than the connection pool",
                ));
            }
            {
                let mut state = if background {
                    match self.stream_work.state.try_lock() {
                        Ok(state) => state,
                        Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                        Err(std::sync::TryLockError::Poisoned(_)) => {
                            return Err(dfs_protocol_error("Peer stream admission lock poisoned"));
                        }
                    }
                } else {
                    self.stream_work
                        .state
                        .lock()
                        .map_err(|_| dfs_protocol_error("Peer stream admission lock poisoned"))?
                };
                if background && state.foreground_waiters != 0 {
                    return Ok(None);
                }
                if state.active == 0 {
                    let candidate = self.channel_locked(&mut channels, &key, true)?;
                    let mut blocks = Vec::with_capacity(2);
                    for _ in 0..2 {
                        blocks.push(PeerStreamBlock::new(self.read_work_metrics.as_ref())?);
                    }
                    state.session = Some(Arc::new(PeerStreamSession {
                        key: key.clone(),
                        channel: candidate.primary.clone(),
                        blocks: std::sync::Mutex::new(blocks),
                        available: tokio::sync::Notify::new(),
                        controls: Arc::new(tokio::sync::Semaphore::new(STREAM_FRAME_BACKING_BYTES)),
                        _work: std::sync::Mutex::new(
                            self.read_work_metrics
                                .as_ref()
                                .map(|metrics| metrics.peer_stream_pipeline(0)),
                        ),
                    }));
                }
                if let Some(session) = &state.session
                    && state.active < 2
                    && session.key == key
                {
                    let session = session.clone();
                    state.active += 1;
                    return Ok(Some(Arc::new(PeerStreamActive {
                        pool: self.stream_work.clone(),
                        session,
                    })));
                }
            }
            drop(channels);
            if background {
                return Ok(None);
            }
            changed.await;
        }
    }

    fn publish_epoch(&self, state: &mut PeerPoolState, node_id: &str, node_epoch: u64) {
        state
            .high_water_epochs
            .insert(node_id.to_owned(), node_epoch);
        state
            .channels
            .retain(|(id, epoch, _, _), _| id != node_id || *epoch == node_epoch);
        state.evicted_owners.retain(|(id, epoch, _, _), group| {
            group.strong_count() > 0 && (id != node_id || *epoch == node_epoch)
        });
    }

    fn publish_channel(
        &self,
        state: &mut PeerPoolState,
        key: PeerChannelKey,
        group: Arc<PeerChannels>,
    ) {
        let (node_id, node_epoch, _, _) = &key;
        // No await occurs from the epoch check through publication. Lazy
        // connection completion cannot reinsert a stale channel after an epoch
        // advance; both the channel and its high-water mark publish under lock.
        self.publish_epoch(state, node_id, *node_epoch);
        let channels = &mut state.channels;
        if channels.len() >= self.capacity
            && let Some(oldest) = channels
                .iter()
                .min_by_key(|(_, value)| value.touched)
                .map(|(key, _)| key.clone())
        {
            let evicted = channels.remove(&oldest);
            if let Some(entry) = evicted
                && oldest.3
                && Arc::strong_count(&entry.group) > 1
            {
                state
                    .evicted_owners
                    .insert(oldest, Arc::downgrade(&entry.group));
            }
        }
        channels.insert(
            key,
            CachedPeerChannel {
                group,
                touched: std::time::Instant::now(),
            },
        );
    }
}
