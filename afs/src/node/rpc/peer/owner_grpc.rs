//! Sequential gRPC reads on one read-only OPEN. OPEN size limits speculation,
//! never a caller's READ: only Home can establish EOF.
use super::{MAX_TRANSFER_BYTES, OwnerPeerClient, PeerError, PeerResult, RemoteFile, RootGrant};
use prost::bytes::Bytes;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::task::JoinHandle;
use tokio::time::Instant;

// One permit per in-flight or retained window, including outstanding FUSE slices.
static WINDOWS: Semaphore = Semaphore::const_new(64);
const WINDOW_IDLE: Duration = Duration::from_secs(1);

struct Window {
    data: Bytes,
    _permit: SemaphorePermit<'static>,
}

impl AsRef<[u8]> for Window {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

struct Pending {
    length: usize,
    task: JoinHandle<PeerResult<Bytes>>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) struct ReadStream {
    pub(super) file: RemoteFile,
    grant: RootGrant,
    size: u64,
    runtime: Handle,
    state: Mutex<Cursor>,
}

#[derive(Default)]
struct Cursor {
    next: Option<u64>,
    // The unread bytes start at next; pending starts immediately after them.
    unread: Bytes,
    window_len: usize,
    pending: Option<Pending>,
    target: usize,
    idle: Option<(Instant, JoinHandle<()>)>,
}

impl Drop for Cursor {
    fn drop(&mut self) {
        if let Some((_, task)) = &self.idle {
            task.abort();
        }
    }
}

impl Cursor {
    fn next_target(&self) -> usize {
        const FIRST: usize = 32 * 1024;
        const SECOND: usize = 128 * 1024;
        match self.target {
            0 => FIRST,
            FIRST => SECOND,
            SECOND => 512 * 1024,
            _ => MAX_TRANSFER_BYTES,
        }
    }
}

impl ReadStream {
    pub(super) fn new(grant: &RootGrant, file: &RemoteFile, size: u64, runtime: Handle) -> Self {
        Self {
            file: file.clone(),
            grant: grant.clone(),
            size,
            runtime,
            state: Mutex::default(),
        }
    }

    fn length(&self, offset: u64, size: usize, target: usize) -> usize {
        let remaining = self.size.saturating_sub(offset);
        let aligned = target.max(size) / size * size;
        aligned.min(usize::try_from(remaining).unwrap_or(usize::MAX))
    }

    pub(super) fn try_read(
        self: &Arc<Self>,
        peer: &OwnerPeerClient,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        size: usize,
    ) -> afs_error::Result<Option<Bytes>> {
        if self.file != *file || self.grant != *grant {
            return Ok(None);
        }
        let Ok(mut cursor) = self.state.try_lock() else {
            return Ok(None);
        };
        let data = self
            .read(peer, offset, size, &mut cursor)
            .map_err(|error| error.0)?;
        if !cursor.unread.is_empty() || cursor.pending.is_some() {
            self.refresh_idle(&mut cursor);
        }
        Ok(Some(data))
    }

    // One timer per buffered stream. Hits only move its deadline. The timer
    // must neither pin a released open nor block a Tokio worker behind a READ.
    fn refresh_idle(self: &Arc<Self>, cursor: &mut Cursor) {
        let deadline = Instant::now() + WINDOW_IDLE;
        if let Some((expires, _)) = &mut cursor.idle {
            *expires = deadline;
            return;
        }
        let stream = Arc::downgrade(self);
        let task = self.runtime.spawn(async move {
            let mut wake = deadline;
            loop {
                tokio::time::sleep_until(wake).await;
                let Some(stream) = stream.upgrade() else {
                    return;
                };
                let Ok(mut cursor) = stream.state.try_lock() else {
                    wake = Instant::now() + WINDOW_IDLE;
                    continue;
                };
                let Some((expires, _)) = &cursor.idle else {
                    return;
                };
                if *expires <= Instant::now() {
                    *cursor = Cursor::default();
                    return;
                }
                wake = *expires;
            }
        });
        cursor.idle = Some((deadline, task));
    }

    fn read(
        &self,
        peer: &OwnerPeerClient,
        offset: u64,
        size: usize,
        cursor: &mut Cursor,
    ) -> PeerResult<Bytes> {
        let sequential = cursor.next.take() == Some(offset);
        if !sequential || (!cursor.unread.is_empty() && cursor.unread.len() < size) {
            // A seek or a changed request size can straddle the window.
            // Fetch the whole request together, never return a false short read.
            *cursor = Cursor::default();
        }
        if cursor.unread.is_empty() {
            let target = cursor.next_target();
            let length = self.length(offset, size, target);
            let pending = cursor.pending.take().filter(|p| p.length >= size);
            let data = if let Some(mut pending) = pending {
                let data = peer.runtime.block_on(async {
                    (&mut pending.task).await.map_err(|_| {
                        PeerError::coded(
                            afs_error::CLIENT_WORKER_FAILED,
                            "OwnerFiles prefetch task stopped",
                        )
                    })?
                })?;
                // EOF seen by a speculative RPC may have moved before demand.
                if data.len() < size {
                    return peer.runtime.block_on(peer.timed_read(
                        &self.grant,
                        &self.file,
                        offset,
                        size,
                    ));
                }
                data
            } else if sequential
                && length >= size
                && let Ok(permit) = WINDOWS.try_acquire()
            {
                peer.runtime
                    .block_on(peer.fetch_window(self, offset, length, permit))?
            } else {
                let data = peer.runtime.block_on(peer.timed_read(
                    &self.grant,
                    &self.file,
                    offset,
                    size,
                ))?;
                if data.len() == size {
                    cursor.next = offset.checked_add(size as u64);
                }
                return Ok(data);
            };
            if data.len() < size {
                return Ok(data);
            }
            cursor.window_len = data.len();
            cursor.unread = data;
            cursor.target = target;
        }
        let data = cursor.unread.split_to(size);
        cursor.next = offset.checked_add(size as u64);
        // Use the actual window after alignment and short reads. Exactly half waits.
        if cursor.unread.len() * 2 < cursor.window_len
            && cursor.pending.is_none()
            && let Some(start) = cursor
                .next
                .and_then(|n| n.checked_add(cursor.unread.len() as u64))
            && start < self.size
        {
            let length = self.length(start, size, cursor.next_target());
            if length >= size
                && let Ok(permit) = WINDOWS.try_acquire()
            {
                cursor.pending = Some(Pending {
                    length,
                    task: self
                        .runtime
                        .spawn(peer.fetch_window(self, start, length, permit)),
                });
            }
        }
        Ok(data)
    }
}

impl OwnerPeerClient {
    fn fetch_window(
        &self,
        stream: &ReadStream,
        offset: u64,
        length: usize,
        permit: SemaphorePermit<'static>,
    ) -> impl Future<Output = PeerResult<Bytes>> + Send + 'static + use<> {
        let read = self.timed_read(&stream.grant, &stream.file, offset, length);
        async move {
            let data = read.await?;
            Ok(Bytes::from_owner(Window {
                data,
                _permit: permit,
            }))
        }
    }

    pub(super) fn timed_read(
        &self,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        size: usize,
    ) -> impl Future<Output = PeerResult<Bytes>> + Send + 'static + use<> {
        let read = self.grpc_read(grant, file, offset, size);
        let metrics = self.metrics.clone();
        async move {
            let started = std::time::Instant::now();
            let result = read.await;
            if let Some(metrics) = metrics {
                metrics.observe("client", "read", started.elapsed());
            }
            result
        }
    }
}
