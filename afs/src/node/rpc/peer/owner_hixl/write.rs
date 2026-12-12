//! Writer-side orchestration of one Home-initiated pull per logical write.

use super::reverse::{ReverseRequest, ReverseWrite, reverse_write_reply_error};
use super::{LeaseUse, OwnerHixlReader, OwnerReadSession, remaining};
use crate::config::DataMode;
use crate::node::rpc::peer::{OwnerRuntime, file_handle, root_access};
use crate::node::vfs::ownerfs::{
    files::RemoteFile, remote::write_was_not_executed, root::RootGrant,
};
use crate::node::vfs::types::WriteOptions;
use afs_protocol::node_data::{OwnerHandle, RootAccess, owner_files_client::OwnerFilesClient};
use afs_tracing::Instrument;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;
use tonic::transport::Channel;

impl OwnerReadSession {
    /// Confirms a usable session before sending a potentially truncating Open.
    pub(in crate::node::rpc::peer) fn ensure_session_for_open(
        &self,
        runtime: &OwnerRuntime,
        client: &OwnerFilesClient<Channel>,
        grant: &RootGrant,
    ) -> afs_error::Result<()> {
        if !self.reader.policy.buffered_writes {
            return Err(crate::node::rpc::peer::owner_hixl_write_unsupported());
        }
        let access = root_access(grant);
        let deadline = self.reader.operation_deadline()?;
        runtime.block_on(async {
            self.reader
                .acquire(&self.home, client, &access, deadline)
                .await?
                .filter(|lease| {
                    lease.session.reply.reverse_writes
                        && lease.session.reply.buffered_write_supported
                })
                .map(|_| ())
                .ok_or_else(crate::node::rpc::peer::owner_hixl_write_unsupported)
        })
    }

    /// `None` permits another body transport. After publication, do not fall back.
    // Keep the peer call aligned with RemoteFiles::write_with_options.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::node::rpc::peer) fn write(
        &self,
        runtime: &OwnerRuntime,
        client: &OwnerFilesClient<Channel>,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> afs_error::Result<Option<usize>> {
        let policy = &self.reader.policy;
        if !policy.buffered_writes
            || data.is_empty()
            || (policy.mode == DataMode::Auto && data.len() < policy.min_write_bytes)
        {
            return Ok(None);
        }
        let reader = self.reader.clone();
        let request = WriteRequest {
            home: self.home.clone(),
            client: client.clone(),
            access: root_access(grant),
            handle: file_handle(file),
            offset,
            bytes: data.to_vec(),
            options,
            deadline: reader.operation_deadline()?,
        };
        // Keep the owned request alive even if the caller stops waiting.
        let span = afs_tracing::tracing::Span::current();
        let deadline = request.deadline;
        let dispatch = Arc::new(WriteDispatch::default());
        let result = runtime.block_on(async {
            remaining(deadline)?;
            let worker = tokio::spawn(
                reader
                    .write_inner(request, dispatch.clone())
                    .instrument(span),
            );
            match tokio::time::timeout_at(deadline.into(), worker).await {
                Ok(result) => result.map_err(write_worker_error)?,
                Err(_) => Err(write_deadline_expired()),
            }
        });
        result.map_err(|error| {
            if dispatch.stop_or_dispatched() {
                reverse_write_reply_error(error)
            } else {
                before_dispatch_error(error)
            }
        })
    }
}

/// Serializes caller timeout with the only point that can dispatch file I/O.
#[derive(Default)]
pub(super) struct WriteDispatch(AtomicU8);

impl WriteDispatch {
    const PENDING: u8 = 0;
    const DISPATCHED: u8 = 1;
    const STOPPED: u8 = 2;

    pub(super) fn begin_reverse(&self, deadline: Instant) -> afs_error::Result<()> {
        remaining(deadline)?;
        self.begin_dispatch()
    }

    fn begin_dispatch(&self) -> afs_error::Result<()> {
        self.0
            .compare_exchange(
                Self::PENDING,
                Self::DISPATCHED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|_| write_deadline_expired())
    }

    fn stop_or_dispatched(&self) -> bool {
        self.0.compare_exchange(
            Self::PENDING,
            Self::STOPPED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) == Err(Self::DISPATCHED)
    }
}

fn write_deadline_expired() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "OwnerFs HIXL write deadline expired",
    )
}

struct WriteRequest {
    home: String,
    client: OwnerFilesClient<Channel>,
    access: RootAccess,
    handle: OwnerHandle,
    offset: u64,
    bytes: Vec<u8>,
    options: WriteOptions,
    deadline: Instant,
}

impl OwnerHixlReader {
    async fn write_inner(
        self: Arc<Self>,
        request: WriteRequest,
        dispatch: Arc<WriteDispatch>,
    ) -> afs_error::Result<Option<usize>> {
        let Some(mut lease) = self
            .acquire_for(
                &request.home,
                &request.client,
                &request.access,
                request.deadline,
                LeaseUse::Reverse,
            )
            .await?
        else {
            return Ok(None);
        };
        if !lease.session.reply.reverse_writes || !lease.session.reply.buffered_write_supported {
            return Ok(None);
        }
        let (_, _, slot_bytes, slots) = self.read_lane(&lease.session)?;
        let capacity = slot_bytes
            .saturating_mul(slots)
            .min(crate::node::storage::MAX_TRANSFER_BYTES);
        if request.bytes.len() > capacity {
            // Splitting could interleave appends or introduce partial side effects.
            return if self.policy.mode == DataMode::Auto {
                Ok(None)
            } else {
                Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                    "OwnerFs HIXL write exceeds one operation's lane capacity",
                ))
            };
        }
        let (count, _) = self
            .reverse_transfer(
                &mut lease,
                ReverseRequest {
                    access: &request.access,
                    handle: request.handle,
                    offset: request.offset,
                    length: request.bytes.len(),
                    snapshot_profile: false,
                    write: Some(ReverseWrite {
                        data: &request.bytes,
                        kill_suidgid: request.options.kill_suidgid,
                        dispatch: &dispatch,
                    }),
                    deadline: request.deadline,
                },
            )
            .await?;
        Ok(Some(count))
    }
}

/// No file mutation can occur before the pull request is dispatched.
fn before_dispatch_error(error: afs_error::Error) -> afs_error::Error {
    use afs_error::ErrorKind;

    if write_was_not_executed(&error) {
        return error;
    }
    let code = match error.kind() {
        ErrorKind::DeadlineExceeded => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_TIMEOUT,
        ErrorKind::Unavailable if error.code() != afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_UNAVAILABLE
        }
        ErrorKind::Cancelled => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_INTERRUPTED,
        ErrorKind::Internal | ErrorKind::DataLoss | ErrorKind::Unknown => {
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO
        }
        _ => return error,
    };
    afs_error::Error::coded(
        code,
        format!("OwnerFs HIXL write failed before dispatch: {error}"),
    )
}

fn write_worker_error(error: tokio::task::JoinError) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn reverse_dispatch_cannot_publish_after_the_waiter_stops() {
        let deadline = Instant::now() + Duration::from_secs(1);
        let stopped = WriteDispatch::default();
        assert!(!stopped.stop_or_dispatched());
        assert!(stopped.begin_reverse(deadline).is_err());

        let dispatched = WriteDispatch::default();
        dispatched.begin_reverse(deadline).unwrap();
        assert!(dispatched.stop_or_dispatched());

        let expired = WriteDispatch::default();
        assert!(expired.begin_reverse(Instant::now()).is_err());
        assert!(!expired.stop_or_dispatched());
    }

    #[test]
    fn staging_failure_does_not_fence_the_file_handle() {
        let error = afs_error::Error::coded(
            afs_error::CLIENT_PROTOCOL_VIOLATION,
            "invalid Writer export slot",
        );
        let error = before_dispatch_error(error);
        assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO);
        assert_eq!(crate::error::errno(&error), libc::EIO);
    }
}
