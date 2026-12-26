//! OwnerFiles client hooks for the optional HIXL body transport.

use super::{
    Backend, Channel, DataMode, FileAttributes, OwnerFilesClient, OwnerPeerClient, PeerError,
    PeerResult, RemoteFile, RootGrant, WriteOptions, owner_hixl, owner_hixl_write_unsupported,
    select,
};
use std::{ffi::OsStr, sync::Arc, time::Instant};

impl OwnerPeerClient {
    /// Serves eligible buffered opens of `home_node_id` with HIXL writes and read-ahead
    /// windows when the client selects HIXL.
    pub fn with_hixl(
        mut self,
        reader: Arc<owner_hixl::OwnerHixlReader>,
        home_node_id: String,
    ) -> Self {
        self.uncertain = reader.uncertain_files.clone();
        self.read_session = Some(Arc::new(owner_hixl::OwnerReadSession::new(
            reader,
            home_node_id,
        )));
        self
    }

    pub(super) fn hixl_read_session(&self) -> Option<&owner_hixl::OwnerReadSession> {
        self.read_session
            .as_deref()
            .filter(|_| select(self.data_mode, true, false) == Backend::Hixl)
    }

    // Only a fallback to a gRPC read advances the shared read cursor.
    fn hixl_control_client(&self) -> OwnerFilesClient<Channel> {
        OwnerFilesClient::new(self.channels.primary.clone())
    }

    pub(super) fn warm_body_transport(&self, grant: &RootGrant) {
        if let Some(hixl) = self.hixl_read_session() {
            hixl.warm(&self.runtime, &self.hixl_control_client(), grant);
        }
    }

    pub(super) fn before_body_open(
        &self,
        grant: &RootGrant,
        flags: i32,
    ) -> afs_error::Result<bool> {
        if self.data_mode == DataMode::Hixl && flags & libc::O_PATH == 0 {
            let session = self
                .hixl_read_session()
                .ok_or_else(owner_hixl_write_unsupported)?;
            let client = self.hixl_control_client();
            let write = flags & (libc::O_ACCMODE | libc::O_TRUNC) != libc::O_RDONLY;
            if session.bypass(&self.runtime, &client, grant, write)
                || ((write || flags & libc::O_DIRECT != 0)
                    && !session.ensure_session_for_open(&self.runtime, &client, grant, flags)?)
            {
                session.reader.event("open", "fallback");
                return Ok(false);
            }
        }
        // Reusing an inline OPEN reply does not dispatch a separate gRPC READ.
        Ok(match self.hixl_read_session() {
            Some(session) => session.allows_inline_open(flags),
            None => self.ordinary_backend() == Backend::Grpc,
        })
    }

    pub(super) fn body_opened(
        &self,
        grant: &RootGrant,
        path: &OsStr,
        handle: &[u8],
        identity: &[u8],
        flags: i32,
        snapshot: Option<&FileAttributes>,
    ) {
        if let Some(hixl) = self.hixl_read_session() {
            hixl.opened(grant, path, handle, identity, flags, snapshot);
        }
    }

    pub(super) fn bypass_hixl_read(&self, grant: &RootGrant, file: &RemoteFile) -> bool {
        let Some(session) = self.hixl_read_session() else {
            return false;
        };
        if session.bypass(&self.runtime, &self.hixl_control_client(), grant, false) {
            self.invalidate_owner_body(&file.identity.0);
            return true;
        }
        false
    }

    pub(super) fn try_hixl_read(
        &self,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> afs_error::Result<Option<usize>> {
        if let Some(hixl) = self.hixl_read_session() {
            match hixl.read(
                &self.runtime,
                &self.hixl_control_client(),
                grant,
                file,
                offset,
                &mut owner_hixl::ReadTarget::Borrowed(out),
            )? {
                owner_hixl::WindowRead::Done(read) => return Ok(Some(read)),
                owner_hixl::WindowRead::Fallback => {
                    hixl.reader.event("read", "fallback");
                    self.invalidate_owner_body(&file.identity.0);
                }
            }
        }
        Ok(None)
    }

    pub(super) fn try_hixl_reply(
        &self,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        size: usize,
    ) -> Option<afs_error::Result<prost::bytes::Bytes>> {
        let hixl = self.hixl_read_session()?;
        if size == 0 {
            return None;
        }
        let started = Instant::now();
        if self.bypass_hixl_read(grant, file) {
            return Some(
                self.grpc_read(grant, file, offset, size, started)
                    .map_err(|error| error.0),
            );
        }
        if let Some(hit) = hixl.slice_window(
            &self.runtime,
            || Some(self.hixl_control_client()),
            grant,
            file,
            offset,
            size,
        ) {
            return Some(Ok(hit));
        }
        Some((|| {
            // Keep OPEN-prefetch precedence on a miss, including Auto mode.
            if let Some(data) =
                self.with_prefetched_read(file, offset, size, prost::bytes::Bytes::copy_from_slice)?
            {
                return Ok(data);
            }
            let mut bytes = prost::bytes::Bytes::new();
            let result = hixl.read(
                &self.runtime,
                &self.hixl_control_client(),
                grant,
                file,
                offset,
                &mut owner_hixl::ReadTarget::Reply {
                    size,
                    bytes: &mut bytes,
                },
            )?;
            match result {
                owner_hixl::WindowRead::Done(_) => Ok(bytes),
                owner_hixl::WindowRead::Fallback => {
                    hixl.reader.event("read", "fallback");
                    self.invalidate_owner_body(&file.identity.0);
                    self.grpc_read(grant, file, offset, size, started)
                        .map_err(|error| error.0)
                }
            }
        })())
    }

    pub(super) fn try_hixl_write(
        &self,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
        write_id: &str,
    ) -> PeerResult<Option<usize>> {
        if !data.is_empty()
            && let Some(session) = self.hixl_read_session()
            && session.is_buffered_writer(&file.handle)
        {
            if session.bypass(&self.runtime, &self.hixl_control_client(), grant, true) {
                return self.allow_grpc_write(file);
            }
            match session.write(
                &self.runtime,
                &self.hixl_control_client(),
                grant,
                file,
                offset,
                data,
                options,
                write_id,
            ) {
                Ok(Some(written)) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_payload("client", "write", "hixl", written as u64);
                    }
                    return Ok(Some(written));
                }
                Ok(None) => {
                    session.reader.event("write", "fallback");
                    return self.allow_grpc_write(file);
                }
                Err(error) => {
                    if error.code() != afs_error::NODE_OWNER_WRITE_UNKNOWN {
                        self.invalidate_owner_body(&file.identity.0);
                    }
                    return Err(PeerError(error));
                }
            }
        }
        if !data.is_empty() && self.data_mode == DataMode::Hixl {
            return Err(PeerError(owner_hixl_write_unsupported()));
        }
        Ok(None)
    }

    // The VFS owns handle-level sticky write errors. This cache fence is
    // file-wide and must forbid a cross-transport retry, not unrelated new
    // HIXL writes after recovery has released the original ticket.
    fn allow_grpc_write(&self, file: &RemoteFile) -> PeerResult<Option<usize>> {
        if self.uncertain.contains(
            &file.owner_node_id,
            &file.owner_session_id,
            &file.identity.0,
        ) {
            return Err(PeerError::coded(
                afs_error::NODE_OWNER_WRITE_UNKNOWN,
                "OwnerFs previous write is unresolved",
            ));
        }
        Ok(None)
    }

    pub(super) fn grpc_write(
        &self,
        request: afs_protocol::node_data::OwnerWriteRequest,
        started: Instant,
    ) -> PeerResult<afs_protocol::node_data::OwnerWriteReply> {
        use super::{owner_dispatched_write_status, request_with_current_context};
        let mut client = self.cloned_client()?;
        self.runtime.block_on(async move {
            if request.write_id.is_empty() {
                return client
                    .write(request_with_current_context(request))
                    .await
                    .map_err(owner_dispatched_write_status)
                    .map(|reply| reply.into_inner());
            }
            let deadline = tokio::time::Instant::from_std(started) + self.timeout;
            let query = afs_protocol::node_data::OwnerQueryWriteResultRequest {
                access: request.access.clone(),
                handle: request.handle.clone(),
                offset: request.offset,
                length: request.length,
                kill_suidgid: request.kill_suidgid,
                write_id: request.write_id.clone(),
                data_checksum: request.data_checksum.clone(),
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(PeerError::coded(
                    afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_TIMEOUT,
                    "OwnerFiles fallback deadline expired before Write",
                ));
            }
            let mut command = request_with_current_context(request);
            command.set_timeout(remaining);
            let result = tokio::time::timeout_at(deadline, client.write(command))
                .await
                .unwrap_or_else(|_| {
                    Err(tonic::Status::deadline_exceeded(
                        "OwnerFiles fallback Write timed out",
                    ))
                })
                .map_err(owner_dispatched_write_status);
            match result {
                Ok(reply) => Ok(reply.into_inner()),
                Err(error)
                    if error.code() == afs_error::NODE_OWNER_WRITE_UNKNOWN
                        && tokio::time::Instant::now() < deadline =>
                {
                    // A read-only lookup cannot start a write. A missing or pending
                    // receipt never proves that a lost reply preceded file mutation.
                    match tokio::time::timeout_at(
                        deadline,
                        client.query_write_result(request_with_current_context(query)),
                    )
                    .await
                    {
                        Ok(Ok(reply)) => Ok(reply.into_inner()),
                        _ => Err(error),
                    }
                }
                Err(error) => Err(error),
            }
        })
    }

    pub(super) fn body_released(&self, handle: &[u8]) {
        if let Some(hixl) = &self.read_session {
            if hixl.is_buffered_writer(handle) {
                hixl.release_write_window(&self.runtime, handle);
            }
            hixl.released(handle);
        }
    }
}
