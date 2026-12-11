//! Rust wrappers for the optional HIXL async READ extension.
use std::time::Duration;

use super::{
    ERR_BYTES, ErrorBuffer, MAX_BATCH_WINDOWS, NativeCallError, NativeReadTiming,
    NativeTransferWindow, RealNative, batch_descriptors, ffi, native_not_initialized, native_peer,
};

impl RealNative {
    pub(super) fn async_submit_write(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        data: &[u8],
        timeout: u32,
    ) -> Result<u64, NativeCallError> {
        let api = ffi::write_api()?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let peer = native_peer(peer)?;
        let windows = batch_descriptors(windows)?;
        let (mut id, mut started) = (0, 0);
        let mut error = ErrorBuffer::default();
        // SAFETY: all slices live through submit; the bridge copies the payload and descriptors before return.
        let status = unsafe {
            (api.afs_hixl_submit_write)(
                handle.as_ptr(),
                peer.as_ptr(),
                windows.as_ptr(),
                windows.len(),
                data.as_ptr(),
                data.len(),
                timeout,
                &mut id,
                &mut started,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, started != 0 || id != 0)?;
        if started != 1 || id == 0 {
            return Err(accepted_error("invalid async WRITE submit result"));
        }
        Ok(id)
    }

    pub(super) fn async_poll_write(&mut self, id: u64) -> Result<bool, NativeCallError> {
        let api = ffi::write_api().map_err(mark_accepted)?;
        let handle = self
            .handle
            .ok_or_else(|| mark_accepted(native_not_initialized()))?;
        let mut done = u32::MAX;
        let mut error = ErrorBuffer::default();
        // SAFETY: owner-thread runtime, native-issued id, and writable outputs live through this call.
        let status = unsafe {
            (api.afs_hixl_poll_write)(handle.as_ptr(), id, &mut done, error.ptr(), ERR_BYTES)
        };
        error.check_status(status, true)?;
        match done {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(accepted_error("invalid async WRITE completion flag")),
        }
    }

    /// Return the native request ID or report whether dispatch may have started.
    pub(super) fn async_submit(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        timeout_ms: u32,
    ) -> Result<u64, NativeCallError> {
        let api = ffi::async_api()?;
        let peer = native_peer(peer)?;
        let descriptors = batch_descriptors(windows)?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        let mut request_id = 0;
        let mut dispatch_started = 0;
        // SAFETY: the owner thread owns the runtime. The peer, descriptors and
        // outputs stay live until submit returns; native retains its own request state.
        let status = unsafe {
            (api.afs_hixl_submit_read)(
                handle.as_ptr(),
                peer.as_ptr(),
                descriptors.as_ptr(),
                descriptors.len(),
                timeout_ms,
                &mut request_id,
                &mut dispatch_started,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, dispatch_started != 0 || request_id != 0)?;
        if request_id == 0 || dispatch_started != 1 {
            return Err(accepted_error(format!(
                "native HIXL async submit returned invalid request id {request_id} or dispatch flag \
                 {dispatch_started}"
            )));
        }
        Ok(request_id)
    }

    /// Publish addresses only on completion. Any failure leaves the request uncertain.
    pub(super) fn async_poll(
        &mut self,
        id: u64,
        addresses: &mut [u64],
    ) -> Result<Option<NativeReadTiming>, NativeCallError> {
        let api = ffi::async_api().map_err(mark_accepted)?;
        let handle = self
            .handle
            .ok_or_else(|| mark_accepted(native_not_initialized()))?;
        if id == 0 || addresses.is_empty() || addresses.len() > MAX_BATCH_WINDOWS {
            return Err(accepted_error(
                "native HIXL async poll requires a valid request id and address count",
            ));
        }
        let mut scratch = [0_u64; MAX_BATCH_WINDOWS];
        let scratch = &mut scratch[..addresses.len()];
        let mut complete = u32::MAX;
        let mut sdk_transfer_ns = 0;
        let mut error = ErrorBuffer::default();
        // SAFETY: the owner thread owns the runtime, scratch holds `count`
        // writable addresses, and all outputs remain live for this poll call.
        let status = unsafe {
            (api.afs_hixl_poll_read)(
                handle.as_ptr(),
                id,
                scratch.as_mut_ptr(),
                scratch.len(),
                &mut complete,
                &mut sdk_transfer_ns,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, true)?;
        match complete {
            0 => Ok(None),
            1 => {
                if scratch
                    .iter()
                    .any(|&addr| addr == 0 || usize::try_from(addr).is_err())
                {
                    return Err(accepted_error(
                        "native HIXL async poll completed with an unusable slot address",
                    ));
                }
                addresses.copy_from_slice(scratch);
                Ok(Some(NativeReadTiming {
                    sdk_transfer: Some(Duration::from_nanos(sdk_transfer_ns)),
                }))
            }
            _ => Err(accepted_error(format!(
                "native HIXL async poll returned invalid completion flag {complete}"
            ))),
        }
    }
}

fn mark_accepted(mut error: NativeCallError) -> NativeCallError {
    error.accepted = true;
    error
}

fn accepted_error(message: impl Into<String>) -> NativeCallError {
    NativeCallError {
        status: None,
        message: message.into(),
        accepted: true,
    }
}
