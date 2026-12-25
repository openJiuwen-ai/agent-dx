//! Rust wrappers for the optional ABI 1 HIXL async READ extension.
use std::time::Duration;

use super::{
    ERR_BYTES, ErrorBuffer, MAX_BATCH_WINDOWS, NativeCallError, NativeReadTiming,
    NativeTransferWindow, RealNative, batch_descriptors, native_not_initialized, native_peer,
};

impl RealNative {
    pub(super) fn submit_async_read(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        timeout_ms: u32,
    ) -> Result<u64, NativeCallError> {
        let api = self.api.async_read()?;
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
    pub(super) fn poll_async_read(
        &mut self,
        id: u64,
        addresses: &mut [u64],
    ) -> Result<Option<NativeReadTiming>, NativeCallError> {
        let api = self.api.async_read().map_err(mark_accepted)?;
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
        finish_poll(complete, scratch, addresses, sdk_transfer_ns)
    }
}

fn finish_poll(
    complete: u32,
    scratch: &[u64],
    addresses: &mut [u64],
    sdk_transfer_ns: u64,
) -> Result<Option<NativeReadTiming>, NativeCallError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn async_read_publishes_only_valid_completed_addresses() {
        let mut addresses = [11, 12];
        assert_eq!(finish_poll(0, &[21, 22], &mut addresses, 42).unwrap(), None);
        for (flag, scratch) in [(2, [21, 22]), (1, [21, 0])] {
            let error = finish_poll(flag, &scratch, &mut addresses, 42).unwrap_err();
            assert!(error.accepted);
        }
        assert_eq!(addresses, [11, 12]);
        let timing = finish_poll(1, &[21, 22], &mut addresses, 42)
            .unwrap()
            .unwrap();
        assert_eq!(timing.sdk_transfer, Some(Duration::from_nanos(42)));
        assert_eq!(addresses, [21, 22]);
    }
}
