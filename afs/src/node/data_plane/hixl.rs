//! HIXL batch transfers, export ownership and slot integrity.

mod export;
mod metrics;

use afs_transport::hixl::{
    EngineInfo, HixlError, HixlErrorKind, HixlReadOutcome, HixlRuntime, HixlRuntimeGroup,
    TransferRole,
};
pub(crate) use export::{ExportProvider, PendingExport, runtime_export_provider};
pub use metrics::HixlMetrics;
pub(crate) use metrics::{Operation, observe_optional};
use std::sync::Arc;
use std::time::Instant;

/// The synchronous snapshot profile reserves at most eight slots and 32 MiB per request.
pub(crate) fn snapshot_profile_limit(slot_bytes: usize, slots: usize) -> usize {
    slot_bytes
        .saturating_mul(slots.min(8))
        .min(32 * 1024 * 1024)
}

pub(crate) fn runtime_error(error: HixlError) -> afs_error::Error {
    let code = match error.kind {
        HixlErrorKind::Unsupported => afs_error::NODE_TRANSFER_UNSUPPORTED,
        HixlErrorKind::InvalidArgument => afs_error::NODE_TRANSFER_INVALID,
        HixlErrorKind::ResourceExhausted => afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
        HixlErrorKind::DeadlineExceeded => afs_error::IO_TIMEOUT,
        HixlErrorKind::EnginePoisoned | HixlErrorKind::ShutdownIncomplete => {
            afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE
        }
        HixlErrorKind::Internal => afs_error::NODE_TRANSFER_INTERNAL,
        HixlErrorKind::InvalidState | HixlErrorKind::NativeFailure => {
            afs_error::NODE_TRANSFER_UNAVAILABLE
        }
    };
    afs_error::Error::coded(code, error.to_string())
}

/// Native calls are the only replaceable boundary in the reader control path.
pub(crate) trait TransferLane: Send + Sync {
    fn connect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError>;
    /// Allocates the private output for one native multi-window batch.
    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError>;
    /// Submits every window through one native SDK batch call and returns the
    /// filled output after all slots have been copied.
    fn read_batch_timed_into(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        output: Vec<u8>,
        deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError>;

    /// # Safety
    /// The caller owns the initialized source reservation on this lane. No borrow or
    /// writer may access it in flight. On uncertain completion it must never be reused.
    unsafe fn write_export(
        &self,
        _peer: &str,
        _id: u64,
        _generation: u64,
        _window: (u64, usize),
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        Err(HixlError {
            phase: afs_transport::hixl::HixlPhase::WriteBatch,
            native_status: None,
            kind: HixlErrorKind::Unsupported,
            message: "registered-source WRITE unsupported".into(),
            read_may_be_in_flight: false,
        })
    }

    /// # Safety
    /// As for `write_export`, all source reservations must remain exclusive and pinned
    /// until definite completion, including when only a prefix is transferred.
    unsafe fn write_exports(
        &self,
        _peer: &str,
        _windows: &[(u64, u64, u64, usize)],
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        Err(HixlError {
            phase: afs_transport::hixl::HixlPhase::WriteBatch,
            native_status: None,
            kind: HixlErrorKind::Unsupported,
            message: "registered multi-source WRITE unsupported".into(),
            read_may_be_in_flight: false,
        })
    }

    /// Completes a native WRITE into the peer's still-reserved windows.
    fn write_batch(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HixlError>;
}

/// The engine view the reader uses; windows and batches share one implementation.
pub(crate) trait TransferRuntime: Send + Sync {
    fn info(&self) -> EngineInfo;
    fn infos(&self) -> Vec<EngineInfo>;
    fn lane_count(&self) -> usize;
    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>>;
}

impl TransferRuntime for HixlRuntimeGroup {
    fn info(&self) -> EngineInfo {
        self.info()
    }

    fn infos(&self) -> Vec<EngineInfo> {
        self.infos()
    }

    fn lane_count(&self) -> usize {
        self.len()
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        self.lane(lane)
            .map(|runtime| runtime as Arc<dyn TransferLane>)
    }
}

impl TransferLane for HixlRuntime {
    unsafe fn write_exports(
        &self,
        peer: &str,
        windows: &[(u64, u64, u64, usize)],
        deadline: Instant,
    ) -> Result<(), HixlError> {
        // SAFETY: the caller upholds the reservation ownership/completion contract above.
        unsafe { HixlRuntime::write_exports(self, peer, windows, deadline) }
    }

    unsafe fn write_export(
        &self,
        peer: &str,
        id: u64,
        generation: u64,
        window: (u64, usize),
        deadline: Instant,
    ) -> Result<(), HixlError> {
        // SAFETY: the TransferLane caller retains exclusive ownership until this synchronous call completes.
        unsafe { HixlRuntime::write_export(self, peer, id, generation, window, deadline) }
    }

    fn connect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        HixlRuntime::connect(self, peer, deadline)
    }

    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError> {
        HixlRuntime::prepare_read_batch_buffer(self, length)
    }

    fn read_batch_timed_into(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        output: Vec<u8>,
        deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError> {
        self.read_batch_timed_into(role, peer, windows, output, deadline)
    }

    fn write_batch(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HixlError> {
        HixlRuntime::write_batch(self, role, peer, windows, bytes, deadline)
    }
}

/// Digest of one HIXL slot, negotiated per session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotChecksum {
    Blake3,
    Crc32c,
}

impl SlotChecksum {
    /// Byte length of one slot digest.
    pub(crate) fn len(self) -> usize {
        match self {
            Self::Blake3 => blake3::OUT_LEN,
            Self::Crc32c => std::mem::size_of::<u32>(),
        }
    }

    pub(crate) fn digest(self, bytes: &[u8]) -> Vec<u8> {
        match self {
            Self::Blake3 => blake3::hash(bytes).as_bytes().to_vec(),
            Self::Crc32c => super::checksum::checksum(bytes).to_le_bytes().to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn snapshot_profile_caps_both_slot_count_and_wire_bytes() {
        let mib = 1024 * 1024;
        assert_eq!(super::snapshot_profile_limit(mib, 2), 2 * mib);
        assert_eq!(super::snapshot_profile_limit(mib, 12), 8 * mib);
        assert_eq!(super::snapshot_profile_limit(8 * mib, 8), 32 * mib);
    }
}
