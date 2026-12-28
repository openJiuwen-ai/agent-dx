//! HIXL batch transfers, export ownership and slot integrity.

mod export;
mod metrics;

use afs_transport::hixl::{
    EngineInfo, HixlError, HixlErrorKind, HixlReadOutcome, HixlReadTiming, HixlRuntime,
    HixlRuntimeGroup,
};
pub(crate) use export::{ExportProvider, PendingExport, runtime_export_provider};
pub use metrics::HixlMetrics;
pub(crate) use metrics::{Operation, observe_optional};
use prost::bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use tokio::sync::OwnedSemaphorePermit;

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
    fn disconnect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError>;
    /// Allocates the private output for one native multi-window batch.
    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError>;
    /// Submits every window through one native SDK batch call and returns the
    /// filled output after all slots have been copied.
    fn read_batch_timed_into(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        output: Vec<u8>,
        deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError>;

    /// Keeps the completed direct slots alive instead of copying their payload.
    fn read_pinned(
        self: Arc<Self>,
        peer: &str,
        windows: &[(u64, usize)],
        deadline: Instant,
    ) -> Result<(Vec<Bytes>, HixlReadTiming), HixlError>;

    /// Completes a native WRITE into the peer's still-reserved windows.
    fn write_batch(
        &self,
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
    fn lane_running(&self, index: usize) -> bool {
        index < self.lane_count()
    }
    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>>;
    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError>;
    fn quarantine(&self) -> Result<(), HixlError>;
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

    fn lane_running(&self, index: usize) -> bool {
        self.lane(index)
            .is_some_and(|lane| lane.status().state == afs_transport::hixl::RuntimeState::Running)
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        self.lane(lane)
            .map(|runtime| runtime as Arc<dyn TransferLane>)
    }

    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError> {
        self.quarantine_lane(lane)
    }

    fn quarantine(&self) -> Result<(), HixlError> {
        self.quarantine()
    }
}

impl TransferLane for HixlRuntime {
    fn disconnect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        HixlRuntime::disconnect(self, peer, deadline)
    }

    fn connect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        HixlRuntime::connect(self, peer, deadline)
    }

    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError> {
        HixlRuntime::prepare_read_batch_buffer(self, length)
    }

    fn read_batch_timed_into(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        output: Vec<u8>,
        deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError> {
        self.read_batch_timed_into(peer, windows, output, deadline)
    }

    fn read_pinned(
        self: Arc<Self>,
        peer: &str,
        windows: &[(u64, usize)],
        deadline: Instant,
    ) -> Result<(Vec<Bytes>, HixlReadTiming), HixlError> {
        let (slots, timing) = self.read_pinned_batch(peer, windows, deadline)?;
        Ok((slots.into_iter().map(Bytes::from_owner).collect(), timing))
    }

    fn write_batch(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HixlError> {
        HixlRuntime::write_batch(self, peer, windows, bytes, deadline)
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

    fn matches(self, bytes: &[u8], expected: &[u8]) -> bool {
        match self {
            Self::Blake3 => blake3::hash(bytes).as_bytes() == expected,
            Self::Crc32c => super::checksum::checksum(bytes).to_le_bytes() == expected,
        }
    }

    pub(crate) fn digest(self, bytes: &[u8]) -> Vec<u8> {
        match self {
            Self::Blake3 => blake3::hash(bytes).as_bytes().to_vec(),
            Self::Crc32c => super::checksum::checksum(bytes).to_le_bytes().to_vec(),
        }
    }
}

/// A native READ left uncertain: it may still be in flight on the device.
fn uncertain_read(error: &HixlError) -> bool {
    error.read_may_be_in_flight
        || matches!(
            error.kind,
            HixlErrorKind::EnginePoisoned | HixlErrorKind::ShutdownIncomplete
        )
}

pub(crate) struct ReadWindow {
    pub address: u64,
    pub length: u64,
    pub checksum: Vec<u8>,
}

pub(crate) fn checked_slot_length(
    address: u64,
    generation: u64,
    length: u64,
    digest_bytes: usize,
    capacity: usize,
    checksum: SlotChecksum,
) -> afs_error::Result<usize> {
    usize::try_from(length)
        .ok()
        .filter(|length| {
            address != 0
                && generation != 0
                && (1..=capacity).contains(length)
                && digest_bytes == checksum.len()
        })
        .filter(|_| address.checked_add(length).is_some())
        .ok_or_else(|| protocol_error("HIXL slot descriptor is invalid"))
}

pub(crate) enum Completion {
    NotSubmitted,
    Completed,
    Unknown,
}

pub(crate) struct ReadFailure {
    pub error: afs_error::Error,
    pub completion: Completion,
    pub reuse_session: bool,
}

impl ReadFailure {
    fn before_submit(error: afs_error::Error) -> Self {
        Self {
            error,
            completion: Completion::NotSubmitted,
            reuse_session: true,
        }
    }

    fn after_completion(error: afs_error::Error) -> Self {
        Self {
            error,
            completion: Completion::Completed,
            reuse_session: false,
        }
    }
}

fn protocol_error(message: &'static str) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_PROTOCOL_VIOLATION, message)
}

fn worker_error(error: tokio::task::JoinError) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, error.to_string())
}

async fn quarantine_lane(runtime: &Arc<dyn TransferRuntime>, lane: usize) {
    let runtime = runtime.clone();
    let _ = tokio::task::spawn_blocking(move || runtime.quarantine_lane(lane)).await;
}

/// The native slot owners must drop before returning either admission permit.
pub(crate) enum ReadBody {
    Copied(Vec<u8>),
    Pinned {
        parts: Vec<Bytes>,
        receive: OwnedSemaphorePermit,
        retention: OwnedSemaphorePermit,
    },
}

/// The caller must let the owned operation finish if it stops waiting.
/// Native completion is reported separately from checksum validation.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_batch(
    runtime: &Arc<dyn TransferRuntime>,
    receive_permits: &[Arc<tokio::sync::Semaphore>],
    retention: Option<Arc<tokio::sync::Semaphore>>,
    metrics: Option<&HixlMetrics>,
    lane_id: usize,
    engine: String,
    slots: Vec<ReadWindow>,
    checksum: SlotChecksum,
    deadline: Instant,
) -> Result<ReadBody, ReadFailure> {
    let bad_length = || ReadFailure::before_submit(protocol_error("HIXL read length overflow"));
    let windows = slots
        .iter()
        .map(|slot| {
            usize::try_from(slot.length)
                .map(|length| (slot.address, length))
                .map_err(|_| bad_length())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let read = windows
        .iter()
        .try_fold(0_usize, |total, (_, length)| total.checked_add(*length))
        .ok_or_else(bad_length)?;
    let native = runtime
        .lane(lane_id)
        .ok_or_else(|| ReadFailure::before_submit(protocol_error("HIXL local lane disappeared")))?;
    // Charge only the descriptors actually returned by Home. Waiting here
    // never blocks the ACL owner that must process completed slot releases.
    let permits = receive_permits.get(lane_id).ok_or_else(|| {
        ReadFailure::before_submit(protocol_error("HIXL receive pool disappeared"))
    })?;
    let count = u32::try_from(windows.len()).map_err(|_| bad_length())?;
    let started = Instant::now();
    let acquired =
        tokio::time::timeout_at(deadline.into(), permits.clone().acquire_many_owned(count)).await;
    observe_optional(
        metrics,
        Operation::ReceiveSlotWait,
        started.elapsed(),
        matches!(acquired, Ok(Ok(_))),
    );
    let permit = acquired
        .map_err(|_| {
            ReadFailure::before_submit(afs_error::Error::coded(
                afs_error::CLIENT_DEADLINE_EXCEEDED,
                "HIXL receive slot admission timed out",
            ))
        })?
        .map_err(|_| ReadFailure::before_submit(protocol_error("HIXL receive pool closed")))?;
    enum TransferError {
        Native(HixlError),
        Completed(HixlError),
    }
    enum Target {
        Retain(Arc<tokio::sync::Semaphore>),
        Copy(Vec<u8>),
    }
    let target = match retention {
        Some(retention) => Target::Retain(retention),
        None => Target::Copy(
            native
                .prepare_read_batch_buffer(read)
                .map_err(|error| ReadFailure::before_submit(runtime_error(error)))?,
        ),
    };
    let started = Instant::now();
    let transfer = tokio::task::spawn_blocking(move || {
        // Detached waiters must not release admission while DMA is active.
        match target {
            Target::Retain(pool) => {
                let (parts, mut timing) = native
                    .clone()
                    .read_pinned(&engine, &windows, deadline)
                    .map_err(TransferError::Native)?;
                // As with push replies, only completed batches compete for cache space.
                // Never wait for an old reply to drop while holding receive admission.
                let Ok(retention) = pool.try_acquire_many_owned(count) else {
                    let mut output = native
                        .prepare_read_batch_buffer(read)
                        .map_err(TransferError::Completed)?;
                    let copy_started = Instant::now();
                    for part in &parts {
                        output.extend_from_slice(part);
                    }
                    timing.output_copy = Some(copy_started.elapsed());
                    drop(parts);
                    drop(permit);
                    return Ok((ReadBody::Copied(output), timing));
                };
                Ok((
                    ReadBody::Pinned {
                        parts,
                        receive: permit,
                        retention,
                    },
                    timing,
                ))
            }
            Target::Copy(buffer) => {
                let outcome = native
                    .read_batch_timed_into(&engine, &windows, buffer, deadline)
                    .map_err(TransferError::Native)?;
                drop(permit);
                Ok::<_, TransferError>((ReadBody::Copied(outcome.bytes), outcome.timing))
            }
        }
    })
    .await;
    let elapsed = started.elapsed();
    let (body, timing) = match transfer {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(TransferError::Completed(error))) => {
            observe_optional(metrics, Operation::Read, elapsed, false);
            return Err(ReadFailure::after_completion(runtime_error(error)));
        }
        Ok(Err(TransferError::Native(error))) => {
            observe_optional(metrics, Operation::Read, elapsed, false);
            let uncertain = uncertain_read(&error);
            let completion = if error.read_may_be_in_flight {
                Completion::Unknown
            } else {
                Completion::NotSubmitted
            };
            if uncertain {
                quarantine_lane(runtime, lane_id).await;
            }
            let exhausted = !uncertain && error.kind == HixlErrorKind::ResourceExhausted;
            return Err(ReadFailure {
                error: runtime_error(error),
                completion,
                reuse_session: exhausted,
            });
        }
        Err(error) => {
            observe_optional(metrics, Operation::Read, elapsed, false);
            quarantine_lane(runtime, lane_id).await;
            return Err(ReadFailure {
                error: worker_error(error),
                completion: Completion::Unknown,
                reuse_session: false,
            });
        }
    };
    observe_optional(metrics, Operation::Read, elapsed, true);
    if let Some(metrics) = metrics {
        metrics.observe_lane_read(lane_id, elapsed, true);
        metrics.observe_read_timing(&timing);
        metrics.observe_native_batch(slots.len(), read);
    }
    let started = Instant::now();
    let (bytes, validated) = tokio::task::spawn_blocking(move || {
        let validated = match &body {
            ReadBody::Copied(bytes) => {
                bytes.len() == read && validate_slots(&slots, bytes, checksum)
            }
            ReadBody::Pinned { parts, .. } => {
                parts.len() == slots.len()
                    && validate_ranges(parts.len(), |i| {
                        let slot = &slots[i];
                        let part = &parts[i];
                        part.len() as u64 == slot.length && checksum.matches(part, &slot.checksum)
                    })
            }
        };
        (body, validated)
    })
    .await
    .map_err(|error| ReadFailure::after_completion(worker_error(error)))?;
    observe_optional(metrics, Operation::Validate, started.elapsed(), validated);
    if !validated {
        return Err(ReadFailure::after_completion(afs_error::Error::coded(
            afs_error::NODE_TRANSFER_CORRUPT_DATA,
            "HIXL slot checksum differs",
        )));
    }
    if let Some(metrics) = metrics {
        metrics.record_validated_bytes(read as u64);
        metrics.record_lane_validated_bytes(lane_id, read as u64);
    }
    Ok(bytes)
}

/// Verifies every slot digest on the shared bounded hash pool.
fn validate_slots(slots: &[ReadWindow], bytes: &[u8], checksum: SlotChecksum) -> bool {
    let mut ranges = Vec::with_capacity(slots.len());
    let mut offset = 0_usize;
    for slot in slots {
        let Ok(length) = usize::try_from(slot.length) else {
            return false;
        };
        let Some(end) = offset.checked_add(length) else {
            return false;
        };
        let Some(data) = bytes.get(offset..end) else {
            return false;
        };
        ranges.push((data, slot.checksum.as_slice()));
        offset = end;
    }
    if offset != bytes.len() {
        return false;
    }
    validate_ranges(ranges.len(), |i| checksum.matches(ranges[i].0, ranges[i].1))
}

fn validate_ranges(count: usize, matches: impl Fn(usize) -> bool + Sync) -> bool {
    let valid = AtomicBool::new(true);
    let check = |index: usize| {
        if !matches(index) {
            valid.store(false, Ordering::Release);
        }
    };
    match validation_pool() {
        Some(pool) if count > 1 => pool.install(|| {
            rayon_core::scope(|scope| {
                for index in 0..count {
                    scope.spawn(move |_| check(index));
                }
            });
        }),
        _ => (0..count).for_each(check),
    }
    valid.load(Ordering::Acquire)
}

/// Bounded hash pool for native window verification. Every window is hashed
/// independently, so a group completes in roughly one window's hash time
/// instead of the sum of its windows.
fn validation_pool() -> Option<&'static rayon_core::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon_core::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map_or(4, |parallel| parallel.get())
            .clamp(1, 8);
        rayon_core::ThreadPoolBuilder::new()
            .num_threads(workers)
            .thread_name(|index| format!("afs-hixl-validate-{index}"))
            .build()
            .ok()
    })
    .as_ref()
}

#[cfg(test)]
mod tests {
    use super::{SlotChecksum, checked_slot_length};

    #[test]
    fn invalid_slot_ranges_never_reach_the_native_read() {
        let crc = SlotChecksum::Crc32c;
        assert_eq!(
            checked_slot_length(4096, 1, 4096, 4, 4096, crc).unwrap(),
            4096
        );
        for (address, generation, length, digest_bytes) in [
            (0, 1, 4096, 4),
            (4096, 0, 4096, 4),
            (4096, 1, 0, 4),
            (4096, 1, 4097, 4),
            (4096, 1, 4096, 32),
            (u64::MAX, 1, 1, 4),
        ] {
            let error = checked_slot_length(address, generation, length, digest_bytes, 4096, crc)
                .unwrap_err();
            assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
        }
    }
}
