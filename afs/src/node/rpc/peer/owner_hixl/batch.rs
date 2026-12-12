//! Reader-side OwnerFs HIXL directory batches.
//!
//! A batch is the Home content of several small files of one directory,
//! fetched through one `PushBatchHixl` and one Home native batch WRITE. Unlike a
//! window, a batch outlives the open that triggered it, so a file is served
//! from a batch only when the open reading it sees the identity, size, mtime
//! and ctime the batch recorded (close-to-open), and only while this node has
//! not written the file since the batch was requested. An open claims its
//! file's slice once and keeps it until release, like a window.

use super::reverse::{RemoteSlots, retry_reverse_rpc, reverse_checksum_mismatch};
use super::{BudgetLease, LeaseUse, OwnerHixlReader, WindowBudget, protocol_error, remaining};
use crate::node::data_plane::hixl::SlotChecksum;
use crate::node::vfs::ownerfs::OPEN_PREFETCH_LIMIT;
use afs_protocol::node_data::{
    OwnerPushBatchHixlReply, OwnerPushBatchHixlRequest, RootAccess,
    owner_files_client::OwnerFilesClient,
};
use prost::bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tonic::transport::Channel;

/// Resident batches of all directories may hold this many group sizes, or
/// half the host budget when that is more.
const BATCH_BUDGET_GROUPS: usize = 4;
const MAX_BATCHES_PER_PARENT: usize = 2;
const MAX_BATCH_PARENTS: usize = 256;
const MAX_INVALIDATED: usize = 4096;
/// A directory whose batch failed, or that has had nothing resident for this
/// long, may start a batch again on its next miss.
const PARENT_RETRY: Duration = Duration::from_secs(5);
/// A resident batch no open has claimed from for this long may make room for
/// another batch.
const BATCH_IDLE: Duration = Duration::from_secs(1);

/// The Home version an open or a batch saw.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FileVersion {
    pub(super) size: u64,
    pub(super) mtime_ns: u64,
    pub(super) ctime_ns: u64,
}

/// Where the file of an eligible open sits for batches.
pub(super) struct BatchRoute {
    /// Root and parent path: one directory of this Home.
    pub(super) parent: Vec<u8>,
    pub(super) parent_path: Vec<u8>,
    pub(super) name: Vec<u8>,
    pub(super) version: FileVersion,
    /// Auto below `min_file_bytes`: a batch or the ordinary path serves the
    /// file, never a window.
    pub(super) batch_only: bool,
}

/// What an open should do about its file after asking the store.
pub(super) enum Claim {
    /// The file's slice; it now belongs to the open. A lookahead names the
    /// batch to fetch next.
    Hit(Bytes, Option<Vec<u8>>),
    /// A batch of this directory that may hold the file is in flight.
    Wait(watch::Receiver<Option<afs_error::Result<()>>>),
    /// This open should start a batch at its own name.
    Start,
    Failed(afs_error::Error),
    Miss,
}

struct BatchSlice {
    bytes: Bytes,
    version: FileVersion,
    batch: u64,
}

struct PendingBatch {
    anchor: Vec<u8>,
    lookahead: bool,
    done: watch::Receiver<Option<afs_error::Result<()>>>,
}

struct ParentBatches {
    /// Where the newest batch stopped; a miss exactly here continues.
    next: Option<Vec<u8>>,
    pending: Option<PendingBatch>,
    retry_after: Option<Instant>,
    failure: Option<(Vec<u8>, afs_error::Error)>,
    /// A batch an open needed found no room; the next miss may start one.
    starved: bool,
    touched: Instant,
}

struct ResidentBatch {
    id: u64,
    parent: Vec<u8>,
    /// Where the batch starts; its directory resumes here when the batch is
    /// dropped before any claim.
    anchor: Vec<u8>,
    bytes: usize,
    claimed: usize,
    unclaimed: usize,
    next: Vec<u8>,
    /// The batch after this one has started.
    lookahead: bool,
    /// A lookahead fetched this batch before any open asked for it.
    speculative: bool,
    /// Landed or last claimed from.
    touched: Instant,
}

/// A batch request that holds its budget until the batch lands.
pub(super) struct BatchStart {
    done: watch::Sender<Option<afs_error::Result<()>>>,
    generation: u64,
    reserved: usize,
    lease: BudgetLease,
}

/// Identity, version and byte range of each file a batch packed.
pub(super) type PackedFiles = Vec<(Vec<u8>, FileVersion, Range<usize>)>;

/// Verified bytes of one batch and where each packed file sits in them.
pub(super) struct FetchedBatch {
    pub(super) bytes: Vec<u8>,
    pub(super) files: PackedFiles,
    pub(super) next: Vec<u8>,
}

pub(super) enum BatchFetched {
    Batch(FetchedBatch),
    /// Home explicitly lacks the batch capability; try the single-file path.
    Unavailable,
}

/// Per-Home batch state shared by every open of that Home.
#[derive(Default)]
pub(super) struct BatchStore {
    slices: HashMap<Vec<u8>, BatchSlice>,
    parents: HashMap<Vec<u8>, ParentBatches>,
    /// Least recently used first.
    resident: VecDeque<ResidentBatch>,
    /// Bytes of resident batches plus reservations of batches in flight.
    held: usize,
    next_id: u64,
    generation: u64,
    invalidated: HashMap<Vec<u8>, u64>,
    /// A batch requested before this generation lands empty.
    floor: u64,
}

impl BatchStore {
    pub(super) fn has_pending(&self, parent: &[u8]) -> bool {
        self.parents
            .get(parent)
            .is_some_and(|batches| batches.pending.is_some())
    }

    /// Claims the open's slice when its version matches, otherwise decides
    /// whether to wait for a batch in flight, start one or give up. Only a
    /// first touch of a directory, a miss exactly where the newest batch
    /// stopped, or a miss after a start found no room starts a batch.
    pub(super) fn claim(&mut self, identity: &[u8], route: &BatchRoute, may_start: bool) -> Claim {
        if let Some(slice) = self.slices.remove(identity) {
            if slice.version == route.version {
                let lookahead = self.account(slice.batch, slice.bytes.len(), true);
                return Claim::Hit(slice.bytes, lookahead);
            }
            self.account(slice.batch, 0, false);
        }
        let now = Instant::now();
        let has_resident = self
            .resident
            .iter()
            .any(|batch| batch.parent == route.parent);
        let Some(parent) = self.parents.get_mut(&route.parent) else {
            return if may_start { Claim::Start } else { Claim::Miss };
        };
        if let Some(pending) = &parent.pending {
            return if pending.anchor <= route.name {
                Claim::Wait(pending.done.clone())
            } else {
                Claim::Miss
            };
        }
        if parent.retry_after.is_some_and(|until| now < until) {
            if let Some((anchor, error)) = &parent.failure
                && *anchor <= route.name
            {
                return Claim::Failed(error.clone());
            }
            return Claim::Miss;
        }
        if !may_start {
            return Claim::Miss;
        }
        let idle = !has_resident && now.duration_since(parent.touched) >= PARENT_RETRY;
        if idle || parent.starved || parent.next.as_deref() == Some(route.name.as_slice()) {
            Claim::Start
        } else {
            Claim::Miss
        }
    }

    /// Counts one slice leaving the store. Once a quarter of a batch is
    /// claimed, every hit returns the anchor of the next batch until a
    /// lookahead there starts.
    fn account(&mut self, id: u64, claimed: usize, hit: bool) -> Option<Vec<u8>> {
        let index = self.resident.iter().position(|batch| batch.id == id)?;
        let mut batch = self.resident.remove(index)?;
        batch.unclaimed = batch.unclaimed.saturating_sub(1);
        batch.claimed = batch.claimed.saturating_add(claimed);
        if hit {
            batch.touched = Instant::now();
        }
        let lookahead = (hit
            && !batch.lookahead
            && !batch.next.is_empty()
            && batch.claimed.saturating_mul(4) >= batch.bytes)
            .then(|| batch.next.clone());
        if batch.unclaimed == 0 {
            self.held = self.held.saturating_sub(batch.bytes);
        } else {
            self.resident.push_back(batch);
        }
        lookahead
    }

    /// Registers a batch an open needs, of `parent` at `anchor`, within
    /// `cap` and the shared window budget. Room comes only from batches idle
    /// for [`BATCH_IDLE`] and lookaheads nothing has claimed from, so batches
    /// other directories are reading stay; a start without room is refused.
    pub(super) fn begin(
        &mut self,
        parent: &[u8],
        anchor: &[u8],
        reserve: usize,
        cap: usize,
        budget: &Arc<WindowBudget>,
    ) -> Option<BatchStart> {
        self.begin_at(parent, anchor, reserve, cap, budget, false, Instant::now())
    }

    /// Registers the lookahead after a batch of `parent` that stopped at
    /// `anchor`. It takes room only from idle batches.
    pub(super) fn begin_lookahead(
        &mut self,
        parent: &[u8],
        anchor: &[u8],
        reserve: usize,
        cap: usize,
        budget: &Arc<WindowBudget>,
    ) -> Option<BatchStart> {
        self.begin_at(parent, anchor, reserve, cap, budget, true, Instant::now())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn begin_at(
        &mut self,
        parent: &[u8],
        anchor: &[u8],
        reserve: usize,
        cap: usize,
        budget: &Arc<WindowBudget>,
        lookahead: bool,
        now: Instant,
    ) -> Option<BatchStart> {
        if let Some(state) = self.parents.get(parent)
            && (state.pending.is_some() || state.retry_after.is_some_and(|until| now < until))
        {
            return None;
        }
        if !self.parents.contains_key(parent) && self.parents.len() >= MAX_BATCH_PARENTS {
            let resident = &self.resident;
            self.parents.retain(|key, state| {
                state.pending.is_some()
                    || resident.iter().any(|batch| batch.parent == *key)
                    || now.duration_since(state.touched) < PARENT_RETRY
            });
            if self.parents.len() >= MAX_BATCH_PARENTS {
                return None;
            }
        }
        let lease = loop {
            if self.held.saturating_add(reserve) <= cap
                && let Some(lease) = budget.reserve(reserve)
            {
                break lease;
            }
            if !self.evict_for(now, !lookahead) {
                if !lookahead && let Some(state) = self.parents.get_mut(parent) {
                    state.starved = true;
                }
                return None;
            }
        };
        self.held = self.held.saturating_add(reserve);
        if lookahead
            && let Some(batch) = self
                .resident
                .iter_mut()
                .find(|batch| batch.parent == parent && batch.next == anchor)
        {
            batch.lookahead = true;
        }
        let (done, receiver) = watch::channel(None);
        let state = self
            .parents
            .entry(parent.to_vec())
            .or_insert_with(|| ParentBatches {
                next: None,
                pending: None,
                retry_after: None,
                failure: None,
                starved: false,
                touched: now,
            });
        state.touched = now;
        state.starved = false;
        state.pending = Some(PendingBatch {
            anchor: anchor.to_vec(),
            lookahead,
            done: receiver,
        });
        Some(BatchStart {
            done,
            generation: self.generation,
            reserved: reserve,
            lease,
        })
    }

    /// Publishes a landed batch, or marks the directory to retry later, and
    /// wakes the opens waiting for it with the result. Files this
    /// node invalidated after the batch was requested are dropped.
    pub(super) fn finish(
        &mut self,
        parent: &[u8],
        start: BatchStart,
        fetched: afs_error::Result<Option<FetchedBatch>>,
    ) {
        let BatchStart {
            done,
            generation,
            reserved,
            lease,
        } = start;
        self.held = self.held.saturating_sub(reserved);
        let status = fetched.as_ref().map(|_| ()).map_err(Clone::clone);
        self.publish(parent, generation, lease, fetched);
        done.send_replace(Some(status));
    }

    fn publish(
        &mut self,
        parent: &[u8],
        generation: u64,
        lease: BudgetLease,
        fetched: afs_error::Result<Option<FetchedBatch>>,
    ) {
        let now = Instant::now();
        let Some(state) = self.parents.get_mut(parent) else {
            return;
        };
        let Some(pending) = state.pending.take() else {
            return;
        };
        state.touched = now;
        state.failure = None;
        let batch = match fetched {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                state.retry_after = now.checked_add(PARENT_RETRY);
                return;
            }
            Err(error) => {
                state.failure = Some((pending.anchor, error));
                state.retry_after = now.checked_add(PARENT_RETRY);
                return;
            }
        };
        state.retry_after = None;
        state.next = (!batch.next.is_empty()).then(|| batch.next.clone());
        if generation < self.floor {
            return;
        }
        let files = batch
            .files
            .into_iter()
            .filter(|(identity, _, _)| {
                self.invalidated
                    .get(identity)
                    .is_none_or(|invalidated| *invalidated <= generation)
            })
            .collect::<Vec<_>>();
        if files.is_empty() {
            return;
        }
        let body = lease.into_bytes(batch.bytes);
        let bytes = body.len();
        self.next_id = self.next_id.wrapping_add(1);
        let id = self.next_id;
        let mut unclaimed = 0;
        for (identity, version, range) in files {
            let slice = BatchSlice {
                bytes: body.slice(range),
                version,
                batch: id,
            };
            if let Some(replaced) = self.slices.insert(identity, slice) {
                self.account(replaced.batch, 0, false);
            }
            unclaimed += 1;
        }
        self.held = self.held.saturating_add(bytes);
        self.resident.push_back(ResidentBatch {
            id,
            parent: parent.to_vec(),
            anchor: pending.anchor,
            bytes,
            claimed: 0,
            unclaimed,
            next: batch.next,
            lookahead: false,
            speculative: pending.lookahead,
            touched: now,
        });
        while self
            .resident
            .iter()
            .filter(|batch| batch.parent == parent)
            .count()
            > MAX_BATCHES_PER_PARENT
        {
            let Some(index) = self
                .resident
                .iter()
                .position(|batch| batch.parent == parent)
            else {
                break;
            };
            self.evict_at(index);
        }
    }

    /// Drops a file this node changed: its slice now, and its slice in any
    /// batch already requested when that batch lands.
    pub(super) fn invalidate(&mut self, identity: &[u8]) {
        self.generation = self.generation.wrapping_add(1);
        if self.invalidated.len() >= MAX_INVALIDATED {
            self.invalidated.clear();
            self.floor = self.generation;
        }
        self.invalidated.insert(identity.to_vec(), self.generation);
        if let Some(slice) = self.slices.remove(identity) {
            self.account(slice.batch, 0, false);
        }
    }

    /// Drops the least recently used idle batch or, when `needed`, the
    /// oldest lookahead nothing has claimed from. `false` when every resident
    /// batch is being read.
    fn evict_for(&mut self, now: Instant, needed: bool) -> bool {
        let idle = self
            .resident
            .iter()
            .position(|batch| now.saturating_duration_since(batch.touched) >= BATCH_IDLE);
        let index = idle.or_else(|| {
            needed
                .then(|| {
                    self.resident
                        .iter()
                        .position(|batch| batch.speculative && batch.claimed == 0)
                })
                .flatten()
        });
        let Some(index) = index else {
            return false;
        };
        self.evict_at(index);
        true
    }

    fn evict_at(&mut self, index: usize) {
        let Some(batch) = self.resident.remove(index) else {
            return;
        };
        self.slices.retain(|_, slice| slice.batch != batch.id);
        self.held = self.held.saturating_sub(batch.bytes);
        // Nothing was read from it: its directory resumes at its anchor.
        if batch.claimed == 0
            && let Some(state) = self.parents.get_mut(&batch.parent)
            && state.next.as_deref() == Some(batch.next.as_slice())
        {
            state.next = Some(batch.anchor);
        }
    }

    /// Batch bytes resident or reserved.
    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.held
    }
}

/// The batch request of one directory.
pub(super) struct BatchRequest {
    pub(super) home: String,
    pub(super) client: OwnerFilesClient<Channel>,
    pub(super) access: RootAccess,
    pub(super) parent_path: Vec<u8>,
    pub(super) anchor: Vec<u8>,
    pub(super) max_file_bytes: u64,
    pub(super) deadline: Instant,
}

/// Bytes one batch may reserve before Home answers.
pub(super) fn batch_reservation(reader: &OwnerHixlReader) -> usize {
    reader.policy.max_group_bytes.max(reader.slot_bytes())
}

/// Resident batches of one Home stay within this many bytes.
pub(super) fn batch_cap(reader: &OwnerHixlReader) -> usize {
    let half_budget = usize::try_from(reader.policy.host_budget_bytes / 2).unwrap_or(usize::MAX);
    batch_reservation(reader)
        .saturating_mul(BATCH_BUDGET_GROUPS)
        .max(half_budget)
}

impl OwnerHixlReader {
    /// Fetches one verified batch. Runs as an owned task, like a window fetch.
    pub(super) async fn fetch_batch(
        self: Arc<Self>,
        request: BatchRequest,
    ) -> afs_error::Result<BatchFetched> {
        let started = Instant::now();
        let result = self.fetch_batch_inner(&request).await;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("client", "read_hixl_batch", started.elapsed());
        }
        result
    }

    async fn fetch_batch_inner(&self, request: &BatchRequest) -> afs_error::Result<BatchFetched> {
        let deadline = request.deadline;
        let Some(mut lease) = self
            .acquire_for(
                &request.home,
                &request.client,
                &request.access,
                deadline,
                LeaseUse::Reverse,
            )
            .await?
        else {
            return Ok(BatchFetched::Unavailable);
        };
        let (lane_id, remote, slot_bytes, slots) = self.read_lane(&lease.session)?;
        let slots = slots.min(self.policy.max_group_bytes / slot_bytes.max(1));
        let max_file_bytes = request.max_file_bytes.min(slot_bytes as u64);
        if slots == 0 || max_file_bytes <= OPEN_PREFETCH_LIMIT {
            return Ok(BatchFetched::Unavailable);
        }
        let checksum = SlotChecksum::from_reply(lease.session.reply.slot_checksum_algorithm)
            .ok_or_else(|| protocol_error("directory batch checksum was not negotiated"))?;
        let provider = self
            .reverse_exports
            .clone()
            .ok_or_else(|| protocol_error("reverse export provider is absent"))?;
        let mut receive = RemoteSlots::new(
            provider,
            lease.session.clone(),
            &vec![slot_bytes; slots],
            deadline,
        )?;
        let push = OwnerPushBatchHixlRequest {
            session_id: lease.session.reply.session_id,
            operation_id: self.next_read_id()?,
            access: Some(request.access.clone()),
            parent_path: request.parent_path.clone(),
            anchor_name: request.anchor.clone(),
            lane_id: u32::try_from(lane_id)
                .map_err(|_| protocol_error("OwnerFs HIXL lane overflow"))?,
            min_file_bytes: OPEN_PREFETCH_LIMIT,
            max_file_bytes,
            client_engine_generation: lease.session.local_generation,
            timeout_ms: u32::try_from(remaining(deadline)?.as_millis())
                .unwrap_or(300_000)
                .clamp(1, 300_000),
            slots: receive.descriptors(),
        };
        let mut credit = lease
            .reverse_credit
            .take()
            .ok_or_else(|| protocol_error("missing directory batch receipt reservation"))?;
        let started = Instant::now();
        credit.mark_sent();
        receive.published = true;
        let reply = retry_reverse_rpc(
            &lease.session,
            &push,
            deadline,
            |mut client, command| async move { client.push_batch_hixl(command).await },
        )
        .await?;
        if reply.session_id != push.session_id
            || reply.operation_id != push.operation_id
            || reply.lane_id != push.lane_id
            || reply.engine_generation != remote.engine_generation
        {
            return Err(protocol_error(
                "OwnerFs HIXL batch completion identity differs",
            ));
        }
        receive.published = false;
        lease.session.record_home_activity(started);
        let lengths = validate_batch_lengths(&push, &reply)?;
        let bytes = receive.copy_prefixes(&lengths)?;
        drop(receive);
        let files = validate_batch_manifest(&push, &reply, &lengths, &bytes, checksum)?;
        if let Some(metrics) = &self.metrics {
            let validated = files.iter().map(|(_, _, range)| range.len() as u64).sum();
            metrics.record_validated_bytes(validated);
            metrics.record_lane_validated_bytes(lane_id, validated);
        }
        Ok(BatchFetched::Batch(FetchedBatch {
            bytes,
            files,
            next: reply.next_name,
        }))
    }
}

fn validate_batch_lengths(
    request: &OwnerPushBatchHixlRequest,
    reply: &OwnerPushBatchHixlReply,
) -> afs_error::Result<Vec<usize>> {
    if reply.used_lengths.len() > request.slots.len()
        || reply.used_lengths.is_empty() != reply.files.is_empty()
    {
        return Err(protocol_error(
            "OwnerFs HIXL directory batch has invalid slot count",
        ));
    }
    reply
        .used_lengths
        .iter()
        .zip(&request.slots)
        .map(|(&length, slot)| {
            if length == 0 || length > slot.length {
                return Err(protocol_error(
                    "OwnerFs HIXL directory batch exceeds slot capacity",
                ));
            }
            usize::try_from(length)
                .map_err(|_| protocol_error("OwnerFs HIXL directory batch length overflow"))
        })
        .collect()
}

/// Validates the whole manifest before any individual slice can enter the cache.
fn validate_batch_manifest(
    request: &OwnerPushBatchHixlRequest,
    reply: &OwnerPushBatchHixlReply,
    lengths: &[usize],
    bytes: &[u8],
    checksum: SlotChecksum,
) -> afs_error::Result<PackedFiles> {
    let invalid = || protocol_error("OwnerFs HIXL batch manifest is invalid");
    let valid_name = |name: &[u8]| {
        !name.is_empty()
            && name.len() <= 255
            && !name.contains(&b'/')
            && !name.contains(&0)
            && name != b"."
            && name != b".."
    };
    let mut start = 0_usize;
    let mut starts = Vec::with_capacity(lengths.len());
    for &length in lengths {
        starts.push(start);
        start = start.checked_add(length).ok_or_else(invalid)?;
    }
    if start != bytes.len()
        || reply.files.len() > 1024
        || (!reply.next_name.is_empty()
            && (!valid_name(&reply.next_name) || reply.next_name <= request.anchor_name))
    {
        return Err(invalid());
    }
    let mut previous: Option<(&[u8], usize, usize)> = None;
    let mut files = Vec::with_capacity(reply.files.len());
    for file in &reply.files {
        let name = file.name.as_slice();
        let slot = usize::try_from(file.slot_index).map_err(|_| invalid())?;
        let length = *lengths.get(slot).ok_or_else(invalid)?;
        let offset = usize::try_from(file.offset_in_slot).map_err(|_| invalid())?;
        let size = usize::try_from(file.size).map_err(|_| invalid())?;
        let end = offset.checked_add(size).ok_or_else(invalid)?;
        let identity = file
            .identity
            .as_ref()
            .filter(|identity| !identity.opaque.is_empty())
            .ok_or_else(invalid)?;
        if file.size <= request.min_file_bytes
            || file.size > request.max_file_bytes
            || end > length
            || !valid_name(name)
            || name < request.anchor_name.as_slice()
            || (!reply.next_name.is_empty() && name >= reply.next_name.as_slice())
            || file.checksum.len() != checksum.len()
        {
            return Err(invalid());
        }
        if let Some((prev_name, prev_slot, prev_end)) = previous
            && (name <= prev_name || slot < prev_slot || (slot == prev_slot && offset < prev_end))
        {
            return Err(invalid());
        }
        previous = Some((name, slot, end));
        let range = starts[slot] + offset..starts[slot] + end;
        if checksum.digest(&bytes[range.clone()]) != file.checksum {
            return Err(reverse_checksum_mismatch());
        }
        files.push((
            identity.opaque.clone(),
            FileVersion {
                size: file.size,
                mtime_ns: file.mtime_ns,
                ctime_ns: file.ctime_ns,
            },
            range,
        ));
    }
    Ok(files)
}
#[cfg(test)]
mod tests {
    use super::*;
    use afs_protocol::node_data::{FileIdentity, OwnerBatchFile, OwnerHixlSlot};

    #[test]
    fn directory_batch_manifest_rejects_overlaps_and_corrupt_payloads() {
        let request = OwnerPushBatchHixlRequest {
            anchor_name: b"a".to_vec(),
            max_file_bytes: 4,
            slots: vec![OwnerHixlSlot {
                length: 4,
                ..Default::default()
            }],
            ..Default::default()
        };
        let checksum = SlotChecksum::Crc32c;
        let file = |name: u8, offset_in_slot, data: &[u8]| OwnerBatchFile {
            name: vec![name],
            identity: Some(FileIdentity { opaque: vec![name] }),
            offset_in_slot,
            size: data.len() as u64,
            checksum: checksum.digest(data),
            ..Default::default()
        };
        let mut reply = OwnerPushBatchHixlReply {
            used_lengths: vec![4],
            files: vec![file(b'a', 0, b"ab"), file(b'c', 3, b"d")],
            next_name: b"e".to_vec(),
            ..Default::default()
        };
        let lengths = validate_batch_lengths(&request, &reply).unwrap();
        let validate = |reply: &OwnerPushBatchHixlReply, bytes: &[u8]| {
            validate_batch_manifest(&request, reply, &lengths, bytes, checksum)
        };
        assert_eq!(validate(&reply, b"ab\0d").unwrap().len(), 2);
        assert_eq!(
            validate(&reply, b"ab\0z").unwrap_err().code(),
            afs_error::NODE_TRANSFER_CORRUPT_DATA
        );
        reply.files[1].offset_in_slot = 1;
        assert!(validate(&reply, b"ab\0d").is_err());
        reply.used_lengths[0] = 5;
        assert!(validate_batch_lengths(&request, &reply).is_err());
    }
}
