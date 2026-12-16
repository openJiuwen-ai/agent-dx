use adx_protocol::control as pb;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};
#[cfg(test)]
use std::num::NonZeroUsize;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tonic::Status;

#[derive(Debug)]
pub(crate) struct EnvironmentPage {
    pub entries: Vec<pb::GetEnvironmentResponse>,
    pub next_after: Option<String>,
}

type DirectoryEntries = BTreeMap<String, Arc<pb::GetEnvironmentResponse>>;

/// Ownership removed under the write lock and destroyed by its caller afterwards.
#[derive(Default)]
pub(crate) struct RetiredDirectoryValues {
    records: Vec<Arc<pb::GetEnvironmentResponse>>,
    entries: Vec<DirectoryEntries>,
    seeds: Vec<BTreeMap<String, u64>>,
}

pub(crate) struct DirectoryScan {
    pub entries: Vec<(String, Arc<pb::GetEnvironmentResponse>)>,
    pub exhausted: bool,
    pub view: (u64, u64),
}

#[derive(Clone)]
pub(crate) struct PreparedDirectoryFrame {
    epoch: u64,
    base_revision: u64,
    revision: u64,
    reset: bool,
    upserts: Result<DirectoryUpserts, Status>,
    deleted: Vec<String>,
}

#[derive(Clone)]
enum DirectoryUpserts {
    Reset(DirectoryEntries),
    Delta(Vec<(String, Arc<pb::GetEnvironmentResponse>)>),
}

impl PreparedDirectoryFrame {
    pub fn new(frame: pb::EnvironmentDirectoryFrame) -> Self {
        let upserts = (|| {
            if frame.batch.is_some() {
                return Err(Status::data_loss("incomplete environment directory batch"));
            }
            let mut touched = BTreeSet::new();
            let upserts = frame.upserts.into_iter().map(|published| {
                let (id, value) = response(published)?;
                if !touched.insert(id.clone()) {
                    return Err(Status::data_loss("duplicate environment directory entry"));
                }
                Ok((id, Arc::new(value)))
            });
            let upserts = if frame.reset {
                DirectoryUpserts::Reset(upserts.collect::<Result<_, _>>()?)
            } else {
                DirectoryUpserts::Delta(upserts.collect::<Result<_, _>>()?)
            };
            for id in &frame.deleted {
                if id.is_empty() || !touched.insert(id.clone()) {
                    return Err(Status::data_loss("invalid environment directory deletion"));
                }
            }
            Ok(upserts)
        })();
        Self {
            epoch: frame.epoch,
            base_revision: frame.base_revision,
            revision: frame.revision,
            reset: frame.reset,
            upserts,
            deleted: frame.deleted,
        }
    }

    pub fn validate_after(&self, cursor: Option<(u64, u64)>) -> Result<(u64, u64), Status> {
        if self.epoch == 0 || self.revision == 0 {
            return Err(Status::data_loss("invalid environment directory version"));
        }
        if self.reset {
            if self.base_revision != 0 {
                return Err(Status::data_loss("invalid environment directory reset"));
            }
        } else {
            let Some((epoch, revision)) = cursor else {
                return Err(Status::failed_precondition(
                    "environment directory reset required",
                ));
            };
            if epoch != self.epoch {
                return Err(Status::failed_precondition(
                    "environment directory epoch changed",
                ));
            }
            if self.base_revision != revision || self.revision <= self.base_revision {
                return Err(Status::out_of_range("environment directory history gap"));
            }
        }
        self.upserts.as_ref().map_err(Clone::clone)?;
        Ok((self.epoch, self.revision))
    }
}

pub(crate) struct PreparedOwner {
    id: String,
    version: (u64, u64),
    replacement: Option<Arc<pb::GetEnvironmentResponse>>,
}

impl PreparedOwner {
    pub fn new(value: pb::GetEnvironmentResponse) -> Result<Self, Status> {
        let (id, value) = response(pb::PublishedEnvironment {
            compatibility: None,
            record: value.record,
            node_address: value.node_address,
            relay_address: value.relay_address,
        })?;
        let retired = value.record.as_ref().is_some_and(|record| {
            record.state == pb::EnvironmentState::Deleted as i32 && !record.resources_held
        });
        Ok(Self {
            id,
            version: version(&value)?,
            replacement: (!retired).then(|| Arc::new(value)),
        })
    }
}

/// Build the potentially large owner record before taking the directory lock.
pub(crate) struct PreparedCreateSeed {
    running: bool,
    value: Result<(String, Arc<pb::GetEnvironmentResponse>), Status>,
}
impl PreparedCreateSeed {
    pub fn new(record: &pb::EnvironmentRecord, seed: &pb::CreateDirectorySeed) -> Self {
        Self {
            running: record.state == pb::EnvironmentState::Running as i32,
            value: response(pb::PublishedEnvironment {
                compatibility: None,
                record: Some(record.clone()),
                node_address: seed.node_address.clone(),
                relay_address: seed.relay_address.clone(),
            })
            .map(|(id, value)| (id, Arc::new(value))),
        }
    }
}

#[derive(Default)]
pub(crate) struct EnvironmentDirectory {
    epoch: Option<u64>,
    revision: u64,
    entries: DirectoryEntries,
    /// Tenant-scoped creation request id -> environment id index for receipts.
    request_receipts: HashMap<(String, String), String>,
    seeded_revisions: BTreeMap<String, u64>,
    retirement_fences: Option<Box<[u64]>>,
    retirement_hash: RandomState,
    subscription_generation: u64,
    subscription_live: Option<Arc<AtomicBool>>,
    snapshot_generation: u64,
    mutation_generation: u64,
    retired: RetiredDirectoryValues,
}

// Each protected capture clones at most this many shared records. Tree building,
// frame application, and destruction of stale candidates happen after unlock.
pub(crate) const FRAME_SNAPSHOT_CHUNK: usize = 256;

pub(crate) struct FrameSnapshot {
    expected: (u64, Option<(u64, u64)>),
    after: Option<String>,
    chunks: Vec<FrameSnapshotChunk>,
    directory: EnvironmentDirectory,
}

pub(crate) struct FrameSnapshotChunk {
    entries: Vec<(String, Arc<pb::GetEnvironmentResponse>, Option<u64>)>,
    exhausted: bool,
}

impl FrameSnapshot {
    /// Capture shared chunks without building trees on the async executor.
    pub fn extend(&mut self, chunk: FrameSnapshotChunk) -> bool {
        self.after = chunk.entries.last().map(|(id, _, _)| id.clone());
        let exhausted = chunk.exhausted;
        self.chunks.push(chunk);
        exhausted
    }

    /// Build and apply only on the blocking pool. The shared input frames stay
    /// owned by the caller, so a CAS retry does not clone them at spawn time.
    pub fn prepare(mut self, frames: &[PreparedDirectoryFrame]) -> Result<Self, Status> {
        for chunk in std::mem::take(&mut self.chunks) {
            self.directory.check_subscription()?;
            for (id, value, seed) in chunk.entries {
                if let Some(seed) = seed {
                    self.directory.seeded_revisions.insert(id.clone(), seed);
                }
                if let Some(old) = self.directory.entries.insert(id.clone(), value.clone()) {
                    self.directory.remove_receipt(&id, &old);
                }
                self.directory.index_receipt(&id, &value);
            }
        }
        for frame in frames {
            self.directory.check_subscription()?;
            self.directory.update_prepared(frame.clone())?;
        }
        Ok(self)
    }
}

impl EnvironmentDirectory {
    pub fn subscription_generation(&self) -> u64 {
        self.subscription_generation
    }

    pub fn frame_snapshot(&self, generation: u64) -> Result<FrameSnapshot, Status> {
        if !self.is_subscription(generation) {
            return Err(Status::cancelled(
                "environment directory subscription replaced",
            ));
        }
        Ok(FrameSnapshot {
            expected: (self.mutation_generation, self.cursor()),
            after: None,
            chunks: Vec::new(),
            directory: Self {
                epoch: self.epoch,
                revision: self.revision,
                snapshot_generation: self.snapshot_generation,
                subscription_live: self.subscription_live.clone(),
                ..Default::default()
            },
        })
    }

    pub fn frame_snapshot_chunk(
        &self,
        snapshot: &FrameSnapshot,
    ) -> Result<Option<FrameSnapshotChunk>, Status> {
        self.check_subscription()?;
        if snapshot.expected != (self.mutation_generation, self.cursor()) {
            return Ok(None);
        }
        let lower = snapshot
            .after
            .as_ref()
            .map(|id| Excluded(id.clone()))
            .unwrap_or(Unbounded);
        let mut range = self.entries.range((lower, Unbounded));
        let entries = range
            .by_ref()
            .take(FRAME_SNAPSHOT_CHUNK)
            .map(|(id, value)| {
                (
                    id.clone(),
                    value.clone(),
                    self.seeded_revisions.get(id).copied(),
                )
            })
            .collect();
        Ok(Some(FrameSnapshotChunk {
            entries,
            exhausted: range.next().is_none(),
        }))
    }

    /// Constant-size publication; the caller owns and drops the previous trees
    /// in `snapshot` after releasing the write lock. A conflict requires recapture.
    pub fn publish_frame_snapshot(
        &mut self,
        snapshot: &mut FrameSnapshot,
        generation: u64,
    ) -> Result<bool, Status> {
        if !self.is_subscription(generation) {
            return Err(Status::cancelled(
                "environment directory subscription replaced",
            ));
        }
        if snapshot.expected != (self.mutation_generation, self.cursor()) {
            return Ok(false);
        }
        std::mem::swap(&mut self.entries, &mut snapshot.directory.entries);
        std::mem::swap(
            &mut self.request_receipts,
            &mut snapshot.directory.request_receipts,
        );
        std::mem::swap(
            &mut self.seeded_revisions,
            &mut snapshot.directory.seeded_revisions,
        );
        self.epoch = snapshot.directory.epoch;
        self.revision = snapshot.directory.revision;
        self.snapshot_generation = snapshot.directory.snapshot_generation;
        self.mutation_generation = self.mutation_generation.wrapping_add(1);
        Ok(true)
    }

    pub fn cursor(&self) -> Option<(u64, u64)> {
        self.epoch.map(|epoch| (epoch, self.revision))
    }

    pub fn begin_subscription(&mut self, live: Arc<AtomicBool>) -> u64 {
        if let Some(previous) = self.subscription_live.take() {
            previous.store(false, Ordering::Release);
        }
        self.clear();
        self.subscription_generation = self.subscription_generation.wrapping_add(1);
        self.subscription_live = Some(live);
        self.subscription_generation
    }

    pub fn is_subscription(&self, generation: u64) -> bool {
        self.subscription_generation == generation && self.check_subscription().is_ok()
    }

    pub fn finish_subscription(&mut self, generation: u64) {
        if self.subscription_generation == generation {
            if let Some(live) = &self.subscription_live {
                live.store(false, Ordering::Release);
            }
            self.clear();
        }
    }

    fn check_subscription(&self) -> Result<(), Status> {
        if self
            .subscription_live
            .as_ref()
            .is_some_and(|live| !live.load(Ordering::Acquire))
        {
            return Err(Status::unavailable(
                "environment directory not synchronized",
            ));
        }
        Ok(())
    }

    pub fn take_retired(&mut self) -> RetiredDirectoryValues {
        std::mem::take(&mut self.retired)
    }

    /// Clone only a bounded run of shared records; filtering happens after unlock.
    pub fn scan_shared(&self, after: Option<&str>, limit: usize) -> Result<DirectoryScan, Status> {
        self.check_subscription()?;
        let epoch = self
            .epoch
            .ok_or_else(|| Status::unavailable("environment directory not synchronized"))?;
        let lower = after.map(|id| Excluded(id.to_owned())).unwrap_or(Unbounded);
        let mut range = self.entries.range((lower, Unbounded));
        let entries = range
            .by_ref()
            .take(limit)
            .map(|(id, value)| (id.clone(), value.clone()))
            .collect();
        let exhausted = range.next().is_none();
        Ok(DirectoryScan {
            entries,
            exhausted,
            view: (epoch, self.snapshot_generation),
        })
    }

    // A bounded fence for targeted deletes that remove an entry before the
    // directory stream has advanced. A hash collision only triggers a readback.
    const RETIREMENT_FENCES: usize = 16_384;

    fn retirement_slot(&self, id: &str) -> usize {
        self.retirement_hash.hash_one(id) as usize % Self::RETIREMENT_FENCES
    }

    pub fn create_seed_fence(&self, id: &str) -> u64 {
        self.retirement_fences
            .as_ref()
            .map_or(0, |fences| fences[self.retirement_slot(id)])
    }

    #[cfg(test)]
    pub fn seeded_revision(&self, id: &str) -> Option<u64> {
        self.seeded_revisions.get(id).copied()
    }

    #[cfg(test)]
    pub fn seed_create(
        &mut self,
        record: &pb::EnvironmentRecord,
        seed: &pb::CreateDirectorySeed,
        fence: u64,
    ) -> Result<bool, Status> {
        self.seed_create_prepared(PreparedCreateSeed::new(record, seed), seed, fence)
    }

    /// None means insertion requires a write lock and a complete recheck.
    pub fn seed_create_decision(
        &self,
        prepared: &PreparedCreateSeed,
        seed: &pb::CreateDirectorySeed,
        fence: u64,
    ) -> Result<Option<bool>, Status> {
        if self.epoch != Some(seed.epoch)
            || seed.revision == 0
            || seed.node_address.is_empty()
            || seed.relay_address.is_empty()
            || !prepared.running
        {
            return Ok(Some(false));
        }
        let (id, value) = prepared.value.as_ref().map_err(Clone::clone)?;
        if self.create_seed_fence(id) != fence {
            return Ok(Some(false));
        }
        if let Some(old) = self.entries.get(id) {
            if version(old)? >= version(value)? {
                return super::environment_service::owner_covers_create(
                    old,
                    value
                        .record
                        .as_ref()
                        .ok_or_else(|| Status::data_loss("environment directory record missing"))?,
                )
                .map(Some);
            }
        }
        if self.revision >= seed.revision {
            return Ok(Some(false));
        }
        Ok(None)
    }

    pub fn seed_create_prepared(
        &mut self,
        prepared: PreparedCreateSeed,
        seed: &pb::CreateDirectorySeed,
        fence: u64,
    ) -> Result<bool, Status> {
        match self.seed_create_decision(&prepared, seed, fence) {
            Ok(None) => {
                self.mutation_generation = self.mutation_generation.wrapping_add(1);
                let (id, value) = prepared.value?;
                self.seeded_revisions.insert(id.clone(), seed.revision);
                let old = self.entries.insert(id.clone(), value.clone());
                if let Some(old) = &old {
                    self.remove_receipt(&id, old);
                }
                self.index_receipt(&id, &value);
                if let Some(old) = old {
                    self.retired.records.push(old);
                }
                Ok(true)
            }
            decision => {
                if let Ok((_, value)) = prepared.value {
                    self.retired.records.push(value);
                }
                decision.map(|result| result == Some(true))
            }
        }
    }

    pub fn clear(&mut self) {
        self.mutation_generation = self.mutation_generation.wrapping_add(1);
        self.epoch = None;
        self.revision = 0;
        self.request_receipts.clear();
        self.retired.entries.push(std::mem::take(&mut self.entries));
        self.retired
            .seeds
            .push(std::mem::take(&mut self.seeded_revisions));
    }

    pub fn update(&mut self, frame: pb::EnvironmentDirectoryFrame) -> Result<(), Status> {
        self.update_prepared(PreparedDirectoryFrame::new(frame))
    }

    pub fn update_prepared(&mut self, frame: PreparedDirectoryFrame) -> Result<(), Status> {
        let was_unsynchronized = self.epoch.is_none();
        let frame_version = (
            frame.epoch,
            frame.base_revision,
            frame.revision,
            frame.reset,
        );
        let result = self.apply(frame);
        if let Err(error) = &result {
            adx_observability::warn!(
                cached_epoch = ?self.epoch,
                cached_revision = self.revision,
                frame_epoch = frame_version.0,
                frame_base_revision = frame_version.1,
                frame_revision = frame_version.2,
                frame_reset = frame_version.3,
                code = ?error.code(),
                status_message = error.message(),
                "environment directory frame rejected"
            );
            self.clear();
        } else if was_unsynchronized {
            adx_observability::info!(
                epoch = frame_version.0,
                revision = self.revision,
                "environment directory synchronized"
            );
        }
        result
    }

    fn apply(&mut self, frame: PreparedDirectoryFrame) -> Result<(), Status> {
        frame.validate_after(self.cursor())?;
        // The stream version takes precedence over a malformed body. Recheck
        // it against current state even when preparation ran before the lock.
        match frame.upserts? {
            DirectoryUpserts::Reset(entries) => {
                // A reset starts with an empty directory. Validated deletions
                // cannot overlap upserts, so they have no entries to remove.
                self.retired
                    .seeds
                    .push(std::mem::take(&mut self.seeded_revisions));
                self.retired
                    .entries
                    .push(std::mem::replace(&mut self.entries, entries));
                self.request_receipts = self
                    .entries
                    .iter()
                    .filter_map(|(id, value)| Self::receipt_key(value).map(|key| (key, id.clone())))
                    .collect();
                self.snapshot_generation = self.snapshot_generation.wrapping_add(1);
            }
            DirectoryUpserts::Delta(upserts) => {
                self.apply_delta(frame.revision, upserts, frame.deleted)?;
            }
        }
        self.mutation_generation = self.mutation_generation.wrapping_add(1);
        self.epoch = Some(frame.epoch);
        self.revision = frame.revision;
        Ok(())
    }

    #[cfg(test)]
    pub fn get(&self, id: &str) -> Result<pb::GetEnvironmentResponse, Status> {
        self.entry(id).map(|value| value.as_ref().clone())
    }

    pub fn get_shared(&self, id: &str) -> Result<Arc<pb::GetEnvironmentResponse>, Status> {
        self.entry(id).cloned()
    }

    fn entry(&self, id: &str) -> Result<&Arc<pb::GetEnvironmentResponse>, Status> {
        self.check_subscription()?;
        if let Some(value) = self.entries.get(id) {
            return Ok(value);
        }
        if self.epoch.is_some() {
            Err(Status::not_found("instance not found"))
        } else {
            Err(Status::unavailable(
                "environment directory not synchronized",
            ))
        }
    }

    fn receipt_key(value: &pb::GetEnvironmentResponse) -> Option<(String, String)> {
        let record = value.record.as_ref()?;
        let spec = record.spec.as_ref()?;
        (!record.creation_request_id.is_empty() && !spec.tenant_id.is_empty())
            .then(|| (spec.tenant_id.clone(), record.creation_request_id.clone()))
    }

    fn index_receipt(&mut self, id: &str, value: &Arc<pb::GetEnvironmentResponse>) {
        if let Some(key) = Self::receipt_key(value) {
            self.request_receipts.insert(key, id.to_owned());
        }
    }

    fn remove_receipt(&mut self, id: &str, value: &Arc<pb::GetEnvironmentResponse>) {
        if let Some(key) = Self::receipt_key(value) {
            if self
                .request_receipts
                .get(&key)
                .is_some_and(|mapped| mapped == id)
            {
                self.request_receipts.remove(&key);
            }
        }
    }

    pub fn get_by_request_id(
        &self,
        tenant_id: &str,
        request_id: &str,
    ) -> Result<Option<Arc<pb::GetEnvironmentResponse>>, Status> {
        self.check_subscription()?;
        if self.epoch.is_none() {
            return Err(Status::unavailable(
                "environment directory not synchronized",
            ));
        }
        let key = (tenant_id.to_owned(), request_id.to_owned());
        Ok(self
            .request_receipts
            .get(&key)
            .and_then(|id| self.entries.get(id))
            .cloned())
    }

    #[cfg(test)]
    pub fn page<F>(
        &self,
        after: Option<&str>,
        limit: NonZeroUsize,
        mut visible: F,
    ) -> Result<EnvironmentPage, Status>
    where
        F: FnMut(&pb::GetEnvironmentResponse) -> Result<bool, Status>,
    {
        self.check_subscription()?;
        if self.epoch.is_none() {
            return Err(Status::unavailable(
                "environment directory not synchronized",
            ));
        }
        let mut entries = Vec::with_capacity(limit.get());
        let mut last_id = None;
        let lower = after
            .map(|after| Excluded(after.to_owned()))
            .unwrap_or(Unbounded);
        for (id, value) in self.entries.range((lower, Unbounded)) {
            if !visible(value)? {
                continue;
            }
            if entries.len() == limit.get() {
                return Ok(EnvironmentPage {
                    entries,
                    next_after: last_id,
                });
            }
            entries.push(value.as_ref().clone());
            last_id = Some(id.clone());
        }
        Ok(EnvironmentPage {
            entries,
            next_after: None,
        })
    }

    pub fn put(&mut self, value: pb::GetEnvironmentResponse) -> Result<(), Status> {
        self.put_prepared(PreparedOwner::new(value)?)
    }

    pub fn put_prepared(&mut self, owner: PreparedOwner) -> Result<(), Status> {
        self.mutation_generation = self.mutation_generation.wrapping_add(1);
        // An authoritative lookup may expose a node-owned create attempt before
        // publication. Retirement of that rev0 attempt need not emit a directory
        // deletion, so only its current caller may use it. Watch frames have a
        // separate apply path and remain authoritative for their own contents.
        if owner.version.1 == 0 {
            if let Some(value) = owner.replacement {
                self.retired.records.push(value);
            }
            return Ok(());
        }
        if let Some(old) = self.entries.get(&owner.id) {
            if version(old)? > owner.version {
                if let Some(value) = owner.replacement {
                    self.retired.records.push(value);
                }
                return Ok(());
            }
        }
        if let Some(replacement) = owner.replacement {
            let old = self.entries.insert(owner.id.clone(), replacement.clone());
            if let Some(old) = &old {
                self.remove_receipt(&owner.id, old);
            }
            self.index_receipt(&owner.id, &replacement);
            if let Some(old) = old {
                self.retired.records.push(old);
            }
        } else {
            // A confirmed delete releases the name immediately, even when its
            // watch deletion arrived before this targeted RPC result. The
            // version check above protects a concurrently recreated generation.
            let slot = self.retirement_slot(&owner.id);
            let fences = self
                .retirement_fences
                .get_or_insert_with(|| vec![0; Self::RETIREMENT_FENCES].into_boxed_slice());
            fences[slot] = fences[slot].wrapping_add(1);
            if let Some(old) = self.entries.remove(&owner.id) {
                self.remove_receipt(&owner.id, &old);
                self.retired.records.push(old);
            }
            self.seeded_revisions.remove(&owner.id);
        }
        Ok(())
    }

    fn apply_delta(
        &mut self,
        revision: u64,
        upserts: Vec<(String, Arc<pb::GetEnvironmentResponse>)>,
        deleted: Vec<String>,
    ) -> Result<(), Status> {
        for (index, (id, value)) in upserts.into_iter().enumerate() {
            if index % FRAME_SNAPSHOT_CHUNK == 0 {
                self.check_subscription()?;
            }
            if self
                .seeded_revisions
                .get(&id)
                .is_some_and(|seed| *seed > revision)
            {
                self.retired.records.push(value);
                continue;
            }
            if let Some(old) = self.entries.get(&id) {
                if version(old)? > version(&value)? {
                    self.retired.records.push(value);
                    continue;
                }
            }
            self.seeded_revisions.remove(&id);
            let old = self.entries.insert(id.clone(), value.clone());
            if let Some(old) = &old {
                self.remove_receipt(&id, old);
            }
            self.index_receipt(&id, &value);
            if let Some(old) = old {
                self.retired.records.push(old);
            }
        }
        for (index, id) in deleted.into_iter().enumerate() {
            if index % FRAME_SNAPSHOT_CHUNK == 0 {
                self.check_subscription()?;
            }
            if self
                .seeded_revisions
                .get(&id)
                .is_some_and(|seed| *seed > revision)
            {
                continue;
            }
            self.seeded_revisions.remove(&id);
            if let Some(old) = self.entries.remove(&id) {
                self.remove_receipt(&id, &old);
                self.retired.records.push(old);
            }
        }
        Ok(())
    }
}

fn response(
    value: pb::PublishedEnvironment,
) -> Result<(String, pb::GetEnvironmentResponse), Status> {
    let record = value
        .record
        .ok_or_else(|| Status::data_loss("environment directory record missing"))?;
    let spec = record
        .spec
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory spec missing"))?;
    let assignment = record
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory assignment missing"))?;
    if spec.id.is_empty()
        || spec.tenant_id.is_empty()
        || assignment.environment_id != spec.id
        || assignment.node_id.is_empty()
        || assignment.generation == 0
        || value.node_address.is_empty()
        || value.relay_address.is_empty()
    {
        return Err(Status::data_loss("invalid environment directory entry"));
    }
    Ok((
        spec.id.clone(),
        pb::GetEnvironmentResponse {
            record: Some(record),
            node_address: value.node_address,
            relay_address: value.relay_address,
        },
    ))
}

fn version(value: &pb::GetEnvironmentResponse) -> Result<(u64, u64), Status> {
    let record = value
        .record
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory record missing"))?;
    let generation = record
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory assignment missing"))?
        .generation;
    Ok((generation, record.revision))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running_create() -> (pb::EnvironmentRecord, pb::CreateDirectorySeed) {
        let mut record = entry("environment", 2, 3).record.unwrap();
        record.state = pb::EnvironmentState::Running as i32;
        (
            record,
            pb::CreateDirectorySeed {
                epoch: 7,
                revision: 11,
                node_address: "node:9000".into(),
                relay_address: "node:9443".into(),
            },
        )
    }

    #[test]
    fn create_seed_preserves_validation_and_watermark_priority() {
        let (record, seed) = running_create();
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![], vec![]))
            .unwrap();
        let mut invalid = record.clone();
        invalid.assignment = None;
        for rejected_seed in [
            pb::CreateDirectorySeed {
                epoch: 8,
                ..seed.clone()
            },
            pb::CreateDirectorySeed {
                revision: 0,
                ..seed.clone()
            },
            pb::CreateDirectorySeed {
                node_address: String::new(),
                ..seed.clone()
            },
            pb::CreateDirectorySeed {
                relay_address: String::new(),
                ..seed.clone()
            },
        ] {
            assert!(!directory.seed_create(&invalid, &rejected_seed, 0).unwrap());
        }
        invalid.state = pb::EnvironmentState::Starting as i32;
        assert!(!directory.seed_create(&invalid, &seed, 0).unwrap());
        invalid.state = pb::EnvironmentState::Running as i32;
        assert_eq!(
            directory
                .seed_create(&invalid, &seed, 1)
                .unwrap_err()
                .code(),
            tonic::Code::DataLoss
        );

        let mut watched = entry("environment", 2, 4);
        watched.record.as_mut().unwrap().state = pb::EnvironmentState::Running as i32;
        directory
            .update(frame(7, 12, 10, false, vec![watched], vec![]))
            .unwrap();
        let original = directory.get_shared("environment").unwrap();
        // A covering owner wins even after the stream passes the seed watermark.
        assert!(directory.seed_create(&record, &seed, 0).unwrap());
        assert!(!directory.seed_create(&record, &seed, 1).unwrap());
        let mut newer = record.clone();
        newer.revision = 5;
        assert!(!directory.seed_create(&newer, &seed, 0).unwrap());
        assert!(Arc::ptr_eq(
            &original,
            &directory.get_shared("environment").unwrap()
        ));
        assert!(directory.seeded_revisions.is_empty());

        // Seed decisions have never depended on the subscription-live guard.
        directory.subscription_live = Some(Arc::new(AtomicBool::new(false)));
        assert!(directory.seed_create(&record, &seed, 0).unwrap());
    }

    #[test]
    fn create_seed_rejects_newer_wrong_or_nonrunning_owners() {
        let (record, seed) = running_create();
        let mut other_node = entry("environment", 2, 4);
        other_node
            .record
            .as_mut()
            .unwrap()
            .assignment
            .as_mut()
            .unwrap()
            .node_id = "other".into();
        let higher_generation = entry("environment", 3, 1);
        let mut nonrunning = entry("environment", 2, 4);
        nonrunning.record.as_mut().unwrap().state = pb::EnvironmentState::Starting as i32;
        for (mut watched, running) in [
            (other_node, true),
            (higher_generation, true),
            (nonrunning, false),
        ] {
            if running {
                watched.record.as_mut().unwrap().state = pb::EnvironmentState::Running as i32;
            }
            let mut directory = EnvironmentDirectory::default();
            directory
                .update(frame(7, 10, 0, true, vec![watched], vec![]))
                .unwrap();
            let original = directory.get_shared("environment").unwrap();
            assert!(!directory.seed_create(&record, &seed, 0).unwrap());
            assert!(Arc::ptr_eq(
                &original,
                &directory.get_shared("environment").unwrap()
            ));
            assert!(directory.seeded_revisions.is_empty());
        }
    }

    #[test]
    fn prepared_create_seed_rechecks_reset_delete_and_watch_updates() {
        let (record, seed) = running_create();
        for change in 0..4 {
            let mut directory = EnvironmentDirectory::default();
            directory
                .update(frame(7, 10, 0, true, vec![], vec![]))
                .unwrap();
            let fence = directory.create_seed_fence("environment");
            let prepared = PreparedCreateSeed::new(&record, &seed);
            assert_eq!(
                directory
                    .seed_create_decision(&prepared, &seed, fence)
                    .unwrap(),
                None
            );
            let watched = match change {
                0 => {
                    directory
                        .update(frame(8, 1, 0, true, vec![], vec![]))
                        .unwrap();
                    None
                }
                1 => {
                    let mut deleted = record.clone();
                    deleted.state = pb::EnvironmentState::Deleted as i32;
                    deleted.resources_held = false;
                    deleted.revision += 1;
                    directory
                        .put(pb::GetEnvironmentResponse {
                            record: Some(deleted),
                            node_address: seed.node_address.clone(),
                            relay_address: seed.relay_address.clone(),
                        })
                        .unwrap();
                    assert_ne!(directory.create_seed_fence("environment"), fence);
                    None
                }
                2 => {
                    let mut watched = entry("environment", 2, 4);
                    watched.record.as_mut().unwrap().state = pb::EnvironmentState::Running as i32;
                    directory
                        .update(frame(7, 11, 10, false, vec![watched], vec![]))
                        .unwrap();
                    Some(directory.get_shared("environment").unwrap())
                }
                _ => {
                    directory
                        .update(frame(7, 11, 10, false, vec![], vec!["environment"]))
                        .unwrap();
                    None
                }
            };
            assert_eq!(
                directory
                    .seed_create_prepared(prepared, &seed, fence)
                    .unwrap(),
                watched.is_some()
            );
            if let Some(watched) = watched {
                assert!(Arc::ptr_eq(
                    &watched,
                    &directory.get_shared("environment").unwrap()
                ));
            } else {
                assert_eq!(
                    directory.get("environment").unwrap_err().code(),
                    tonic::Code::NotFound
                );
            }
            assert!(directory.seeded_revisions.is_empty());
        }
    }

    #[test]
    fn old_subscription_completion_cannot_clear_a_new_snapshot() {
        let mut directory = EnvironmentDirectory::default();
        let old_live = Arc::new(AtomicBool::new(true));
        let old_generation = directory.begin_subscription(old_live.clone());
        directory
            .update(frame(7, 1, 0, true, vec![entry("old", 1, 1)], vec![]))
            .unwrap();
        let current_live = Arc::new(AtomicBool::new(true));
        let current_generation = directory.begin_subscription(current_live);
        directory
            .update(frame(7, 2, 0, true, vec![entry("new", 2, 1)], vec![]))
            .unwrap();
        assert!(!old_live.load(Ordering::Acquire));
        assert!(!directory.is_subscription(old_generation));
        assert!(directory.is_subscription(current_generation));
        directory.finish_subscription(old_generation);
        assert!(directory.get("new").is_ok());
        assert_eq!(directory.cursor(), Some((7, 2)));
    }

    #[test]
    fn replaced_and_cleared_records_are_retained_until_caller_disposes_them() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 1, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        drop(directory.take_retired());
        let original = Arc::downgrade(&directory.get_shared("one").unwrap());
        directory
            .update(frame(7, 2, 1, false, vec![entry("one", 1, 2)], vec![]))
            .unwrap();
        assert!(original.upgrade().is_some());
        let replaced = directory.take_retired();
        assert!(original.upgrade().is_some());
        drop(replaced);
        assert!(original.upgrade().is_none());
        let current = Arc::downgrade(&directory.get_shared("one").unwrap());
        directory.clear();
        let cleared = directory.take_retired();
        assert!(current.upgrade().is_some());
        drop(cleared);
        assert!(current.upgrade().is_none());
    }

    #[test]
    fn create_seed_is_fenced_by_directory_progress_and_targeted_deletion() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 3,
                revision: 5,
                reset: true,
                ..Default::default()
            })
            .unwrap();
        let (_, owner) = response(entry("environment", 7, 2)).unwrap();
        let route = pb::CreateDirectorySeed {
            epoch: 3,
            revision: 6,
            node_address: owner.node_address.clone(),
            relay_address: owner.relay_address.clone(),
        };
        let mut record = owner.record.unwrap();
        record.state = pb::EnvironmentState::Running as i32;
        record.resources_held = true;
        let fence = directory.create_seed_fence("environment");
        assert!(directory.seed_create(&record, &route, fence).unwrap());

        let mut deleted = record.clone();
        deleted.state = pb::EnvironmentState::Deleted as i32;
        deleted.resources_held = false;
        deleted.revision += 1;
        directory
            .put(pb::GetEnvironmentResponse {
                record: Some(deleted),
                node_address: route.node_address.clone(),
                relay_address: route.relay_address.clone(),
            })
            .unwrap();
        assert!(!directory.seed_create(&record, &route, fence).unwrap());
        assert_eq!(
            directory.get("environment").unwrap_err().code(),
            tonic::Code::NotFound
        );

        directory
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 3,
                revision: 7,
                base_revision: 5,
                deleted: vec!["environment".into()],
                ..Default::default()
            })
            .unwrap();
        let fresh_fence = directory.create_seed_fence("environment");
        assert!(!directory.seed_create(&record, &route, fresh_fence).unwrap());
    }

    #[test]
    fn old_stream_deletion_cannot_remove_seeded_recreated_environment() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 3,
                revision: 5,
                reset: true,
                ..Default::default()
            })
            .unwrap();
        let mut record = entry("environment", 9, 3).record.unwrap();
        record.state = pb::EnvironmentState::Running as i32;
        let seed = pb::CreateDirectorySeed {
            epoch: 3,
            revision: 7,
            node_address: "node:9000".into(),
            relay_address: "node:9443".into(),
        };
        assert!(directory.seed_create(&record, &seed, 0).unwrap());
        directory
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 3,
                revision: 6,
                base_revision: 5,
                deleted: vec!["environment".into()],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(directory.get("environment").unwrap().record, Some(record));
        directory
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 3,
                revision: 8,
                base_revision: 6,
                deleted: vec!["environment".into()],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            directory.get("environment").unwrap_err().code(),
            tonic::Code::NotFound
        );
    }

    fn entry(id: &str, generation: u64, revision: u64) -> pb::PublishedEnvironment {
        pb::PublishedEnvironment {
            compatibility: None,
            record: Some(pb::EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                spec: Some(pb::EnvironmentSpec {
                    compatibility: None,
                    id: id.into(),
                    tenant_id: "tenant".into(),
                    ..Default::default()
                }),
                assignment: Some(pb::Assignment {
                    environment_id: id.into(),
                    node_id: "node".into(),
                    generation,
                    ..Default::default()
                }),
                revision,
                ..Default::default()
            }),
            node_address: "node:9000".into(),
            relay_address: "node:9443".into(),
        }
    }

    fn frame(
        epoch: u64,
        revision: u64,
        base_revision: u64,
        reset: bool,
        upserts: Vec<pb::PublishedEnvironment>,
        deleted: Vec<&str>,
    ) -> pb::EnvironmentDirectoryFrame {
        pb::EnvironmentDirectoryFrame {
            batch: None,
            epoch,
            revision,
            base_revision,
            reset,
            upserts,
            deleted: deleted.into_iter().map(str::to_owned).collect(),
        }
    }

    #[test]
    fn prepared_gap_keeps_protocol_error_precedence_and_clears_directory() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        let mut invalid = entry("invalid", 1, 1);
        invalid.node_address.clear();
        let prepared = PreparedDirectoryFrame::new(frame(7, 12, 9, false, vec![invalid], vec![]));
        let error = directory.update_prepared(prepared).unwrap_err();
        assert_eq!(error.code(), tonic::Code::OutOfRange);
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn shared_owner_remains_a_snapshot_across_prepared_updates_and_retirement() {
        let mut directory = EnvironmentDirectory::default();
        let prepared =
            PreparedDirectoryFrame::new(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]));
        directory.update_prepared(prepared).unwrap();
        let first = directory.get_shared("one").unwrap();
        assert!(Arc::ptr_eq(&first, &directory.get_shared("one").unwrap()));

        let prepared =
            PreparedDirectoryFrame::new(frame(7, 11, 10, false, vec![entry("one", 1, 2)], vec![]));
        directory.update_prepared(prepared).unwrap();
        let current = directory.get_shared("one").unwrap();
        let mut retired = current.as_ref().clone();
        let record = retired.record.as_mut().unwrap();
        record.state = pb::EnvironmentState::Deleted as i32;
        record.resources_held = false;
        record.revision += 1;
        let fence = directory.create_seed_fence("one");
        let retired = PreparedOwner::new(retired).unwrap();
        directory.put_prepared(retired).unwrap();

        assert_ne!(directory.create_seed_fence("one"), fence);
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::NotFound
        );
        assert_eq!(first.record.as_ref().unwrap().revision, 1);
        assert_eq!(current.record.as_ref().unwrap().revision, 2);
    }

    #[test]
    fn prepared_delete_and_delayed_put_preserve_newer_seed() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        let delayed = PreparedDirectoryFrame::new(frame(7, 11, 10, false, vec![], vec!["one"]));
        let mut deleted = entry("one", 1, 2);
        deleted.record.as_mut().unwrap().state = pb::EnvironmentState::Deleted as i32;
        let retired = PreparedOwner::new(response(deleted).unwrap().1).unwrap();

        let mut current = entry("one", 2, 1).record.unwrap();
        current.state = pb::EnvironmentState::Running as i32;
        let seed = pb::CreateDirectorySeed {
            epoch: 7,
            revision: 12,
            node_address: "node:9000".into(),
            relay_address: "node:9443".into(),
        };
        let fence = directory.create_seed_fence("one");
        assert!(directory.seed_create(&current, &seed, fence).unwrap());

        directory.update_prepared(delayed).unwrap();
        directory.put_prepared(retired).unwrap();

        assert_eq!(directory.get("one").unwrap().record, Some(current));
        assert_eq!(directory.create_seed_fence("one"), fence);
    }

    #[test]
    fn confirmed_delete_removes_the_old_name_without_waiting_for_watch() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        let mut deleted = entry("one", 1, 2);
        deleted.record.as_mut().unwrap().state = pb::EnvironmentState::Deleted as i32;
        deleted.record.as_mut().unwrap().resources_held = false;
        directory.put(response(deleted).unwrap().1).unwrap();
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::NotFound
        );
        assert!(directory.entries.is_empty());
    }

    #[test]
    fn late_delete_result_never_removes_a_newer_generation() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 2, 1)], vec![]))
            .unwrap();
        let mut deleted = entry("one", 1, 99);
        deleted.record.as_mut().unwrap().state = pb::EnvironmentState::Deleted as i32;
        deleted.record.as_mut().unwrap().resources_held = false;
        directory.put(response(deleted).unwrap().1).unwrap();
        assert_eq!(
            directory
                .get("one")
                .unwrap()
                .record
                .unwrap()
                .assignment
                .unwrap()
                .generation,
            2
        );
    }

    #[test]
    fn delete_result_after_watch_removal_does_not_reinsert_old_ownership() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![], vec![]))
            .unwrap();
        let mut deleted = entry("one", 1, 2);
        deleted.record.as_mut().unwrap().state = pb::EnvironmentState::Deleted as i32;
        deleted.record.as_mut().unwrap().resources_held = false;
        directory.put(response(deleted).unwrap().1).unwrap();
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::NotFound
        );
        assert!(directory.entries.is_empty());
    }

    #[test]
    fn full_then_incremental_updates_and_deletes() {
        let mut directory = EnvironmentDirectory::default();
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::Unavailable
        );
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        assert_eq!(directory.get("one").unwrap().record.unwrap().revision, 1);
        directory
            .update(frame(7, 12, 10, false, vec![entry("one", 1, 2)], vec![]))
            .unwrap();
        assert_eq!(directory.get("one").unwrap().record.unwrap().revision, 2);
        directory
            .update(frame(7, 13, 12, false, vec![], vec!["one"]))
            .unwrap();
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::NotFound
        );
    }

    #[test]
    fn targeted_owner_is_queryable_before_the_first_full_snapshot() {
        let mut directory = EnvironmentDirectory::default();
        let (_, owner) = response(entry("local", 1, 1)).unwrap();

        directory.put(owner).unwrap();

        assert_eq!(
            directory
                .get("local")
                .unwrap()
                .record
                .unwrap()
                .spec
                .unwrap()
                .id,
            "local"
        );
        assert_eq!(
            directory.get("missing").unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn revision_gap_or_epoch_change_requires_reset() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        assert_eq!(
            directory
                .update(frame(7, 12, 9, false, vec![], vec![]))
                .unwrap_err()
                .code(),
            tonic::Code::OutOfRange
        );
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            directory
                .update(frame(8, 13, 12, false, vec![], vec![]))
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        directory
            .update(frame(8, 20, 0, true, vec![entry("two", 2, 1)], vec![]))
            .unwrap();
        assert!(directory.get("two").is_ok());
    }

    #[test]
    fn publication_frames_keep_their_pending_entries() {
        let mut directory = EnvironmentDirectory::default();
        let mut pending = entry("one", 1, 0);
        pending.record.as_mut().unwrap().state = pb::EnvironmentState::Pending as i32;
        directory
            .update(frame(7, 10, 0, true, vec![pending.clone()], vec![]))
            .unwrap();
        assert_eq!(directory.get("one").unwrap().record.unwrap().revision, 0);
        directory
            .update(frame(7, 11, 10, false, vec![], vec!["one"]))
            .unwrap();
        directory
            .update(frame(7, 12, 11, false, vec![pending], vec![]))
            .unwrap();
        assert_eq!(
            directory.get("one").unwrap().record.unwrap().state,
            pb::EnvironmentState::Pending as i32
        );
    }

    #[test]
    fn unpublished_owner_never_overwrites_or_recreates_a_published_entry() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 2, 4)], vec![]))
            .unwrap();
        let mut pending = entry("one", 3, 0);
        pending.record.as_mut().unwrap().state = pb::EnvironmentState::Pending as i32;
        let pending = pb::GetEnvironmentResponse {
            record: pending.record,
            node_address: pending.node_address,
            relay_address: pending.relay_address,
        };
        directory.put(pending.clone()).unwrap();
        let retained = directory.get("one").unwrap().record.unwrap();
        assert_eq!(retained.assignment.unwrap().generation, 2);
        assert_eq!(retained.revision, 4);
        directory
            .update(frame(7, 11, 10, false, vec![], vec!["one"]))
            .unwrap();
        directory.put(pending.clone()).unwrap();
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::NotFound
        );
        directory.clear();
        directory.put(pending).unwrap();
        directory
            .update(frame(7, 12, 0, true, vec![entry("one", 4, 1)], vec![]))
            .unwrap();
        let recreated = directory.get("one").unwrap().record.unwrap();
        assert_eq!(recreated.assignment.unwrap().generation, 4);
        assert_eq!(recreated.revision, 1);
    }

    #[test]
    fn stale_local_results_never_replace_newer_ownership() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 2, 4)], vec![]))
            .unwrap();
        let stale = entry("one", 1, 99);
        directory
            .put(pb::GetEnvironmentResponse {
                record: stale.record,
                node_address: stale.node_address,
                relay_address: stale.relay_address,
            })
            .unwrap();
        let assignment = directory
            .get("one")
            .unwrap()
            .record
            .unwrap()
            .assignment
            .unwrap();
        assert_eq!(assignment.generation, 2);
    }

    #[test]
    fn delayed_incremental_never_reverts_a_newer_targeted_read() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(7, 10, 0, true, vec![entry("one", 1, 1)], vec![]))
            .unwrap();
        let current = entry("one", 2, 4);
        directory
            .put(pb::GetEnvironmentResponse {
                record: current.record,
                node_address: current.node_address,
                relay_address: current.relay_address,
            })
            .unwrap();
        directory
            .update(frame(7, 11, 10, false, vec![entry("one", 1, 2)], vec![]))
            .unwrap();
        let record = directory.get("one").unwrap().record.unwrap();
        assert_eq!(record.assignment.unwrap().generation, 2);
        assert_eq!(record.revision, 4);
    }

    #[test]
    fn detached_large_frame_is_atomic_and_retries_local_mutations() {
        let mut directory = EnvironmentDirectory::default();
        let generation = directory.begin_subscription(Arc::new(AtomicBool::new(true)));
        directory
            .update(frame(
                7,
                10,
                0,
                true,
                (0..10_000)
                    .map(|i| entry(&format!("environment-{i:05}"), 1, 1))
                    .collect(),
                vec![],
            ))
            .unwrap();
        let delta = PreparedDirectoryFrame::new(frame(
            7,
            11,
            10,
            false,
            (0..5_000)
                .map(|i| entry(&format!("environment-{i:05}"), 1, 2))
                .collect(),
            vec![],
        ));
        let capture = |directory: &EnvironmentDirectory| {
            let mut snapshot = directory.frame_snapshot(generation).unwrap();
            loop {
                let chunk = directory.frame_snapshot_chunk(&snapshot).unwrap().unwrap();
                assert!(chunk.entries.len() <= FRAME_SNAPSHOT_CHUNK);
                if snapshot.extend(chunk) {
                    break;
                }
                assert!(
                    snapshot.directory.entries.is_empty(),
                    "capture must defer tree building to the blocking pool"
                );
            }
            snapshot
        };
        let mut prepared = capture(&directory)
            .prepare(std::slice::from_ref(&delta))
            .unwrap();
        assert_eq!(directory.cursor(), Some((7, 10)));
        assert_eq!(
            directory
                .get("environment-00000")
                .unwrap()
                .record
                .unwrap()
                .revision,
            1
        );
        let (record, seed) = running_create();
        directory.seed_create(&record, &seed, 0).unwrap();
        assert!(!directory
            .publish_frame_snapshot(&mut prepared, generation)
            .unwrap());
        let mut prepared = capture(&directory)
            .prepare(std::slice::from_ref(&delta))
            .unwrap();
        let old_owner = Arc::as_ptr(&directory.entries["environment-00000"]);
        let new_owner = Arc::as_ptr(&prepared.directory.entries["environment-00000"]);
        let old_refs = Arc::strong_count(&directory.entries["environment-00000"]);
        let new_refs = Arc::strong_count(&prepared.directory.entries["environment-00000"]);
        assert!(directory
            .publish_frame_snapshot(&mut prepared, generation)
            .unwrap());
        assert_eq!(
            Arc::as_ptr(&directory.entries["environment-00000"]),
            new_owner
        );
        assert_eq!(
            Arc::as_ptr(&prepared.directory.entries["environment-00000"]),
            old_owner
        );
        assert_eq!(
            Arc::strong_count(&directory.entries["environment-00000"]),
            new_refs,
            "publication swaps trees without cloning or destroying individual owners"
        );
        assert_eq!(
            Arc::strong_count(&prepared.directory.entries["environment-00000"]),
            old_refs
        );

        assert_eq!(directory.cursor(), Some((7, 11)));
        assert_eq!(
            directory
                .get("environment-00000")
                .unwrap()
                .record
                .unwrap()
                .revision,
            2
        );
        assert!(directory.get("environment").is_ok());
        let mut conflicting = capture(&directory).prepare(&[]).unwrap();
        let replacement = entry("environment-00001", 2, 4);
        directory
            .put(pb::GetEnvironmentResponse {
                record: replacement.record,
                node_address: replacement.node_address,
                relay_address: replacement.relay_address,
            })
            .unwrap();
        assert!(!directory
            .publish_frame_snapshot(&mut conflicting, generation)
            .unwrap());
        let mut conflicting = capture(&directory).prepare(&[]).unwrap();
        directory.clear();
        assert!(directory
            .frame_snapshot_chunk(&conflicting)
            .unwrap()
            .is_none());
        assert!(!directory
            .publish_frame_snapshot(&mut conflicting, generation)
            .unwrap());
        let mut stale = capture(&directory).prepare(&[]).unwrap();
        directory.begin_subscription(Arc::new(AtomicBool::new(true)));
        assert_eq!(
            directory
                .publish_frame_snapshot(&mut stale, generation)
                .unwrap_err()
                .code(),
            tonic::Code::Cancelled
        );
    }

    #[test]
    fn incremental_update_does_not_clone_a_large_untouched_directory() {
        let mut directory = EnvironmentDirectory::default();
        let entries = (0..10_000)
            .map(|index| entry(&format!("environment-{index:05}"), 1, 1))
            .collect();
        directory
            .update(frame(7, 10, 0, true, entries, vec![]))
            .unwrap();
        let untouched_address = directory.entries["environment-09999"].node_address.as_ptr();

        directory
            .update(frame(
                7,
                11,
                10,
                false,
                vec![entry("environment-00000", 1, 2)],
                vec![],
            ))
            .unwrap();

        assert_eq!(directory.entries.len(), 10_000);
        assert_eq!(
            directory.entries["environment-09999"].node_address.as_ptr(),
            untouched_address,
            "an incremental frame must not clone entries it does not touch"
        );
    }

    #[test]
    fn invalid_incremental_frame_clears_directory() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(
                7,
                10,
                0,
                true,
                vec![entry("one", 1, 1), entry("two", 1, 1)],
                vec![],
            ))
            .unwrap();
        let mut invalid = entry("invalid", 1, 1);
        invalid.node_address.clear();

        let error = directory
            .update(frame(
                7,
                11,
                10,
                false,
                vec![entry("one", 1, 2), invalid],
                vec![],
            ))
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::DataLoss);
        assert_eq!(
            directory.get("one").unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert!(directory.entries.is_empty());
    }

    #[test]
    fn synchronized_pages_are_bounded_and_stably_ordered() {
        let mut directory = EnvironmentDirectory::default();
        assert_eq!(
            directory
                .page(None, NonZeroUsize::new(1).unwrap(), |_| Ok(true))
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        directory
            .update(frame(
                7,
                10,
                0,
                true,
                vec![entry("two", 1, 1), entry("one", 1, 1)],
                vec![],
            ))
            .unwrap();
        let first = directory
            .page(None, NonZeroUsize::new(1).unwrap(), |_| Ok(true))
            .unwrap();
        let ids: Vec<_> = first
            .entries
            .iter()
            .map(|value| {
                value
                    .record
                    .as_ref()
                    .unwrap()
                    .spec
                    .as_ref()
                    .unwrap()
                    .id
                    .as_str()
            })
            .collect();
        assert_eq!(ids, ["one"]);
        assert_eq!(first.next_after.as_deref(), Some("one"));
        let second = directory
            .page(
                first.next_after.as_deref(),
                NonZeroUsize::new(1).unwrap(),
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.next_after, None);
        assert_eq!(
            second.entries[0]
                .record
                .as_ref()
                .unwrap()
                .spec
                .as_ref()
                .unwrap()
                .id,
            "two"
        );
        directory
            .update(frame(7, 11, 10, false, vec![], vec!["one"]))
            .unwrap();
        assert_eq!(
            directory
                .page(Some("one"), NonZeroUsize::new(1).unwrap(), |_| Ok(true))
                .unwrap()
                .entries
                .len(),
            1
        );
        directory.clear();
        assert_eq!(
            directory
                .page(None, NonZeroUsize::new(1).unwrap(), |_| Ok(true))
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn page_skips_invisible_entries_without_exceeding_the_clone_budget() {
        let mut directory = EnvironmentDirectory::default();
        directory
            .update(frame(
                7,
                10,
                0,
                true,
                (0..10_000)
                    .map(|index| entry(&format!("environment-{index:05}"), 1, 1))
                    .collect(),
                vec![],
            ))
            .unwrap();

        let page = directory
            .page(None, NonZeroUsize::new(100).unwrap(), |value| {
                let id = &value.record.as_ref().unwrap().spec.as_ref().unwrap().id;
                Ok(id.ends_with('0'))
            })
            .unwrap();

        assert_eq!(page.entries.len(), 100);
        assert_eq!(page.next_after.as_deref(), Some("environment-00990"));
    }

    #[test]
    fn request_receipt_index_tracks_reset_delta_and_put() {
        let mut directory = EnvironmentDirectory::default();
        let mut first = entry("env-a", 1, 1);
        first.record.as_mut().unwrap().creation_request_id = "req-a".into();
        directory
            .update(frame(7, 1, 0, true, vec![first], vec![]))
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-a")
            .unwrap()
            .is_some());

        let mut second = entry("env-b", 1, 1);
        second.record.as_mut().unwrap().creation_request_id = "req-b".into();
        directory
            .update(frame(7, 2, 1, false, vec![second], vec![]))
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-b")
            .unwrap()
            .is_some());

        let mut replaced = entry("env-a", 1, 2);
        replaced.record.as_mut().unwrap().creation_request_id = "req-a2".into();
        directory
            .update(frame(7, 3, 2, false, vec![replaced], vec![]))
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-a")
            .unwrap()
            .is_none());
        assert!(directory
            .get_by_request_id("tenant", "req-a2")
            .unwrap()
            .is_some());

        directory
            .update(frame(7, 4, 3, false, vec![], vec!["env-a"]))
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-a2")
            .unwrap()
            .is_none());

        let mut owner = entry("env-c", 1, 1);
        owner.record.as_mut().unwrap().creation_request_id = "req-c".into();
        directory
            .put(pb::GetEnvironmentResponse {
                record: owner.record,
                node_address: owner.node_address,
                relay_address: owner.relay_address,
            })
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-c")
            .unwrap()
            .is_some());

        let mut deleted = entry("env-c", 1, 2);
        deleted.record.as_mut().unwrap().creation_request_id = "req-c".into();
        deleted.record.as_mut().unwrap().state = pb::EnvironmentState::Deleted as i32;
        deleted.record.as_mut().unwrap().resources_held = false;
        directory
            .put(pb::GetEnvironmentResponse {
                record: deleted.record,
                node_address: deleted.node_address,
                relay_address: deleted.relay_address,
            })
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-c")
            .unwrap()
            .is_none());

        directory
            .update(frame(8, 1, 0, true, vec![], vec![]))
            .unwrap();
        assert!(directory
            .get_by_request_id("tenant", "req-b")
            .unwrap()
            .is_none());
    }
}
