//! Logical write receipts outlive transport tickets. Only an authenticated, authorized
//! request may consult the table. Neither the payload nor a window grant is retained.

use super::{
    OwnerFilesHandler, OwnerWriteReply, OwnerWriteRequest, PresentedRootAccess, RemoteFile, Status,
    coded_status, error_to_status, presented_access, remote_file_for_handle, required_handle,
};
use afs_protocol::node_data::OwnerQueryWriteResultRequest;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};

const MAX_RECEIPTS: usize = 4096;
const MAX_SESSIONS: usize = 1024;

type Outcome = Result<u32, Status>;

#[derive(Clone, Default)]
pub(super) struct WriteReceipts(Arc<Mutex<HashMap<blake3::Hash, Session>>>);

#[derive(Default)]
struct Session {
    // The VFS holds the sole strong reference until authoritative fencing.
    // No timeout: a live process can still retry any retained write ID.
    lifetime: Option<Weak<()>>,
    // Exact tombstones: sequence gaps can belong to other Homes or to a
    // delayed operation. A single high-water mark would reject either one.
    retired: BTreeMap<u64, [u64; 64]>,
    full_pages: BTreeMap<u64, u64>,
    records: BTreeMap<u64, Record>,
}

struct Record {
    fingerprint: blake3::Hash,
    outcome: Option<Outcome>,
}

impl Record {
    fn replay(&self, fingerprint: blake3::Hash) -> Outcome {
        if self.fingerprint != fingerprint {
            return Err(invalid(
                "OwnerFiles write ID reused with different arguments",
            ));
        }
        self.outcome.clone().unwrap_or_else(|| Err(unknown()))
    }
}

// Bound sparse sequences as well as the live table. At most 2 MiB of bitmaps
// per holder session. Exhaustion fails closed instead of forgetting old IDs.
const MAX_RETIRED_PAGES: usize = 4096;

impl Session {
    fn fenced(&self) -> bool {
        self.lifetime
            .as_ref()
            .is_some_and(|token| token.strong_count() == 0)
    }

    fn reclaimable(&self) -> bool {
        self.fenced() && self.records.values().all(|record| record.outcome.is_some())
    }

    fn bit(id: u64) -> (u64, usize, u64) {
        (id / 4096, ((id / 64) % 64) as usize, 1 << (id % 64))
    }

    fn retired(&self, id: u64) -> bool {
        let (page, word, bit) = Self::bit(id);
        self.retired
            .get(&page)
            .is_some_and(|bits| bits[word] & bit != 0)
            || self
                .full_pages
                .range(..=page)
                .next_back()
                .is_some_and(|(_, &end)| end >= page)
    }

    fn make_room(&mut self) -> Result<(), Status> {
        if self.records.len() < MAX_RECEIPTS {
            return Ok(());
        }
        let Some((&oldest, record)) = self.records.first_key_value() else {
            return Err(full());
        };
        if record.outcome.is_none() {
            return Err(full());
        }
        self.retire(oldest)?;
        self.records.pop_first();
        Ok(())
    }

    fn retire(&mut self, id: u64) -> Result<(), Status> {
        let (page, word, bit) = Self::bit(id);
        if self.retired.len() + self.full_pages.len() >= MAX_RETIRED_PAGES
            && !self.retired.contains_key(&page)
        {
            return Err(full());
        }
        let bits = self.retired.entry(page).or_insert([0; 64]);
        bits[word] |= bit;
        if bits[word] != u64::MAX || !bits.iter().all(|&value| value == u64::MAX) {
            return Ok(());
        }
        // Merge only completely retired pages. Page indices are at most u64::MAX / 4096.
        self.retired.remove(&page);
        let mut start = page;
        if let Some((&left, &end)) = self.full_pages.range(..page).next_back()
            && end + 1 == page
        {
            start = left;
            self.full_pages.remove(&left);
        }
        let end = self.full_pages.remove(&(page + 1)).unwrap_or(page);
        self.full_pages.insert(start, end);
        Ok(())
    }
}

struct WriteKey {
    session: blake3::Hash,
    id: u64,
}

impl WriteKey {
    fn new(peer: &str, holder: &str, home: &str, id: &str) -> Result<Self, Status> {
        let id = sequence(id)?;
        Ok(Self {
            session: hash_fields(&[peer.as_bytes(), holder.as_bytes(), home.as_bytes()]),
            id,
        })
    }
}

pub(super) fn sequence(id: &str) -> Result<u64, Status> {
    id.parse::<u64>()
        .ok()
        .filter(|&seq| seq != 0 && !id.starts_with(['0', '+']))
        .ok_or_else(|| invalid("OwnerFiles write ID is invalid"))
}

fn hash_fields(fields: &[&[u8]]) -> blake3::Hash {
    let mut hash = blake3::Hasher::new();
    for field in fields {
        hash.update(&(field.len() as u64).to_le_bytes());
        hash.update(field);
    }
    hash.finalize()
}

pub(super) struct WriteIdentity {
    key: WriteKey,
    fingerprint: blake3::Hash,
}

impl WriteIdentity {
    pub(super) fn new(
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        request: &OwnerQueryWriteResultRequest,
    ) -> Result<Self, Status> {
        let key = WriteKey::new(
            peer,
            &access.session_id,
            &access.home_session_id,
            &request.write_id,
        )?;
        if request.data_checksum.len() != 32 {
            return Err(invalid("OwnerFiles write receipt requires a BLAKE3 digest"));
        }
        // The authorized opaque open binds the file identity and O_APPEND flag.
        let fingerprint = hash_fields(&[
            access.id.0.as_bytes(),
            &access.epoch.to_le_bytes(),
            access.home_node_id.as_bytes(),
            access.holder_node_id.as_bytes(),
            &access.access_generation.to_le_bytes(),
            access.fencing_token.as_bytes(),
            &file.handle,
            &request.offset.to_le_bytes(),
            &request.length.to_le_bytes(),
            &[u8::from(request.kill_suidgid)],
            &request.data_checksum,
        ]);
        Ok(Self { key, fingerprint })
    }
}

impl WriteReceipts {
    fn query(&self, key: &WriteKey, fingerprint: blake3::Hash) -> Outcome {
        let sessions = self.0.lock().map_err(|_| unknown())?;
        sessions
            .get(&key.session)
            .and_then(|session| session.records.get(&key.id))
            .ok_or_else(unknown)?
            .replay(fingerprint)
    }

    #[cfg(test)]
    fn execute(
        &self,
        key: WriteKey,
        fingerprint: blake3::Hash,
        write: impl FnOnce() -> Outcome,
    ) -> Outcome {
        self.execute_tracked(key, fingerprint, || Ok(None), write)
    }

    fn execute_tracked(
        &self,
        key: WriteKey,
        fingerprint: blake3::Hash,
        track: impl FnOnce() -> Result<Option<Weak<()>>, Status>,
        write: impl FnOnce() -> Outcome,
    ) -> Outcome {
        // Drop a potentially large retired receipt map outside the global lock.
        let mut retired = None;
        {
            let mut sessions = self.0.lock().map_err(|_| unknown())?;
            let session = if let Some(session) = sessions.get_mut(&key.session) {
                session
            } else {
                // Cold path only. Do not hold the receipt lock while acquiring
                // VFS state. Recheck after racing admissions and retirement.
                drop(sessions);
                let lifetime = track()?;
                sessions = self.0.lock().map_err(|_| unknown())?;
                if lifetime
                    .as_ref()
                    .is_some_and(|token| token.strong_count() == 0)
                {
                    return Err(unknown());
                }
                if sessions.len() >= MAX_SESSIONS && !sessions.contains_key(&key.session) {
                    retired = Some(
                        sessions
                            .extract_if(|_, session| session.reclaimable())
                            .next()
                            .ok_or_else(full)?,
                    );
                }
                sessions.entry(key.session).or_insert_with(|| Session {
                    lifetime,
                    ..Session::default()
                })
            };
            if session.fenced() {
                return Err(unknown());
            }
            if let Some(record) = session.records.get(&key.id) {
                return record.replay(fingerprint);
            }
            if session.retired(key.id) {
                return Err(unknown());
            }
            session.make_room()?;
            session.records.insert(
                key.id,
                Record {
                    fingerprint,
                    outcome: None,
                },
            );
        }
        drop(retired);
        // A panic leaves a pending record; neither cancellation nor an absent
        // receipt can authorize another append. No table lock across file I/O.
        let result = write();
        let mut sessions = self.0.lock().map_err(|_| unknown())?;
        let record = sessions
            .get_mut(&key.session)
            .and_then(|session| session.records.get_mut(&key.id))
            .ok_or_else(unknown)?;
        record.outcome = Some(result.clone());
        result
    }

    pub(super) fn run(
        &self,
        identity: WriteIdentity,
        track: impl FnOnce() -> afs_error::Result<Option<Weak<()>>>,
        write: impl FnOnce() -> Outcome,
    ) -> Outcome {
        self.execute_tracked(
            identity.key,
            identity.fingerprint,
            || track().map_err(|_| unknown()),
            write,
        )
    }

    fn authorize(
        handler: &dyn OwnerFilesHandler,
        peer: &str,
        request: &OwnerQueryWriteResultRequest,
    ) -> Result<WriteIdentity, Status> {
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let handle = required_handle(request.handle.clone(), "OwnerFiles write missing handle")
            .map_err(error_to_status)?;
        let file = remote_file_for_handle(&access, handle.opaque);
        handler
            .authorize_data_write(peer, &access, &file)
            .map_err(error_to_status)?;
        WriteIdentity::new(peer, &access, &file, request)
    }

    pub(super) fn lookup(
        &self,
        handler: &dyn OwnerFilesHandler,
        peer: &str,
        request: OwnerQueryWriteResultRequest,
    ) -> Result<OwnerWriteReply, Status> {
        let identity = Self::authorize(handler, peer, &request)?;
        self.query(&identity.key, identity.fingerprint)
            .map(|written| OwnerWriteReply { written })
    }

    pub(super) fn inline(
        &self,
        handler: &dyn OwnerFilesHandler,
        peer: &str,
        request: OwnerWriteRequest,
    ) -> Result<OwnerWriteReply, Status> {
        if request.write_id.is_empty() {
            return handler.write(peer, request).map_err(error_to_status);
        }
        let query = OwnerQueryWriteResultRequest {
            access: request.access.clone(),
            handle: request.handle.clone(),
            offset: request.offset,
            length: request.length,
            kill_suidgid: request.kill_suidgid,
            write_id: request.write_id.clone(),
            data_checksum: super::checksum_blake3(&request.data),
        };
        let identity = Self::authorize(handler, peer, &query)?;
        let session = &query.access.as_ref().ok_or_else(unknown)?.session_id;
        let written = self.run(
            identity,
            || handler.write_session_lifetime(peer, session),
            || {
                let reply = handler.write(peer, request).map_err(error_to_status)?;
                if reply.written > query.length {
                    return Err(unknown());
                }
                Ok(reply.written)
            },
        )?;
        Ok(OwnerWriteReply { written })
    }
}

pub(super) fn unknown() -> Status {
    coded_status(
        afs_error::NODE_OWNER_WRITE_UNKNOWN,
        "OwnerFiles write result is unavailable",
    )
}

fn full() -> Status {
    coded_status(
        afs_error::NODE_OWNER_WRITE_NOT_EXECUTED,
        "OwnerFiles write receipt capacity exhausted",
    )
}

fn invalid(message: &'static str) -> Status {
    coded_status(afs_error::NODE_TRANSFER_INVALID, message)
}

#[cfg(test)]
mod tests;
