//! A process-wide write channel remains reserved until its logical caller
//! stops sending requests. A delayed packet may never replace a newer result.

use super::{PeerError, PeerResult};
use crate::node::rpc::hixl::WRITE_CHANNELS as CHANNELS;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

// Each slot stores its last issued ID. MAX means busy or exhausted. A slot
// can skip any number of generations at a particular Home (other Homes,
// cancellation) without creating holes that the server needs to remember.
struct Channels {
    cursor: AtomicUsize,
    last: [AtomicU64; CHANNELS],
}

impl Channels {
    const fn new() -> Self {
        Self {
            cursor: AtomicUsize::new(0),
            last: [const { AtomicU64::new(0) }; CHANNELS],
        }
    }

    fn acquire(&self) -> PeerResult<Lease<'_>> {
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        for offset in 0..CHANNELS {
            let index = start.wrapping_add(offset) % CHANNELS;
            let slot = &self.last[index];
            let previous = slot.swap(u64::MAX, Ordering::AcqRel);
            let id = if previous == 0 {
                index as u64 + 1
            } else if let Some(id) = previous.checked_add(CHANNELS as u64) {
                id
            } else {
                continue;
            };
            return Ok(Lease { slot, id });
        }
        Err(PeerError::coded(
            afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
            "OwnerFiles write channels busy or exhausted",
        ))
    }
}

pub(super) struct Lease<'a> {
    slot: &'a AtomicU64,
    pub(super) id: u64,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.slot.store(self.id, Ordering::Release);
    }
}

pub(super) fn acquire() -> PeerResult<Lease<'static>> {
    static IDS: Channels = Channels::new();
    IDS.acquire()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_lease_survives_wraparound_and_skips_cancelled_numbers() {
        let ids = Channels::new();
        let first = ids.acquire().unwrap();
        let other = ids.acquire().unwrap();
        assert_ne!(first.id, other.id);
        drop(other); // cancelled before dispatch
        for _ in 0..CHANNELS * 2 {
            let later = ids.acquire().unwrap();
            assert_ne!(later.id % CHANNELS as u64, first.id % CHANNELS as u64);
        }
        let old = first.id;
        drop(first);
        let next = (0..CHANNELS)
            .map(|_| ids.acquire().unwrap())
            .find(|lease| lease.id % CHANNELS as u64 == old % CHANNELS as u64)
            .unwrap();
        assert!(next.id > old);
    }

    #[test]
    fn occupied_channels_never_issue_the_same_slot_concurrently() {
        let ids = Channels::new();
        let guards: Vec<_> = (0..CHANNELS).map(|_| ids.acquire().unwrap()).collect();
        assert!(ids.acquire().is_err());
        drop(guards);
        assert!(ids.acquire().is_ok());
    }
}
