//! A window is either copied once or backed by immutable, completed receive slots.

use super::{BudgetLease, ReadBody};
use prost::bytes::Bytes;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;

pub(super) enum WindowBytes {
    Flat(Bytes),
    Slots { parts: Vec<Bytes>, length: usize },
}

// Any one reply slice keeps the complete batch charged. Drop the native
// reference before returning permits, including on a concurrent last drop.
struct RetainedBatch {
    parts: Vec<Bytes>,
    _receive: OwnedSemaphorePermit,
    _retention: OwnedSemaphorePermit,
    _budget: Option<BudgetLease>,
}

struct SlotView {
    batch: Arc<RetainedBatch>,
    index: usize,
}

impl AsRef<[u8]> for SlotView {
    fn as_ref(&self) -> &[u8] {
        &self.batch.parts[self.index]
    }
}

impl WindowBytes {
    pub(super) fn from_read(body: ReadBody, budget: Option<BudgetLease>) -> Self {
        match body {
            ReadBody::Copied(bytes) => Self::Flat(match budget {
                Some(lease) => lease.into_bytes(bytes),
                None => bytes.into(),
            }),
            ReadBody::Pinned {
                parts,
                receive,
                retention,
            } => {
                let length = parts.iter().map(Bytes::len).sum();
                let batch = Arc::new(RetainedBatch {
                    parts,
                    _receive: receive,
                    _retention: retention,
                    _budget: budget,
                });
                let parts = (0..batch.parts.len())
                    .map(|index| {
                        Bytes::from_owner(SlotView {
                            batch: batch.clone(),
                            index,
                        })
                    })
                    .collect();
                Self::Slots { parts, length }
            }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Flat(bytes) => bytes.len(),
            Self::Slots { length, .. } => *length,
        }
    }

    /// Slot lengths are negotiated independently; don't assume a full prefix.
    pub(super) fn part_at(&self, mut start: usize) -> Option<(&Bytes, usize)> {
        match self {
            Self::Flat(bytes) => (start < bytes.len()).then_some((bytes, start)),
            Self::Slots { parts, .. } => {
                for part in parts {
                    if start < part.len() {
                        return Some((part, start));
                    }
                    start -= part.len();
                }
                None
            }
        }
    }

    #[cfg(test)]
    pub(super) fn to_vec(&self) -> Vec<u8> {
        match self {
            Self::Flat(bytes) => bytes.to_vec(),
            Self::Slots { parts, .. } => parts.iter().flat_map(|b| b.iter().copied()).collect(),
        }
    }
}
