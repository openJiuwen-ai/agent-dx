//! Shared pin and LRU accounting. The caller owns the metadata lock and
//! performs any filesystem work after releasing it.
use adx_core::{Error, Result};
use std::sync::Arc;

#[derive(Default)]
pub struct Resident {
    pub bytes: u64,
    pub(crate) pin: Arc<()>,
}

impl Resident {
    pub fn new(bytes: u64) -> Self {
        Self {
            bytes,
            ..Self::default()
        }
    }

    pub fn pin(&self) -> Arc<()> {
        self.pin.clone()
    }

    pub fn idle(&self) -> bool {
        Arc::strong_count(&self.pin) == 1
    }
}

pub enum Budget {
    /// Only unpinned, committed checkpoint copies count towards either limit.
    Reusable { bytes: u64, entries: usize },
    /// Execd downloads reserve space before installation, including pinned bytes.
    Total { limit: u64, target: u64 },
}

impl Budget {
    /// None for the access time excludes an entry from eviction. A hard
    /// reservation fails when the remaining entries cannot be reclaimed.
    pub fn victim<'a, T: Ord>(
        self,
        entries: impl Iterator<Item = (&'a str, &'a Resident, Option<T>)>,
    ) -> Result<Option<(&'a str, T)>> {
        let (mut bytes, mut count) = (0u64, 0usize);
        let mut oldest = None;
        for (id, entry, used) in entries {
            if let Some(time) = used.filter(|_| entry.idle()) {
                if oldest.as_ref().is_none_or(|(_, previous)| time < *previous) {
                    oldest = Some((id, time));
                }
            } else if matches!(self, Self::Reusable { .. }) {
                continue;
            }
            bytes = bytes.saturating_add(entry.bytes);
            count += 1;
        }
        match self {
            Self::Reusable {
                bytes: max,
                entries,
            } if bytes <= max && count <= entries => Ok(None),
            Self::Total { target, .. } if bytes <= target => Ok(None),
            Self::Total { limit, .. } if bytes > limit && oldest.is_none() => {
                Err(Error::Unavailable("cache pinned or full".into()))
            }
            _ => Ok(oldest),
        }
    }
}
