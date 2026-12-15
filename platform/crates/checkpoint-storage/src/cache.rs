//! Cache accounting under the caller's metadata lock. No filesystem operations.
use std::sync::Arc;

/// The resident entry owns one reference. Consumers hold a pin for as long as
/// they need the path, including while a download is being materialized.
#[derive(Default)]
pub struct CacheSlot {
    pub bytes: u64,
    pub(crate) owner: Arc<()>,
}

impl CacheSlot {
    pub fn new(bytes: u64) -> Self {
        Self {
            bytes,
            ..Self::default()
        }
    }

    pub fn pin(&self) -> Arc<()> {
        self.owner.clone()
    }

    pub fn idle(&self) -> bool {
        Arc::strong_count(&self.owner) == 1
    }
}

pub struct Usage<'a, T> {
    pub bytes: u64,
    pub entries: usize,
    pub oldest: Option<(&'a str, T)>,
}

/// Scan once without allocating a list under the metadata lock. Pass only
/// chargeable entries. None charges bytes but excludes the entry from LRU.
pub fn usage<'a, T: Ord>(entries: impl Iterator<Item = (&'a str, u64, Option<T>)>) -> Usage<'a, T> {
    let mut usage = Usage {
        bytes: 0,
        entries: 0,
        oldest: None,
    };
    for (id, bytes, used) in entries {
        usage.bytes = usage.bytes.saturating_add(bytes);
        usage.entries += 1;
        if let Some(used) = used {
            if usage.oldest.as_ref().is_none_or(|(_, time)| used < *time) {
                usage.oldest = Some((id, used));
            }
        }
    }
    usage
}
