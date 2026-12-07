//! Session-local membership hints, never cached receipt results or Redis authority.
//!
//! Only a complete, transport-fenced set may answer absence. Known membership
//! always requires Redis. Publication guards register membership before sending
//! Redis writes and remain pending until the caller has decoded a successful reply.
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub(super) type Key = [u8; 32];
pub(super) const RETENTION: Duration = Duration::from_secs(600);
const CAPACITY: usize = 4_194_304;
// Idle expiry storms must not turn a speculative lookup into an unbounded lock hold.
const EXPIRY_SWEEP: usize = 64;

pub(super) struct ReceiptHints {
    transport: u64,
    disabled: AtomicBool,
    state: Mutex<State>,
}

struct State {
    complete: bool,
    capacity: usize,
    entries: HashMap<Key, Hint>,
    expiries: BTreeSet<(Instant, Key)>,
}

struct Hint {
    pending: usize,
    expires_at: Option<Instant>,
}

impl State {
    fn prune(&mut self, now: Instant) {
        for _ in 0..EXPIRY_SWEEP {
            let Some((expires, key)) = self.expiries.first().copied() else {
                break;
            };
            if expires > now {
                break;
            }
            self.expiries.remove(&(expires, key));
            if self
                .entries
                .get(&key)
                .is_some_and(|hint| hint.pending == 0 && hint.expires_at == Some(expires))
            {
                self.entries.remove(&key);
            }
        }
    }

    fn expire_key(&mut self, key: Key, now: Instant) {
        let expires = self
            .entries
            .get(&key)
            .filter(|hint| hint.pending == 0)
            .and_then(|hint| hint.expires_at)
            .filter(|expires| *expires <= now);
        if let Some(expires) = expires {
            self.entries.remove(&key);
            self.expiries.remove(&(expires, key));
        }
    }

    fn remember(&mut self, key: Key, expires: Instant) -> bool {
        if let Some(hint) = self.entries.get_mut(&key) {
            // A caller may have captured its timestamp before waiting for this lock.
            // Never shorten a newer write's horizon when that caller arrives late.
            let expires = hint.expires_at.map_or(expires, |old| old.max(expires));
            if hint.pending == 0 {
                if let Some(old) = hint.expires_at {
                    self.expiries.remove(&(old, key));
                }
                self.expiries.insert((expires, key));
            }
            hint.expires_at = Some(expires);
            return true;
        }
        if self.entries.len() >= self.capacity {
            return false;
        }
        self.entries.insert(
            key,
            Hint {
                pending: 0,
                expires_at: Some(expires),
            },
        );
        self.expiries.insert((expires, key));
        true
    }

    fn begin_write(&mut self, keys: &[Key]) -> bool {
        let additions = keys
            .iter()
            .filter(|key| !self.entries.contains_key(*key))
            .count();
        let Some(total) = self.entries.len().checked_add(additions) else {
            return false;
        };
        if total > self.capacity
            || keys.iter().any(|key| {
                self.entries
                    .get(key)
                    .is_some_and(|hint| hint.pending.checked_add(1).is_none())
            })
        {
            return false;
        }
        for &key in keys {
            let hint = self.entries.entry(key).or_insert(Hint {
                pending: 0,
                expires_at: None,
            });
            let Some(pending) = hint.pending.checked_add(1) else {
                return false;
            };
            hint.pending = pending;
            if let Some(expires) = hint.expires_at {
                self.expiries.remove(&(expires, key));
            }
        }
        true
    }

    fn finish_write(&mut self, keys: &[Key], expires: Instant) -> bool {
        for &key in keys {
            let Some(hint) = self.entries.get_mut(&key) else {
                return false;
            };
            let Some(pending) = hint.pending.checked_sub(1) else {
                return false;
            };
            hint.pending = pending;
            let expires = hint.expires_at.map_or(expires, |old| old.max(expires));
            if let Some(old) = hint.expires_at.replace(expires) {
                self.expiries.remove(&(old, key));
            }
            if pending == 0 {
                self.expiries.insert((expires, key));
            }
        }
        true
    }
}

impl ReceiptHints {
    pub(super) fn new(transport: u64, complete: bool) -> Self {
        Self::with_limit(transport, complete, CAPACITY)
    }

    fn with_limit(transport: u64, complete: bool, capacity: usize) -> Self {
        Self {
            transport,
            disabled: AtomicBool::new(false),
            state: Mutex::new(State {
                complete,
                capacity,
                entries: HashMap::new(),
                expiries: BTreeSet::new(),
            }),
        }
    }

    fn lock(&self) -> Option<MutexGuard<'_, State>> {
        if self.disabled.load(Ordering::Acquire) {
            return None;
        }
        match self.state.lock() {
            Ok(state) if !self.disabled.load(Ordering::Acquire) => Some(state),
            Ok(_) => None,
            Err(_) => {
                self.invalidate();
                None
            }
        }
    }

    /// True means the positive hint was accepted, not that Redis has a receipt.
    pub(super) fn remember(&self, key: Key) -> bool {
        self.remember_at(key, Instant::now())
    }

    fn remember_at(&self, key: Key, now: Instant) -> bool {
        let Some(mut state) = self.lock() else {
            return false;
        };
        let Some(expires) = now.checked_add(RETENTION) else {
            self.invalidate();
            return false;
        };
        state.prune(now);
        if !state.remember(key, expires) {
            self.invalidate();
            return false;
        }
        !self.disabled.load(Ordering::Acquire)
    }

    /// The caller must have completed its epoch-fenced SCAN on this transport.
    /// This cannot revive a disabled set; rebuild the Session instead.
    pub(super) fn complete_seed(&self) {
        if let Some(mut state) = self.lock() {
            state.complete = true;
        }
    }

    /// A positive, incomplete, uncertain or differently transported lookup is false.
    pub(super) fn is_missing(&self, key: Key, transport: u64) -> bool {
        self.is_missing_at(key, transport, Instant::now())
    }

    fn is_missing_at(&self, key: Key, transport: u64, now: Instant) -> bool {
        if transport != self.transport {
            self.invalidate();
            return false;
        }
        let Some(mut state) = self.lock() else {
            return false;
        };
        state.prune(now);
        state.expire_key(key, now);
        state.complete
            && !state.entries.contains_key(&key)
            && !self.disabled.load(Ordering::Acquire)
    }

    pub(super) fn invalidate(&self) {
        // Never lock here: cancellation may invalidate while another caller owns it.
        self.disabled.store(true, Ordering::Release);
    }

    pub(super) fn begin_write(self: &Arc<Self>, keys: Vec<Key>) -> Pending {
        self.begin_write_at(keys, Instant::now())
    }

    fn begin_write_at(self: &Arc<Self>, mut keys: Vec<Key>, now: Instant) -> Pending {
        keys.sort_unstable();
        keys.dedup();
        let mut pending = Pending {
            hints: self.clone(),
            keys,
            active: false,
        };
        let Some(mut state) = self.lock() else {
            return pending;
        };
        state.prune(now);
        if state.begin_write(&pending.keys) {
            pending.active = true;
        } else {
            self.invalidate();
        }
        pending
    }

    fn finish_write(&self, keys: &[Key], now: Instant) {
        let Some(mut state) = self.lock() else {
            return;
        };
        let Some(expires) = now.checked_add(RETENTION) else {
            self.invalidate();
            return;
        };
        if !state.finish_write(keys, expires) {
            self.invalidate();
        }
    }
}

#[must_use = "keep the guard through Redis publication and successful reply decoding"]
pub(super) struct Pending {
    hints: Arc<ReceiptHints>,
    keys: Vec<Key>,
    active: bool,
}

impl Pending {
    pub(super) fn finish(self, success: bool) {
        self.finish_at(success, Instant::now());
    }

    fn finish_at(mut self, success: bool, now: Instant) {
        if !success {
            self.hints.invalidate();
        } else if self.active {
            self.hints.finish_write(&self.keys, now);
        }
        self.active = false;
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.active {
            self.hints.invalidate();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(value: u8) -> Key {
        [value; 32]
    }

    #[test]
    fn negative_answers_require_complete_seed_and_positive_hits_are_not_answers() {
        let now = Instant::now();
        let hints = ReceiptHints::new(7, false);
        assert!(!hints.is_missing_at(key(1), 7, now));
        assert!(hints.remember_at(key(1), now));
        hints.complete_seed();
        assert!(!hints.is_missing_at(key(1), 7, now));
        assert!(hints.is_missing_at(key(2), 7, now));
    }

    #[test]
    fn transport_mismatch_permanently_disables_negative_answers() {
        let now = Instant::now();
        let hints = ReceiptHints::new(7, true);
        assert!(hints.is_missing_at(key(1), 7, now));
        assert!(!hints.is_missing_at(key(1), 8, now));
        hints.complete_seed();
        assert!(!hints.is_missing_at(key(1), 7, now));
        assert!(!hints.remember_at(key(1), now));
    }

    #[test]
    fn positive_hint_expires_after_retention_and_refresh_has_one_expiry() {
        let now = Instant::now();
        let hints = ReceiptHints::new(7, true);
        for second in 0..1_000 {
            assert!(hints.remember_at(key(1), now + Duration::from_secs(second)));
        }
        {
            let state = hints.state.lock().unwrap();
            assert_eq!(state.entries.len(), 1);
            assert_eq!(state.expiries.len(), 1);
        }
        assert!(!hints.is_missing_at(key(1), 7, now + Duration::from_secs(1_598)));
        assert!(hints.is_missing_at(key(1), 7, now + Duration::from_secs(1_599)));
    }

    #[test]
    fn a_delayed_remember_cannot_shorten_a_newer_positive_horizon() {
        let now = Instant::now();
        let hints = ReceiptHints::new(7, true);
        assert!(hints.remember_at(key(1), now + Duration::from_secs(100)));
        assert!(hints.remember_at(key(1), now));
        assert!(!hints.is_missing_at(key(1), 7, now + RETENTION + Duration::from_secs(50)));
        assert!(hints.is_missing_at(key(1), 7, now + RETENTION + Duration::from_secs(100)));
        assert!(hints.state.lock().unwrap().expiries.is_empty());
    }

    #[test]
    fn pending_write_outlives_ttl_and_success_retains_for_a_full_new_ttl() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::new(7, true));
        assert!(hints.remember_at(key(1), now));
        let pending = hints.begin_write_at(vec![key(1)], now);
        let finish = now + RETENTION + RETENTION;
        assert!(!hints.is_missing_at(key(1), 7, finish));
        assert_eq!(hints.state.lock().unwrap().expiries.len(), 0);
        pending.finish_at(true, finish);
        assert!(!hints.is_missing_at(key(1), 7, finish + RETENTION - Duration::from_secs(1)));
        assert!(hints.is_missing_at(key(1), 7, finish + RETENTION));
    }

    #[test]
    fn overlapping_writes_and_duplicate_keys_keep_one_pending_membership() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::new(7, true));
        let first = hints.begin_write_at(vec![key(1), key(1)], now);
        let second = hints.begin_write_at(vec![key(1)], now);
        assert_eq!(hints.state.lock().unwrap().entries[&key(1)].pending, 2);
        first.finish_at(true, now + RETENTION);
        assert!(!hints.is_missing_at(key(1), 7, now + RETENTION + RETENTION));
        second.finish_at(true, now + RETENTION + RETENTION);
        assert_eq!(hints.state.lock().unwrap().expiries.len(), 1);
        assert!(hints.is_missing_at(key(1), 7, now + RETENTION * 3));
    }

    #[test]
    fn overlapping_finish_order_cannot_shorten_an_already_successful_write() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::new(7, true));
        let first = hints.begin_write_at(vec![key(1)], now);
        let second = hints.begin_write_at(vec![key(1)], now);
        first.finish_at(true, now + Duration::from_secs(100));
        second.finish_at(true, now);
        assert_eq!(hints.state.lock().unwrap().expiries.len(), 1);
        assert!(!hints.is_missing_at(key(1), 7, now + RETENTION + Duration::from_secs(50)));
        assert!(hints.is_missing_at(key(1), 7, now + RETENTION + Duration::from_secs(100)));
    }

    #[test]
    fn cancellation_and_failed_finish_disable_the_entire_hint_set() {
        let now = Instant::now();
        for cancel in [false, true] {
            let hints = Arc::new(ReceiptHints::new(7, true));
            let pending = hints.begin_write_at(vec![key(1)], now);
            if cancel {
                drop(pending);
            } else {
                pending.finish(false);
            }
            hints.complete_seed();
            assert!(!hints.is_missing_at(key(2), 7, now));
            assert!(!hints.remember_at(key(2), now));
        }
    }

    #[test]
    fn an_empty_cancelled_write_is_still_uncertain() {
        let hints = Arc::new(ReceiptHints::new(7, true));
        drop(hints.begin_write(Vec::new()));
        assert!(!hints.is_missing(key(1), 7));
    }

    #[test]
    fn full_capacity_disables_instead_of_evicting_unexpired_keys() {
        let now = Instant::now();
        let hints = ReceiptHints::with_limit(7, true, 2);
        assert!(hints.remember_at(key(1), now));
        assert!(hints.remember_at(key(2), now));
        assert!(!hints.remember_at(key(3), now));
        hints.complete_seed();
        assert!(!hints.is_missing_at(key(4), 7, now));
        let state = hints.state.lock().unwrap();
        assert_eq!(state.entries.len(), 2);
        assert!(state.entries.contains_key(&key(1)));
        assert!(state.entries.contains_key(&key(2)));
    }

    #[test]
    fn disabled_or_full_writes_return_an_inactive_guard_without_blocking_redis() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::with_limit(7, true, 1));
        assert!(hints.remember_at(key(1), now));
        let pending = hints.begin_write_at(vec![key(2)], now);
        assert!(!pending.active);
        pending.finish(true);
        let inactive = hints.begin_write_at(vec![key(3)], now);
        assert!(!inactive.active);
        inactive.finish(true);
        assert!(!hints.is_missing_at(key(4), 7, now));
    }

    #[test]
    fn success_of_another_pending_write_cannot_revive_an_invalidated_set() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::new(7, true));
        let first = hints.begin_write_at(vec![key(1)], now);
        let second = hints.begin_write_at(vec![key(2)], now);
        drop(first);
        second.finish_at(true, now);
        hints.complete_seed();
        assert!(!hints.is_missing_at(key(3), 7, now));
    }

    #[test]
    fn pending_counter_overflow_disables_negative_answers() {
        let now = Instant::now();
        let hints = Arc::new(ReceiptHints::new(7, true));
        assert!(hints.remember_at(key(1), now));
        hints
            .state
            .lock()
            .unwrap()
            .entries
            .get_mut(&key(1))
            .unwrap()
            .pending = usize::MAX;
        let pending = hints.begin_write_at(vec![key(1)], now);
        assert!(!pending.active);
        assert!(!hints.is_missing_at(key(2), 7, now));
    }

    #[test]
    fn mutex_poison_disables_negative_answers_and_cannot_be_reseeded() {
        let hints = Arc::new(ReceiptHints::new(7, true));
        let other = hints.clone();
        assert!(std::thread::spawn(move || {
            let _state = other.state.lock().unwrap();
            panic!("test poisons only this receipt hint set");
        })
        .join()
        .is_err());
        assert!(!hints.is_missing(key(1), 7));
        hints.complete_seed();
        assert!(!hints.remember(key(1)));
    }
}
