//! One engine/Home pool. Serialize final admission and completion under the same pool lock.
use std::collections::{VecDeque, hash_map::RandomState};
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(30);
const GAP: Duration = Duration::from_secs(1);
const MAX_BACKOFF: u64 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scope {
    Link,
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Success,
    Failure,
    Unsupported,
    /// No HIXL evidence, including quota refusal or cancellation.
    Cancelled,
}

/// A single actual attempt, not one token per waiter. Arc identity prevents ABA even
/// across pool replacement; only transitions and probe starts allocate new identities.
#[derive(Debug)]
pub(super) struct Token {
    scope: Scope,
    epoch: Arc<()>,
    probe: bool,
}

impl Token {
    pub(super) fn scope(&self) -> Scope {
        self.scope
    }
}

#[derive(Default)]
pub(super) struct Health {
    session: String,
    circuits: [Circuit; 3],
}

impl Health {
    /// Only the authoritative session transition may activate a generation, never a reply.
    pub(super) fn activate(&mut self, session: &str) {
        if self.session != session {
            session.clone_into(&mut self.session);
            self.circuits = Default::default();
        }
    }

    /// Directly constructed clients can bind an empty pool on first use.
    /// Ordinary reads, opens and warmups cannot replace an existing binding.
    pub(super) fn bind_if_empty(&mut self, session: &str) -> bool {
        if self.session.is_empty() && !session.is_empty() {
            self.activate(session);
        }
        !session.is_empty() && self.current(session)
    }

    pub(super) fn current(&self, session: &str) -> bool {
        self.session == session
    }

    pub(super) fn retry_at(&self, session: &str, scope: Scope) -> Option<Instant> {
        if !self.current(session) {
            return None;
        }
        self.circuits[scope as usize]
            .retry_at
            .max(self.circuits[Scope::Link as usize].retry_at)
    }

    pub(super) fn paused(&self, scope: Scope) -> bool {
        self.circuits[scope as usize].retry_at.is_some()
    }

    /// Demand schedules recovery. A paused Home that gets no more requests
    /// can stay paused forever, but must not permanently consume a pool slot.
    /// Eviction is not recovery: never reopen the circuit on a timer.
    pub(super) fn pins_pool(&self, now: Instant) -> bool {
        self.circuits.iter().any(|c| {
            c.probing
                || c.retry_at
                    .is_some_and(|at| now.saturating_duration_since(at) < super::HOME_POOL_IDLE)
        })
    }

    #[cfg(test)]
    pub(super) fn blocked(&self) -> bool {
        self.circuits.iter().any(|c| c.retry_at.is_some())
    }

    pub(super) fn admit(&self, session: &str, scope: Scope) -> Option<Token> {
        let circuit = &self.circuits[scope as usize];
        if session.is_empty()
            || session != self.session
            || self.circuits[Scope::Link as usize].retry_at.is_some()
            || circuit.retry_at.is_some()
        {
            return None;
        }
        Some(Token {
            scope,
            epoch: circuit.epoch.clone(),
            probe: false,
        })
    }

    /// Only verified data probes can reopen a route. While Link is down, serialize
    /// both directions through its gate, but never share their success streaks.
    pub(super) fn probe(&mut self, session: &str, scope: Scope, now: Instant) -> Option<Token> {
        let link = &self.circuits[Scope::Link as usize];
        if scope == Scope::Link || session != self.session {
            return None;
        }
        if link.retry_at.is_some() && !link.ready(now) {
            return None;
        }
        if !self.circuits[scope as usize].ready(now) {
            return None;
        }
        if link.retry_at.is_some() {
            self.circuits[Scope::Link as usize].probing = true;
        }
        let circuit = &mut self.circuits[scope as usize];
        circuit.probing = true;
        circuit.epoch = Arc::new(());
        Some(Token {
            scope,
            epoch: circuit.epoch.clone(),
            probe: true,
        })
    }

    /// Always finish a probe, including on timeout or cancellation. Ordinary ignored
    /// operations may simply drop their token. No I/O or scheduling under this lock.
    pub(super) fn finish(&mut self, token: Token, outcome: Outcome, now: Instant) {
        let circuit = &mut self.circuits[token.scope as usize];
        if !Arc::ptr_eq(&token.epoch, &circuit.epoch) || token.probe != circuit.probing {
            return;
        }
        if token.probe {
            circuit.finish_probe(outcome, now);
            let recovered = circuit.retry_at.is_none();
            let link = &mut self.circuits[Scope::Link as usize];
            if link.probing {
                link.probing = false;
                if recovered {
                    link.recover(now);
                } else {
                    link.retry_at = Some(now + GAP);
                }
            }
            return;
        }
        if outcome == Outcome::Cancelled {
            return;
        }
        if outcome != Outcome::Unsupported
            && !circuit.samples.record(now, outcome == Outcome::Failure)
        {
            return;
        }
        circuit.trip(now);
        if token.scope == Scope::Link {
            let deadline = circuit.retry_at;
            for direction in [Scope::Read, Scope::Write] {
                let data = &mut self.circuits[direction as usize];
                if data.retry_at.is_none() {
                    data.reset_if_stable(now);
                }
                data.pause(data.retry_at.max(deadline));
            }
        }
    }
}

#[derive(Default)]
struct Circuit {
    epoch: Arc<()>,
    samples: Samples,
    retry_at: Option<Instant>,
    probing: bool,
    verified_once: bool,
    backoff_secs: u64,
    recovered_at: Option<Instant>,
}

impl Circuit {
    fn ready(&self, now: Instant) -> bool {
        !self.probing && self.retry_at.is_some_and(|at| now >= at)
    }

    fn pause(&mut self, deadline: Option<Instant>) {
        self.epoch = Arc::new(());
        self.probing = false;
        self.verified_once = false;
        self.retry_at = deadline;
    }

    fn reset_if_stable(&mut self, now: Instant) {
        if self
            .recovered_at
            .is_some_and(|at| now.duration_since(at) >= WINDOW)
        {
            self.backoff_secs = 0;
        }
        self.recovered_at = None;
        self.backoff_secs = self.backoff_secs.max(5);
    }

    fn trip(&mut self, now: Instant) {
        self.reset_if_stable(now);
        let jitter = 900 + RandomState::new().hash_one(now) % 201;
        let millis = (self.backoff_secs * jitter).min(MAX_BACKOFF * 1000);
        self.pause(Some(now + Duration::from_millis(millis)));
    }

    fn finish_probe(&mut self, outcome: Outcome, now: Instant) {
        self.probing = false;
        match outcome {
            Outcome::Success if self.verified_once => self.recover(now),
            Outcome::Success | Outcome::Cancelled => {
                self.verified_once |= outcome == Outcome::Success;
                self.retry_at = Some(now + GAP);
            }
            Outcome::Failure | Outcome::Unsupported => {
                self.backoff_secs = (self.backoff_secs * 2).min(MAX_BACKOFF);
                self.trip(now);
            }
        }
    }

    fn recover(&mut self, now: Instant) {
        self.pause(None);
        self.samples = Samples::default();
        self.recovered_at = Some(now);
    }
}

#[derive(Default)]
struct Samples {
    buckets: VecDeque<Bucket>,
    total: u64,
    failed: u64,
    streak: VecDeque<Instant>,
}

struct Bucket {
    start: Instant,
    total: u64,
    failed: u64,
}

impl Samples {
    /// At most 30 one-second buckets, expired at their leading edge. Track the
    /// consecutive threshold separately with exact timestamps (at most three).
    fn record(&mut self, now: Instant, failed: bool) -> bool {
        while let Some(bucket) = self.buckets.front() {
            if now.duration_since(bucket.start) < WINDOW {
                break;
            }
            self.total -= bucket.total;
            self.failed -= bucket.failed;
            self.buckets.pop_front();
        }
        if let Some(bucket) = self
            .buckets
            .back_mut()
            .filter(|b| now.duration_since(b.start) < GAP)
        {
            bucket.total += 1;
            bucket.failed += u64::from(failed);
        } else {
            self.buckets.push_back(Bucket {
                start: now,
                total: 1,
                failed: u64::from(failed),
            });
        }
        self.total += 1;
        if failed {
            self.failed += 1;
            self.streak.retain(|at| now.duration_since(*at) < WINDOW);
            self.streak.push_back(now);
        } else {
            self.streak.clear();
        }
        self.streak.len() >= 3 || (self.total >= 10 && self.failed * 2 >= self.total)
    }
}

#[cfg(test)]
mod tests {
    use super::{GAP, Health, Outcome, Scope, WINDOW};
    use Outcome::{Cancelled, Failure, Success, Unsupported};
    use Scope::{Link, Read, Write};
    use std::time::{Duration, Instant};

    fn setup() -> (Health, Instant) {
        let mut health = Health::default();
        health.activate("a");
        (health, Instant::now())
    }

    fn record(h: &mut Health, scope: Scope, outcome: Outcome, now: Instant) {
        let token = h.admit("a", scope).unwrap();
        h.finish(token, outcome, now);
    }

    #[test]
    fn intermittent_failures_need_ten_recent_samples() {
        let (mut h, now) = setup();
        for i in 0..10 {
            assert!(!h.blocked());
            record(
                &mut h,
                Read,
                if i % 2 == 0 { Failure } else { Success },
                now,
            );
            record(&mut h, Write, Cancelled, now);
        }
        assert!(h.admit("a", Read).is_none());
        assert!(h.admit("a", Write).is_some());
        assert!(h.admit("a", Link).is_some());
    }

    #[test]
    fn streak_expires_and_only_real_success_resets_it() {
        let (mut h, now) = setup();
        for outcome in [Failure, Failure, Success, Failure, Failure] {
            record(&mut h, Read, outcome, now);
        }
        let now = now + WINDOW;
        for _ in 0..3 {
            record(&mut h, Read, Cancelled, now);
            record(&mut h, Read, Failure, now);
            record(&mut h, Link, Success, now);
        }
        assert!(h.blocked());
    }

    #[test]
    fn link_requires_independent_data_validation() {
        let (mut h, now) = setup();
        record(&mut h, Link, Unsupported, now);
        let now = now + Duration::from_secs(6);
        for scope in [Link, Read, Write] {
            assert!(h.admit("a", scope).is_none());
        }
        assert!(h.probe("a", Link, now).is_none());
        let first = h.probe("a", Read, now).unwrap();
        assert!(h.probe("a", Write, now).is_none());
        h.finish(first, Success, now);
        assert!(h.admit("a", Read).is_none());
        assert!(h.probe("a", Read, now).is_none());
        let second = h.probe("a", Read, now + GAP).unwrap();
        h.finish(second, Success, now + GAP);
        assert!(h.admit("a", Read).is_some());
        assert!(h.admit("a", Link).is_some());
        assert!(h.admit("a", Write).is_none());
        assert!(h.probe("a", Write, now + GAP).is_some());
    }

    #[test]
    fn stale_results_cannot_cross_rounds_or_home_generations() {
        let (mut h, now) = setup();
        let burst: Vec<_> = (0..100).map(|_| h.admit("a", Write).unwrap()).collect();
        let late = h.admit("a", Write).unwrap();
        for token in burst {
            h.finish(token, Failure, now);
        }
        let now = now + Duration::from_secs(6);
        let cancelled = h.probe("a", Write, now).unwrap();
        assert!(h.probe("a", Write, now + GAP).is_none());
        h.finish(cancelled, Cancelled, now);
        assert!(h.probe("a", Write, now).is_none());
        let stale = h.probe("a", Write, now + GAP).unwrap();
        h.activate("a");
        assert!(h.blocked());
        h.activate("b");
        assert!(h.admit("a", Read).is_none());
        h.activate("a");
        h.finish(stale, Failure, now + GAP);
        h.finish(late, Unsupported, now + GAP);
        assert!(!h.blocked());
    }

    #[test]
    fn old_probe_cannot_release_a_newer_probe() {
        let (mut h, now) = setup();
        record(&mut h, Read, Unsupported, now);
        let now = now + GAP * 6;
        let token = h.probe("a", Read, now).unwrap();
        // Model a delayed response racing with the timeout of the same attempt.
        let late = super::Token {
            epoch: token.epoch.clone(),
            ..token
        };
        h.finish(token, Cancelled, now);
        let current = h.probe("a", Read, now + GAP).unwrap();
        h.finish(late, Success, now + GAP);
        h.finish(current, Failure, now + GAP);
        assert!(h.probe("a", Read, now + GAP * 3).is_none());
        assert!(h.probe("a", Read, now + GAP * 12).is_some());
    }

    #[test]
    fn only_failed_probes_escalate_and_stable_recovery_resets_backoff() {
        let (mut h, mut now) = setup();
        record(&mut h, Write, Unsupported, now);
        for seconds in [5, 10, 20, 40, 60, 60] {
            let low = Duration::from_millis(seconds * 900 - 1);
            let high = Duration::from_millis((seconds * 1100).min(60000));
            assert!(h.probe("a", Write, now + low).is_none());
            now += high;
            let token = h.probe("a", Write, now).unwrap();
            h.finish(token, Failure, now);
        }
        for wait in [GAP, WINDOW] {
            now += Duration::from_secs(60);
            for _ in 0..2 {
                let token = h.probe("a", Write, now).unwrap();
                h.finish(token, Success, now);
                now += GAP;
            }
            assert!(!h.blocked());
            now += wait;
            record(&mut h, Write, Unsupported, now);
            assert_eq!(h.probe("a", Write, now + GAP * 6).is_some(), wait == WINDOW);
        }
    }
}
