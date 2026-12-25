//! One event loop owns fresh, volume-free central scheduling tickets.
use super::*;
use crate::storage::CreationSummary;
use tokio::sync::OwnedMutexGuard;

pub(super) const INPUT_CAPACITY: usize = 2048;
const MAX_BATCH: usize = 256;
const MAX_CHECKS: usize = 64;
const MAX_CHECK_DURATION: Duration = Duration::from_millis(1);

#[derive(Default)]
struct Tickets {
    entries: BTreeMap<String, Ticket>,
    deadlines: BTreeSet<(tokio::time::Instant, String)>,
    reserved: BTreeSet<String>,
    after: Option<String>,
    remaining: usize,
}

impl Tickets {
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn len(&self) -> usize {
        self.entries.len()
    }
    fn get(&self, id: &str) -> Option<&Ticket> {
        self.entries.get(id)
    }
    fn queued_len(&self) -> usize {
        self.len() - self.reserved.len()
    }
    fn insert(&mut self, ticket: Ticket) {
        let id = ticket.spec.id.clone();
        self.deadlines.insert((ticket.deadline, id.clone()));
        self.entries.insert(id, ticket);
        self.remaining = self.remaining.saturating_add(1).min(self.len());
    }
    fn remove(&mut self, id: &str) -> Option<Ticket> {
        let ticket = self.entries.remove(id)?;
        self.deadlines.remove(&(ticket.deadline, id.to_owned()));
        self.reserved.remove(id);
        self.remaining = self.remaining.min(self.len());
        Some(ticket)
    }
    fn rescan(&mut self) {
        self.remaining = self.len();
    }
    // Cursor rotation is actor-owned and happens before acquiring State. A
    // steady stream of admissions cannot restart scans at the smallest ID.
    fn candidates(&mut self) -> Vec<String> {
        use std::ops::Bound::{Excluded, Unbounded};
        let limit = self.remaining.min(MAX_CHECKS).min(self.len());
        let mut ids = Vec::with_capacity(limit);
        let mut after = self.after.clone();
        while ids.len() < limit {
            let next = match after.as_deref() {
                Some(after) => self
                    .entries
                    .range::<str, _>((Excluded(after), Unbounded))
                    .next(),
                None => self.entries.first_key_value(),
            };
            if let Some((id, _)) = next {
                after = Some(id.clone());
                ids.push(id.clone());
            } else {
                after = None;
            }
        }
        ids
    }
    fn next_deadline(&self) -> Option<tokio::time::Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }
}

pub(super) struct Admission {
    pub(super) spec: EnvironmentSpec,
    pub(super) request_id: String,
    pub(super) queue_timeout: Duration,
    pub(super) deadline: adx_transport::deadline::Deadline,
    pub(super) stats: Arc<ScheduleStats>,
}

type AdmissionResult =
    std::result::Result<(Option<tokio::time::Instant>, Option<create_dispatch::Plan>), Box<Status>>;

/// Protect inspection through first admission; never retain this in pending.
pub(super) struct Pending {
    ticket: Ticket,
    inspection: OwnedMutexGuard<()>,
}

struct Ticket {
    wait: Option<ScaleWait>,
    spec: EnvironmentSpec,
    creation: CreationSummary,
    deadline: tokio::time::Instant,
    stats: Arc<ScheduleStats>,
    reply: oneshot::Sender<AdmissionResult>,
}

impl Ticket {
    fn respond(self, result: AdmissionResult) {
        let _ = self.reply.send(result);
    }

    fn admissible(&self) -> bool {
        !self.reply.is_closed()
            && tokio::time::Instant::now() < self.deadline
            && !self.wait.as_ref().is_some_and(|w| {
                w.context
                    .cancelled
                    .load(std::sync::atomic::Ordering::Acquire)
            })
    }
}

/// Close the reply receiver before waking the actor when the RPC is cancelled.
struct CancellationWake<'a> {
    changed: &'a Notify,
    armed: bool,
}

impl Drop for CancellationWake<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.changed.notify_waiters();
        }
    }
}

impl Inner {
    pub(super) async fn batch_admit(
        &self,
        admission: Admission,
        inspection: OwnedMutexGuard<()>,
    ) -> std::result::Result<(Option<tokio::time::Instant>, Option<create_dispatch::Plan>), Status>
    {
        // Fix the budget before input backpressure and prepare outside State.
        let deadline = tokio::time::Instant::now()
            .checked_add(admission.queue_timeout)
            .ok_or_else(|| Status::invalid_argument("central scheduling deadline overflow"))?
            .min(admission.deadline.instant());
        let creation = CreationSummary::new(&admission.request_id).map_err(status)?;
        let mut wake = CancellationWake {
            changed: &self.changed,
            armed: true,
        };
        // Reverse drop order closes result before wake notifies cancellation.
        let (reply, result) = oneshot::channel();
        let permit = tokio::time::timeout_at(deadline, self.central_admissions.reserve())
            .await
            .map_err(|_| Status::deadline_exceeded("central scheduling input deadline exceeded"))?
            .map_err(|_| Status::unavailable("central scheduling admission queue closed"))?;
        permit.send(Pending {
            ticket: Ticket {
                wait: ScaleWait::new(&admission, deadline),
                spec: admission.spec,
                creation,
                deadline,
                stats: admission.stats,
                reply,
            },
            inspection,
        });
        let response = result
            .await
            .map_err(|_| Status::unavailable("central scheduling admission interrupted"))?;
        wake.armed = false;
        response.map_err(|error| *error)
    }
}

fn admit(state: &mut State, ticket: &Ticket) -> Result<bool> {
    let spec = &ticket.spec;
    if state.scheduler.shards.len() != 1
        || spec.snapshot_id.is_some()
        || crate::storage::has_volumes(spec)
        || state.claims_in_flight.contains_key(&spec.id)
    {
        return Ok(false);
    }
    // The caller inspected an authoritative miss while holding publication.
    // Remove only the stale completed directory under that same guard. Once
    // admission releases it, a later commit must never be removed by this hint.
    if state
        .lifecycle
        .environments
        .get(&spec.id)
        .is_some_and(|stored| stored.result.is_some())
    {
        state.scheduler.retire_claim(&spec.id)?;
        state.scheduler.forget_deleted(&spec.id)?;
        state.lifecycle.environments.remove(&spec.id);
        state.specs.remove(&spec.id);
        state.lifecycle.requests.remove(&spec.id);
    }
    if state.specs.contains_key(&spec.id) || state.lifecycle.environments.contains_key(&spec.id) {
        return Ok(false);
    }
    state.scheduler.submit(spec.clone())?;
    state.queue_seq = state.queue_seq.saturating_add(1);
    state.lifecycle.requests.upsert(&spec.id, |ids| {
        ids.insert(ticket.creation.request_id.clone());
    });
    state
        .scheduling_deadlines
        .insert(spec.id.clone(), ticket.deadline);
    state.specs.insert(spec.id.clone(), spec.clone());
    ticket.stats.submitted();
    Ok(true)
}

fn fresh_reservation(ticket: &Ticket, assignment: adx_core::Assignment) -> StoredEnvironment {
    StoredEnvironment {
        creation_generation: assignment.generation,
        creation: Some(ticket.creation.clone()),
        last_interruption: None,
        volume_execution: None,
        resume: None,
        failed_since_unix_seconds: None,
        recovery: None,
        invalidated: false,
        spec: ticket.spec.clone(),
        assignment,
        detached_storage: None,
        memory: None,
        result: None,
    }
}

enum Resolution {
    Reply(Box<AdmissionResult>),
    Expired(Result<Arc<crate::SchedulingFailureView>>),
    Closed,
}

impl Resolution {
    fn respond(self, ticket: Ticket) {
        match self {
            Self::Reply(result) => ticket.respond(*result),
            Self::Expired(view) => {
                let failure = view.and_then(|view| view.diagnose(&ticket.spec));
                ticket.respond(Err(Box::new(match failure {
                    Ok(failure) => adx_protocol::scheduling_deadline(failure),
                    Err(error) => status(error),
                })));
            }
            Self::Closed => {}
        }
    }
}

fn resolve(
    owner: &Inner,
    state: &mut State,
    ticket: &Ticket,
    diagnostic: &mut Option<Result<Arc<crate::SchedulingFailureView>>>,
) -> Option<Resolution> {
    let id = &ticket.spec.id;
    if let Some(stored) = state.lifecycle.environments.get(id) {
        if stored.spec != ticket.spec {
            return Some(Resolution::Reply(Box::new(Err(Box::new(
                Status::already_exists("environment ID has a different specification"),
            )))));
        }
        let plan = create_dispatch::prepare(owner, state, id);
        if plan.is_some() {
            ticket.stats.assigned();
            state.scheduling_deadlines.remove(id);
        }
        return Some(Resolution::Reply(Box::new(Ok((
            Some(ticket.deadline),
            plan,
        )))));
    }
    if state.scheduling_deadlines.get(id) != Some(&ticket.deadline)
        || state.specs.get(id) != Some(&ticket.spec)
        || state.claims_in_flight.contains_key(id)
        || state.scheduler.recovery_requests.contains(id)
        || state.scheduler.volume_placement.contains_key(id)
    {
        return Some(Resolution::Reply(Box::new(Ok((
            Some(ticket.deadline),
            None,
        )))));
    }
    if ticket.admissible() {
        return None;
    }
    if !state.scheduler.cancel_pending(id) {
        return Some(Resolution::Reply(Box::new(Ok((
            Some(ticket.deadline),
            None,
        )))));
    }
    // All ordinary tickets have no volume placement. Pin one metadata/ledger
    // handle view per bounded lock turn; expensive constraints and resource
    // observations run after unlock. Closed callers need no diagnostic.
    // Cancellation changes no placement metadata or Worker resources.
    let failure = (!ticket.reply.is_closed()).then(|| {
        diagnostic
            .get_or_insert_with(|| state.scheduler.scheduling_failure_view(id).map(Arc::new))
            .clone()
    });
    state.specs.remove(id);
    state.lifecycle.requests.remove(id);
    state.scheduling_deadlines.remove(id);
    // Only this atomic unassigned cancellation permits never/not_started.
    // JSON/status construction and reply wakeups happen after State unlock.
    Some(match failure {
        Some(failure) => Resolution::Expired(failure),
        None => Resolution::Closed,
    })
}

fn collect_ready(
    owner: &Inner,
    state: &mut State,
    pending: &mut Tickets,
    candidates: &[String],
    completed: &mut Vec<(Ticket, Resolution)>,
) -> usize {
    let started = std::time::Instant::now();
    let mut visited = 0;
    let mut diagnostic = None;
    for id in candidates {
        if visited > 0 && started.elapsed() >= MAX_CHECK_DURATION {
            break;
        }
        visited += 1;
        pending.after = Some(id.clone());
        pending.remaining = pending.remaining.saturating_sub(1);
        let Some(ticket) = pending.get(id) else {
            continue;
        };
        if let Some(result) = resolve(owner, state, ticket, &mut diagnostic) {
            if let Some(ticket) = pending.remove(id) {
                completed.push((ticket, result));
            }
        }
    }
    visited
}

fn fallback(pending: Tickets) {
    for (_, ticket) in pending.entries {
        ticket.stats.batch_fallbacks.fetch_add(1, Ordering::Relaxed);
        let deadline = ticket.deadline;
        ticket.respond(Ok((Some(deadline), None)));
    }
}

fn exclusively_owned(state: &State, pending: &Tickets) -> bool {
    let [shard] = state.scheduler.shards.as_slice() else {
        return false;
    };
    if state.needs_recovery {
        return false;
    }
    let queued = shard.pending();
    let expected = pending.queued_len();
    if queued == expected {
        return true;
    }
    // A maintenance round may have selected an actor ticket and released
    // State for publication. The actual queue is then smaller than the
    // actor's outstanding set. Check the remaining IDs under the same lock
    // only on this mismatch. Never take over foreign work, renew a deadline
    // or issue a second reservation for the selected ticket.
    let owned = queued < expected
        && shard.pending_requests().all(|entry| {
            let id = &entry.spec.id;
            !entry.recovery && !pending.reserved.contains(id) && pending.get(id).is_some()
        });
    adx_observability::debug!(
        event = "central_batch_ownership",
        queued,
        expected,
        owned,
        "Rechecked central queue ownership"
    );
    owned
}

pub(super) async fn run(owner: std::sync::Weak<Inner>, mut input: mpsc::Receiver<Pending>) {
    let mut pending = Tickets::default();
    let mut batch = Vec::with_capacity(MAX_BATCH);
    loop {
        if pending.is_empty() && batch.is_empty() {
            let Some(first) = input.recv().await else {
                break;
            };
            batch.push(first);
        }
        let Some(owner) = owner.upgrade() else { break };
        // Enable before locking and retain through unlock and sleep so capacity
        // publication between the round and select cannot be lost.
        let changed = owner.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        // Keep this notification alive across bounded continuation turns. A
        // cancellation of an already-scanned ticket must trigger another
        // sweep, even when it arrives while another chunk is being drained.
        loop {
            while batch.len() < MAX_BATCH {
                let Ok(item) = input.try_recv() else { break };
                batch.push(item);
            }
            let candidates = pending.candidates();
            let mut completed = Vec::with_capacity(MAX_CHECKS);
            let mut deferred_fallback = None;
            let expansion = owner.expansion.as_ref().map(Expansion::current);
            let mut state = owner.state.lock().await;
            // Global authority repair has its own fenced maintenance path; never
            // run its Redis I/O from the ordinary admission critical section.
            let ready = state.healthy();
            if ready.is_ok() {
                if let Some(signal) = expansion {
                    pending.refresh(&mut state, &candidates, signal);
                }
                collect_ready(
                    &owner,
                    &mut state,
                    &mut pending,
                    &candidates,
                    &mut completed,
                );
            } else {
                deferred_fallback = Some(std::mem::take(&mut pending));
            }
            for Pending { ticket, inspection } in batch.drain(..) {
                if !ticket.admissible() {
                    drop(inspection);
                    ticket.respond(Err(Box::new(Status::deadline_exceeded(
                        "central scheduling input deadline exceeded",
                    ))));
                    continue;
                }
                let admitted = match &ready {
                    Ok(()) => admit(&mut state, &ticket),
                    Err(error) => Err(error.clone()),
                };
                // Never carry publication ownership into a capacity wait.
                drop(inspection);
                match admitted {
                    Ok(true) => {
                        pending.insert(ticket);
                    }
                    Ok(false) => ticket.respond(Ok((None, None))),
                    Err(error) => ticket.respond(Err(Box::new(status(error)))),
                }
            }
            let mut run_again = pending.remaining > 0;
            let mut notify = false;
            if !pending.is_empty() {
                if !exclusively_owned(&state, &pending) {
                    deferred_fallback = Some(std::mem::take(&mut pending));
                } else if let Some(shard) = state.scheduler.take_ready_shard() {
                    let mut attempted = BTreeSet::new();
                    let State {
                        scheduler,
                        specs,
                        scheduling_deadlines,
                        claims_in_flight,
                        ..
                    } = &mut *state;
                    let attempted = std::cell::RefCell::new(&mut attempted);
                    let round = scheduler.schedule_batched_round(shard, &|id| {
                        pending.get(id).is_some_and(|ticket| {
                            if attempted.borrow_mut().insert(id.to_owned()) {
                                ticket.stats.attempt();
                                ticket.stats.round();
                            }
                            ticket.admissible()
                                && specs.get(id) == Some(&ticket.spec)
                                && scheduling_deadlines.get(id) == Some(&ticket.deadline)
                                && !claims_in_flight.contains_key(id)
                        })
                    });
                    match round {
                        Ok(round) => {
                            notify = !round.assignments.is_empty();
                            for assignment in round.assignments {
                                pending.reserved.insert(assignment.environment_id.clone());
                                if let Some(ticket) = pending.get(&assignment.environment_id) {
                                    state.remember_environment(fresh_reservation(
                                        ticket, assignment,
                                    ));
                                }
                            }
                            if notify {
                                pending.rescan();
                            }
                            run_again = pending.remaining > 0
                                || (!pending.is_empty() && !state.scheduler.ready.is_empty());
                            if round.error.is_some() {
                                deferred_fallback = Some(std::mem::take(&mut pending));
                            }
                        }
                        Err(_) => deferred_fallback = Some(std::mem::take(&mut pending)),
                    }
                }
            }
            drop(state);
            for (ticket, result) in completed {
                result.respond(ticket);
            }
            if let Some(pending) = deferred_fallback {
                fallback(pending);
            }
            if notify {
                owner.changed.notify_waiters();
            }
            if run_again {
                tokio::task::yield_now().await;
                continue;
            }
            break;
        }
        if !pending.is_empty() {
            if let Some(deadline) = pending.next_deadline() {
                let deadline = if owner.expansion.is_some() {
                    deadline.min(tokio::time::Instant::now() + POLL)
                } else {
                    deadline
                };
                tokio::select! {
                    item = input.recv() => {
                        if let Some(item) = item {
                            batch.push(item);
                        } else {
                            break;
                        }
                    }
                    () = &mut changed => (),
                    () = tokio::time::sleep_until(deadline) => (),
                }
                pending.rescan();
            }
        }
    }
}

#[cfg(test)]
#[path = "central_batch_tests.rs"]
mod tests;

#[path = "scale_wait.rs"]
mod scale_wait;
pub(super) use scale_wait::Expansion;
use scale_wait::*;
pub(super) use scale_wait::{wait_context, WAIT};
