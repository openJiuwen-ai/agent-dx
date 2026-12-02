//! Sampled acquisition notifications. A wake is not proof of permit assignment.

use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    task::{Context, Wake, Waker},
    time::Instant,
};

const MAX_POLLS: usize = 64;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static CLOCK: OnceLock<Instant> = OnceLock::new();

fn timestamp(at: Instant) -> u64 {
    let origin = *CLOCK.get_or_init(Instant::now);
    u64::try_from(at.saturating_duration_since(origin).as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Default)]
struct Observation {
    polls: Vec<PollObservation>,
    poll_count: u64,
}

struct PollObservation {
    started: Instant,
    returned: Option<Instant>,
    pending: bool,
    first_wake: Option<Instant>,
    last_wake: Option<Instant>,
    wake_calls: u64,
}

struct ObservedWake {
    parent: Waker,
    observation: Arc<Mutex<Observation>>,
    index: usize,
}

impl Wake for ObservedWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let now = Instant::now();
        {
            let mut observation = self
                .observation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let poll = &mut observation.polls[self.index];
            poll.first_wake.get_or_insert(now);
            poll.last_wake = Some(now);
            poll.wake_calls += 1;
        }
        // Forward every notification, including stale/repeated notifications.
        // Never log or invoke the executor while holding the diagnostic mutex.
        self.parent.wake_by_ref();
    }
}

pub(super) struct Timing {
    id: u64,
    requested: Instant,
    acquired: Instant,
    observation: Arc<Mutex<Observation>>,
}

#[derive(Debug, serde::Serialize)]
struct PollSnapshot {
    poll_started_ns: u64,
    poll_returned_ns: u64,
    pending: bool,
    wake_calls: u64,
    first_wake_ns: Option<u64>,
    last_wake_ns: Option<u64>,
    next_poll_ns: Option<u64>,
}

#[derive(Default)]
struct Snapshot {
    polls: Vec<PollSnapshot>,
    poll_count: u64,
    pending_polls: u64,
    wake_calls: u64,
    pending_to_wake_us: f64,
    wake_to_poll_us: f64,
    pending_without_wake_us: f64,
    pending_without_wake_count: u64,
    wake_during_poll_count: u64,
}

/// Only sampled acquisitions allocate or wrap a waker. The future, lock queue,
/// cancellation and read/write policy are left unchanged.
pub(super) async fn acquire<F: Future>(future: F, sample: bool) -> (F::Output, Option<Timing>) {
    if !sample {
        return (future.await, None);
    }
    let requested = Instant::now();
    // Establish the shared process-relative clock before taking any timestamps.
    CLOCK.get_or_init(|| requested);
    let observation = Arc::new(Mutex::new(Observation::default()));
    let mut future = std::pin::pin!(future);
    let mut acquired = None;
    let value = std::future::poll_fn(|cx| {
        let started = Instant::now();
        let index = {
            let mut observation = observation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            observation.poll_count += 1;
            if observation.polls.len() < MAX_POLLS {
                let index = observation.polls.len();
                observation.polls.push(PollObservation {
                    started,
                    returned: None,
                    pending: false,
                    first_wake: None,
                    last_wake: None,
                    wake_calls: 0,
                });
                Some(index)
            } else {
                None
            }
        };
        let Some(index) = index else {
            let result = future.as_mut().poll(cx);
            if result.is_ready() {
                acquired = Some(Instant::now());
            }
            return result;
        };
        let waker = Waker::from(Arc::new(ObservedWake {
            parent: cx.waker().clone(),
            observation: observation.clone(),
            index,
        }));
        let result = future.as_mut().poll(&mut Context::from_waker(&waker));
        let returned = Instant::now();
        if result.is_ready() {
            acquired = Some(returned);
        }
        {
            let mut observation = observation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let poll = &mut observation.polls[index];
            poll.returned = Some(returned);
            poll.pending = result.is_pending();
        }
        result
    })
    .await;
    (
        value,
        Some(Timing {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            requested,
            acquired: acquired.unwrap_or_else(Instant::now),
            observation,
        }),
    )
}

impl Timing {
    fn snapshot(&self) -> Snapshot {
        let observation = self
            .observation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut snapshot = Snapshot {
            poll_count: observation.poll_count,
            ..Snapshot::default()
        };
        for (index, poll) in observation.polls.iter().enumerate() {
            let returned = poll.returned.unwrap_or(poll.started);
            let next = observation.polls.get(index + 1).map(|poll| poll.started);
            snapshot.wake_calls += poll.wake_calls;
            if poll.pending {
                snapshot.pending_polls += 1;
                if let Some(next) = next {
                    // A notification during poll cannot be separated into an
                    // executor delay until that poll actually returns Pending.
                    if let Some(wake) = poll.first_wake.filter(|wake| *wake <= next) {
                        if wake < returned {
                            snapshot.wake_during_poll_count += 1;
                        }
                        let effective_wake = wake.max(returned);
                        snapshot.pending_to_wake_us +=
                            effective_wake.duration_since(returned).as_secs_f64() * 1e6;
                        snapshot.wake_to_poll_us +=
                            next.duration_since(effective_wake).as_secs_f64() * 1e6;
                    } else {
                        snapshot.pending_without_wake_count += 1;
                        snapshot.pending_without_wake_us +=
                            next.duration_since(returned).as_secs_f64() * 1e6;
                    }
                }
            }
            snapshot.polls.push(PollSnapshot {
                poll_started_ns: timestamp(poll.started),
                poll_returned_ns: timestamp(returned),
                pending: poll.pending,
                wake_calls: poll.wake_calls,
                first_wake_ns: poll.first_wake.map(timestamp),
                last_wake_ns: poll.last_wake.map(timestamp),
                next_poll_ns: next.map(timestamp),
            });
        }
        snapshot
    }

    pub(super) fn report(
        self,
        path: &'static str,
        lock_mode: &'static str,
        critical_finished: Instant,
        release_started: Instant,
        release_finished: Instant,
    ) {
        let snapshot = self.snapshot();
        let timeline = match serde_json::to_string(&snapshot.polls) {
            Ok(timeline) => timeline,
            Err(error) => {
                adx_observability::warn!(%error, "directory lock timeline serialization failed");
                String::new()
            }
        };
        adx_observability::info!(
            target: "adx_environment_directory_lock",
            event = "apiserver_environment_directory_lock_handoff",
            acquisition_id = self.id,
            path, lock_mode,
            requested_ns = timestamp(self.requested),
            acquired_ns = timestamp(self.acquired),
            critical_finished_ns = timestamp(critical_finished),
            release_started_ns = timestamp(release_started),
            release_finished_ns = timestamp(release_finished),
            release_us = release_finished.duration_since(release_started).as_secs_f64() * 1e6,
            lock_wait_us = self.acquired.duration_since(self.requested).as_secs_f64() * 1e6,
            lock_hold_us = critical_finished.duration_since(self.acquired).as_secs_f64() * 1e6,
            pending_to_wake_us = snapshot.pending_to_wake_us,
            wake_to_poll_us = snapshot.wake_to_poll_us,
            pending_without_wake_us = snapshot.pending_without_wake_us,
            pending_without_wake_count = snapshot.pending_without_wake_count,
            wake_during_poll_count = snapshot.wake_during_poll_count,
            poll_count = snapshot.poll_count,
            pending_polls = snapshot.pending_polls,
            wake_calls = snapshot.wake_calls,
            timeline_truncated = snapshot.poll_count > MAX_POLLS as u64,
            poll_timeline = %timeline,
            "API Server environment directory lock handoff sample"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};
    use tokio::sync::{Notify, RwLock};

    #[tokio::test]
    async fn uncontended_acquisition_has_no_pending_or_wake() {
        let lock = RwLock::new(1);
        let (guard, timing) = acquire(lock.read(), true).await;
        let timing = timing.unwrap();
        let snapshot = timing.snapshot();
        assert_eq!(snapshot.pending_polls, 0);
        assert_eq!(snapshot.wake_calls, 0);
        drop(guard);
    }

    #[tokio::test]
    async fn separates_notification_from_delayed_resume() {
        let lock = Arc::new(RwLock::new(1));
        let guard = lock.write().await;
        let polled = Arc::new(Notify::new());
        let pending = polled.clone();
        let reader = lock.clone();
        let task = tokio::spawn(async move {
            let future = reader.read();
            tokio::pin!(future);
            let (guard, timing) = acquire(
                std::future::poll_fn(|cx| {
                    let result = future.as_mut().poll(cx);
                    if result.is_pending() {
                        pending.notify_one();
                    }
                    result
                }),
                true,
            )
            .await;
            drop(guard);
            timing.unwrap().snapshot()
        });
        polled.notified().await;
        drop(guard);
        // Deliberately block this single-threaded test executor after the wake.
        // Only this fixture blocks; production instrumentation never sleeps.
        std::thread::sleep(Duration::from_millis(15));
        let snapshot = task.await.unwrap();
        assert!(snapshot.pending_polls > 0);
        assert!(snapshot.wake_calls > 0);
        assert!(snapshot.wake_to_poll_us >= 10_000.0);
        assert!(snapshot.pending_to_wake_us < snapshot.wake_to_poll_us);
    }

    #[tokio::test]
    async fn disabled_probe_preserves_acquisition_without_sample() {
        let lock = RwLock::new(1);
        let (guard, timing) = acquire(lock.write(), false).await;
        assert!(timing.is_none());
        assert_eq!(*guard, 1);
    }

    #[tokio::test]
    async fn cancellation_does_not_retain_a_reader_in_the_lock_queue() {
        let lock = RwLock::new(1);
        let guard = lock.write().await;
        let mut waiting = Box::pin(acquire(lock.read(), true));
        std::future::poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(waiting);
        drop(guard);
        assert!(lock.try_write().is_ok());
    }

    #[tokio::test]
    async fn bounded_timeline_keeps_forwarding_self_notifications() {
        let mut polls = 0;
        let (_, timing) = acquire(
            std::future::poll_fn(|cx| {
                polls += 1;
                if polls <= MAX_POLLS + 2 {
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(())
                }
            }),
            true,
        )
        .await;
        let snapshot = timing.unwrap().snapshot();
        assert_eq!(snapshot.polls.len(), MAX_POLLS);
        assert_eq!(snapshot.poll_count, (MAX_POLLS + 3) as u64);
        assert!(snapshot.wake_during_poll_count > 0);
    }
}
