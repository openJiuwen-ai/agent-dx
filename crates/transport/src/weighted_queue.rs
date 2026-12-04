//! Atomic work, encoded-byte and object budgets for asynchronous transport queues.
//!
//! A delivery keeps its entire reservation after dequeue. Consumers must retain
//! it (or the permit returned by `into_parts`) until application or disposal is
//! complete. Admission never holds a partial reservation while awaiting space.

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, Weak,
    },
};
use tokio::sync::{mpsc, Notify};

/// Queue budgets. A frame above an ordinary budget can pass alone, up to the
/// encoded-byte hard cap. `frames` must be nonzero to admit any delivery.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub updates: usize,
    pub bytes: usize,
    pub frames: usize,
    pub max_frame_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Weight {
    pub updates: usize,
    pub bytes: usize,
}

/// Current reservations include work already received by the consumer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub updates: usize,
    pub bytes: usize,
    pub frames: usize,
    /// Cumulative admissions above the ordinary work or byte budget.
    pub oversized_frames: u64,
}

#[derive(Debug)]
pub enum SendError<T> {
    Closed(T),
    TooLarge(T),
}

#[derive(Default)]
struct State {
    usage: Usage,
    exclusive: bool,
    closed: bool,
}

struct Budget {
    limits: Limits,
    state: Mutex<State>,
    available: Notify,
}

impl Budget {
    fn state(&self) -> MutexGuard<'_, State> {
        // A reservation contains only counters. No user code runs under this
        // lock, so recovering its counters after poisoning is safe.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

struct Queue<T> {
    values: Mutex<VecDeque<Delivery<T>>>,
    budget: Arc<Budget>,
    ready: Notify,
    senders: AtomicUsize,
}

impl<T> Queue<T> {
    fn values(&self) -> MutexGuard<'_, VecDeque<Delivery<T>>> {
        self.values
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn discard(&self) {
        // The order matches enqueue: close admission before detaching values.
        let mut state = self.budget.state();
        state.closed = true;
        let values = std::mem::take(&mut *self.values());
        drop(state);
        // Permits take the budget lock when dropped; dispose outside both locks.
        drop(values);
        self.budget.available.notify_waiters();
        self.ready.notify_waiters();
    }
}

/// Weak view of a queue's reservations, suitable for metrics registries.
#[derive(Clone)]
pub struct Monitor {
    budget: Weak<Budget>,
}

impl Monitor {
    pub fn usage(&self) -> Option<Usage> {
        self.budget.upgrade().map(|budget| {
            let state = budget.state();
            state.usage
        })
    }
}

pub struct Sender<T> {
    queue: Arc<Queue<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.queue.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            queue: self.queue.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.queue.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.queue.ready.notify_waiters();
        }
    }
}

pub struct Receiver<T> {
    queue: Arc<Queue<T>>,
}

/// Capacity obtained before constructing or retaining an expensive value.
pub struct Reservation<T> {
    sender: Sender<T>,
    permit: Permit,
}

impl<T> Reservation<T> {
    /// Enqueue without waiting; returns the input if the receiver closed after
    /// reservation. Dropping an unused reservation releases all its capacity.
    pub fn send(self, value: T) -> Result<(), SendError<T>> {
        let state = self.sender.queue.budget.state();
        if state.closed {
            return Err(SendError::Closed(value));
        }
        self.sender.queue.values().push_back(Delivery {
            value,
            permit: self.permit,
        });
        drop(state);
        self.sender.queue.ready.notify_one();
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReserveError {
    Closed,
    TooLarge,
}

/// An admitted value whose budget survives dequeue.
pub struct Delivery<T> {
    value: T,
    permit: Permit,
}

impl<T> Delivery<T> {
    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, Permit) {
        (self.value, self.permit)
    }
}

/// Releases all three budgets together when application or disposal finishes.
pub struct Permit {
    budget: Arc<Budget>,
    weight: Weight,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.budget.state();
        state.usage.updates -= self.weight.updates;
        state.usage.bytes -= self.weight.bytes;
        state.usage.frames -= 1;
        if state.usage.frames == 0 {
            state.exclusive = false;
        }
        drop(state);
        self.budget.available.notify_waiters();
    }
}

pub fn channel<T>(limits: Limits) -> (Sender<T>, Receiver<T>) {
    let queue = Arc::new(Queue {
        values: Mutex::new(VecDeque::new()),
        budget: Arc::new(Budget {
            limits,
            state: Mutex::new(State::default()),
            available: Notify::new(),
        }),
        ready: Notify::new(),
        senders: AtomicUsize::new(1),
    });
    (
        Sender {
            queue: queue.clone(),
        },
        Receiver { queue },
    )
}

impl<T> Sender<T> {
    /// Wait for complete admission. Cancellation while waiting reserves nothing.
    /// Returns the input on closure or when its bytes exceed the hard cap (or
    /// the configured object budget is zero).
    pub async fn send(&self, value: T, weight: Weight) -> Result<(), SendError<T>> {
        self.send_inner(value, weight, false).await
    }

    /// Drain all earlier reservations before admission and block later work
    /// until this permit is released, even when the frame fits normal budgets.
    pub async fn send_exclusive(&self, value: T, weight: Weight) -> Result<(), SendError<T>> {
        self.send_inner(value, weight, true).await
    }

    async fn send_inner(
        &self,
        value: T,
        weight: Weight,
        exclusive: bool,
    ) -> Result<(), SendError<T>> {
        match self.reserve_inner(weight, exclusive).await {
            Ok(reservation) => reservation.send(value),
            Err(ReserveError::Closed) => Err(SendError::Closed(value)),
            Err(ReserveError::TooLarge) => Err(SendError::TooLarge(value)),
        }
    }

    /// Reserve all budgets atomically before retaining or constructing a value.
    /// Cancellation reserves nothing. Errors match `send` without an input.
    pub async fn reserve(&self, weight: Weight) -> Result<Reservation<T>, ReserveError> {
        self.reserve_inner(weight, false).await
    }

    pub async fn reserve_exclusive(&self, weight: Weight) -> Result<Reservation<T>, ReserveError> {
        self.reserve_inner(weight, true).await
    }

    async fn reserve_inner(
        &self,
        weight: Weight,
        exclusive: bool,
    ) -> Result<Reservation<T>, ReserveError> {
        let limits = self.queue.budget.limits;
        if weight.bytes > limits.max_frame_bytes || limits.frames == 0 {
            return Err(ReserveError::TooLarge);
        }
        let oversized = weight.updates > limits.updates || weight.bytes > limits.bytes;
        let exclusive = exclusive || oversized;
        loop {
            // Register before inspecting capacity: notify_waiters does not keep
            // a permit for a future waiter, including a capacity/close race.
            let available = self.queue.budget.available.notified();
            tokio::pin!(available);
            available.as_mut().enable();
            let admitted = {
                let mut state = self.queue.budget.state();
                if state.closed {
                    return Err(ReserveError::Closed);
                }
                let fits = !state.exclusive
                    && if exclusive {
                        state.usage.frames == 0
                    } else {
                        state.usage.frames < limits.frames
                            && weight.updates <= limits.updates.saturating_sub(state.usage.updates)
                            && weight.bytes <= limits.bytes.saturating_sub(state.usage.bytes)
                    };
                if fits {
                    state.usage.updates += weight.updates;
                    state.usage.bytes += weight.bytes;
                    state.usage.frames += 1;
                    state.usage.oversized_frames += u64::from(oversized);
                    state.exclusive = exclusive;
                }
                fits
            };
            if admitted {
                return Ok(Reservation {
                    sender: self.clone(),
                    permit: Permit {
                        budget: self.queue.budget.clone(),
                        weight,
                    },
                });
            }
            available.await;
        }
    }

    pub fn usage(&self) -> Usage {
        self.queue.budget.state().usage
    }

    pub fn monitor(&self) -> Monitor {
        Monitor {
            budget: Arc::downgrade(&self.queue.budget),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.queue.budget.state().closed
    }

    pub async fn closed(&self) {
        loop {
            let available = self.queue.budget.available.notified();
            tokio::pin!(available);
            available.as_mut().enable();
            if self.is_closed() {
                return;
            }
            available.await;
        }
    }

    /// Close and discard queued deliveries, including when the consumer is no
    /// longer polling. Consumer-held deliveries retain permits until disposal.
    pub fn close(&self) {
        self.queue.discard();
    }
}

impl<T> Receiver<T> {
    pub async fn recv(&mut self) -> Option<Delivery<T>> {
        let queue = self.queue.clone();
        loop {
            let ready = queue.ready.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            match self.try_recv() {
                Ok(delivery) => return Some(delivery),
                Err(mpsc::error::TryRecvError::Disconnected) => return None,
                Err(mpsc::error::TryRecvError::Empty) => ready.await,
            }
        }
    }

    pub fn try_recv(&mut self) -> Result<Delivery<T>, mpsc::error::TryRecvError> {
        let state = self.queue.budget.state();
        if let Some(delivery) = self.queue.values().pop_front() {
            return Ok(delivery);
        }
        if state.closed || self.queue.senders.load(Ordering::Acquire) == 0 {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else {
            Err(mpsc::error::TryRecvError::Empty)
        }
    }

    pub fn usage(&self) -> Usage {
        self.queue.budget.state().usage
    }

    /// Reject further sends and wake blocked producers. Already admitted
    /// deliveries can still be drained, and retain their permits until dropped.
    pub fn close(&mut self) {
        self.queue.budget.state().closed = true;
        self.queue.budget.available.notify_waiters();
        self.queue.ready.notify_waiters();
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.queue.discard();
    }
}

#[cfg(test)]
mod tests;
