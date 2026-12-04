//! Lifetime budget for Home write records on one control session.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) const MAX_SESSION_WRITE_TICKETS: usize = 1024;

#[derive(Default)]
pub(super) struct WriteTicketBudget(Arc<AtomicUsize>);

impl WriteTicketBudget {
    pub(super) fn try_reserve(&self) -> Option<WriteTicketReservation> {
        self.0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < MAX_SESSION_WRITE_TICKETS).then_some(count + 1)
            })
            .ok()?;
        Some(WriteTicketReservation {
            count: self.0.clone(),
            refundable: true,
        })
    }

    pub(super) fn is_full(&self) -> bool {
        self.count() == MAX_SESSION_WRITE_TICKETS
    }

    #[cfg(test)]
    pub(super) fn has_tickets(&self) -> bool {
        self.count() != 0
    }

    pub(super) fn count(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
}

pub(super) struct WriteTicketReservation {
    count: Arc<AtomicUsize>,
    refundable: bool,
}

impl WriteTicketReservation {
    /// Once Home might hold a ticket, dropping this reservation keeps it charged.
    pub(super) fn mark_sent(&mut self) {
        self.refundable = false;
    }

    /// Refund after an acknowledged discard, or proof Home issued no successor.
    pub(super) fn release(mut self) {
        self.refund();
    }

    pub(super) fn refund(&mut self) {
        self.refundable = true;
    }
}

impl Drop for WriteTicketReservation {
    fn drop(&mut self) {
        if self.refundable {
            self.count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    #[test]
    fn concurrent_writers_cannot_overbook_one_control_session() {
        let budget = WriteTicketBudget::default();
        for _ in 0..MAX_SESSION_WRITE_TICKETS - 3 {
            budget.try_reserve().unwrap().mark_sent();
        }
        let start = Barrier::new(8);
        let accepted: usize = thread::scope(|scope| {
            let writers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        budget.try_reserve().map_or(0, |mut ticket| {
                            ticket.mark_sent();
                            1
                        })
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .sum()
        });
        assert_eq!(accepted, 3);
        assert!(budget.is_full());
        assert!(budget.has_tickets());
        assert!(!WriteTicketBudget::default().has_tickets());
    }

    #[test]
    fn last_credit_can_be_carried_by_a_cached_successor() {
        let budget = almost_full();
        let mut cached = budget.try_reserve().unwrap();
        cached.mark_sent();
        assert!(budget.try_reserve().is_none());

        // A cached grant already owns its credit: consuming it does not need a
        // second credit and a successful Commit leaves a receipt behind.
        let current = cached;
        assert!(budget.try_reserve().is_none());
        drop(current);
        assert!(budget.is_full());
    }

    #[test]
    fn only_unused_or_confirmed_discarded_windows_refund_their_credit() {
        let budget = almost_full();
        drop(budget.try_reserve().unwrap());
        let mut successor = budget.try_reserve().unwrap();
        successor.mark_sent();
        assert!(budget.is_full());
        successor.release();
        assert!(!budget.is_full());

        // An unresolved Commit, Abort, or recovery may leave Home records.
        let mut unknown = budget.try_reserve().unwrap();
        unknown.mark_sent();
        drop(unknown);
        assert!(budget.is_full());
    }

    fn almost_full() -> WriteTicketBudget {
        let budget = WriteTicketBudget::default();
        for _ in 1..MAX_SESSION_WRITE_TICKETS {
            budget.try_reserve().unwrap().mark_sent();
        }
        budget
    }
}
