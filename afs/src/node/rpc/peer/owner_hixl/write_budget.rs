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
    fn only_unsent_operations_refund_their_credit() {
        let budget = almost_full();
        drop(budget.try_reserve().unwrap());
        assert!(!budget.is_full());
        let mut dispatched = budget.try_reserve().unwrap();
        dispatched.mark_sent();
        drop(dispatched);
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
