//! A queue ticket may move once, under the same State guard as expiry and
//! reservation. The first deadline identifies the ticket across batch fallback.
use super::*;
use adx_transport::deadline::Deadline;
use tokio::time::Instant;

#[derive(Clone, Copy)]
pub(crate) struct QueueBudget {
    pub timeout: Duration,
    pub limit: Option<Instant>,
}

impl From<Duration> for QueueBudget {
    fn from(timeout: Duration) -> Self {
        Self {
            timeout,
            limit: None,
        }
    }
}

impl QueueBudget {
    pub fn from_request(
        r: &pb::CreateEnvironmentRequest,
        timeout: Duration,
        total: Deadline,
    ) -> Self {
        let init = r
            .spec
            .as_ref()
            .and_then(|s| s.execution.as_ref())
            .map_or(0, |e| e.init_timeout_seconds);
        let reserve = Duration::from_secs(if init == 0 { 30 } else { init });
        let limit = (r.schedule_timeout_source == "default"
            && timeout == Duration::from_secs(30)
            && r.expected_assignment.is_none())
        .then(|| {
            let outer = Deadline::from_unix_millis(r.schedule_limit_unix_ms).ok()?;
            Some(outer.instant().min(total.instant().checked_sub(reserve)?))
        })
        .flatten();
        Self { timeout, limit }
    }
}

pub(crate) struct QueueDeadline {
    pub(crate) balance: Option<Arc<Balance>>,
    original: Instant,
    pub at: Instant,
    limit: Option<Instant>,
}

impl QueueDeadline {
    pub fn new(at: Instant, limit: Option<Instant>) -> Self {
        Self {
            at,
            original: at,
            balance: None,
            limit: limit.filter(|end| *end > at),
        }
    }
    pub fn current(&self, previous: Instant) -> Instant {
        if self.original == previous {
            self.at
        } else {
            previous
        }
    }
    pub(crate) fn extend(&mut self, eta: Instant, max_wait: Duration, now: Instant) -> bool {
        let Some(limit) = self.limit else {
            return false;
        };
        let Some(start) = self.original.checked_sub(Duration::from_secs(30)) else {
            return false;
        };
        let cap = limit.min(start + max_wait);
        if now >= self.at || eta <= now || eta > cap {
            return false;
        }
        let next = (eta + Duration::from_secs(5)).min(cap);
        if next <= self.at {
            return false;
        }
        self.limit = None;
        self.at = next;
        true
    }
}

#[test]
fn only_default_tickets_with_spare_time_can_extend_once() {
    let total = Deadline::after(Duration::from_secs(90)).unwrap();
    let seconds = Duration::from_secs;
    for (source, limit, eta, elapsed, expected) in [
        ("default", 60, 40, 1, 45),
        ("default", 42, 40, 1, 42),
        ("default", 35, 40, 1, 30),
        ("explicit", 60, 40, 1, 30),
        ("", 60, 40, 1, 30),
        ("unknown", 60, 40, 1, 30),
        ("default", 60, 40, 30, 30),
        ("default", 60, 10, 1, 30),
        ("default", 80, 62, 1, 30),
    ] {
        let r = pb::CreateEnvironmentRequest {
            schedule_timeout_source: source.into(),
            schedule_limit_unix_ms: total.unix_millis() - 90_000 + limit * 1000,
            ..Default::default()
        };
        let budget = QueueBudget::from_request(&r, seconds(30), total);
        let start = total.instant() - seconds(90);
        let mut ticket = QueueDeadline::new(start + seconds(30), budget.limit);
        ticket.extend(start + seconds(eta), seconds(120), start + seconds(elapsed));
        let actual = ticket.at.duration_since(start).as_millis();
        assert!(actual.abs_diff(expected * 1000) <= 1, "{source} {actual}");
        if expected != 30 {
            assert!(!ticket.extend(start + seconds(50), seconds(120), start + seconds(15)));
        }
    }
}
