//! The elected controller reports its confirmed journal over the private management API. A confirmed cloud
//! operation can extend only a still-owned, unexpired, implicit ticket.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::time::Instant as Clock;

pub(super) const POLL: Duration = Duration::from_millis(250);
#[derive(Clone)]
pub(in crate::rpc) struct Context {
    implicit: bool,
    pub(super) cancelled: Arc<AtomicBool>,
}
tokio::task_local! {
    pub(in crate::rpc) static WAIT: Option<Context>;
}

pub(in crate::rpc) struct Caller<'a>(Context, &'a Notify);
impl Drop for Caller<'_> {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Release);
        self.1.notify_waiters();
    }
}

pub(in crate::rpc) fn wait_context(
    implicit: bool,
    changed: &Notify,
) -> (Option<Context>, Option<Caller<'_>>) {
    if std::env::var_os("ADX_SCALE_POOL").is_none() {
        return (None, None);
    }
    enabled_context(implicit, changed)
}
pub(super) fn enabled_context(
    implicit: bool,
    changed: &Notify,
) -> (Option<Context>, Option<Caller<'_>>) {
    let context = Context {
        implicit,
        cancelled: Arc::new(AtomicBool::new(false)),
    };
    (Some(context.clone()), Some(Caller(context, changed)))
}

pub(super) struct ScaleWait {
    pub(super) context: Context,
    initial: Clock,
    max: Option<Clock>,
}
impl ScaleWait {
    pub(super) fn new(admission: &Admission, initial: Clock) -> Option<Self> {
        let context = WAIT.try_with(Clone::clone).ok()??;
        let max = if context.implicit
            && admission.spec.runtime_class == "runsc"
            && admission.spec.snapshot_id.is_none()
        {
            admission
                .deadline
                .instant()
                .checked_sub(Duration::from_secs(30))
                .map(|d| d.min(initial + Duration::from_secs(150)))
                .filter(|d| *d > initial)
        } else {
            None
        };
        Some(Self {
            context,
            initial,
            max,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Progress {
    Idle,
    Expanding,
    Ready,
}
pub(in crate::rpc) struct Expansion {
    pool: String,
    last: std::sync::Mutex<(Clock, Progress)>,
}
impl Expansion {
    pub(in crate::rpc) fn configured() -> Option<Self> {
        let pool = std::env::var("ADX_SCALE_POOL")
            .ok()
            .filter(|s| !s.is_empty())?;
        Some(Self {
            pool,
            last: std::sync::Mutex::new((Clock::now(), Progress::Idle)),
        })
    }
    pub(super) fn current(&self) -> Progress {
        match self.last.lock() {
            Ok(v) if Clock::now() < v.0 => v.1,
            _ => Progress::Idle,
        }
    }
    fn update(&self, pool: &str, task: &str, state: &str) -> std::result::Result<(), Status> {
        if self.pool != pool {
            return Err(Status::permission_denied("foreign scaling pool"));
        }
        let signal = match state {
            "idle" if task.is_empty() => Progress::Idle,
            "expanding" | "ready"
                if !task.is_empty()
                    && task.len() <= 256
                    && task
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) =>
            {
                if state == "expanding" {
                    Progress::Expanding
                } else {
                    Progress::Ready
                }
            }
            _ => return Err(Status::invalid_argument("invalid scale receipt")),
        };
        *self
            .last
            .lock()
            .map_err(|_| Status::unavailable("scale status unavailable"))? =
            (Clock::now() + Duration::from_secs(15), signal);
        Ok(())
    }
}
impl CoordinatorRpc {
    pub(crate) fn report_expansion(
        &self,
        pool: &str,
        task: &str,
        state: &str,
    ) -> std::result::Result<(), Status> {
        self.0
            .expansion
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("scale reporting disabled"))?
            .update(pool, task, state)?;
        self.0.changed.notify_waiters();
        Ok(())
    }
}
pub(super) fn scale_deadline(
    now: Clock,
    current: Clock,
    initial: Clock,
    max: Option<Clock>,
    active: bool,
) -> Clock {
    if current <= now {
        return current;
    }
    if active {
        max.unwrap_or(initial)
    } else {
        initial
    }
}
impl Tickets {
    pub(super) fn refresh(&mut self, state: &mut State, candidates: &[String], signal: Progress) {
        let now = Clock::now();
        for id in candidates {
            let Some(ticket) = self.entries.get_mut(id) else {
                continue;
            };
            let Some(wait) = &ticket.wait else { continue };
            // A delivery may finish a previously extended wait. New requests
            // during steady state still have the normal 30 second deadline.
            let active = signal == Progress::Expanding
                || (signal == Progress::Ready && ticket.deadline > wait.initial);
            let next = scale_deadline(now, ticket.deadline, wait.initial, wait.max, active);
            if next == ticket.deadline
                || !ticket.admissible()
                || self.reserved.contains(id)
                || state.scheduling_deadlines.get(id) != Some(&ticket.deadline)
                || state.specs.get(id) != Some(&ticket.spec)
                || state.claims_in_flight.contains_key(id)
                || state.scheduler.recovery_requests.contains(id)
                || state.scheduler.volume_placement.contains_key(id)
            {
                continue;
            }
            self.deadlines.remove(&(ticket.deadline, id.clone()));
            self.deadlines.insert((next, id.clone()));
            ticket.deadline = next;
            state.scheduling_deadlines.insert(id.clone(), next);
        }
    }
}
#[cfg(test)]
mod receipt_tests {
    use super::*;
    #[test]
    fn stale_or_failed_or_different_pool() {
        let r = Expansion {
            pool: "lab".to_string(),
            last: std::sync::Mutex::new((Clock::now(), Progress::Idle)),
        };
        assert!(r.update("other", "t-abc", "expanding").is_err());
        assert!(r.update("lab", "", "expanding").is_err());
        assert_eq!(r.current(), Progress::Idle);
        r.update("lab", "t-abc", "expanding").unwrap();
        assert_eq!(r.current(), Progress::Expanding);
        r.last.lock().unwrap().0 = Clock::now();
        assert_eq!(r.current(), Progress::Idle);
        r.update("lab", "t-abc", "ready").unwrap();
        assert_eq!(r.current(), Progress::Ready);
        r.update("lab", "", "idle").unwrap();
        assert_eq!(r.current(), Progress::Idle);
    }
}
