use adx_observability::metrics::{AtomicHistogram, Text, B15};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub(super) struct PoolTelemetry {
    accepted: AtomicU64,
    timed_out: AtomicU64,
    unavailable: AtomicU64,
    conflicts: AtomicU64,
    wait_seconds: AtomicHistogram<15>,
}

impl PoolTelemetry {
    pub(super) fn observe<T>(
        &self,
        result: &crate::Result<Option<T>>,
        elapsed: std::time::Duration,
    ) {
        let counter = match result {
            Ok(None) => return,
            Ok(Some(_)) => &self.accepted,
            Err(crate::Error::CapacityTimeout(_)) => &self.timed_out,
            Err(
                crate::Error::Unavailable(_)
                | crate::Error::OutcomeUnknown(_)
                | crate::Error::NotReady(_),
            ) => &self.unavailable,
            Err(_) => &self.conflicts,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        self.wait_seconds.observe(&B15, elapsed.as_secs_f64());
    }
    pub(super) fn render(&self) -> String {
        let mut text = Text::default();
        for (result, counter) in [
            ("admitted", &self.accepted),
            ("capacity_timeout", &self.timed_out),
            ("unavailable", &self.unavailable),
            ("rejected", &self.conflicts),
        ] {
            text.counter(
                "adx_agent_pool_admissions_total",
                "Shared pool admission outcomes",
                &[("result", result.into())],
                counter.load(Ordering::Relaxed),
            );
        }
        text.histogram(
            "adx_agent_pool_admission_seconds",
            "Time spent selecting and waiting for a shared member",
            &[],
            &B15,
            &self.wait_seconds.snapshot(),
        );
        text.finish()
    }
}
