//! Monotonic run timers with local Preserve handoff across node process replacement.
use super::*;
use adx_core::environment_control::{EnvironmentControlRecord, RunExpiryAction};
use std::time::Duration;
use tokio::time::Instant as Deadline;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct TimerHandoff {
    pub(crate) version: u32,
    pub(crate) saved_at_unix_ms: u64,
    pub(crate) entries: Vec<TimerEntry>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct TimerEntry {
    pub(crate) environment_id: String,
    pub(crate) generation: u64,
    pub(crate) runtime_id: String,
    pub(crate) timer_sequence: u64,
    pub(crate) remaining_ms: u64,
    pub(crate) expires_at_unix_ms: u64,
    pub(crate) started_at_unix_ms: u64,
    pub(crate) next_run_timeout_seconds: Option<u64>,
}

impl TimerEntry {
    pub(crate) fn remaining_at(&self, saved_at: u64, now: u64) -> u64 {
        self.remaining_ms
            .saturating_sub(now.saturating_sub(saved_at))
    }
}

#[derive(Clone)]
pub(super) struct RunTimer {
    pub(super) runtime_id: String,
    pub(super) generation: u64,
    sequence: u64,
    pub(super) deadline: Deadline,
    retry_at: Option<Deadline>,
    started_at_unix_ms: u64,
}

impl RunTimer {
    fn matches(&self, runtime_id: &str, generation: u64, sequence: u64) -> bool {
        self.runtime_id == runtime_id && self.generation == generation && self.sequence == sequence
    }

    fn renew(&mut self, now: Deadline, seconds: u64, extend_only: bool) -> Result<bool> {
        let next = now
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| Error::Invalid("run timeout out of range".into()))?;
        if extend_only && next <= self.deadline {
            return Ok(false);
        }
        self.deadline = next;
        self.retry_at = None;
        Ok(true)
    }
}

impl Controller {
    pub(super) fn handoff_timer(&self) -> Result<Option<TimerEntry>> {
        if self.record.state == EnvironmentState::Running
            && (self.run_timer.is_none() || self.timer_sequence == 0)
        {
            return Ok(None);
        }
        let now = adx_core::observation::now_millis()?;
        let control = if self.record.spec.run_policy.is_some() {
            Some(self.run_control()?)
        } else {
            None
        };
        let remaining_ms = self.run_timer.as_ref().map_or(Ok(0), |timer| {
            u64::try_from(
                timer
                    .deadline
                    .saturating_duration_since(Deadline::now())
                    .as_millis(),
            )
            .map_err(|_| Error::Invalid("run timeout out of range".into()))
        })?;
        Ok(Some(TimerEntry {
            environment_id: self.record.spec.id.clone(),
            generation: self.record.assignment.generation,
            runtime_id: self.record.runtime.id.clone(),
            timer_sequence: self.timer_sequence,
            remaining_ms,
            expires_at_unix_ms: now.checked_add(remaining_ms).ok_or(Error::Conflict)?,
            started_at_unix_ms: control.map_or(0, |control| control.started_at_unix_ms),
            next_run_timeout_seconds: self.next_run_timeout,
        }))
    }

    pub(super) fn restore_handoff_timer(
        &mut self,
        entry: &TimerEntry,
        saved_at: u64,
    ) -> Result<()> {
        if entry.environment_id != self.record.spec.id {
            return Ok(());
        }
        if self.record.state == EnvironmentState::Paused {
            self.next_run_timeout = entry.next_run_timeout_seconds;
        } else if self.record.state == EnvironmentState::Running
            && entry.timer_sequence > 0
            && self.record.assignment.generation == entry.generation
            && self.record.runtime.id == entry.runtime_id
            && self.record.spec.run_policy.is_some()
            && self.run_timer.is_none()
            && self.timer_sequence == 0
        {
            let remaining = entry.remaining_at(saved_at, adx_core::observation::now_millis()?);
            let deadline = Deadline::now()
                .checked_add(Duration::from_millis(remaining))
                .ok_or_else(|| Error::Invalid("handoff run timeout out of range".into()))?;
            self.timer_sequence = entry.timer_sequence;
            self.run_timer = Some(RunTimer {
                runtime_id: entry.runtime_id.clone(),
                generation: entry.generation,
                sequence: entry.timer_sequence,
                deadline,
                retry_at: None,
                started_at_unix_ms: entry.started_at_unix_ms,
            });
        }
        Ok(())
    }
    pub(super) fn reconcile_run_timer(&mut self) {
        if self.retired {
            self.run_timer = None;
            return;
        }
        // A temporary authority outage fences lifecycle work without extending
        // the same execution's timer when authority becomes available again.
        if self.authority_fenced {
            return;
        }
        if self.record.state != EnvironmentState::Running {
            self.run_timer = None;
            return;
        }
        if self.run_timer.as_ref().is_some_and(|timer| {
            timer.matches(
                &self.record.runtime.id,
                self.record.assignment.generation,
                self.timer_sequence,
            )
        }) {
            return;
        }
        let Some(policy) = self.record.spec.run_policy.as_ref() else {
            self.run_timer = None;
            return;
        };
        let seconds = self
            .next_run_timeout
            .take()
            .unwrap_or(policy.timeout_seconds);
        let Some(deadline) = Deadline::now().checked_add(Duration::from_secs(seconds)) else {
            return;
        };
        self.timer_sequence = self.timer_sequence.saturating_add(1);
        self.run_timer = Some(RunTimer {
            runtime_id: self.record.runtime.id.clone(),
            generation: self.record.assignment.generation,
            sequence: self.timer_sequence,
            deadline,
            retry_at: None,
            started_at_unix_ms: adx_core::observation::now_millis().unwrap_or_default(),
        });
    }

    pub(super) fn run_deadline(&self) -> Option<Deadline> {
        if self.retired
            || self.authority_fenced
            || self
                .services
                .stopping
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return None;
        }
        self.run_timer
            .as_ref()
            .map(|timer| timer.retry_at.unwrap_or(timer.deadline))
    }

    pub(super) fn run_control(&self) -> Result<EnvironmentControlRecord> {
        self.record
            .spec
            .run_policy
            .as_ref()
            .ok_or(Error::NotFound)?;
        let now_ms = adx_core::observation::now_millis()?;
        let expires_at_unix_ms = self.run_timer.as_ref().map_or(Ok(0), |timer| {
            let remaining = u64::try_from(
                timer
                    .deadline
                    .saturating_duration_since(Deadline::now())
                    .as_millis(),
            )
            .map_err(|_| Error::Invalid("run timeout out of range".into()))?;
            now_ms
                .checked_add(remaining)
                .ok_or_else(|| Error::Invalid("run timeout out of range".into()))
        })?;
        Ok(EnvironmentControlRecord {
            environment_id: self.record.spec.id.clone(),
            generation: self.record.assignment.generation,
            revision: self.timer_sequence,
            expires_at_unix_ms,
            started_at_unix_ms: self
                .run_timer
                .as_ref()
                .map_or(0, |timer| timer.started_at_unix_ms),
        })
    }

    pub(super) fn update_run_timeout(
        &mut self,
        seconds: u64,
        extend_only: bool,
    ) -> Result<EnvironmentControlRecord> {
        self.record
            .spec
            .run_policy
            .as_ref()
            .ok_or(Error::NotFound)?;
        seconds
            .checked_mul(1000)
            .ok_or_else(|| Error::Invalid("run timeout out of range".into()))?;
        Deadline::now()
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| Error::Invalid("run timeout out of range".into()))?;
        if self.record.state == EnvironmentState::Paused {
            self.next_run_timeout = Some(seconds);
            return self.run_control();
        }
        if self.record.state != EnvironmentState::Running {
            return Err(Error::Conflict);
        }
        let timer = self.run_timer.as_mut().ok_or(Error::Conflict)?;
        if !timer.matches(
            &self.record.runtime.id,
            self.record.assignment.generation,
            self.timer_sequence,
        ) {
            return Err(Error::Conflict);
        }
        let now = Deadline::now();
        if timer.deadline <= now {
            return Err(Error::Conflict);
        }
        if timer.renew(now, seconds, extend_only)? {
            self.timer_sequence = self.timer_sequence.checked_add(1).ok_or(Error::Conflict)?;
            timer.sequence = self.timer_sequence;
        }
        self.run_control()
    }

    pub(super) async fn run_timeout_due(&mut self) -> Result<()> {
        let Some(timer) = self.run_timer.as_ref() else {
            return Ok(());
        };
        if self.retired
            || self.authority_fenced
            || self.record.state != EnvironmentState::Running
            || !timer.matches(
                &self.record.runtime.id,
                self.record.assignment.generation,
                self.timer_sequence,
            )
            || timer.deadline > Deadline::now()
        {
            return Ok(());
        }
        let sequence = timer.sequence;
        let action = self
            .record
            .spec
            .run_policy
            .as_ref()
            .ok_or(Error::Conflict)?
            .action;
        self.operation_intent(adx_core::observation::OperationIntent::Policy);
        let result = match action {
            RunExpiryAction::Delete => self.delete(false, None).await,
            RunExpiryAction::Pause => {
                let policy = self.record.spec.lifecycle.pause.clone().unwrap_or_default();
                let prefix = format!(
                    "run-timeout-{}-{sequence}-",
                    self.record.assignment.generation
                );
                let (operation_id, expected_revision) = self
                    .capture_preparation
                    .as_ref()
                    .filter(|(operation, _)| {
                        operation.kind == LifecycleKind::Pause && operation.id.starts_with(&prefix)
                    })
                    .map(|(operation, _)| (operation.id.clone(), operation.expected_revision))
                    .unwrap_or_else(|| {
                        (
                            format!("{prefix}{}", uuid::Uuid::new_v4()),
                            self.record.revision,
                        )
                    });
                self.pause(PauseRequest {
                    disconnect_streams_after_seconds: None,
                    operation_id,
                    expected_revision,
                    retention: policy.retention,
                    timeout_seconds: policy.timeout_seconds,
                    storage: None,
                })
                .await
            }
        };
        if result.is_err() {
            // Automatic retries have no caller retaining the original request.
            // Release only our own definitely-aborted pre-capture attempt; normal
            // Pause requests retain their existing replay contract.
            if self.record.state == EnvironmentState::Running {
                let prefix = format!(
                    "run-timeout-{}-{sequence}-",
                    self.record.assignment.generation
                );
                let prepared = self
                    .capture_preparation
                    .as_ref()
                    .filter(|(operation, _)| {
                        operation.kind == LifecycleKind::Pause && operation.id.starts_with(&prefix)
                    })
                    .cloned();
                if let (Some((operation, path)), Some(checkpoint)) =
                    (prepared, self.services.checkpoint.clone())
                {
                    let cleanup = async {
                        checkpoint
                            .cooperation
                            .abort_unstarted(&self.record, &operation.id)
                            .await?;
                        let references = checkpoint.store.capture_references(&path)?;
                        checkpoint.store.discard_staged(&path).await?;
                        self.record.execution_artifacts.retain(|artifact| {
                            !references
                                .iter()
                                .any(|reference| reference.aliases(artifact))
                        });
                        self.capture_preparation = None;
                        self.record.revision =
                            self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                        self.durability = None;
                        self.sync().await.map(|_| ())
                    }
                    .await;
                    self.trace_observation_error("run.timeout.abort", &cleanup);
                }
            }
            if let Some(timer) = self.run_timer.as_mut() {
                timer.retry_at = Deadline::now().checked_add(Duration::from_secs(1));
            }
        }
        self.reconcile_run_timer();
        result.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timer(now: Deadline) -> RunTimer {
        RunTimer {
            runtime_id: "runtime-a".into(),
            generation: 7,
            sequence: 3,
            deadline: now + Duration::from_secs(60),
            retry_at: None,
            started_at_unix_ms: 1000,
        }
    }

    #[test]
    fn connect_only_extends_but_set_timeout_replaces_and_zero_is_due() {
        let now = Deadline::now();
        let mut timer = timer(now);
        assert!(!timer.renew(now, 10, true).unwrap());
        assert_eq!(timer.deadline, now + Duration::from_secs(60));
        assert!(timer.renew(now, 120, true).unwrap());
        assert_eq!(timer.deadline, now + Duration::from_secs(120));
        assert!(timer.renew(now, 5, false).unwrap());
        assert_eq!(timer.deadline, now + Duration::from_secs(5));
        assert!(timer.renew(now, 0, false).unwrap());
        assert_eq!(timer.deadline, now);
    }

    #[test]
    fn stale_execution_generation_or_timer_sequence_cannot_match() {
        let timer = timer(Deadline::now());
        assert!(timer.matches("runtime-a", 7, 3));
        assert!(!timer.matches("runtime-b", 7, 3));
        assert!(!timer.matches("runtime-a", 8, 3));
        assert!(!timer.matches("runtime-a", 7, 2));
    }

    fn entry() -> TimerEntry {
        TimerEntry {
            environment_id: "env".into(),
            generation: 3,
            runtime_id: "env-3".into(),
            timer_sequence: 9,
            remaining_ms: 500,
            expires_at_unix_ms: 1500,
            started_at_unix_ms: 700,
            next_run_timeout_seconds: Some(17),
        }
    }

    #[test]
    fn handoff_accounts_for_near_expiry_expiry_during_gap_and_clock_rollback() {
        assert_eq!(entry().remaining_at(1000, 1499), 1);
        assert_eq!(entry().remaining_at(1000, 1500), 0);
        assert_eq!(entry().remaining_at(1000, 999), 500);
        let mut json = serde_json::to_value(TimerHandoff {
            version: 1,
            saved_at_unix_ms: 1000,
            entries: vec![entry()],
        })
        .unwrap();
        json["unknown"] = true.into();
        json["entries"][0]["unknown"] = true.into();
        let restored: TimerHandoff = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(
            restored.entries[0].remaining_at(restored.saved_at_unix_ms, 1499),
            1
        );
        assert_eq!(restored.entries[0].next_run_timeout_seconds, Some(17));
        json["entries"][0]["timer_sequence"] = "invalid".into();
        assert!(serde_json::from_value::<TimerHandoff>(json).is_err());
    }

    #[tokio::test]
    async fn restored_running_timer_keeps_identity_sequence_and_expired_deadline() {
        let hooks = Arc::new(crate::admin::tests::Hooks::default());
        let node = crate::admin::tests::manager(hooks.clone(), hooks);
        let record = crate::admin::tests::record();
        let handle = super::super::spawn_comparison(record, node.services.clone());
        let now = adx_core::observation::now_millis().unwrap();
        handle
            .restore_timer(entry(), now.saturating_sub(5000))
            .await
            .unwrap();
        let restored = handle.preserve_timer().await.unwrap().unwrap();
        assert_eq!(restored.remaining_ms, 0);
        assert_eq!(restored.timer_sequence, 9);
        assert_eq!(restored.started_at_unix_ms, 700);
    }

    #[tokio::test]
    async fn paused_timeout_restores_by_environment_while_wrong_running_identity_is_ignored() {
        let hooks = Arc::new(crate::admin::tests::Hooks::default());
        let node = crate::admin::tests::manager(hooks.clone(), hooks);
        let mut paused = crate::admin::tests::record();
        paused.state = EnvironmentState::Paused;
        let handle = super::super::spawn_comparison(paused, node.services.clone());
        let mut saved = entry();
        saved.generation += 1;
        saved.runtime_id = "other".into();
        handle.restore_timer(saved.clone(), 1000).await.unwrap();
        assert_eq!(
            handle
                .preserve_timer()
                .await
                .unwrap()
                .unwrap()
                .next_run_timeout_seconds,
            Some(17)
        );
        let running =
            super::super::spawn_comparison(crate::admin::tests::record(), node.services.clone());
        running.restore_timer(saved, 1000).await.unwrap();
        assert!(running.preserve_timer().await.unwrap().is_none());
    }
}
