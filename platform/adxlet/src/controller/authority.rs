//! A periodic comparison owns only this controller's serial queue.
use super::*;
use std::sync::atomic::Ordering;

pub(crate) struct AuthorityCheck {
    pub record: Option<EnvironmentRecord>,
    pub references: Option<Arc<CheckpointReferences>>,
    pub recover: bool,
    pub absent_from_startup_inventory: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuthorityResult {
    Current,
    Stale,
    Retired,
}

impl Controller {
    pub(super) async fn reap_orphan(&mut self, runtime: crate::RuntimeObservation) -> Result<()> {
        // Execute after accepted lifecycle work. The published view may still
        // describe the previous runtime while Resume is starting its successor.
        if runtime.environment_id != self.record.spec.id
            || runtime.generation > self.record.assignment.generation
            || protects_execution(&self.record, &runtime.runtime_id)
        {
            return Ok(());
        }
        tokio::time::timeout(self.services.operation_timeout, async {
            if runtime.generation != self.record.assignment.generation {
                self.services.routes.retire_orphan(&runtime).await?;
            }
            self.services.drop_egress_runtime(&runtime).await;
            self.services.runtime.remove(&runtime.runtime_id).await
        })
        .await
        .map_err(|_| Error::Unavailable("orphan cleanup timed out".into()))??;
        if runtime.runtime_id == self.record.runtime.id {
            // The Failed cleanup tick owns the versioned hold release.
            if self.record.state != EnvironmentState::Failed || !self.record.resources_held {
                self.release_capacity()?;
            }
        } else {
            let mut admission = self
                .services
                .admission
                .lock()
                .expect("shared state lock poisoned");
            if admission.ledger.contains(&runtime.runtime_id) {
                admission.release(&runtime.runtime_id)?;
            }
        }
        Ok(())
    }

    fn matches_unstarted(&self, record: &EnvironmentRecord) -> bool {
        // A local reservation may already hold resources; a centrally assigned
        // controller acquires them when Create runs. Neither has started yet.
        // CheckAuthority temporarily fences both before making this comparison.
        !self.retired
            && unstarted(&self.record)
            && unstarted(record)
            && self.record.spec == record.spec
            && self.record.assignment == record.assignment
            && self.record.runtime == record.runtime
    }

    pub(super) fn authority_trace_reason(
        &self,
        check: &AuthorityCheck,
    ) -> Option<(&'static str, Option<&'static str>)> {
        if self.authority_fenced {
            return Some((
                "fenced",
                check
                    .record
                    .as_ref()
                    .and_then(|record| first_record_diff(&self.record, record)),
            ));
        }
        if self.retired {
            return Some((
                "retired",
                check
                    .record
                    .as_ref()
                    .and_then(|record| first_record_diff(&self.record, record)),
            ));
        }
        let Some(record) = check.record.as_ref() else {
            return Some(("missing_record", None));
        };
        if check.recover || self.recovery_pending {
            return Some(("recover", first_record_diff(&self.record, record)));
        }
        if self.matches_unstarted(record) {
            return None;
        }
        if self.durability != Some(Durability::Published) {
            return Some((
                "not_published",
                first_record_diff(&self.record, record).or(Some("durability")),
            ));
        }
        if self.record == *record {
            return None;
        }
        if self.record.revision > record.revision {
            return Some(("stale_catalog", first_record_diff(&self.record, record)));
        }
        Some(("record_mismatch", first_record_diff(&self.record, record)))
    }

    pub(super) fn authority_trace(&self) -> adx_observability::trace::Trace {
        // Reconciliation is telemetry-silent; keep the context unsampled so
        // nested spans and downstream RPCs are not exported as orphan roots.
        adx_observability::trace::Trace::suppressed_child("environment.authority_reconcile")
    }

    fn compare_authority(&self, record: &EnvironmentRecord) -> Result<AuthorityComparison> {
        if self.matches_unstarted(record) {
            return Ok(AuthorityComparison::Unstarted);
        }
        if self.durability != Some(Durability::Published) {
            return Ok(AuthorityComparison::Unpublished);
        }
        if self.record == *record {
            Ok(AuthorityComparison::Published)
        } else if self.record.revision > record.revision {
            Ok(AuthorityComparison::StaleCatalog)
        } else if record.revision > self.record.revision && settled(record) {
            Ok(AuthorityComparison::RetiredByAuthority)
        } else {
            Err(Error::Conflict)
        }
    }

    pub(super) async fn check_authority(
        &mut self,
        check: AuthorityCheck,
        deferral: &mut Option<RecoveryDeferral>,
    ) -> Result<AuthorityResult> {
        let Some(record) = check.record else {
            self.discard_execution(check.references.as_deref()).await?;
            return Ok(AuthorityResult::Retired);
        };
        if record.assignment.generation < self.record.assignment.generation {
            return Ok(AuthorityResult::Stale);
        }
        if record.assignment != self.record.assignment {
            if record.assignment.generation == self.record.assignment.generation {
                return Err(Error::Conflict);
            }
            self.discard_execution(check.references.as_deref()).await?;
            return Ok(AuthorityResult::Retired);
        }
        if !record.spec.matches_immutable_fields(&self.record.spec) {
            return Err(Error::Conflict);
        }
        // A completed local stop may still have a late physical execution.
        // Confirm its cleanup before replaying the recorded release evidence.
        if self.held
            && !self.record.resources_held
            && self
                .record
                .execution_artifacts
                .iter()
                .all(|a| a.size_bytes != 0)
        {
            self.cleanup(EgressTeardown::Terminal).await?;
        }
        if check.recover
            && self.record.resources_held
            && self
                .record
                .execution_artifacts
                .iter()
                .all(|artifact| artifact.size_bytes != 0)
            && !terminal(&record)
            && !(settled(&record) && record.revision > self.record.revision)
        {
            if let Err(error) = self.retain_inputs().await {
                // Missing inputs are irrelevant once backend absence is proven.
                // An unavailable probe cannot justify releasing a live input.
                if self
                    .services
                    .runtime
                    .observe(&self.record.runtime.id)
                    .await?
                    .running
                {
                    return Err(error);
                }
            }
        }
        // A live controller owns its pending journal results. Replay them in
        // this queue before comparing revisions, without a node-wide journal
        // writer waiting behind another environment's in-flight commit.
        let checkpoint_awaiting_publication = self.pause_publication_pending
            && self.record.state == EnvironmentState::Paused
            && !self.record.resources_held
            && self.record.checkpoint.is_some()
            && self.durability.is_none()
            && record.revision <= self.record.revision;
        if (self.durability == Some(Durability::Journaled) || checkpoint_awaiting_publication)
            && !(settled(&record)
                && (record.state != EnvironmentState::Paused
                    || record.revision > self.record.revision))
        {
            if self.sync().await?.durability != Durability::Published {
                return Err(Error::Unavailable("environment publication pending".into()));
            }
            self.pause_publication_pending = false;
        }
        if self.durability == Some(Durability::Published) {
            self.pause_publication_pending = false;
        }
        let same_running_execution = record.state == EnvironmentState::Running
            && self.record.state == EnvironmentState::Running
            && record.resources_held
            && self.record.resources_held
            && record.runtime == self.record.runtime
            && [&record, &self.record]
                .iter()
                .all(|r| r.observation.as_ref().is_none_or(|o| o.intent.is_none()));
        if self.events.runtime_fence != RuntimeFence::None && record.revision < self.record.revision
        {
            return Ok(AuthorityResult::Stale);
        }
        let comparison = self.compare_authority(&record)?;
        let recover_released_failed = check.recover
            && self.record.state == EnvironmentState::Failed
            && !self.record.resources_held
            && !self.record.restart_pending
            && terminal_can_release_before_stop(&self.record);
        if comparison == AuthorityComparison::Unstarted && !check.recover {
            return Ok(AuthorityResult::Current);
        }
        if comparison == AuthorityComparison::StaleCatalog {
            if recover_released_failed {
                self.tick(false).await?;
            } else if check.recover && !terminal(&self.record) {
                self.reconcile(deferral, same_running_execution).await?;
            }
            return Ok(AuthorityResult::Stale);
        }
        // A published update may have changed mutable spec fields after
        // InspectNode read this catalog. Compare revisions before rejecting
        // that old spec, while still fencing unpublished or current conflicts.
        if record.spec != self.record.spec {
            return Err(Error::Conflict);
        }
        if comparison == AuthorityComparison::Unpublished
            && !terminal(&record)
            && record.revision < self.record.revision
            && self.failed_stop_pending
        {
            // Publish released capacity while the Runtime stop still needs retrying.
            if self.sync().await?.durability != Durability::Published {
                return Err(Error::Unavailable("environment publication pending".into()));
            }
            return Ok(AuthorityResult::Stale);
        }
        if terminal(&record) {
            if comparison != AuthorityComparison::Published || self.retired {
                self.discard_execution(check.references.as_deref()).await?;
                self.record = record;
                self.held = false;
                self.retired = false;
                self.durability = Some(Durability::Published);
            } else if self.failed_stop_pending || recover_released_failed {
                let absent = recover_released_failed
                    && check.absent_from_startup_inventory
                    && !self.held
                    && !self.failed_stop_pending
                    && !self.cleanup_pending.load(Ordering::Acquire);
                self.tick(absent).await?;
            }
            if check.recover && !self.record.execution_artifacts.is_empty() {
                self.reconcile(deferral, false).await?;
            }
            // Authority supersedes the old outcome, not the stop proof just
            // obtained by cleaning a late execution with an exclusive volume.
            if !self.stopped_runtime_ids.is_empty()
                && self.sync().await?.durability != Durability::Published
            {
                return Err(Error::Unavailable("environment publication pending".into()));
            }
            return Ok(AuthorityResult::Current);
        }
        self.align_authority(record.clone()).await?;
        if comparison != AuthorityComparison::Published || check.recover {
            let result = self.reconcile(deferral, same_running_execution).await?;
            if result.durability != Durability::Published {
                return Err(Error::Unavailable(
                    "reconciliation state is not published".into(),
                ));
            }
        }
        Ok(AuthorityResult::Current)
    }
}

pub(super) fn reconciliation_recovered(
    result: &Result<AuthorityResult>,
    was_unclean: bool,
) -> bool {
    was_unclean && matches!(result, Ok(AuthorityResult::Current))
}

pub(super) fn first_record_diff(
    local: &EnvironmentRecord,
    authority: &EnvironmentRecord,
) -> Option<&'static str> {
    if local.spec != authority.spec {
        return Some("spec");
    }
    if local.assignment != authority.assignment {
        return Some("assignment");
    }
    if local.state != authority.state {
        return Some("state");
    }
    if local.revision != authority.revision {
        return Some("revision");
    }
    if local.runtime != authority.runtime {
        return Some("runtime");
    }
    if local.resources_held != authority.resources_held {
        return Some("resources_held");
    }
    if local.checkpoint != authority.checkpoint {
        return Some("checkpoint");
    }
    if local.execution_artifacts != authority.execution_artifacts {
        return Some("execution_artifacts");
    }
    if local.snapshot_source != authority.snapshot_source {
        return Some("snapshot_source");
    }
    if local.last_operation != authority.last_operation {
        return Some("last_operation");
    }
    if local.failure != authority.failure {
        return Some("failure");
    }
    if local.restart_attempts != authority.restart_attempts {
        return Some("restart_attempts");
    }
    if local.restart_pending != authority.restart_pending {
        return Some("restart_pending");
    }
    if local.observation != authority.observation {
        return Some("observation");
    }
    None
}

fn settled(record: &EnvironmentRecord) -> bool {
    matches!(
        record.state,
        EnvironmentState::Paused | EnvironmentState::Failed | EnvironmentState::Deleted
    ) && !record.resources_held
        && !record.restart_pending
}

fn terminal(record: &EnvironmentRecord) -> bool {
    record.state != EnvironmentState::Paused && settled(record)
}

#[cfg(test)]
mod tests {
    use super::{first_record_diff, reconciliation_recovered, AuthorityResult};
    use adx_core::EnvironmentRecord;
    use serde_json::{json, Value};

    fn record() -> EnvironmentRecord {
        serde_json::from_value(json!({
            "observation": {},
            "failure": {"reason": "Missing", "exit_code": null, "message": "base"},
            "restart_attempts": 0,
            "restart_pending": false,
            "spec": {
                "id": "trace-authority",
                "tenant_id": "tenant",
                "image": "image",
                "runtime_class": "runsc",
                "resources": {"cpu_millis": 1, "memory_bytes": 1024, "disk_bytes": 0},
                "priority": 0
            },
            "assignment": {
                "environment_id": "trace-authority",
                "node_id": "n",
                "shard_id": 0,
                "generation": 1,
                "devices": []
            },
            "state": "Pending",
            "revision": 0,
            "runtime": {"id": "trace-authority-1", "ip": null},
            "resources_held": false,
            "checkpoint": {
                "id": "checkpoint-base",
                "artifact": {
                    "storage": "local",
                    "scope": "",
                    "location": "/tmp/base",
                    "size_bytes": 1
                },
                "expires_at_unix_seconds": null,
                "source_runtime_id": "trace-authority-1"
            },
            "execution_artifacts": [{
                "storage": "local",
                "scope": "",
                "location": "/tmp/base",
                "size_bytes": 1
            }],
            "snapshot_source": {
                "id": "snapshot-base",
                "artifact": {
                    "storage": "local",
                    "scope": "",
                    "location": "/tmp/snapshot-base",
                    "size_bytes": 1
                },
                "expires_at_unix_seconds": null,
                "source_runtime_id": "trace-authority-1"
            },
            "last_operation": {"id": "op-base", "kind": "Pause", "expected_revision": 0}
        }))
        .unwrap()
    }

    #[test]
    fn first_record_diff_classifies_each_record_field() {
        let local = record();
        assert_eq!(first_record_diff(&local, &local), None);
        let restore_point = json!({
            "id": "checkpoint-changed",
            "artifact": {
                "storage": "local",
                "scope": "",
                "location": "/tmp/checkpoint",
                "size_bytes": 1
            },
            "expires_at_unix_seconds": null,
            "source_runtime_id": "trace-authority-1"
        });
        let snapshot = json!({
            "id": "snapshot-changed",
            "artifact": {
                "storage": "local",
                "scope": "",
                "location": "/tmp/snapshot",
                "size_bytes": 1
            },
            "expires_at_unix_seconds": null,
            "source_runtime_id": "trace-authority-1"
        });
        let cases: [(&str, Value, &str); 14] = [
            ("/spec/image", json!("other-image"), "spec"),
            ("/assignment/node_id", json!("other-node"), "assignment"),
            ("/state", json!("Running"), "state"),
            ("/revision", json!(1), "revision"),
            ("/runtime/id", json!("trace-authority-2"), "runtime"),
            ("/resources_held", json!(true), "resources_held"),
            ("/checkpoint", restore_point, "checkpoint"),
            (
                "/execution_artifacts",
                json!([{
                    "storage": "local",
                    "scope": "",
                    "location": "/tmp/artifact",
                    "size_bytes": 1
                }]),
                "execution_artifacts",
            ),
            ("/snapshot_source", snapshot, "snapshot_source"),
            (
                "/last_operation",
                json!({"id": "op-1", "kind": "Pause", "expected_revision": 0}),
                "last_operation",
            ),
            (
                "/failure",
                json!({"reason": "Missing", "exit_code": null, "message": "failed"}),
                "failure",
            ),
            ("/restart_attempts", json!(1), "restart_attempts"),
            ("/restart_pending", json!(true), "restart_pending"),
            ("/observation", json!({"intent": "user"}), "observation"),
        ];
        for (pointer, value, expected) in cases {
            let mut serialized = serde_json::to_value(&local).unwrap();
            *serialized.pointer_mut(pointer).unwrap() = value;
            let authority: EnvironmentRecord = serde_json::from_value(serialized).unwrap();
            assert_eq!(
                first_record_diff(&local, &authority),
                Some(expected),
                "mutation at {pointer}"
            );
        }
    }

    #[test]
    fn only_current_result_recovers_an_unclean_authority_cycle() {
        assert!(reconciliation_recovered(
            &Ok(AuthorityResult::Current),
            true
        ));
        assert!(!reconciliation_recovered(&Ok(AuthorityResult::Stale), true));
        assert!(!reconciliation_recovered(
            &Ok(AuthorityResult::Retired),
            true
        ));
        assert!(!reconciliation_recovered(
            &Ok(AuthorityResult::Current),
            false
        ));
        assert!(!reconciliation_recovered(
            &Err(adx_core::Error::Conflict),
            true
        ));
    }
}
