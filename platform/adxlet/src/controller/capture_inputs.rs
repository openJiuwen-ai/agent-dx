//! Validate the execution owner's reserved inputs before rotating any holds.
use super::Controller;
use crate::{checkpoint::CheckpointAccess, CapturePolicy};
use adx_core::{CheckpointArtifact, Error, Result};
use std::{collections::BTreeSet, io::Read, os::unix::fs::OpenOptionsExt, path::Path};

#[derive(Clone)]
pub(super) enum CaptureInputs {
    Release,
    Keep,
    Declared {
        reserved: CheckpointArtifact,
        keep_output: bool,
        released: Vec<CheckpointArtifact>,
        deferred_reclamation: bool,
    },
}

impl CaptureInputs {
    pub(super) fn keep_output(&self) -> bool {
        !matches!(
            self,
            Self::Release
                | Self::Declared {
                    keep_output: false,
                    ..
                }
        )
    }

    // Only a seal of the exact reservation covered by this declaration counts.
    pub(super) fn validate_seal(&self, sealed: &CheckpointArtifact) -> Result<bool> {
        let Self::Declared {
            reserved,
            deferred_reclamation,
            ..
        } = self
        else {
            return Ok(false);
        };
        if sealed.storage != reserved.storage
            || sealed.scope != reserved.scope
            || sealed.location != reserved.location
            || sealed.size_bytes == 0
        {
            return Err(Error::Conflict);
        }
        Ok(*deferred_reclamation)
    }
}

#[derive(serde::Deserialize)]
struct Declaration {
    version: u32,
    execution: String,
    scope: String,
    output: String,
    retained: Vec<String>,
    released: Vec<String>,
    deferred_reclamation: bool,
    // Opaque, optional runtime data in the same immutable file.
    #[serde(default, rename = "binding")]
    _binding: Option<serde::de::IgnoredAny>,
}

fn canonical(id: &str) -> bool {
    uuid::Uuid::parse_str(id)
        .is_ok_and(|uuid| !uuid.is_nil() && uuid.hyphenated().to_string() == id)
}

impl Declaration {
    fn read(staged: &Path) -> Result<Self> {
        const LIMIT: u64 = 65536;
        let unavailable = |err: std::io::Error| Error::Unavailable(err.to_string());
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(staged.join("checkpoint-dependencies.json"))
            .map_err(unavailable)?;
        let meta = file.metadata().map_err(unavailable)?;
        if !meta.is_file() || meta.len() > LIMIT {
            return Err(Error::Conflict);
        }
        let mut bytes = Vec::new();
        file.take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(unavailable)?;
        if u64::try_from(bytes.len()).ok() != Some(meta.len()) {
            return Err(Error::Conflict);
        }
        serde_json::from_slice(&bytes).map_err(|_| Error::Conflict)
    }

    fn validate(
        self,
        execution: &str,
        reserved: &CheckpointArtifact,
        holds: &[CheckpointArtifact],
    ) -> Result<CaptureInputs> {
        if self.version != 1
            || execution.is_empty()
            || self.execution != execution
            || reserved.size_bytes != 0
            || reserved.storage == "local"
            || reserved.storage.is_empty()
            || self.scope != reserved.scope
            || !self.scope.strip_prefix("fs:").is_some_and(canonical)
            || self.output != reserved.location
            || !canonical(&self.output)
            || !holds.contains(reserved)
        {
            return Err(Error::Conflict);
        }
        let mut seen = BTreeSet::new();
        let mut released = Vec::new();
        let mut keep_output = false;
        for (ids, keep) in [(self.retained, true), (self.released, false)] {
            for id in ids {
                if !canonical(&id) || !seen.insert(id.clone()) {
                    return Err(Error::Conflict);
                }
                if id == self.output && keep {
                    keep_output = true;
                    continue;
                }
                let held = holds
                    .iter()
                    .find(|a| {
                        a.size_bytes != 0
                            && a.storage == reserved.storage
                            && a.scope == reserved.scope
                            && a.location == id
                    })
                    .ok_or(Error::Conflict)?;
                if !keep {
                    released.push(held.clone());
                }
            }
        }
        Ok(CaptureInputs::Declared {
            reserved: reserved.clone(),
            keep_output,
            released,
            deferred_reclamation: self.deferred_reclamation,
        })
    }
}

// Only one capture can own the staging slot. Once removed, the path may
// no longer be resolvable, even if publishing the released hold fails.
pub(super) enum DiscardRetry {
    Remove(std::path::PathBuf),
    Publish,
}

impl Controller {
    pub(super) async fn abort_rejected_capture(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
        id: &str,
        staged: &Path,
    ) -> Result<()> {
        // A lost abort acknowledgement must leave both the directory and
        // its reservation intact. A different operation cannot claim them.
        services
            .cooperation
            .abort_unstarted_until(
                &self.record,
                id,
                crate::checkpoint::abort_deadline(self.services.operation_timeout),
            )
            .await?;
        self.discard_or_defer(services.store.as_ref(), staged).await;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.durability = None;
        self.sync().await?;
        Ok(())
    }

    // Only after a confirmed abort or stop. The operation is over even if
    // storage is unavailable. Keep the hold until the directory is settled.
    pub(super) async fn discard_or_defer(&mut self, store: &dyn CheckpointAccess, staged: &Path) {
        if let Err(error) = self.discard_unstarted_capture(store, staged).await {
            self.capture_preparation = None;
            self.clear_capture();
            self.pending_discard = Some(DiscardRetry::Remove(staged.to_owned()));
            self.retry_lifecycle();
            adx_observability::warn!(%error, "unstarted checkpoint cleanup deferred");
        }
    }

    pub(super) async fn retry_discard(&mut self) -> Result<()> {
        if let Some(DiscardRetry::Remove(path)) = &self.pending_discard {
            let path = path.clone();
            let services = self.services.checkpoint.clone().ok_or(Error::Conflict)?;
            self.discard_unstarted_capture(services.store.as_ref(), &path)
                .await?;
            self.pending_discard = Some(DiscardRetry::Publish);
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            self.durability = None;
        }
        if self.replay_or_sync().await?.durability != crate::Durability::Published {
            return Err(Error::Unavailable(
                "checkpoint release publication pending".into(),
            ));
        }
        self.pending_discard = None;
        Ok(())
    }

    // The caller confirms the abort and publishes the removal with its state change.
    pub(super) async fn discard_unstarted_capture(
        &mut self,
        store: &dyn CheckpointAccess,
        staged: &Path,
    ) -> Result<()> {
        let reserved = store.capture_references(staged).await?;
        store.discard_staged(staged).await?;
        self.capture_preparation = None;
        self.clear_capture();
        self.record
            .execution_artifacts
            .retain(|a| a.size_bytes != 0 || !reserved.contains(a));
        Ok(())
    }

    // A reservation (size zero) is already a durable coordinator hold. On a
    // lost transport reply it is not safe to seal, recapture, or discard it.
    pub(super) fn has_reservation(&self) -> bool {
        self.record
            .execution_artifacts
            .iter()
            .any(|a| a.size_bytes == 0)
    }

    pub(super) fn record_capture(&mut self) -> Result<()> {
        let (op, _) = self.capture_preparation.as_ref().ok_or(Error::Conflict)?;
        self.record.observation.get_or_insert_default().capture =
            Some(Box::new(adx_core::observation::CaptureObservation {
                runtime_id: self.record.runtime.id.clone(),
                operation_id: op.id.clone(),
                stopping: op.kind == adx_core::LifecycleKind::Pause,
                retained_input: None,
            }));
        Ok(())
    }

    pub(super) fn clear_capture(&mut self) {
        if let Some(observation) = &mut self.record.observation {
            observation.capture = None;
        }
    }

    pub(super) fn has_pause_reservation(&self) -> bool {
        self.has_reservation()
            && self.record.observation.as_ref().is_some_and(|o| {
                // Older journals lack the capture identity. Preserve ambiguous
                // stopping outputs rather than using a reload to discard them.
                o.capture.as_ref().map_or(o.intent.is_some(), |capture| {
                    capture.stopping || capture.runtime_id != self.record.runtime.id
                })
            })
    }

    pub(super) async fn reserve_running_inputs(
        &mut self,
        policy: &CapturePolicy,
        store: &dyn CheckpointAccess,
        staged: &Path,
        local_only: bool,
    ) -> Result<()> {
        let refs = match Self::running_references(policy, store, staged, local_only).await {
            Ok(refs) => refs,
            Err(error) => {
                // A replay may already have published a reservation. Only
                // discard a fresh stage before any execution hold was added.
                if !self.has_reservation() {
                    self.capture_preparation = None;
                    store.discard_staged(staged).await?;
                }
                return Err(error);
            }
        };
        self.record_capture()?;
        for reference in refs {
            if (!local_only || reference.storage == "local")
                && !self.record.execution_artifacts.contains(&reference)
            {
                self.record.execution_artifacts.push(reference);
            }
        }
        Ok(())
    }

    async fn running_references(
        policy: &CapturePolicy,
        store: &dyn CheckpointAccess,
        staged: &Path,
        local_only: bool,
    ) -> Result<Vec<CheckpointArtifact>> {
        let refs = store.capture_references(staged).await?;
        if let CapturePolicy::DeclaredV1 { execution } = policy {
            let [a] = refs.as_slice() else {
                return Err(Error::Conflict);
            };
            if execution.is_empty()
                || local_only
                || a.storage == "local"
                || a.storage != store.storage_alias()
                || store.shared_scope() != Some(&a.scope)
                || a.size_bytes != 0
                || !canonical(&a.location)
                || !a.scope.strip_prefix("fs:").is_some_and(canonical)
            {
                return Err(Error::Conflict);
            }
        }
        Ok(refs)
    }

    /// Recovery only. A live, online writer can have lost the reply after
    /// resuming. Keep its reservation as a GC fence until a confirmed stop.
    pub(super) async fn recover_running_reservation(&self) -> Result<bool> {
        if self.record.state != adx_core::EnvironmentState::Running
            || self
                .record
                .observation
                .as_ref()
                .is_some_and(|o| o.intent.is_some())
        {
            return Ok(false);
        }
        let Some(services) = self.services.checkpoint.as_ref() else {
            return Ok(false);
        };
        if !self.record.execution_artifacts.iter().any(|a| {
            a.size_bytes == 0
                && a.storage != "local"
                && a.storage == services.store.storage_alias()
                && services.store.shared_scope() == Some(&a.scope)
                && a.scope.strip_prefix("fs:").is_some_and(canonical)
                && canonical(&a.location)
        }) {
            return Ok(false);
        }
        let driver = &self.services.runtime;
        if !driver.observe(&self.record.runtime.id).await?.running {
            return Ok(false);
        }
        Ok(matches!(
            driver
                .running_capture_policy(&self.record.spec.runtime_class, &self.record.runtime.id)
                .await?,
            CapturePolicy::DeclaredV1 { .. }
        ))
    }

    pub(super) async fn capture_inputs(
        &self,
        policy: &CapturePolicy,
        store: &dyn CheckpointAccess,
        staged: &Path,
    ) -> Result<CaptureInputs> {
        let execution = match policy {
            CapturePolicy::Keep => return Ok(CaptureInputs::Keep),
            CapturePolicy::Independent => return Ok(CaptureInputs::Release),
            CapturePolicy::DeclaredV1 { execution } => execution,
        };
        let references = store.capture_references(staged).await?;
        let [reserved] = references.as_slice() else {
            return Err(Error::Conflict);
        };
        if reserved.storage != store.storage_alias()
            || store.shared_scope() != Some(&reserved.scope)
        {
            return Err(Error::Conflict);
        }
        let path = staged.to_owned();
        let decl = tokio::task::spawn_blocking(move || Declaration::read(&path))
            .await
            .map_err(|e| Error::Unavailable(e.to_string()))??;
        decl.validate(execution, reserved, &self.record.execution_artifacts)
    }

    pub(super) fn rotate_inputs(&mut self, policy: &CaptureInputs) {
        // Omission never authorizes release, especially for uncertain operations.
        if let CaptureInputs::Declared { released, .. } = policy {
            self.record
                .execution_artifacts
                .retain(|a| !released.contains(a));
            self.execution_files
                .retain(|i| !released.contains(&i.artifact));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    const SCOPE: &str = "fs:a6718340-43ac-421e-94a3-1753df70835f";
    const ONE: &str = "85aed200-19ba-47d7-9812-180b7bca411d";
    const TWO: &str = "59fe98f8-6244-478a-9a85-13fca7db06e8";
    const OUT: &str = "6242d504-0524-4ceb-a8f8-7c46b21af510";
    fn artifact(id: &str, size_bytes: u64) -> CheckpointArtifact {
        CheckpointArtifact {
            storage: "shared".into(),
            scope: SCOPE.into(),
            location: id.into(),
            size_bytes,
        }
    }

    #[test]
    fn only_explicit_current_execution_releases_are_authorized() {
        let reserved = artifact(OUT, 0);
        let mut holds = vec![artifact(ONE, 1), artifact(TWO, 1), reserved.clone()];
        let base = json!({"version":1,"execution":"e","scope":SCOPE,"output":OUT,
            "retained":[ONE,OUT],"released":[TWO],"deferred_reclamation":true,"binding":{"anything":1}});
        let verify = |v: serde_json::Value, h: &[CheckpointArtifact]| {
            serde_json::from_value::<Declaration>(v)
                .map_err(|_| Error::Conflict)?
                .validate("e", &reserved, h)
        };
        let mut extended = base.clone();
        extended["hint"] = true.into();
        let checked = verify(extended, &holds).unwrap();
        assert!(checked.keep_output());
        assert!(checked.validate_seal(&artifact(ONE, 1)).is_err());
        assert!(checked.validate_seal(&artifact(OUT, 1)).unwrap());
        assert!(
            matches!(checked,CaptureInputs::Declared{released,..} if released==[artifact(TWO,1)])
        );
        for (k, v) in [
            ("version", json!(2)),
            ("execution", json!("other")),
            ("scope", json!("fs:other")),
            ("output", json!(TWO)),
            ("retained", json!([OUT, OUT])),
            ("released", json!([OUT])),
            ("released", json!([ONE])),
            ("retained", json!(["new"])),
            ("retained", json!(null)),
        ] {
            let mut invalid = base.clone();
            invalid[k] = v;
            assert!(verify(invalid, &holds).is_err(), "{k}");
        }
        let mut empty = base.clone();
        empty["retained"] = json!([]);
        empty["released"] = json!([]);
        assert!(!verify(empty.clone(), &holds).unwrap().keep_output());
        empty.as_object_mut().unwrap().remove("retained");
        assert!(verify(empty, &holds).is_err());
        assert!(verify(base.clone(), &holds[..2]).is_err());
        holds[1].size_bytes = 0;
        assert!(verify(base.clone(), &holds).is_err());
        holds[1] = artifact(TWO, 1);
        holds[1].storage = "other".into();
        assert!(verify(base, &holds).is_err());
    }
}
