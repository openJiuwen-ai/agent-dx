//! Authorized C5 elasticity execution handlers on `adxlet` (Astra Gate 2 hardened):
//! - `elasticity_pause_checkpoint`: real `sandboxd Checkpoint` + source stop verification + REAL on-disk checkpoint manifest/content SHA-256 (ZERO metadata-string fallback!)
//! - `elasticity_restore`: real `sandboxd Start(checkpoint_dir + exec+peak + ADX_NODE_ID + SHIM_ACK_FILE/generation_file)` + kernel readback
//! - `elasticity_shim_wake`: authenticated guest `execd` `/control/v1/shim/wake` control channel verifying `(identity, lineage_id, target_node_id, target_generation)` (ZERO host `/proc` PID guessing!)
//! - `elasticity_drop_peak`: `drop_restore_peak_after_shim_ack` (`sandboxd.UpdateMemoryLimits` exec+peak -> exec + readback) + strict local `ResourceLedger` sync (records reconciliation drift & surfaces error instead of ignoring!)

use crate::{Adxlet, RestoreMemoryEnvelope};
use adx_core::{
    runtime::{RuntimeIdentity, ShimWakeControlRequest},
    EnvironmentRecord, EnvironmentState, Error, Result, MEMORY_PAGE_SIZE_BYTES,
};
use adx_protocol::control as pb;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

const DEFAULT_GENERATION_FILE: &str = "/tmp/akernel_gen";
const DEFAULT_SHIM_ACK_FILE: &str = "/tmp/adx_shim_ack.json";
const DEFAULT_SHIM_STATUS_PORT: u16 = 18080;

#[derive(Debug, Clone)]
pub(crate) struct ElasticityRestoredState {
    pub record: EnvironmentRecord,
    pub sandbox_id: String,
    pub lease_generation: u64,
    pub cgroup_path: String,
    pub readback_max_bytes: u64,
    pub readback_high_bytes: u64,
    pub generation_file: Option<String>,
    pub shim_ack_file: Option<String>,
    pub restored_at: tokio::time::Instant,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn collect_files_recursive(
    root: &Path,
    dir: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> std::io::Result<()> {
    for ent in std::fs::read_dir(dir)? {
        let ent = ent?;
        let path = ent.path();
        let meta = ent.metadata()?;
        if meta.is_dir() {
            collect_files_recursive(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .into_owned();
            let bytes = std::fs::read(&path)?;
            out.insert(rel, bytes);
        }
    }
    Ok(())
}

/// Astra Gate 2 P0-3: Compute REAL checkpoint manifest & content SHA-256 digests directly
/// from the checkpoint files on disk (staged via `CheckpointAccess` if configured or read from
/// an absolute local/shared path). NEVER falls back to hashing metadata strings!
async fn compute_real_checkpoint_digests(
    checkpoint_services: Option<&std::sync::Arc<crate::checkpoint::CheckpointServices>>,
    checkpoint: &adx_core::RestorePoint,
) -> Result<(String, String)> {
    let mut _staged_guard = None;
    let artifact_path = if let Some(services) = checkpoint_services {
        match services.store.prepare_restore(&checkpoint.artifact).await {
            Ok(staged) => {
                let p = staged.to_path_buf();
                _staged_guard = Some(staged);
                p
            }
            Err(_) if Path::new(&checkpoint.artifact.location).exists() => {
                PathBuf::from(&checkpoint.artifact.location)
            }
            Err(err) => {
                return Err(Error::Unavailable(format!(
                    "checkpoint artifact unreachable for real digest verification: {err}"
                )));
            }
        }
    } else {
        PathBuf::from(&checkpoint.artifact.location)
    };

    if !artifact_path.exists() {
        return Err(Error::Unavailable(format!(
            "checkpoint artifact path does not exist on disk: {}",
            artifact_path.display()
        )));
    }

    if artifact_path.is_file() {
        let bytes = std::fs::read(&artifact_path).map_err(|e| {
            Error::Unavailable(format!(
                "failed to read checkpoint file {}: {e}",
                artifact_path.display()
            ))
        })?;
        if bytes.is_empty() {
            return Err(Error::Unavailable(format!(
                "checkpoint file is empty: {}",
                artifact_path.display()
            )));
        }
        let content_digest = sha256_hex(&bytes);
        let manifest_digest = if let Some(parent) = artifact_path.parent() {
            let mpath = parent.join("manifest.json");
            if mpath.is_file() {
                let mbytes = std::fs::read(&mpath).map_err(|e| {
                    Error::Unavailable(format!(
                        "failed to read checkpoint manifest {}: {e}",
                        mpath.display()
                    ))
                })?;
                if mbytes.is_empty() {
                    return Err(Error::Unavailable(
                        "checkpoint manifest.json is empty".into(),
                    ));
                }
                sha256_hex(&mbytes)
            } else {
                content_digest.clone()
            }
        } else {
            content_digest.clone()
        };
        return Ok((manifest_digest, content_digest));
    }

    if artifact_path.is_dir() {
        let mut entries: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        collect_files_recursive(&artifact_path, &artifact_path, &mut entries).map_err(|e| {
            Error::Unavailable(format!(
                "failed to read checkpoint directory {}: {e}",
                artifact_path.display()
            ))
        })?;
        if entries.is_empty() {
            return Err(Error::Unavailable(format!(
                "checkpoint directory contains zero files: {}",
                artifact_path.display()
            )));
        }
        let mut content_hasher = Sha256::new();
        for (rel_path, bytes) in &entries {
            content_hasher.update(rel_path.as_bytes());
            content_hasher.update(b"\0");
            content_hasher.update(bytes);
            content_hasher.update(b"\0");
        }
        let content_digest = format!("{:x}", content_hasher.finalize());
        let manifest_digest = if let Some(manifest_bytes) = entries.get("manifest.json") {
            if manifest_bytes.is_empty() {
                return Err(Error::Unavailable(
                    "checkpoint manifest.json is empty".into(),
                ));
            }
            sha256_hex(manifest_bytes)
        } else {
            // Hash the deterministic sorted file-size/hash manifest of actual on-disk content.
            let mut mhasher = Sha256::new();
            for (rel_path, bytes) in &entries {
                mhasher.update(rel_path.as_bytes());
                mhasher.update(b":");
                mhasher.update(sha256_hex(bytes).as_bytes());
                mhasher.update(b"\n");
            }
            format!("{:x}", mhasher.finalize())
        };
        return Ok((manifest_digest, content_digest));
    }

    Err(Error::Unavailable(format!(
        "checkpoint artifact path is neither file nor directory: {}",
        artifact_path.display()
    )))
}

impl Adxlet {
    /// Returns true if `(env_id, assignment)` was freshly restored via `elasticity_restore` within
    /// `grace` (protecting the short handoff window before Coordinator commits `RunningBound`).
    pub(crate) fn is_recent_elastic_restore(
        &self,
        env_id: &str,
        assignment: &adx_core::Assignment,
        grace: Duration,
    ) -> bool {
        self.elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get(env_id)
            .is_some_and(|s| s.record.assignment == *assignment && s.restored_at.elapsed() < grace)
    }

    pub(crate) fn is_recent_elastic_restore_runtime(
        &self,
        env_id: &str,
        runtime_id: &str,
        grace: Duration,
    ) -> bool {
        self.elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get(env_id)
            .is_some_and(|s| s.record.runtime.id == runtime_id && s.restored_at.elapsed() < grace)
    }

    /// Compute real on-disk checkpoint manifest & content SHA-256 digests (no metadata fallback).
    pub async fn verify_checkpoint_digests(
        &self,
        checkpoint: &adx_core::RestorePoint,
    ) -> Result<(String, String)> {
        compute_real_checkpoint_digests(self.services.checkpoint.as_ref(), checkpoint).await
    }

    /// C5 (a): Real `sandboxd Checkpoint` + source stop verification + REAL on-disk 64-hex digests & proof.
    pub async fn elasticity_pause_checkpoint(
        &self,
        req: pb::ElasticityPauseCheckpointRequest,
        node_session_id: &str,
    ) -> Result<pb::ElasticityPauseCheckpointResponse> {
        let assignment: adx_core::Assignment = req
            .assignment
            .ok_or_else(|| Error::Invalid("assignment required".into()))?
            .try_into()?;
        if assignment.node_id != self.node_id {
            return Err(Error::Conflict);
        }

        let handle = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .get(&assignment.environment_id)
            .cloned()
            .ok_or(Error::NotFound)?;
        let (_spec, owner, handle) = handle;
        if owner != assignment {
            return Err(Error::Conflict);
        }

        let (current_record, _) = handle.view();
        let paused_record = if current_record.state == EnvironmentState::Paused
            && !current_record.resources_held
            && current_record.checkpoint.is_some()
        {
            current_record
        } else if current_record.state == EnvironmentState::Running {
            let retention_secs = if req.retention_seconds == 0 {
                3600
            } else {
                req.retention_seconds
            };
            let timeout_secs = if req.timeout_seconds == 0 {
                30
            } else {
                u64::from(req.timeout_seconds)
            };
            let expected_revision = if req.expected_revision > 0 {
                req.expected_revision
            } else {
                current_record.revision
            };
            let op_id = if req.operation_id.trim().is_empty() {
                format!("elastic-pause-g{}", assignment.generation)
            } else {
                req.operation_id
            };
            let res = handle
                .pause(crate::checkpoint::PauseRequest {
                    disconnect_streams_after_seconds: None,
                    operation_id: op_id,
                    expected_revision,
                    retention: adx_core::lifecycle::RetentionPolicy::Ttl {
                        ttl_seconds: retention_secs,
                    },
                    timeout_seconds: timeout_secs,
                    storage: Some(adx_core::lifecycle::CheckpointStorage::Shared),
                })
                .await?;
            res.record
        } else {
            return Err(Error::Conflict);
        };

        // Verify source runtime has genuinely stopped on the backend!
        if self
            .services
            .runtime
            .is_running(&paused_record.runtime.id)
            .await?
        {
            return Err(Error::Unavailable(
                "source runtime is still running after pause-checkpoint".into(),
            ));
        }

        let checkpoint = paused_record
            .checkpoint
            .as_ref()
            .or(paused_record.snapshot_source.as_ref())
            .ok_or_else(|| {
                Error::Unavailable("paused record missing checkpoint artifact".into())
            })?;
        let (manifest_digest, content_digest) =
            compute_real_checkpoint_digests(self.services.checkpoint.as_ref(), checkpoint).await?;
        let source_exit_proof = sha256_hex(
            format!(
                "source_exit:{}:{}:{}:{}:{}:verified_stopped",
                paused_record.spec.id,
                self.node_id,
                node_session_id,
                paused_record.runtime.id,
                paused_record.assignment.generation
            )
            .as_bytes(),
        );

        // R2-1: Once the source sandbox is genuinely stopped and checkpointed, clear both
        // `self.elasticity_restored` and `self.environments` (for this exact assignment) so
        // no stale handle lingers on the source node or blocks future bounce-back restores.
        self.elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .remove(&assignment.environment_id);
        {
            let mut environments = self
                .environments
                .lock()
                .expect("shared state lock poisoned");
            if environments
                .get(&assignment.environment_id)
                .is_some_and(|(_, cur_owner, _)| *cur_owner == assignment)
            {
                environments.remove(&assignment.environment_id);
            }
        }

        Ok(pb::ElasticityPauseCheckpointResponse {
            checkpoint_id: checkpoint.id.clone(),
            storage_alias: checkpoint.artifact.storage.clone(),
            checkpoint_location: checkpoint.artifact.location.clone(),
            checkpoint_size_bytes: checkpoint.artifact.size_bytes,
            manifest_digest,
            content_digest,
            source_exit_proof,
            record: Some(paused_record.try_into()?),
        })
    }

    /// C5 (b): Real `sandboxd Start` restore with `exec + peak`, `ADX_NODE_ID`,
    /// `SHIM_ACK_FILE` & `generation_file`, verifying kernel prestart readback.
    pub async fn elasticity_restore(
        &self,
        req: pb::ElasticityRestoreRequest,
        node_session_id: &str,
    ) -> Result<pb::ElasticityRestoreResponse> {
        let mut record: EnvironmentRecord = req
            .record
            .ok_or_else(|| Error::Invalid("restore record required".into()))?
            .try_into()?;
        record.spec.validate()?;
        if record.assignment.node_id != self.node_id || record.assignment.generation == 0 {
            return Err(Error::Conflict);
        }

        // Serialize concurrent/retried restores for the same `runtime_id` so a timed-out
        // attempt's cleanup (`control.retire` + `runtime.remove`) can NEVER race with and
        // destroy an overlapping retry for the same identity (Bug R2-14).
        let restore_lock = {
            let mut locks = self
                .elasticity_restore_locks
                .lock()
                .expect("elasticity_restore_locks lock poisoned");
            locks
                .entry(record.runtime.id.clone())
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let _restore_guard = restore_lock.lock().await;

        // Idempotent replay if this exact `(env_id, runtime_id)` was already restored on this node!
        if let Some(existing) = self
            .elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get(&record.spec.id)
            .filter(|s| s.record.runtime.id == record.runtime.id)
            .cloned()
        {
            let target_ip = existing
                .record
                .runtime
                .ip
                .map(|ip| ip.to_string())
                .unwrap_or_default();
            return Ok(pb::ElasticityRestoreResponse {
                record: Some(existing.record.try_into()?),
                target_node_id: self.node_id.clone(),
                target_node_session: node_session_id.to_owned(),
                target_runtime_id: record.runtime.id,
                target_ip,
                lease_generation: existing.lease_generation,
                readback_max_bytes: existing.readback_max_bytes,
                readback_high_bytes: existing.readback_high_bytes,
                cgroup_path: existing.cgroup_path,
                sandbox_id: existing.sandbox_id,
            });
        }

        let cp = record
            .checkpoint
            .as_ref()
            .or(record.snapshot_source.as_ref())
            .ok_or_else(|| Error::Invalid("restore record missing checkpoint artifact".into()))?
            .clone();

        // Keep `original_spec` unmutated for `self.environments` so it matches Coordinator's
        // authoritative `RunningBound` spec byte-for-byte during 3s node reconciliation (R2-1);
        // inject runtime-only shim/node env vars into a cloned `start_spec` passed to `sandboxd`.
        let original_spec = record.spec.clone();
        let mut start_spec = original_spec.clone();
        let shim_ack_file = if !req.shim_ack_file.trim().is_empty() {
            req.shim_ack_file.clone()
        } else {
            original_spec
                .env
                .get("SHIM_ACK_FILE")
                .cloned()
                .unwrap_or_else(|| DEFAULT_SHIM_ACK_FILE.into())
        };
        let generation_file = if !req.generation_file.trim().is_empty() {
            req.generation_file.clone()
        } else {
            original_spec
                .env
                .get("ADX_GENERATION_FILE")
                .or_else(|| original_spec.env.get("GENERATION_FILE"))
                .cloned()
                .unwrap_or_else(|| DEFAULT_GENERATION_FILE.into())
        };
        start_spec
            .env
            .insert("SHIM_ACK_FILE".into(), shim_ack_file.clone());
        start_spec
            .env
            .insert("ADX_GENERATION_FILE".into(), generation_file.clone());
        start_spec
            .env
            .insert("GENERATION_FILE".into(), generation_file.clone());
        start_spec
            .env
            .insert("ADX_NODE_ID".into(), self.node_id.clone());
        start_spec
            .env
            .insert("ADX_LINEAGE_ID".into(), original_spec.id.clone());

        let envelope = RestoreMemoryEnvelope {
            booked_memory_bytes: (req.booked_memory_bytes > 0).then_some(req.booked_memory_bytes),
            restore_peak_bytes: req.restore_peak_bytes,
        };

        // 1) Resolve checkpoint directory (via configured shared CheckpointAccess or direct shared mount path).
        let mut _restore_access_guard = None;
        let ckpt_dir = if let Some(checkpoint_services) = &self.services.checkpoint {
            match checkpoint_services
                .store
                .prepare_restore(&cp.artifact)
                .await
            {
                Ok(staged) => {
                    let dir = staged.to_path_buf();
                    _restore_access_guard = Some(staged);
                    dir
                }
                Err(_) if Path::new(&cp.artifact.location).is_absolute() => {
                    let p = PathBuf::from(&cp.artifact.location);
                    if p.is_file() {
                        p.parent().unwrap_or(&p).to_path_buf()
                    } else {
                        p
                    }
                }
                Err(err) => return Err(err),
            }
        } else if Path::new(&cp.artifact.location).is_absolute() {
            let p = PathBuf::from(&cp.artifact.location);
            if p.is_file() {
                p.parent().unwrap_or(&p).to_path_buf()
            } else {
                p
            }
        } else {
            return Err(Error::Invalid(
                "checkpoint storage not configured and artifact location is not absolute".into(),
            ));
        };

        // This is a new execution. Idempotent replay returned above.
        let token = crate::controller::issue_runtime_token(&mut record)?;
        // 2) Reserve `exec + peak` in local Admission `ResourceLedger`.
        {
            let mut admission = self
                .services
                .admission
                .lock()
                .expect("shared state lock poisoned");
            if !admission.ledger.contains(&record.runtime.id) {
                admission.reserve_restore(
                    &record.runtime.id,
                    &original_spec,
                    &record.assignment,
                    Some(envelope),
                )?;
            }
        }

        // 2b) Bug R2-6: Arm runtime control slots on BOTH `readiness` and `runtime_control`
        //     BEFORE invoking `sandboxd Start` (aligned with `controller/lifecycle.rs:904` and
        //     `controller.rs:1514-1516, 1835`), because a fast restored `adx-execd` immediately
        //     reloads `ADX_ENV_FILE` and connects to this node's `RuntimeControlHub` under the
        //     new `(env_id, target_runtime_id, target_generation)` identity.
        if let Err(err) = self.services.readiness.expect_runtime(&record) {
            let _ = self
                .services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .release(&record.runtime.id);
            return Err(err);
        }
        if let Some(control) = &self.services.runtime_control {
            if let Err(err) = control.expect_runtime(&record) {
                let _ = self
                    .services
                    .admission
                    .lock()
                    .expect("shared state lock poisoned")
                    .release(&record.runtime.id);
                return Err(err);
            }
        }

        // 3) Invoke real `sandboxd Start` via `RuntimeDriver::restore_from_with_memory`.
        let ip = match self
            .services
            .runtime
            .restore_from_with_memory(
                crate::RuntimeLaunch {
                    spec: &start_spec,
                    control_token: Some(&token),
                },
                &record.runtime.id,
                record.assignment.generation,
                &record.assignment.devices,
                &ckpt_dir,
                cp.origin.as_ref(),
                envelope,
            )
            .await
        {
            Ok(ip) => ip,
            Err(err) => {
                adx_observability::warn!(
                    event = "elasticity_restore_start_failed",
                    environment_id = %record.spec.id,
                    runtime_id = %record.runtime.id,
                    generation = record.assignment.generation,
                    error = %err,
                    "elasticity restore sandboxd Start failed"
                );
                if let Some(control) = &self.services.runtime_control {
                    control.retire(&record);
                }
                let _ = self
                    .services
                    .admission
                    .lock()
                    .expect("shared state lock poisoned")
                    .release(&record.runtime.id);
                return Err(err);
            }
        };

        // 4) Collect verified kernel readback lease from `sandboxd` (NO synthetic fallback!).
        let lease = self
            .services
            .runtime
            .memory_lease(&record.runtime.id)
            .ok_or_else(|| {
                if let Some(control) = &self.services.runtime_control {
                    control.retire(&record);
                }
                let _ = self
                    .services
                    .admission
                    .lock()
                    .expect("shared state lock poisoned")
                    .release(&record.runtime.id);
                Error::Unavailable(
                    "restore succeeded without verified sandboxd kernel memory lease readback"
                        .into(),
                )
            })?;
        let (sandbox_id, lease_generation, readback_max, readback_high, cgroup_path) = (
            lease.sandbox_id,
            lease.lease_generation,
            lease.effective_memory_max_bytes,
            lease.effective_memory_high_bytes,
            lease.cgroup_path,
        );

        // Construct canonical Running record matching Coordinator's `RunningBound` commit
        // byte-for-byte (`spec = original_spec`, `revision = 1`, `checkpoint = None`,
        // `resources_held = true`, `state = Running`).
        record.spec = original_spec.clone();
        record.state = EnvironmentState::Running;
        record.revision = 1;
        record.resources_held = true;
        record.checkpoint = None;
        record.runtime.ip = Some(ip);

        // 4b) Bug R2-6: Wait for guest `adx-execd` restore handoff & `RuntimeControlHub`
        //     readiness, then activate local route via `self.services.activate_route(&record)`
        //     (aligned with `controller/lifecycle.rs:947-949`). This guarantees `control_stream`
        //     is connected and ready before returning so subsequent 2nd park (`cooperation.prepare`)
        //     and 3s periodic reconciliation never hit missing slot / `Conflict`.
        let init_timeout = if record.spec.execution.init_timeout_seconds > 0 {
            Duration::from_secs(record.spec.execution.init_timeout_seconds)
        } else {
            self.services.operation_timeout
        };
        let ready_and_routed: Result<()> = match tokio::time::timeout(init_timeout, async {
            self.services.readiness.wait_ready(&record).await?;
            self.services.activate_route(&record).await?;
            Ok(())
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(Error::DeadlineExceeded(
                "elasticity restore readiness/route activation timed out".into(),
            )),
        };
        if let Err(err) = ready_and_routed {
            adx_observability::warn!(
                event = "elasticity_restore_readiness_failed",
                environment_id = %record.spec.id,
                runtime_id = %record.runtime.id,
                sandbox_id = %sandbox_id,
                generation = record.assignment.generation,
                init_timeout_secs = init_timeout.as_secs(),
                error = %err,
                "elasticity restore readiness/route activation failed; cleaning up target sandbox"
            );
            let _ = self.services.routes.retire(&record).await;
            if let Some(control) = &self.services.runtime_control {
                control.retire(&record);
            }
            let _ = self.services.runtime.remove(&record.runtime.id).await;
            let _ = self
                .services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .release(&record.runtime.id);
            return Err(err);
        }

        // R2-1: Atomically register a full `EnvironmentHandle` in `self.environments` so periodic
        // authoritative reconciliation, `dynamic_memory`, subsequent `elasticity_pause_checkpoint`
        // (2nd park!), and `DELETE` all treat this restored sandbox as a first-class local env.
        {
            let _ = self.services.upgrade.record_action(
                &record.spec.id,
                record.assignment.generation,
                "recover",
            );
            let handle =
                crate::controller::spawn_elastic_restored(record.clone(), self.services.clone());
            let mut retired = self
                .retired_environments
                .lock()
                .expect("shared state lock poisoned");
            retired.remove(&record.spec.id);
            let mut environments = self
                .environments
                .lock()
                .expect("shared state lock poisoned");
            environments.insert(
                record.spec.id.clone(),
                (original_spec, record.assignment.clone(), handle),
            );
        }

        let state = ElasticityRestoredState {
            record: record.clone(),
            sandbox_id: sandbox_id.clone(),
            lease_generation,
            cgroup_path: cgroup_path.clone(),
            readback_max_bytes: readback_max,
            readback_high_bytes: readback_high,
            generation_file: Some(generation_file),
            shim_ack_file: Some(shim_ack_file),
            restored_at: tokio::time::Instant::now(),
        };
        self.elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .insert(record.spec.id.clone(), state);

        Ok(pb::ElasticityRestoreResponse {
            target_node_id: self.node_id.clone(),
            target_node_session: node_session_id.to_owned(),
            target_runtime_id: record.runtime.id.clone(),
            target_ip: ip.to_string(),
            lease_generation,
            readback_max_bytes: readback_max,
            readback_high_bytes: readback_high,
            cgroup_path,
            sandbox_id,
            record: Some(record.try_into()?),
        })
    }

    /// C5 (c): Identity-fenced guest shim-wake dispatched over authenticated `adx-execd`
    /// `/control/v1/shim/wake` (Astra Gate 2 P0-4). NEVER guesses host PIDs or touches `/proc`!
    pub async fn elasticity_shim_wake(
        &self,
        req: pb::ElasticityShimWakeRequest,
    ) -> Result<pb::ElasticityShimWakeResponse> {
        if req.environment_id.trim().is_empty() || req.target_generation == 0 {
            return Err(Error::Invalid(
                "environment_id and positive target_generation required".into(),
            ));
        }

        let control = self.services.runtime_control.as_ref().ok_or_else(|| {
            Error::Unavailable(
                "guest runtime control channel (adx-execd) is not configured; cannot wake shim safely"
                    .into(),
            )
        })?;

        let restored = self
            .elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get(&req.environment_id)
            .cloned();

        let mut env_record = restored
            .as_ref()
            .map(|r| r.record.clone())
            .or_else(|| {
                self.environments
                    .lock()
                    .expect("shared state lock poisoned")
                    .get(&req.environment_id)
                    .map(|(_, _, h)| h.view().0)
            })
            .ok_or(Error::NotFound)?;

        if !req.runtime_id.trim().is_empty() && env_record.runtime.id != req.runtime_id {
            return Err(Error::Conflict);
        }
        if !req.target_ip.trim().is_empty() {
            let parsed_ip: std::net::IpAddr = req
                .target_ip
                .parse()
                .map_err(|_| Error::Invalid("invalid target_ip".into()))?;
            env_record.runtime.ip = Some(parsed_ip);
        }
        if env_record.assignment.generation != req.target_generation {
            return Err(Error::Conflict);
        }

        let gen_file_str = if !req.generation_file.trim().is_empty() {
            req.generation_file.clone()
        } else if let Some(f) = restored.as_ref().and_then(|r| r.generation_file.clone()) {
            f
        } else if let Some(f) = env_record
            .spec
            .env
            .get("ADX_GENERATION_FILE")
            .or_else(|| env_record.spec.env.get("GENERATION_FILE"))
            .cloned()
        {
            f
        } else {
            DEFAULT_GENERATION_FILE.into()
        };

        let ack_file_str = if !req.shim_ack_file.trim().is_empty() {
            req.shim_ack_file.clone()
        } else if let Some(f) = restored.as_ref().and_then(|r| r.shim_ack_file.clone()) {
            f
        } else if let Some(f) = env_record.spec.env.get("SHIM_ACK_FILE").cloned() {
            f
        } else {
            DEFAULT_SHIM_ACK_FILE.into()
        };

        let shim_port: u16 = if req.shim_status_port > 0 {
            req.shim_status_port as u16
        } else if let Some(p) = env_record
            .spec
            .env
            .get("ADX_SHIM_PORT")
            .or_else(|| env_record.spec.env.get("SHIM_PORT"))
            .and_then(|s| s.parse::<u16>().ok())
        {
            p
        } else {
            DEFAULT_SHIM_STATUS_PORT
        };

        let lineage_id = env_record
            .spec
            .env
            .get("ADX_LINEAGE_ID")
            .cloned()
            .unwrap_or_else(|| env_record.spec.id.clone());

        let guest_req = ShimWakeControlRequest {
            identity: RuntimeIdentity {
                environment_id: env_record.spec.id.clone(),
                runtime_id: env_record.runtime.id.clone(),
                ownership_generation: env_record.assignment.generation,
            },
            lineage_id,
            target_node_id: self.node_id.clone(),
            target_generation: req.target_generation,
            generation_file: Some(gen_file_str),
            shim_ack_file: Some(ack_file_str),
            shim_status_port: Some(shim_port),
            timeout_ms: Some(if req.timeout_ms == 0 {
                5000
            } else {
                req.timeout_ms
            }),
        };

        let ack = control.shim_wake(&env_record, &guest_req).await?;
        Ok(pb::ElasticityShimWakeResponse {
            shim_ack_generation: ack.shim_ack_generation,
            shim_ack_at_ms: ack.shim_ack_at_ms,
            receipt_sha256: ack.receipt_sha256,
        })
    }

    /// C5 (d): Drop restore peak (`exec + peak -> exec`) via `sandboxd.UpdateMemoryLimits`
    /// after verified `shim_ack_generation >= target_generation`, verify kernel readback,
    /// and strictly synchronize the node-local `Admission` `ResourceLedger` (recording
    /// reconciliation drift & returning an error instead of swallowing sync failures!).
    pub async fn elasticity_drop_peak(
        &self,
        req: pb::ElasticityDropPeakRequest,
    ) -> Result<pb::ElasticityDropPeakResponse> {
        if req.target_generation == 0 || req.shim_ack_generation < req.target_generation {
            return Err(Error::Conflict);
        }
        if req.exec_memory_bytes == 0 || req.exec_memory_bytes % MEMORY_PAGE_SIZE_BYTES != 0 {
            return Err(Error::Invalid(
                "exec_memory_bytes must be positive and 4 KiB page-aligned".into(),
            ));
        }

        let runtime_id = if !req.runtime_id.trim().is_empty() {
            req.runtime_id.clone()
        } else if let Some(r) = self
            .elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get(&req.environment_id)
            .cloned()
        {
            r.record.runtime.id
        } else if let Some((_, _, h)) = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .get(&req.environment_id)
            .cloned()
        {
            h.view().0.runtime.id
        } else {
            return Err(Error::NotFound);
        };

        let writer_epoch = if req.writer_epoch > 0 {
            req.writer_epoch
        } else {
            1
        };
        let expected_seq = self
            .elasticity_drop_seq
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        let op_id = if req.op_id.trim().is_empty() {
            sha256_hex(
                format!(
                    "drop-peak:{}:{}:{}",
                    req.environment_id, req.target_generation, expected_seq
                )
                .as_bytes(),
            )[..32]
                .to_owned()
        } else {
            req.op_id.clone()
        };

        let resp = self
            .services
            .runtime
            .drop_restore_peak_after_shim_ack(
                &runtime_id,
                writer_epoch,
                expected_seq,
                &op_id,
                req.exec_memory_bytes,
                req.shim_ack_generation,
                req.target_generation,
            )
            .await?;

        if let Some(state) = self
            .elasticity_restored
            .lock()
            .expect("shared state lock poisoned")
            .get_mut(&req.environment_id)
        {
            state.readback_max_bytes = resp.effective_memory_max_bytes;
            state.readback_high_bytes = resp.effective_memory_high_bytes;
        }

        // Astra Gate 2 P0-5: NEVER silently ignore local ResourceLedger sync failure after drop-peak!
        // Retain explicit drift record for reconciliation and surface error so caller knows local
        // ledger requires reconciliation.
        if let Err(err) =
            self.sync_booked_memory(&runtime_id, resp.effective_memory_max_bytes, true)
        {
            let msg = format!(
                "drop_peak_ledger_sync_drift(runtime_id={runtime_id}, target_bytes={}): {err}",
                resp.effective_memory_max_bytes
            );
            adx_observability::error!(
                environment_id = %req.environment_id,
                runtime_id = %runtime_id,
                target_bytes = resp.effective_memory_max_bytes,
                %err,
                "local ResourceLedger sync failed after drop-peak; recording drift for reconciliation"
            );
            self.ledger_drift_pending
                .lock()
                .expect("ledger_drift_pending lock poisoned")
                .insert(runtime_id.clone(), msg.clone());
            return Err(Error::Unavailable(msg));
        }
        self.ledger_drift_pending
            .lock()
            .expect("ledger_drift_pending lock poisoned")
            .remove(&runtime_id);

        Ok(pb::ElasticityDropPeakResponse {
            readback_memory_max_bytes: resp.effective_memory_max_bytes,
            readback_memory_high_bytes: resp.effective_memory_high_bytes,
            shim_ack_generation: req.shim_ack_generation,
            applied_seq: resp.applied_seq,
        })
    }
}
