//! Reusable snapshot metadata. References are durable identities, not counters.
use crate::{CheckpointArtifact, EnvironmentSpec, Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    time::{SystemTime, UNIX_EPOCH},
};

/// Marks a rejected acquire that may be retried after rereading Catalog and the Binding.
pub const ADMISSION_STALE_HEADER: &str = "adx-snapshot-admission-stale";

/// Stable capture identity scoped to tenant, Environment and operation.
/// Names are excluded so retries with changed arguments conflict instead of duplicating captures.
pub fn snapshot_id(tenant: &str, environment: &str, operation: &str) -> Result<String> {
    let identity = serde_json::to_vec(&(tenant, environment, operation))
        .map_err(|_| Error::Invalid("invalid snapshot capture identity".into()))?;
    Ok(format!("snapshot-{:x}", Sha256::digest(identity)))
}

/// Reusable captures share storage and restore semantics regardless of preparation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotKind {
    #[default]
    Regular,
    Golden,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotState {
    Ready,
    Deleting,
    Deleted,
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reference {
    AgentTemplate {
        name: String,
        version: String,
    },
    AgentBinding {
        binding_id: String,
        environment_id: String,
    },
    Restore {
        environment_id: String,
    },
    Template {
        node_id: String,
        template_id: String,
    },
}
impl Reference {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::AgentTemplate { name, version } if valid_agent_id(name) && valid_id(version) => {
                Ok(())
            }
            Self::AgentBinding {
                binding_id,
                environment_id,
            } if valid_agent_id(binding_id) && valid_id(environment_id) => Ok(()),
            Self::Restore { environment_id } if valid_id(environment_id) => Ok(()),
            Self::Template {
                node_id,
                template_id,
            } if valid_id(node_id) && valid_id(template_id) => Ok(()),
            _ => Err(Error::Invalid("invalid snapshot reference".into())),
        }
    }
}
fn is_zero(revision: &u64) -> bool {
    *revision == 0
}

fn valid_agent_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_AGENT_OWNER_ID_BYTES && !id.chars().any(char::is_control)
}
/// Byte limit shared with Agent's template names and Binding IDs.
pub const MAX_AGENT_OWNER_ID_BYTES: usize = 512;

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Captured Execd capability, never an authentication assertion.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub supports_source_ip_control: bool,
    #[serde(
        default,
        skip_serializing_if = "crate::checkpoint::CaptureMode::is_full"
    )]
    pub mode: crate::checkpoint::CaptureMode,
    pub id: String,
    pub names: Vec<String>,
    #[serde(default)]
    pub kind: SnapshotKind,
    /// Capture creation time, or zero when reading metadata written before it was recorded.
    #[serde(default)]
    pub created_at_unix_ms: u64,
    /// Coordinator-owned family provenance; omitted by node wire protocols.
    #[serde(default)]
    pub preparation_template_id: Option<String>,
    pub template: EnvironmentSpec,
    /// A retired recipe cannot admit new owners. An already committed Binding may still restore.
    #[serde(default)]
    pub agent_retiring: bool,
    /// Acquisitions observed before this revision may belong to a deleted allocation.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub agent_admission_revision: u64,
    pub source_node_id: String,
    pub source_runtime_id: String,
    /// Actual capture dependencies. Older snapshots predate this evidence.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub recovery_profile: std::collections::BTreeMap<String, String>,
    /// A verified capture contract permits withdrawal while durable holds fence GC.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferred_reclamation: bool,
    pub artifact: CheckpointArtifact,
    pub revision: u64,
    pub state: SnapshotState,
    pub references: BTreeSet<Reference>,
}
impl Snapshot {
    pub fn new(
        id: String,
        names: Vec<String>,
        template: EnvironmentSpec,
        source_node_id: String,
        source_runtime_id: String,
        artifact: CheckpointArtifact,
    ) -> Result<Self> {
        Self::new_with_kind(
            SnapshotKind::Regular,
            id,
            names,
            template,
            source_node_id,
            source_runtime_id,
            artifact,
        )
    }

    /// Create a reusable capture with its trusted preparation kind and fixed creation time.
    /// Returns an invalid-input error for invalid metadata, or unavailable if the clock
    /// cannot be represented as UNIX milliseconds.
    pub fn new_with_kind(
        kind: SnapshotKind,
        id: String,
        names: Vec<String>,
        mut template: EnvironmentSpec,
        source_node_id: String,
        source_runtime_id: String,
        artifact: CheckpointArtifact,
    ) -> Result<Self> {
        // Inline access configuration belongs to one environment's lifetime and
        // is never copied into reusable snapshot metadata.
        template.access = None;
        let created_at_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|duration| u64::try_from(duration.as_millis()).ok())
            .ok_or_else(|| Error::Unavailable("snapshot capture clock unavailable".into()))?;
        let s = Self {
            mode: Default::default(),
            id,
            names,
            kind,
            created_at_unix_ms,
            preparation_template_id: None,
            agent_retiring: false,
            agent_admission_revision: 0,
            template,
            source_node_id,
            source_runtime_id,
            artifact,
            supports_source_ip_control: false,
            recovery_profile: Default::default(),
            deferred_reclamation: false,
            revision: 1,
            state: SnapshotState::Ready,
            references: BTreeSet::new(),
        };
        s.validate()?;
        Ok(s)
    }
    pub fn validate(&self) -> Result<()> {
        self.template.validate()?;
        if self.kind == SnapshotKind::Golden
            && self.mode == crate::checkpoint::CaptureMode::Filesystem
        {
            return Err(Error::Invalid(
                "golden snapshots require full capture".into(),
            ));
        }
        if !valid_id(&self.id)
            || !valid_id(&self.source_node_id)
            || !valid_id(&self.source_runtime_id)
            || self.preparation_template_id.as_ref().is_some_and(|id| {
                !crate::snapshot_preparation::valid_preparation_id(id)
                    || self.kind != SnapshotKind::Golden
            })
            || self.revision == 0
            || self.artifact.storage.is_empty()
            || self.artifact.location.is_empty()
            || self.artifact.size_bytes == 0
            || (self.deferred_reclamation && !self.supports_deferred_reclamation())
            || self.names.len() > 16
            || self.names.iter().any(|n| !valid_id(n))
            || self.names.iter().collect::<BTreeSet<_>>().len() != self.names.len()
            || (self.agent_retiring && self.kind != SnapshotKind::Golden)
            || self.agent_admission_revision > self.revision
            || (self.state == SnapshotState::Deleted && !self.references.is_empty())
        {
            return Err(Error::Invalid("invalid reusable snapshot".into()));
        }
        for r in &self.references {
            r.validate()?;
        }
        Ok(())
    }
    pub fn origin(&self) -> Result<crate::runtime::RuntimeIdentity> {
        let suffix = self
            .source_runtime_id
            .strip_prefix(&format!("{}-", self.template.id))
            .ok_or(Error::Conflict)?;
        let generation = suffix
            .split("-r")
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|g| *g > 0)
            .ok_or(Error::Conflict)?;
        if !crate::valid_runtime_id(&self.template.id, generation, &self.source_runtime_id) {
            return Err(Error::Conflict);
        }
        Ok(crate::runtime::RuntimeIdentity {
            environment_id: self.template.id.clone(),
            runtime_id: self.source_runtime_id.clone(),
            ownership_generation: generation,
        })
    }
    pub fn collectable(&self) -> bool {
        self.state == SnapshotState::Deleting && self.references.is_empty()
    }
    fn advance(&mut self) -> Result<()> {
        self.revision = self.revision.checked_add(1).ok_or(Error::Conflict)?;
        Ok(())
    }
    pub fn acquire(&mut self, tenant: &str, reference: Reference) -> Result<()> {
        self.authorize(tenant)?;
        reference.validate()?;
        if self.references.contains(&reference) {
            return Ok(());
        }
        if self.state != SnapshotState::Ready {
            return Err(Error::Conflict);
        }
        if self.agent_retiring {
            match &reference {
                Reference::Restore { environment_id } if self.references.iter().any(|owner|
                    matches!(owner, Reference::AgentBinding { environment_id: pinned, .. } if pinned == environment_id)) => {}
                _ => return Err(Error::Conflict),
            }
        }
        if matches!(
            &reference,
            Reference::AgentTemplate { .. } | Reference::AgentBinding { .. }
        ) && self.kind != SnapshotKind::Golden
        {
            return Err(Error::Conflict);
        }
        self.advance()?;
        self.references.insert(reference);
        Ok(())
    }
    /// Admit independent owners using their observed revision unless allocation cleanup
    /// has since invalidated it. Existing ownership is idempotent across revisions.
    pub fn acquire_agent_binding(
        &mut self,
        tenant: &str,
        owner: Reference,
        observed: u64,
    ) -> Result<()> {
        self.authorize(tenant)?;
        if self.state == SnapshotState::Ready
            && !self.agent_retiring
            && !self.references.contains(&owner)
            && !(self.agent_admission_revision.max(1)..=self.revision).contains(&observed)
        {
            return Err(Error::SnapshotAdmissionStale);
        }
        self.acquire(tenant, owner)
    }

    /// Invalidate any in-flight acquire that observed the revision before its Binding
    /// entered deletion, including a request that has not reached Catalog yet.
    pub fn cancel_pending(&mut self, reference: &Reference, revision: u64) -> Result<()> {
        reference.validate()?;
        if !matches!(reference, Reference::AgentBinding { .. }) {
            return Err(Error::Invalid("pending Binding owner required".into()));
        }
        if self.references.contains(reference) {
            return self.release(reference);
        }
        if self.kind == SnapshotKind::Golden
            && self.state == SnapshotState::Ready
            && (self.agent_admission_revision.max(1)..=self.revision).contains(&revision)
        {
            self.advance()?;
            self.agent_admission_revision = self.revision;
        }
        Ok(())
    }
    pub fn release(&mut self, reference: &Reference) -> Result<()> {
        reference.validate()?;
        if self.references.contains(reference) {
            self.advance()?;
            self.references.remove(reference);
            if matches!(reference, Reference::AgentBinding { .. }) {
                self.agent_admission_revision = self.revision;
            }
            self.schedule_retired_collection();
        }
        Ok(())
    }
    /// Atomically withdraw every recipe for this Golden and close new Agent allocations.
    /// Returns a conflict for regular snapshots. Existing Binding owners remain until released.
    pub fn begin_agent_retirement(&mut self, tenant: &str) -> Result<()> {
        self.authorize(tenant)?;
        if self.kind != SnapshotKind::Golden {
            return Err(Error::Conflict);
        }
        if self.state == SnapshotState::Ready && !self.agent_retiring {
            self.advance()?;
            self.agent_retiring = true;
            self.references
                .retain(|owner| !matches!(owner, Reference::AgentTemplate { .. }));
        }
        self.schedule_retired_collection();
        Ok(())
    }
    fn schedule_retired_collection(&mut self) {
        if self.agent_retiring && self.state == SnapshotState::Ready && self.references.is_empty() {
            self.state = SnapshotState::Deleting;
        }
    }
    fn supports_deferred_reclamation(&self) -> bool {
        let canonical = |id: &str| {
            uuid::Uuid::parse_str(id)
                .is_ok_and(|uuid| !uuid.is_nil() && uuid.hyphenated().to_string() == id)
        };
        self.kind == SnapshotKind::Regular
            && !self.artifact.storage.is_empty()
            && self.artifact.storage != "local"
            && self
                .artifact
                .scope
                .strip_prefix("fs:")
                .is_some_and(canonical)
            && canonical(&self.artifact.location)
    }

    /// Public withdrawal never bypasses template ownership or physical GC.
    /// Existing records and drivers without an explicit contract default to false.
    pub fn can_defer_reclamation(&self) -> bool {
        self.deferred_reclamation
            && self.supports_deferred_reclamation()
            && self
                .references
                .iter()
                .all(|owner| matches!(owner, Reference::Restore { .. }))
    }

    pub fn delete(&mut self, tenant: &str) -> Result<()> {
        self.authorize(tenant)?;
        if self.state == SnapshotState::Ready {
            if !self.references.is_empty() && !self.can_defer_reclamation() {
                return Err(Error::SnapshotInUse {
                    sandbox_ids: self
                        .references
                        .iter()
                        .filter_map(|r| match r {
                            Reference::Restore { environment_id }
                            | Reference::AgentBinding { environment_id, .. } => {
                                Some(environment_id.clone())
                            }
                            _ => None,
                        })
                        .collect(),
                    template_ids: self
                        .references
                        .iter()
                        .filter_map(|r| match r {
                            Reference::Template {
                                node_id,
                                template_id,
                            } => Some(format!("{node_id}/{template_id}")),
                            Reference::AgentTemplate { name, version } => {
                                Some(format!("{name}@{version}"))
                            }
                            _ => None,
                        })
                        .collect(),
                });
            }
            self.advance()?;
            self.state = SnapshotState::Deleting;
        }
        Ok(())
    }
    pub fn deleted(&mut self, expected: u64) -> Result<()> {
        if self.state == SnapshotState::Deleted {
            return Ok(());
        }
        if self.revision != expected || !self.collectable() {
            return Err(Error::Conflict);
        }
        self.advance()?;
        self.state = SnapshotState::Deleted;
        Ok(())
    }
    pub fn authorize(&self, tenant: &str) -> Result<()> {
        if self.template.tenant_id != tenant {
            return Err(Error::Invalid("snapshot belongs to another tenant".into()));
        }
        Ok(())
    }
    pub fn same_content(&self, other: &Self) -> bool {
        self.id == other.id
            && self.names == other.names
            && self.kind == other.kind
            && self.mode == other.mode
            && self.created_at_unix_ms == other.created_at_unix_ms
            && self.matches_template(&other.template)
            && self.source_node_id == other.source_node_id
            && self.source_runtime_id == other.source_runtime_id
            && self.recovery_profile == other.recovery_profile
            && self.deferred_reclamation == other.deferred_reclamation
            && self.artifact == other.artifact
    }

    /// An accepted publication can be withdrawn before the producer receives
    /// its reply. Replaying it observes the existing row without reopening it.
    pub fn matches_publication(&self, submitted: &Self) -> bool {
        self.same_content(submitted)
            && (self.state == SnapshotState::Ready
                || (self.state == SnapshotState::Deleting && self.can_defer_reclamation()))
    }

    /// Match the source spec after normalizing omitted UIDs to this snapshot's fixed identities.
    pub fn matches_template(&self, spec: &EnvironmentSpec) -> bool {
        spec.matches_fixed_spec(&self.template)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};

    fn spec(with_access: bool) -> EnvironmentSpec {
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"source","tenant_id":"tenant","image":"image","runtime_class":"runsc",
            "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        if with_access {
            spec.access = Some(EnvironmentAccessConfig {
                inline_policy: Some(InlinePolicy {
                    rules: vec![EgressRule {
                        r#match: EgressMatch {
                            scheme: "http".into(),
                            host: "reports.example.test".into(),
                            port: 80,
                            method: None,
                            path_exact: None,
                        },
                        set_request_headers: [(
                            "X-API-Key".to_string(),
                            "secret-value".to_string(),
                        )]
                        .into_iter()
                        .collect(),
                    }],
                }),
            });
        }
        spec
    }

    #[test]
    fn shared_delete_requires_persisted_capability_and_keeps_active_restores() {
        let mut snapshot = Snapshot::new(
            "snapshot".into(),
            vec![],
            spec(false),
            "node".into(),
            "source-1".into(),
            CheckpointArtifact {
                storage: "shared".into(),
                scope: "fs:84647dad-dc48-48ed-8c33-177f85cafe19".into(),
                location: "8f19a683-3658-4625-a3c4-50acdabdd03f".into(),
                size_bytes: 1,
            },
        )
        .unwrap();
        let child = Reference::Restore {
            environment_id: "child".into(),
        };
        snapshot.acquire("tenant", child.clone()).unwrap();
        // A class name cannot opt in undeclared or older records.
        assert!(matches!(
            snapshot.clone().delete("tenant"),
            Err(Error::SnapshotInUse { .. })
        ));
        snapshot.template.runtime_class = "another-runtime".into();
        snapshot.deferred_reclamation = true;
        let durable = serde_json::to_vec(&snapshot).unwrap();
        let mut snapshot: Snapshot = serde_json::from_slice(&durable).unwrap();
        snapshot.validate().unwrap();
        let mut template = snapshot.clone();
        template.kind = SnapshotKind::Golden;
        assert!(!template.can_defer_reclamation());
        assert!(template.validate().is_err());
        let mut local = snapshot.clone();
        local.artifact.storage = "local".into();
        assert!(matches!(
            local.delete("tenant"),
            Err(Error::SnapshotInUse { .. })
        ));
        snapshot.delete("tenant").unwrap();
        assert_eq!(snapshot.state, SnapshotState::Deleting);
        assert!(!snapshot.collectable());
        assert!(snapshot
            .acquire(
                "tenant",
                Reference::Restore {
                    environment_id: "new".into()
                }
            )
            .is_err());
        snapshot.acquire("tenant", child.clone()).unwrap();
        snapshot.release(&child).unwrap();
        assert!(snapshot.collectable());
        snapshot.deleted(snapshot.revision).unwrap();
    }

    #[test]
    fn snapshot_template_drops_inline_access_and_still_matches_its_source() {
        let source = spec(true);
        let snapshot = Snapshot::new(
            "snapshot".into(),
            vec![],
            source.clone(),
            "node".into(),
            "source-1".into(),
            CheckpointArtifact {
                storage: "s3".into(),
                scope: String::new(),
                location: "artifact".into(),
                size_bytes: 1,
            },
        )
        .unwrap();
        assert!(snapshot.template.access.is_none());
        assert!(snapshot.matches_template(&source));
        let without_access = spec(false);
        assert!(snapshot.matches_template(&without_access));
    }
}
