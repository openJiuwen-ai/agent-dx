use crate::control as pb;
use adx_core::{
    snapshots::{Reference, Snapshot, SnapshotKind, SnapshotState},
    CheckpointArtifact, Error, Result,
};
impl From<SnapshotKind> for pb::SnapshotKind {
    fn from(kind: SnapshotKind) -> Self {
        match kind {
            SnapshotKind::Regular => Self::Regular,
            SnapshotKind::Golden => Self::Golden,
        }
    }
}
impl From<pb::SnapshotKind> for SnapshotKind {
    fn from(kind: pb::SnapshotKind) -> Self {
        match kind {
            pb::SnapshotKind::Regular => Self::Regular,
            pb::SnapshotKind::Golden => Self::Golden,
        }
    }
}
impl TryFrom<Snapshot> for pb::ReusableSnapshot {
    type Error = Error;
    fn try_from(mut s: Snapshot) -> Result<Self> {
        s.template.access = None;
        s.validate()?;
        Ok(Self {
            mode: pb::CaptureMode::from(s.mode) as i32,
            id: s.id,
            names: s.names,
            kind: pb::SnapshotKind::from(s.kind) as i32,
            created_at_unix_ms: s.created_at_unix_ms,
            template: Some(s.template.into()),
            supports_source_ip_control: s.supports_source_ip_control,
            recovery_profile: s.recovery_profile.into_iter().collect(),
            source_node_id: s.source_node_id,
            source_runtime_id: s.source_runtime_id,
            deferred_reclamation: s.deferred_reclamation,
            artifact: Some(pb::CheckpointArtifact {
                storage: s.artifact.storage,
                scope: s.artifact.scope,
                location: s.artifact.location,
                size_bytes: s.artifact.size_bytes,
            }),
            revision: s.revision,
            state: match s.state {
                SnapshotState::Ready => pb::SnapshotState::Ready,
                SnapshotState::Deleting => pb::SnapshotState::Deleting,
                SnapshotState::Deleted => pb::SnapshotState::Deleted,
            } as i32,
            agent_retiring: s.agent_retiring,
            agent_admission_revision: s.agent_admission_revision,
            references: s
                .references
                .into_iter()
                .map(|r| pb::SnapshotReference {
                    owner: Some(match r {
                        Reference::AgentTemplate { name, version } => {
                            pb::snapshot_reference::Owner::AgentTemplate(
                                pb::AgentTemplateReference { name, version },
                            )
                        }
                        Reference::AgentBinding {
                            binding_id,
                            environment_id,
                        } => {
                            pb::snapshot_reference::Owner::AgentBinding(pb::AgentBindingReference {
                                binding_id,
                                environment_id,
                            })
                        }
                        Reference::Restore { environment_id } => {
                            pb::snapshot_reference::Owner::RestoreEnvironmentId(environment_id)
                        }
                        Reference::Template {
                            node_id,
                            template_id,
                        } => pb::snapshot_reference::Owner::Template(pb::TemplateReference {
                            node_id,
                            template_id,
                        }),
                    }),
                })
                .collect(),
        })
    }
}
impl TryFrom<pb::ReusableSnapshot> for Snapshot {
    type Error = Error;
    fn try_from(s: pb::ReusableSnapshot) -> Result<Self> {
        let artifact = s
            .artifact
            .ok_or_else(|| Error::Invalid("snapshot artifact required".into()))?;
        let state = match pb::SnapshotState::try_from(s.state).ok() {
            Some(pb::SnapshotState::Ready) => SnapshotState::Ready,
            Some(pb::SnapshotState::Deleting) => SnapshotState::Deleting,
            Some(pb::SnapshotState::Deleted) => SnapshotState::Deleted,
            _ => return Err(Error::Invalid("snapshot state required".into())),
        };
        let mut references = std::collections::BTreeSet::new();
        for r in s.references {
            let owner = match r.owner {
                Some(pb::snapshot_reference::Owner::RestoreEnvironmentId(environment_id)) => {
                    Reference::Restore { environment_id }
                }
                Some(pb::snapshot_reference::Owner::Template(t)) => Reference::Template {
                    node_id: t.node_id,
                    template_id: t.template_id,
                },
                Some(pb::snapshot_reference::Owner::AgentTemplate(t)) => Reference::AgentTemplate {
                    name: t.name,
                    version: t.version,
                },
                Some(pb::snapshot_reference::Owner::AgentBinding(b)) => Reference::AgentBinding {
                    binding_id: b.binding_id,
                    environment_id: b.environment_id,
                },
                None => return Err(Error::Invalid("snapshot reference owner required".into())),
            };
            if !references.insert(owner) {
                return Err(Error::Invalid("duplicate snapshot reference".into()));
            }
        }
        let kind = pb::SnapshotKind::try_from(s.kind)
            .map_err(|_| Error::Invalid("invalid snapshot kind".into()))?;
        let mut template: adx_core::EnvironmentSpec = s
            .template
            .ok_or_else(|| Error::Invalid("snapshot template required".into()))?
            .try_into()?;
        template.access = None;
        let result = Snapshot {
            mode: crate::capture_mode(s.mode)?,
            id: s.id,
            names: s.names,
            kind: kind.into(),
            created_at_unix_ms: s.created_at_unix_ms,
            preparation_template_id: None,
            agent_retiring: s.agent_retiring,
            agent_admission_revision: s.agent_admission_revision,
            template,
            supports_source_ip_control: s.supports_source_ip_control,
            recovery_profile: s.recovery_profile.into_iter().collect(),
            source_node_id: s.source_node_id,
            source_runtime_id: s.source_runtime_id,
            deferred_reclamation: s.deferred_reclamation,
            artifact: CheckpointArtifact {
                storage: artifact.storage,
                scope: artifact.scope,
                location: artifact.location,
                size_bytes: artifact.size_bytes,
            },
            revision: s.revision,
            state,
            references,
        };
        result.validate()?;
        Ok(result)
    }
}

/// A successful DeleteSnapshot response or completed reference cleanup.
/// After GC the server need not retain an artifact or a full template.
/// A zero revision acknowledges absence without asserting a capture kind.
#[derive(Debug, PartialEq, Eq)]
pub struct SnapshotDeletionAck<'a> {
    pub id: &'a str,
    pub tenant_id: &'a str,
    pub state: SnapshotState,
    pub revision: Option<u64>,
    pub kind: Option<SnapshotKind>,
}

impl<'a> TryFrom<&'a pb::ReusableSnapshot> for SnapshotDeletionAck<'a> {
    type Error = Error;

    fn try_from(s: &'a pb::ReusableSnapshot) -> Result<Self> {
        let state = match pb::SnapshotState::try_from(s.state) {
            Ok(pb::SnapshotState::Deleting) if s.revision != 0 => SnapshotState::Deleting,
            Ok(pb::SnapshotState::Deleted) => SnapshotState::Deleted,
            _ => return Err(Error::Invalid("snapshot deletion not confirmed".into())),
        };
        let tenant_id = s.template.as_ref().map_or("", |t| t.tenant_id.as_str());
        if tenant_id.is_empty() || s.id.is_empty() {
            return Err(Error::Invalid("missing snapshot deletion identity".into()));
        }
        let revision = (s.revision != 0).then_some(s.revision);
        let kind = revision
            .map(|_| {
                pb::SnapshotKind::try_from(s.kind)
                    .map(Into::into)
                    .map_err(|_| Error::Invalid("invalid snapshot kind".into()))
            })
            .transpose()?;
        Ok(Self {
            id: &s.id,
            tenant_id,
            state,
            revision,
            kind,
        })
    }
}
