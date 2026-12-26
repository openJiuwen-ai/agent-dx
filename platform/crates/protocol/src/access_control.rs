//! Access-control wire conversions (Egress requirement, modules M7/M8).
//!
//! The generated messages live in the shared `adx.control.v1` package; the
//! domain types live in `adx_core::access_control`. Conversions validate at
//! the trust boundary, so malformed definitions never reach adjudication or
//! storage. Secret values never appear on this wire: the reference types
//! are metadata only.
use crate::{control, Error, Result};
use adx_core::access_control::{
    AccessConfigEnvironment, AccessPolicyRequest, AccessUpdateState, CredentialBindingDefinition,
    CredentialBindingRef as CoreCredentialBindingRef, CredentialInject as CoreCredentialInject,
    CredentialRef as CoreCredentialRef, EgressTarget as CoreEgressTarget, EnvironmentAccessRequest,
    HttpMatch as CoreHttpMatch, MonitorBinding as CoreMonitorBinding,
    PolicyDefinition as CorePolicyDefinition, PolicyRule as CorePolicyRule,
    ResolvedAccessPolicy as CoreResolvedAccessPolicy,
    ResolvedCredentialBinding as CoreResolvedCredentialBinding,
};

fn port(value: u32) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::Invalid("target port must be 1..65535".into()))
}

impl TryFrom<control::CredentialRef> for CoreCredentialRef {
    type Error = Error;
    fn try_from(value: control::CredentialRef) -> Result<Self> {
        Ok(Self {
            provider: value.provider,
            secret_id: value.secret_id,
            version: value.version,
        })
    }
}

impl From<CoreCredentialRef> for control::CredentialRef {
    fn from(value: CoreCredentialRef) -> Self {
        Self {
            provider: value.provider,
            secret_id: value.secret_id,
            version: value.version,
        }
    }
}

impl TryFrom<control::EgressTarget> for CoreEgressTarget {
    type Error = Error;
    fn try_from(value: control::EgressTarget) -> Result<Self> {
        Ok(Self {
            scheme: value.scheme,
            host: value.host,
            port: port(value.port)?,
        })
    }
}

impl From<CoreEgressTarget> for control::EgressTarget {
    fn from(value: CoreEgressTarget) -> Self {
        Self {
            scheme: value.scheme,
            host: value.host,
            port: u32::from(value.port),
        }
    }
}

impl TryFrom<control::CredentialInject> for CoreCredentialInject {
    type Error = Error;
    fn try_from(value: control::CredentialInject) -> Result<Self> {
        Ok(Self {
            header: value.header,
            scheme: value.scheme,
        })
    }
}

impl From<CoreCredentialInject> for control::CredentialInject {
    fn from(value: CoreCredentialInject) -> Self {
        Self {
            header: value.header,
            scheme: value.scheme,
        }
    }
}

impl TryFrom<control::CredentialBindingDefinition> for CredentialBindingDefinition {
    type Error = Error;
    fn try_from(value: control::CredentialBindingDefinition) -> Result<Self> {
        let definition = Self {
            id: value.id,
            credential_ref: value
                .credential_ref
                .ok_or_else(|| Error::Invalid("credentialRef is required".into()))?
                .try_into()?,
            target: value
                .target
                .ok_or_else(|| Error::Invalid("target is required".into()))?
                .try_into()?,
            inject: value
                .inject
                .ok_or_else(|| Error::Invalid("inject is required".into()))?
                .try_into()?,
        };
        definition.validate()?;
        Ok(definition)
    }
}

impl From<CredentialBindingDefinition> for control::CredentialBindingDefinition {
    fn from(value: CredentialBindingDefinition) -> Self {
        Self {
            id: value.id,
            credential_ref: Some(value.credential_ref.into()),
            target: Some(value.target.into()),
            inject: Some(value.inject.into()),
        }
    }
}

impl TryFrom<control::HttpMatch> for CoreHttpMatch {
    type Error = Error;
    fn try_from(value: control::HttpMatch) -> Result<Self> {
        Ok(Self {
            scheme: value.scheme,
            host: value.host,
            port: port(value.port)?,
            method: value.method,
            path_exact: value.path_exact,
        })
    }
}

impl From<CoreHttpMatch> for control::HttpMatch {
    fn from(value: CoreHttpMatch) -> Self {
        Self {
            scheme: value.scheme,
            host: value.host,
            port: u32::from(value.port),
            method: value.method,
            path_exact: value.path_exact,
        }
    }
}

impl TryFrom<control::MonitorBinding> for CoreMonitorBinding {
    type Error = Error;
    fn try_from(value: control::MonitorBinding) -> Result<Self> {
        let config = serde_json::from_str(&value.config_json)
            .map_err(|_| Error::Invalid("monitor binding config must be a JSON object".into()))?;
        Ok(Self {
            name: value.name,
            config,
        })
    }
}

impl From<CoreMonitorBinding> for control::MonitorBinding {
    fn from(value: CoreMonitorBinding) -> Self {
        Self {
            name: value.name,
            config_json: value.config.to_string(),
        }
    }
}

impl TryFrom<control::PolicyRule> for CorePolicyRule {
    type Error = Error;
    fn try_from(value: control::PolicyRule) -> Result<Self> {
        let http = value
            .r#match
            .ok_or_else(|| Error::Invalid("rule match is required".into()))?;
        Ok(Self {
            id: value.id,
            match_: http.try_into()?,
            credential_binding_ref: value
                .credential_binding_ref
                .map(|reference| {
                    Ok(CoreCredentialBindingRef {
                        id: reference.id,
                        version: reference.version,
                    })
                })
                .transpose()?,
            monitors: value
                .monitors
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
        })
    }
}

impl From<CorePolicyRule> for control::PolicyRule {
    fn from(value: CorePolicyRule) -> Self {
        Self {
            id: value.id,
            r#match: Some(value.match_.into()),
            credential_binding_ref: value.credential_binding_ref.map(|reference| {
                control::CredentialBindingRef {
                    id: reference.id,
                    version: reference.version,
                }
            }),
            monitors: value.monitors.into_iter().map(Into::into).collect(),
        }
    }
}

impl TryFrom<control::PolicyDefinition> for CorePolicyDefinition {
    type Error = Error;
    fn try_from(value: control::PolicyDefinition) -> Result<Self> {
        let definition = Self {
            id: value.id,
            rules: value
                .rules
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
        };
        definition.validate()?;
        Ok(definition)
    }
}

impl From<CorePolicyDefinition> for control::PolicyDefinition {
    fn from(value: CorePolicyDefinition) -> Self {
        Self {
            id: value.id,
            rules: value.rules.into_iter().map(Into::into).collect(),
        }
    }
}

impl TryFrom<control::AccessPolicyRequest> for AccessPolicyRequest {
    type Error = Error;
    fn try_from(value: control::AccessPolicyRequest) -> Result<Self> {
        Ok(Self {
            id: value.id,
            version: value.version,
            ttl_seconds: value.ttl_seconds,
        })
    }
}

impl From<AccessPolicyRequest> for control::AccessPolicyRequest {
    fn from(value: AccessPolicyRequest) -> Self {
        Self {
            id: value.id,
            version: value.version,
            ttl_seconds: value.ttl_seconds,
        }
    }
}

impl TryFrom<control::EnvironmentAccessRequest> for EnvironmentAccessRequest {
    type Error = Error;
    fn try_from(value: control::EnvironmentAccessRequest) -> Result<Self> {
        let request = Self {
            policy_refs: value
                .policy_refs
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
        };
        request.validate()?;
        Ok(request)
    }
}

impl From<EnvironmentAccessRequest> for control::EnvironmentAccessRequest {
    fn from(value: EnvironmentAccessRequest) -> Self {
        Self {
            policy_refs: value.policy_refs.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<AccessUpdateState> for control::AccessUpdateState {
    fn from(value: AccessUpdateState) -> Self {
        match value {
            AccessUpdateState::Persisted => Self::Persisted,
            AccessUpdateState::Applying => Self::Applying,
            AccessUpdateState::Applied => Self::Applied,
            AccessUpdateState::Failed => Self::Failed,
            AccessUpdateState::Superseded => Self::Superseded,
        }
    }
}

impl TryFrom<control::AccessUpdateState> for AccessUpdateState {
    type Error = Error;
    fn try_from(value: control::AccessUpdateState) -> Result<Self> {
        match value {
            control::AccessUpdateState::Persisted => Ok(AccessUpdateState::Persisted),
            control::AccessUpdateState::Applying => Ok(AccessUpdateState::Applying),
            control::AccessUpdateState::Applied => Ok(AccessUpdateState::Applied),
            control::AccessUpdateState::Failed => Ok(AccessUpdateState::Failed),
            control::AccessUpdateState::Superseded => Ok(AccessUpdateState::Superseded),
            control::AccessUpdateState::Unspecified => {
                Err(Error::Invalid("access update state is required".into()))
            }
        }
    }
}

impl TryFrom<control::ResolvedAccessPolicy> for CoreResolvedAccessPolicy {
    type Error = Error;
    fn try_from(value: control::ResolvedAccessPolicy) -> Result<Self> {
        Ok(Self {
            id: value.id,
            version: value.version,
            expires_at_unix_ms: value.expires_at_unix_ms,
            definition: value
                .definition
                .ok_or_else(|| Error::Invalid("resolved policy definition required".into()))
                .and_then(CorePolicyDefinition::try_from)?,
        })
    }
}

impl From<CoreResolvedAccessPolicy> for control::ResolvedAccessPolicy {
    fn from(value: CoreResolvedAccessPolicy) -> Self {
        Self {
            id: value.id,
            version: value.version,
            expires_at_unix_ms: value.expires_at_unix_ms,
            definition: Some(control::PolicyDefinition::from(value.definition)),
        }
    }
}

impl TryFrom<control::ResolvedCredentialBinding> for CoreResolvedCredentialBinding {
    type Error = Error;
    fn try_from(value: control::ResolvedCredentialBinding) -> Result<Self> {
        Ok(Self {
            tenant_id: value.tenant_id,
            id: value.id,
            version: value.version,
            definition: value
                .definition
                .ok_or_else(|| Error::Invalid("resolved binding definition required".into()))
                .and_then(CredentialBindingDefinition::try_from)?,
        })
    }
}

impl From<CoreResolvedCredentialBinding> for control::ResolvedCredentialBinding {
    fn from(value: CoreResolvedCredentialBinding) -> Self {
        Self {
            tenant_id: value.tenant_id,
            id: value.id,
            version: value.version,
            definition: Some(control::CredentialBindingDefinition::from(value.definition)),
        }
    }
}

// Frame conversion: the node installs what it validates. Tombstone entries
// (`removed`, revision 0) carry no configuration and are rejected here —
// frame consumers branch on `removed` before converting.
impl TryFrom<control::AccessConfigEnvironment> for AccessConfigEnvironment {
    type Error = Error;
    fn try_from(value: control::AccessConfigEnvironment) -> Result<Self> {
        let converted = Self {
            environment_id: value.environment_id,
            access_revision: value.access_revision,
            removed: value.removed,
            policies: value
                .policies
                .into_iter()
                .map(CoreResolvedAccessPolicy::try_from)
                .collect::<Result<Vec<_>>>()?,
            bindings: value
                .bindings
                .into_iter()
                .map(CoreResolvedCredentialBinding::try_from)
                .collect::<Result<Vec<_>>>()?,
        };
        converted.validate()?;
        Ok(converted)
    }
}

impl From<AccessConfigEnvironment> for control::AccessConfigEnvironment {
    fn from(value: AccessConfigEnvironment) -> Self {
        Self {
            environment_id: value.environment_id,
            access_revision: value.access_revision,
            removed: value.removed,
            policies: value
                .policies
                .into_iter()
                .map(control::ResolvedAccessPolicy::from)
                .collect(),
            bindings: value
                .bindings
                .into_iter()
                .map(control::ResolvedCredentialBinding::from)
                .collect(),
        }
    }
}

/// Convert the entries of one Coordinator watch frame into their node-side
/// form. Tombstones carry no configuration and pass through as a release
/// marker; live entries convert and validate here, so a frame with one
/// malformed live entry is rejected whole (`Err`) and nothing of it is
/// installed.
pub fn frame_entries(
    entries: Vec<control::AccessConfigEnvironment>,
) -> Result<Vec<AccessConfigEnvironment>> {
    entries
        .into_iter()
        .map(|entry| {
            if entry.removed {
                Ok(AccessConfigEnvironment {
                    environment_id: entry.environment_id,
                    access_revision: 0,
                    removed: true,
                    policies: Vec::new(),
                    bindings: Vec::new(),
                })
            } else {
                entry.try_into()
            }
        })
        .collect()
}

/// Convert one whole Coordinator watch frame; see [`frame_entries`].
pub fn frame_environments(
    frame: control::AccessConfigFrame,
) -> Result<Vec<AccessConfigEnvironment>> {
    frame_entries(frame.environments)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding_request() -> control::CredentialBindingDefinition {
        control::CredentialBindingDefinition {
            id: "cb-code-pr".into(),
            credential_ref: Some(control::CredentialRef {
                provider: "demo".into(),
                secret_id: "team-demo/code-bot".into(),
                version: "current".into(),
            }),
            target: Some(control::EgressTarget {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
            }),
            inject: Some(control::CredentialInject {
                header: "Authorization".into(),
                scheme: "Bearer".into(),
            }),
        }
    }

    fn http_rule(id: &str) -> control::PolicyRule {
        control::PolicyRule {
            id: id.into(),
            r#match: Some(control::HttpMatch {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
                method: Some("POST".into()),
                path_exact: Some("/repos/demo/app/pulls".into()),
            }),
            credential_binding_ref: Some(control::CredentialBindingRef {
                id: "cb-code-pr".into(),
                version: 1,
            }),
            monitors: Vec::new(),
        }
    }

    #[test]
    fn definitions_round_trip_through_the_wire() {
        let binding: CredentialBindingDefinition = binding_request().try_into().unwrap();
        assert_eq!(
            CredentialBindingDefinition::try_from(control::CredentialBindingDefinition::from(
                binding.clone()
            ))
            .unwrap(),
            binding
        );

        let policy = control::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![http_rule("create-pr")],
        };
        let core: CorePolicyDefinition = policy.clone().try_into().unwrap();
        assert_eq!(core.rules.len(), 1);
        assert_eq!(
            CorePolicyDefinition::try_from(control::PolicyDefinition::from(core.clone())).unwrap(),
            core
        );
    }

    #[test]
    fn malformed_definitions_are_rejected_at_the_boundary() {
        // Port beyond the u16 budget fails the conversion, not a later validate.
        let mut overflow = binding_request();
        overflow.target.as_mut().unwrap().port = 65_536;
        assert!(CredentialBindingDefinition::try_from(overflow).is_err());

        let mut bad_scheme = binding_request();
        bad_scheme.target.as_mut().unwrap().scheme = "ftp".into();
        assert!(CredentialBindingDefinition::try_from(bad_scheme).is_err());

        let mut bad_id = binding_request();
        bad_id.id = "Not-Valid".into();
        assert!(CredentialBindingDefinition::try_from(bad_id).is_err());

        // A rule without a match is rejected at the boundary.
        let unmatched = control::PolicyRule {
            id: "r".into(),
            r#match: None,
            credential_binding_ref: None,
            monitors: Vec::new(),
        };
        let policy = control::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![unmatched],
        };
        assert!(CorePolicyDefinition::try_from(policy).is_err());

        // Core shape validation still applies through the wire path.
        let duplicated = control::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![http_rule("same"), http_rule("same")],
        };
        assert!(CorePolicyDefinition::try_from(duplicated).is_err());
    }

    #[test]
    fn update_states_round_trip_and_reject_unspecified() {
        use AccessUpdateState::*;
        for state in [Persisted, Applying, Applied, Failed, Superseded] {
            let wire = control::AccessUpdateState::from(state);
            assert_eq!(AccessUpdateState::try_from(wire).unwrap(), state);
        }
        assert!(AccessUpdateState::try_from(control::AccessUpdateState::Unspecified).is_err());
    }

    #[test]
    fn frames_round_trip_with_referential_validation() {
        let wire = control::AccessConfigEnvironment {
            environment_id: "t-watch".into(),
            access_revision: 2,
            removed: false,
            policies: vec![control::ResolvedAccessPolicy {
                id: "code-pr".into(),
                version: 1,
                expires_at_unix_ms: Some(4_102_444_800_000),
                definition: Some(control::PolicyDefinition {
                    id: "code-pr".into(),
                    rules: vec![http_rule("create-pr")],
                }),
            }],
            bindings: vec![control::ResolvedCredentialBinding {
                tenant_id: "tenant-a".into(),
                id: "cb-code-pr".into(),
                version: 1,
                definition: Some(binding_request()),
            }],
        };
        let core: AccessConfigEnvironment = wire.clone().try_into().unwrap();
        assert_eq!(core.policies.len(), 1);
        assert_eq!(core.bindings.len(), 1);
        assert_eq!(core.bindings[0].tenant_id, "tenant-a");
        assert_eq!(
            AccessConfigEnvironment::try_from(control::AccessConfigEnvironment::from(core.clone()))
                .unwrap(),
            core
        );

        // A binding entry without a valid tenant fails at the boundary.
        let mut tenantless = wire.clone();
        tenantless.bindings[0].tenant_id.clear();
        assert!(AccessConfigEnvironment::try_from(tenantless).is_err());

        // Tombstones carry no configuration: revision zero fails validation,
        // so frame consumers branch on `removed` before converting.
        let mut tombstone = wire.clone();
        tombstone.removed = true;
        tombstone.access_revision = 0;
        tombstone.policies.clear();
        tombstone.bindings.clear();
        assert!(AccessConfigEnvironment::try_from(tombstone).is_err());

        // Referential self-consistency: a rule whose binding is absent from
        // the frame fails at the boundary, not at install time.
        let mut dangling = wire;
        dangling.bindings.clear();
        assert!(AccessConfigEnvironment::try_from(dangling).is_err());
    }

    fn live_entry(environment_id: &str, revision: u64) -> control::AccessConfigEnvironment {
        control::AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            removed: false,
            policies: vec![control::ResolvedAccessPolicy {
                id: "code-pr".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: Some(control::PolicyDefinition {
                    id: "code-pr".into(),
                    rules: vec![control::PolicyRule {
                        id: "create-pr".into(),
                        r#match: Some(control::HttpMatch {
                            scheme: "https".into(),
                            host: "code.example.com".into(),
                            port: 443,
                            method: None,
                            path_exact: None,
                        }),
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                }),
            }],
            bindings: vec![],
        }
    }

    #[test]
    fn frames_convert_live_entries_and_pass_tombstones_through() {
        let frame = control::AccessConfigFrame {
            session_valid_until_unix_ms: 4_102_444_800_000,
            environments: vec![
                live_entry("env-live", 2),
                control::AccessConfigEnvironment {
                    environment_id: "env-gone".into(),
                    access_revision: 0,
                    removed: true,
                    policies: vec![],
                    bindings: vec![],
                },
            ],
        };
        let converted = frame_environments(frame).unwrap();
        assert_eq!(converted.len(), 2);
        assert_eq!(converted[0].environment_id, "env-live");
        assert_eq!(converted[0].access_revision, 2);
        assert!(!converted[0].removed);
        // Tombstones normalize to revision zero with no configuration.
        assert_eq!(converted[1].environment_id, "env-gone");
        assert!(converted[1].removed);
        assert_eq!(converted[1].access_revision, 0);
        assert!(converted[1].policies.is_empty());
        assert!(converted[1].bindings.is_empty());
    }

    #[test]
    fn malformed_live_entries_reject_the_whole_frame() {
        let mut bad = live_entry("env-live", 2);
        bad.access_revision = 0;
        let error = frame_entries(vec![live_entry("env-ok", 1), bad]).unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
    }

    #[test]
    fn empty_frames_convert_to_nothing() {
        let frame = control::AccessConfigFrame {
            session_valid_until_unix_ms: 1,
            environments: vec![],
        };
        assert!(frame_environments(frame).unwrap().is_empty());
    }
}
