use crate::control as pb;
use adx_core::environment_control::{
    EnvironmentCompatibility, EnvironmentControlRecord, PrivateWebSocket, RunExpiryAction,
    RunPolicy,
};
use std::fmt;

/// Derive a bearer for one service on this runtime only. Never send the root
/// credential to a client of a multi-service environment.
pub fn private_service_token(
    secret: &str,
    runtime_id: &str,
    port: u32,
    path: &str,
) -> adx_core::Result<String> {
    use hmac::{Hmac, Mac};
    if secret.len() < 32 || runtime_id.is_empty() {
        return Err(adx_core::Error::Invalid(
            "missing service execution identity".into(),
        ));
    }
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes())
        .map_err(|_| adx_core::Error::Invalid("invalid service secret".into()))?;
    mac.update(b"adx/private-service/v1\0");
    mac.update(runtime_id.as_bytes());
    mac.update(&[0]);
    mac.update(&port.to_be_bytes());
    mac.update(path.as_bytes());
    Ok(format!("{:x}", mac.finalize().into_bytes()))
}

impl fmt::Debug for pb::EnvironmentCompatibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvironmentCompatibility")
            .field("template_id", &self.template_id)
            .field("credentials", &"[redacted]")
            .field("allow_public_traffic", &self.allow_public_traffic)
            .finish()
    }
}

impl fmt::Debug for pb::SandboxRouteCompatibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SandboxRouteCompatibility")
            .field("envd_token_sha256", &self.envd_token_sha256)
            .field("traffic_token_sha256", &self.traffic_token_sha256)
            .field("allow_public_traffic", &self.allow_public_traffic)
            .field("envd_ready", &self.envd_ready)
            .field("envd_gateway_auth", &self.envd_gateway_auth)
            .field("envd_signing_key", &"[redacted]")
            .finish()
    }
}
impl From<pb::PrivateWebSocket> for PrivateWebSocket {
    fn from(v: pb::PrivateWebSocket) -> Self {
        Self {
            port: v.port,
            path: v.path,
            auth_mode: v.auth_mode,
        }
    }
}
impl From<PrivateWebSocket> for pb::PrivateWebSocket {
    fn from(v: PrivateWebSocket) -> Self {
        Self {
            port: v.port,
            path: v.path,
            auth_mode: v.auth_mode,
        }
    }
}

impl From<pb::EnvironmentCompatibility> for EnvironmentCompatibility {
    fn from(v: pb::EnvironmentCompatibility) -> Self {
        Self {
            execution_scoped: v.execution_scoped,
            private_ws: v.private_ws.into_iter().map(Into::into).collect(),
            template_id: v.template_id,
            envd_access_token: v.envd_access_token,
            traffic_access_token: v.traffic_access_token,
            allow_public_traffic: v.allow_public_traffic,
        }
    }
}
impl From<EnvironmentCompatibility> for pb::EnvironmentCompatibility {
    fn from(v: EnvironmentCompatibility) -> Self {
        Self {
            execution_scoped: v.execution_scoped,
            private_ws: v.private_ws.into_iter().map(Into::into).collect(),
            template_id: v.template_id,
            envd_access_token: v.envd_access_token,
            traffic_access_token: v.traffic_access_token,
            allow_public_traffic: v.allow_public_traffic,
        }
    }
}
impl From<EnvironmentControlRecord> for pb::EnvironmentControlRecord {
    fn from(v: EnvironmentControlRecord) -> Self {
        Self {
            environment_id: v.environment_id,
            expires_at_unix_ms: v.expires_at_unix_ms,
            started_at_unix_ms: v.started_at_unix_ms,
            revision: v.revision,
            generation: v.generation,
        }
    }
}

impl TryFrom<pb::RunPolicy> for RunPolicy {
    type Error = adx_core::Error;

    fn try_from(value: pb::RunPolicy) -> Result<Self, Self::Error> {
        let action = match pb::RunExpiryAction::try_from(value.action)
            .map_err(|_| adx_core::Error::Invalid("invalid run expiry action".into()))?
        {
            pb::RunExpiryAction::Delete => RunExpiryAction::Delete,
            pb::RunExpiryAction::Pause => RunExpiryAction::Pause,
            _ => {
                return Err(adx_core::Error::Invalid(
                    "run expiry action is required".into(),
                ))
            }
        };
        let policy = Self {
            timeout_seconds: value.timeout_seconds,
            action,
        };
        policy.validate()?;
        Ok(policy)
    }
}

impl From<RunPolicy> for pb::RunPolicy {
    fn from(value: RunPolicy) -> Self {
        Self {
            timeout_seconds: value.timeout_seconds,
            action: match value.action {
                RunExpiryAction::Delete => pb::RunExpiryAction::Delete as i32,
                RunExpiryAction::Pause => pb::RunExpiryAction::Pause as i32,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::pb;

    #[test]
    fn compatibility_debug_redacts_credentials_when_nested_in_spec() {
        let spec = pb::EnvironmentSpec {
            compatibility: Some(Box::new(pb::EnvironmentCompatibility {
                execution_scoped: None,
                private_ws: Vec::new(),
                template_id: "template".into(),
                envd_access_token: "sdk-secret".into(),
                traffic_access_token: "traffic-secret".into(),
                allow_public_traffic: true,
            })),
            ..Default::default()
        };
        let debug = format!("{spec:?}");
        assert!(!debug.contains("sdk-secret"));
        assert!(!debug.contains("traffic-secret"));
    }

    #[test]
    fn route_compatibility_debug_redacts_signing_key() {
        let compatibility = pb::SandboxRouteCompatibility {
            private_ws: Vec::new(),
            envd_token_sha256: "envd-hash".into(),
            traffic_token_sha256: "traffic-hash".into(),
            allow_public_traffic: true,
            envd_ready: true,
            envd_gateway_auth: true,
            envd_signing_key: "sdk-secret".into(),
        };
        let debug = format!("{compatibility:?}");
        assert!(debug.contains("envd-hash"));
        assert!(!debug.contains("sdk-secret"));
    }
}

#[cfg(test)]
mod scoped_credentials {
    use super::private_service_token;
    #[test]
    fn credential_changes_on_restore_or_service_change() {
        let secret = "d".repeat(32);
        let token = |runtime: &str, port, path: &str| {
            private_service_token(&secret, runtime, port, path).unwrap()
        };
        let first = token("env-1", 7800, "/events");
        assert_ne!(first, secret);
        assert_eq!(first, token("env-1", 7800, "/events"));
        assert_ne!(first, token("env-2", 7800, "/events"));
        assert_ne!(first, token("env-1", 7801, "/events"));
        assert_ne!(first, token("env-1", 7800, "/frames"));
        assert!(private_service_token(&secret, "", 7800, "/events").is_err());
    }
}
