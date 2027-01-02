//! Credential resolution and request-header injection for managed egress.
//!
//! The data plane resolves a managed credential only under a TLS-confirmed
//! target, caches the lease through the shared credential cache, and writes
//! the configured HTTP header while removing any client-supplied header of
//! the same name. Plain HTTP requests carrying a credential binding are
//! refused instead of forwarding. Secret material stays in node memory and
//! never appears in Debug output or refusal responses.

use std::sync::Arc;
use std::time::SystemTime;

use adx_core::access_control::ResolvedCredentialBinding;
use adx_credential_provider::cache::{injection_plan, BindingKey, CredentialCache, InjectionPlan};
use adx_credential_provider::ProviderRegistry;

/// Stable refusal marker returned to clients when managed credentials cannot
/// be materialized. The response is always a 502 with an empty body.
pub const CREDENTIAL_UNAVAILABLE: &str = "CREDENTIAL_UNAVAILABLE";

/// Node-side credential resolver holding the configured providers and the
/// lease cache shared across requests.
pub struct EgressCredential {
    providers: Arc<ProviderRegistry>,
    cache: CredentialCache,
}

impl EgressCredential {
    pub fn new(providers: Arc<ProviderRegistry>) -> Self {
        Self {
            providers,
            cache: CredentialCache::new(),
        }
    }

    /// Evict cached leases that are no longer authorized by any installed
    /// configuration.
    pub fn retain_authorized(&self, authorized: &std::collections::HashSet<BindingKey>) {
        self.cache.retain_authorized(authorized);
    }

    /// Resolve one installed binding into an injection plan.
    ///
    /// A binding is usable only when the request reached the proxy through a
    /// TLS-terminated target: the caller passes `tls_confirmed` from that
    /// decision. Every failure maps to a `CREDENTIAL_UNAVAILABLE` string and
    /// never includes secret material.
    pub async fn resolve(
        &self,
        binding: &ResolvedCredentialBinding,
        operation_id: &str,
        tls_confirmed: bool,
        now: SystemTime,
    ) -> std::result::Result<InjectionPlan, String> {
        if !tls_confirmed {
            return Err(format!(
                "{CREDENTIAL_UNAVAILABLE}: managed credentials require a TLS-confirmed target; the request arrived as plain HTTP"
            ));
        }
        let key = BindingKey::new(&binding.tenant_id, &binding.id, binding.version);
        let lease = self
            .cache
            .resolve(&self.providers, &binding.definition, key, operation_id, now)
            .await
            .map_err(|error| format!("{CREDENTIAL_UNAVAILABLE}: {error}"))?;
        Ok(injection_plan(&binding.definition.inject, &lease))
    }
}

fn valid_header_token(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.iter().all(|byte| {
            matches!(
                byte,
                b'!' | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'-'
                    | b'.'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'|'
                    | b'~'
            ) || byte.is_ascii_alphanumeric()
        })
}

fn valid_scheme(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.iter().all(|byte| *byte >= 0x21 && *byte != 0x7f)
}

fn valid_value(bytes: &[u8]) -> bool {
    bytes.iter().all(|byte| *byte >= 0x20 && *byte != 0x7f)
}

/// Rewrite an HTTP/1.1 request head with one resolved credential injection.
///
/// Every client header line whose name matches the configured header
/// (case-insensitively) is removed and the configured `scheme value` header
/// is written exactly once. Other headers and the request line are preserved.
/// Any malformed head or unsafe header material is rejected so the caller
/// refuses the request instead of forwarding partially rewritten bytes.
pub fn inject_head(head: &[u8], plan: &InjectionPlan) -> std::result::Result<Vec<u8>, String> {
    if !valid_header_token(plan.header.as_bytes())
        || !valid_scheme(plan.scheme.as_bytes())
        || !valid_value(&plan.value)
    {
        return Err(format!(
            "{CREDENTIAL_UNAVAILABLE}: credential injection plan is not safe to write"
        ));
    }
    let head_end = head
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| "request head has no terminator".to_string())?;
    let text = std::str::from_utf8(&head[..head_end])
        .map_err(|_| "request head is not valid UTF-8".to_string())?;
    let mut lines = text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| "request head is empty".to_string())?;
    if request_line.is_empty() || request_line.contains('\r') || request_line.contains('\n') {
        return Err("request line is malformed".to_string());
    }
    let mut out = Vec::with_capacity(head.len() + plan.header.len() + plan.value.len() + 8);
    out.extend_from_slice(request_line.as_bytes());
    out.extend_from_slice(b"\r\n");
    let mut injected = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if line.contains('\r')
            || line.contains('\n')
            || line.starts_with(' ')
            || line.starts_with('\t')
        {
            return Err("request header line is malformed".to_string());
        }
        let (name, _) = line
            .split_once(':')
            .ok_or_else(|| "request header line has no colon".to_string())?;
        if !valid_header_token(name.as_bytes()) {
            return Err("request header name is invalid".to_string());
        }
        if name.eq_ignore_ascii_case(&plan.header) {
            if injected {
                continue;
            }
            out.extend_from_slice(plan.header.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(plan.scheme.as_bytes());
            out.push(b' ');
            out.extend_from_slice(&plan.value);
            out.extend_from_slice(b"\r\n");
            injected = true;
            continue;
        }
        out.extend_from_slice(line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if !injected {
        out.extend_from_slice(plan.header.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(plan.scheme.as_bytes());
        out.push(b' ');
        out.extend_from_slice(&plan.value);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

/// Build the refusal response sent when credential resolution fails.
pub fn refused_response(operation_id: &str) -> Vec<u8> {
    let safe_id = if !operation_id.is_empty()
        && operation_id
            .bytes()
            .all(|byte| (0x21..=0x7e).contains(&byte))
    {
        operation_id
    } else {
        "-"
    };
    format!(
        "HTTP/1.1 502 {CREDENTIAL_UNAVAILABLE}\r\nX-ADX-Egress-Operation-Id: {safe_id}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_credential_provider::mock::MockSecret;
    use adx_credential_provider::ProviderConfig;
    use std::collections::BTreeMap;
    use std::time::Duration;

    fn binding(provider: &str) -> ResolvedCredentialBinding {
        ResolvedCredentialBinding {
            tenant_id: "tenant-a".into(),
            id: "cb-code".into(),
            version: 1,
            definition: adx_core::access_control::CredentialBindingDefinition {
                id: "cb-code".into(),
                credential_ref: adx_core::access_control::CredentialRef {
                    provider: provider.into(),
                    secret_id: "team-demo/code-bot".into(),
                    version: "current".into(),
                },
                target: adx_core::access_control::EgressTarget {
                    scheme: "https".into(),
                    host: "code.example.com".into(),
                    port: 443,
                },
                inject: adx_core::access_control::CredentialInject {
                    header: "Authorization".into(),
                    scheme: "Bearer".into(),
                },
            },
        }
    }

    fn providers() -> Arc<ProviderRegistry> {
        let mut secrets = BTreeMap::new();
        secrets.insert(
            "team-demo/code-bot".to_string(),
            MockSecret {
                value: "tok-secret/with-slash".into(),
                readable: true,
                version: "v1".into(),
            },
        );
        Arc::new(
            ProviderRegistry::from_config(&[ProviderConfig {
                name: "broker".into(),
                backend: "mock".into(),
                endpoint: None,
                timeout_ms: 1000,
                secrets,
            }])
            .expect("mock provider config is valid"),
        )
    }

    #[tokio::test]
    async fn tls_confirmed_binding_resolves_and_overrides_client_header() {
        let resolver = EgressCredential::new(providers());
        let plan = resolver
            .resolve(&binding("broker"), "op-1", true, SystemTime::now())
            .await
            .expect("binding resolves");
        assert_eq!(plan.header, "Authorization");
        assert_eq!(plan.resolved_version, "v1");
        assert!(!format!("{plan:?}").contains("tok-secret"));

        let head = b"GET /repo HTTP/1.1\r\nHost: code.example.com\r\nAuthorization: Basic client\r\nauthorization: duplicate\r\nX-Keep: yes\r\n\r\n";
        let rewritten = inject_head(head, &plan).expect("head is rewritten");
        let text = String::from_utf8(rewritten).expect("rewritten head is UTF-8");
        assert!(text.contains("Authorization: Bearer tok-secret/with-slash\r\n"));
        assert!(!text.contains("Basic client"));
        assert!(!text.contains("duplicate"));
        assert!(text.contains("X-Keep: yes\r\n"));
        assert_eq!(text.matches("tok-secret/with-slash").count(), 1);
        assert!(text.ends_with("\r\n\r\n"));
    }

    #[tokio::test]
    async fn plain_http_request_with_binding_is_refused() {
        let resolver = EgressCredential::new(providers());
        let failure = resolver
            .resolve(&binding("broker"), "op-2", false, SystemTime::now())
            .await
            .expect_err("plain HTTP is refused");
        assert!(failure.starts_with(CREDENTIAL_UNAVAILABLE));
        assert!(failure.contains("plain HTTP"));
    }

    #[tokio::test]
    async fn missing_provider_fails_closed_without_secret_material() {
        let resolver = EgressCredential::new(providers());
        let failure = resolver
            .resolve(&binding("missing"), "op-3", true, SystemTime::now())
            .await
            .expect_err("missing provider is refused");
        assert!(failure.starts_with(CREDENTIAL_UNAVAILABLE));
        assert!(!failure.contains("tok-secret"));
    }

    #[tokio::test]
    async fn cached_lease_is_reused_within_its_window() {
        let resolver = EgressCredential::new(providers());
        let now = SystemTime::now();
        let first = resolver
            .resolve(&binding("broker"), "op-a", true, now)
            .await
            .expect("first resolve succeeds");
        let second = resolver
            .resolve(
                &binding("broker"),
                "op-b",
                true,
                now + Duration::from_millis(1),
            )
            .await
            .expect("cached resolve succeeds");
        assert_eq!(first.resolved_version, second.resolved_version);
        assert_eq!(first.value, second.value);
    }

    #[test]
    fn refusal_response_names_operation_without_header_injection() {
        let response = String::from_utf8(refused_response("op-9")).expect("UTF-8");
        assert!(response.starts_with("HTTP/1.1 502 CREDENTIAL_UNAVAILABLE\r\n"));
        assert!(response.contains("X-ADX-Egress-Operation-Id: op-9\r\n"));
        let unsafe_response = String::from_utf8(refused_response("evil\r\nX: y")).expect("UTF-8");
        assert!(unsafe_response.contains("X-ADX-Egress-Operation-Id: -\r\n"));
        assert!(!unsafe_response.contains("evil"));
    }

    #[test]
    fn unsafe_injection_material_is_rejected() {
        let plan = InjectionPlan {
            header: "Authorization".into(),
            scheme: "Bearer".into(),
            value: b"secret\r\nX-Injected: yes".to_vec(),
            resolved_version: "v1".into(),
        };
        let head = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n";
        assert!(inject_head(head, &plan).is_err());
    }
}
