//! Pure egress adjudication over an environment's static access rules.

use std::collections::BTreeMap;

use adx_core::access_control::{
    AccessConfigEnvironment, AccessErrorCode, CredentialBindingRef, MonitorBinding,
};
use adx_core::inline_access::EnvironmentAccessConfig;

/// One outbound HTTP request for adjudication. `path` is the request-target
/// path, possibly carrying a query string; adjudication strips the query
/// before matching `pathExact`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EgressRequest {
    pub host: String,
    pub port: u16,
    pub method: String,
    pub path: String,
}

/// One refusal with its classification and a bounded reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Denial {
    pub code: AccessErrorCode,
    pub reason: String,
}

impl Denial {
    pub fn new(code: AccessErrorCode, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: sanitize(reason.into()),
        }
    }
}

pub(crate) const REASON_LIMIT: usize = 256;

pub(crate) fn sanitize(reason: String) -> String {
    let filtered: String = reason
        .chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ' || *c == '\t')
        .collect();
    filtered.trim().chars().take(REASON_LIMIT).collect()
}

/// An allow with the request headers selected by the matched rule and the
/// zero-based `rule_index` of that rule in the submitted rule list. Header
/// values are carried only toward the forwarding composition step and are
/// never included in audit/debug output.
#[derive(Clone, PartialEq)]
pub struct Authorization {
    pub set_request_headers: BTreeMap<String, String>,
    pub rule_index: Option<usize>,
    pub access_revision: u64,
    pub policy_id: Option<String>,
    pub policy_version: Option<u64>,
    pub rule_id: Option<String>,
    pub rule_ids: Vec<String>,
    pub binding_ref: Option<CredentialBindingRef>,
    pub monitors: Vec<MonitorBinding>,
}

impl std::fmt::Debug for Authorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Authorization")
            .field(
                "set_request_headers",
                &self.set_request_headers.keys().collect::<Vec<_>>(),
            )
            .field("rule_index", &self.rule_index)
            .field("access_revision", &self.access_revision)
            .field("policy", &self.policy_id)
            .field("policy_version", &self.policy_version)
            .field("rule_id", &self.rule_id)
            .field("rule_ids", &self.rule_ids)
            .field("binding_ref", &self.binding_ref)
            .field("monitor_count", &self.monitors.len())
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    Allow(Authorization),
    Deny(Denial),
}

fn same_request_headers(left: &BTreeMap<String, String>, right: &BTreeMap<String, String>) -> bool {
    left.len() == right.len()
        && left.iter().all(|(name, value)| {
            right.iter().any(|(other, other_value)| {
                name.eq_ignore_ascii_case(other) && value == other_value
            })
        })
}

/// Validate and normalize one request.
pub fn normalize(request: &EgressRequest) -> Result<EgressRequest, Denial> {
    let host = request.host.trim().to_ascii_lowercase();
    let method = request.method.trim().to_ascii_uppercase();
    let path = request.path.trim();
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_ascii_whitespace() || c.is_ascii_control())
        || method.is_empty()
        || path.is_empty()
    {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request fields must not be empty or contain control characters",
        ));
    }
    if !path.starts_with('/') || path.bytes().any(|b| b == b' ' || b < 0x21 || b == 0x7f) {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request path must be absolute",
        ));
    }
    let matched_path = path.split_once('?').map_or(path, |(path, _)| path);
    Ok(EgressRequest {
        host,
        port: request.port,
        method,
        path: matched_path.to_string(),
    })
}

/// One rule compiled from either an inline environment configuration or a
/// resolved policy. Inline and policy rules share the same matching,
/// conflict, header and monitor-union semantics; `terminates_tls` on the
/// enclosing [`CompiledAccess`] keeps the two configuration kinds'
/// connection-level differences (inline refuses TLS, policy terminates it).
#[derive(Clone, Debug, PartialEq)]
struct CompiledRule {
    scheme: String,
    host: String,
    port: u16,
    method: Option<String>,
    path_exact: Option<String>,
    set_request_headers: BTreeMap<String, String>,
    binding_ref: Option<CredentialBindingRef>,
    monitors: Vec<MonitorBinding>,
    policy_id: Option<String>,
    policy_version: Option<u64>,
    rule_id: Option<String>,
    rule_index: Option<usize>,
    expires_at_unix_ms: Option<u64>,
}

/// One environment's effective access configuration compiled at install
/// time from either the inline create-time configuration or the resolved
/// policy frame. Adjudication runs one scan over these rules; the origin
/// only controls TLS capability and inline virtual-host passthrough.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledAccess {
    access_revision: u64,
    terminates_tls: bool,
    rules: Vec<CompiledRule>,
    bindings: Vec<adx_core::access_control::ResolvedCredentialBinding>,
}

impl CompiledAccess {
    /// Compile a static inline environment configuration. Inline access is
    /// plain HTTP only (`terminates_tls` false) and fixed at revision 1.
    pub fn from_inline(config: &EnvironmentAccessConfig) -> adx_core::Result<Self> {
        config.validate()?;
        let rules = config
            .rules()
            .iter()
            .enumerate()
            .map(|(index, rule)| CompiledRule {
                scheme: rule.r#match.scheme.to_ascii_lowercase(),
                host: rule.r#match.host.to_ascii_lowercase(),
                port: rule.r#match.port,
                method: rule
                    .r#match
                    .method
                    .as_ref()
                    .map(|method| method.to_ascii_uppercase()),
                path_exact: rule.r#match.path_exact.clone(),
                set_request_headers: rule.set_request_headers.clone(),
                binding_ref: None,
                monitors: Vec::new(),
                policy_id: None,
                policy_version: None,
                rule_id: None,
                rule_index: Some(index),
                expires_at_unix_ms: None,
            })
            .collect();
        Ok(Self {
            access_revision: 1,
            terminates_tls: false,
            rules,
            bindings: Vec::new(),
        })
    }

    /// Compile a resolved policy access configuration. Policy configurations
    /// terminate TLS and carry credential bindings and monitors.
    pub fn from_policy(config: &AccessConfigEnvironment) -> adx_core::Result<Self> {
        config.validate()?;
        let mut rules = Vec::new();
        for policy in &config.policies {
            for rule in &policy.definition.rules {
                rules.push(CompiledRule {
                    scheme: rule.match_.scheme.to_ascii_lowercase(),
                    host: rule.match_.host.to_ascii_lowercase(),
                    port: rule.match_.port,
                    method: rule
                        .match_
                        .method
                        .as_ref()
                        .map(|method| method.to_ascii_uppercase()),
                    path_exact: rule.match_.path_exact.clone(),
                    set_request_headers: BTreeMap::new(),
                    binding_ref: rule.credential_binding_ref.clone(),
                    monitors: rule.monitors.clone(),
                    policy_id: Some(policy.id.clone()),
                    policy_version: Some(policy.version),
                    rule_id: Some(rule.id.clone()),
                    rule_index: None,
                    expires_at_unix_ms: policy.expires_at_unix_ms,
                });
            }
        }
        Ok(Self {
            access_revision: config.access_revision,
            terminates_tls: true,
            rules,
            bindings: config.bindings.clone(),
        })
    }

    /// Empty policy-shaped access used before the first frame arrives for an
    /// adopted runtime: denies every request until truth is installed.
    pub(crate) fn empty_policy() -> Self {
        Self {
            access_revision: 1,
            terminates_tls: true,
            rules: Vec::new(),
            bindings: Vec::new(),
        }
    }

    pub fn access_revision(&self) -> u64 {
        self.access_revision
    }

    /// Whether this configuration's encrypted connections are terminated by
    /// the Relay front door. Inline configurations do not terminate TLS.
    pub fn terminates_tls(&self) -> bool {
        self.terminates_tls
    }

    /// Whether any rule carries a credential binding or monitor, i.e. the
    /// configuration protects material that must not be cached or run after
    /// its lease lapses.
    pub fn protects(&self) -> bool {
        self.rules
            .iter()
            .any(|rule| rule.binding_ref.is_some() || !rule.monitors.is_empty())
    }

    pub fn bindings(&self) -> &[adx_core::access_control::ResolvedCredentialBinding] {
        &self.bindings
    }

    pub fn credential_binding(
        &self,
        reference: &CredentialBindingRef,
    ) -> Option<&adx_core::access_control::ResolvedCredentialBinding> {
        self.bindings
            .iter()
            .find(|binding| binding.id == reference.id && binding.version == reference.version)
    }

    /// Adjudicate one normalized request. Expired policy rules are skipped;
    /// a request covered only by expired rules is refused as expired.
    /// Matching rules must agree on the credential binding and request
    /// header settings; monitor bindings are unioned in match order.
    pub fn adjudicate(&self, scheme: &str, request: &EgressRequest, now_ms: u64) -> Decision {
        let mut matches: Vec<&CompiledRule> = Vec::new();
        let mut expired_matches = 0usize;
        for rule in &self.rules {
            if !rule.matches(scheme, request) {
                continue;
            }
            if rule
                .expires_at_unix_ms
                .is_some_and(|expires| expires <= now_ms)
            {
                expired_matches += 1;
            } else {
                matches.push(rule);
            }
        }
        let Some(first) = matches.first().copied() else {
            if expired_matches > 0 {
                return Decision::Deny(Denial::new(
                    AccessErrorCode::PermissionDenied,
                    "policy expired",
                ));
            }
            // Inline access steers an IP:port, not a Host. A different
            // virtual host on that endpoint retains ordinary HTTP service
            // after destination checks. Never apply this case to a
            // method/path miss on a managed target or to policy snapshots.
            if !self.terminates_tls
                && scheme.eq_ignore_ascii_case("http")
                && self.rules.iter().any(|rule| rule.port == request.port)
                && !self.rules.iter().any(|rule| {
                    rule.port == request.port && rule.host.eq_ignore_ascii_case(&request.host)
                })
            {
                return Decision::Allow(Authorization {
                    set_request_headers: BTreeMap::new(),
                    rule_index: None,
                    access_revision: self.access_revision,
                    policy_id: None,
                    policy_version: None,
                    rule_id: None,
                    rule_ids: Vec::new(),
                    binding_ref: None,
                    monitors: Vec::new(),
                });
            }
            return Decision::Deny(Denial::new(
                AccessErrorCode::PermissionDenied,
                "no rule authorizes this request",
            ));
        };
        let first_binding = first
            .binding_ref
            .as_ref()
            .map(|reference| (reference.id.clone(), reference.version));
        if matches.iter().any(|rule| {
            rule.binding_ref
                .as_ref()
                .map(|reference| (reference.id.clone(), reference.version))
                != first_binding
        }) {
            return Decision::Deny(Denial::new(
                AccessErrorCode::InvalidArgument,
                "conflicting credential bindings",
            ));
        }
        if matches.iter().any(|rule| {
            !same_request_headers(&rule.set_request_headers, &first.set_request_headers)
        }) {
            return Decision::Deny(Denial::new(
                AccessErrorCode::InvalidArgument,
                "conflicting request header settings",
            ));
        }
        let mut monitors: Vec<MonitorBinding> = Vec::new();
        for rule in &matches {
            for binding in &rule.monitors {
                if !monitors.contains(binding) {
                    monitors.push(binding.clone());
                }
            }
        }
        Decision::Allow(Authorization {
            set_request_headers: first.set_request_headers.clone(),
            rule_index: first.rule_index,
            access_revision: self.access_revision,
            policy_id: first.policy_id.clone(),
            policy_version: first.policy_version,
            rule_id: first.rule_id.clone(),
            rule_ids: matches
                .iter()
                .filter_map(|rule| rule.rule_id.clone())
                .collect(),
            binding_ref: first.binding_ref.clone(),
            monitors,
        })
    }
}

impl CompiledRule {
    fn host_matches(&self, host: &str) -> bool {
        if let Some(suffix) = self.host.strip_prefix("*.") {
            let suffix = suffix.to_ascii_lowercase();
            let Some(index) = host.len().checked_sub(suffix.len()) else {
                return false;
            };
            if index == 0 || !host[index..].eq_ignore_ascii_case(&suffix) {
                return false;
            }
            let prefix = &host[..index];
            let Some(label) = prefix.strip_suffix('.') else {
                return false;
            };
            !label.is_empty() && label.split('.').all(|part| !part.is_empty())
        } else {
            self.host.eq_ignore_ascii_case(host)
        }
    }

    fn matches(&self, scheme: &str, request: &EgressRequest) -> bool {
        scheme.eq_ignore_ascii_case(&self.scheme)
            && self.host_matches(&request.host)
            && self.port == request.port
            && self
                .method
                .as_deref()
                .is_none_or(|method| request.method.eq_ignore_ascii_case(method))
            && self
                .path_exact
                .as_deref()
                .is_none_or(|path| request.path == path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::inline_access::{EgressMatch, EgressRule};

    fn rule(
        host: &str,
        port: u16,
        method: Option<&str>,
        path_exact: Option<&str>,
        headers: &[(&str, &str)],
    ) -> EgressRule {
        EgressRule {
            r#match: EgressMatch {
                scheme: "http".into(),
                host: host.into(),
                port,
                method: method.map(str::to_string),
                path_exact: path_exact.map(str::to_string),
            },
            set_request_headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        }
    }

    fn config() -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(adx_core::inline_access::InlinePolicy {
                rules: vec![
                    rule(
                        "reports.example.test",
                        80,
                        Some("POST"),
                        Some("/v1/reports"),
                        &[("X-API-Key", "secret"), ("X-Report-Source", "build-agent")],
                    ),
                    rule("docs.example.test", 80, Some("GET"), None, &[]),
                    rule("docs.example.test", 80, Some("GET"), Some("/guide"), &[]),
                ],
            }),
        }
    }

    fn compiled(config: &EnvironmentAccessConfig) -> CompiledAccess {
        CompiledAccess::from_inline(config).unwrap()
    }

    fn adjudicate(config: &EnvironmentAccessConfig, request: &EgressRequest) -> Decision {
        compiled(config).adjudicate("http", request, 0)
    }

    fn request(host: &str, port: u16, method: &str, path: &str) -> EgressRequest {
        normalize(&EgressRequest {
            host: host.into(),
            port,
            method: method.into(),
            path: path.into(),
        })
        .unwrap()
    }

    #[test]
    fn matching_rule_allows_and_supplies_all_configured_headers() {
        let decision = adjudicate(
            &config(),
            &request("REPORTS.Example.test", 80, "post", "/v1/reports"),
        );
        let Decision::Allow(authorization) = decision else {
            panic!("expected allow");
        };
        assert_eq!(authorization.rule_index, Some(0));
        assert_eq!(
            authorization.set_request_headers.get("X-API-Key"),
            Some(&"secret".to_string())
        );
        assert_eq!(
            authorization.set_request_headers.get("X-Report-Source"),
            Some(&"build-agent".to_string())
        );
        assert!(matches!(
            adjudicate(
                &config(),
                &request("reports.example.test", 80, "GET", "/v1/reports")
            ),
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
    }

    #[test]
    fn query_string_is_not_part_of_path_matching() {
        assert!(matches!(
            adjudicate(
                &config(),
                &request("reports.example.test", 80, "POST", "/v1/reports?dry=1")
            ),
            Decision::Allow(_)
        ));
        assert!(matches!(
            adjudicate(
                &config(),
                &request("reports.example.test", 80, "POST", "/v1/reports/extra?x=1")
            ),
            Decision::Deny(_)
        ));
    }

    #[test]
    fn empty_config_denies_all_and_hosts_are_exact() {
        assert!(matches!(
            adjudicate(
                &EnvironmentAccessConfig::default(),
                &request("reports.example.test", 80, "POST", "/v1/reports")
            ),
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
        assert!(matches!(
            adjudicate(
                &config(),
                &request("sub.docs.example.test", 80, "GET", "/guide")
            ),
            Decision::Allow(Authorization {
                rule_index: None,
                ..
            })
        ));
        assert!(matches!(
            adjudicate(
                &config(),
                &request("docs.example.test", 80, "GET", "/guide")
            ),
            Decision::Allow(Authorization {
                rule_index: Some(1),
                ..
            })
        ));
        assert!(matches!(
            adjudicate(
                &config(),
                &request("docs.example.test", 80, "GET", "/guide?x=1")
            ),
            Decision::Allow(Authorization {
                rule_index: Some(1),
                ..
            })
        ));
    }

    #[test]
    fn compiled_policy_skips_expired_rules_and_unions_monitors() {
        use adx_core::access_control::{
            HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
        };
        let policy = |id: &str, expires: Option<u64>, monitor: &str| ResolvedAccessPolicy {
            id: id.into(),
            version: 1,
            expires_at_unix_ms: expires,
            definition: PolicyDefinition {
                id: id.into(),
                rules: vec![PolicyRule {
                    id: format!("{id}-rule"),
                    match_: HttpMatch {
                        scheme: "https".into(),
                        host: "api.example.test".into(),
                        port: 443,
                        method: Some("GET".into()),
                        path_exact: None,
                    },
                    credential_binding_ref: None,
                    monitors: vec![MonitorBinding {
                        name: monitor.into(),
                        config: serde_json::json!({}),
                    }],
                }],
            },
        };
        let access = CompiledAccess::from_policy(&AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 2,
            policies: vec![policy("live", None, "m1"), policy("stale", Some(10), "m2")],
            bindings: Vec::new(),
            creation_generation: 1,
            creation_request_id: "create-1".into(),
        })
        .unwrap();
        let Decision::Allow(authorization) =
            access.adjudicate("https", &request("api.example.test", 443, "GET", "/"), 20)
        else {
            panic!("expected allow");
        };
        assert_eq!(authorization.access_revision, 2);
        assert_eq!(authorization.rule_ids, vec!["live-rule".to_string()]);
        assert_eq!(authorization.monitors.len(), 1);
        assert_eq!(authorization.monitors[0].name, "m1");
        let expired_only = CompiledAccess::from_policy(&AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 2,
            policies: vec![policy("stale", Some(10), "m2")],
            bindings: Vec::new(),
            creation_generation: 1,
            creation_request_id: "create-1".into(),
        })
        .unwrap();
        assert!(matches!(
            expired_only.adjudicate("https", &request("api.example.test", 443, "GET", "/"), 20),
            Decision::Deny(Denial { reason, .. }) if reason == "policy expired"
        ));
    }

    #[test]
    fn policy_wildcard_matches_only_proper_subdomains_case_insensitively() {
        use adx_core::access_control::{
            HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
        };
        let policy = ResolvedAccessPolicy {
            id: "wild".into(),
            version: 1,
            expires_at_unix_ms: Some(10),
            definition: PolicyDefinition {
                id: "wild".into(),
                rules: vec![PolicyRule {
                    id: "sub".into(),
                    match_: HttpMatch {
                        scheme: "https".into(),
                        host: "*.example.com".into(),
                        port: 443,
                        method: Some("GET".into()),
                        path_exact: Some("/v1".into()),
                    },
                    credential_binding_ref: None,
                    monitors: Vec::new(),
                }],
            },
        };
        let access = CompiledAccess::from_policy(&AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 2,
            policies: vec![policy.clone()],
            bindings: Vec::new(),
            creation_generation: 1,
            creation_request_id: "create-1".into(),
        })
        .unwrap();
        for host in ["api.example.com", "A.B.Example.com"] {
            assert!(matches!(
                access.adjudicate("https", &request(host, 443, "GET", "/v1"), 5),
                Decision::Allow(_)
            ));
        }
        for host in [
            "example.com",
            ".example.com",
            "badexample.com",
            "example.com.attacker.net",
            "api.example.com.attacker.net",
        ] {
            assert!(matches!(
                access.adjudicate("https", &request(host, 443, "GET", "/v1"), 5),
                Decision::Deny(Denial {
                    code: AccessErrorCode::PermissionDenied,
                    ..
                })
            ));
        }
        assert!(matches!(
            access.adjudicate("https", &request("api.example.com", 443, "POST", "/v1"), 5),
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
        assert!(matches!(
            access.adjudicate(
                "https",
                &request("api.example.com", 443, "GET", "/other"),
                5
            ),
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
        assert!(matches!(
            access.adjudicate("https", &request("api.example.com", 443, "GET", "/v1"), 10),
            Decision::Deny(Denial { reason, .. }) if reason == "policy expired"
        ));
    }

    #[test]
    fn normalize_rejects_malformed_requests() {
        for (host, method, path) in [
            ("", "GET", "/"),
            ("h", "", "/"),
            ("h", "GET", "no-slash"),
            ("bad host", "GET", "/"),
        ] {
            let denial = normalize(&EgressRequest {
                host: host.into(),
                port: 80,
                method: method.into(),
                path: path.into(),
            })
            .unwrap_err();
            assert_eq!(denial.code, AccessErrorCode::InvalidArgument);
        }
    }
}
