//! Pure egress adjudication (Egress requirement, module M2).
//!
//! [`adjudicate`] answers one normalized outbound request against one
//! installed [`AccessConfigEnvironment`]: policies whose TTL already expired
//! are skipped locally (no resync needed), HTTP rules are compared, and
//! multiple matching rules that disagree on the credential binding are
//! refused. The function performs no IO and holds no state: the caller (a
//! later orchestration module) owns the installed configuration, the install
//! liveness and the clocks.

use adx_core::access_control::{
    AccessConfigEnvironment, AccessErrorCode, CredentialBindingRef, MonitorBinding, PolicyRule,
    ResolvedAccessPolicy,
};

/// One outbound HTTP request for adjudication. The request side always
/// carries concrete values; only rules narrow with optional `method` /
/// `path_exact`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EgressRequest {
    pub scheme: String,
    pub host: String,
    pub port: u32,
    pub method: String,
    pub path: String,
}

/// One refusal with its classification and a sanitized, bounded reason.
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

/// Bound for sanitized reasons, decisions and audit details. Shared by the
/// caller's receipts and the audit journal through [`sanitize`].
pub(crate) const REASON_LIMIT: usize = 256;

/// Bounded printable reason, mirroring the receipt sanitizer.
pub(crate) fn sanitize(reason: String) -> String {
    let filtered: String = reason
        .chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ' || *c == '\t')
        .collect();
    filtered.trim().chars().take(REASON_LIMIT).collect()
}

/// An allow with its authorization evidence.
#[derive(Clone, Debug, PartialEq)]
pub struct Authorization {
    pub access_revision: u64,
    pub policy_id: String,
    pub policy_version: u64,
    pub rule_id: String,
    /// Every matched rule in frame order (module M13): the monitor chain's
    /// start summary attributes the authorization to all rules that
    /// contributed monitor bindings; `rule_id` above stays the single
    /// authorizing rule the audit decision record names.
    pub rule_ids: Vec<String>,
    pub binding_ref: Option<CredentialBindingRef>,
    /// Monitor bindings unioned from every matching rule (module M13),
    /// deduplicated by the (name, config) pair in frame order. Empty on
    /// rules that forward unmonitored.
    pub monitors: Vec<MonitorBinding>,
}

/// The adjudication result: deny with a classified reason, or allow with the
/// revision, policy, rule and optional credential binding it rests on.
#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    Allow(Authorization),
    Deny(Denial),
}

impl Decision {
    /// The decision outcome audit records.
    pub fn detail(&self) -> String {
        match self {
            Self::Allow(_) => "allow".into(),
            Self::Deny(denial) => format!("deny {}: {}", denial.code.as_str(), denial.reason),
        }
    }
}

/// Validate and normalize one request: lowercase scheme and host, uppercase
/// method, non-empty fields, a leading `/` on the path. Malformed requests
/// never reach rule matching.
pub fn normalize(request: &EgressRequest) -> Result<EgressRequest, Denial> {
    let EgressRequest {
        scheme,
        host,
        port,
        method,
        path,
    } = request;
    let scheme = scheme.trim().to_ascii_lowercase();
    let host = host.trim().to_ascii_lowercase();
    let method = method.trim().to_ascii_uppercase();
    let path = path.trim().to_string();
    if scheme.is_empty() || host.is_empty() || method.is_empty() || path.is_empty() {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request fields must not be empty",
        ));
    }
    if *port == 0 || *port > 65535 {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request port is out of range",
        ));
    }
    if !path.starts_with('/') {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request path must be absolute",
        ));
    }
    if !method.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(Denial::new(
            AccessErrorCode::InvalidArgument,
            "http request method must be alphabetic",
        ));
    }
    Ok(EgressRequest {
        scheme,
        host,
        port: *port,
        method,
        path,
    })
}

/// Adjudicate a normalized request against one installed configuration.
/// Policies past their local TTL are skipped entirely; a request answered
/// only by expired policies is denied with `policy expired` so audits can
/// distinguish natural expiry from an explicit revoke. Only
/// `INVALID_ARGUMENT` and `PERMISSION_DENIED` can leave adjudication itself;
/// `NOT_READY` and `CREDENTIAL_UNAVAILABLE` belong to the dispatch stages
/// the caller adds, and `STALE_REVISION` never crosses to nodes.
pub fn adjudicate(
    config: &AccessConfigEnvironment,
    request: &EgressRequest,
    now_ms: u64,
) -> Decision {
    // Matches in frame order: deterministic, stable across replays. Rules of
    // expired policies are examined too, so a request they would have
    // authorized is told apart from one no rule ever covered.
    let mut matches: Vec<(&ResolvedAccessPolicy, &PolicyRule)> = Vec::new();
    let mut expired_matches = 0usize;
    for policy in &config.policies {
        let expired = policy.expired(now_ms);
        for rule in &policy.definition.rules {
            if rule_matches(rule, request) {
                if expired {
                    expired_matches += 1;
                } else {
                    matches.push((policy, rule));
                }
            }
        }
    }
    if matches.is_empty() {
        if expired_matches > 0 {
            return Decision::Deny(Denial::new(
                AccessErrorCode::PermissionDenied,
                "policy expired",
            ));
        }
        return Decision::Deny(Denial::new(
            AccessErrorCode::PermissionDenied,
            "no http rule authorizes this request",
        ));
    }
    // Matching rules must agree on the credential binding they select.
    let first_binding = binding_key(matches[0].1);
    if matches
        .iter()
        .any(|(_, rule)| binding_key(rule) != first_binding)
    {
        return Decision::Deny(Denial::new(
            AccessErrorCode::InvalidArgument,
            "conflicting credential bindings",
        ));
    }
    let (policy, rule) = matches[0];
    // Monitor bindings union across every matching rule (module M13):
    // appended in frame order and deduplicated by the (name, config) pair,
    // so two rules binding the identical monitor collapse while the same
    // name with different configurations stays as two chain members.
    let mut monitors: Vec<MonitorBinding> = Vec::new();
    for (_, matched) in &matches {
        for binding in &matched.monitors {
            if !monitors.contains(binding) {
                monitors.push(binding.clone());
            }
        }
    }
    Decision::Allow(Authorization {
        access_revision: config.access_revision,
        policy_id: policy.id.clone(),
        policy_version: policy.version,
        rule_id: rule.id.clone(),
        rule_ids: matches
            .iter()
            .map(|(_, matched)| matched.id.clone())
            .collect(),
        binding_ref: rule.credential_binding_ref.clone(),
        monitors,
    })
}

fn binding_key(rule: &PolicyRule) -> Option<(String, u64)> {
    rule.credential_binding_ref
        .as_ref()
        .map(|reference| (reference.id.clone(), reference.version))
}

fn rule_matches(rule: &PolicyRule, request: &EgressRequest) -> bool {
    let http = &rule.match_;
    request.scheme.eq_ignore_ascii_case(&http.scheme)
        && request.host.eq_ignore_ascii_case(&http.host)
        && u32::from(http.port) == request.port
        && http
            .method
            .as_deref()
            .is_none_or(|rule_method| request.method.eq_ignore_ascii_case(rule_method))
        && http
            .path_exact
            .as_deref()
            .is_none_or(|rule_path| request.path == rule_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::access_control::{
        CredentialBindingDefinition, CredentialInject, CredentialRef, EgressTarget, HttpMatch,
        PolicyDefinition, ResolvedCredentialBinding,
    };

    fn http_rule(
        id: &str,
        method: Option<&str>,
        path: Option<&str>,
        binding: Option<&str>,
    ) -> PolicyRule {
        PolicyRule {
            id: id.into(),
            match_: HttpMatch {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
                method: method.map(str::to_string),
                path_exact: path.map(str::to_string),
            },
            credential_binding_ref: binding.map(|binding| CredentialBindingRef {
                id: binding.into(),
                version: 1,
            }),
            monitors: Vec::new(),
        }
    }

    fn policy(
        id: &str,
        version: u64,
        rules: Vec<PolicyRule>,
        expires: Option<u64>,
    ) -> ResolvedAccessPolicy {
        ResolvedAccessPolicy {
            id: id.into(),
            version,
            expires_at_unix_ms: expires,
            definition: PolicyDefinition {
                id: id.into(),
                rules,
            },
        }
    }

    fn binding(id: &str, version: u64) -> ResolvedCredentialBinding {
        ResolvedCredentialBinding {
            tenant_id: "tenant-a".into(),
            id: id.into(),
            version,
            definition: CredentialBindingDefinition {
                id: id.into(),
                credential_ref: CredentialRef {
                    provider: "demo".into(),
                    secret_id: "team-demo/code-bot".into(),
                    version: "current".into(),
                },
                target: EgressTarget {
                    scheme: "https".into(),
                    host: "code.example.com".into(),
                    port: 443,
                },
                inject: CredentialInject {
                    header: "Authorization".into(),
                    scheme: "Bearer".into(),
                },
            },
        }
    }

    fn config(revision: u64, policies: Vec<ResolvedAccessPolicy>) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: revision,
            removed: false,
            policies,
            bindings: vec![binding("cb-code-pr", 1)],
        }
    }

    fn http_request() -> EgressRequest {
        EgressRequest {
            scheme: "HTTPS".into(),
            host: "Code.Example.com".into(),
            port: 443,
            method: "post".into(),
            path: "/repos/demo/app/pulls".into(),
        }
    }

    #[test]
    fn normalize_lowercases_scheme_host_and_uppercases_method() {
        let normalized = normalize(&http_request()).unwrap();
        let EgressRequest {
            scheme,
            host,
            method,
            path,
            ..
        } = normalized;
        assert_eq!(
            (
                scheme.as_str(),
                host.as_str(),
                method.as_str(),
                path.as_str()
            ),
            ("https", "code.example.com", "POST", "/repos/demo/app/pulls")
        );
    }

    #[test]
    fn normalize_rejects_malformed_http_requests() {
        for request in [
            EgressRequest {
                scheme: String::new(),
                host: "h".into(),
                port: 443,
                method: "GET".into(),
                path: "/".into(),
            },
            EgressRequest {
                scheme: "https".into(),
                host: "h".into(),
                port: 0,
                method: "GET".into(),
                path: "/".into(),
            },
            EgressRequest {
                scheme: "https".into(),
                host: "h".into(),
                port: 65_536,
                method: "GET".into(),
                path: "/".into(),
            },
            EgressRequest {
                scheme: "https".into(),
                host: "h".into(),
                port: 443,
                method: "GET".into(),
                path: "no-slash".into(),
            },
            EgressRequest {
                scheme: "https".into(),
                host: "h".into(),
                port: 443,
                method: "GET 1".into(),
                path: "/".into(),
            },
        ] {
            let denial = normalize(&request).unwrap_err();
            assert_eq!(denial.code, AccessErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn exact_http_rule_allows_and_carries_the_binding() {
        let config = config(
            2,
            vec![policy(
                "code-pr",
                1,
                vec![http_rule(
                    "create-pr",
                    Some("POST"),
                    Some("/repos/demo/app/pulls"),
                    Some("cb-code-pr"),
                )],
                None,
            )],
        );
        let decision = adjudicate(&config, &normalize(&http_request()).unwrap(), 1_000);
        let Decision::Allow(authorization) = decision else {
            panic!("expected an allow");
        };
        assert_eq!(authorization.access_revision, 2);
        assert_eq!(authorization.policy_id, "code-pr");
        assert_eq!(authorization.policy_version, 1);
        assert_eq!(authorization.rule_id, "create-pr");
        assert_eq!(
            authorization.binding_ref,
            Some(CredentialBindingRef {
                id: "cb-code-pr".into(),
                version: 1
            })
        );
    }

    #[test]
    fn adjudicate_unions_monitors_of_matching_rules() {
        let monitor = |name: &str, config: &str| MonitorBinding {
            name: name.into(),
            config: serde_json::from_str(config).expect("test config"),
        };
        let mut narrow = http_rule(
            "create-pr",
            Some("POST"),
            Some("/repos/demo/app/pulls"),
            Some("cb-code-pr"),
        );
        narrow.monitors = vec![
            monitor("byte_budget", r#"{"maxRequestBytes": 4096}"#),
            monitor("duration", r#"{"maxMillis": 5000}"#),
        ];
        // A wider rule on the same binding also matches. It repeats the
        // identical byte_budget (deduplicated), binds the same name with a
        // different configuration (kept as a second chain member) and adds
        // one more monitor.
        let mut wide = http_rule("any-post", Some("POST"), None, Some("cb-code-pr"));
        wide.monitors = vec![
            monitor("byte_budget", r#"{"maxRequestBytes": 4096}"#),
            monitor("byte_budget", r#"{"maxRequestBytes": 8192}"#),
            monitor("token_budget", r#"{"maxTokens": 100}"#),
        ];
        let frame = config(
            2,
            vec![policy("code-pr", 1, vec![narrow, wide.clone()], None)],
        );
        let decision = adjudicate(&frame, &normalize(&http_request()).unwrap(), 1_000);
        let Decision::Allow(authorization) = decision else {
            panic!("expected an allow");
        };
        assert_eq!(
            authorization.monitors,
            vec![
                monitor("byte_budget", r#"{"maxRequestBytes": 4096}"#),
                monitor("duration", r#"{"maxMillis": 5000}"#),
                monitor("byte_budget", r#"{"maxRequestBytes": 8192}"#),
                monitor("token_budget", r#"{"maxTokens": 100}"#),
            ]
        );
        // The full match set rides along for the monitor start summary.
        assert_eq!(authorization.rule_ids, vec!["create-pr", "any-post"]);

        // The credential-binding agreement check is unaffected by monitors:
        // two matching rules that disagree on the binding still deny.
        let mut other_binding = http_rule("other-binding", Some("POST"), None, Some("cb-other"));
        other_binding.monitors = vec![monitor("duration", r#"{"maxMillis": 5000}"#)];
        let conflicting = config(
            2,
            vec![policy(
                "code-pr",
                1,
                vec![wide.clone(), other_binding],
                None,
            )],
        );
        let decision = adjudicate(&conflicting, &normalize(&http_request()).unwrap(), 1_000);
        assert!(matches!(decision, Decision::Deny(_)));
    }

    #[test]
    fn narrowing_dimensions_reject_as_no_http_rule() {
        let config = config(
            2,
            vec![policy(
                "code-pr",
                1,
                vec![http_rule(
                    "create-pr",
                    Some("POST"),
                    Some("/repos/demo/app/pulls"),
                    None,
                )],
                None,
            )],
        );
        for (request, reason) in [
            (
                EgressRequest {
                    scheme: "https".into(),
                    host: "code.example.com".into(),
                    port: 443,
                    method: "GET".into(),
                    path: "/repos/demo/app/pulls".into(),
                },
                "method",
            ),
            (
                EgressRequest {
                    scheme: "https".into(),
                    host: "code.example.com".into(),
                    port: 443,
                    method: "POST".into(),
                    path: "/repos/demo/other/pulls".into(),
                },
                "path",
            ),
            (
                EgressRequest {
                    scheme: "https".into(),
                    host: "other.example.com".into(),
                    port: 443,
                    method: "POST".into(),
                    path: "/repos/demo/app/pulls".into(),
                },
                "host",
            ),
            (
                EgressRequest {
                    scheme: "https".into(),
                    host: "code.example.com".into(),
                    port: 8443,
                    method: "POST".into(),
                    path: "/repos/demo/app/pulls".into(),
                },
                "port",
            ),
        ] {
            let decision = adjudicate(&config, &normalize(&request).unwrap(), 1_000);
            let Decision::Deny(denial) = decision else {
                panic!("expected a deny for {reason}");
            };
            assert_eq!(denial.code, AccessErrorCode::PermissionDenied, "{reason}");
            assert!(denial.reason.contains("http rule"), "{reason}");
        }
    }

    #[test]
    fn expired_policies_are_skipped_locally_without_any_frame() {
        let config = config(
            2,
            vec![policy(
                "code-pr",
                1,
                vec![http_rule(
                    "create-pr",
                    Some("POST"),
                    Some("/repos/demo/app/pulls"),
                    None,
                )],
                Some(2_000),
            )],
        );
        let before = adjudicate(&config, &normalize(&http_request()).unwrap(), 1_999);
        assert!(matches!(before, Decision::Allow(_)));
        let after = adjudicate(&config, &normalize(&http_request()).unwrap(), 2_000);
        let Decision::Deny(denial) = after else {
            panic!("expected expiry to deny");
        };
        assert_eq!(denial.code, AccessErrorCode::PermissionDenied);
        assert_eq!(denial.reason, "policy expired");
    }

    #[test]
    fn expiry_of_one_policy_leaves_others_active() {
        let config = config(
            2,
            vec![
                policy(
                    "short",
                    1,
                    vec![http_rule("a", None, None, None)],
                    Some(1_000),
                ),
                policy("long", 1, vec![http_rule("b", None, None, None)], None),
            ],
        );
        let decision = adjudicate(&config, &normalize(&http_request()).unwrap(), 2_000);
        let Decision::Allow(authorization) = decision else {
            panic!("the unexpired policy must still authorize");
        };
        assert_eq!(authorization.policy_id, "long");
    }

    #[test]
    fn expired_coverage_is_distinguished_from_no_coverage() {
        // A co-resident unexpired policy keeps the lease alive, so the
        // all-expired shortcut cannot fire; the request the expired policy
        // covered still deserves its own auditable reason.
        let mut model_rule = http_rule("use-model", None, None, None);
        model_rule.match_.host = "model.example.com".into();
        let config = config(
            2,
            vec![
                policy("model-access", 1, vec![model_rule], None),
                policy(
                    "code-pr",
                    1,
                    vec![http_rule(
                        "create-pr",
                        Some("POST"),
                        Some("/repos/demo/app/pulls"),
                        None,
                    )],
                    Some(2_000),
                ),
            ],
        );
        let decision = adjudicate(&config, &normalize(&http_request()).unwrap(), 2_000);
        let Decision::Deny(denial) = decision else {
            panic!("expected the expired coverage to deny");
        };
        assert_eq!(denial.code, AccessErrorCode::PermissionDenied);
        assert_eq!(denial.reason, "policy expired");
        // A request no rule ever covered keeps the generic reason even while
        // some other policy is expired.
        let uncovered = EgressRequest {
            scheme: "https".into(),
            host: "other.example.com".into(),
            port: 443,
            method: "POST".into(),
            path: "/x".into(),
        };
        let decision = adjudicate(&config, &normalize(&uncovered).unwrap(), 2_000);
        let Decision::Deny(denial) = decision else {
            panic!("expected the uncovered request to deny");
        };
        assert_eq!(denial.reason, "no http rule authorizes this request");
    }

    #[test]
    fn disagreeing_bindings_conflict_and_identical_ones_do_not() {
        let same = config(
            2,
            vec![
                policy(
                    "one",
                    1,
                    vec![http_rule("a", None, None, Some("cb-x"))],
                    None,
                ),
                policy(
                    "two",
                    1,
                    vec![http_rule("b", None, None, Some("cb-x"))],
                    None,
                ),
            ],
        );
        assert!(matches!(
            adjudicate(&same, &normalize(&http_request()).unwrap(), 1_000),
            Decision::Allow(_)
        ));
        let conflicting = config(
            2,
            vec![
                policy(
                    "one",
                    1,
                    vec![http_rule("a", None, None, Some("cb-x"))],
                    None,
                ),
                policy(
                    "two",
                    1,
                    vec![http_rule("b", None, None, Some("cb-y"))],
                    None,
                ),
            ],
        );
        let decision = adjudicate(&conflicting, &normalize(&http_request()).unwrap(), 1_000);
        let Decision::Deny(denial) = decision else {
            panic!("expected a conflict refusal");
        };
        assert_eq!(denial.code, AccessErrorCode::InvalidArgument);
        assert_eq!(denial.reason, "conflicting credential bindings");
    }

    #[test]
    fn first_match_wins_deterministically_in_frame_order() {
        let config = config(
            2,
            vec![
                policy("alpha", 1, vec![http_rule("a", None, None, None)], None),
                policy("beta", 2, vec![http_rule("b", None, None, None)], None),
            ],
        );
        let Decision::Allow(authorization) =
            adjudicate(&config, &normalize(&http_request()).unwrap(), 1_000)
        else {
            panic!("expected an allow");
        };
        assert_eq!(
            (
                authorization.policy_id.as_str(),
                authorization.policy_version
            ),
            ("alpha", 1)
        );
    }

    #[test]
    fn a_tombstone_frame_denies_everything_as_uncovered() {
        let tombstone = AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 5,
            removed: true,
            policies: vec![],
            bindings: vec![],
        };
        let decision = adjudicate(&tombstone, &normalize(&http_request()).unwrap(), 1_000);
        let Decision::Deny(denial) = decision else {
            panic!("expected a deny");
        };
        assert_eq!(denial.code, AccessErrorCode::PermissionDenied);
        assert_eq!(denial.reason, "no http rule authorizes this request");
    }

    #[test]
    fn denial_details_carry_the_classification() {
        let denial = Denial::new(AccessErrorCode::NotReady, "deactivated lease");
        assert_eq!(denial.reason, "deactivated lease");
        let noisy = Denial::new(AccessErrorCode::NotReady, "multi\nline\u{7} control");
        assert_eq!(noisy.reason, "multiline control");
        let long = Denial::new(AccessErrorCode::NotReady, "x".repeat(10_000));
        assert_eq!(long.reason.len(), 256);
    }
}
