//! Pure egress adjudication over an environment's static access rules.

use std::collections::BTreeMap;

use adx_core::access_control::AccessErrorCode;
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

const REASON_LIMIT: usize = 256;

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

/// Adjudicate a normalized request against one environment's rules. A
/// method or path miss is `PERMISSION_DENIED`; matching rules that disagree
/// on request header settings are refused (creation validation rejects such
/// configurations, and this remains the forward-plane defence).
pub fn adjudicate(config: &EnvironmentAccessConfig, request: &EgressRequest) -> Decision {
    let rules = config.rules();
    let first = rules.iter().enumerate().find(|(_, rule)| {
        rule.matches(&request.host, request.port, &request.method, &request.path)
    });
    let Some((rule_index, first_rule)) = first else {
        // TC steers an IP:port, not a Host. A different virtual host on
        // that endpoint retains ordinary HTTP service after destination checks.
        // Never apply this case to a method/path miss on a managed target.
        if rules.iter().any(|r| r.r#match.port == request.port)
            && !rules.iter().any(|r| {
                r.r#match.port == request.port && r.r#match.host.eq_ignore_ascii_case(&request.host)
            })
        {
            return Decision::Allow(Authorization {
                set_request_headers: BTreeMap::new(),
                rule_index: None,
            });
        }
        return Decision::Deny(Denial::new(
            AccessErrorCode::PermissionDenied,
            "no rule authorizes this request",
        ));
    };
    if rules.iter().any(|rule| {
        rule.matches(&request.host, request.port, &request.method, &request.path)
            && !same_request_headers(&rule.set_request_headers, &first_rule.set_request_headers)
    }) {
        return Decision::Deny(Denial::new(
            AccessErrorCode::InvalidArgument,
            "conflicting request header settings",
        ));
    }
    Decision::Allow(Authorization {
        set_request_headers: first_rule.set_request_headers.clone(),
        rule_index: Some(rule_index),
    })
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
