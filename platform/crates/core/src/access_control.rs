//! Static inline egress access configuration attached to an environment.
//!
//! Presence of the configuration in the environment spec marks the
//! environment as access-managed for its whole lifetime: only HTTP/1.1
//! requests matching a rule in `inlinePolicy.rules` are allowed, and each
//! matched rule supplies an optional set of request headers written before
//! forwarding. An explicit `inlinePolicy` carries 1..=100 rules; an empty
//! configuration (`access: {}`) stays managed and denies all egress.
//! There is no publication, revision, expiry or runtime update path.
use crate::{Error, Result};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub const MAX_RULES: usize = 100;
pub const MAX_PATH_BYTES: usize = 1024;
pub const MAX_HOST_BYTES: usize = 253;
pub const MAX_HEADER_NAME_BYTES: usize = 128;
pub const MAX_HEADER_VALUE_BYTES: usize = 8192;
pub const METHODS: [&str; 7] = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"];
pub const HTTP_SCHEME: &str = "http";
pub const DEFAULT_PORT: u16 = 80;
/// Capability advertised by a Coordinator that understands the create-time
/// inline access field and validates it before scheduling.
pub const INLINE_ACCESS_CAPABILITY_V1: &str = "inline-access-v1";

const FORBIDDEN_REQUEST_HEADERS: [&str; 10] = [
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "upgrade",
    "keep-alive",
    "te",
    "trailer",
    "proxy-connection",
    "expect",
];

fn default_scheme() -> String {
    HTTP_SCHEME.into()
}

fn default_port() -> u16 {
    DEFAULT_PORT
}

fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_HEADER_NAME_BYTES
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn forbidden_control_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    FORBIDDEN_REQUEST_HEADERS.contains(&lower.as_str())
}

fn valid_header_value(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_HEADER_VALUE_BYTES
        && !value.trim_matches(|c| c == ' ' || c == '\t').is_empty()
        && value
            .bytes()
            .all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
}

/// Validate one configured request header name/value pair. Error messages
/// name the header only and never include its value.
pub fn validate_request_header(name: &str, value: &str) -> Result<()> {
    if !valid_header_name(name) {
        return Err(Error::Invalid(
            "request header name must be a valid HTTP header token".into(),
        ));
    }
    if forbidden_control_header(name) {
        return Err(Error::Invalid(format!(
            "request header {name} is a control header and cannot be overridden"
        )));
    }
    if !valid_header_value(value) {
        return Err(Error::Invalid(format!(
            "request header {name} value must be a non-empty printable ASCII string within 8192 bytes"
        )));
    }
    Ok(())
}

fn validate_header_map(headers: &BTreeMap<String, String>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (name, value) in headers {
        validate_request_header(name, value)?;
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(Error::Invalid(format!(
                "duplicate request header name {name} (names are case-insensitive)"
            )));
        }
    }
    Ok(())
}

fn deserialize_headers<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct HeadersVisitor;

    impl<'de> Visitor<'de> for HeadersVisitor {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a map of request header names to string values")
        }

        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut headers = BTreeMap::new();
            let mut seen = BTreeSet::new();
            while let Some((name, value)) = map.next_entry::<String, String>()? {
                if !seen.insert(name.to_ascii_lowercase()) {
                    return Err(de::Error::custom(format!(
                        "duplicate request header name {name} (names are case-insensitive)"
                    )));
                }
                headers.insert(name, value);
            }
            Ok(headers)
        }
    }

    deserializer.deserialize_map(HeadersVisitor)
}

/// True when `host` is an exact ASCII domain name: dot-separated labels of
/// 1..=63 letters, digits and interior hyphens, at most 253 bytes, without a
/// trailing dot, wildcard, underscore or IP literal.
pub fn is_exact_domain(host: &str) -> bool {
    if host.is_empty() || host.len() > MAX_HOST_BYTES || host.ends_with('.') {
        return false;
    }
    if host.parse::<std::net::IpAddr>().is_ok() {
        return false;
    }
    let mut all_numeric = true;
    for label in host.split('.') {
        let bytes = label.as_bytes();
        if bytes.is_empty()
            || bytes.len() > 63
            || !bytes[0].is_ascii_alphanumeric()
            || !bytes[bytes.len() - 1].is_ascii_alphanumeric()
            || !bytes
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        {
            return false;
        }
        if !bytes.iter().all(u8::is_ascii_digit) {
            all_numeric = false;
        }
    }
    !(host.contains('.') && all_numeric)
}

/// Request dimensions matched by one rule. `scheme` is fixed to `http` and
/// `port` defaults to 80. `host` is an exact domain (case-insensitive, no
/// wildcards). Omitted `method` and `path_exact` do not restrict that
/// dimension; `path_exact` never includes a query string.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct EgressMatch {
    #[serde(default = "default_scheme")]
    pub scheme: String,
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_exact: Option<String>,
}

impl EgressMatch {
    fn validate(&self) -> Result<()> {
        if self.scheme != HTTP_SCHEME {
            return Err(Error::Invalid("rule match scheme must be http".into()));
        }
        if !is_exact_domain(&self.host) {
            return Err(Error::Invalid(
                "rule host must be an exact domain within 253 ASCII hostname bytes".into(),
            ));
        }
        if self.port == 0 {
            return Err(Error::Invalid("rule port must be 1..65535".into()));
        }
        if let Some(method) = &self.method {
            if !METHODS.contains(&method.as_str()) {
                return Err(Error::Invalid(
                    "method must be an uppercase HTTP verb".into(),
                ));
            }
        }
        if let Some(path) = &self.path_exact {
            if !path.starts_with('/')
                || path.len() > MAX_PATH_BYTES
                || !path.bytes().all(|b| (0x21..=0x7e).contains(&b))
                || path.contains('?')
            {
                return Err(Error::Invalid(
                    "pathExact must start with /, exclude query strings, and stay within 1024 printable bytes".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn matches(&self, host: &str, port: u16, method: &str, path: &str) -> bool {
        self.scheme == HTTP_SCHEME
            && self.host.eq_ignore_ascii_case(host)
            && self.port == port
            && self
                .method
                .as_ref()
                .is_none_or(|expected| expected.eq_ignore_ascii_case(method))
            && self
                .path_exact
                .as_ref()
                .is_none_or(|expected| expected == path)
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.host.eq_ignore_ascii_case(&other.host)
            && self.port == other.port
            && option_overlaps(&self.method, &other.method)
            && option_overlaps(&self.path_exact, &other.path_exact)
    }
}

fn option_overlaps(left: &Option<String>, right: &Option<String>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

/// One egress rule: a request match plus optional request headers written
/// before forwarding. Omitting `set_request_headers` or passing an empty map
/// leaves request headers unchanged.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct EgressRule {
    #[serde(rename = "match")]
    pub r#match: EgressMatch,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "deserialize_headers"
    )]
    pub set_request_headers: BTreeMap<String, String>,
}

impl EgressRule {
    pub fn validate(&self) -> Result<()> {
        self.r#match.validate()?;
        validate_header_map(&self.set_request_headers)
    }

    pub fn matches(&self, host: &str, port: u16, method: &str, path: &str) -> bool {
        self.r#match.matches(host, port, method, path)
    }

    fn same_headers(&self, other: &Self) -> bool {
        same_headers(&self.set_request_headers, &other.set_request_headers)
    }
}

impl fmt::Debug for EgressRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&String> = self.set_request_headers.keys().collect();
        f.debug_struct("EgressRule")
            .field("match", &self.r#match)
            .field("set_request_headers", &names)
            .finish()
    }
}

fn same_headers(left: &BTreeMap<String, String>, right: &BTreeMap<String, String>) -> bool {
    left.len() == right.len()
        && left.iter().all(|(name, value)| {
            right.iter().any(|(other, other_value)| {
                name.eq_ignore_ascii_case(other) && value == other_value
            })
        })
}

/// An environment-private rule set. When explicitly present it carries
/// 1..=100 rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct InlinePolicy {
    pub rules: Vec<EgressRule>,
}

impl InlinePolicy {
    pub fn validate(&self) -> Result<()> {
        if self.rules.is_empty() || self.rules.len() > MAX_RULES {
            return Err(Error::Invalid(format!(
                "inlinePolicy must carry 1..={MAX_RULES} rules"
            )));
        }
        for rule in &self.rules {
            rule.validate()?;
        }
        for (index, left) in self.rules.iter().enumerate() {
            for right in &self.rules[index + 1..] {
                if left.r#match.overlaps(&right.r#match) && !left.same_headers(right) {
                    return Err(Error::Invalid(
                        "rules that can match the same request must set the same request headers"
                            .into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Complete inline access configuration attached to one environment.
///
/// `inline_policy: None` is the managed default-deny configuration serialized
/// as `{}`. An explicit `inlinePolicy` must be non-null and carry 1..=100
/// rules.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentAccessConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_policy: Option<InlinePolicy>,
}

impl<'de> Deserialize<'de> for EnvironmentAccessConfig {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ConfigVisitor;

        impl<'de> Visitor<'de> for ConfigVisitor {
            type Value = EnvironmentAccessConfig;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an access configuration object")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut inline_policy = None;
                let mut seen = false;
                while let Some(key) = map.next_key::<String>()? {
                    if key != "inlinePolicy" {
                        return Err(de::Error::unknown_field(&key, &["inlinePolicy"]));
                    }
                    if seen {
                        return Err(de::Error::duplicate_field("inlinePolicy"));
                    }
                    seen = true;
                    let value: Option<InlinePolicy> = map.next_value()?;
                    inline_policy = Some(
                        value.ok_or_else(|| de::Error::custom("inlinePolicy must not be null"))?,
                    );
                }
                Ok(EnvironmentAccessConfig { inline_policy })
            }
        }

        deserializer.deserialize_map(ConfigVisitor)
    }
}

impl EnvironmentAccessConfig {
    pub fn validate(&self) -> Result<()> {
        match &self.inline_policy {
            Some(policy) => policy.validate(),
            None => Ok(()),
        }
    }

    /// Rules in submission order; rule indices in the configuration are the
    /// audit `rule_index` and stay stable for this version.
    pub fn rules(&self) -> &[EgressRule] {
        self.inline_policy
            .as_ref()
            .map(|policy| policy.rules.as_slice())
            .unwrap_or(&[])
    }
}

/// Minimal error classification used by the forward plane.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AccessErrorCode {
    InvalidArgument,
    PermissionDenied,
    Unsupported,
}

impl AccessErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(host: &str) -> EgressRule {
        EgressRule {
            r#match: EgressMatch {
                scheme: HTTP_SCHEME.into(),
                host: host.into(),
                port: 80,
                method: Some("POST".into()),
                path_exact: Some("/v1/reports".into()),
            },
            set_request_headers: [
                ("X-Report-Source".to_string(), "build-agent".to_string()),
                ("X-API-Key".to_string(), "secret".to_string()),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn config(rules: Vec<EgressRule>) -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules }),
        }
    }

    #[test]
    fn empty_config_is_managed_default_deny() {
        let config = EnvironmentAccessConfig::default();
        assert!(config.validate().is_ok());
        assert!(config.rules().is_empty());
        assert_eq!(serde_json::to_string(&config).unwrap(), "{}");
        let parsed: EnvironmentAccessConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, config);
    }

    #[test]
    fn valid_config_round_trips_through_the_designed_json_shape() {
        let config = config(vec![rule("reports.example.test")]);
        assert!(config.validate().is_ok());
        let value = serde_json::to_value(&config).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "inlinePolicy": {"rules": [{
                    "match": {
                        "scheme": "http",
                        "host": "reports.example.test",
                        "port": 80,
                        "method": "POST",
                        "pathExact": "/v1/reports"
                    },
                    "setRequestHeaders": {
                        "X-Report-Source": "build-agent",
                        "X-API-Key": "secret"
                    }
                }]}
            })
        );
        let parsed: EnvironmentAccessConfig = serde_json::from_value(value).unwrap();
        assert_eq!(parsed, config);
    }

    #[test]
    fn match_defaults_scheme_and_port_and_omits_unrestricted_dimensions() {
        let parsed: EnvironmentAccessConfig = serde_json::from_value(serde_json::json!({
            "inlinePolicy": {"rules": [{
                "match": {"host": "docs.example.test"},
                "setRequestHeaders": {}
            }]}
        }))
        .unwrap();
        parsed.validate().unwrap();
        let matched = &parsed.rules()[0].r#match;
        assert_eq!(matched.scheme, "http");
        assert_eq!(matched.port, 80);
        assert_eq!(matched.method, None);
        assert_eq!(matched.path_exact, None);
        assert!(parsed.rules()[0].set_request_headers.is_empty());
    }

    #[test]
    fn explicit_inline_policy_requires_one_to_hundred_rules() {
        for value in [
            serde_json::json!({"inlinePolicy": {"rules": []}}),
            serde_json::json!({"inlinePolicy": {}}),
            serde_json::json!({"inlinePolicy": null}),
        ] {
            if let Ok(parsed) = serde_json::from_value::<EnvironmentAccessConfig>(value) {
                assert!(parsed.validate().is_err());
            }
        }
        let too_many = config((0..=MAX_RULES).map(|_| rule("api.example.com")).collect());
        assert!(too_many.validate().is_err());
    }

    #[test]
    fn old_or_unknown_shapes_are_rejected() {
        for value in [
            serde_json::json!({"rules": []}),
            serde_json::json!({"inlinePolicy": {"rules": [{"host": "api.example.com"}]}}),
            serde_json::json!({"inlinePolicy": {"rules": [{
                "name": "rule-1",
                "match": {"host": "api.example.com"}
            }]}}),
        ] {
            assert!(serde_json::from_value::<EnvironmentAccessConfig>(value).is_err());
        }
    }

    #[test]
    fn validation_rejects_malformed_match_fields() {
        assert!(EnvironmentAccessConfig::default().validate().is_ok());
        for mutate in [
            |rule: &mut EgressRule| rule.r#match.scheme = "https".into(),
            |rule: &mut EgressRule| rule.r#match.host = "*.example.com".into(),
            |rule: &mut EgressRule| rule.r#match.host = "::1".into(),
            |rule: &mut EgressRule| rule.r#match.host = "127.0.0.1".into(),
            |rule: &mut EgressRule| rule.r#match.host = "1.2.3.4".into(),
            |rule: &mut EgressRule| rule.r#match.host = "01.02.03.04".into(),
            |rule: &mut EgressRule| rule.r#match.host = "api_1.example.com".into(),
            |rule: &mut EgressRule| rule.r#match.host = "-api.example.com".into(),
            |rule: &mut EgressRule| rule.r#match.host = "api-.example.com".into(),
            |rule: &mut EgressRule| rule.r#match.host = "api..example.com".into(),
            |rule: &mut EgressRule| rule.r#match.host = "api.example.com.".into(),
            |rule: &mut EgressRule| rule.r#match.host = format!("{}.example.com", "a".repeat(64)),
            |rule: &mut EgressRule| rule.r#match.port = 0,
            |rule: &mut EgressRule| rule.r#match.method = Some("post".into()),
            |rule: &mut EgressRule| rule.r#match.path_exact = Some("no-slash".into()),
            |rule: &mut EgressRule| rule.r#match.path_exact = Some("/v1?x=1".into()),
        ] {
            let mut bad = rule("api.example.com");
            mutate(&mut bad);
            assert!(config(vec![bad]).validate().is_err());
        }
    }

    #[test]
    fn validation_rejects_bad_or_duplicate_headers_without_echoing_values() {
        let cases: Vec<(&str, &str)> = vec![
            ("Bad Header", "s3cr3t-v"),
            ("Host", "evil.test"),
            ("Content-Length", "0"),
            ("Transfer-Encoding", "chunked"),
            ("Connection", "keep-alive"),
            ("X-Empty", ""),
            ("X-Newline", "line\r\nInjected: x"),
            ("X-Whitespace", "   "),
            ("X-Control", "a\u{7f}b"),
        ];
        for (name, value) in cases {
            let mut bad = rule("api.example.com");
            bad.set_request_headers.clear();
            bad.set_request_headers
                .insert(name.to_string(), value.to_string());
            let error = config(vec![bad]).validate().unwrap_err().to_string();
            assert!(!error.is_empty());
            if !value.is_empty() {
                assert!(!error.contains(value));
            }
        }
        let duplicate_exact_key = r#"{
            "inlinePolicy": {"rules": [{
                "match": {"host": "api.example.com"},
                "setRequestHeaders": {"X-API-Key": "one", "X-API-Key": "two"}
            }]}
        }"#;
        assert!(serde_json::from_str::<EnvironmentAccessConfig>(duplicate_exact_key).is_err());
        let duplicate_case_key = serde_json::json!({
            "inlinePolicy": {"rules": [{
                "match": {"host": "api.example.com"},
                "setRequestHeaders": {"X-API-Key": "one", "x-api-key": "two"}
            }]}
        });
        assert!(serde_json::from_value::<EnvironmentAccessConfig>(duplicate_case_key).is_err());
    }

    #[test]
    fn debug_output_redacts_header_values() {
        let rendered = format!("{:?}", config(vec![rule("api.example.com")]));
        assert!(rendered.contains("X-API-Key"));
        assert!(!rendered.contains("secret"));
        assert!(!rendered.contains("build-agent"));
    }

    #[test]
    fn overlapping_rules_with_different_header_settings_are_rejected() {
        let mut left = rule("api.example.com");
        let mut right = rule("API.Example.com");
        right
            .set_request_headers
            .insert("X-API-Key".into(), "other".into());
        assert!(config(vec![left.clone(), right]).validate().is_err());

        let mut same = rule("api.example.com");
        same.set_request_headers = [
            ("x-report-source".to_string(), "build-agent".to_string()),
            ("X-API-Key".to_string(), "secret".to_string()),
        ]
        .into_iter()
        .collect();
        assert!(config(vec![left.clone(), same]).validate().is_ok());

        // Distinct method or path dimensions cannot match one request.
        let mut get = rule("api.example.com");
        get.r#match.method = Some("GET".into());
        assert!(config(vec![left.clone(), get]).validate().is_ok());

        let mut other_path = rule("api.example.com");
        other_path.r#match.path_exact = Some("/v2/reports".into());
        other_path
            .set_request_headers
            .insert("X-API-Key".into(), "other".into());
        assert!(config(vec![left.clone(), other_path]).validate().is_ok());

        // An unrestricted dimension overlaps every concrete value.
        let mut unrestricted = rule("api.example.com");
        unrestricted.r#match.method = None;
        unrestricted
            .set_request_headers
            .insert("X-API-Key".into(), "other".into());
        left.r#match.method = Some("POST".into());
        assert!(config(vec![left, unrestricted]).validate().is_err());
    }

    #[test]
    fn rules_match_exact_host_port_method_and_path() {
        let r = rule("reports.example.test");
        assert!(r.matches("REPORTS.EXAMPLE.TEST", 80, "POST", "/v1/reports"));
        assert!(!r.matches("sub.reports.example.test", 80, "POST", "/v1/reports"));
        assert!(!r.matches("reports.example.test", 81, "POST", "/v1/reports"));
        assert!(!r.matches("reports.example.test", 80, "GET", "/v1/reports"));
        assert!(!r.matches("reports.example.test", 80, "POST", "/other"));
    }
}
