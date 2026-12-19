//! Wire conversions for the static inline access configuration attached to
//! an environment spec.
use crate::{control, Error, Result};
use adx_core::access_control::{
    EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy, DEFAULT_PORT, HTTP_SCHEME,
};
use std::collections::BTreeMap;

impl std::fmt::Debug for control::EgressRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&String> = self.set_request_headers.keys().collect();
        f.debug_struct("EgressRule")
            .field("match", &self.r#match)
            .field("set_request_headers", &names)
            .finish()
    }
}

fn port(value: u32) -> Result<u16> {
    let port =
        u16::try_from(value).map_err(|_| Error::Invalid("rule port must be 1..65535".into()))?;
    if port == 0 {
        return Err(Error::Invalid("rule port must be 1..65535".into()));
    }
    Ok(port)
}

impl TryFrom<control::EgressMatch> for EgressMatch {
    type Error = Error;
    fn try_from(value: control::EgressMatch) -> Result<Self> {
        let scheme = if value.scheme.trim().is_empty() {
            HTTP_SCHEME.into()
        } else {
            value.scheme
        };
        let port = value.port.map(port).transpose()?.unwrap_or(DEFAULT_PORT);
        let matched = Self {
            scheme,
            host: value.host,
            port,
            method: value.method,
            path_exact: value.path_exact,
        };
        let rule = EgressRule {
            r#match: matched.clone(),
            set_request_headers: BTreeMap::new(),
        };
        rule.validate()?;
        Ok(matched)
    }
}

impl From<EgressMatch> for control::EgressMatch {
    fn from(value: EgressMatch) -> Self {
        Self {
            scheme: value.scheme,
            host: value.host,
            port: Some(u32::from(value.port)),
            method: value.method,
            path_exact: value.path_exact,
        }
    }
}

impl TryFrom<control::EgressRule> for EgressRule {
    type Error = Error;
    fn try_from(value: control::EgressRule) -> Result<Self> {
        let matched = value
            .r#match
            .ok_or_else(|| Error::Invalid("rule match is required".into()))?
            .try_into()?;
        let rule = Self {
            r#match: matched,
            set_request_headers: value.set_request_headers.into_iter().collect(),
        };
        rule.validate()?;
        Ok(rule)
    }
}

impl From<EgressRule> for control::EgressRule {
    fn from(value: EgressRule) -> Self {
        Self {
            r#match: Some(value.r#match.into()),
            set_request_headers: value.set_request_headers.into_iter().collect(),
        }
    }
}

impl TryFrom<control::EnvironmentAccessConfig> for EnvironmentAccessConfig {
    type Error = Error;
    fn try_from(value: control::EnvironmentAccessConfig) -> Result<Self> {
        let config = Self {
            inline_policy: value
                .inline_policy
                .map(|policy| -> Result<InlinePolicy> {
                    Ok(InlinePolicy {
                        rules: policy
                            .rules
                            .into_iter()
                            .map(TryInto::try_into)
                            .collect::<Result<_>>()?,
                    })
                })
                .transpose()?,
        };
        config.validate()?;
        Ok(config)
    }
}

impl From<EnvironmentAccessConfig> for control::EnvironmentAccessConfig {
    fn from(value: EnvironmentAccessConfig) -> Self {
        Self {
            inline_policy: value.inline_policy.map(|policy| control::InlinePolicy {
                rules: policy.rules.into_iter().map(Into::into).collect(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy {
                rules: vec![EgressRule {
                    r#match: EgressMatch {
                        scheme: "http".into(),
                        host: "reports.example.test".into(),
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
                }],
            }),
        }
    }

    #[test]
    fn round_trip_preserves_config() {
        let config = sample();
        let wire: control::EnvironmentAccessConfig = config.clone().into();
        assert_eq!(
            TryInto::<EnvironmentAccessConfig>::try_into(wire).unwrap(),
            config
        );
    }

    #[test]
    fn empty_managed_config_round_trips_without_inline_policy() {
        let config = EnvironmentAccessConfig::default();
        let wire: control::EnvironmentAccessConfig = config.clone().into();
        assert!(wire.inline_policy.is_none());
        assert_eq!(
            TryInto::<EnvironmentAccessConfig>::try_into(wire).unwrap(),
            config
        );
    }

    #[test]
    fn wire_defaults_match_scheme_and_port() {
        let wire = control::EnvironmentAccessConfig {
            inline_policy: Some(control::InlinePolicy {
                rules: vec![control::EgressRule {
                    r#match: Some(control::EgressMatch {
                        scheme: String::new(),
                        host: "docs.example.test".into(),
                        port: None,
                        method: None,
                        path_exact: None,
                    }),
                    set_request_headers: Default::default(),
                }],
            }),
        };
        let config: EnvironmentAccessConfig = wire.try_into().unwrap();
        let matched = &config.rules()[0].r#match;
        assert_eq!(matched.scheme, "http");
        assert_eq!(matched.port, 80);
    }

    #[test]
    fn debug_output_redacts_header_values() {
        let wire: control::EnvironmentAccessConfig = sample().into();
        let rendered = format!("{wire:?}");
        assert!(rendered.contains("X-API-Key"));
        assert!(!rendered.contains("secret"));
        assert!(!rendered.contains("build-agent"));
    }

    #[test]
    fn wire_conversion_rejects_invalid_values() {
        let invalid_inline = control::EnvironmentAccessConfig {
            inline_policy: Some(control::InlinePolicy { rules: vec![] }),
        };
        assert!(TryInto::<EnvironmentAccessConfig>::try_into(invalid_inline).is_err());
        let invalid_port = control::EnvironmentAccessConfig {
            inline_policy: Some(control::InlinePolicy {
                rules: vec![control::EgressRule {
                    r#match: Some(control::EgressMatch {
                        scheme: "http".into(),
                        host: "api.example.com".into(),
                        port: Some(0),
                        method: None,
                        path_exact: None,
                    }),
                    set_request_headers: Default::default(),
                }],
            }),
        };
        assert!(TryInto::<EnvironmentAccessConfig>::try_into(invalid_port).is_err());
    }
}
