//! Sandbox-facing Egress CA contract (Egress requirement, design m11).
//!
//! The Egress data plane publishes the public CA material of its TLS
//! interception plane into a node directory, and every access-managed
//! sandbox start mounts that directory read-only at a fixed path. The two
//! sides run in different processes — the data plane publishes, the node
//! control plane assembles the start — so the mount point and the names of
//! the published files are fixed here, in the schema crate both depend on.

use std::path::{Path, PathBuf};

/// Read-only mount point of the CA distribution directory inside a sandbox.
pub const SANDBOX_CA_DIR: &str = "/etc/adx";
/// File name of the Egress CA certificate inside the distribution directory.
pub const CA_CERT_FILE: &str = "egress-ca.crt";
/// File name of the Java trust store inside the distribution directory.
pub const JAVA_TRUSTSTORE_FILE: &str = "egress-truststore.p12";
/// Password of the deployment-generated Java trust store, which holds
/// public certificates only.
pub const JAVA_TRUSTSTORE_PASSWORD: &str = "changeit";

/// Keys of the `egress.tls` object that the node process reads when Relay
/// runs as a separate process. Every other key belongs to the data plane.
pub const EGRESS_TLS_NODE_KEYS: &[&str] = &["ca_distribution_dir", "java_truststore"];

/// Validate the distribution directory shared by the node process and the
/// Egress data plane.
pub fn validate_ca_distribution_dir(directory: &Path) -> std::result::Result<(), String> {
    if !directory.is_absolute() {
        return Err(format!(
            "egress tls ca_distribution_dir {} must be an absolute path",
            directory.display()
        ));
    }
    Ok(())
}

/// Parse the node-owned distribution keys from one `egress.tls` object.
/// Both the node process and the data plane accept the same required,
/// absolute `ca_distribution_dir` and the same optional, non-blank
/// `java_truststore` marker.
pub fn parse_ca_distribution(
    tls: &serde_json::Value,
) -> std::result::Result<(PathBuf, bool), String> {
    let directory = match tls.get("ca_distribution_dir") {
        Some(serde_json::Value::String(directory)) if !directory.trim().is_empty() => {
            PathBuf::from(directory)
        }
        _ => {
            return Err(
                "egress tls ca_distribution_dir is required: sandboxes mount the published CA certificate from it"
                    .into(),
            )
        }
    };
    validate_ca_distribution_dir(&directory)?;
    let java_truststore = match tls.get("java_truststore") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::String(path)) if !path.trim().is_empty() => true,
        Some(_) => {
            return Err(
                "egress tls java_truststore must be a non-empty path string when configured".into(),
            )
        }
    };
    Ok((directory, java_truststore))
}

#[cfg(test)]
mod cdistribution_tests {
    use super::*;

    #[test]
    fn java_truststore_marker_requires_a_non_blank_string() {
        let tls = |value: serde_json::Value| serde_json::json!({"ca_distribution_dir": "/run/adx/ca", "java_truststore": value});
        let parse = |value: serde_json::Value| parse_ca_distribution(&tls(value));
        assert!(!parse(serde_json::Value::Null).unwrap().1);
        assert!(parse(serde_json::json!("/run/adx/trust.p12")).unwrap().1);
        for value in [
            serde_json::json!(""),
            serde_json::json!("  "),
            serde_json::json!(true),
            serde_json::json!(7),
            serde_json::json!([]),
            serde_json::json!({}),
        ] {
            assert!(parse(value.clone()).is_err(), "{value}");
        }
        let missing = serde_json::json!({"ca_distribution_dir": "/run/adx/ca"});
        assert!(!parse_ca_distribution(&missing).unwrap().1);
    }
}
