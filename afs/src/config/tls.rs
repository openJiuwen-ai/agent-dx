//! Plain or TLS transport identity and certificate parsing.

use super::{AuthMode, Config, invalid};
use afs_error::Result;
use std::{collections::HashSet, net::Ipv4Addr};

/// The three identity fields are configured together. Enabled encryption also
/// requires a non-empty, unique cluster IP allow-list.
pub(super) fn validate(cfg: &Config) -> Result<()> {
    for path in [
        cfg.tls_ca_certificate.as_ref(),
        cfg.tls_identity_certificate.as_ref(),
        cfg.tls_identity_private_key.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        if !path.is_absolute() {
            return Err(invalid(format!(
                "TLS certificate paths must be absolute: {}",
                path.display()
            )));
        }
    }
    let tls_count = [
        cfg.tls_ca_certificate.is_some(),
        cfg.tls_identity_certificate.is_some(),
        cfg.tls_identity_private_key.is_some(),
    ]
    .into_iter()
    .filter(|value| *value)
    .count();
    match cfg.auth_mode {
        AuthMode::Plain => {
            if tls_count != 0 {
                return Err(invalid("auth_mode=plain forbids tls certificate fields"));
            }
            if cfg.tls_encryption_enabled {
                return Err(invalid(
                    "auth_mode=plain requires tls_encryption_enabled=false",
                ));
            }
        }
        AuthMode::Mtls => {
            if tls_count != 3 {
                return Err(invalid(
                    "auth_mode=mtls requires all three TLS identity fields",
                ));
            }
            if cfg.cluster_nodes.is_empty() {
                return Err(invalid(
                    "auth_mode=mtls requires a non-empty cluster_nodes list",
                ));
            }
        }
    }
    let mut seen = HashSet::new();
    for ip in &cfg.cluster_nodes {
        if ip.is_loopback() || ip.is_unspecified() || !seen.insert(*ip) {
            return Err(invalid(format!(
                "cluster_nodes contains a loopback, unspecified or duplicate IP: {ip}"
            )));
        }
    }
    if !cfg.cluster_nodes.is_empty() && cfg.local_node_ip().is_none() {
        return Err(invalid(
            "AFS_NODE_ID must match one cluster_nodes IP using node-<ip>",
        ));
    }
    if !cfg.cluster_nodes.is_empty() {
        let cluster: HashSet<_> = cfg.cluster_nodes.iter().copied().collect();
        let expected_scheme = match (cfg.auth_mode, cfg.tls_encryption_enabled) {
            (AuthMode::Plain, false) => Some("http"),
            (AuthMode::Mtls, true) => Some("https"),
            _ => None,
        };
        for (name, endpoint) in [
            ("meta_endpoint", cfg.meta_endpoint.as_deref()),
            ("advertise_endpoint", cfg.advertise_endpoint.as_deref()),
            ("peer_endpoint", cfg.peer_endpoint.as_deref()),
        ] {
            let Some(endpoint) = endpoint else {
                continue;
            };
            let ip = endpoint_ipv4(endpoint, expected_scheme)
                .map_err(|reason| invalid(format!("{name} {reason}: {endpoint}")))?;
            if !cluster.contains(&ip) {
                return Err(invalid(format!(
                    "{name} IP {ip} is not present in cluster_nodes"
                )));
            }
        }
        if let Some(advertise) = cfg.advertise_endpoint.as_deref() {
            let ip = endpoint_ipv4(advertise, expected_scheme)
                .map_err(|reason| invalid(format!("advertise_endpoint {reason}")))?;
            if node_id_for_ipv4(ip) != cfg.id {
                return Err(invalid("advertise_endpoint IP does not match AFS_NODE_ID"));
            }
        }
    }
    Ok(())
}

fn endpoint_ipv4(
    endpoint: &str,
    expected_scheme: Option<&str>,
) -> std::result::Result<Ipv4Addr, String> {
    let uri = endpoint
        .parse::<tonic::codegen::http::Uri>()
        .map_err(|error| format!("is not a valid URI: {error}"))?;
    if !matches!(uri.scheme_str(), Some("http" | "https")) {
        return Err("must use http or https".into());
    }
    if let Some(expected_scheme) = expected_scheme
        && uri.scheme_str() != Some(expected_scheme)
    {
        return Err(format!("must use {expected_scheme}"));
    }
    uri.host()
        .ok_or_else(|| "is missing a host".to_string())?
        .parse()
        .map_err(|_| "host must be an IPv4 literal".to_string())
}

impl Config {
    /// Returns the cluster IP that defines this Node's AFS identity.
    pub(crate) fn local_node_ip(&self) -> Option<Ipv4Addr> {
        self.cluster_nodes
            .iter()
            .copied()
            .find(|ip| node_id_for_ipv4(*ip) == self.id)
    }

    /// gRPC builders share one security policy. Verified peer chains are bound
    /// to Node IDs from the actual socket IP and certificate IP SAN.
    pub fn tls_config(&self) -> afs_transport::grpc::TlsConfig {
        match self.auth_mode {
            AuthMode::Plain => afs_transport::grpc::TlsConfig::Plain {
                allowed_node_ips: self.cluster_nodes.clone(),
            },
            AuthMode::Mtls => match (
                &self.tls_ca_certificate,
                &self.tls_identity_certificate,
                &self.tls_identity_private_key,
            ) {
                (Some(ca), Some(cert), Some(key)) => afs_transport::grpc::TlsConfig::MutualTls {
                    encryption_enabled: self.tls_encryption_enabled,
                    ca_certificate: ca.clone(),
                    identity_certificate: cert.clone(),
                    identity_private_key: key.clone(),
                    allowed_node_ips: self.cluster_nodes.clone(),
                },
                _ => afs_transport::grpc::TlsConfig::Disabled,
            },
        }
    }
}

pub use afs_transport::grpc::node_id_for_ipv4;

/// Normalize a certificate file to its leaf DER identity for test fixtures.
#[cfg(test)]
pub fn read_certificate_der(path: &std::path::Path) -> Result<Vec<u8>> {
    let bytes = std::fs::read(path).map_err(|source| {
        invalid(format!(
            "failed to read certificate {}: {source}",
            path.display()
        ))
    })?;
    if let Some(der) = first_pem_certificate_der(&bytes)? {
        Ok(der)
    } else if bytes.is_empty() {
        Err(invalid(format!("certificate {} is empty", path.display())))
    } else {
        Ok(bytes)
    }
}

#[cfg(test)]
fn first_pem_certificate_der(bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    let text = match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(_) => return Ok(None),
    };
    const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
    const END: &str = "-----END CERTIFICATE-----";
    let Some(begin) = text.find(BEGIN) else {
        return Ok(None);
    };
    let body_start = begin + BEGIN.len();
    let Some(relative_end) = text[body_start..].find(END) else {
        return Err(invalid("PEM certificate is missing END CERTIFICATE"));
    };
    let body = text[body_start..body_start + relative_end]
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect::<String>();
    Ok(Some(decode_base64(&body)?))
}

#[cfg(test)]
fn decode_base64(input: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buffer = 0u32;
    let mut bits = 0u8;
    let mut padding = false;
    for byte in input.bytes() {
        let value = match byte {
            b'A'..=b'Z' => u32::from(byte - b'A'),
            b'a'..=b'z' => u32::from(byte - b'a' + 26),
            b'0'..=b'9' => u32::from(byte - b'0' + 52),
            b'+' => 62,
            b'/' => 63,
            b'=' => {
                padding = true;
                continue;
            }
            _ => return Err(invalid("PEM certificate contains invalid base64")),
        };
        if padding {
            return Err(invalid("PEM certificate has data after base64 padding"));
        }
        buffer = (buffer << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buffer >> bits) & 0xff) as u8);
        }
    }
    if out.is_empty() {
        return Err(invalid("PEM certificate has empty base64 body"));
    }
    Ok(out)
}
