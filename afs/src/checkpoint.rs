//! Checkpoint store identity shared by the Node and Meta boundaries.

use serde::{Deserialize, Serialize};
use std::{net::Ipv4Addr, path::Path};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Identity {
    pub store_id: String,
    pub incarnation: String,
}

impl Identity {
    pub fn valid(&self) -> bool {
        crate::config::is_safe_node_id(&self.store_id)
            && crate::config::is_safe_node_id(&self.incarnation)
    }
}

pub(crate) fn valid_export_path(path: &Path) -> bool {
    path.to_str().is_some_and(|value| {
        value.starts_with('/')
            && value.len() <= 4096
            && value[1..].split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
    })
}

pub(crate) fn export_owned_by(host: Ipv4Addr, node: &str) -> bool {
    !host.is_unspecified()
        && !host.is_multicast()
        && !host.is_loopback()
        && crate::config::node_id_for_ipv4(host) == node
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nfs_source_path_has_no_namespace_escape_or_mount_option_injection() {
        for invalid in ["/", "/a/../b", "/a//b", "/a b", "/a\n", "/a,ro", "relative"] {
            assert!(!valid_export_path(Path::new(invalid)), "{invalid}");
        }
        assert!(valid_export_path(Path::new("/var/lib/adx.checkpoint-v1")));
    }
}
