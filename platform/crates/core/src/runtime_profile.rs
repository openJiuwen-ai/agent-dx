//! Deployment-owned runtime root and bootstrap, persisted with each Environment.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Component, Path},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeProfile {
    pub rootfs: Rootfs,
    pub bootstrap: Bootstrap,
    /// Deployment only. Environment RPCs carry just the selected bootstrap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_bootstrap: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rootfs {
    pub runtime_class: String,
    pub r#type: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub image: String,
    #[serde(default)]
    pub readonly: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bootstrap {
    pub r#type: String,
    #[serde(default)]
    pub root: String,
    #[serde(default)]
    pub image: String,
    pub target: String,
    pub entrypoint: Vec<String>,
    #[serde(default = "default_image_process_config")]
    pub image_process_config: String,
}
pub const DEFAULT_IMAGE_PROCESS_CONFIG: &str = "/etc/adx-image-process.json";
fn default_image_process_config() -> String {
    DEFAULT_IMAGE_PROCESS_CONFIG.into()
}
fn absolute(value: &str) -> bool {
    Path::new(value).is_absolute()
        && value != "/"
        && !value.contains('\0')
        && !Path::new(value)
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
}
pub const INIT_ENTRY: &str = "/__adx_init/adx-init";
pub const EXECD_ENTRY: &str = "/__adx/usr/local/bin/adx-execd";

pub fn uses_vm_bootstrap(runtime: &str) -> bool {
    matches!(runtime, "kata" | "firecracker" | "firecracker-pvm")
}

pub fn bind_entry(runtime: &str) -> Option<&'static str> {
    match runtime {
        "runsc" => Some(INIT_ENTRY),
        "runc" | "supervisor" | "conch" => Some(EXECD_ENTRY),
        _ => None,
    }
}

impl Bootstrap {
    pub fn runtime_dir(&self) -> Option<&Path> {
        self.execd_digest()?;
        Path::new(&self.root).parent()?.parent()
    }

    pub fn matches_execd(&self, labels: &BTreeMap<String, String>) -> bool {
        use crate::checkpoint::{RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256};
        labels.get(RECOVERY_EXECD_BIND) == Some(&self.root)
            && labels
                .get(RECOVERY_EXECD_SHA256)
                .is_some_and(|sha| Some(sha.as_str()) == self.execd_digest())
    }

    /// Historical trees must be materialized under the exact capture prefix.
    pub fn history_compatible(&self, labels: &BTreeMap<String, String>) -> bool {
        // Only runsc snapshots use the init entrypoint and archived Execd trees.
        if self.entrypoint != [INIT_ENTRY] {
            return false;
        }
        self.runtime_dir()
            .and_then(Path::to_str)
            .is_some_and(|root| {
                labels
                    .get(crate::checkpoint::RECOVERY_EXECD_HISTORY)
                    .is_some_and(|value| value == root)
            })
    }

    /// A bind source is a deployment-owned, content-addressed Execd directory.
    pub fn execd_digest(&self) -> Option<&str> {
        let (directory, digest) = self.root.rsplit_once('/')?;
        (self.r#type == "bind"
            && directory.ends_with("/execd")
            && crate::checkpoint::is_sha256(digest))
        .then_some(digest)
    }
}

impl RuntimeProfile {
    /// The deployment owns the digest. The selected runtime determines its launcher.
    pub fn select_runtime(&mut self, runtime: &str) {
        self.rootfs.runtime_class = runtime.into();
        if self.bootstrap.r#type == "bind" {
            if let Some(entry) = bind_entry(runtime) {
                self.bootstrap.entrypoint = vec![entry.into()];
            } else if uses_vm_bootstrap(runtime) {
                if let Some(drive) = self.vm_bootstrap.take() {
                    self.bootstrap.r#type = "erofs".into();
                    self.bootstrap.root = drive;
                    self.bootstrap.entrypoint = vec![EXECD_ENTRY.into()];
                }
            }
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_sources(false)
    }

    /// Before rendering, adxctl accepts the Execd parent directory from the deployment.
    pub fn validate_deployment(&self) -> Result<()> {
        self.validate_sources(true)
    }

    fn validate_sources(&self, deployment: bool) -> Result<()> {
        let rootfs_source = match self.rootfs.r#type.as_str() {
            "local" => absolute(&self.rootfs.path) && self.rootfs.image.is_empty(),
            "image" => self.rootfs.path.is_empty() && valid_image(&self.rootfs.image),
            _ => false,
        };
        let bootstrap_source = match self.bootstrap.r#type.as_str() {
            "bind" => {
                absolute(&self.bootstrap.root)
                    && (self.bootstrap.execd_digest().is_some()
                        || (deployment && self.bootstrap.root.ends_with("/execd")))
                    && self.bootstrap.image.is_empty()
                    && self.bootstrap.target == "/__adx"
                    && bind_entry(&self.rootfs.runtime_class)
                        .is_some_and(|entry| self.bootstrap.entrypoint == [entry])
            }
            "erofs" => absolute(&self.bootstrap.root) && self.bootstrap.image.is_empty(),
            "image" => self.bootstrap.root.is_empty() && valid_image(&self.bootstrap.image),
            _ => false,
        };
        let matching_sources = match (self.rootfs.r#type.as_str(), self.bootstrap.r#type.as_str()) {
            ("local", "bind" | "erofs") => true,
            ("image", "image") => self.rootfs.image == self.bootstrap.image,
            _ => false,
        };
        if !rootfs_source
            || !bootstrap_source
            || self.vm_bootstrap.as_ref().is_some_and(|path| {
                self.bootstrap.r#type != "bind" || !absolute(path) || *path == self.rootfs.path
            })
            || !matching_sources
            || self.rootfs.runtime_class.trim().is_empty()
            || !absolute(&self.bootstrap.target)
            || !absolute(&self.bootstrap.image_process_config)
            || self.bootstrap.entrypoint.first().is_none_or(|v| {
                !absolute(v)
                    || (self.bootstrap.r#type != "bind"
                        && !Path::new(v).starts_with(&self.bootstrap.target))
            })
            || self.bootstrap.entrypoint.iter().any(|v| v.contains('\0'))
            || self
                .env
                .iter()
                .any(|(k, v)| k.is_empty() || k.contains(['=', '\0']) || v.contains('\0'))
        {
            return Err(Error::Invalid(
                "invalid runtime root, bootstrap source or runtime entrypoint".into(),
            ));
        }
        Ok(())
    }
}

fn valid_image(value: &str) -> bool {
    let value = value.trim();
    let Some((repository, digest)) = value.rsplit_once("@sha256:") else {
        return false;
    };
    !repository.is_empty()
        && !repository.chars().any(char::is_whitespace)
        && crate::checkpoint::is_sha256(digest)
}
