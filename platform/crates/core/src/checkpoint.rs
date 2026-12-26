//! Portable restore-point metadata. Artifacts stay behind a storage backend.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Checkpoint evidence for an OCI rootfs, scoped to one execution.
pub const RECOVERY_OCI_ROOTFS: &str = "ADX_RECOVERY_OCI_ROOTFS";
/// Node advertises support for verifying OCI rootfs evidence before restoring.
pub const RECOVERY_OCI_NODE: &str = "ADX_RECOVERY_OCI";

/// Node label: supported history root. Checkpoint: archive confirmed for this
/// root in the artifact's shared storage scope.
pub const RECOVERY_EXECD_HISTORY: &str = "ADX_RECOVERY_EXECD_HISTORY";

/// Node label for the deployment-owned VM bootstrap drive, not checkpoint evidence.
pub const VM_BOOTSTRAP: &str = "ADX_RECOVERY_VM_BOOTSTRAP";

/// Verified host tree for the fixed read-only bind at /__adx.
pub const RECOVERY_EXECD_BIND: &str = "ADX_RECOVERY_EXECD_BIND";
/// Digest of the measured executable inside that tree.
pub const RECOVERY_EXECD_SHA256: &str = "ADX_RECOVERY_EXECD_SHA256";

/// A node advertising history must fit any single supported Execd archive.
pub const MAX_EXECD_BYTES: usize = 128 * 1024 * 1024;

pub fn validate_execd_cache_bytes(bytes: u64) -> crate::Result<()> {
    if bytes != 0 && bytes < MAX_EXECD_BYTES as u64 {
        return Err(crate::Error::Invalid(format!(
            "execd_cache_bytes must be 0 or at least {MAX_EXECD_BYTES}"
        )));
    }
    Ok(())
}

/// Check the ELF architecture before installing or measuring checkpoint dependencies.
pub fn verify_elf(header: &[u8], arch: &str) -> crate::Result<()> {
    let machine = match arch {
        "x86_64" => 62,
        "aarch64" => 183,
        _ => {
            return Err(crate::Error::Invalid(
                "unsupported checkpoint runtime architecture".into(),
            ))
        }
    };
    if header.len() < 20
        || &header[..6] != b"\x7fELF\x02\x01"
        || u16::from_le_bytes([header[18], header[19]]) != machine
    {
        return Err(crate::Error::Invalid(
            "checkpoint runtime ELF architecture mismatch".into(),
        ));
    }
    Ok(())
}

/// Canonical lower-case SHA-256 without a scheme prefix.
pub fn is_sha256(hex: &str) -> bool {
    hex.len() == 64
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Validate the SHA-256 digest spelling used in immutable OCI references.
pub fn is_oci_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(is_sha256)
}

/// Effective OCI image supplied to the runtime, if content-addressed.
/// Explicit execution rootfs takes precedence over the top-level image.
pub fn immutable_oci_rootfs(spec: &crate::EnvironmentSpec) -> Option<&str> {
    let image = spec.rootfs_image()?;
    let (repository, digest) = image.split_once('@')?;
    (!repository.is_empty() && is_oci_digest(digest)).then_some(image)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointArtifact {
    pub storage: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    pub location: String,
    pub size_bytes: u64,
}

/// Immutable deletion authority retained after an Environment leaves the catalog.
/// A task is acknowledged only after every artifact has been removed idempotently.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointCleanup {
    /// Zero retains the original task key and serialized bytes for pending ACKs.
    #[serde(default, skip_serializing_if = "CheckpointCleanup::first_batch")]
    pub batch: u32,
    pub assignment: crate::Assignment,
    pub revision: u64,
    pub artifacts: Vec<CheckpointArtifact>,
}

impl CheckpointArtifact {
    /// Conservatively match physical bytes, including legacy unscoped references.
    pub fn aliases(&self, other: &Self) -> bool {
        self.storage == other.storage
            && self.location == other.location
            && (self.scope.is_empty() || other.scope.is_empty() || self.scope == other.scope)
    }
}

impl CheckpointCleanup {
    pub const MAX_ARTIFACTS: usize = 1024;

    fn first_batch(batch: &u32) -> bool {
        *batch == 0
    }

    /// Split a canonical retirement payload before putting any task in the outbox.
    pub fn batches(
        assignment: &crate::Assignment,
        revision: u64,
        artifacts: &[CheckpointArtifact],
    ) -> crate::Result<Vec<Self>> {
        artifacts
            .chunks(Self::MAX_ARTIFACTS)
            .enumerate()
            .map(|(index, chunk)| {
                let task = Self {
                    assignment: assignment.clone(),
                    revision,
                    batch: u32::try_from(index)
                        .map_err(|_| crate::Error::Invalid("too many cleanup batches".into()))?,
                    artifacts: chunk.to_vec(),
                };
                task.validate()?;
                Ok(task)
            })
            .collect()
    }

    // An incomplete capture may have size zero; deletion still needs its identity.
    // RestorePoint validation separately rejects incomplete captures.
    pub fn validate(&self) -> crate::Result<()> {
        if self.assignment.environment_id.is_empty()
            || self.assignment.node_id.is_empty()
            || self.assignment.generation == 0
            || self.revision == 0
            || self.artifacts.is_empty()
            || self.artifacts.len() > Self::MAX_ARTIFACTS
            || self
                .artifacts
                .iter()
                .any(|a| a.storage.is_empty() || a.location.is_empty())
        {
            return Err(crate::Error::Invalid(
                "invalid checkpoint cleanup intent".into(),
            ));
        }
        Ok(())
    }

    pub fn id(&self) -> String {
        // A byte-length prefix keeps arbitrary Environment IDs unambiguous.
        let id = format!(
            "{}:{}:{}:{}",
            self.assignment.environment_id.len(),
            self.assignment.environment_id,
            self.assignment.generation,
            self.revision
        );
        if self.batch == 0 {
            id
        } else {
            format!("{id}:{}", self.batch)
        }
    }
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CaptureMode {
    #[default]
    Full,
    Filesystem,
}

impl CaptureMode {
    pub fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestorePoint {
    /// Captured Execd capability, never an authentication assertion.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub supports_source_ip_control: bool,
    #[serde(default, skip_serializing_if = "CaptureMode::is_full")]
    pub mode: CaptureMode,
    #[serde(default)]
    pub origin: Option<crate::runtime::RuntimeIdentity>,
    /// Measured capture-time runtime and rootfs identity for cross-node recovery.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub recovery_profile: std::collections::BTreeMap<String, String>,
    pub id: String,
    pub artifact: CheckpointArtifact,
    /// None retains the restore point until explicit deletion or replacement.
    pub expires_at_unix_seconds: Option<u64>,
    pub source_runtime_id: String,
}
impl RestorePoint {
    pub fn expired(&self, now: u64) -> bool {
        self.expires_at_unix_seconds
            .is_some_and(|expiry| expiry <= now)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleKind {
    Pause,
    Resume,
    Snapshot,
    Network,
    Reload,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedOperation {
    pub id: String,
    pub kind: LifecycleKind,
    pub expected_revision: u64,
}
/// Maximum execution ID length supported by host runtime log filenames.
pub const MAX_RUNTIME_ID_BYTES: usize = 240;

/// Initial execution identity, bounded for native runtime log filenames.
/// Long Environment IDs remain unchanged in the public API and record.
pub fn runtime_id(environment: &str, generation: u64) -> String {
    let readable = format!("{environment}-{generation}");
    if readable.len() <= MAX_RUNTIME_ID_BYTES {
        readable
    } else {
        compact_runtime_id(environment, generation)
    }
}

/// Restart or restore identity, including its revision in the filename bound.
pub fn runtime_id_for_revision(environment: &str, generation: u64, revision: u64) -> String {
    let readable = format!("{environment}-{generation}-r{revision}");
    if readable.len() <= MAX_RUNTIME_ID_BYTES {
        readable
    } else {
        format!(
            "{}-r{revision}",
            compact_runtime_id(environment, generation)
        )
    }
}

fn compact_runtime_id(environment: &str, generation: u64) -> String {
    // A compact base contains no hyphens, so it cannot alias a readable
    // <environment>-<generation> identity, including a caller-chosen name.
    format!(
        "rt_{:x}_{generation}",
        Sha256::digest(environment.as_bytes())
    )
}

/// Execution revision for this exact Environment and ownership generation.
/// Existing records and checkpoints can retain their original readable IDs.
pub fn runtime_revision(environment: &str, generation: u64, id: &str) -> Option<u64> {
    [
        compact_runtime_id(environment, generation),
        format!("{environment}-{generation}"),
    ]
    .iter()
    .find_map(|base| {
        if id == base {
            return Some(0);
        }
        let suffix = id.strip_prefix(base.as_str())?.strip_prefix("-r")?;
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        suffix.parse::<u64>().ok().filter(|revision| *revision > 0)
    })
}

pub fn valid_runtime_id(environment: &str, generation: u64, runtime_id: &str) -> bool {
    runtime_revision(environment, generation, runtime_id).is_some()
}
