//! Shared control messages and execution-scoped bearer credentials.
use adx_core::{
    runtime::{
        AbortCheckpoint, BeginTermination, FinishWorkloadCheckpoint, PrepareCheckpoint,
        RuntimeIdentity,
    },
    Error, Result,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

pub const MAX_CONTROL_MESSAGE_BYTES: usize = 65_536;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlOperation {
    Status,
    Quiesce {
        identity: RuntimeIdentity,
        activity_revision: u64,
    },
    ReopenIdle {
        identity: RuntimeIdentity,
    },
    Prepare(PrepareCheckpoint),
    Abort(AbortCheckpoint),
    Finish(FinishWorkloadCheckpoint),
    BeginTermination(BeginTermination),
}

/// Hash the exact wire token. Its digest alone can never be used as a bearer token.
pub fn token_hash(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

pub fn verify_token(expected: &[u8; 32], token: &str) -> Result<()> {
    if token.len() != 64 || !bool::from(expected.ct_eq(&token_hash(token))) {
        return Err(Error::Conflict);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_original_wire_token_matches() {
        let token = "ab".repeat(32);
        let hash = token_hash(&token);
        verify_token(&hash, &token).unwrap();
        assert!(verify_token(&hash, &"ac".repeat(32)).is_err());
        assert!(verify_token(&hash, "").is_err());
        let digest: String = hash.iter().map(|b| format!("{b:02x}")).collect();
        assert!(verify_token(&hash, &digest).is_err());
    }
}
