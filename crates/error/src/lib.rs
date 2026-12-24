//! Stable error semantics shared across ADX component and public API adapters.
//!
//! Transport-specific status codes and HTTP response bodies are mapped at the
//! boundary. This crate owns only the meaning callers use to decide whether an
//! operation can be retried and whether it may already have taken effect.

use serde::{Deserialize, Serialize};

/// Stable public CREATE terminal reason shared by Environment API adapters.
/// Callers must also verify the error semantics and operation identity before retrying.
pub const CREATE_TERMINAL_MESSAGE: &str =
    "environment create has a terminal result; query its failure";

/// Returns whether a sandboxd backend message reports a missing local rootfs
/// path during rootfs preparation.
///
/// adxlet uses this classification for terminal failure confirmation while the
/// API Server records it on create spans; both must recognize the same backend
/// wording. Transient backend classifications remain the caller's decision.
pub fn local_rootfs_missing(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    let preparation = lower.starts_with("sandboxd: filesystem preparation: rootfs preparation:")
        || lower.starts_with("sandboxd: rootfs preparation:")
        || lower.starts_with("sandboxd: failed to stat local rootfs path");
    let missing_path = lower.contains("local rootfs path")
        && (lower.contains("no such file or directory")
            || lower.contains("does not exist")
            || lower.contains("not found"));
    preparation && missing_path
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidArgument,
    Unauthenticated,
    PermissionDenied,
    NotFound,
    Conflict,
    SnapshotInUse,
    ResourceExhausted,
    Unsupported,
    DeadlineExceeded,
    Unavailable,
    DataLoss,
    OutcomeUnknown,
    Internal,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::Unauthenticated => "UNAUTHENTICATED",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::NotFound => "NOT_FOUND",
            Self::Conflict => "CONFLICT",
            Self::SnapshotInUse => "SNAPSHOT_IN_USE",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Self::Unsupported => "UNSUPPORTED",
            Self::DeadlineExceeded => "DEADLINE_EXCEEDED",
            Self::Unavailable => "UNAVAILABLE",
            Self::DataLoss => "DATA_LOSS",
            Self::OutcomeUnknown => "OUTCOME_UNKNOWN",
            Self::Internal => "INTERNAL",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryDirective {
    Never,
    SameOperation,
    AfterBackoff,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationOutcome {
    NotStarted,
    Unknown,
    Committed,
    Terminal,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorSemantics {
    pub code: ErrorCode,
    pub retry: RetryDirective,
    pub outcome: OperationOutcome,
}

impl ErrorSemantics {
    pub const fn new(code: ErrorCode, retry: RetryDirective, outcome: OperationOutcome) -> Self {
        Self {
            code,
            retry,
            outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialization_is_the_public_error_contract() {
        let value = serde_json::to_value(ErrorSemantics::new(
            ErrorCode::OutcomeUnknown,
            RetryDirective::SameOperation,
            OperationOutcome::Unknown,
        ))
        .unwrap();
        assert_eq!(value["code"], "OUTCOME_UNKNOWN");
        assert_eq!(value["retry"], "same_operation");
        assert_eq!(value["outcome"], "unknown");
    }

    #[test]
    fn stable_code_strings_do_not_depend_on_serde() {
        assert_eq!(ErrorCode::ResourceExhausted.as_str(), "RESOURCE_EXHAUSTED");
        assert_eq!(ErrorCode::DeadlineExceeded.as_str(), "DEADLINE_EXCEEDED");
    }

    #[test]
    fn local_rootfs_missing_matches_only_preparation_path_failures() {
        for message in [
            "sandboxd: filesystem preparation: rootfs preparation: failed to create rootfs: failed to stat local rootfs path /var/lib/agentos/local-images/objects/local-missing/rootfs: no such file or directory",
            "sandboxd: rootfs preparation: local rootfs path /x.img: does not exist",
            "sandboxd: failed to stat local rootfs path /x.img: not found",
        ] {
            assert!(local_rootfs_missing(message), "{message}");
        }
        for message in [
            "sandboxd: rootfs preparation: helper socket not found",
            "sandboxd: failed to stat local rootfs path /x.img: permission denied",
            "sandboxd: backend temporarily unavailable",
            "rootfs preparation: local rootfs path /x.img: no such file or directory",
        ] {
            assert!(!local_rootfs_missing(message), "{message}");
        }
    }
}
