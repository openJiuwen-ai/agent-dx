//! Operation-outcome vocabulary for managed outbound operations (Egress
//! requirement).
//!
//! The five terminal operation states and the sanitized [`Outcome`] pair
//! are shared by the forward plane, the egress manager and the audit
//! journal (M5): the vocabulary belongs to execution, the journal only
//! records it.

use crate::egress_engine::sanitize;

/// Terminal state of one managed outbound operation (requirement:
/// denied / dispatched / responded / failed / unknown). `denied` pairs
/// with the refusal decision before dispatch; the other four are the
/// post-authorization states an executor reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    /// Adjudication refused the operation.
    Denied,
    /// Handed to the forward plane; response not yet observed.
    Dispatched,
    /// The upstream answered.
    Responded,
    /// Dispatch or execution failed before an upstream answer.
    Failed,
    /// The upstream received the request but the answer was lost.
    Unknown,
}

impl OperationState {
    /// The requirement's wire name, shared by audit records and receipts.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::Dispatched => "dispatched",
            Self::Responded => "responded",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }

    /// Parse the wire name back. Every state round-trips through
    /// `as_str`; an unknown name is `None`, never a silent default.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "denied" => Some(Self::Denied),
            "dispatched" => Some(Self::Dispatched),
            "responded" => Some(Self::Responded),
            "failed" => Some(Self::Failed),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

/// The outcome half of an audit pair: one terminal state plus a
/// sanitized, bounded detail. Never carries credential material.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Outcome {
    pub state: OperationState,
    pub detail: String,
}

impl Outcome {
    pub fn new(state: OperationState, detail: impl Into<String>) -> Self {
        Self {
            state,
            detail: sanitize(detail.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_states_render_as_the_requirement_names() {
        let states = [
            (OperationState::Denied, "denied"),
            (OperationState::Dispatched, "dispatched"),
            (OperationState::Responded, "responded"),
            (OperationState::Failed, "failed"),
            (OperationState::Unknown, "unknown"),
        ];
        for (state, name) in states {
            assert_eq!(state.as_str(), name);
            assert_eq!(OperationState::parse(name), Some(state));
            let encoded = serde_json::to_value(state).unwrap();
            assert_eq!(encoded, serde_json::json!(name));
        }
        assert_eq!(OperationState::parse("flapping"), None);
    }

    #[test]
    fn outcome_details_are_sanitized_and_bounded() {
        let multiline = Outcome::new(OperationState::Failed, "no http rule\nauthorizes this");
        assert_eq!(multiline.detail, "no http ruleauthorizes this");

        let bounded = Outcome::new(OperationState::Unknown, "x".repeat(10_000));
        assert_eq!(bounded.detail.len(), 256);

        let tabbed = Outcome::new(OperationState::Dispatched, "\ttab-prefixed\t");
        assert_eq!(tabbed.detail, "tab-prefixed");
    }
}
