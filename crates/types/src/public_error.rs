//! Stable public errors shared by HTTP and MCP adapters.

use serde::{Deserialize, Serialize};

/// Machine-readable public error classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// Authentication is missing or invalid.
    Unauthorized,
    /// The caller cannot perform this operation in the selected space.
    ForbiddenSpace,
    /// The explicitly selected space does not exist.
    UnknownSpace,
    /// Required processing or recovery has not completed.
    NotReady,
    /// A required service is unavailable.
    Unavailable,
    /// The runtime does not permit this capability.
    CapabilityDisabled,
    /// The accepted source generation or immutable revision conflicts.
    ConflictGeneration,
    /// The pair or either displayed entity changed before a human answered.
    IdentityDecisionStale,
    /// Withdrawal must name this authenticated person's active decision.
    IdentityDecisionNotOwned,
    /// A historical import's retraction has no recorded inverse, so it
    /// cannot be restored.
    RetractionNotReversible,
    /// The source lifecycle request is refused for a reason re-reading and
    /// retrying cannot clear; `details.reason` names it.
    LifecycleRefused,
    /// The idempotency key was already used for a different request.
    IdempotencyConflict,
    /// The retraction is older than its restore window (the retention
    /// period); what it removed can no longer be put back.
    RestoreWindowExpired,
    /// Other sources depend on what this source request would remove;
    /// `details.dependent_source_ids` names them. Retrying unchanged cannot
    /// succeed.
    SourceHasDependents,
    /// An input or output exceeds its published size limit.
    PayloadTooLarge,
    /// The selected space has no current approved processing binding.
    ProviderUnapproved,
    /// A bounded request budget has been exhausted.
    RateLimited,
    /// Input syntax, fields or limits are invalid.
    InvalidRequest,
    /// An authorized record is absent.
    NotFound,
}

impl ErrorCode {
    /// Whether repeating the unchanged request may succeed later.
    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(self, Self::NotReady | Self::Unavailable | Self::RateLimited)
    }

    /// HTTP status corresponding to this classification.
    #[must_use]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::Unauthorized => 401,
            Self::ForbiddenSpace | Self::CapabilityDisabled | Self::ProviderUnapproved => 403,
            Self::UnknownSpace | Self::NotFound => 404,
            Self::NotReady | Self::Unavailable => 503,
            Self::ConflictGeneration
            | Self::IdentityDecisionStale
            | Self::IdentityDecisionNotOwned
            | Self::SourceHasDependents
            | Self::RetractionNotReversible
            | Self::RestoreWindowExpired
            | Self::LifecycleRefused
            | Self::IdempotencyConflict => 409,
            Self::PayloadTooLarge => 413,
            Self::RateLimited => 429,
            Self::InvalidRequest => 400,
        }
    }
}

/// Public error body. Internal database queries and credentials never belong here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct PublicError {
    /// Stable classification for fallback and retry decisions.
    pub error_code: ErrorCode,
    /// Bounded human-readable explanation.
    pub message: String,
    /// Whether an unchanged request may succeed later.
    pub retryable: bool,
    /// Machine-readable specifics for the classification (identifiers only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl PublicError {
    /// Constructs an error with retry behavior fixed by its classification.
    #[must_use]
    pub fn new(error_code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            error_code,
            message: message.into().chars().take(512).collect(),
            retryable: error_code.retryable(),
            details: None,
        }
    }

    /// Attaches machine-readable specifics (identifiers only, never content).
    #[must_use]
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(details);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_conflict_requires_reconciliation_instead_of_blind_retry() {
        let error = PublicError::new(
            ErrorCode::ConflictGeneration,
            "Fetch the current source head.",
        );
        assert_eq!(error.error_code.http_status(), 409);
        assert!(!error.retryable);
        assert_eq!(
            serde_json::to_value(error).ok(),
            Some(serde_json::json!({
                "error_code": "conflict_generation",
                "message": "Fetch the current source head.",
                "retryable": false
            }))
        );
    }

    #[test]
    fn dependents_refusal_names_them_and_is_not_retryable() {
        let error = PublicError::new(ErrorCode::SourceHasDependents, "Retract them first.")
            .with_details(serde_json::json!({"dependent_source_ids": ["source:b"]}));
        assert_eq!(error.error_code.http_status(), 409);
        assert!(!error.retryable);
        assert_eq!(
            serde_json::to_value(error).ok(),
            Some(serde_json::json!({
                "error_code": "source_has_dependents",
                "message": "Retract them first.",
                "retryable": false,
                "details": {"dependent_source_ids": ["source:b"]}
            }))
        );
    }
}
