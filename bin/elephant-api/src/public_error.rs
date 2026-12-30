//! HTTP projection of the shared public error contract.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use elephant_storage::StorageError;
pub use elephant_types::public_error::{ErrorCode, PublicError};

/// Error returned by the versioned public adapters.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ApiFailure(pub PublicError);

impl ApiFailure {
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self(PublicError::new(code, message))
    }
}

impl IntoResponse for ApiFailure {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.0.error_code.http_status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self.0)).into_response()
    }
}

impl From<StorageError> for ApiFailure {
    fn from(error: StorageError) -> Self {
        Self::from(&error)
    }
}

impl From<&StorageError> for ApiFailure {
    fn from(error: &StorageError) -> Self {
        match error {
            StorageError::ErasureInProgress => Self::new(
                ErrorCode::NotReady,
                "Source erasure is in progress; retry after cleanup",
            ),
            StorageError::NotFound(_) => Self::new(ErrorCode::NotFound, "Record not found"),
            StorageError::SourceHasDependents(ids) => Self(dependents_refusal(ids)),
            StorageError::RetractionNotReversible => Self::new(
                ErrorCode::RetractionNotReversible,
                "This source's publication is a historical import and its retraction recorded no inverse, so it cannot be restored.",
            ),
            StorageError::RestoreWindowExpired => Self::new(
                ErrorCode::RestoreWindowExpired,
                "This source was retracted longer ago than its restore window; it can no longer be restored.",
            ),
            StorageError::Conflict(code) if code.starts_with("unknown_space") => {
                Self::new(ErrorCode::UnknownSpace, "Unknown space")
            }
            StorageError::DataIntegrityError(code) if code == "payload_too_large" => Self::new(
                ErrorCode::PayloadTooLarge,
                "Source text exceeds 2000000 UTF-8 bytes",
            ),
            StorageError::Conflict(code) if error.lifecycle_refusal().is_some() => {
                log_conflict(code);
                Self(lifecycle_refusal(code))
            }
            StorageError::Conflict(code) if error.is_idempotency_conflict() => {
                log_conflict(code);
                Self::new(
                    ErrorCode::IdempotencyConflict,
                    "This idempotency key was already used for a different request; use a new key.",
                )
            }
            StorageError::Conflict(code) => {
                log_conflict(code);
                Self::new(
                    ErrorCode::ConflictGeneration,
                    "Source generation or immutable revision changed; fetch its head before retrying.",
                )
            }
            other => {
                tracing::warn!(error = %other, "Public storage operation failed");
                Self::new(ErrorCode::Unavailable, "Storage operation unavailable")
            }
        }
    }
}

/// The fixed part of a storage conflict code, safe to log: the text before any
/// ':' and before the first character other than an ASCII letter, '_', '-' or
/// a space, so formatted ids, counts and provider text never reach the log.
pub(crate) fn conflict_reason(code: &str) -> &str {
    let head = code.split(':').next().unwrap_or_default();
    let end = head
        .find(|c: char| !(c.is_ascii_alphabetic() || matches!(c, '_' | '-' | ' ')))
        .unwrap_or(head.len());
    let reason = head[..end].trim_end();
    &reason[..reason.len().min(96)]
}

/// Typed refusal for a source lifecycle request that re-reading and retrying
/// cannot clear: never "retry", and the storage reason code in `details`.
pub(crate) fn lifecycle_refusal(reason: &str) -> PublicError {
    PublicError::new(
        ErrorCode::LifecycleRefused,
        "This source request is refused for the reason in details.reason. Re-reading the source or retrying unchanged will not succeed.",
    )
    .with_details(serde_json::json!({ "reason": reason }))
}

/// Typed refusal for a source request blocked by other live sources: never
/// "retry", and the blocking source ids (ids only) in `details`.
pub(crate) fn dependents_refusal(ids: &[String]) -> PublicError {
    tracing::warn!(
        reason = "source_erasure_cross_source_dependency",
        dependents = ids.len(),
        "Public storage conflict"
    );
    PublicError::new(
        ErrorCode::SourceHasDependents,
        "Other sources depend on this source (details.dependent_source_ids), so it cannot be retracted or erased while they exist. Retrying unchanged will not succeed.",
    )
    .with_details(serde_json::json!({ "dependent_source_ids": ids }))
}

/// Every storage conflict that becomes a public 409 logs its reason, because
/// the public body is generic and a stale plan otherwise looks the same as a
/// conflict that recurs on every attempt.
pub(crate) fn log_conflict(code: &str) {
    tracing::warn!(reason = conflict_reason(code), "Public storage conflict");
}

/// Preserve typed storage failures in routes retaining the legacy error envelope.
#[expect(
    clippy::needless_pass_by_value,
    reason = "Preserve the owned legacy adapter signature and original error drop boundary."
)]
pub(crate) fn legacy_storage_failure(
    error: StorageError,
) -> (StatusCode, Json<crate::routes::entities::ApiError>) {
    legacy_storage_failure_ref(&error)
}

/// Borrowed projection for retained adapters that must inspect an error afterward.
pub(crate) fn legacy_storage_failure_ref(
    error: &StorageError,
) -> (StatusCode, Json<crate::routes::entities::ApiError>) {
    let public = ApiFailure::from(error).0;
    let status = StatusCode::from_u16(public.error_code.http_status())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let code = match public.error_code {
        ErrorCode::Unauthorized => "UNAUTHORIZED",
        ErrorCode::ForbiddenSpace => "FORBIDDEN",
        ErrorCode::UnknownSpace => "UNKNOWN_SPACE",
        ErrorCode::NotReady => "NOT_READY",
        ErrorCode::Unavailable => "STORAGE_ERROR",
        ErrorCode::CapabilityDisabled => "CAPABILITY_DISABLED",
        ErrorCode::ConflictGeneration => "CONFLICT",
        ErrorCode::IdentityDecisionStale => "IDENTITY_DECISION_STALE",
        ErrorCode::IdentityDecisionNotOwned => "IDENTITY_DECISION_NOT_OWNED",
        ErrorCode::SourceHasDependents => "SOURCE_HAS_DEPENDENTS",
        ErrorCode::RetractionNotReversible => "RETRACTION_NOT_REVERSIBLE",
        ErrorCode::RestoreWindowExpired => "RESTORE_WINDOW_EXPIRED",
        ErrorCode::LifecycleRefused => "LIFECYCLE_REFUSED",
        ErrorCode::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
        ErrorCode::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
        ErrorCode::ProviderUnapproved => "PROVIDER_UNAPPROVED",
        ErrorCode::RateLimited => "RATE_LIMITED",
        ErrorCode::InvalidRequest => "VALIDATION_ERROR",
        ErrorCode::NotFound => "NOT_FOUND",
    };
    (
        status,
        Json(crate::routes::entities::ApiError {
            code: code.into(),
            message: public.message,
            details: public.details,
        }),
    )
}

impl From<crate::authz::AuthzError> for ApiFailure {
    fn from(_: crate::authz::AuthzError) -> Self {
        Self::new(
            ErrorCode::ForbiddenSpace,
            "Operation not permitted in the selected space",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_status_and_body_preserve_the_shared_classification() -> Result<(), serde_json::Error>
    {
        for error in [
            StorageError::ErasureInProgress,
            StorageError::Conflict("generation changed".into()),
            StorageError::NotFound("private identifier".into()),
            StorageError::QueryError("private database query".into()),
        ] {
            let expected = match &error {
                StorageError::ErasureInProgress => ErrorCode::NotReady,
                StorageError::Conflict(_) => ErrorCode::ConflictGeneration,
                StorageError::NotFound(_) => ErrorCode::NotFound,
                _ => ErrorCode::Unavailable,
            };
            let (status, Json(body)) = legacy_storage_failure(error);
            let encoded = serde_json::to_value(body)?;
            assert_eq!(status.as_u16(), expected.http_status());
            assert_eq!(encoded["error_code"], serde_json::to_value(expected)?);
            assert_eq!(encoded["retryable"], expected.retryable());
            assert!(!encoded["message"]
                .as_str()
                .unwrap_or_default()
                .contains("private"));
        }
        Ok(())
    }

    #[test]
    fn conflict_reason_keeps_only_the_fixed_code() {
        assert_eq!(
            conflict_reason("stale_source_publication"),
            "stale_source_publication"
        );
        assert_eq!(
            conflict_reason("standing_watch_missing_scope:read:entity"),
            "standing_watch_missing_scope"
        );
        assert_eq!(
            conflict_reason("Record already exists: entity:0f8c1d2e"),
            "Record already exists"
        );
        assert_eq!(
            conflict_reason("Duplicate system_event sequence 42 in space household"),
            "Duplicate system_event sequence"
        );
        assert_eq!(
            conflict_reason("source incarnation changed during document preflight"),
            "source incarnation changed during document preflight"
        );
        assert_eq!(
            conflict_reason("provider_authorization: \"private\" text"),
            "provider_authorization"
        );
        assert_eq!(conflict_reason("caf\u{e9} private"), "caf");
        assert_eq!(conflict_reason(&"x".repeat(200)).len(), 96);
        assert_eq!(conflict_reason(""), "");
    }

    #[tokio::test]
    async fn reservation_is_retryable_503_and_generation_conflict_stays_409(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let response = ApiFailure::from(StorageError::ErasureInProgress).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await?;
        let body: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(
            body,
            serde_json::json!({
                "error_code": "not_ready",
                "message": "Source erasure is in progress; retry after cleanup",
                "retryable": true,
            })
        );
        let conflict = ApiFailure::from(StorageError::Conflict("generation changed".into()));
        assert_eq!(conflict.0.error_code, ErrorCode::ConflictGeneration);
        assert!(!conflict.0.retryable);
        assert_eq!(conflict.into_response().status(), StatusCode::CONFLICT);
        Ok(())
    }
}
