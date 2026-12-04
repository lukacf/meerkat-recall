//! Status-only event changes: retire, reject or reinstate an event without
//! re-deriving it from its evidence. The stored envelope is kept exactly, so
//! the change can never widen who reads the row; the caller must already be
//! able to read and write it, and the current read must show it (404
//! otherwise, as for reads).
//!
//! On an imported row the commit also settles the row's historical supports:
//! the one carrying its exact content and its source's publication converts
//! into native ownership and the others retire. Their count is on the audit
//! reason and the split in the response; with no such support the change is
//! refused (409 `HISTORICAL_LINEAGE_UNRESOLVED`) and nothing is written.
use super::{
    authorize_event, require_space_id, ApiError, ApiResult, AuthPrincipal, Json, Path, State,
    StatusCode, TimelineState,
};
use elephant_storage::parse_id;
use elephant_storage::record_status::{
    change_event_status, event_status, RecordStatus, StatusChange, StatusChangeError,
};
use elephant_types::ids::TableName;
use elephant_types::records::{Event, EventStatus};
use serde::Deserialize;
use std::sync::Arc;

/// Body of `POST /v1/timeline/{id}/status`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventStatusRequest {
    /// Requested status: `superseded` or `rejected` from approved/candidate.
    /// A superseded or rejected event returns only to the status it had
    /// before it was retired, read from its audit trail; when that is unknown
    /// it returns only to candidate, so a candidate is never promoted here.
    /// Unknown includes a change made without an audit row and an audited
    /// edit made while the event was retired.
    pub status: EventStatus,
    /// Why, 1-1024 characters. Kept on the audit row only.
    pub reason: String,
    /// The fingerprint read from `GET /v1/timeline/{id}/status`; a mismatch is 409.
    #[serde(default)]
    pub expected_fingerprint: Option<String>,
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "A map_err adapter takes the error by value."
)]
pub(super) fn status_error(error: StatusChangeError) -> (StatusCode, Json<ApiError>) {
    let (status, code) = match &error {
        StatusChangeError::Invalid(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
        StatusChangeError::Stale => (StatusCode::CONFLICT, "CONFLICT"),
        StatusChangeError::HistoricalLineageUnresolved => {
            (StatusCode::CONFLICT, "HISTORICAL_LINEAGE_UNRESOLVED")
        }
        StatusChangeError::Storage(error) => return ApiError::storage(error),
    };
    (
        status,
        Json(ApiError {
            code: code.into(),
            message: error.to_string(),
            details: None,
        }),
    )
}

/// The live stored event, readable and writable by the caller and visible to
/// it through the current read.
async fn authorized_event(
    state: &TimelineState,
    principal: &AuthPrincipal,
    space_id: &str,
    id: &str,
) -> Result<Event, (StatusCode, Json<ApiError>)> {
    let rid = parse_id(id, TableName::Event).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(error.to_string())),
        )
    })?;
    let event = state
        .event_repo
        .get(space_id, &rid)
        .await
        .map_err(|error| ApiError::storage(&error))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ApiError::not_found("Event", id)),
            )
        })?;
    for scope in ["read:event", "write:event"] {
        authorize_event(state, principal, &event, scope)
            .map_err(|error| (StatusCode::FORBIDDEN, Json(error)))?;
    }
    // A row the current read would not show (a stricter evidence or parent
    // envelope, an ineligible import, withdrawn support) is not found here
    // either. The stored row, not its projection, is what gets changed.
    super::super::current_read::require(
        state.storage.as_ref(),
        &state.authz,
        principal,
        event.clone(),
        "read:event",
    )
    .await?;
    Ok(event)
}

/// GET /v1/timeline/{id}/status - Status and fingerprint, for writers.
pub(super) async fn get_status(
    State(state): State<Arc<TimelineState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<RecordStatus> {
    let space_id = require_space_id(&principal)?;
    state
        .authz
        .authorize_space_scope(&principal, &space_id, "write:event")
        .map_err(|error| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: "ACCESS_DENIED".into(),
                    message: error.message,
                    details: None,
                }),
            )
        })?;
    let event = authorized_event(&state, &principal, &space_id, &id).await?;
    event_status(&event).map(Json).map_err(status_error)
}

/// POST /v1/timeline/{id}/status - Change only the event's status.
#[allow(
    clippy::significant_drop_tightening,
    reason = "The mutation fence spans authorization of the stored row and its commit."
)]
pub(super) async fn set_status(
    State(state): State<Arc<TimelineState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Json(request): Json<EventStatusRequest>,
) -> ApiResult<StatusChange> {
    let space_id = require_space_id(&principal)?;
    let mutation = super::mutation::begin(&state, &principal, &space_id).await?;
    let observed = authorized_event(&state, &principal, &space_id, &id).await?;
    let Some(mutation) = mutation else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError {
                code: "NOT_READY".into(),
                message: "Runtime storage is not configured".into(),
                details: None,
            }),
        ));
    };
    change_event_status(
        mutation,
        &observed,
        request.status,
        request.expected_fingerprint.as_deref(),
        &request.reason,
        &principal.subject,
    )
    .await
    .map(Json)
    .map_err(status_error)
}

#[cfg(test)]
#[path = "timeline_status_tests.rs"]
mod tests;
