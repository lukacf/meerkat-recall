//! Source-grounded, explicitly authorized access to private assessor reasons.
use super::{
    action_disposition, require_space_id, ApiError, ApiResult, AssertionsState, AuthPrincipal,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use elephant_storage::{
    canonical_commit::CanonicalRepository, space_grant_repository::SpaceGrantRepository,
};
use serde_json::{json, Value};
use std::sync::Arc;

#[allow(
    clippy::significant_drop_tightening,
    reason = "Retain authorization and storage handles across the final grant and epoch checks."
)]
pub(super) async fn details(
    State(state): State<Arc<AssertionsState>>,
    Extension(principal): Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<Value> {
    let space = require_space_id(&principal)?;
    let storage = state.storage.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::internal("Review storage unavailable")),
        )
    })?;
    let denied = || {
        (
            StatusCode::FORBIDDEN,
            Json(ApiError {
                code: "FORBIDDEN".into(),
                message: "Private review permission required".into(),
                details: None,
            }),
        )
    };
    let scope = "read:review_reasons";
    state
        .authz
        .authorize_space_scope(&principal, &space, scope)
        .map_err(|_| denied())?;
    let grants = SpaceGrantRepository::new(storage.clone());
    let grant = grants
        .get(&space, &principal.subject)
        .await
        .map_err(|e| ApiError::storage(&e))?
        .filter(|grant| grant.active && grant.scopes.contains(scope))
        .ok_or_else(denied)?;
    let rid = parse_claim(&id).ok_or_else(invalid_claim)?;
    let missing = || {
        (
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Currentness", &id)),
        )
    };
    let canonical = CanonicalRepository::new(storage.clone());
    let epoch = canonical
        .observe_epoch(&space)
        .await
        .map_err(|e| ApiError::storage(&e))?;
    let assertion = state
        .assertion_repo
        .get(&space, &rid)
        .await
        .map_err(|e| ApiError::storage(&e))?
        .ok_or_else(missing)?;
    let review = elephant_storage::assertion_review::verified_claim_review(
        storage,
        &assertion,
        &action_disposition::authorization(&state, &principal),
    )
    .await
    .map_err(|e| ApiError::storage(&e))?
    .ok_or_else(missing)?;
    if grants
        .get(&space, &principal.subject)
        .await
        .map_err(|e| ApiError::storage(&e))?
        != Some(grant)
    {
        return Err(denied());
    }
    if canonical
        .observe_epoch(&space)
        .await
        .map_err(|e| ApiError::storage(&e))?
        != epoch
    {
        return Err((
            StatusCode::CONFLICT,
            Json(ApiError::validation("Currentness changed during read")),
        ));
    }
    Ok(Json(
        json!({"assessment":review.assessment,"passes":review.passes,"submitted":review.submitted}),
    ))
}

fn reviewer_denied() -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::FORBIDDEN,
        Json(ApiError {
            code: "FORBIDDEN".into(),
            message: "Source review assignment required".into(),
            details: None,
        }),
    )
}
fn parse_claim(id: &str) -> Option<elephant_types::RecordId> {
    let claim = elephant_storage::parse_id(id, elephant_types::TableName::Assertion).ok()?;
    (claim.table() == elephant_types::TableName::Assertion).then_some(claim)
}
fn invalid_claim() -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ApiError::validation("Expected an assertion ID")),
    )
}
#[allow(
    clippy::significant_drop_tightening,
    reason = "Retain authorization and storage handles across the final grant and epoch checks."
)]
pub(super) async fn input(
    State(state): State<Arc<AssertionsState>>,
    Extension(principal): Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<Value> {
    let space = require_space_id(&principal)?;
    state
        .authz
        .authorize_space_scope(&principal, &space, "review:source")
        .map_err(|_| reviewer_denied())?;
    let storage = state.storage.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::internal("Review storage unavailable")),
        )
    })?;
    let canonical = CanonicalRepository::new(storage.clone());
    let epoch = canonical
        .observe_epoch(&space)
        .await
        .map_err(|e| ApiError::storage(&e))?;
    let grants = SpaceGrantRepository::new(storage.clone());
    let grant = grants
        .get(&space, &principal.subject)
        .await
        .map_err(|e| ApiError::storage(&e))?
        .filter(|grant| grant.active && grant.scopes.contains("review:source"))
        .ok_or_else(reviewer_denied)?;
    let rid = parse_claim(&id).ok_or_else(invalid_claim)?;
    let missing = || {
        (
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Review input", &id)),
        )
    };
    let assertion = state
        .assertion_repo
        .get(&space, &rid)
        .await
        .map_err(|e| ApiError::storage(&e))?
        .ok_or_else(missing)?;
    let allowed = action_disposition::authorization(&state, &principal);
    let proof = elephant_storage::assertion_review::review_evidence(storage, &assertion, &allowed)
        .await
        .map_err(|e| ApiError::storage(&e))?
        .ok_or_else(missing)?;
    let newer = elephant_pipeline::maintenance::currentness::newer_review_inputs(
        storage,
        &assertion,
        &proof.source_context,
        &allowed,
    )
    .await
    .map_err(|e| ApiError::storage(&e))?;
    let mut required_inputs = newer.inputs;
    required_inputs.insert(rid.clone(), proof.digest.clone());
    let previous =
        elephant_storage::assertion_review::verified_claim_review(storage, &assertion, &allowed)
            .await
            .map_err(|e| ApiError::storage(&e))?
            .map(|review| review.assessment);
    let statement_class = assertion
        .temporal_scope
        .as_ref()
        .map(|scope| elephant_types::publication::StatementClass::from(scope.kind))
        .or_else(|| previous.as_ref().and_then(|review| review.statement_class));
    let unconfirmed = assertion
        .temporal_scope
        .as_ref()
        .and_then(|scope| scope.unconfirmed)
        .or_else(|| previous.as_ref().and_then(|review| review.unconfirmed));
    let review_by = previous
        .as_ref()
        .and_then(|review| review.review_by)
        .or_else(|| proof.document.as_ref().map(|document| document.review_by));
    if grants
        .get(&space, &principal.subject)
        .await
        .map_err(|e| ApiError::storage(&e))?
        != Some(grant)
    {
        return Err(reviewer_denied());
    }
    if canonical
        .observe_epoch(&space)
        .await
        .map_err(|e| ApiError::storage(&e))?
        != epoch
    {
        return Err((
            StatusCode::CONFLICT,
            Json(ApiError::validation("Review input changed")),
        ));
    }
    Ok(Json(
        json!({"id":rid,"fingerprint":proof.digest,"review_version":previous.as_ref().map(|review|&review.version),"statement_class":statement_class,
        "unconfirmed":unconfirmed,"review_by":review_by,"document":proof.document,"publication":proof.publication,"evidence":assertion.evidence,
        "passage":proof.quote,"document_time":proof.source_context.document_time,"document_date":proof.source_context.document_date,
                "document_time_basis":proof.source_context.document_time_basis,"relative_reference":proof.source_context.relative_reference,
        "source_kind":proof.source_context.source_kind,"source_observed_at":proof.source_context.source_observed_at,"subject":assertion.subject_text,"predicate":assertion.predicate_raw,"object":assertion.object_text,
        "object_literal":assertion.object_literal,"observed_at":assertion.observed_at,"source_event_time":assertion.source_event_time,
        "temporal_scope":assertion.temporal_scope,"newer_claims":newer.claims,"unordered_claims":newer.unordered_claims,"required_inputs":required_inputs}),
    ))
}
#[allow(
    clippy::significant_drop_tightening,
    reason = "Retain authorization and storage handles across the final grant and epoch checks."
)]
pub(super) async fn submit(
    State(state): State<Arc<AssertionsState>>,
    Extension(principal): Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Json(submission): Json<elephant_pipeline::maintenance::currentness::SubmittedReview>,
) -> ApiResult<Value> {
    use elephant_pipeline::PipelineError;
    let space = require_space_id(&principal)?;
    state
        .authz
        .authorize_space_scope(&principal, &space, "review:source")
        .map_err(|_| reviewer_denied())?;
    let storage = state.mutation_storage.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::internal("Review storage unavailable")),
        )
    })?;
    let rid = parse_claim(&id).ok_or_else(invalid_claim)?;
    let version = Box::pin(elephant_pipeline::maintenance::currentness::submit_review(
        storage,
        &space,
        &principal.subject,
        &rid,
        submission,
        &action_disposition::authorization(&state, &principal),
    ))
    .await
    .map_err(|error| match error {
        PipelineError::StorageError(error) => super::assertion_storage_error(&error),
        PipelineError::SecurityViolation(_) => reviewer_denied(),
        PipelineError::NotFound(_) => (
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Review input", &id)),
        ),
        PipelineError::ValidationError(_) => (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation("Invalid claim review or evidence")),
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ApiError::internal("Review unavailable")),
        ),
    })?;
    Ok(Json(json!({"id":rid,"review_version":version})))
}

#[cfg(test)]
mod tests {
    #[test]
    fn review_routes_reject_a_typed_id_from_another_table() {
        let id = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
        assert!(super::parse_claim(&id.to_string()).is_none());
    }
}
