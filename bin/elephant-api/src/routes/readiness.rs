//! Authenticated readiness, separate from process liveness and source coverage.

use std::sync::Arc;

use axum::{extract::State, http::StatusCode, routing::get, Extension, Json, Router};
use serde::Serialize;

use crate::auth::Principal;
use crate::public_error::{ApiFailure, ErrorCode, PublicError};
use crate::runtime::{RuntimeManager, RuntimeMode};

#[derive(Debug, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Expose each existing readiness dimension independently on the wire."
)]
pub struct ReadinessResponse {
    pub ready: bool,
    pub configured: bool,
    pub runtime_mode: RuntimeMode,
    pub storage_ready: bool,
    pub worker_ready: bool,
    pub semantic_ingest_ready: bool,
    pub recovery_ready: bool,
    pub draining: bool,
    /// The read warm-up has finished (or reached its cap, or is not needed).
    pub warmed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<PublicError>,
}

pub(super) fn authorize_status(principal: &Principal) -> Result<(), ApiFailure> {
    if principal.bypass_abac
        || principal.scopes.iter().any(|scope| {
            matches!(
                scope.as_str(),
                "*" | "read:status" | "read:system" | "read:space_config"
            )
        })
    {
        return Ok(());
    }
    Err(ApiFailure::new(
        ErrorCode::ForbiddenSpace,
        "Readiness requires read:status scope",
    ))
}

async fn readiness(
    State(runtime): State<Arc<RuntimeManager>>,
    Extension(principal): Extension<Principal>,
) -> Result<(StatusCode, Json<ReadinessResponse>), ApiFailure> {
    authorize_status(&principal)?;
    let status = runtime.get_readiness().await;
    let recovery_ready = runtime
        .current_storage()
        .await
        .is_some_and(|storage| storage.recovery_status().ready);
    let draining = runtime.is_draining();
    let warmed = runtime.warmup_report().allows_ready();
    let ready = status.configured
        && warmed
        && status.storage_ready
        && recovery_ready
        && !draining
        && (!runtime.workers_required().await || status.semantic_ingest_ready);
    Ok((
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(ReadinessResponse {
            ready,
            configured: status.configured,
            runtime_mode: status.runtime_mode,
            storage_ready: status.storage_ready,
            worker_ready: status.worker_ready,
            semantic_ingest_ready: status.semantic_ingest_ready,
            recovery_ready,
            draining,
            warmed,
            error: (!ready).then(|| {
                PublicError::new(
                    ErrorCode::NotReady,
                    "Requested service capabilities are not ready",
                )
            }),
        }),
    ))
}

pub fn readiness_routes() -> Router<Arc<RuntimeManager>> {
    Router::new().route("/v1/readiness", get(readiness))
}

/// Process liveness has no database, worker, provider or authentication dependency.
pub async fn liveness() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status":"healthy"}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn draining_service_stays_live_but_is_not_ready() -> Result<(), Box<dyn std::error::Error>>
    {
        let runtime = Arc::new(RuntimeManager::new_with_storage_for_tests(
            elephant_storage::StorageClient::new_embedded().await?,
        ));
        runtime.begin_shutdown().await;
        let principal = Principal {
            scopes: vec!["read:status".into()],
            ..Principal::default()
        };
        let response = readiness_routes()
            .with_state(runtime)
            .layer(Extension(principal))
            .oneshot(
                Request::builder()
                    .uri("/v1/readiness")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        Ok(())
    }

    async fn readiness_of(
        runtime: &Arc<RuntimeManager>,
    ) -> Result<(StatusCode, serde_json::Value), Box<dyn std::error::Error>> {
        let principal = Principal {
            scopes: vec!["read:status".into()],
            ..Principal::default()
        };
        let response = readiness_routes()
            .with_state(runtime.clone())
            .layer(Extension(principal))
            .oneshot(
                Request::builder()
                    .uri("/v1/readiness")
                    .body(Body::empty())?,
            )
            .await?;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }

    /// R-O01: a runtime that warms up before readiness answers not ready
    /// (retryable) until the warm-up has finished, then ready.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the runtime through every readiness read."
    )]
    async fn readiness_waits_for_the_read_warmup() -> Result<(), Box<dyn std::error::Error>> {
        let runtime = Arc::new(RuntimeManager::new_with_storage_for_tests(
            elephant_storage::StorageClient::new_embedded().await?,
        ));
        runtime.require_warmup();
        let (status, body) = readiness_of(&runtime).await?;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["warmed"], false, "{body}");
        assert_eq!(body["error"]["retryable"], true, "{body}");
        runtime.start_warmup().await?;
        let (status, body) = readiness_of(&runtime).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["warmed"], true, "{body}");
        Ok(())
    }

    /// R-O01: reads answer a fast retryable not-ready during the warm-up only
    /// when the setting is on (it is off by default), and never after it.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the runtime through every readiness read."
    )]
    async fn reads_wait_for_the_warmup_only_when_configured(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let runtime = Arc::new(RuntimeManager::new_with_storage_for_tests(
            elephant_storage::StorageClient::new_embedded().await?,
        ));
        runtime.require_warmup();
        assert!(!runtime.reads_wait_for_warmup().await, "off by default");
        assert!(runtime.warming_refusal().await.is_none());
        runtime.set_reads_wait_for_warmup_for_tests(true).await;
        let refusal = runtime.warming_refusal().await;
        assert!(
            refusal.as_ref().is_some_and(
                |refusal| refusal.error_code == ErrorCode::NotReady && refusal.retryable
            ),
            "{refusal:?}"
        );
        runtime.start_warmup().await?;
        assert!(
            runtime.warming_refusal().await.is_none(),
            "never after the warm-up"
        );
        Ok(())
    }

    #[test]
    fn ingest_scope_does_not_grant_global_status() {
        let principal = Principal {
            scopes: vec!["write:source".into()],
            ..Principal::default()
        };
        assert!(authorize_status(&principal).is_err());
    }
}
