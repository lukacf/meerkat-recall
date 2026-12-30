//! Runtime capability enforcement shared by the REST data routes.

use std::sync::Arc;

use axum::{
    extract::{MatchedPath, Request, State},
    http::Method,
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::public_error::{ApiFailure, ErrorCode};
use crate::runtime::{RuntimeManager, RuntimeMode};

fn is_query(method: &Method, path: Option<&str>) -> bool {
    if matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS) {
        return true;
    }
    *method == Method::POST
        && matches!(
            path,
            Some(
                "/v1/entities/search"
                    | "/v1/entities/batch-get"
                    | "/v1/relationships/search"
                    | "/v1/timeline/search"
                    | "/v1/assertions/search"
                    | "/v1/viewer/{kind}/recheck"
                    | "/v1/docs/search"
                    | "/v1/spaces/{space}/search"
                    | "/v1/spaces/{space_id}/search"
                    | "/v1/sources/search"
                    | "/v1/system/snapshot/export"
            )
        )
}

#[expect(
    clippy::large_futures,
    clippy::redundant_pub_crate,
    clippy::too_many_lines,
    reason = "Keep the crate-scoped middleware boundary and original dispatch future layout."
)]
pub(crate) async fn enforce_runtime_access(
    State(runtime): State<Arc<RuntimeManager>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let restore = matches!(
        path,
        Some("/v1/system/snapshot/restore" | "/v1/system/snapshot/import")
    );
    let owns_barrier = matches!(
        path,
        Some(
            "/v1/system/snapshot/export"
                | "/v1/system/snapshot/restore"
                | "/v1/system/snapshot/import"
        )
    ) || (*request.method() == Method::POST
        && matches!(path, Some("/v1/spaces/{space}/sources/{external_id}")));
    let status = runtime.get_readiness().await;
    if !status.storage_ready && !restore {
        return ApiFailure::new(
            ErrorCode::NotReady,
            "Storage recovery or runtime drain is in progress",
        )
        .into_response();
    }
    if !is_query(request.method(), path) && runtime.is_draining() {
        return ApiFailure::new(ErrorCode::NotReady, "Runtime is draining").into_response();
    }
    if !is_query(request.method(), path) && status.runtime_mode == RuntimeMode::ReadOnly {
        return ApiFailure::new(
            ErrorCode::CapabilityDisabled,
            "This runtime permits queries only",
        )
        .into_response();
    }
    if owns_barrier {
        return next.run(request).await;
    }
    let Some(storage) = runtime.current_storage().await else {
        return ApiFailure::new(ErrorCode::NotReady, "Storage is not configured").into_response();
    };
    let query = is_query(request.method(), path);
    if query {
        if let Some(refusal) = runtime.warming_refusal().await {
            return ApiFailure(refusal).into_response();
        }
    }
    let route = path.unwrap_or("unmatched").to_owned();
    // Names this request in its read log lines; no request content.
    let request_id = uuid::Uuid::new_v4();
    let method = request.method().clone();
    let read_storage = storage.clone();
    let read_deadline = runtime.read_deadline().await;
    // Keep the complete retrying read off the stack of every enclosing
    // middleware and recovery-barrier future during deep evidence checks.
    let dispatch = Box::pin(async move {
        if query {
            // One budget from admission through the handler and the final
            // fence. Barrier owners returned above and mutations are not timed.
            // A read its final fence refuses is re-read fresh within the same
            // budget; that needs the request again, so only a body of known,
            // bounded length is buffered. Any other read gets one attempt.
            let (attempts, mut replay) = match prepare(request).await {
                Prepared::Buffered(replay) => (
                    elephant_storage::read_eligibility::READ_FENCE_ATTEMPTS,
                    Replay::Buffered(replay),
                ),
                Prepared::Once(request) => (1, Replay::Once(Some(request))),
                Prepared::Refused(response) => return response,
            };
            match elephant_storage::read_eligibility::with_bounded_read_fence_retry(
                read_storage,
                read_deadline,
                attempts,
                |_| next.clone().run(replay.request()),
            )
            .await
            {
                Ok(Ok(response)) => response,
                Ok(Err(elephant_storage::StorageError::Conflict(reason))) => {
                    tracing::warn!(
                        surface = "rest",
                        %method,
                        route = %route,
                        %request_id,
                        reason = %reason,
                        exhausted_total = elephant_storage::read_eligibility::read_fence_exhausted(),
                        "Read returned not_ready: its final fence failed"
                    );
                    ApiFailure::new(
                        ErrorCode::NotReady,
                        "Source visibility changed while assembling this response; retry the read",
                    )
                    .into_response()
                }
                Ok(Err(error)) => ApiFailure::from(error).into_response(),
                Err(elephant_storage::read_eligibility::ReadDeadlineExceeded) => {
                    tracing::warn!(
                        reason = elephant_storage::read_eligibility::READ_DEADLINE_REASON,
                        surface = "rest",
                        %method,
                        route = %route,
                        %request_id,
                        deadline_ms = u64::try_from(read_deadline.as_millis()).unwrap_or(u64::MAX),
                        expiries_total = elephant_storage::read_eligibility::read_deadline_expiries(),
                        "Read deadline exceeded; returned typed unavailable without content"
                    );
                    read_deadline_exceeded().into_response()
                }
            }
        } else {
            next.run(request).await
        }
    });
    match storage.with_activity(dispatch).await {
        Ok(response) => response,
        Err(error) => {
            tracing::debug!(error=%error,"HTTP storage admission refused");
            ApiFailure::new(
                ErrorCode::NotReady,
                "Storage recovery or maintenance is in progress",
            )
            .into_response()
        }
    }
}

/// Largest query body buffered so a fence-refused read can be re-read.
const REPLAY_BODY_LIMIT: u64 = 1024 * 1024;

/// A query request that can be sent to the handler more than once.
struct BufferedRequest {
    parts: axum::http::request::Parts,
    body: axum::body::Bytes,
}

/// A query request as prepared for the fenced read.
enum Prepared {
    /// Buffered: may be re-read.
    Buffered(BufferedRequest),
    /// Unbuffered (no declared length, or over the limit): one attempt.
    Once(Request),
    /// A body that could not be read as declared.
    Refused(Response),
}

enum Replay {
    Buffered(BufferedRequest),
    Once(Option<Request>),
}

impl Replay {
    fn request(&mut self) -> Request {
        match self {
            Self::Buffered(buffered) => Request::from_parts(
                buffered.parts.clone(),
                axum::body::Body::from(buffered.body.clone()),
            ),
            // Built with one attempt: the retry helper never asks twice.
            Self::Once(request) => request.take().unwrap_or_default(),
        }
    }
}

/// Buffer a query whose body has a declared length within the limit (GETs
/// declare none and carry none); keep any other request for one attempt.
async fn prepare(request: Request) -> Prepared {
    let declared = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let bodyless = matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) && declared.is_none_or(|length| length == 0);
    let Some(length) = declared.or_else(|| bodyless.then_some(0)) else {
        return Prepared::Once(request);
    };
    if length > REPLAY_BODY_LIMIT {
        return Prepared::Once(request);
    }
    let (parts, body) = request.into_parts();
    let limit = usize::try_from(REPLAY_BODY_LIMIT).unwrap_or(usize::MAX);
    axum::body::to_bytes(body, limit).await.map_or_else(
        |_| {
            Prepared::Refused(
                ApiFailure::new(
                    ErrorCode::InvalidRequest,
                    "Request body could not be read as declared",
                )
                .into_response(),
            )
        },
        |body| Prepared::Buffered(BufferedRequest { parts, body }),
    )
}

/// Typed expiry of a covered read: retryable Unavailable (HTTP 503), with no
/// partial content, totals or cursors.
fn read_deadline_exceeded() -> ApiFailure {
    ApiFailure::new(
        ErrorCode::Unavailable,
        "Read deadline exceeded before a complete result; nothing partial was returned",
    )
}
