//! Reader-bound keyset continuation over the existing authorized assertion projection.

use super::{
    authorize_assertion_search, search_page, ApiError, ApiResult, AssertionSearchRequest,
    AssertionsState, AuthPrincipal,
};
use crate::routes::{require_space_id, SearchPage, SearchPageRequest};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use chrono::Utc;
use elephant_types::records::assertion::Assertion;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Continuation {
    /// Domain-separated fingerprint of the complete grant, selection and route version.
    binding: String,
    /// Last ID already disclosed to this reader.
    after: String,
    exp: i64,
}

// Grants are rebuilt from the token on each request. Preserve the policy engine's
// first-clearance precedence while canonicalizing each unordered membership set.
fn binding(
    principal: &AuthPrincipal,
    selection: &AssertionSearchRequest,
) -> serde_json::Result<String> {
    super::super::viewer_disclosure::reader_binding(
        principal,
        "recall.assertion-export.v1",
        selection,
    )
}

fn invalid_cursor() -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ApiError::validation(
            "Invalid or expired assertion export cursor. Restart the export.",
        )),
    )
}

#[allow(clippy::result_large_err)]
fn after(
    token: &str,
    secret: &[u8],
    binding: &str,
) -> Result<String, (StatusCode, Json<ApiError>)> {
    if token.len() > 2048 {
        return Err(invalid_cursor());
    }
    let mut validation = Validation::new(Algorithm::HS256);
    validation.leeway = 0;
    let claims =
        jsonwebtoken::decode::<Continuation>(token, &DecodingKey::from_secret(secret), &validation)
            .map_err(|_| invalid_cursor())?
            .claims;
    if claims.binding != binding {
        return Err(invalid_cursor());
    }
    Ok(claims.after)
}

pub(super) async fn export(
    State(state): State<Arc<AssertionsState>>,
    Extension(principal): Extension<AuthPrincipal>,
    Query(selection): Query<AssertionSearchRequest>,
    Query(options): Query<super::super::viewer_disclosure::DisclosureOptions>,
) -> ApiResult<SearchPage<Assertion>> {
    directory(
        state,
        principal,
        SearchPageRequest {
            filters: selection,
            include_total: false,
            include_disclosure: options.include_disclosure,
        },
    )
    .await
}

pub(super) async fn directory(
    state: Arc<AssertionsState>,
    principal: AuthPrincipal,
    request: SearchPageRequest<AssertionSearchRequest>,
) -> ApiResult<SearchPage<Assertion>> {
    let mut selection = request.filters;
    let space = require_space_id(&principal)?;
    authorize_assertion_search(&principal)?;
    if selection.query.is_some()
        || selection.include_deleted
        || !(1..=100).contains(&selection.limit)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(
                "Assertion export requires an ID-ordered live selection and a limit from 1 to 100.",
            )),
        ));
    }
    let token = selection.cursor.take();
    // Batch size can vary without changing which IDs belong in this inventory.
    let limit = std::mem::take(&mut selection.limit);
    let binding = binding(&principal, &selection).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal("Cannot bind assertion export")),
        )
    })?;
    selection.limit = limit;
    let key = request
        .include_disclosure
        .then(|| super::super::viewer_disclosure::space_key(state.storage.as_ref(), &space))
        .transpose()?;
    selection.cursor = match (token.as_deref(), &key) {
        (None, _) => None,
        (Some(token), Some(key)) => Some(super::super::viewer_disclosure::page_after(
            key, &binding, token,
        )?),
        (Some(token), None) => Some(after(token, &state.inventory_cursor_secret, &binding)?),
    };
    let Json(mut page) = search_page(
        State(state.clone()),
        Extension(principal),
        Json(SearchPageRequest {
            filters: selection,
            include_total: request.include_total,
            include_disclosure: request.include_disclosure,
        }),
    )
    .await?;
    if let Some(after) = page.cursor.take() {
        if let Some(key) = key {
            page.cursor = Some(super::super::viewer_disclosure::page_next(
                &key, binding, after,
            )?);
            return Ok(Json(page));
        }
        let claims = Continuation {
            binding,
            after,
            exp: Utc::now().timestamp() + 3600,
        };
        page.cursor = Some(
            jsonwebtoken::encode(
                &Header::new(Algorithm::HS256),
                &claims,
                &EncodingKey::from_secret(&state.inventory_cursor_secret),
            )
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal("Cannot issue assertion export cursor")),
                )
            })?,
        );
    }
    Ok(Json(page))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use elephant_policy::Clearance;

    #[test]
    fn assertion_inventory_cursor_binding_preserves_policy_precedence_and_stable_membership() {
        let selection = serde_json::from_str("{}").unwrap();
        let mut grant = Clearance {
            policy_id: "one".into(),
            max_level: 3,
            labels: ["b".to_owned(), "a".to_owned()].into_iter().collect(),
            handling_allow: ["keep".to_owned(), "read".to_owned()].into_iter().collect(),
        };
        let mut other = grant.clone();
        other.max_level = 1;
        let mut principal = AuthPrincipal {
            clearances: vec![grant.clone(), other.clone()],
            scopes: vec!["read:assertion".into(), "read:source".into()],
            ..Default::default()
        };
        let initial = binding(&principal, &selection).unwrap();
        grant.labels = ["a".to_owned(), "b".to_owned()].into_iter().collect();
        grant.handling_allow = ["read".to_owned(), "keep".to_owned()].into_iter().collect();
        principal.clearances = vec![grant, other];
        principal.scopes.reverse();
        assert_eq!(binding(&principal, &selection).unwrap(), initial);
        principal.clearances.reverse();
        assert_ne!(binding(&principal, &selection).unwrap(), initial);
    }

    #[test]
    fn assertion_inventory_rejects_expired_continuation() {
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &Continuation {
                binding: "bound".into(),
                after: "already-visible-id".into(),
                exp: Utc::now().timestamp() - 3,
            },
            &EncodingKey::from_secret(b"test secret"),
        )
        .unwrap();
        assert!(after(&token, b"test secret", "bound").is_err());
    }
}
