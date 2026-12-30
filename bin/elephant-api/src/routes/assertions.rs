//! Assertion API routes.
//!
//! Implements the following endpoints:
//! - POST /v1/assertions/search - Search assertions with filters
//! - GET /v1/assertions/{id} - Get assertion by ID
//! - POST /v1/assertions - Create manual assertion
//! - PATCH /v1/assertions/{id}/resolution - Update resolution status
//! - DELETE /v1/assertions/{id} - Soft delete assertion
//! - POST /v1/assertions/{id}/restore - Restore soft-deleted assertion

use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::public_mutation::{inherit_public_envelope, PublicMutation};
use elephant_storage::{parse_id, AssertionRepository, Repository, StorageClient, StorageResult};
use elephant_types::ids::TableName;
use elephant_types::records::assertion::{Assertion, ResolutionStatus};
use elephant_types::RecordId;

use crate::auth::Principal as AuthPrincipal;
use crate::authz::AuthzState;
use crate::routes::entities::ApiError;
use crate::routes::require_space_id;

#[path = "source_action_disposition.rs"]
mod action_disposition;

#[path = "assertion_review.rs"]
mod review;

#[path = "assertion_inventory.rs"]
mod inventory;

/// Shared state for assertion handlers.
pub struct AssertionsState {
    inventory_cursor_secret: Arc<[u8]>,
    /// Current source authority; absent only in repository unit fixtures.
    pub storage: Option<StorageClient>,
    /// Canonical client, absent only in isolated repository mocks.
    pub mutation_storage: Option<StorageClient>,

    /// Assertion repository.
    pub assertion_repo: Arc<dyn AssertionRepo>,
    /// Authorization service.
    pub authz: AuthzState,
    /// Declared legacy baseline join for new owner closures; `None` refuses.
    pub legacy_policy_join: Option<elephant_storage::action_disposition::LegacyPolicyJoin>,
}

/// Assertion repository interface used by the API layer.
#[async_trait::async_trait]
pub trait AssertionRepo: Send + Sync {
    async fn create(&self, record: Assertion) -> StorageResult<Assertion>;
    async fn get(&self, space_id: &str, id: &RecordId) -> StorageResult<Option<Assertion>>;
    async fn update(
        &self,
        space_id: &str,
        id: &RecordId,
        record: Assertion,
    ) -> StorageResult<Assertion>;
    async fn list(
        &self,
        space_id: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> StorageResult<Vec<Assertion>>;
    async fn find_by_resolved_entity(
        &self,
        space_id: &str,
        entity_id: &RecordId,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>>;
    async fn find_by_resolved_entity_pair(
        &self,
        space_id: &str,
        subject_entity: Option<&RecordId>,
        object_entity: Option<&RecordId>,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>>;
    async fn delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()>;
    async fn get_with_deleted(
        &self,
        space_id: &str,
        id: &RecordId,
    ) -> StorageResult<Option<Assertion>>;
    async fn restore(&self, space_id: &str, id: &RecordId) -> StorageResult<Assertion>;
    /// Restores only if the row still matches the authorized snapshot.
    async fn restore_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<Assertion>;
    /// Soft-deletes only if the row still matches the authorized snapshot.
    async fn delete_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<()>;
    /// Sets only the resolution fields, if the row still matches the
    /// authorized snapshot.
    async fn resolve_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
        status: ResolutionStatus,
        rationale: Option<String>,
    ) -> StorageResult<Assertion>;
}

#[async_trait::async_trait]
impl AssertionRepo for AssertionRepository {
    async fn restore_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<Assertion> {
        Self::restore_guarded(self, space_id, id, authorized).await
    }

    async fn delete_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<()> {
        Self::delete_guarded(self, space_id, id, authorized).await
    }

    async fn resolve_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
        status: ResolutionStatus,
        rationale: Option<String>,
    ) -> StorageResult<Assertion> {
        Self::resolve_guarded(self, space_id, id, authorized, status, rationale).await
    }

    async fn create(&self, record: Assertion) -> StorageResult<Assertion> {
        Repository::create(self, record).await
    }

    async fn get(&self, space_id: &str, id: &RecordId) -> StorageResult<Option<Assertion>> {
        Repository::get(self, space_id, id).await
    }

    async fn update(
        &self,
        space_id: &str,
        id: &RecordId,
        record: Assertion,
    ) -> StorageResult<Assertion> {
        Repository::update(self, space_id, id, record).await
    }

    async fn list(
        &self,
        space_id: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> StorageResult<Vec<Assertion>> {
        Repository::list(self, space_id, limit, cursor).await
    }

    async fn find_by_resolved_entity(
        &self,
        space_id: &str,
        entity_id: &RecordId,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>> {
        Self::find_by_resolved_entity(self, space_id, entity_id, limit).await
    }

    async fn find_by_resolved_entity_pair(
        &self,
        space_id: &str,
        subject_entity: Option<&RecordId>,
        object_entity: Option<&RecordId>,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>> {
        Self::find_by_resolved_entity_pair(self, space_id, subject_entity, object_entity, limit)
            .await
    }

    async fn delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()> {
        Repository::delete(self, space_id, id).await
    }

    async fn get_with_deleted(
        &self,
        space_id: &str,
        id: &RecordId,
    ) -> StorageResult<Option<Assertion>> {
        Self::get_with_deleted(self, space_id, id).await
    }

    async fn restore(&self, space_id: &str, id: &RecordId) -> StorageResult<Assertion> {
        Self::restore(self, space_id, id).await
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl AssertionRepo for elephant_storage::MockAssertionRepository {
    async fn restore_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<Assertion> {
        let current = Self::get_with_deleted(self, space_id, id).await?;
        if !current.is_some_and(|current| {
            elephant_storage::assertion_envelope_unchanged(&current, authorized)
        }) {
            return Err(elephant_storage::StorageError::Conflict(format!(
                "Assertion changed since it was authorized: {id}"
            )));
        }
        Self::restore(self, space_id, id).await
    }

    async fn delete_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
    ) -> StorageResult<()> {
        let current = Self::get_with_deleted(self, space_id, id).await?;
        if authorized.base.deleted_at.is_some()
            || !current.is_some_and(|current| {
                elephant_storage::assertion_envelope_unchanged(&current, authorized)
            })
        {
            return Err(elephant_storage::StorageError::Conflict(format!(
                "Assertion changed since it was authorized: {id}"
            )));
        }
        Repository::delete(self, space_id, id).await
    }

    async fn resolve_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Assertion,
        status: ResolutionStatus,
        rationale: Option<String>,
    ) -> StorageResult<Assertion> {
        let current = Self::get_with_deleted(self, space_id, id).await?;
        let Some(mut current) = current.filter(|current| {
            authorized.base.deleted_at.is_none()
                && elephant_storage::assertion_envelope_unchanged(current, authorized)
        }) else {
            return Err(elephant_storage::StorageError::Conflict(format!(
                "Assertion changed since it was authorized: {id}"
            )));
        };
        current.resolution_status = status;
        if let Some(rationale) = rationale {
            current.retry_state.abstention_reason = Some(rationale);
        }
        Repository::update(self, space_id, id, current).await
    }

    async fn delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()> {
        Repository::delete(self, space_id, id).await
    }

    async fn get_with_deleted(
        &self,
        space_id: &str,
        id: &RecordId,
    ) -> StorageResult<Option<Assertion>> {
        Self::get_with_deleted(self, space_id, id).await
    }

    async fn restore(&self, space_id: &str, id: &RecordId) -> StorageResult<Assertion> {
        Self::restore(self, space_id, id).await
    }

    async fn create(&self, record: Assertion) -> StorageResult<Assertion> {
        Repository::create(self, record).await
    }

    async fn get(&self, space_id: &str, id: &RecordId) -> StorageResult<Option<Assertion>> {
        Repository::get(self, space_id, id).await
    }

    async fn update(
        &self,
        space_id: &str,
        id: &RecordId,
        record: Assertion,
    ) -> StorageResult<Assertion> {
        Repository::update(self, space_id, id, record).await
    }

    async fn list(
        &self,
        space_id: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> StorageResult<Vec<Assertion>> {
        Repository::list(self, space_id, limit, cursor).await
    }

    async fn find_by_resolved_entity(
        &self,
        space_id: &str,
        entity_id: &RecordId,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>> {
        let mut items: Vec<_> = Repository::list(self, space_id, 10_000, None)
            .await?
            .into_iter()
            .filter(|item| {
                item.subject_entity
                    .as_ref()
                    .is_some_and(|link| link.id() == entity_id)
                    || item
                        .object_entity
                        .as_ref()
                        .is_some_and(|link| link.id() == entity_id)
            })
            .collect();
        if items.len() > limit {
            items.truncate(limit);
        }
        Ok(items)
    }

    async fn find_by_resolved_entity_pair(
        &self,
        space_id: &str,
        subject_entity: Option<&RecordId>,
        object_entity: Option<&RecordId>,
        limit: usize,
    ) -> StorageResult<Vec<Assertion>> {
        let mut items: Vec<_> = Repository::list(self, space_id, 10_000, None)
            .await?
            .into_iter()
            .filter(|item| {
                if let Some(entity_id) = subject_entity {
                    if item
                        .subject_entity
                        .as_ref()
                        .is_none_or(|link| link.id() != entity_id)
                    {
                        return false;
                    }
                }
                if let Some(entity_id) = object_entity {
                    if item
                        .object_entity
                        .as_ref()
                        .is_none_or(|link| link.id() != entity_id)
                    {
                        return false;
                    }
                }
                true
            })
            .collect();
        if items.len() > limit {
            items.truncate(limit);
        }
        Ok(items)
    }
}

impl AssertionsState {
    /// Creates new assertions state from a storage client.
    #[must_use]
    pub fn new(client: StorageClient, authz: AuthzState) -> Self {
        Self::with_inventory_cursor_secret(
            client,
            authz,
            super::public_sources::PublicSourcesState::new_cursor_secret(),
        )
    }

    pub(crate) fn with_inventory_cursor_secret(
        client: StorageClient,
        authz: AuthzState,
        inventory_cursor_secret: Arc<[u8]>,
    ) -> Self {
        Self {
            inventory_cursor_secret,
            storage: Some(client.clone()),
            assertion_repo: Arc::new(AssertionRepository::new(client.clone())),
            mutation_storage: Some(client),

            authz,
            legacy_policy_join: None,
        }
    }

    /// Owner closures may read the declared legacy baseline inside its domain.
    #[must_use]
    pub fn with_legacy_policy_join(
        mut self,
        legacy_policy_join: Option<elephant_storage::action_disposition::LegacyPolicyJoin>,
    ) -> Self {
        self.legacy_policy_join = legacy_policy_join;
        self
    }

    /// Creates assertions state from a pre-built repository (used by fast tests).
    #[must_use]
    #[cfg(test)]
    pub fn new_with_repo(assertion_repo: Arc<dyn AssertionRepo>, authz: AuthzState) -> Self {
        Self {
            inventory_cursor_secret: super::public_sources::PublicSourcesState::new_cursor_secret(),
            storage: None,
            assertion_repo,
            authz,
            mutation_storage: None,
            legacy_policy_join: None,
        }
    }
}

/// Assertion search request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssertionSearchRequest {
    /// Include historically supported assertions reviewed as likely lapsed.
    #[serde(default)]
    pub include_lapsed: bool,
    /// Free-text query across subject, predicate, object text, and object literal.
    #[serde(default)]
    pub query: Option<String>,
    /// Filter by resolution status.
    #[serde(default)]
    pub status: Option<ResolutionStatus>,
    /// Filter by source ID.
    #[serde(default)]
    pub source_id: Option<String>,
    /// Filter by predicate.
    #[serde(default)]
    pub predicate: Option<String>,
    /// Filter by resolved subject entity ID.
    #[serde(default)]
    pub subject_entity: Option<String>,
    /// Filter by resolved object entity ID.
    #[serde(default)]
    pub object_entity: Option<String>,
    /// Filter by resolved entity ID appearing as either subject or object.
    #[serde(default)]
    pub entity_id: Option<String>,
    /// Include soft-deleted assertions.
    #[serde(default)]
    pub include_deleted: bool,
    /// Maximum results.
    #[serde(default = "default_limit")]
    pub limit: usize,
    /// Pagination cursor.
    #[serde(default)]
    pub cursor: Option<String>,
}

const fn default_limit() -> usize {
    50
}

#[allow(clippy::result_large_err)]
fn parse_optional_filter_id(
    raw: Option<&str>,
    table: TableName,
    error_code: &str,
) -> Result<Option<RecordId>, (StatusCode, Json<ApiError>)> {
    raw.map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            parse_id(value, table).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError {
                        code: error_code.to_string(),
                        message: e.to_string(),
                        details: None,
                    }),
                )
            })
        })
        .transpose()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct InventorySelection {
    pub(super) include_lapsed: bool,
    status: Option<ResolutionStatus>,
    predicate: Option<String>,
    source: Option<RecordId>,
    subject: Option<RecordId>,
    object: Option<RecordId>,
    entity: Option<RecordId>,
}

impl InventorySelection {
    pub(super) fn matches(&self, a: &Assertion) -> bool {
        if let Some(ref status) = self.status {
            if &a.resolution_status != status {
                return false;
            }
        }
        if let Some(ref predicate) = self.predicate {
            if &a.predicate_raw != predicate {
                return false;
            }
        }
        if let Some(ref source_id) = self.source {
            if !a
                .base
                .provenance
                .sources
                .iter()
                .any(|source| source == source_id)
            {
                return false;
            }
        }
        if let Some(ref subject_entity) = self.subject {
            if a.subject_entity
                .as_ref()
                .is_none_or(|link| link.id() != subject_entity)
            {
                return false;
            }
        }
        if let Some(ref object_entity) = self.object {
            if a.object_entity
                .as_ref()
                .is_none_or(|link| link.id() != object_entity)
            {
                return false;
            }
        }
        if let Some(ref entity_id) = self.entity {
            let is_subject = a
                .subject_entity
                .as_ref()
                .is_some_and(|link| link.id() == entity_id);
            let is_object = a
                .object_entity
                .as_ref()
                .is_some_and(|link| link.id() == entity_id);
            if !is_subject && !is_object {
                return false;
            }
        }
        true
    }
}

#[allow(clippy::result_large_err)]
fn inventory_selection(
    req: &AssertionSearchRequest,
) -> Result<InventorySelection, (StatusCode, Json<ApiError>)> {
    let source_filter = parse_optional_filter_id(
        req.source_id.as_deref(),
        TableName::Source,
        "INVALID_SOURCE_ID",
    )?;
    let subject_entity_filter = parse_optional_filter_id(
        req.subject_entity.as_deref(),
        TableName::Entity,
        "INVALID_SUBJECT_ENTITY_ID",
    )?;
    let object_entity_filter = parse_optional_filter_id(
        req.object_entity.as_deref(),
        TableName::Entity,
        "INVALID_OBJECT_ENTITY_ID",
    )?;
    let entity_filter = parse_optional_filter_id(
        req.entity_id.as_deref(),
        TableName::Entity,
        "INVALID_ENTITY_ID",
    )?;

    Ok(InventorySelection {
        include_lapsed: req.include_lapsed,
        status: req.status,
        predicate: req.predicate.clone(),
        source: source_filter,
        subject: subject_entity_filter,
        object: object_entity_filter,
        entity: entity_filter,
    })
}

/// Assertion search response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssertionSearchResponse {
    /// Search results.
    pub results: Vec<Assertion>,
    /// Next page cursor.
    pub cursor: Option<String>,
    /// Whether more results exist.
    pub has_more: bool,
    /// Total count.
    pub total: usize,
}

/// Resolution update request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolutionUpdateRequest {
    /// New resolution status.
    pub status: ResolutionStatus,
    /// Optional rationale for the status change.
    #[serde(default)]
    pub rationale: Option<String>,
    /// The fingerprint read from `GET /v1/assertions/{id}/resolution`; a
    /// mismatch is 409.
    #[serde(default)]
    pub expected_fingerprint: Option<String>,
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

/// Read-scope preflight for assertion search.
///
/// Scope only: per-record clearance and subject checks still run on every
/// result. Evaluating a synthetic record here would refuse subject-attenuated
/// callers outright, since the engine requires non-empty allowed subjects.
#[allow(clippy::result_large_err)]
fn authorize_assertion_search(
    principal: &AuthPrincipal,
) -> Result<(), (StatusCode, Json<ApiError>)> {
    let allowed = principal.bypass_abac
        || principal
            .scopes
            .iter()
            .any(|scope| scope == "*" || scope == "read:assertion");
    if allowed {
        return Ok(());
    }
    Err((
        StatusCode::FORBIDDEN,
        Json(ApiError {
            code: "ACCESS_DENIED".to_string(),
            message: "Access denied: missing required scope `read:assertion`".to_string(),
            details: None,
        }),
    ))
}

/// POST /v1/assertions/search - Search assertions.
async fn search_assertions(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(page): Json<super::SearchPageRequest<AssertionSearchRequest>>,
) -> ApiResult<super::SearchPage<Assertion>> {
    if page.include_disclosure {
        inventory::directory(state, principal, page).await
    } else {
        search_page(State(state), axum::Extension(principal), Json(page)).await
    }
}

#[allow(clippy::too_many_lines)]
async fn search_page(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(page): Json<super::SearchPageRequest<AssertionSearchRequest>>,
) -> ApiResult<super::SearchPage<Assertion>> {
    let req = page.filters;
    let space_id = require_space_id(&principal)?;
    // Deny before any lookup: without read:assertion the caller must not learn
    // even whether matching rows exist.
    authorize_assertion_search(&principal)?;

    if page.include_disclosure
        && (req.query.is_some()
            || req.include_deleted
            || !(1..=elephant_storage::viewer_rows::MAX_ROWS).contains(&req.limit))
    {
        return Err(super::viewer_disclosure::invalid_selection().into());
    }
    let query = req
        .query
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty());
    let query_lower = query.map(|q| q.replace('_', " ").to_ascii_lowercase());
    let query_terms = query_lower
        .as_deref()
        .map(assertion_search_terms)
        .unwrap_or_default();
    let selection = inventory_selection(&req)?;

    // Entity-filtered searches go through the same authorized scanner as every
    // other search. The former linked-entity fast path counted rows before
    // ABAC and read only one candidate batch, so it disclosed hidden matches
    // and could under-report has_more.

    let mut ranked_cursor = 0usize;
    let mut cursor = None;
    if query.is_some() {
        if let Some(value) = req.cursor.as_ref() {
            ranked_cursor = value.parse::<usize>().map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError {
                        code: "INVALID_CURSOR".to_string(),
                        message: format!("invalid ranked search cursor: {e}"),
                        details: None,
                    }),
                )
            })?;
        }
    } else {
        cursor = match req.cursor.as_ref() {
            Some(value) => Some(parse_id(value, TableName::Assertion).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError {
                        code: "INVALID_CURSOR".to_string(),
                        message: e.to_string(),
                        details: None,
                    }),
                )
            })?),
            None => None,
        };
    }

    // A dense directory page needs only the requested rows and one visible
    // lookahead. Grow subsequent reads if selective filters or permissions
    // require scanning farther, including when most candidates are hidden.
    let directory = query.is_none() && !page.include_total;
    let mut batch_size = if directory {
        req.limit.saturating_add(1).clamp(1, 101)
    } else if query.is_some() {
        2_000
    } else {
        req.limit.saturating_add(1).max(2_000)
    };
    let mut visible = Vec::new();
    let mut scored = Vec::new();
    let mut total = 0usize;
    // The principal is projected once for this request, not per record.
    let prepared = state.authz.prepare(&principal);
    let started = std::time::Instant::now();
    let mut discovery = std::time::Duration::ZERO;
    let rank_first = query_lower.as_deref().filter(|_| !page.include_total);
    if let (Some(_), Some(storage)) = (rank_first, &state.storage) {
        // A row from the first scan batch may change before we project it.
        elephant_storage::read_eligibility::ReadEligibility::new(storage.clone())
            .observe_snapshot_epoch(&space_id)
            .await
            .map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::internal("Current source support unavailable")),
                )
            })?;
    }

    loop {
        let scanning = std::time::Instant::now();
        let assertions = state
            .assertion_repo
            .list(&space_id, batch_size, cursor.as_ref())
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal(e.to_string())),
                )
            })?;

        if assertions.is_empty() {
            break;
        }

        let batch_len = assertions.len();
        cursor = assertions.last().map(|assertion| assertion.base.id.clone());

        let selected = assertions.into_iter().filter(|a| selection.matches(a));
        // Projection can withhold a hit but cannot change its score or tie
        // breakers. A later storage page may contain the highest ranked hit.
        let score = |row: &Assertion, text: &str| {
            assertion_search_score(&assertion_search_text(row), text, &query_terms)
        };
        if let Some(text) = rank_first {
            scored.extend(selected.filter_map(|row| {
                let points = score(&row, text);
                (points > 0).then_some((points, row))
            }));
            discovery += scanning.elapsed();
            if batch_len < batch_size {
                break;
            }
            continue;
        }

        let filtered_batch = selected
            .filter(|row| {
                query_lower
                    .as_deref()
                    .is_none_or(|text| score(row, text) > 0)
            })
            .collect();

        discovery += scanning.elapsed();
        let lookahead = if query.is_none() && !page.include_total {
            req.limit.saturating_add(1).saturating_sub(visible.len())
        } else {
            usize::MAX
        };
        let filtered_batch = super::current_read::filter_prepared_view(
            state.storage.as_ref(),
            &state.authz,
            &prepared,
            filtered_batch,
            "read:assertion",
            lookahead,
            req.include_lapsed,
        )
        .await?;

        if let Some(query_lower) = query_lower.as_deref() {
            for assertion in filtered_batch {
                let points = score(&assertion, query_lower);
                if points > 0 {
                    scored.push((points, assertion));
                }
            }
        } else {
            total = total.saturating_add(filtered_batch.len());
            for assertion in filtered_batch {
                if visible.len() < req.limit.saturating_add(1) {
                    visible.push(assertion);
                }
            }
        }

        if batch_len < batch_size || (!page.include_total && visible.len() > req.limit) {
            break;
        }
        if directory {
            batch_size = (batch_size * 2).min(2_000);
        }
    }

    if query.is_some() {
        scored.sort_by(|(left_score, left), (right_score, right)| {
            right_score
                .cmp(left_score)
                .then_with(|| right.base.created_at.cmp(&left.base.created_at))
                .then_with(|| left.base.id.to_string().cmp(&right.base.id.to_string()))
        });
        let ranked = scored.into_iter().map(|(_, assertion)| assertion);
        let page_size = req.limit.saturating_add(1);
        if page.include_total {
            total = ranked.len();
            visible = ranked.skip(ranked_cursor).take(page_size).collect();
        } else {
            // The cursor counts visible rows. Only an authorized, current
            // extra result can establish has_more, even after hidden hits.
            let checked = super::current_read::filter_prepared_view(
                state.storage.as_ref(),
                &state.authz,
                &prepared,
                ranked.collect(),
                "read:assertion",
                ranked_cursor.saturating_add(page_size),
                req.include_lapsed,
            )
            .await?;
            visible = checked.into_iter().skip(ranked_cursor).collect();
        }
    }

    let has_more = visible.len() > req.limit;
    if has_more {
        visible.truncate(req.limit);
    }

    let next_cursor = if has_more && query.is_some() {
        Some(ranked_cursor.saturating_add(req.limit).to_string())
    } else if has_more {
        visible.last().map(|a| a.base.id.to_string())
    } else {
        None
    };

    let disclosure = if page.include_disclosure {
        Some(super::viewer_disclosure::issue(
            &super::viewer_disclosure::space_key(state.storage.as_ref(), &space_id)?,
            &principal,
            super::viewer_disclosure::Selection::Assertions(selection),
            &visible,
        )?)
    } else {
        None
    };
    tracing::info!(target: "recall_assertion_search", surface = "rest",
        discovery_us = discovery.as_micros(), elapsed_us = started.elapsed().as_micros(),
        "assertion search");
    Ok(Json(super::SearchPage {
        disclosure,
        results: visible,
        cursor: next_cursor,
        has_more,
        total: page.include_total.then_some(total),
    }))
}

fn assertion_search_terms(query: &str) -> Vec<String> {
    query
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| term.len() > 1)
        .map(str::to_string)
        .collect()
}

fn assertion_search_text(assertion: &Assertion) -> String {
    let mut parts = vec![
        assertion.subject_text.as_str(),
        assertion.predicate_raw.as_str(),
    ];
    if let Some(object_text) = assertion.object_text.as_deref() {
        parts.push(object_text);
    }
    let object_literal = assertion
        .object_literal
        .as_ref()
        .map(serde_json::Value::to_string);
    if let Some(object_literal) = object_literal.as_deref() {
        parts.push(object_literal);
    }
    parts.join(" ").replace('_', " ").to_ascii_lowercase()
}

fn assertion_search_score(text: &str, query: &str, terms: &[String]) -> usize {
    if query.is_empty() {
        return 0;
    }
    let phrase_score = if text.contains(query) {
        terms.len().saturating_add(1).max(1) * 10
    } else {
        0
    };
    let matched_terms = terms
        .iter()
        .filter(|term| text.contains(term.as_str()))
        .count();
    phrase_score.saturating_add(matched_terms)
}

/// GET /v1/assertions/{id} - Get assertion by ID.
async fn get_assertion(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<Assertion> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Assertion).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;

    match state.assertion_repo.get(&space_id, &rid).await {
        Ok(Some(assertion)) => {
            state
                .authz
                .authorize_record_read(&principal, &assertion, "read:assertion")
                .map_err(|e| {
                    (
                        StatusCode::FORBIDDEN,
                        Json(ApiError {
                            code: e.code,
                            message: e.message,
                            details: None,
                        }),
                    )
                })?;
            Ok(Json(
                super::current_read::require(
                    state.storage.as_ref(),
                    &state.authz,
                    &principal,
                    assertion,
                    "read:assertion",
                )
                .await?,
            ))
        }
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Assertion", &id)),
        )),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

async fn begin_assertion_mutation(
    state: &AssertionsState,
    space: &str,
) -> StorageResult<Option<PublicMutation>> {
    match &state.mutation_storage {
        Some(storage) => PublicMutation::begin(storage.clone(), space)
            .await
            .map(Some),
        None => Ok(None),
    }
}

#[expect(
    clippy::items_after_statements,
    clippy::significant_drop_tightening,
    clippy::too_many_lines,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn authorize_assertion_inputs(
    state: &AssertionsState,
    principal: &AuthPrincipal,
    mutation: &mut PublicMutation,
    assertion: &mut Assertion,
) -> Result<(), (StatusCode, Json<ApiError>)> {
    let Some(storage) = &state.mutation_storage else {
        return Ok(());
    };
    let entity_repo = elephant_storage::EntityRepository::new(storage.clone());
    for id in assertion
        .subject_entity
        .iter()
        .chain(assertion.object_entity.iter())
        .map(elephant_types::Link::id)
    {
        let entity = entity_repo
            .get(&assertion.base.space_id, id)
            .await
            .map_err(|error| assertion_storage_error(&error))?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    Json(ApiError::not_found("Assertion entity", &id.to_string())),
                )
            })?;
        state
            .authz
            .authorize_record_read(principal, &entity, "read:entity")
            .map_err(assertion_forbidden)?;
        inherit_public_envelope(&mut assertion.base, &entity.base).map_err(|error| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError::validation(error.to_string())),
            )
        })?;
        mutation.depend_on(CanonicalRecord::Entity(Box::new(entity)));
    }
    let revision = elephant_storage::DocRevisionRepository::new(storage.clone())
        .get(&assertion.base.space_id, assertion.evidence.revision.id())
        .await
        .map_err(|error| assertion_storage_error(&error))?
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiError::validation(
                    "Assertion requires an actual immutable evidence revision",
                )),
            )
        })?;
    let doc = elephant_storage::DocRepository::new(storage.clone())
        .get(&assertion.base.space_id, revision.doc.id())
        .await
        .map_err(|error| assertion_storage_error(&error))?
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiError::validation(
                    "Assertion evidence document must be live",
                )),
            )
        })?;
    state
        .authz
        .authorize_record_read(principal, &revision, "read:doc:raw")
        .map_err(assertion_forbidden)?;
    state
        .authz
        .authorize_record_read(principal, &doc, "read:doc:raw")
        .map_err(assertion_forbidden)?;
    if let Some(node_id) = assertion.evidence.node.as_ref() {
        let node = elephant_storage::DocNodeRepository::new(storage.clone())
            .get(&assertion.base.space_id, node_id.id())
            .await
            .map_err(|error| assertion_storage_error(&error))?
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError::validation("Assertion evidence node is absent")),
                )
            })?;
        if node.revision.id() != &revision.base.id
            || assertion.evidence.start < node.span.start
            || assertion.evidence.end > node.span.end
        {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ApiError::validation(
                    "Assertion span does not belong to its evidence node",
                )),
            ));
        }
        state
            .authz
            .authorize_record_read(principal, &node, "read:doc:raw")
            .map_err(assertion_forbidden)?;
        inherit_public_envelope(&mut assertion.base, &node.base).map_err(|error| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError::validation(error.to_string())),
            )
        })?;
        mutation.depend_on(CanonicalRecord::DocNode(Box::new(node)));
    }
    let span = &assertion.evidence;
    let quote = revision
        .text
        .get(span.start as usize..span.end as usize)
        .filter(|quote| !quote.is_empty())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(ApiError::validation(
                    "Assertion evidence span is not a nonempty UTF-8 range",
                )),
            )
        })?;
    use sha2::Digest;
    if assertion
        .temporal_scope
        .as_ref()
        .is_some_and(|scope| !scope.grounded_in(quote))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(
                "Temporal scope must be supported by the quoted span",
            )),
        ));
    }
    let hash = format!("sha256:{:x}", sha2::Sha256::digest(quote.as_bytes()));
    if span.quote_hash != hash {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(
                "Assertion quote hash does not match immutable evidence",
            )),
        ));
    }
    inherit_public_envelope(&mut assertion.base, &revision.base).map_err(|error| {
        (
            StatusCode::FORBIDDEN,
            Json(ApiError::validation(error.to_string())),
        )
    })?;
    inherit_public_envelope(&mut assertion.base, &doc.base).map_err(|error| {
        (
            StatusCode::FORBIDDEN,
            Json(ApiError::validation(error.to_string())),
        )
    })?;
    if let Some(source) = &doc.source {
        if !assertion.base.provenance.sources.contains(source.id()) {
            assertion.base.provenance.sources.push(source.id().clone());
        }
    }
    mutation.depend_on(CanonicalRecord::Doc(Box::new(doc)));
    mutation.depend_on(CanonicalRecord::DocRevision(Box::new(revision)));
    Ok(())
}

/// POST /v1/assertions - Create manual assertion.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn create_assertion(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(assertion): Json<Assertion>,
) -> Result<(StatusCode, Json<Assertion>), (StatusCode, Json<ApiError>)> {
    // Override space_id with principal's space to prevent cross-space writes
    let mut assertion = assertion;
    assertion.base.space_id = require_space_id(&principal)?;

    let mut mutation = begin_assertion_mutation(&state, &assertion.base.space_id)
        .await
        .map_err(|error| assertion_storage_error(&error))?;
    if let Some(mutation) = &mut mutation {
        authorize_assertion_inputs(&state, &principal, mutation, &mut assertion).await?;
    }
    state
        .authz
        .authorize_record_write(&principal, &assertion, "write:assertion")
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: e.code,
                    message: e.message,
                    details: None,
                }),
            )
        })?;

    state
        .authz
        .authorize_record_read(&principal, &assertion, "read:assertion")
        .map_err(assertion_forbidden)?;
    let result = match mutation {
        Some(mutation) => mutation.create(assertion, &principal.subject).await,
        None => state.assertion_repo.create(assertion).await,
    };
    match result {
        Ok(created) => Ok((StatusCode::CREATED, Json(created))),
        Err(e) => Err(ApiError::storage(&e)),
    }
}

/// PATCH /v1/assertions/{id}/resolution - Update resolution status.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn update_resolution(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Json(req): Json<ResolutionUpdateRequest>,
) -> ApiResult<Assertion> {
    let space_id = require_space_id(&principal)?;
    let mutation = begin_assertion_mutation(&state, &space_id)
        .await
        .map_err(|error| assertion_storage_error(&error))?;
    let rid = parse_id(&id, TableName::Assertion).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;

    let assertion = match state.assertion_repo.get(&space_id, &rid).await {
        Ok(Some(a)) => a,
        Ok(None) => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ApiError::not_found("Assertion", &id)),
            ))
        }
        Err(e) => return Err(ApiError::storage(&e)),
    };

    state
        .authz
        .authorize_record_write(&principal, &assertion, "write:assertion")
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: e.code,
                    message: e.message,
                    details: None,
                }),
            )
        })?;
    // The response carries the updated record, so read is required too.
    state
        .authz
        .authorize_record_read(&principal, &assertion, "read:assertion")
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: e.code,
                    message: e.message,
                    details: None,
                }),
            )
        })?;

    // A row the current read would not show is not found here either.
    super::current_read::require(
        state.storage.as_ref(),
        &state.authz,
        &principal,
        assertion.clone(),
        "read:assertion",
    )
    .await?;

    // Only the resolution fields are written, and only while the row still
    // has the envelope authorized above: a stale snapshot never overwrites a
    // newer classification, subject set or entity link.
    if let Some(mutation) = mutation {
        return Box::pin(
            elephant_storage::record_status::change_assertion_resolution(
                mutation,
                &assertion,
                req.status,
                req.expected_fingerprint.as_deref(),
                req.rationale,
                &principal.subject,
            ),
        )
        .await
        .map(|(_, written)| Json(written))
        .map_err(resolution_error);
    }
    if req.expected_fingerprint.as_deref().is_some_and(|expected| {
        elephant_storage::record_status::assertion_status(&assertion)
            .is_ok_and(|current| current.fingerprint != expected)
    }) {
        return Err(resolution_error(
            elephant_storage::record_status::StatusChangeError::Stale,
        ));
    }
    state
        .assertion_repo
        .resolve_guarded(&space_id, &rid, &assertion, req.status, req.rationale)
        .await
        .map(Json)
        .map_err(|error| assertion_storage_error(&error))
}

/// A refused resolution change. Stale reads and unresolved imported lineage
/// get their own 409 codes; other storage failures keep the route's mapping.
#[allow(
    clippy::needless_pass_by_value,
    reason = "A map_err adapter takes the error by value."
)]
fn resolution_error(
    error: elephant_storage::record_status::StatusChangeError,
) -> (StatusCode, Json<ApiError>) {
    use elephant_storage::record_status::StatusChangeError;
    let (status, code) = match &error {
        StatusChangeError::Invalid(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
        StatusChangeError::Stale => (StatusCode::CONFLICT, "CONFLICT"),
        StatusChangeError::HistoricalLineageUnresolved => {
            (StatusCode::CONFLICT, "HISTORICAL_LINEAGE_UNRESOLVED")
        }
        StatusChangeError::Storage(error) => return assertion_storage_error(error),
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

/// GET /v1/assertions/{id}/resolution - Resolution status and fingerprint,
/// for writers.
async fn get_resolution(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<elephant_storage::record_status::RecordStatus> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Assertion).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    let assertion = state
        .assertion_repo
        .get(&space_id, &rid)
        .await
        .map_err(|error| ApiError::storage(&error))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ApiError::not_found("Assertion", &id)),
            )
        })?;
    state
        .authz
        .authorize_record_write(&principal, &assertion, "write:assertion")
        .map_err(assertion_forbidden)?;
    state
        .authz
        .authorize_record_read(&principal, &assertion, "read:assertion")
        .map_err(assertion_forbidden)?;
    let assertion = super::current_read::require(
        state.storage.as_ref(),
        &state.authz,
        &principal,
        assertion.clone(),
        "read:assertion",
    )
    .await
    .map(|_| assertion)?;
    elephant_storage::record_status::assertion_status(&assertion)
        .map(Json)
        .map_err(resolution_error)
}

/// Storage failure as an API error: a guard conflict is 409 and carries no
/// record content.
fn assertion_storage_error(error: &elephant_storage::StorageError) -> (StatusCode, Json<ApiError>) {
    if matches!(error, elephant_storage::StorageError::ErasureInProgress) {
        return ApiError::storage(error);
    }
    if let elephant_storage::StorageError::Conflict(code) = error {
        crate::public_error::log_conflict(code);
        return (
            StatusCode::CONFLICT,
            Json(ApiError {
                code: "CONFLICT".to_string(),
                message: "Assertion changed since it was authorized; retry".to_string(),
                details: None,
            }),
        );
    }
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ApiError::internal(error.to_string())),
    )
}

fn assertion_forbidden(error: crate::authz::AuthzError) -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::FORBIDDEN,
        Json(ApiError {
            code: error.code,
            message: error.message,
            details: None,
        }),
    )
}

/// DELETE /v1/assertions/{id} - Soft delete assertion.
///
/// Sets `deleted_at`; search and reads skip the assertion from then on.
/// Undo with `POST /v1/assertions/{id}/restore`.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn delete_assertion(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<ApiError>)> {
    let space_id = require_space_id(&principal)?;
    let mutation = begin_assertion_mutation(&state, &space_id)
        .await
        .map_err(|error| assertion_storage_error(&error))?;
    let rid = parse_id(&id, TableName::Assertion).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    match state.assertion_repo.get(&space_id, &rid).await {
        Ok(Some(existing)) => {
            state
                .authz
                .authorize_record_write(&principal, &existing, "write:assertion")
                .map_err(assertion_forbidden)?;
            // Guarded: the delete applies only if the row still has the
            // envelope authorized above.
            let result = match mutation {
                Some(mutation) => mutation
                    .delete(&existing, &principal.subject)
                    .await
                    .map(|_| ()),
                None => {
                    state
                        .assertion_repo
                        .delete_guarded(&space_id, &rid, &existing)
                        .await
                }
            };
            result
                .map(|()| StatusCode::NO_CONTENT)
                .map_err(|e| assertion_storage_error(&e))
        }
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Assertion", &id)),
        )),
        Err(e) => Err(ApiError::storage(&e)),
    }
}

/// POST /v1/assertions/{id}/restore - Restore soft-deleted assertion.
///
/// Returns the restored record, so the caller must hold read as well as
/// write authorization for it; both are checked before anything changes.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn restore_assertion(
    State(state): State<Arc<AssertionsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<Assertion> {
    let space_id = require_space_id(&principal)?;
    let mutation = begin_assertion_mutation(&state, &space_id)
        .await
        .map_err(|error| assertion_storage_error(&error))?;
    let rid = parse_id(&id, TableName::Assertion).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    match state.assertion_repo.get_with_deleted(&space_id, &rid).await {
        Ok(Some(existing)) => {
            state
                .authz
                .authorize_record_write(&principal, &existing, "write:assertion")
                .map_err(assertion_forbidden)?;
            state
                .authz
                .authorize_record_read(&principal, &existing, "read:assertion")
                .map_err(assertion_forbidden)?;
            // Guarded: restores, and returns, only the row authorized above.
            let result = match mutation {
                Some(mutation) => mutation.restore(&existing, &principal.subject).await,
                None => {
                    state
                        .assertion_repo
                        .restore_guarded(&space_id, &rid, &existing)
                        .await
                }
            };
            result.map(Json).map_err(|e| assertion_storage_error(&e))
        }
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Assertion", &id)),
        )),
        Err(e) => Err(ApiError::storage(&e)),
    }
}

/// Returns assertion routes.
pub fn assertion_routes() -> Router<Arc<AssertionsState>> {
    Router::new()
        .route(
            "/v1/assertions/{id}/disposition/proposals/{artifact_id}",
            get(action_disposition::proposal),
        )
        .route(
            "/v1/assertions/{id}/disposition",
            post(action_disposition::close).get(action_disposition::get),
        )
        .route(
            "/v1/assertions/{id}/currentness",
            get(review::details).post(review::submit),
        )
        .route("/v1/assertions/{id}/review-input", get(review::input))
        .route("/v1/assertions/search", post(search_assertions))
        .route("/v1/assertions/export", get(inventory::export))
        .route("/v1/assertions", post(create_assertion))
        .route(
            "/v1/assertions/{id}",
            get(get_assertion).delete(delete_assertion),
        )
        .route("/v1/assertions/{id}/restore", post(restore_assertion))
        .route(
            "/v1/assertions/{id}/resolution",
            get(get_resolution).patch(update_resolution),
        )
}

#[cfg(test)]
#[path = "assertions_test.rs"]
mod integration_tests;

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::mixed_attributes_style,
        clippy::similar_names,
        clippy::type_complexity,
        clippy::float_cmp,
        clippy::const_is_empty,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    use super::*;

    #[test]
    fn test_assertion_search_request_defaults() {
        let json = r"{}";
        let req: AssertionSearchRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(req.limit, 50);
        assert!(!req.include_deleted);
    }
}
