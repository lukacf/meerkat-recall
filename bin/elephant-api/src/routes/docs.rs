//! Document API routes.
//!
//! Implements the following endpoints:
//! - POST /v1/docs/search - Search documents
//! - POST /v1/docs/ingest - Ingest a new document
//! - GET /v1/docs/{id} - Get document by ID
//! - GET `/v1/docs/{id}/revisions/{revision_id}` - Read an exact current revision
//! - PUT /v1/docs/{id} - Update document
//! - DELETE /v1/docs/{id} - Soft delete document
//! - POST /v1/docs/{id}/restore - Restore soft-deleted document
//! - GET /v1/docs/collections - Get distinct collections
//! - POST /v1/docs/batch - Batch create/update documents

#[cfg(test)]
use elephant_storage::MediaAssetRepository;
use std::collections::HashMap;
use std::sync::Arc;

use super::source_intake::accept_intake;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{delete, get, post, put},
    Json, Router,
};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use elephant_storage::source_intake::IntakeControl;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::warn;
use uuid::Uuid;

use elephant_embeddings::{
    discover_accessible_partition_keys, EmbeddingPolicy, EmbeddingProvider, EmbeddingProviderCache,
    PartitionKey,
};
use elephant_pipeline::scheduler::ingest_work_kinds::{
    INGEST_METADATA_KIND, TRIAGE_SOURCE_KIND, UPGRADE_INGEST_MODE_KIND,
};
use elephant_pipeline::scheduler::{
    resolve_extraction_guidance_status, COMMIT_ARTIFACTS_KIND, EXTRACT_ASSERTIONS_KIND,
    PLAN_EXTRACTION_KIND, RENDER_DOC_KIND, VALIDATE_ARTIFACTS_KIND,
};
use elephant_policy::RecordAttributes;
use elephant_storage::{
    find_existing_doc_for_doc, parse_id, AssertionRepository, DocNodeRepository, DocRepository,
    DocRevisionRepository, NodeEmbeddingRepository, Repository, SearchCriteria, SearchRepository,
    SourceRepository, SpaceConfigRepository, StorageClient, WorkItemRepository,
};
use elephant_types::ids::TableName;
use elephant_types::mcp_simple::ExtractionGuidanceInput;
use elephant_types::pipeline_status::{
    derive_extraction_state, ChunkStatus, DocPipelineStatus, ExtractionState,
};
use elephant_types::records::base::{BaseFields, Security, SubjectsState};
use elephant_types::records::doc_node::DocNode;
use elephant_types::records::ingest::IngestMode;
use elephant_types::records::media_asset::{inline_media_max_bytes, managed_asset_relative_path};
use elephant_types::records::source::{
    manual_doc_template_from_doc, ManualDocTemplate, SourceLifecycleStatus,
};
use elephant_types::records::work::WorkItemStatus;
use elephant_types::records::{Doc, Source, SourceType};
use elephant_types::records::{
    DocMediaAttachment, DocMediaInput, DocMediaKind, DocMediaLocation, MediaAsset,
};
use elephant_types::{BaseFieldsBuilder, RecordId};

use crate::auth::Principal as AuthPrincipal;
use crate::authz::AuthzState;
use crate::routes::entities::{ApiError, BatchError, BatchRequest};
use crate::routes::ingest_guard::ensure_semantic_ingest_ready;
use crate::routes::require_space_id;
use crate::runtime::RuntimeManager;

/// Shared state for document handlers.
#[derive(Clone)]
pub struct DocsState {
    /// Storage client for database access.
    pub storage: StorageClient,
    /// Document repository.
    pub doc_repo: DocRepository,
    /// Partitioned embeddings repository.
    pub embedding_repo: NodeEmbeddingRepository,
    /// Space-level embedding configuration repository.
    pub space_config_repo: SpaceConfigRepository,
    /// Source repository (for extraction guidance status).
    pub source_repo: SourceRepository,
    /// Document revision repository.
    pub revision_repo: DocRevisionRepository,
    /// Document node repository.
    pub node_repo: DocNodeRepository,
    /// Work item repository (for pipeline status).
    pub work_item_repo: WorkItemRepository,
    /// Assertion repository (for pipeline status).
    pub assertion_repo: AssertionRepository,
    /// Embedding provider cache.
    pub provider_cache: EmbeddingProviderCache,
    /// Authorization service.
    pub authz: AuthzState,
    /// Optional managed runtime for semantic-ingest readiness checks.
    pub runtime: Option<Arc<RuntimeManager>>,
}

impl DocsState {
    /// Creates new document state from a storage client.
    #[must_use]
    pub fn new(client: &StorageClient, authz: AuthzState) -> Self {
        Self::new_with_runtime(client, authz, None)
    }

    #[must_use]
    pub fn new_with_runtime(
        client: &StorageClient,
        authz: AuthzState,
        runtime: Option<Arc<RuntimeManager>>,
    ) -> Self {
        let doc_repo = DocRepository::new(client.clone());
        let partition_manager = elephant_embeddings::PartitionManager::new();
        let embedding_repo = NodeEmbeddingRepository::new(client.clone(), partition_manager);
        let space_config_repo = SpaceConfigRepository::new(client.clone());
        let source_repo = SourceRepository::new(client.clone());
        let revision_repo = DocRevisionRepository::new(client.clone());
        let node_repo = DocNodeRepository::new(client.clone());
        let work_item_repo = WorkItemRepository::new(client.clone());
        let assertion_repo = AssertionRepository::new(client.clone());
        Self {
            storage: client.clone(),
            doc_repo,
            embedding_repo,
            space_config_repo,
            source_repo,
            revision_repo,
            node_repo,
            work_item_repo,
            assertion_repo,
            provider_cache: EmbeddingProviderCache::new(),
            authz,
            runtime,
        }
    }
}

/// Ingest request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IngestRequest {
    /// Normalized REST request using the planned media-aware input shape.
    Normalized(Box<NormalizedIngestRequest>),
    /// Legacy storage-shaped request kept for compatibility.
    Legacy(Box<LegacyIngestRequest>),
}

/// Normalized REST doc ingest request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedIngestRequest {
    /// Explicit immutable revision and desired-head comparison.
    #[serde(default)]
    pub intake: IntakeControl,
    /// Document title.
    pub title: String,
    /// Optional document text content or sidecar metadata for media docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Optional media attachments to ingest with the document.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub media: Vec<DocMediaInput>,
    /// Optional collection override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// Optional metadata key-value pairs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    /// Optional explicit rendition key for idempotency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rendition_key: Option<String>,
    /// Optional extraction guidance override.
    #[serde(flatten)]
    pub extraction_guidance: ExtractionGuidanceInput,
    /// Optional collection override.
    #[serde(default)]
    pub sync: bool,
}

/// Legacy storage-shaped request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyIngestRequest {
    /// Explicit immutable revision and desired-head comparison.
    #[serde(default)]
    pub intake: IntakeControl,
    /// Document data.
    pub doc: Doc,
    /// Optional collection override.
    pub collection: Option<String>,
    /// Whether to run ingestion synchronously.
    ///
    /// Source-first doc ingest is currently asynchronous only.
    #[serde(default)]
    pub sync: bool,
}

/// Batch request item accepted by `/v1/docs/batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BatchDocItem {
    /// Normalized REST request using the planned media-aware input shape.
    Normalized(Box<NormalizedBatchDocItem>),
    /// Legacy storage-shaped request body.
    Legacy(Box<Doc>),
}

/// Normalized batch item using the same public fields as single-doc ingest.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedBatchDocItem {
    /// Explicit immutable revision and desired-head comparison.
    #[serde(default)]
    pub intake: IntakeControl,
    /// Document title.
    pub title: String,
    /// Optional document text content or sidecar metadata for media docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Optional media attachments to ingest with the document.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub media: Vec<DocMediaInput>,
    /// Optional collection override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// Optional metadata key-value pairs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    /// Optional explicit rendition key for idempotency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rendition_key: Option<String>,
    /// Optional extraction guidance override.
    #[serde(flatten)]
    pub extraction_guidance: ExtractionGuidanceInput,
}

/// Document search request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocSearchRequest {
    /// Free-text query.
    #[serde(default)]
    pub query: Option<String>,
    /// Number of top-k similarity results (for vector search).
    #[serde(default)]
    pub k: Option<usize>,
    /// Filter by space ID.
    #[serde(default)]
    pub space_id: Option<String>,
    /// Include soft-deleted documents.
    #[serde(default)]
    pub include_deleted: bool,
    /// Maximum results.
    #[serde(default = "default_limit")]
    pub limit: usize,
    /// Pagination cursor.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Document query parameters.
#[derive(Debug, Clone, Deserialize)]
pub struct DocQuery {
    /// Include soft-deleted documents.
    #[serde(default)]
    pub include_deleted: bool,
}

const fn default_limit() -> usize {
    50
}

fn normalize_optional_text(text: Option<String>) -> Option<String> {
    text.filter(|value| !value.trim().is_empty())
}

fn decode_inline_media(index: usize, payload: &str) -> Result<Vec<u8>, ApiError> {
    let encoded = payload
        .split_once(',')
        .filter(|(prefix, _)| prefix.contains(";base64"))
        .map_or(payload, |(_, data)| data)
        .trim();

    BASE64_STANDARD.decode(encoded).map_err(|e| {
        ApiError::validation(format!(
            "media[{index}].inline_base64 is not valid base64: {e}"
        ))
    })
}

fn inferred_content_type(media: &[DocMediaInput]) -> String {
    media
        .first()
        .map_or_else(|| "text/plain".to_string(), |item| item.media_type.clone())
}

fn validate_public_media_inputs(inputs: &[DocMediaInput]) -> Result<(), ApiError> {
    for (index, media) in inputs.iter().enumerate() {
        if media.media_type.trim().is_empty() {
            return Err(ApiError::validation(format!(
                "media[{index}].media_type cannot be empty"
            )));
        }
        if media.transport_count() != 1 {
            return Err(ApiError::validation(format!(
                "media[{index}] must specify exactly one media transport"
            )));
        }
        if media.path.is_some() || media.uri.is_some() {
            return Err(ApiError::validation(format!(
                "media[{index}] must use inline_base64; public ingest does not accept path or uri media transports"
            )));
        }
        if matches!(media.kind, DocMediaKind::Video) && media.inline_base64.is_some() {
            match media.duration_ms {
                Some(duration_ms) if duration_ms > 0 => {}
                _ => {
                    return Err(ApiError::validation(format!(
                        "media[{index}].duration_ms must be a positive integer for inline video payloads"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_public_media_attachments(attachments: &[DocMediaAttachment]) -> Result<(), ApiError> {
    for (index, attachment) in attachments.iter().enumerate() {
        match &attachment.location {
            DocMediaLocation::ManagedAsset { .. } => {}
            DocMediaLocation::Path { .. } | DocMediaLocation::Uri { .. } => {
                return Err(ApiError::validation(format!(
                    "media_attachments[{index}] must not use path or uri transports on public ingest surfaces"
                )));
            }
        }
    }

    Ok(())
}

#[derive(Debug, Clone)]
struct PreparedMediaAttachments {
    attachments: Vec<DocMediaAttachment>,
    assets: Vec<MediaAsset>,
}

#[derive(Debug, Clone)]
struct PreparedDoc {
    doc: Doc,
    pending_assets: Vec<MediaAsset>,
}

fn prepare_inline_media_asset(
    space_id: &str,
    media: &DocMediaInput,
    index: usize,
) -> Result<(DocMediaAttachment, MediaAsset), ApiError> {
    let payload = media.inline_base64.as_deref().ok_or_else(|| {
        ApiError::validation(format!("media[{index}] missing inline_base64 payload"))
    })?;
    let bytes = decode_inline_media(index, payload)?;
    prepare_managed_media_asset_bytes(space_id, media, index, &bytes)
}

fn prepare_managed_media_asset_bytes(
    space_id: &str,
    media: &DocMediaInput,
    index: usize,
    bytes: &[u8],
) -> Result<(DocMediaAttachment, MediaAsset), ApiError> {
    let asset_id = RecordId::new_v4(TableName::MediaAsset);
    let storage_path = managed_asset_relative_path(&asset_id);
    let size_bytes = u64::try_from(bytes.len())
        .map_err(|_| ApiError::validation(format!("media[{index}] payload is too large")))?;
    let max_inline_bytes = inline_media_max_bytes(media.kind);
    if size_bytes > max_inline_bytes {
        return Err(ApiError::validation(format!(
            "media[{index}] inline payload exceeds configured limit of {max_inline_bytes} bytes"
        )));
    }
    let sha256 = hex::encode(Sha256::digest(bytes));

    let mut asset = MediaAsset {
        base: BaseFieldsBuilder::new(space_id)
            .for_table(TableName::MediaAsset)
            .build(),
        kind: media.kind,
        media_type: media.media_type.clone(),
        storage_path,
        size_bytes,
        sha256: sha256.clone(),
        payload_base64: Some(BASE64_STANDARD.encode(bytes)),
        duration_ms: media.duration_ms,
        label: None,
    };
    asset.base.id = asset_id;
    let asset_id_string = asset.base.id.to_string();

    Ok((
        DocMediaAttachment {
            attachment_id: format!("attachment-{}", Uuid::new_v4()),
            kind: media.kind,
            media_type: media.media_type.clone(),
            location: DocMediaLocation::ManagedAsset {
                asset_id: asset_id_string,
            },
            label: None,
            size_bytes: Some(size_bytes),
            duration_ms: media.duration_ms,
            sha256: Some(sha256),
        },
        asset,
    ))
}

fn build_media_attachments(
    space_id: &str,
    inputs: &[DocMediaInput],
) -> Result<PreparedMediaAttachments, ApiError> {
    validate_public_media_inputs(inputs)?;
    let mut attachments = Vec::with_capacity(inputs.len());
    let mut assets = Vec::with_capacity(inputs.len());
    for (index, media) in inputs.iter().enumerate() {
        let (attachment, asset) = prepare_inline_media_asset(space_id, media, index)?;
        attachments.push(attachment);
        assets.push(asset);
    }

    Ok(PreparedMediaAttachments {
        attachments,
        assets,
    })
}

impl NormalizedIngestRequest {
    fn into_doc(self, principal: &AuthPrincipal) -> Result<PreparedDoc, ApiError> {
        let normalized_text = normalize_optional_text(self.text.clone());
        let has_media = !self.media.is_empty();
        if !has_media && normalized_text.is_none() {
            return Err(ApiError::validation(
                "ingest requires non-empty text or at least one media attachment".to_string(),
            ));
        }

        let space_id = require_space_id(principal).map_err(|(_, err)| err.0)?;
        let prepared_media = build_media_attachments(&space_id, &self.media)?;
        let mut metadata = self.metadata.unwrap_or_default();
        if let Some(collection) = self.collection {
            metadata.insert(
                "collection".to_string(),
                serde_json::Value::String(collection),
            );
        }
        metadata.insert(
            "content_type".to_string(),
            serde_json::Value::String(inferred_content_type(&self.media)),
        );
        self.extraction_guidance.apply_to_metadata(&mut metadata);

        Ok(PreparedDoc {
            doc: Doc {
                base: BaseFieldsBuilder::new(space_id)
                    .for_table(TableName::Doc)
                    .created_by(principal.subject.clone())
                    .build(),
                title: self.title,
                text: if has_media {
                    String::new()
                } else {
                    normalized_text.clone().unwrap_or_default()
                },
                sidecar_text: has_media.then_some(normalized_text).flatten(),
                source: None,
                media_attachments: prepared_media.attachments,
                rendition_key: self
                    .rendition_key
                    .unwrap_or_else(|| format!("api-{}", Uuid::new_v4())),
                metadata: serde_json::Value::Object(metadata),
            },
            pending_assets: prepared_media.assets,
        })
    }
}

impl IngestRequest {
    fn intake(&self) -> IntakeControl {
        match self {
            Self::Normalized(req) => req.intake.clone(),
            Self::Legacy(req) => req.intake.clone(),
        }
    }

    const fn sync(&self) -> bool {
        match self {
            Self::Normalized(req) => req.sync,
            Self::Legacy(req) => req.sync,
        }
    }

    fn into_doc(self, principal: &AuthPrincipal) -> Result<PreparedDoc, ApiError> {
        match self {
            Self::Normalized(req) => req.into_doc(principal),
            Self::Legacy(req) => {
                let LegacyIngestRequest {
                    intake: _,
                    mut doc,
                    collection,
                    sync: _,
                } = *req;
                validate_public_media_attachments(&doc.media_attachments)?;
                if let Some(collection) = collection {
                    let mut metadata = match doc.metadata {
                        serde_json::Value::Object(map) => map,
                        other => {
                            let mut map = serde_json::Map::new();
                            if !other.is_null() {
                                map.insert("_legacy_metadata".to_string(), other);
                            }
                            map
                        }
                    };
                    metadata.insert(
                        "collection".to_string(),
                        serde_json::Value::String(collection),
                    );
                    doc.metadata = serde_json::Value::Object(metadata);
                }
                Ok(PreparedDoc {
                    doc,
                    pending_assets: Vec::new(),
                })
            }
        }
    }
}

impl BatchDocItem {
    fn into_doc(self, principal: &AuthPrincipal) -> Result<PreparedDoc, ApiError> {
        match self {
            Self::Legacy(doc) => {
                validate_public_media_attachments(&doc.media_attachments)?;
                Ok(PreparedDoc {
                    doc: *doc,
                    pending_assets: Vec::new(),
                })
            }
            Self::Normalized(item) => NormalizedIngestRequest {
                intake: IntakeControl::default(),
                title: item.title,
                text: item.text,
                media: item.media,
                collection: item.collection,
                metadata: item.metadata,
                rendition_key: item.rendition_key,
                extraction_guidance: item.extraction_guidance,
                sync: false,
            }
            .into_doc(principal),
        }
    }
}

const SEMANTIC_CANDIDATE_MULTIPLIER: usize = 8;
const SEMANTIC_MIN_CANDIDATES: usize = 24;
const TEXT_FALLBACK_CURSOR_PREFIX: &str = "text:";
const DOC_SEARCH_SCOPE: &str = "read:doc:metadata";
const MAX_VISIBLE_TEXT_SEARCH_PAGES: usize = 1024;

/// Search response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocSearchResponse {
    /// Search results.
    pub results: Vec<Doc>,
    /// Next page cursor.
    pub cursor: Option<String>,
    /// Whether more results exist. In semantic mode, within the searched
    /// candidate window, which is capped.
    pub has_more: bool,
    /// Total count. Exact for text search. In semantic mode the visible
    /// results known up to one past the requested page: a lower bound that
    /// never depends on how many hidden candidates the window held.
    pub total: usize,
    /// Retrieval mode used to produce these results.
    pub mode: String,
}

fn semantic_page_metadata<T>(
    results: Vec<T>,
    offset: usize,
    limit: usize,
) -> (Vec<T>, usize, Option<String>, bool) {
    let total = results.len();
    if limit == 0 {
        return (Vec::new(), total, None, false);
    }
    let page: Vec<T> = results.into_iter().skip(offset).take(limit).collect();
    let has_more = offset + page.len() < total;
    let cursor = has_more.then(|| (offset + page.len()).to_string());
    (page, total, cursor, has_more)
}

const fn semantic_empty_page_response(_offset: usize) -> DocSearchResponse {
    DocSearchResponse {
        results: Vec::new(),
        cursor: None,
        has_more: false,
        total: 0,
        mode: String::new(),
    }
}

fn semantic_text_fallback_cursor(cursor: Option<&str>) -> Option<String> {
    cursor.and_then(|value| {
        value
            .strip_prefix(TEXT_FALLBACK_CURSOR_PREFIX)
            .map(str::to_string)
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_text_search_for_semantic_fallback(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
    query: &str,
    limit: usize,
    k: Option<usize>,
    include_deleted: bool,
    cursor: Option<String>,
) -> ApiResult<DocSearchResponse> {
    let Json(mut response) = run_text_search(
        state,
        principal,
        space_id,
        Some(query),
        limit,
        k,
        include_deleted,
        cursor,
    )
    .await?;
    response.cursor = response
        .cursor
        .map(|value| format!("{TEXT_FALLBACK_CURSOR_PREFIX}{value}"));
    response.mode = "lexical-fallback".to_string();
    Ok(Json(response))
}

fn build_text_search_criteria(
    space_id: &str,
    query: Option<&str>,
    include_deleted: bool,
    cursor: Option<String>,
    limit: usize,
) -> SearchCriteria {
    let mut criteria = SearchCriteria::new()
        .with_limit(limit)
        .with_space_id(space_id.to_string());

    if let Some(query) = query {
        criteria = criteria.with_query(query);
    }
    if include_deleted {
        criteria = criteria.include_deleted();
    }
    if let Some(cursor) = cursor {
        criteria = criteria.with_cursor(cursor);
    }

    criteria
}

fn doc_search_preflight_record(space_id: &str, policy_id: &str) -> RecordAttributes {
    RecordAttributes {
        space_id: space_id.to_string(),
        security: Security {
            policy_id: policy_id.to_string(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        },
        subjects: Vec::new(),
        subjects_state: SubjectsState::Complete,
    }
}

#[allow(clippy::result_large_err)]
fn authorize_doc_search(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
) -> Result<(), (StatusCode, Json<ApiError>)> {
    let policy_id = principal
        .clearances
        .first()
        .map_or("default", |clearance| clearance.policy_id.as_str());
    let record = doc_search_preflight_record(space_id, policy_id);
    state
        .authz
        .evaluate(principal, &record, DOC_SEARCH_SCOPE)
        .map_err(|reason| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: "ACCESS_DENIED".to_string(),
                    message: reason.message,
                    details: None,
                }),
            )
        })
}

const fn should_rerun_text_search_after_authz(
    raw_page_len: usize,
    filtered_page_len: usize,
    _has_more: bool,
    bypass_abac: bool,
) -> bool {
    !bypass_abac && filtered_page_len < raw_page_len
}

async fn rerun_text_search_after_authz_filter(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
    query: Option<&str>,
    limit: usize,
    include_deleted: bool,
    start_cursor: Option<String>,
) -> Result<DocSearchResponse, (StatusCode, Json<ApiError>)> {
    let mut visible = Vec::new();
    let total_visible =
        count_visible_text_search_results(state, principal, space_id, query, include_deleted)
            .await?;
    let mut scan_cursor = start_cursor;
    let mut next_cursor = None;
    let mut seen_cursors = std::collections::HashSet::new();
    let mut pages = 0usize;

    loop {
        pages = pages.saturating_add(1);
        if pages > MAX_VISIBLE_TEXT_SEARCH_PAGES {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search exceeded the maximum page scan bound",
                )),
            ));
        }
        let criteria =
            build_text_search_criteria(space_id, query, include_deleted, scan_cursor.clone(), 1);
        let result = state.doc_repo.search(&criteria).await.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?;

        let page_cursor = scan_cursor.clone();
        let result_cursor = result.cursor.clone();

        let Some(doc) = result.results.into_iter().next() else {
            break;
        };

        let allowed = super::current_read::filter(
            Some(&state.storage),
            &state.authz,
            principal,
            vec![doc],
            DOC_SEARCH_SCOPE,
        )
        .await?;
        if let Some(doc) = allowed.into_iter().next() {
            if visible.len() < limit {
                visible.push(doc);
            } else if next_cursor.is_none() {
                next_cursor = page_cursor;
            }
        }

        if !result.has_more {
            break;
        }

        let Some(next_scan_cursor) = result_cursor else {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search pagination reported more results without a cursor",
                )),
            ));
        };
        if !seen_cursors.insert(next_scan_cursor.clone()) {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search pagination cursor repeated without making progress",
                )),
            ));
        }
        scan_cursor = Some(next_scan_cursor);
    }

    let has_more = next_cursor.is_some();
    Ok(DocSearchResponse {
        results: visible,
        cursor: next_cursor,
        has_more,
        total: total_visible,
        mode: "text".to_string(),
    })
}

async fn count_visible_text_search_results(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
    query: Option<&str>,
    include_deleted: bool,
) -> Result<usize, (StatusCode, Json<ApiError>)> {
    let mut total_visible = 0usize;
    let mut scan_cursor = None;
    let mut seen_cursors = std::collections::HashSet::new();
    let mut pages = 0usize;

    loop {
        pages = pages.saturating_add(1);
        if pages > MAX_VISIBLE_TEXT_SEARCH_PAGES {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search exceeded the maximum page scan bound",
                )),
            ));
        }
        let criteria = build_text_search_criteria(space_id, query, include_deleted, scan_cursor, 1);
        let result = state.doc_repo.search(&criteria).await.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?;

        let Some(doc) = result.results.into_iter().next() else {
            break;
        };

        if !super::current_read::filter(
            Some(&state.storage),
            &state.authz,
            principal,
            vec![doc],
            DOC_SEARCH_SCOPE,
        )
        .await?
        .is_empty()
        {
            total_visible += 1;
        }

        if !result.has_more {
            break;
        }

        let Some(next_cursor) = result.cursor else {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search pagination reported more results without a cursor",
                )),
            ));
        };
        if !seen_cursors.insert(next_cursor.clone()) {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(
                    "Text search pagination cursor repeated without making progress",
                )),
            ));
        }
        scan_cursor = Some(next_cursor);
    }

    Ok(total_visible)
}

const fn semantic_page_limit(limit: usize, k: Option<usize>) -> usize {
    match k {
        Some(k) if k < limit => k,
        Some(_) | None => limit,
    }
}

fn semantic_page_offset(cursor: Option<&str>) -> Result<usize, ApiError> {
    cursor.map_or_else(
        || Ok(0),
        |cursor| {
            if cursor.starts_with(TEXT_FALLBACK_CURSOR_PREFIX) {
                return Err(ApiError::validation(
                    "Text-fallback cursors are not valid semantic offsets",
                ));
            }
            cursor.parse::<usize>().map_err(|_| {
                ApiError::validation(
                    "Semantic search cursors must be numeric offsets returned by the API",
                )
            })
        },
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SemanticEmptyResultDisposition {
    FallbackToText,
    EmptyPage,
    ServiceUnavailable,
}

const fn semantic_empty_result_disposition(
    offset: usize,
    had_partition_error: bool,
) -> SemanticEmptyResultDisposition {
    if offset == 0 {
        return SemanticEmptyResultDisposition::FallbackToText;
    }

    if had_partition_error {
        SemanticEmptyResultDisposition::ServiceUnavailable
    } else {
        SemanticEmptyResultDisposition::EmptyPage
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SemanticExpansionAction {
    ReturnPage,
    ExpandCandidates,
    ServiceUnavailable,
}

/// `may_have_more` means a partition filled its window AND the requested page
/// is not settled yet (see `elephant_storage::semantic_window_settled`).
const fn semantic_expansion_action(
    had_partition_error: bool,
    may_have_more: bool,
) -> SemanticExpansionAction {
    if had_partition_error {
        SemanticExpansionAction::ServiceUnavailable
    } else if may_have_more {
        SemanticExpansionAction::ExpandCandidates
    } else {
        SemanticExpansionAction::ReturnPage
    }
}

/// At most this many doublings of the first semantic candidate window: each
/// pass re-runs every partition's nearest-neighbour walk, and a page that
/// never settles doubled the window until it had read the whole space.
const SEMANTIC_MAX_DOUBLINGS: usize = 3;

/// One semantic search page, or the signal to fall back to text search.
enum SemanticPage {
    Page(DocSearchResponse),
    FallbackToText { partition_error: bool },
}

/// The semantic page at `offset`: widen the candidate window until the page
/// is settled, no partition has more, or [`SEMANTIC_MAX_DOUBLINGS`] is
/// reached, then return what is visible. `windows` runs one pass's
/// nearest-neighbour query over every partition at the given limit.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn semantic_search_page<F, Fut>(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
    semantic_offset: usize,
    page_limit: usize,
    mut candidate_limit: usize,
    include_deleted: bool,
    windows: F,
) -> Result<SemanticPage, (StatusCode, Json<ApiError>)>
where
    F: Fn(usize) -> Fut,
    Fut: std::future::Future<
        Output = Vec<(
            String,
            elephant_storage::StorageResult<elephant_storage::PartitionWindow>,
        )>,
    >,
{
    let mut doublings = 0usize;
    loop {
        let mut best_scores: HashMap<RecordId, f64> = HashMap::new();
        let mut had_partition_error = false;
        let mut may_have_more = false;
        let mut full_partition_floor: Option<f64> = None;

        for (table, window) in windows(candidate_limit).await {
            match window {
                Ok(window) => {
                    if window.full {
                        may_have_more = true;
                        full_partition_floor = window.raise_floor(full_partition_floor);
                    }
                    for hit in window.hits {
                        best_scores
                            .entry(hit.doc_id)
                            .and_modify(|score| {
                                if hit.score > *score {
                                    *score = hit.score;
                                }
                            })
                            .or_insert(hit.score);
                    }
                }
                Err(err) => {
                    had_partition_error = true;
                    warn!("Vector search partition {table} failed: {err}");
                }
            }
        }

        if best_scores.is_empty() {
            match semantic_empty_result_disposition(semantic_offset, had_partition_error) {
                SemanticEmptyResultDisposition::FallbackToText => {
                    return Ok(SemanticPage::FallbackToText {
                        partition_error: had_partition_error,
                    });
                }
                SemanticEmptyResultDisposition::EmptyPage => {
                    let mut response = semantic_empty_page_response(semantic_offset);
                    response.mode = "semantic".to_string();
                    return Ok(SemanticPage::Page(response));
                }
                SemanticEmptyResultDisposition::ServiceUnavailable => {
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(ApiError::internal(
                            "Semantic search is temporarily unavailable for paginated results; retry from the first page or try again later",
                        )),
                    ));
                }
            }
        }

        let mut doc_ids: Vec<(RecordId, f64)> = best_scores.into_iter().collect();
        doc_ids.sort_by(|left, right| {
            right
                .1
                .total_cmp(&left.1)
                .then_with(|| left.0.to_string().cmp(&right.0.to_string()))
        });
        let ordered_ids: Vec<RecordId> = doc_ids.iter().map(|(id, _)| id.clone()).collect();
        let doc_scores: HashMap<RecordId, f64> = doc_ids.iter().cloned().collect();

        let docs = state
            .doc_repo
            .get_by_ids(space_id, &ordered_ids, include_deleted)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal(e.to_string())),
                )
            })?;

        let mut doc_map: HashMap<RecordId, Doc> = docs
            .into_iter()
            .map(|doc| (doc.base.id.clone(), doc))
            .collect();
        let ordered_docs: Vec<Doc> = ordered_ids
            .into_iter()
            .filter_map(|id| doc_map.remove(&id))
            .collect();

        let filtered = super::current_read::filter(
            Some(&state.storage),
            &state.authz,
            principal,
            ordered_docs,
            DOC_SEARCH_SCOPE,
        )
        .await?;

        // The page needs `offset + limit` documents, plus one more to know
        // whether a next page exists.
        let needed = semantic_offset.saturating_add(page_limit).saturating_add(1);
        let nth_visible_score = needed
            .checked_sub(1)
            .and_then(|index| filtered.get(index))
            .and_then(|doc| doc_scores.get(&doc.base.id).copied());
        let settled = elephant_storage::semantic_window_settled(
            filtered.len(),
            needed,
            nth_visible_score,
            full_partition_floor,
        );

        let (filtered, total, cursor, has_more) =
            semantic_page_metadata(filtered, semantic_offset, page_limit);
        // Visible documents past the one that decides `has_more` came from a
        // window widened by hidden candidates; counting them made the total
        // depend on how many hidden documents matched.
        let total = total.min(needed);
        let page = DocSearchResponse {
            results: filtered,
            cursor,
            has_more,
            total,
            mode: "semantic".to_string(),
        };

        match semantic_expansion_action(had_partition_error, may_have_more && !settled) {
            SemanticExpansionAction::ReturnPage => return Ok(SemanticPage::Page(page)),
            SemanticExpansionAction::ServiceUnavailable => {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ApiError::internal(
                        "Semantic search is temporarily unavailable; one or more vector partitions failed",
                    )),
                ));
            }
            SemanticExpansionAction::ExpandCandidates => {
                let next_candidate_limit = candidate_limit.saturating_mul(2);
                if doublings >= SEMANTIC_MAX_DOUBLINGS || next_candidate_limit == candidate_limit {
                    return Ok(SemanticPage::Page(page));
                }
                doublings += 1;
                candidate_limit = next_candidate_limit;
            }
        }
    }
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

fn work_item_matches_revision(
    item: &elephant_types::records::work::WorkItem,
    revision_str: &str,
) -> bool {
    matches!(
        item.kind.as_str(),
        PLAN_EXTRACTION_KIND | EXTRACT_ASSERTIONS_KIND
    ) && item
        .payload
        .get("revision_id")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| value == revision_str)
}

fn work_item_matches_doc_render(
    item: &elephant_types::records::work::WorkItem,
    doc_id_str: &str,
    rendition_key: &str,
) -> bool {
    if item.kind != RENDER_DOC_KIND {
        return false;
    }

    let doc_matches = item
        .payload
        .get("doc_id")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| value == doc_id_str);

    if !doc_matches {
        return false;
    }

    item.payload
        .get("rendition_key")
        .and_then(serde_json::Value::as_str)
        .is_none_or(|value| value == rendition_key)
}

fn work_item_matches_source_lifecycle(
    item: &elephant_types::records::work::WorkItem,
    source_id_str: &str,
) -> bool {
    matches!(
        item.kind.as_str(),
        TRIAGE_SOURCE_KIND
            | INGEST_METADATA_KIND
            | UPGRADE_INGEST_MODE_KIND
            | VALIDATE_ARTIFACTS_KIND
            | COMMIT_ARTIFACTS_KIND
    ) && item
        .payload
        .get("source_id")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|value| value == source_id_str)
}

fn graph_ingest_is_still_pending(source: Option<&Source>, assertions_count: usize) -> bool {
    if assertions_count > 0 {
        return false;
    }

    let Some(source) = source else {
        return false;
    };

    if source.requested_ingest_mode() != Some(IngestMode::Graph) {
        return false;
    }

    !matches!(
        source.lifecycle_status,
        SourceLifecycleStatus::GraphReady
            | SourceLifecycleStatus::Skipped
            | SourceLifecycleStatus::Rejected
    )
}

/// POST /v1/docs/search - Search authorized document metadata and content.
async fn search_docs(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<DocSearchRequest>,
) -> ApiResult<DocSearchResponse> {
    let Json(mut response) =
        search_docs_unredacted(State(state), axum::Extension(principal.clone()), Json(req)).await?;
    response.results = response
        .results
        .into_iter()
        .map(|doc| crate::redact_doc(&principal, doc).data)
        .collect();
    Ok(Json(response))
}

/// POST /v1/docs/search - Search documents.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn search_docs_unredacted(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<DocSearchRequest>,
) -> ApiResult<DocSearchResponse> {
    let space_id = require_space_id(&principal)?;

    if let Some(req_space_id) = &req.space_id {
        if req_space_id != &space_id {
            return Err((
                StatusCode::FORBIDDEN,
                Json(ApiError::validation("Access to space denied")),
            ));
        }
    }

    authorize_doc_search(state.as_ref(), &principal, &space_id)?;

    if let (Some(query), Some(_)) = (req.query.clone(), req.k) {
        if let Some(text_cursor) = semantic_text_fallback_cursor(req.cursor.as_deref()) {
            return run_text_search_for_semantic_fallback(
                state.as_ref(),
                &principal,
                &space_id,
                &query,
                req.limit,
                req.k,
                req.include_deleted,
                Some(text_cursor),
            )
            .await;
        }

        let page_limit = semantic_page_limit(req.limit, req.k);
        let semantic_offset = match semantic_page_offset(req.cursor.as_deref()) {
            Ok(offset) => offset,
            Err(error) => return Err((StatusCode::BAD_REQUEST, Json(error))),
        };
        let requested_visible = semantic_offset.saturating_add(page_limit);
        let candidate_limit = semantic_candidate_limit(requested_visible.max(page_limit).max(1));
        let (policy, provider) = resolve_query_embedding(state.as_ref(), &space_id).await?;

        let embeddings = match provider.embed(std::slice::from_ref(&query)).await {
            Ok(embeddings) => embeddings,
            Err(err) => {
                if err.to_string().contains("provider_authorization") {
                    return Err((
                        StatusCode::FORBIDDEN,
                        Json(ApiError {
                            code: "provider_unapproved".into(),
                            message: "Query provider approval is no longer current".into(),
                            details: None,
                        }),
                    ));
                }
                warn!("Embedding provider failed, falling back to text search: {err}");
                return run_text_search_for_semantic_fallback(
                    state.as_ref(),
                    &principal,
                    &space_id,
                    &query,
                    req.limit,
                    req.k,
                    req.include_deleted,
                    req.cursor,
                )
                .await;
            }
        };

        let Some(vector) = embeddings.into_iter().next() else {
            warn!("Embedding provider returned no vectors; falling back to text search");
            return run_text_search_for_semantic_fallback(
                state.as_ref(),
                &principal,
                &space_id,
                &query,
                req.limit,
                req.k,
                req.include_deleted,
                req.cursor,
            )
            .await;
        };

        let keys = build_partition_keys(&state.storage, &policy, &principal).await;
        let (keys_ref, vector_ref, space_ref) = (&keys, &vector, &space_id);
        let embedding_repo = &state.embedding_repo;
        let include_deleted = req.include_deleted;
        match semantic_search_page(
            state.as_ref(),
            &principal,
            &space_id,
            semantic_offset,
            page_limit,
            candidate_limit,
            include_deleted,
            |limit| async move {
                let mut windows = Vec::with_capacity(keys_ref.len());
                for key in keys_ref {
                    windows.push((
                        key.table_name(),
                        embedding_repo
                            .search_partition_window(
                                key,
                                space_ref,
                                vector_ref,
                                limit,
                                None,
                                include_deleted,
                            )
                            .await,
                    ));
                }
                windows
            },
        )
        .await?
        {
            SemanticPage::Page(response) => return Ok(Json(response)),
            SemanticPage::FallbackToText { partition_error } => {
                if partition_error {
                    warn!("Vector search failed for all partitions; falling back to text search");
                }
                return run_text_search_for_semantic_fallback(
                    state.as_ref(),
                    &principal,
                    &space_id,
                    &query,
                    req.limit,
                    req.k,
                    req.include_deleted,
                    req.cursor,
                )
                .await;
            }
        }
    }

    run_text_search(
        state.as_ref(),
        &principal,
        &space_id,
        req.query.as_deref(),
        req.limit,
        req.k,
        req.include_deleted,
        req.cursor,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_text_search(
    state: &DocsState,
    principal: &AuthPrincipal,
    space_id: &str,
    query: Option<&str>,
    limit: usize,
    k: Option<usize>,
    include_deleted: bool,
    cursor: Option<String>,
) -> ApiResult<DocSearchResponse> {
    let effective_limit = semantic_page_limit(limit, k);
    let criteria = build_text_search_criteria(
        space_id,
        query,
        include_deleted,
        cursor.clone(),
        effective_limit,
    );

    let result = state.doc_repo.search(&criteria).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )
    })?;

    let raw_page_len = result.results.len();
    let filtered = super::current_read::filter(
        Some(&state.storage),
        &state.authz,
        principal,
        result.results,
        DOC_SEARCH_SCOPE,
    )
    .await?;

    if should_rerun_text_search_after_authz(
        raw_page_len,
        filtered.len(),
        result.has_more,
        principal.bypass_abac,
    ) {
        let response = rerun_text_search_after_authz_filter(
            state,
            principal,
            space_id,
            query,
            effective_limit,
            include_deleted,
            cursor,
        )
        .await?;
        return Ok(Json(response));
    }

    Ok(Json(DocSearchResponse {
        results: filtered,
        cursor: result.cursor,
        has_more: result.has_more,
        total: result.total,
        mode: "text".to_string(),
    }))
}

async fn resolve_query_embedding(
    state: &DocsState,
    space_id: &str,
) -> Result<(EmbeddingPolicy, Arc<dyn EmbeddingProvider>), (StatusCode, Json<ApiError>)> {
    let (policy, provider, _) = elephant_pipeline::provider_dispatch::ProviderDispatchContext::new(
        state.space_config_repo.clone(),
        space_id.to_owned(),
    )
    .embedding(elephant_types::provider_binding::ModelOperation::QueryEmbedding)
    .await
    .map_err(|_| {
        (
            StatusCode::FORBIDDEN,
            Json(ApiError {
                code: "provider_unapproved".into(),
                message: "No current approved query embedding binding".into(),
                details: None,
            }),
        )
    })?;
    Ok((policy, provider))
}

async fn build_partition_keys(
    storage: &StorageClient,
    policy: &EmbeddingPolicy,
    principal: &AuthPrincipal,
) -> Vec<PartitionKey> {
    let tables = match storage.list_tables().await {
        Ok(tables) => tables,
        Err(err) => {
            warn!("Failed to list embedding partitions: {err}");
            Vec::new()
        }
    };
    let clearances: Vec<_> = principal
        .clearances
        .iter()
        .map(|clearance| (clearance.policy_id.clone(), clearance.max_level))
        .collect();

    discover_accessible_partition_keys(
        &tables,
        policy,
        &clearances,
        "default",
        principal.security_level,
    )
}

const fn semantic_candidate_limit(k: usize) -> usize {
    if k == 0 {
        0
    } else {
        let scaled = k.saturating_mul(SEMANTIC_CANDIDATE_MULTIPLIER);
        if scaled > SEMANTIC_MIN_CANDIDATES {
            scaled
        } else {
            SEMANTIC_MIN_CANDIDATES
        }
    }
}

/// Ingest result returned by the API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestResult {
    /// Durable acceptance receipt, distinct from completed publication.
    pub operation: elephant_types::publication::OperationReceipt,
    /// The document ID.
    pub doc_id: String,
    /// The source ID driving the source-first lifecycle.
    pub source_id: String,
    /// Stable lifecycle state after ingest submission.
    pub lifecycle_status: SourceLifecycleStatus,
    /// Highest successfully achieved ingest mode so far.
    pub current_ingest_mode: Option<IngestMode>,
    /// Enqueued work item ID.
    pub work_item_id: Option<String>,
    /// Whether source-first ingest work was enqueued.
    pub enqueued: bool,
}

pub(super) fn build_manual_source_for_doc(
    doc: &Doc,
) -> Result<(Source, ManualDocTemplate), ApiError> {
    let mut source_base = BaseFields::new(
        RecordId::new_v4(TableName::Source),
        doc.base.space_id.clone(),
        doc.base.created_by.clone(),
    );
    source_base.security = doc.base.security.clone();
    source_base.provenance = doc.base.provenance.clone();
    source_base.subjects.clone_from(&doc.base.subjects);
    source_base.subjects_state = doc.base.subjects_state;

    let template = manual_doc_template_from_doc(doc);

    let mut source = Source::new(
        source_base,
        SourceType::Manual,
        format!("manual-doc:{}", doc.base.id),
    );
    source.external_id = Some(doc.base.id.to_string());
    source.author = Some(doc.base.created_by.clone());
    source.metadata = doc.metadata.clone();
    source
        .set_manual_doc_template(&template)
        .map_err(|e| ApiError::validation(e.to_string()))?;
    source.set_requested_ingest_mode(IngestMode::Graph);

    Ok((source, template))
}

async fn prepare_manual_source_for_doc(
    storage: &StorageClient,
    doc: &Doc,
) -> Result<(Source, ManualDocTemplate), (StatusCode, Json<ApiError>)> {
    let (proposed, template) =
        build_manual_source_for_doc(doc).map_err(|error| (StatusCode::BAD_REQUEST, Json(error)))?;
    let Some(mut source) =
        elephant_storage::source_intake::existing_source_for_manual_document(storage, doc)
            .await
            .map_err(super::source_intake::storage_error)?
    else {
        return Ok((proposed, template));
    };
    source.base.security.clone_from(&proposed.base.security);
    source.base.provenance.clone_from(&proposed.base.provenance);
    source.base.subjects.clone_from(&proposed.base.subjects);
    source.base.subjects_state = proposed.base.subjects_state;
    source.author = proposed.author;
    source.hash = proposed.hash;
    source
        .set_manual_doc_template(&template)
        .map_err(|error| super::source_intake::storage_error(error.into()))?;
    source.set_requested_ingest_mode(IngestMode::Graph);
    Ok((source, template))
}

/// POST /v1/docs/ingest - Ingest a new document.
#[allow(clippy::similar_names, clippy::too_many_lines)]
#[expect(
    clippy::large_futures,
    reason = "Retain the existing dispatch future layout and ownership across the original await"
)]
async fn ingest_doc(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<IngestRequest>,
) -> Result<(StatusCode, Json<IngestResult>), (StatusCode, Json<ApiError>)> {
    ensure_semantic_ingest_ready(state.runtime.as_ref()).await?;
    if req.sync() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(
                "sync doc ingest is not supported; use the asynchronous work item flow".to_string(),
            )),
        ));
    }
    let space_id = require_space_id(&principal)?;
    let intake = req.intake();
    let create_id = if matches!(&req, IngestRequest::Normalized(_)) {
        Some(
            elephant_storage::source_intake::create_document_id(
                &space_id,
                &serde_json::to_value(&req).map_err(|error| {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(ApiError::validation(error.to_string())),
                    )
                })?,
                &intake,
            )
            .map_err(super::source_intake::storage_error)?,
        )
    } else {
        None
    };
    let prepared = req
        .into_doc(&principal)
        .map_err(|error| (StatusCode::BAD_REQUEST, Json(error)))?;
    let mut doc = prepared.doc;
    if let Some(id) = create_id {
        doc.base.id = id;
    }
    doc.base.space_id.clone_from(&space_id);
    if let Some(existing_doc) = find_existing_doc_for_doc(&state.storage, &doc)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?
    {
        if let Err(err) = state
            .authz
            .authorize_record_write(&principal, &existing_doc, "write:doc")
        {
            return Err((
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: err.code,
                    message: err.message,
                    details: None,
                }),
            ));
        }
    } else if let Err(err) = state
        .authz
        .authorize_record_write(&principal, &doc, "write:doc")
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ApiError {
                code: err.code,
                message: err.message,
                details: None,
            }),
        ));
    }

    let (source, _) = prepare_manual_source_for_doc(&state.storage, &doc).await?;
    let (accepted, work_item_id) = accept_intake(
        &state.storage,
        &state.authz,
        &principal,
        source,
        Some(&doc),
        intake,
        &prepared.pending_assets,
    )
    .await?;
    let accepted_doc = accepted.document.ok_or_else(|| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(
                "accepted document input has no document",
            )),
        )
    })?;
    Ok((
        StatusCode::ACCEPTED,
        Json(IngestResult {
            doc_id: accepted_doc.base.id.to_string(),
            source_id: accepted.source.base.id.to_string(),
            lifecycle_status: accepted.source.lifecycle_status,
            current_ingest_mode: accepted.source.current_ingest_mode,
            enqueued: work_item_id.is_some(),
            work_item_id: work_item_id.map(|id| id.to_string()),
            operation: accepted.operation,
        }),
    ))
}

/// GET /v1/docs/{id} - Get document by ID.
async fn get_doc(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Query(query): Query<DocQuery>,
) -> ApiResult<Doc> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Doc).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    tracing::info!(
        "get_doc: space_id={}, id={}, include_deleted={}",
        space_id,
        id,
        query.include_deleted
    );
    let result = if query.include_deleted {
        state.doc_repo.get_with_deleted(&space_id, &rid).await
    } else {
        state.doc_repo.get(&space_id, &rid).await
    };

    match result {
        Ok(Some(doc)) => {
            state
                .authz
                .authorize_record_read(&principal, &doc, "read:doc")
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
            let doc = super::current_read::require(
                Some(&state.storage),
                &state.authz,
                &principal,
                doc,
                "read:doc:metadata",
            )
            .await?;
            Ok(Json(crate::redact_doc(&principal, doc).data))
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id)))),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

/// Retained document replacement input; control fields are not document metadata.
#[derive(Debug, Deserialize)]
pub struct DocWriteRequest {
    /// Complete document proposal.
    #[serde(flatten)]
    pub doc: Doc,
    /// Explicit source revision intent.
    #[serde(default)]
    pub intake: IntakeControl,
}

/// PUT /v1/docs/{id} - Update document.
#[expect(
    clippy::large_futures,
    clippy::significant_drop_tightening,
    reason = "Retain the existing dispatch future layout and ownership across the original await; Retain guard, repository and runtime owners through the original response or state transition scope"
)]
async fn update_doc(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Json(request): Json<DocWriteRequest>,
) -> ApiResult<Doc> {
    ensure_semantic_ingest_ready(state.runtime.as_ref()).await?;
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Doc).map_err(super::source_intake::storage_error)?;
    let mutation =
        elephant_storage::public_mutation::PublicMutation::begin(state.storage.clone(), &space_id)
            .await
            .map_err(super::source_intake::storage_error)?;
    let existing = state
        .doc_repo
        .get(&space_id, &rid)
        .await
        .map_err(super::source_intake::storage_error)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id))))?;
    let doc = request.doc;
    if doc.base.id != rid || doc.base.space_id != space_id {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(
                "document identity differs from selected route",
            )),
        ));
    }
    if existing.source != doc.source {
        return Err((
            StatusCode::CONFLICT,
            Json(ApiError::validation(
                "document source lineage cannot be reassigned",
            )),
        ));
    }
    if existing.source.is_none() {
        let denied = |error: crate::authz::AuthzError| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: error.code,
                    message: error.message,
                    details: None,
                }),
            )
        };
        state
            .authz
            .authorize_record_read(&principal, &existing, "read:doc:metadata")
            .map_err(denied)?;
        state
            .authz
            .authorize_record_write(&principal, &existing, "write:doc")
            .map_err(denied)?;
        state
            .authz
            .authorize_record_read(&principal, &doc, "read:doc:metadata")
            .map_err(denied)?;
        state
            .authz
            .authorize_record_write(&principal, &doc, "write:doc")
            .map_err(denied)?;
        let updated = mutation
            .replace(&existing, doc, false, &principal.subject)
            .await
            .map_err(super::source_intake::storage_error)?;
        return Ok(Json(crate::redact_doc(&principal, updated).data));
    }
    let source = if let Some(link) = &existing.source {
        state
            .source_repo
            .get(&space_id, link.id())
            .await
            .map_err(super::source_intake::storage_error)?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    Json(ApiError::not_found("Source", &link.id().to_string())),
                )
            })?
    } else {
        build_manual_source_for_doc(&doc)
            .map_err(|error| (StatusCode::BAD_REQUEST, Json(error)))?
            .0
    };
    let (accepted, _) = accept_intake(
        &state.storage,
        &state.authz,
        &principal,
        source,
        Some(&doc),
        request.intake,
        &[],
    )
    .await?;
    let doc = accepted.document.ok_or_else(|| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal("accepted input has no document")),
        )
    })?;
    Ok(Json(crate::redact_doc(&principal, doc).data))
}

/// DELETE /v1/docs/{id} - Soft delete document.
async fn delete_doc(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Query(intake): Query<IntakeControl>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<ApiError>)> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Doc).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    let mutation =
        elephant_storage::public_mutation::PublicMutation::begin(state.storage.clone(), &space_id)
            .await
            .map_err(super::source_intake::storage_error)?;
    match state.doc_repo.get_with_deleted(&space_id, &rid).await {
        Ok(Some(existing)) => {
            state
                .authz
                .authorize_record_write(&principal, &existing, "write:doc")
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
                .authorize_record_read(&principal, &existing, "read:doc:metadata")
                .map_err(|error| {
                    (
                        StatusCode::FORBIDDEN,
                        Json(ApiError {
                            code: error.code,
                            message: error.message,
                            details: None,
                        }),
                    )
                })?;
            if let Some(source_link) = &existing.source {
                let source = state
                    .source_repo
                    .get_with_deleted(&space_id, source_link.id())
                    .await
                    .map_err(super::source_intake::storage_error)?
                    .ok_or_else(|| {
                        (
                            StatusCode::NOT_FOUND,
                            Json(ApiError::not_found("Source", &source_link.id().to_string())),
                        )
                    })?;
                let operation = super::source_intake::retract_intake(
                    &state.storage,
                    &state.authz,
                    &principal,
                    &source,
                    intake,
                    Some(&existing),
                )
                .await?;
                return Ok((
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({"operation":operation})),
                ));
            }
            match mutation.delete(&existing, &principal.subject).await {
                Ok(_) => Ok((StatusCode::OK, Json(serde_json::json!({"deleted":true})))),
                Err(error) => Err(super::source_intake::storage_error(error)),
            }
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id)))),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

/// POST /v1/docs/{id}/restore - Restore soft-deleted document.
#[expect(
    clippy::large_futures,
    reason = "Retain the existing dispatch future layout and ownership across the original await"
)]
async fn restore_doc(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
    Query(intake): Query<IntakeControl>,
) -> ApiResult<Doc> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Doc).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;
    let mutation =
        elephant_storage::public_mutation::PublicMutation::begin(state.storage.clone(), &space_id)
            .await
            .map_err(super::source_intake::storage_error)?;
    match state.doc_repo.get_with_deleted(&space_id, &rid).await {
        Ok(Some(existing)) => {
            state
                .authz
                .authorize_record_write(&principal, &existing, "write:doc")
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
            // The response carries the restored record, so read is required too.
            state
                .authz
                .authorize_record_read(&principal, &existing, "read:doc")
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

            if let Some(source_link) = &existing.source {
                let source = state
                    .source_repo
                    .get_with_deleted(&space_id, source_link.id())
                    .await
                    .map_err(super::source_intake::storage_error)?
                    .ok_or_else(|| {
                        (
                            StatusCode::NOT_FOUND,
                            Json(ApiError::not_found("Source", &source_link.id().to_string())),
                        )
                    })?;
                let (accepted, _) = super::source_intake::restore_intake(
                    &state.storage,
                    &state.authz,
                    &principal,
                    source,
                    intake,
                    Some(&existing),
                )
                .await?;
                let doc = accepted.document.ok_or_else(|| {
                    (
                        StatusCode::CONFLICT,
                        Json(ApiError::validation("source has no document")),
                    )
                })?;
                return Ok(Json(crate::redact_doc(&principal, doc).data));
            }
            match mutation.restore(&existing, &principal.subject).await {
                Ok(restored) => Ok(Json(crate::redact_doc(&principal, restored).data)),
                Err(elephant_storage::StorageError::Conflict(code)) => {
                    crate::public_error::log_conflict(&code);
                    Err((
                        StatusCode::CONFLICT,
                        Json(ApiError {
                            code: "CONFLICT".to_string(),
                            message: "record changed since it was authorized; retry".to_string(),
                            details: None,
                        }),
                    ))
                }
                Err(error) => Err(super::source_intake::storage_error(error)),
            }
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id)))),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

/// GET /v1/docs/collections - Get distinct collections.
async fn get_collections(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
) -> ApiResult<Vec<String>> {
    let space_id = require_space_id(&principal)?;
    match state
        .doc_repo
        .get_distinct_collections_for_space(&space_id)
        .await
    {
        Ok(collections) => Ok(Json(collections)),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

/// POST /v1/docs/batch - Batch create/update documents.
/// Accepted documents and their original operation receipts in matching order.
#[derive(Debug, Serialize, Deserialize)]
pub struct BatchDocIntakeResponse {
    pub succeeded: Vec<Doc>,
    pub operations: Vec<elephant_types::publication::OperationReceipt>,
    pub failed: Vec<BatchError>,
}

#[expect(
    clippy::large_futures,
    reason = "Retain the existing dispatch future layout and ownership across the original await"
)]
async fn batch_docs(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<BatchRequest<BatchDocItem>>,
) -> ApiResult<BatchDocIntakeResponse> {
    ensure_semantic_ingest_ready(state.runtime.as_ref()).await?;
    let space_id = require_space_id(&principal)?;
    let mut succeeded = Vec::new();
    let mut operations = Vec::new();
    let mut failed = Vec::new();

    for (index, item) in req.items.into_iter().enumerate() {
        let intake = match &item {
            BatchDocItem::Normalized(item) => item.intake.clone(),
            BatchDocItem::Legacy(_) => IntakeControl::default(),
        };
        let create_id = if matches!(&item, BatchDocItem::Normalized(_)) {
            Some(
                elephant_storage::source_intake::create_document_id(
                    &space_id,
                    &serde_json::to_value(&item).map_err(|error| {
                        (
                            StatusCode::BAD_REQUEST,
                            Json(ApiError::validation(error.to_string())),
                        )
                    })?,
                    &intake,
                )
                .map_err(super::source_intake::storage_error)?,
            )
        } else {
            None
        };
        let prepared = match item.into_doc(&principal) {
            Ok(doc) => doc,
            Err(error) => {
                failed.push(BatchError {
                    index,
                    error: error.message,
                });
                continue;
            }
        };
        let mut doc = prepared.doc;
        if let Some(id) = create_id {
            doc.base.id = id;
        }
        doc.base.space_id = space_id.clone();

        let result = async {
            let (source, _) = prepare_manual_source_for_doc(&state.storage, &doc).await?;
            let (accepted, _) = accept_intake(
                &state.storage,
                &state.authz,
                &principal,
                source,
                Some(&doc),
                intake,
                &prepared.pending_assets,
            )
            .await?;
            let operation = accepted.operation;
            accepted
                .document
                .map(|doc| (doc, operation))
                .ok_or_else(|| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiError::internal("accepted input has no document")),
                    )
                })
        }
        .await;
        match result {
            Ok((doc, operation)) => {
                succeeded.push(crate::redact_doc(&principal, doc).data);
                operations.push(operation);
            }
            Err(failure)
                if failure.0 == StatusCode::SERVICE_UNAVAILABLE
                    && failure.1 .0.code == "NOT_READY" =>
            {
                return Err(failure)
            }
            Err((_, error)) => failed.push(BatchError {
                index,
                error: error.0.message,
            }),
        }
    }

    Ok(Json(BatchDocIntakeResponse {
        succeeded,
        operations,
        failed,
    }))
}

/// GET /v1/docs/{id}/chunks - Get document nodes (structural chunks).
async fn get_doc_chunks(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<Vec<DocNode>> {
    let space_id = require_space_id(&principal)?;
    let rid = parse_id(&id, TableName::Doc).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;

    // Verify doc exists in caller's space and authorize
    let doc = state
        .doc_repo
        .get(&space_id, &rid)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id))))?;

    state
        .authz
        .authorize_record_read(&principal, &doc, "read:doc:raw")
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

    // Get nodes via revision for this doc
    let revisions = state.revision_repo.find_by_doc(&rid).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )
    })?;
    let Some(revision) = revisions.first() else {
        return Ok(Json(vec![]));
    };
    if revision.doc.id() != &rid || revision.base.space_id != space_id {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ApiError::not_found("Doc revision", &id)),
        ));
    }
    state
        .authz
        .authorize_record_read(&principal, revision, "read:doc:raw")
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
    match state.node_repo.find_by_revision(&revision.base.id).await {
        Ok(nodes) => Ok(Json(
            super::current_read::filter(
                Some(&state.storage),
                &state.authz,
                &principal,
                nodes
                    .into_iter()
                    .filter(|node| {
                        node.base.space_id == space_id && node.revision.id() == &revision.base.id
                    })
                    .collect(),
                "read:doc:raw",
            )
            .await?,
        )),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(e.to_string())),
        )),
    }
}

#[expect(
    clippy::result_large_err,
    reason = "Retain the shared status and public JSON error representation at the route boundary"
)]
fn authorize_pipeline_status_record(
    authz: &AuthzState,
    principal: &AuthPrincipal,
    record: &impl elephant_types::records::HasSecurity,
) -> Result<(), (StatusCode, Json<ApiError>)> {
    // Aggregate diagnostics require the same metadata scope as the document,
    // while each contributing record keeps its own classification and subjects.
    authz
        .authorize_record_read(principal, record, "read:doc")
        .map_err(|error| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError {
                    code: error.code,
                    message: error.message,
                    details: None,
                }),
            )
        })
}

/// GET /v1/docs/{id}/pipeline-status - Get document pipeline status.
#[allow(clippy::too_many_lines)]
async fn get_doc_pipeline_status(
    State(state): State<Arc<DocsState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Path(id): Path<String>,
) -> ApiResult<DocPipelineStatus> {
    let space_id = require_space_id(&principal)?;
    let doc_id = parse_id(&id, TableName::Doc).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiError::validation(e.to_string())),
        )
    })?;

    // Verify doc exists
    let doc = state
        .doc_repo
        .get(&space_id, &doc_id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?
        .ok_or_else(|| (StatusCode::NOT_FOUND, Json(ApiError::not_found("Doc", &id))))?;

    state
        .authz
        .authorize_record_read(&principal, &doc, "read:doc")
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

    let revisions = state
        .revision_repo
        .find_by_doc(&doc_id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?;
    let selected_revision = revisions
        .iter()
        .find(|rev| rev.status == elephant_types::records::doc_revision::RevisionStatus::Active)
        .or_else(|| revisions.first());
    let (chunks_total, chunks_embedded, revision, nodes) = if let Some(revision) = selected_revision
    {
        if revision.base.space_id != space_id
            || revision.doc.id() != &doc_id
            || revision.base.deleted_at.is_some()
        {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ApiError::not_found("Doc revision", &id)),
            ));
        }
        authorize_pipeline_status_record(&state.authz, &principal, revision)?;
        let nodes = state
            .node_repo
            .find_by_revision(&revision.base.id)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal(e.to_string())),
                )
            })?;
        let nodes: Vec<_> = nodes
            .into_iter()
            .filter(|node| {
                node.base.space_id == space_id
                    && node.revision.id() == &revision.base.id
                    && node.base.deleted_at.is_none()
                    && authorize_pipeline_status_record(&state.authz, &principal, node).is_ok()
            })
            .collect();
        let embeddable: Vec<_> = nodes
            .iter()
            .filter(|n| {
                matches!(
                    n.role,
                    elephant_types::records::doc_node::NodeRole::Chunk
                        | elephant_types::records::doc_node::NodeRole::Paragraph
                        | elephant_types::records::doc_node::NodeRole::Summary
                )
            })
            .collect();
        (
            embeddable.len(),
            embeddable
                .iter()
                .filter(|n| n.embedding_model.is_some())
                .count(),
            Some(revision.base.id.clone()),
            nodes,
        )
    } else {
        (0, 0, None, Vec::new())
    };

    let mut status = DocPipelineStatus {
        doc_id: doc_id.clone(),
        chunks: ChunkStatus {
            total: chunks_total,
            embedded: chunks_embedded,
        },
        revision: None,
        nodes_count: 0,
        extraction_state: ExtractionState::NotTriggered,
        assertions_count: 0,
        entities_created: 0,
        extraction_guidance: None,
    };

    let space_config = state
        .space_config_repo
        .get_by_space_id(&space_id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?;
    let source = if let Some(source_link) = &doc.source {
        state
            .source_repo
            .get(&space_id, source_link.id())
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal(e.to_string())),
                )
            })?
    } else {
        None
    };
    if let Some(config) = &space_config {
        authorize_pipeline_status_record(&state.authz, &principal, config)?;
    }
    if let Some(source) = &source {
        authorize_pipeline_status_record(&state.authz, &principal, source)?;
    }
    status.extraction_guidance = Some(resolve_extraction_guidance_status(
        space_config.as_ref(),
        Some(&doc),
        source.as_ref(),
    ));

    status.revision.clone_from(&revision);

    if let Some(revision_id) = &revision {
        status.nodes_count = nodes.len();

        // Assertions
        let assertions = state
            .assertion_repo
            .find_by_revision(&space_id, revision_id, 5000)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiError::internal(e.to_string())),
                )
            })?;
        let assertions: Vec<_> = assertions
            .into_iter()
            .filter(|assertion| {
                assertion.base.space_id == space_id
                    && assertion.evidence.revision.id() == revision_id
                    && assertion.base.deleted_at.is_none()
                    && authorize_pipeline_status_record(&state.authz, &principal, assertion).is_ok()
            })
            .collect();
        status.assertions_count = assertions.len();

        // Count unique entities
        let mut entities: std::collections::HashSet<RecordId> = std::collections::HashSet::new();
        for assertion in &assertions {
            if let Some(link) = &assertion.subject_entity {
                entities.insert(link.id().clone());
            }
            if let Some(link) = &assertion.object_entity {
                entities.insert(link.id().clone());
            }
        }
        let entity_repo = elephant_storage::EntityRepository::new(state.storage.clone());
        for entity_id in entities {
            if let Some(entity) = entity_repo
                .get(&space_id, &entity_id)
                .await
                .map_err(super::source_intake::storage_error)?
            {
                if authorize_pipeline_status_record(&state.authz, &principal, &entity).is_ok() {
                    status.entities_created += 1;
                }
            }
        }
    }

    // Extraction state from work items
    let work_items = state
        .work_item_repo
        .find_document_work(
            &space_id,
            &doc_id.to_string(),
            status.revision.as_ref().map(ToString::to_string).as_deref(),
            doc.source
                .as_ref()
                .map(|source| source.id().to_string())
                .as_deref(),
        )
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiError::internal(e.to_string())),
            )
        })?;
    let revision_str = status.revision.as_ref().map(ToString::to_string);
    let doc_id_str = doc_id.to_string();
    let source_id_str = doc.source.as_ref().map(|source| source.id().to_string());
    let relevant_statuses: Vec<WorkItemStatus> = work_items
        .into_iter()
        .filter(|item| {
            item.base.space_id == space_id
                && item.base.deleted_at.is_none()
                && authorize_pipeline_status_record(&state.authz, &principal, item).is_ok()
        })
        .filter(|item| {
            revision_str
                .as_deref()
                .is_some_and(|value| work_item_matches_revision(item, value))
                || work_item_matches_doc_render(item, &doc_id_str, &doc.rendition_key)
                || source_id_str
                    .as_deref()
                    .is_some_and(|value| work_item_matches_source_lifecycle(item, value))
        })
        .map(|item| item.status)
        .collect();

    status.extraction_state = derive_extraction_state(status.assertions_count, &relevant_statuses);
    if graph_ingest_is_still_pending(source.as_ref(), status.assertions_count) {
        status.extraction_state = match status.extraction_state {
            ExtractionState::Failed | ExtractionState::Running => status.extraction_state,
            _ => ExtractionState::Pending,
        };
    }

    Ok(Json(status))
}

/// Returns document routes.
pub fn doc_routes() -> Router<Arc<DocsState>> {
    Router::new()
        .route("/v1/docs/search", post(search_docs))
        .route("/v1/docs/ingest", post(ingest_doc))
        .route("/v1/docs/collections", get(get_collections))
        .route("/v1/docs/batch", post(batch_docs))
        .route("/v1/docs/{id}", get(get_doc))
        .route("/v1/docs/{id}", put(update_doc))
        .route("/v1/docs/{id}", delete(delete_doc))
        .route("/v1/docs/{id}/restore", post(restore_doc))
        .route("/v1/docs/{id}/chunks", get(get_doc_chunks))
        .route(
            "/v1/docs/{id}/revisions/{revision_id}",
            get(super::doc_revisions::get_doc_revision),
        )
        .route(
            "/v1/docs/{id}/pipeline-status",
            get(get_doc_pipeline_status),
        )
}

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
        clippy::cognitive_complexity,
        clippy::large_futures
    )]
    use super::*;
    use crate::auth::Principal as ApiPrincipal;
    use crate::authz::AuthzService;
    use elephant_policy::Clearance;
    use elephant_types::records::base::BaseFields;
    use elephant_types::records::work::WorkItem;
    use elephant_types::RecordId;
    use std::collections::HashSet;
    use std::str::FromStr;
    use std::sync::Arc;

    fn make_work_item(kind: &str, status: WorkItemStatus, payload: serde_json::Value) -> WorkItem {
        WorkItem {
            base: BaseFields::new(
                RecordId::new_v4(TableName::WorkItem),
                "test".to_string(),
                "tester".to_string(),
            ),
            kind: kind.to_string(),
            payload,
            status,
            priority: 0,
            idempotency_key: format!("{kind}:test"),
            attempts: 0,
            lease_expires_at: None,
            leased_by: None,
            run_after: None,
            last_error: None,
        }
    }

    async fn intake_test_storage() -> StorageClient {
        let storage = StorageClient::new_embedded()
            .await
            .expect("embedded storage");
        elephant_storage::SpaceConfigRepository::new(storage.clone())
            .create(elephant_types::records::SpaceConfig {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::SpaceConfig),
                    "default".into(),
                    "fixture".into(),
                ),
                embedding_provider: "fake".into(),
                embedding_model: "fixture".into(),
                embedding_dims: 8,
                processing: None,
                purpose: None,
                skill: None,
            })
            .await
            .expect("named space");
        storage
    }

    #[test]
    fn test_ingest_request_defaults() {
        let json = r#"{
            "title": "test",
            "text": "test"
        }"#;
        let req: IngestRequest = serde_json::from_str(json).expect("deserialize ingest request");
        match req {
            IngestRequest::Normalized(req) => {
                assert_eq!(req.title, "test");
                assert!(!req.sync);
            }
            IngestRequest::Legacy(_) => panic!("expected normalized ingest request"),
        }
    }

    #[test]
    fn test_ingest_request_legacy_shape_still_deserializes() {
        let json = r#"{
            "doc": {
                "id": "doc:00000000-0000-0000-0000-000000000000",
                "space_id": "test",
                "created_at": "2023-01-01T00:00:00Z",
                "updated_at": "2023-01-01T00:00:00Z",
                "created_by": "test",
                "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
                "provenance": {"sources": [], "chain": []},
                "subjects_state": "complete",
                "title": "test",
                "text": "test",
                "rendition_key": "test"
            }
        }"#;
        let req: IngestRequest = serde_json::from_str(json).expect("deserialize ingest request");
        match req {
            IngestRequest::Legacy(req) => assert_eq!(req.doc.title, "test"),
            IngestRequest::Normalized(_) => panic!("expected legacy ingest request"),
        }
    }

    #[test]
    fn test_ingest_request_rejects_mixed_legacy_and_normalized_fields() {
        let json = r#"{
            "title": "test",
            "text": "test",
            "doc": {
                "id": "doc:00000000-0000-0000-0000-000000000000",
                "space_id": "test",
                "created_at": "2023-01-01T00:00:00Z",
                "updated_at": "2023-01-01T00:00:00Z",
                "created_by": "test",
                "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
                "provenance": {"sources": [], "chain": []},
                "subjects_state": "complete",
                "title": "legacy",
                "text": "legacy",
                "rendition_key": "legacy"
            }
        }"#;

        let decoded: Result<IngestRequest, _> = serde_json::from_str(json);
        assert!(decoded.is_err(), "mixed request shapes should be rejected");
    }

    #[test]
    fn test_doc_search_request_defaults() {
        let json = r"{}";
        let req: DocSearchRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(req.limit, 50);
        assert!(!req.include_deleted);
    }

    fn make_api_principal(space_id: &str, scopes: &[&str]) -> ApiPrincipal {
        ApiPrincipal {
            subject: "tester".to_string(),
            space_id: Some(space_id.to_string()),
            spaces: None,
            scopes: scopes.iter().map(|scope| (*scope).to_string()).collect(),
            security_level: 0,
            security_labels: Vec::new(),
            clearances: vec![Clearance {
                policy_id: "default".to_string(),
                max_level: 0,
                labels: HashSet::new(),
                handling_allow: HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: Vec::new(),
            bypass_abac: false,
        }
    }

    fn legacy_ingest_request(doc: Doc, collection: Option<&str>, sync: bool) -> IngestRequest {
        IngestRequest::Legacy(Box::new(LegacyIngestRequest {
            intake: IntakeControl::default(),
            doc,
            collection: collection.map(std::borrow::ToOwned::to_owned),
            sync,
        }))
    }

    fn normalized_ingest_request(
        title: &str,
        text: Option<&str>,
        media: Vec<DocMediaInput>,
        collection: Option<&str>,
        sync: bool,
    ) -> IngestRequest {
        IngestRequest::Normalized(Box::new(NormalizedIngestRequest {
            intake: IntakeControl::default(),
            title: title.to_string(),
            text: text.map(std::borrow::ToOwned::to_owned),
            media,
            collection: collection.map(std::borrow::ToOwned::to_owned),
            metadata: None,
            rendition_key: None,
            extraction_guidance: ExtractionGuidanceInput::default(),
            sync,
        }))
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_authorize_doc_search_requires_read_scope() {
        let storage = StorageClient::new_embedded()
            .await
            .expect("embedded storage");
        let state = DocsState::new(&storage, Arc::new(AuthzService::new()));

        let err = authorize_doc_search(&state, &make_api_principal("default", &[]), "default")
            .expect_err("missing read:doc should be denied");
        assert_eq!(err.0, StatusCode::FORBIDDEN);
        let body = (err.1).0;
        assert_eq!(body.code, "ACCESS_DENIED");
    }

    #[tokio::test]
    async fn test_authorize_doc_search_allows_read_scope() {
        let storage = StorageClient::new_embedded()
            .await
            .expect("embedded storage");
        let state = DocsState::new(&storage, Arc::new(AuthzService::new()));

        authorize_doc_search(
            &state,
            &make_api_principal("default", &["read:doc"]),
            "default",
        )
        .expect("read:doc should be allowed");
    }

    #[tokio::test]
    async fn test_authorize_doc_search_allows_metadata_scope() {
        let storage = StorageClient::new_embedded()
            .await
            .expect("embedded storage");
        let state = DocsState::new(&storage, Arc::new(AuthzService::new()));

        authorize_doc_search(
            &state,
            &make_api_principal("default", &["read:doc:metadata"]),
            "default",
        )
        .expect("read:doc:metadata should be allowed");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_persists_doc_before_returning() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &["write:doc", "write:source", "read:doc", "read:source"],
        );
        let doc_id = RecordId::new_v4(TableName::Doc);
        let mut doc = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Persist me".to_string(),
            text: "Immediate doc visibility".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "persist-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        doc.base.security = elephant_types::records::base::Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        };

        let (status, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect("ingest doc");

        assert_eq!(status, StatusCode::ACCEPTED);
        let persisted = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&result.doc_id).expect("accepted doc id"),
            )
            .await
            .expect("load doc")
            .expect("persisted doc");
        assert_eq!(persisted.base.id.to_string(), result.doc_id);
        assert_eq!(
            persisted.source.as_ref().map(|link| link.id().to_string()),
            Some(result.source_id)
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_preserves_doc_author_on_created_source() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &["write:doc", "write:source", "read:doc", "read:source"],
        );
        let doc_id = RecordId::new_v4(TableName::Doc);
        let doc = Doc {
            base: BaseFields::new(doc_id, "default".to_string(), "original-author".to_string()),
            title: "Delegated ingest".to_string(),
            text: "Body".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "persist-doc".to_string(),
            metadata: serde_json::json!({}),
        };

        let (_, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect("ingest doc");

        let source_id = RecordId::from_str(&result.source_id).expect("parse source id");
        let source = state
            .source_repo
            .get("default", &source_id)
            .await
            .expect("load source")
            .expect("persisted source");
        assert_eq!(source.base.created_by, "original-author");
        assert_eq!(source.author.as_deref(), Some("original-author"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_restore_doc_requires_read_authorization() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let doc_id = RecordId::new_v4(TableName::Doc);
        let doc = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Private Fixture".to_string(),
            text: "secret body".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "private-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        state.doc_repo.create(doc).await.expect("create doc");
        state
            .doc_repo
            .delete("default", &doc_id)
            .await
            .expect("soft-delete doc");

        // Write scope alone: refused, and nothing changes.
        let denied = restore_doc(
            State(state.clone()),
            axum::Extension(make_api_principal("default", &["write:doc"])),
            Path(doc_id.to_string()),
            Query(IntakeControl::default()),
        )
        .await;
        assert_eq!(
            denied.as_ref().err().map(|(status, _)| *status),
            Some(StatusCode::FORBIDDEN)
        );
        if let Err((_, Json(error))) = &denied {
            assert!(!error.message.contains("secret body"));
        }
        let stored = state
            .doc_repo
            .get_with_deleted("default", &doc_id)
            .await
            .expect("load doc")
            .expect("doc exists");
        assert!(stored.base.deleted_at.is_some());

        // Positive control: the same principal with read restores it.
        let allowed = restore_doc(
            State(state.clone()),
            axum::Extension(make_api_principal("default", &["write:doc", "read:doc"])),
            Path(doc_id.to_string()),
            Query(IntakeControl::default()),
        )
        .await;
        assert!(allowed.is_ok());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_creates_evidence_without_reviving_old_tombstone() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &["write:doc", "write:source", "read:doc", "read:source"],
        );
        let doc_id = RecordId::new_v4(TableName::Doc);

        let existing = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Existing".to_string(),
            text: "Deleted doc".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "existing-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        state
            .doc_repo
            .create(existing)
            .await
            .expect("create conflicting doc");
        state
            .doc_repo
            .delete("default", &doc_id)
            .await
            .expect("soft-delete conflicting doc");

        let mut doc = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Persist me".to_string(),
            text: "This will conflict with deleted doc".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "persist-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        doc.base.security = elephant_types::records::base::Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        };

        let (status, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect("ingest doc should restore deleted doc");

        assert_eq!(status, StatusCode::ACCEPTED);
        let restored = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&result.doc_id).expect("parse doc id"),
            )
            .await
            .expect("load doc")
            .expect("restored doc");
        assert_ne!(restored.base.id, doc_id);
        assert!(state
            .doc_repo
            .get_with_deleted("default", &doc_id)
            .await
            .unwrap()
            .unwrap()
            .base
            .deleted_at
            .is_some());
        assert_eq!(restored.title, "Persist me");
        assert!(restored.base.deleted_at.is_none());
        let sources = state
            .source_repo
            .list("default", 10, None)
            .await
            .expect("list sources");
        assert_eq!(sources.len(), 1);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_reuses_existing_source_for_same_doc_id() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );
        let doc_id = RecordId::new_v4(TableName::Doc);

        let mut doc = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Original".to_string(),
            text: "Original body".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "persist-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        doc.base.security = elephant_types::records::base::Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        };

        let (_, Json(first_result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal.clone()),
            Json(legacy_ingest_request(doc.clone(), None, false)),
        )
        .await
        .expect("first ingest");

        let source_id = RecordId::from_str(&first_result.source_id).expect("source id");
        doc.title = "Updated".to_string();
        doc.text = "Updated body".to_string();
        doc.metadata = serde_json::json!({"revision": 2});
        doc.base.security.level = 0;

        let (_, Json(second_result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(IngestRequest::Legacy(Box::new(LegacyIngestRequest {
                doc,
                collection: None,
                sync: false,
                intake: IntakeControl {
                    revision_id: Some("v2".into()),
                    idempotency_key: Some("v2".into()),
                    expected_generation: Some(first_result.operation.source_generation.clone()),
                    decision: None,
                },
            }))),
        )
        .await
        .expect("second ingest");

        assert_eq!(first_result.source_id, second_result.source_id);
        assert_ne!(first_result.doc_id, second_result.doc_id);
        let old = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&first_result.doc_id).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.text, "Original body");
        assert_eq!(
            second_result.lifecycle_status,
            SourceLifecycleStatus::Discovered
        );
        assert_eq!(second_result.current_ingest_mode, None);
        let persisted = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&second_result.doc_id).expect("new evidence"),
            )
            .await
            .expect("load doc")
            .expect("persisted doc");
        assert_eq!(persisted.title, "Updated");
        assert_eq!(persisted.base.security.level, 0);
        assert_eq!(
            persisted.source.as_ref().map(|link| link.id().to_string()),
            Some(first_result.source_id.clone())
        );

        let persisted_source = state
            .source_repo
            .get("default", &source_id)
            .await
            .expect("reload source")
            .expect("source");
        assert_eq!(persisted_source.base.security.level, 0);
        assert_eq!(
            persisted_source.lifecycle_status,
            SourceLifecycleStatus::Discovered
        );
        assert_eq!(persisted_source.current_ingest_mode, None);

        let sources = state
            .source_repo
            .list("default", 10, None)
            .await
            .expect("list sources");
        assert_eq!(sources.len(), 1);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_batch_docs_preserves_doc_surface_authorization() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let first_doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Batch One".to_string(),
            text: "Batch body one".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "batch-one".to_string(),
            metadata: serde_json::json!({}),
        };
        let second_doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Batch Two".to_string(),
            text: "Batch body two".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "batch-two".to_string(),
            metadata: serde_json::json!({}),
        };

        let Json(response) = batch_docs(
            State(state.clone()),
            axum::Extension(principal),
            Json(BatchRequest {
                items: vec![
                    BatchDocItem::Legacy(Box::new(first_doc)),
                    BatchDocItem::Legacy(Box::new(second_doc)),
                ],
                atomic: false,
            }),
        )
        .await
        .expect("batch ingest");

        assert_eq!(response.failed.len(), 0);
        assert_eq!(response.succeeded.len(), 2);
        assert!(response.succeeded.iter().all(|doc| doc.source.is_some()));

        let sources = state
            .source_repo
            .list("default", 10, None)
            .await
            .expect("list sources");
        assert_eq!(sources.len(), 2, "batch docs should stage sources");

        let work_items = state
            .work_item_repo
            .list("default", 10, None)
            .await
            .expect("list work items");
        assert!(
            work_items
                .iter()
                .all(|item| item.kind == TRIAGE_SOURCE_KIND),
            "batch docs should enqueue only source-first triage work items",
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_accepts_normalized_media_request_shape() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let (status, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(normalized_ingest_request(
                "Observed frame",
                Some("Operator sidecar"),
                vec![DocMediaInput {
                    kind: DocMediaKind::Image,
                    media_type: "image/jpeg".to_string(),
                    inline_base64: Some(BASE64_STANDARD.encode([0_u8, 1, 2, 3])),
                    path: None,
                    uri: None,
                    duration_ms: None,
                }],
                Some("frames"),
                false,
            )),
        )
        .await
        .expect("normalized ingest");

        assert_eq!(status, StatusCode::ACCEPTED);
        let persisted = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&result.doc_id).expect("parse doc id"),
            )
            .await
            .expect("load doc")
            .expect("persisted doc");
        assert_eq!(persisted.title, "Observed frame");
        assert_eq!(persisted.text, "");
        assert_eq!(persisted.sidecar_text.as_deref(), Some("Operator sidecar"));
        assert_eq!(persisted.media_attachments.len(), 1);
        assert_eq!(
            persisted.metadata.get("collection"),
            Some(&serde_json::Value::String("frames".to_string()))
        );
        assert_eq!(
            persisted.metadata.get("content_type"),
            Some(&serde_json::Value::String("image/jpeg".to_string()))
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_zero_duration_inline_video() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(normalized_ingest_request(
                "Observed clip",
                Some("Operator sidecar"),
                vec![DocMediaInput {
                    kind: DocMediaKind::Video,
                    media_type: "video/mp4".to_string(),
                    inline_base64: Some(BASE64_STANDARD.encode(b"not-a-real-video")),
                    path: None,
                    uri: None,
                    duration_ms: Some(0),
                }],
                Some("clips"),
                false,
            )),
        )
        .await
        .expect_err("zero-duration inline video should be rejected");

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err
            .1
            .message
            .contains("duration_ms must be a positive integer"));
    }

    #[tokio::test]
    async fn test_ingest_doc_rolls_back_media_assets_when_authorization_fails() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal("default", &["write:source"]);

        let err = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(normalized_ingest_request(
                "Observed frame",
                Some("Operator sidecar"),
                vec![DocMediaInput {
                    kind: DocMediaKind::Image,
                    media_type: "image/jpeg".to_string(),
                    inline_base64: Some(BASE64_STANDARD.encode([0_u8, 1, 2, 3])),
                    path: None,
                    uri: None,
                    duration_ms: None,
                }],
                Some("frames"),
                false,
            )),
        )
        .await
        .expect_err("missing write:doc should reject normalized media ingest");

        assert_eq!(err.0, StatusCode::FORBIDDEN);

        let assets = MediaAssetRepository::new(state.storage.clone())
            .list("default", 10, None)
            .await
            .expect("list media assets");
        assert!(
            assets.is_empty(),
            "rejected media ingest should not leak orphaned media assets"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_batch_docs_accepts_normalized_request_shape() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:doc:raw",
                "read:source",
            ],
        );

        let Json(response) = batch_docs(
            State(state.clone()),
            axum::Extension(principal),
            Json(BatchRequest {
                items: vec![
                    BatchDocItem::Normalized(Box::new(NormalizedBatchDocItem {
                        intake: IntakeControl::default(),
                        title: "Frame A".to_string(),
                        text: Some("Observed terminal".to_string()),
                        media: vec![DocMediaInput {
                            kind: DocMediaKind::Image,
                            media_type: "image/png".to_string(),
                            inline_base64: Some(BASE64_STANDARD.encode([0_u8, 1, 2, 3])),
                            path: None,
                            uri: None,
                            duration_ms: None,
                        }],
                        collection: Some("frames".to_string()),
                        metadata: None,
                        rendition_key: None,
                        extraction_guidance: ExtractionGuidanceInput::default(),
                    })),
                    BatchDocItem::Normalized(Box::new(NormalizedBatchDocItem {
                        intake: IntakeControl::default(),
                        title: "Transcript".to_string(),
                        text: Some("plain text doc".to_string()),
                        media: Vec::new(),
                        collection: None,
                        metadata: None,
                        rendition_key: None,
                        extraction_guidance: ExtractionGuidanceInput::default(),
                    })),
                ],
                atomic: false,
            }),
        )
        .await
        .expect("batch ingest");

        assert!(response.failed.is_empty());
        assert_eq!(response.succeeded.len(), 2);
        assert_eq!(
            response.succeeded[0].sidecar_text.as_deref(),
            Some("Observed terminal")
        );
        assert!(
            response.succeeded[0].source.is_some(),
            "media-backed batch docs should stage a source-first ingest"
        );
        assert!(
            response.succeeded[1].source.is_some(),
            "text-only batch docs should also stage a source-first ingest",
        );

        let work_items = state
            .work_item_repo
            .list("default", 10, None)
            .await
            .expect("list work items");
        let triage_count = work_items
            .iter()
            .filter(|item| item.kind == TRIAGE_SOURCE_KIND)
            .count();
        assert!(
            triage_count >= 2,
            "batch ingest should enqueue triage_source work for both items"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_legacy_batch_docs_use_source_first_doc_surface() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let legacy_doc = Doc {
            base: BaseFieldsBuilder::new("default")
                .for_table(TableName::Doc)
                .created_by("tester")
                .build(),
            title: "Legacy batch".to_string(),
            text: "legacy batch text".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "legacy-batch-direct".to_string(),
            metadata: serde_json::json!({}),
        };

        let Json(response) = batch_docs(
            State(state.clone()),
            axum::Extension(principal),
            Json(BatchRequest {
                items: vec![BatchDocItem::Legacy(Box::new(legacy_doc))],
                atomic: false,
            }),
        )
        .await
        .expect("legacy batch ingest");

        assert!(response.failed.is_empty());
        assert_eq!(response.succeeded.len(), 1);
        assert!(
            response.succeeded[0].source.is_some(),
            "legacy batch docs should now flow through the source-first doc surface"
        );

        let work_items = state
            .work_item_repo
            .list("default", 10, None)
            .await
            .expect("list work items");
        assert!(
            work_items
                .iter()
                .any(|item| item.kind == TRIAGE_SOURCE_KIND),
            "legacy batch docs should enqueue triage_source work"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_text_only_batch_docs_enqueue_triage_with_explicit_intake_scopes() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let Json(response) = batch_docs(
            State(state.clone()),
            axum::Extension(principal),
            Json(BatchRequest {
                items: vec![BatchDocItem::Normalized(Box::new(NormalizedBatchDocItem {
                    intake: IntakeControl::default(),
                    title: "Plain batch doc".to_string(),
                    text: Some("plain batch text".to_string()),
                    media: Vec::new(),
                    collection: Some("notes".to_string()),
                    metadata: None,
                    rendition_key: Some("plain-batch".to_string()),
                    extraction_guidance: ExtractionGuidanceInput::default(),
                }))],
                atomic: false,
            }),
        )
        .await
        .expect("batch ingest");

        assert!(response.failed.is_empty());
        assert_eq!(response.succeeded.len(), 1);
        assert!(
            response.succeeded[0].source.is_some(),
            "text-only batch docs should still use the source-first doc surface"
        );

        let work_items = state
            .work_item_repo
            .list("default", 10, None)
            .await
            .expect("list work items");
        assert!(
            work_items
                .iter()
                .any(|item| item.kind == TRIAGE_SOURCE_KIND),
            "text-only batch docs should enqueue triage_source work"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_legacy_ingest_doc_preserves_top_level_collection() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let doc = Doc {
            base: BaseFieldsBuilder::new("default")
                .for_table(TableName::Doc)
                .created_by("tester")
                .build(),
            title: "Legacy doc".to_string(),
            text: "legacy text".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "legacy-collection".to_string(),
            metadata: serde_json::json!({"existing":"value"}),
        };

        let (_, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, Some("legacy-frames"), false)),
        )
        .await
        .expect("legacy ingest");

        let persisted = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&result.doc_id).expect("parse doc id"),
            )
            .await
            .expect("load doc")
            .expect("persisted doc");
        assert_eq!(
            persisted.metadata.get("collection"),
            Some(&serde_json::Value::String("legacy-frames".to_string()))
        );
        assert_eq!(
            persisted.metadata.get("existing"),
            Some(&serde_json::Value::String("value".to_string()))
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_legacy_ingest_doc_preserves_scalar_metadata_when_merging_collection() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let doc = Doc {
            base: BaseFieldsBuilder::new("default")
                .for_table(TableName::Doc)
                .created_by("tester")
                .build(),
            title: "Legacy scalar metadata".to_string(),
            text: "legacy text".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "legacy-scalar-metadata".to_string(),
            metadata: serde_json::Value::String("raw-tag".to_string()),
        };

        let (_, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, Some("legacy-frames"), false)),
        )
        .await
        .expect("legacy ingest");

        let persisted = state
            .doc_repo
            .get(
                "default",
                &RecordId::from_str(&result.doc_id).expect("parse doc id"),
            )
            .await
            .expect("load doc")
            .expect("persisted doc");
        assert_eq!(
            persisted.metadata.get("collection"),
            Some(&serde_json::Value::String("legacy-frames".to_string()))
        );
        assert_eq!(
            persisted.metadata.get("_legacy_metadata"),
            Some(&serde_json::Value::String("raw-tag".to_string()))
        );
    }

    #[tokio::test]
    async fn test_get_doc_pipeline_status_reports_pending_when_triage_source_is_runnable() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &["write:doc", "write:source", "read:doc", "read:source"],
        );

        let (_, Json(result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal.clone()),
            Json(normalized_ingest_request(
                "Observed frame",
                Some("Operator sidecar"),
                vec![DocMediaInput {
                    kind: DocMediaKind::Image,
                    media_type: "image/jpeg".to_string(),
                    inline_base64: Some(BASE64_STANDARD.encode([0_u8, 1, 2, 3])),
                    path: None,
                    uri: None,
                    duration_ms: None,
                }],
                Some("frames"),
                false,
            )),
        )
        .await
        .expect("ingest doc");

        let Json(status) = get_doc_pipeline_status(
            State(state),
            axum::Extension(principal),
            Path(result.doc_id),
        )
        .await
        .expect("pipeline status");

        assert_eq!(status.extraction_state, ExtractionState::Pending);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_path_or_uri_media_transports() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(normalized_ingest_request(
                "Observed frame",
                Some("Operator sidecar"),
                vec![DocMediaInput {
                    kind: DocMediaKind::Image,
                    media_type: "image/jpeg".to_string(),
                    inline_base64: None,
                    path: None,
                    uri: Some("https://example.com/frame.jpg".to_string()),
                    duration_ms: None,
                }],
                Some("frames"),
                false,
            )),
        )
        .await
        .expect_err("path/uri media transport should be rejected");

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err.1.message.contains("must use inline_base64"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_legacy_ingest_doc_rejects_path_or_uri_media_attachments() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Unsafe legacy media".to_string(),
            text: String::new(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![DocMediaAttachment {
                attachment_id: "att-1".to_string(),
                kind: DocMediaKind::Image,
                media_type: "image/jpeg".to_string(),
                location: DocMediaLocation::Path {
                    path: "/tmp/frame.jpg".to_string(),
                },
                label: None,
                size_bytes: None,
                duration_ms: None,
                sha256: None,
            }],
            rendition_key: "legacy-unsafe".to_string(),
            metadata: serde_json::json!({}),
        };

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect_err("legacy path/uri media attachments should be rejected");

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err.1.message.contains("must not use path or uri"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_legacy_batch_docs_rejects_path_or_uri_media_attachments() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal("default", &["write:doc"]);

        let legacy_doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Unsafe batch media".to_string(),
            text: String::new(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![DocMediaAttachment {
                attachment_id: "att-1".to_string(),
                kind: DocMediaKind::Video,
                media_type: "video/mp4".to_string(),
                location: DocMediaLocation::Uri {
                    uri: "https://example.com/clip.mp4".to_string(),
                },
                label: None,
                size_bytes: None,
                duration_ms: Some(1000),
                sha256: None,
            }],
            rendition_key: "legacy-batch-unsafe".to_string(),
            metadata: serde_json::json!({}),
        };

        let response = batch_docs(
            State(state),
            axum::Extension(principal),
            Json(BatchRequest {
                items: vec![BatchDocItem::Legacy(Box::new(legacy_doc))],
                atomic: true,
            }),
        )
        .await
        .expect("batch route should return a structured batch response");

        assert!(response.succeeded.is_empty());
        assert_eq!(response.failed.len(), 1);
        assert_eq!(response.failed[0].index, 0);
        assert!(response.failed[0]
            .error
            .contains("must not use path or uri"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_missing_space_id() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = AuthPrincipal {
            subject: "tester".to_string(),
            space_id: None,
            scopes: vec!["write:doc".to_string(), "write:source".to_string()],
            bypass_abac: true,
            ..AuthPrincipal::default()
        };

        let doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Missing space".to_string(),
            text: "Should fail".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "manual".to_string(),
            metadata: serde_json::json!({}),
        };

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect_err("missing space_id should be rejected");

        assert_eq!(err.0, StatusCode::FORBIDDEN);
        assert!(err.1.message.contains("missing space_id"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_empty_space_id() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = AuthPrincipal {
            subject: "tester".to_string(),
            space_id: Some("   ".to_string()),
            scopes: vec!["write:doc".to_string()],
            bypass_abac: true,
            ..AuthPrincipal::default()
        };

        let doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Doc".to_string(),
            text: "Body".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "manual".to_string(),
            metadata: serde_json::json!({}),
        };

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect_err("empty space_id should be rejected");

        assert_eq!(err.0, StatusCode::FORBIDDEN);
        assert!(err.1.message.contains("missing space_id"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_sync_mode() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );

        let doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            ),
            title: "Sync".to_string(),
            text: "Unsupported".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "sync-doc".to_string(),
            metadata: serde_json::json!({}),
        };

        let err = ingest_doc(
            State(state),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, true)),
        )
        .await
        .expect_err("sync ingest should be rejected");

        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err.1.message.contains("sync doc ingest is not supported"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn test_ingest_doc_rejects_overwrite_of_secured_existing_doc() {
        let storage = intake_test_storage().await;
        let state = Arc::new(DocsState::new(&storage, Arc::new(AuthzService::new())));
        let principal = make_api_principal(
            "default",
            &[
                "write:doc",
                "write:source",
                "read:doc:metadata",
                "read:source",
            ],
        );
        let doc_id = RecordId::new_v4(TableName::Doc);

        let mut doc = Doc {
            base: BaseFields::new(doc_id.clone(), "default".to_string(), "tester".to_string()),
            title: "Original".to_string(),
            text: "Original body".to_string(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "persist-doc".to_string(),
            metadata: serde_json::json!({}),
        };
        doc.base.security = elephant_types::records::base::Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        };

        let (_, Json(first_result)) = ingest_doc(
            State(state.clone()),
            axum::Extension(principal.clone()),
            Json(legacy_ingest_request(doc.clone(), None, false)),
        )
        .await
        .expect("first ingest");

        let doc_id = RecordId::from_str(&first_result.doc_id).expect("accepted doc id");
        let source_id = RecordId::from_str(&first_result.source_id).expect("parse source id");
        let mut existing_doc = state
            .doc_repo
            .get("default", &doc_id)
            .await
            .expect("load doc")
            .expect("persisted doc");
        existing_doc.base.security.level = 4;
        state
            .doc_repo
            .update("default", &doc_id, existing_doc)
            .await
            .expect("update doc security");
        let mut existing_source = state
            .source_repo
            .get("default", &source_id)
            .await
            .expect("load source")
            .expect("persisted source");
        existing_source.base.security.level = 4;
        state
            .source_repo
            .update("default", &source_id, existing_source)
            .await
            .expect("update source security");

        let err = ingest_doc(
            State(state.clone()),
            axum::Extension(principal),
            Json(legacy_ingest_request(doc, None, false)),
        )
        .await
        .expect_err("secured existing doc should block overwrite");

        assert_eq!(err.0, StatusCode::FORBIDDEN);
    }

    #[test]
    fn test_semantic_page_metadata_preserves_total_before_truncate() {
        let (page, total, cursor, has_more) = semantic_page_metadata(vec![1, 2, 3], 0, 2);
        assert_eq!(page, vec![1, 2]);
        assert_eq!(total, 3);
        assert_eq!(cursor, Some("2".to_string()));
        assert!(has_more);
    }

    #[test]
    fn test_semantic_page_metadata_supports_offset_cursor() {
        let (page, total, cursor, has_more) = semantic_page_metadata(vec![1, 2, 3], 2, 2);
        assert_eq!(page, vec![3]);
        assert_eq!(total, 3);
        assert_eq!(cursor, None);
        assert!(!has_more);
    }

    #[test]
    fn test_semantic_page_metadata_zero_limit_has_no_cursor() {
        let (page, total, cursor, has_more) = semantic_page_metadata(vec![1, 2, 3], 0, 0);
        assert!(page.is_empty());
        assert_eq!(total, 3);
        assert!(cursor.is_none());
        assert!(!has_more);
    }

    #[test]
    fn test_semantic_empty_page_response_reports_zero_total() {
        let mut response = semantic_empty_page_response(7);
        response.mode = "semantic".to_string();
        assert!(response.results.is_empty());
        assert!(response.cursor.is_none());
        assert!(!response.has_more);
        assert_eq!(response.total, 0);
        assert_eq!(response.mode, "semantic");
    }

    #[test]
    fn test_semantic_page_limit_caps_to_k_when_present() {
        assert_eq!(semantic_page_limit(50, Some(5)), 5);
        assert_eq!(semantic_page_limit(5, Some(50)), 5);
        assert_eq!(semantic_page_limit(50, None), 50);
    }

    #[test]
    fn test_semantic_candidate_limit_scales_with_requested_offset() {
        let page_limit = semantic_page_limit(50, Some(5));
        let first_page_candidates = semantic_candidate_limit(page_limit);
        let later_page_candidates = semantic_candidate_limit(40usize.saturating_add(page_limit));

        assert_eq!(first_page_candidates, 40);
        assert_eq!(later_page_candidates, 360);
        assert!(later_page_candidates > first_page_candidates);
    }

    #[test]
    fn test_semantic_empty_result_disposition_falls_back_on_first_page() {
        assert_eq!(
            semantic_empty_result_disposition(0, false),
            SemanticEmptyResultDisposition::FallbackToText
        );
        assert_eq!(
            semantic_empty_result_disposition(0, true),
            SemanticEmptyResultDisposition::FallbackToText
        );
    }

    #[test]
    fn test_semantic_empty_result_disposition_preserves_paginated_semantics() {
        assert_eq!(
            semantic_empty_result_disposition(5, false),
            SemanticEmptyResultDisposition::EmptyPage
        );
        assert_eq!(
            semantic_empty_result_disposition(5, true),
            SemanticEmptyResultDisposition::ServiceUnavailable
        );
    }

    #[test]
    fn test_semantic_page_offset_rejects_non_numeric_cursor() {
        let error = semantic_page_offset(Some("doc:not-a-semantic-offset"))
            .expect_err("non-numeric semantic cursor should be rejected");
        assert_eq!(error.code, "VALIDATION_ERROR");
        assert!(error
            .message
            .contains("Semantic search cursors must be numeric offsets"));
    }

    #[test]
    fn test_semantic_text_fallback_cursor_extracts_text_cursor() {
        assert_eq!(
            semantic_text_fallback_cursor(Some("text:5")),
            Some("5".to_string())
        );
        assert_eq!(semantic_text_fallback_cursor(Some("7")), None);
    }

    #[test]
    fn test_semantic_page_offset_rejects_text_fallback_cursor() {
        let error = semantic_page_offset(Some("text:5"))
            .expect_err("text fallback cursor should be rejected as semantic offset");
        assert_eq!(error.code, "VALIDATION_ERROR");
        assert!(error
            .message
            .contains("Text-fallback cursors are not valid semantic offsets"));
    }

    #[test]
    fn test_semantic_expansion_action_requires_unavailable_on_partition_failure() {
        assert_eq!(
            semantic_expansion_action(true, false),
            SemanticExpansionAction::ServiceUnavailable
        );
        assert_eq!(
            semantic_expansion_action(true, true),
            SemanticExpansionAction::ServiceUnavailable
        );
        assert_eq!(
            semantic_expansion_action(false, true),
            SemanticExpansionAction::ExpandCandidates
        );
        assert_eq!(
            semantic_expansion_action(false, false),
            SemanticExpansionAction::ReturnPage
        );
    }

    #[test]
    fn test_build_text_search_criteria_preserves_cursor_and_limit() {
        let criteria = build_text_search_criteria(
            "space-a",
            Some("alice"),
            true,
            Some("cursor-1".to_string()),
            7,
        );

        assert_eq!(criteria.space_id.as_deref(), Some("space-a"));
        assert_eq!(criteria.query.as_deref(), Some("alice"));
        assert_eq!(criteria.cursor.as_deref(), Some("cursor-1"));
        assert_eq!(criteria.limit, 7);
        assert!(criteria.include_deleted);
    }

    #[test]
    fn test_should_rerun_text_search_after_authz_when_current_page_was_filtered() {
        assert!(should_rerun_text_search_after_authz(10, 8, true, false));
        assert!(!should_rerun_text_search_after_authz(10, 10, false, false));
        assert!(!should_rerun_text_search_after_authz(10, 10, true, false));
        assert!(!should_rerun_text_search_after_authz(10, 10, true, true));
    }

    #[test]
    fn test_derive_extraction_state_not_triggered_when_no_work_no_assertions() {
        let state = derive_extraction_state(0, &[]);
        assert_eq!(state, ExtractionState::NotTriggered);
    }

    #[test]
    fn test_derive_extraction_state_pending_when_render_doc_runnable() {
        let item = make_work_item(
            RENDER_DOC_KIND,
            WorkItemStatus::Runnable,
            serde_json::json!({"doc_id":"doc:1","rendition_key":"rk1"}),
        );

        let statuses = vec![item.status];
        let state = derive_extraction_state(0, &statuses);
        assert_eq!(state, ExtractionState::Pending);
    }

    #[test]
    fn test_work_item_matches_doc_render_requires_current_rendition_when_present() {
        let item = make_work_item(
            RENDER_DOC_KIND,
            WorkItemStatus::Failed,
            serde_json::json!({"doc_id":"doc:1","rendition_key":"rk_old"}),
        );

        assert!(!work_item_matches_doc_render(&item, "doc:1", "rk_new"));
    }

    #[test]
    fn test_work_item_matches_doc_render_accepts_missing_rendition_key_for_back_compat() {
        let item = make_work_item(
            RENDER_DOC_KIND,
            WorkItemStatus::Failed,
            serde_json::json!({"doc_id":"doc:1"}),
        );

        assert!(work_item_matches_doc_render(&item, "doc:1", "rk_any"));
    }

    #[test]
    fn test_source_lifecycle_work_items_match_pipeline_status_source() {
        for kind in [
            TRIAGE_SOURCE_KIND,
            INGEST_METADATA_KIND,
            UPGRADE_INGEST_MODE_KIND,
        ] {
            let item = make_work_item(
                kind,
                WorkItemStatus::Runnable,
                serde_json::json!({"source_id":"source:1"}),
            );

            assert!(work_item_matches_source_lifecycle(&item, "source:1"));
            assert!(!work_item_matches_source_lifecycle(&item, "source:2"));
        }
    }

    /// A page that never settles widens at most three times: four passes,
    /// then the visible documents in hand (none here) are the page.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage and route state through the assertions"
    )]
    async fn semantic_page_widening_stops_after_three_doublings() {
        let storage = intake_test_storage().await;
        let state = DocsState::new(&storage, Arc::new(AuthzService::new()));
        let principal = AuthPrincipal {
            subject: "tester".to_string(),
            space_id: Some("default".to_string()),
            scopes: vec!["read:doc".to_string()],
            bypass_abac: true,
            ..AuthPrincipal::default()
        };
        // Every window is full of chunks whose documents are gone.
        let orphans: Vec<_> = (0..10_000)
            .map(|index| elephant_storage::NodeEmbeddingVectorHit {
                node_id: RecordId::new_v4(TableName::DocNode),
                doc_id: RecordId::new_v4(TableName::Doc),
                score: f64::from(index).mul_add(-1e-5, 1.0),
            })
            .collect();
        let asked = std::sync::Mutex::new(Vec::new());
        let page = semantic_search_page(&state, &principal, "default", 0, 5, 40, false, |limit| {
            asked.lock().expect("asked").push(limit);
            let hits: Vec<_> = orphans.iter().take(limit).cloned().collect();
            let window = vec![(
                "emb_fixture".to_string(),
                Ok(elephant_storage::PartitionWindow {
                    floor: hits.last().map(|hit| hit.score),
                    full: hits.len() >= limit,
                    hits,
                }),
            )];
            async move { window }
        })
        .await
        .expect("semantic page");
        let SemanticPage::Page(page) = page else {
            panic!("a page expected");
        };
        assert!(page.results.is_empty());
        assert_eq!(*asked.lock().expect("asked"), [40, 80, 160, 320]);
    }

    /// The semantic total counts the visible results up to one past the page,
    /// so the same visible page gives the same total whether or not hidden
    /// candidates widened the window and brought more visible ones into it.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage and route state through the assertions"
    )]
    async fn semantic_total_does_not_count_what_hidden_candidates_widened_into() {
        let storage = intake_test_storage().await;
        let state = DocsState::new(&storage, Arc::new(AuthzService::new()));
        let principal = AuthPrincipal {
            subject: "tester".to_string(),
            space_id: Some("default".to_string()),
            scopes: vec!["read:doc".to_string()],
            security_level: 10,
            security_labels: vec![],
            ..AuthPrincipal::default()
        };
        let mut visible = Vec::new();
        let mut hidden = Vec::new();
        for index in 0..150 {
            let mut base = BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".to_string(),
                "tester".to_string(),
            );
            let hide = index < 50;
            if hide {
                base.security.labels = vec!["restricted".to_string()];
            }
            let doc = Doc {
                base,
                title: format!("doc {index}"),
                text: format!("text {index}"),
                sidecar_text: None,
                source: None,
                media_attachments: Vec::new(),
                rendition_key: format!("total-{index}"),
                metadata: serde_json::json!({}),
            };
            let doc = state.doc_repo.create(doc).await.expect("create doc");
            let score = f64::from(index).mul_add(-0.001, 0.99);
            if hide {
                hidden.push((doc.base.id, score));
            } else {
                visible.push((doc.base.id, score));
            }
        }
        let mut pages = Vec::new();
        for candidates in [visible.clone(), [hidden.clone(), visible.clone()].concat()] {
            let page =
                semantic_search_page(&state, &principal, "default", 0, 3, 40, false, |limit| {
                    let hits: Vec<_> = candidates
                        .iter()
                        .take(limit)
                        .map(|(doc_id, score)| elephant_storage::NodeEmbeddingVectorHit {
                            node_id: RecordId::new_v4(TableName::DocNode),
                            doc_id: doc_id.clone(),
                            score: *score,
                        })
                        .collect();
                    let window = vec![(
                        "emb_fixture".to_string(),
                        Ok(elephant_storage::PartitionWindow {
                            floor: hits.last().map(|hit| hit.score),
                            full: hits.len() >= limit,
                            hits,
                        }),
                    )];
                    async move { window }
                })
                .await
                .expect("semantic page");
            let SemanticPage::Page(page) = page else {
                panic!("a page expected");
            };
            pages.push((
                page.results
                    .iter()
                    .map(|doc| doc.base.id.clone())
                    .collect::<Vec<_>>(),
                page.total,
                page.has_more,
                page.cursor,
            ));
        }
        assert_eq!(pages[0].0.len(), 3);
        assert_eq!(
            pages[0], pages[1],
            "same visible page, same total and flags"
        );
    }
}
