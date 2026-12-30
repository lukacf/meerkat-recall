//! Versioned source acceptance, immutable revisions and operation polling.
//! Durable heads, receipts and lifecycle mutations remain storage-owned.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    extract::{
        rejection::{JsonRejection, QueryRejection},
        DefaultBodyLimit, Path, Query, State,
    },
    http::{HeaderMap, StatusCode},
    routing::{get, put},
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use elephant_storage::{
    source_publication::{AcceptSourceRevision, SourceMutation, SourcePublicationRepository},
    SpaceConfigRepository, StorageClient,
};
use elephant_types::publication::{
    OperationState, PublicationFence, SourceAuthorizationSnapshot, SourceHead, SourcePrecondition,
    SourceReview, SourceVisibility, MAX_SOURCE_TEXT_BYTES,
};
use elephant_types::records::source::ManualDocTemplate;
use elephant_types::records::{BaseFields, Security, Source, SourceType, SubjectsState};
use elephant_types::{Link, RecordId, TableName};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::public_error::{ApiFailure, ErrorCode};
use crate::runtime::RuntimeManager;
use crate::{auth::Principal, AuthzService};

#[cfg(test)]
use elephant_types::publication_wire::head_lifecycle;
pub use elephant_types::publication_wire::AcceptedSource;
use elephant_types::publication_wire::{
    accepted_source as accepted_response, SourceOperation as OperationResponse,
};

/// Allows the maximum decoded text even when every byte uses a JSON escape.
pub const MAX_SOURCE_JSON_BYTES: usize = 12_100_000;
const MAX_METADATA_BYTES: usize = 32_768;
const MAX_SOURCE_TITLE_BYTES: usize = 1_024;
const MAX_LABEL_BYTES: usize = 16_384;

#[derive(Clone)]
pub struct PublicSourcesState {
    storage: StorageClient,
    authz: Arc<AuthzService>,
    runtime: Arc<RuntimeManager>,
    cursor_secret: Arc<[u8]>,
}
impl PublicSourcesState {
    pub fn new(
        storage: StorageClient,
        authz: Arc<AuthzService>,
        runtime: Arc<RuntimeManager>,
    ) -> Self {
        Self::with_cursor_secret(storage, authz, runtime, Self::new_cursor_secret())
    }

    pub(crate) fn new_cursor_secret() -> Arc<[u8]> {
        [*Uuid::new_v4().as_bytes(), *Uuid::new_v4().as_bytes()]
            .concat()
            .into()
    }

    pub(crate) const fn with_cursor_secret(
        storage: StorageClient,
        authz: Arc<AuthzService>,
        runtime: Arc<RuntimeManager>,
        cursor_secret: Arc<[u8]>,
    ) -> Self {
        Self {
            storage,
            authz,
            runtime,
            cursor_secret,
        }
    }
    fn publication(&self) -> SourcePublicationRepository {
        SourcePublicationRepository::new(self.storage.clone())
    }
}

/// Consumer metadata label, separate from the security envelope's labels.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SourceLabel {
    Scalar(String),
    List(Vec<String>),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum SourceDecisionInput {
    Decision(SourceReview),
    Renewal(SourceDecisionRenewal),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDecisionRenewal {
    decision_renewed_from: String,
    decision_revision: String,
    committed_by: String,
    committed_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutSourceRequest {
    pub revision: String,
    pub decision: Option<SourceDecisionInput>,
    /// The document's human title. Omitted or `null`: the external source id,
    /// exactly as before this field existed (and no `title` in the request
    /// fingerprint), so a revision first accepted without one replays and
    /// re-accepts unchanged. Present: it must be one trimmed, control-free line
    /// of at most 1024 bytes; an empty or whitespace-only title is refused (400)
    /// before anything is read or staged. It is used verbatim (never normalized)
    /// for the request fingerprint, the staged document and so the immutable
    /// revision content.
    #[serde(default)]
    pub title: Option<String>,
    pub text: String,
    pub media_type: String,
    pub source_url: Option<String>,
    pub observed_at: DateTime<Utc>,
    #[serde(default)]
    pub labels: BTreeMap<String, SourceLabel>,
    pub expected_generation: Option<String>,
    #[serde(default)]
    pub reactivate: bool,
    #[serde(default)]
    pub recreate_after_erasure: bool,
    pub security: Option<Security>,
    pub subjects: Option<Vec<RecordId>>,
    pub subjects_state: Option<SubjectsState>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LifecycleRequest {
    expected_generation: String,
}

fn valid_identifier(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.trim() == value
        && value.len() <= max
        && !value.chars().any(char::is_control)
}

impl PutSourceRequest {
    fn validate(&self) -> Result<(), ApiFailure> {
        if self.text.len() > MAX_SOURCE_TEXT_BYTES {
            return Err(ApiFailure::new(
                ErrorCode::PayloadTooLarge,
                "Source text exceeds 2000000 UTF-8 bytes",
            ));
        }
        if self.text.contains('\0') {
            return Err(ApiFailure(
                crate::public_error::PublicError::new(
                    ErrorCode::InvalidRequest,
                    "Source text cannot contain NUL",
                )
                .with_details(json!({"field": "text", "reason": "contains_nul"})),
            ));
        }
        if !valid_identifier(&self.revision, 256)
            || self
                .title
                .as_ref()
                .is_some_and(|title| !valid_identifier(title, MAX_SOURCE_TITLE_BYTES))
            || self.text.is_empty()
            || !matches!(self.media_type.as_str(), "text/plain" | "text/markdown")
            || self
                .source_url
                .as_ref()
                .is_some_and(|url| !valid_identifier(url, 4096))
            || self
                .expected_generation
                .as_ref()
                .is_some_and(|generation| !valid_identifier(generation, 256))
            || (self.reactivate && self.recreate_after_erasure)
            || ((self.reactivate || self.recreate_after_erasure)
                && self.expected_generation.is_none())
        {
            return Err(ApiFailure::new(
                ErrorCode::InvalidRequest,
                "Invalid source revision, title, text, media type, URL or lifecycle precondition",
            ));
        }
        if self.labels.len() > 128
            || self.labels.iter().any(|(key, value)| {
                !valid_identifier(key, 128)
                    || match value {
                        SourceLabel::Scalar(value) => !valid_identifier(value, 1024),
                        SourceLabel::List(values) => {
                            values.is_empty()
                                || values.len() > 128
                                || values.iter().any(|value| !valid_identifier(value, 1024))
                        }
                    }
            })
            || serde_json::to_vec(&self.labels).map_or(true, |value| value.len() > MAX_LABEL_BYTES)
        {
            return Err(ApiFailure::new(
                ErrorCode::InvalidRequest,
                "Source labels must be bounded nonempty strings or string lists",
            ));
        }
        if self.metadata.keys().any(|key| key.starts_with('_'))
            || serde_json::to_vec(&self.metadata)
                .map_or(true, |value| value.len() > MAX_METADATA_BYTES)
        {
            return Err(ApiFailure::new(
                ErrorCode::InvalidRequest,
                "Source metadata exceeds its limit or uses reserved control keys",
            ));
        }
        if self.subjects.as_ref().is_some_and(|subjects| {
            subjects.len() > 256 || subjects.iter().any(|id| id.table() != TableName::Entity)
        }) {
            return Err(ApiFailure::new(
                ErrorCode::InvalidRequest,
                "Subjects must be bounded entity identifiers",
            ));
        }
        Ok(())
    }
}

fn decode_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, ApiFailure> {
    body.map(|Json(body)| body).map_err(|error| {
        ApiFailure::new(
            if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
                ErrorCode::PayloadTooLarge
            } else {
                ErrorCode::InvalidRequest
            },
            "Invalid or oversized JSON request",
        )
    })
}

fn fingerprint(value: &Value) -> Result<String, ApiFailure> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| ApiFailure::new(ErrorCode::InvalidRequest, "Cannot encode source request"))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn source_fingerprint(
    space: &str,
    external_id: &str,
    input: &PutSourceRequest,
    base: &BaseFields,
) -> Result<String, ApiFailure> {
    let mut request = json!({"space":space,"external_source_id":external_id,"revision":input.revision,"text":input.text,"media_type":input.media_type,"source_url":input.source_url,"labels":input.labels,"metadata":input.metadata,"security":base.security,"subjects":base.subjects,"subjects_state":base.subjects_state,"reactivate":input.reactivate,"recreate_after_erasure":input.recreate_after_erasure});
    // Only a present title is part of the request: a request without one keeps
    // the fingerprint it had before the field existed, so its key still replays.
    if let Some(title) = &input.title {
        request["title"] = json!(title);
    }
    fingerprint(&request)
}

/// The staged document's title: the caller's, else the external source id.
fn staged_title(input: &PutSourceRequest, external_id: &str) -> String {
    input
        .title
        .clone()
        .unwrap_or_else(|| external_id.to_owned())
}

/// A returning content revision is a fresh acceptance when the caller identifies
/// the live intervening generation. Keep all earlier implicit keys replayable.
async fn source_put_key(
    repo: &SourcePublicationRepository,
    headers: &HeaderMap,
    space: &str,
    external: &str,
    input: &PutSourceRequest,
    head: Option<&SourceHead>,
) -> Result<String, ApiFailure> {
    let original = fingerprint(&json!(["put", space, external, input.revision]))?;
    if headers.contains_key("Idempotency-Key") || input.reactivate || input.recreate_after_erasure {
        return request_key(headers, &original);
    }
    let Some(expected) = input.expected_generation.as_deref() else {
        return Ok(original);
    };
    let returning = fingerprint(&json!([
        "return-source-revision",
        space,
        external,
        input.revision,
        expected
    ]))?;
    if repo
        .operation_by_idempotency_key(space, &returning)
        .await?
        .is_some()
    {
        return Ok(returning);
    }
    if head.is_some_and(|head| {
        head.lifecycle == SourceVisibility::Active
            && head.generation == expected
            && head.desired_revision.as_deref() != Some(&input.revision)
    }) && repo
        .operation_by_idempotency_key(space, &original)
        .await?
        .is_some()
    {
        return Ok(returning);
    }
    Ok(original)
}

fn request_key(headers: &HeaderMap, fallback: &str) -> Result<String, ApiFailure> {
    let key = headers
        .get("Idempotency-Key")
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| ApiFailure::new(ErrorCode::InvalidRequest, "Invalid Idempotency-Key"))?
        .unwrap_or(fallback);
    if !valid_identifier(key, 512) {
        return Err(ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Invalid Idempotency-Key",
        ));
    }
    Ok(key.into())
}

#[expect(
    clippy::format_collect,
    reason = "Keep the length-delimited source identity encoding byte-identical"
)]
fn stable_record(table: TableName, parts: &[&str]) -> RecordId {
    let encoded = parts
        .iter()
        .map(|part| format!("{}:{part}", part.len()))
        .collect::<String>();
    RecordId::new(
        table,
        Uuid::new_v5(&Uuid::NAMESPACE_OID, encoded.as_bytes()),
    )
}

async fn require_space(
    state: &PublicSourcesState,
    principal: &Principal,
    space: &str,
    scope: &str,
) -> Result<elephant_types::records::SpaceConfig, ApiFailure> {
    state.authz.authorize_space_scope(principal, space, scope)?;
    if elephant_types::validation::validate_space_id(space).is_err() {
        return Err(ApiFailure::new(ErrorCode::InvalidRequest, "Invalid space"));
    }
    SpaceConfigRepository::new(state.storage.clone())
        .get_by_space_id(space)
        .await?
        .ok_or_else(|| ApiFailure::new(ErrorCode::UnknownSpace, "Unknown space"))
}

async fn authorize_source(
    state: &PublicSourcesState,
    principal: &Principal,
    space: &str,
    source_id: &RecordId,
    write: bool,
) -> Result<SourceAuthorizationSnapshot, ApiFailure> {
    let source = state
        .publication()
        .authorization_snapshot(space, source_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::NotReady,
                "Source authorization envelope unavailable",
            )
        })?;
    state
        .authz
        .authorize_record_read(principal, &source.envelope, "read:source")?;
    if write {
        state
            .authz
            .authorize_record_write(principal, &source.envelope, "write:source")?;
    }
    Ok(source)
}

async fn resolve_decision(
    state: &PublicSourcesState,
    principal: &Principal,
    head: Option<&SourceHead>,
    input: &PutSourceRequest,
) -> Result<Option<SourceReview>, ApiFailure> {
    let invalid = || {
        ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Invalid source decision or authenticated principal",
        )
    };
    let Some(decision) = &input.decision else {
        return Ok(None);
    };
    let resolved = match decision {
        SourceDecisionInput::Decision(review) => {
            if review.decision_renewed_from.is_some() {
                return Err(invalid());
            }
            review.clone()
        }
        SourceDecisionInput::Renewal(renewal) => {
            if renewal.committed_by != principal.subject
                || renewal.decision_revision != input.revision
                || !valid_identifier(&renewal.decision_renewed_from, 256)
                || renewal.decision_renewed_from == input.revision
                || input.recreate_after_erasure
                || input.expected_generation.is_none()
            {
                return Err(invalid());
            }
            let head = head.ok_or_else(invalid)?;
            let revision = state
                .publication()
                .latest_decided_revision(
                    &head.space_id,
                    &head.source_id,
                    &renewal.decision_renewed_from,
                )
                .await?
                .ok_or_else(invalid)?;
            state
                .authz
                .authorize_record_read(principal, &revision.source, "read:source")?;
            let mut review = revision.review.ok_or_else(invalid)?;
            review.committed_by.clone_from(&principal.subject);
            review.committed_at = renewal.committed_at;
            review.decision_revision.clone_from(&input.revision);
            review.decision_renewed_from = Some(renewal.decision_renewed_from.clone());
            review
        }
    };
    resolved
        .validate(&principal.subject, &input.revision)
        .map_err(|_| invalid())?;
    Ok(Some(resolved))
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep ordered authorization, source lifecycle and configuration checks in their existing operation"
)]
async fn put_source(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path((space, external_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Result<Json<PutSourceRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<AcceptedSource>), ApiFailure> {
    let input = decode_body(body)?;
    input.validate()?;
    if !valid_identifier(&external_id, 1024) {
        return Err(ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Invalid external source identity",
        ));
    }
    let config = require_space(&state, &principal, &space, "write:source").await?;
    state
        .authz
        .authorize_space_scope(&principal, &space, "read:source")?;
    if !state.runtime.get_readiness().await.storage_ready {
        return Err(ApiFailure::new(ErrorCode::NotReady, "Storage is not ready"));
    }
    let publication = state.publication();
    let head = publication
        .external_head(&space, SourceType::Manual, &external_id)
        .await?;
    let existing = if let Some(head) = &head {
        Some(authorize_source(&state, &principal, &space, &head.source_id, true).await?)
    } else {
        None
    };
    let source_id = head.as_ref().map_or_else(
        || stable_record(TableName::Source, &[&space, &external_id]),
        |head| head.source_id.clone(),
    );
    let mut base = BaseFields::new(source_id, space.clone(), principal.subject.clone());
    base.security = input.security.clone().unwrap_or_else(|| {
        existing.as_ref().map_or_else(
            || config.base.security.clone(),
            |source| source.envelope.security.clone(),
        )
    });
    base.subjects = input.subjects.as_ref().map_or_else(
        || {
            existing
                .as_ref()
                .map_or_else(Vec::new, |source| source.envelope.subjects.clone())
        },
        |subjects| subjects.iter().cloned().map(Link::new).collect(),
    );
    base.subjects_state = input.subjects_state.unwrap_or_else(|| {
        existing.as_ref().map_or(SubjectsState::Unknown, |source| {
            source.envelope.subjects_state
        })
    });
    let mut source = Source::new(
        base,
        SourceType::Manual,
        hex::encode(Sha256::digest(input.text.as_bytes())),
    );
    source.external_id = Some(external_id.clone());
    source.uri = input.source_url.clone();
    let doc_id = stable_record(
        TableName::Doc,
        &[
            &space,
            &external_id,
            &input.revision,
            if input.recreate_after_erasure {
                input.expected_generation.as_deref().unwrap_or_default()
            } else {
                ""
            },
        ],
    );
    let mut metadata = serde_json::to_value(&input.metadata)
        .map_err(|_| ApiFailure::new(ErrorCode::InvalidRequest, "Invalid metadata"))?;
    metadata["content_type"] = json!(input.media_type);
    metadata["labels"] = json!(input.labels);
    metadata["observed_at"] = json!(input.observed_at);
    source.metadata = metadata.clone();
    source
        .set_manual_doc_template(&ManualDocTemplate {
            doc_id: doc_id.to_string(),
            title: staged_title(&input, &external_id),
            text: input.text.clone(),
            sidecar_text: None,
            media_attachments: vec![],
            rendition_key: input.revision.clone(),
            metadata,
        })
        .map_err(|_| ApiFailure::new(ErrorCode::InvalidRequest, "Cannot stage source text"))?;
    source.set_requested_ingest_mode(elephant_types::records::IngestMode::Graph);
    state
        .authz
        .authorize_record_write(&principal, &source, "write:source")?;
    state
        .authz
        .authorize_record_read(&principal, &source, "read:source")?;
    let decision = resolve_decision(&state, &principal, head.as_ref(), &input).await?;
    let request_fingerprint = source_fingerprint(&space, &external_id, &input, &source.base)?;
    let key = source_put_key(
        &publication,
        &headers,
        &space,
        &external_id,
        &input,
        head.as_ref(),
    )
    .await?;
    let receipt = publication
        .accept_with_decision(
            AcceptSourceRevision {
                authorized_document: None,
                source,
                revision_id: input.revision.clone(),
                expected: input
                    .expected_generation
                    .map_or(SourcePrecondition::Absent, SourcePrecondition::Generation),
                idempotency_key: key,
                request_fingerprint,
                reactivate: input.reactivate,
                recreate_after_erasure: input.recreate_after_erasure,
                authorized: existing,
            },
            decision,
            &principal.subject,
        )
        .await?;
    let receipt_envelope = publication
        .operation_authorization(&space, &receipt.operation_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::NotReady,
                "Operation authorization envelope unavailable",
            )
        })?;
    state
        .authz
        .authorize_record_read(&principal, &receipt_envelope, "read:source")?;
    if matches!(
        receipt.state,
        OperationState::Accepted | OperationState::FailedRetryable
    ) {
        if let Some(accepted) = publication
            .revision(&space, &receipt.source_id, &input.revision)
            .await?
        {
            let fence = PublicationFence {
                source_id: receipt.source_id.clone(),
                generation: receipt.source_generation.clone(),
                revision_id: input.revision,
                operation_id: receipt.operation_id.clone(),
            };
            if let Err(error) = elephant_pipeline::source_queue::enqueue_accepted_source(
                &state.storage,
                &accepted.source,
                &fence,
                &principal.subject,
            )
            .await
            {
                tracing::warn!(operation_id=%receipt.operation_id,error=%error,"Accepted source awaits durable enqueue recovery");
            }
        }
    }
    Ok((StatusCode::ACCEPTED, Json(accepted_response(&receipt))))
}

async fn get_head(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path((space, external_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiFailure> {
    require_space(&state, &principal, &space, "read:source").await?;
    let head = state
        .publication()
        .external_head(&space, SourceType::Manual, &external_id)
        .await?
        .ok_or_else(|| ApiFailure::new(ErrorCode::NotFound, "Source head not found"))?;
    let authorization =
        authorize_source(&state, &principal, &space, &head.source_id, false).await?;
    let receipt = state
        .publication()
        .operation(&space, &head.operation_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::Unavailable,
                "Source operation receipt unavailable",
            )
        })?;
    let envelope = state
        .publication()
        .operation_authorization(&space, &head.operation_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::NotReady,
                "Head authorization envelope unavailable",
            )
        })?;
    state
        .authz
        .authorize_record_read(&principal, &envelope, "read:source")?;
    if state
        .publication()
        .external_head(&space, SourceType::Manual, &external_id)
        .await?
        .as_ref()
        != Some(&head)
        || state
            .publication()
            .authorization_snapshot(&space, &head.source_id)
            .await?
            .as_ref()
            != Some(&authorization)
    {
        return Err(ApiFailure::new(
            ErrorCode::NotReady,
            "Source head or authorization changed while reading; retry",
        ));
    }
    Ok(Json(elephant_types::publication_wire::head(
        &head, &receipt,
    )))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryQuery {
    #[serde(default = "default_inventory_limit")]
    limit: usize,
    cursor: Option<String>,
    /// Only emit authorized active sources due for consumer review.
    #[serde(default)]
    review_due: bool,
}
const fn default_inventory_limit() -> usize {
    50
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryCursor {
    version: u8,
    binding: String,
    after: String,
    exp: i64,
}

fn cursor_binding(space: &str, subject: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(space.len().to_be_bytes());
    digest.update(space.as_bytes());
    digest.update(subject.len().to_be_bytes());
    digest.update(subject.as_bytes());
    hex::encode(digest.finalize())
}

fn encode_cursor(
    secret: &[u8],
    space: &str,
    subject: &str,
    after: String,
) -> Result<String, ApiFailure> {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &InventoryCursor {
            version: 1,
            binding: cursor_binding(space, subject),
            after,
            exp: Utc::now().timestamp() + 900,
        },
        &jsonwebtoken::EncodingKey::from_secret(secret),
    )
    .map_err(|_| {
        ApiFailure::new(
            ErrorCode::Unavailable,
            "Cannot encode inventory continuation",
        )
    })
}
fn decode_cursor(
    secret: &[u8],
    space: &str,
    subject: &str,
    token: &str,
) -> Result<String, ApiFailure> {
    let invalid = || {
        ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Invalid or expired inventory cursor; restart listing",
        )
    };
    if token.len() > 2048 {
        return Err(invalid());
    }
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
    validation.validate_aud = false;
    validation.leeway = 0;
    let cursor = jsonwebtoken::decode::<InventoryCursor>(
        token,
        &jsonwebtoken::DecodingKey::from_secret(secret),
        &validation,
    )
    .map_err(|_| invalid())?
    .claims;
    if cursor.version != 1
        || cursor.binding != cursor_binding(space, subject)
        || Uuid::parse_str(&cursor.after).is_err()
    {
        return Err(invalid());
    }
    Ok(cursor.after)
}

async fn decision_for_revision(
    state: &PublicSourcesState,
    principal: &Principal,
    head: &SourceHead,
    revision_id: &str,
) -> Result<Option<SourceReview>, ApiFailure> {
    decision_for_operation(state, principal, head, revision_id, None).await
}

async fn decision_for_operation(
    state: &PublicSourcesState,
    principal: &Principal,
    head: &SourceHead,
    revision_id: &str,
    operation: Option<&str>,
) -> Result<Option<SourceReview>, ApiFailure> {
    let repo = state.publication();
    let missing = || ApiFailure::new(ErrorCode::NotFound, "Source revision not found");
    // The active view is always the exact accepted generation. An older revision's
    // unqualified lookup selects its most recent acceptance of those content bytes.
    let operation = operation.or_else(|| {
        (head.desired_revision.as_deref() == Some(revision_id))
            .then_some(head.operation_id.as_str())
    });
    let revision = if let Some(operation) = operation {
        let envelope = repo
            .operation_authorization(&head.space_id, operation)
            .await?
            .filter(|e| e.source_id == head.source_id)
            .ok_or_else(missing)?;
        state
            .authz
            .authorize_record_read(principal, &envelope, "read:source")?;
        let receipt = repo
            .operation(&head.space_id, operation)
            .await?
            .filter(|r| {
                r.source_id == head.source_id && r.desired_revision.as_deref() == Some(revision_id)
            })
            .ok_or_else(missing)?;
        repo.revision_at_publication(
            &head.space_id,
            &PublicationFence {
                source_id: head.source_id.clone(),
                generation: receipt.source_generation,
                operation_id: operation.into(),
                revision_id: revision_id.into(),
            },
        )
        .await?
    } else {
        repo.latest_decided_revision(&head.space_id, &head.source_id, revision_id)
            .await?
    }
    .ok_or_else(missing)?;
    if revision.revision_id != revision_id
        || revision.source_id != head.source_id
        || revision.source.base.id != head.source_id
        || revision.space_id != head.space_id
        || revision.source.base.space_id != head.space_id
    {
        return Err(ApiFailure::new(
            ErrorCode::NotReady,
            "Source revision identity unavailable",
        ));
    }
    state
        .authz
        .authorize_record_read(principal, &revision.source, "read:source")?;
    Ok(revision.review)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecisionReadQuery {
    operation: Option<String>,
}

async fn get_revision_decision(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path((space, external, revision)): Path<(String, String, String)>,
    Query(query): Query<DecisionReadQuery>,
) -> Result<Json<Value>, ApiFailure> {
    read_decision(
        &state,
        &principal,
        &space,
        &external,
        Some(&revision),
        query.operation.as_deref(),
    )
    .await
}

async fn get_current_decision(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path((space, external)): Path<(String, String)>,
) -> Result<Json<Value>, ApiFailure> {
    read_decision(&state, &principal, &space, &external, None, None).await
}

async fn read_decision(
    state: &PublicSourcesState,
    principal: &Principal,
    space: &str,
    external: &str,
    revision: Option<&str>,
    operation: Option<&str>,
) -> Result<Json<Value>, ApiFailure> {
    require_space(state, principal, space, "read:source").await?;
    let repository = state.publication();
    let missing = || ApiFailure::new(ErrorCode::NotFound, "Source decision not found");
    let head = repository
        .external_head(space, SourceType::Manual, external)
        .await?
        .filter(|head| head.lifecycle == SourceVisibility::Active)
        .ok_or_else(missing)?;
    let authorized = authorize_source(state, principal, space, &head.source_id, false).await?;
    if authorized.source_deleted_at.is_some() {
        return Err(missing());
    }
    let revision = revision
        .or(head.desired_revision.as_deref())
        .ok_or_else(missing)?;
    let decision = decision_for_operation(state, principal, &head, revision, operation).await?;
    if repository
        .external_head(space, SourceType::Manual, external)
        .await?
        .as_ref()
        != Some(&head)
        || repository
            .authorization_snapshot(space, &head.source_id)
            .await?
            .as_ref()
            != Some(&authorized)
    {
        return Err(ApiFailure::new(
            ErrorCode::NotReady,
            "Source changed while reading decision",
        ));
    }
    drop(repository);
    Ok(Json(json!({"revision":revision,"decision":decision})))
}

async fn review_assignment(
    state: &PublicSourcesState,
    principal: &Principal,
    space: &str,
) -> Result<String, ApiFailure> {
    state
        .authz
        .authorize_space_scope(principal, space, "review:source")?;
    elephant_storage::space_grant_repository::SpaceGrantRepository::new(state.storage.clone())
        .get(space, &principal.subject)
        .await?
        .filter(|grant| grant.active && grant.scopes.contains("review:source"))
        .map(|grant| grant.generation)
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::ForbiddenSpace,
                "Source review assignment required",
            )
        })
}

#[path = "source_review_claims.rs"]
mod review_claims;

async fn active_source_review(
    state: &PublicSourcesState,
    principal: &Principal,
    head: &SourceHead,
) -> Result<Option<SourceReview>, ApiFailure> {
    if head.lifecycle != SourceVisibility::Active {
        return Ok(None);
    }
    let revision = head.desired_revision.as_deref().ok_or_else(|| {
        ApiFailure::new(ErrorCode::NotReady, "Source review revision unavailable")
    })?;
    match decision_for_revision(state, principal, head, revision).await {
        Ok(review) => Ok(review),
        Err(ApiFailure(error)) if error.error_code == ErrorCode::ForbiddenSpace => Ok(None),
        Err(error) => Err(error),
    }
}

#[expect(
    clippy::items_after_statements,
    clippy::significant_drop_tightening,
    clippy::suspicious_operation_groupings,
    clippy::too_many_lines,
    reason = "Keep the bounded inventory scan constants beside their original use; Retain guard, repository and runtime owners through the original response or state transition scope; OperationReceipt.source_generation matches SourceHead.generation; the head has no source_generation field; Keep ordered authorization, source lifecycle and configuration checks in their existing operation"
)]
async fn list_sources(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path(space): Path<String>,
    query: Result<Query<InventoryQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiFailure> {
    let query = query
        .map_err(|_| ApiFailure::new(ErrorCode::InvalidRequest, "Invalid inventory query"))?
        .0;
    if !(1..=100).contains(&query.limit) {
        return Err(ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Inventory limit must be 1..100",
        ));
    }
    require_space(&state, &principal, &space, "read:source").await?;
    let canonical =
        elephant_storage::canonical_commit::CanonicalRepository::new(state.storage.clone());
    let assignment = if query.review_due {
        Some((
            review_assignment(&state, &principal, &space).await?,
            canonical.observe_epoch(&space).await?,
        ))
    } else {
        None
    };
    let after = query
        .cursor
        .as_deref()
        .map(|cursor| decode_cursor(&state.cursor_secret, &space, &principal.subject, cursor))
        .transpose()?;
    let repository = state.publication();
    const MAX_SCAN: usize = 1000;
    const MAX_SCAN_TIME: std::time::Duration = std::time::Duration::from_secs(10);
    let started = std::time::Instant::now();
    let budget_error = || {
        ApiFailure::new(
            ErrorCode::RateLimited,
            "Authorized source inventory scan budget exceeded",
        )
    };
    let mut after = after;
    let mut scanned = 0;
    let mut sources = Vec::new();
    let mut observed = Vec::new();
    let mut last_visible_key = None;
    let mut has_more = false;
    let as_of = Utc::now();
    let mut visible = 0;
    'pages: loop {
        if scanned >= MAX_SCAN || started.elapsed() >= MAX_SCAN_TIME {
            return Err(budget_error());
        }
        let page = repository
            .list_heads_page(&space, after.as_deref(), (MAX_SCAN - scanned).min(100))
            .await?;
        for head in page.heads {
            if started.elapsed() >= MAX_SCAN_TIME {
                return Err(budget_error());
            }
            scanned += 1;
            let authorization =
                match authorize_source(&state, &principal, &space, &head.source_id, false).await {
                    Ok(authorization) => authorization,
                    Err(ApiFailure(error)) if error.error_code == ErrorCode::ForbiddenSpace => {
                        continue
                    }
                    Err(error) => return Err(error),
                };
            let operation_envelope = repository
                .operation_authorization(&space, &head.operation_id)
                .await?
                .ok_or_else(|| {
                    ApiFailure::new(ErrorCode::NotReady, "Inventory authorization unavailable")
                })?;
            match state
                .authz
                .authorize_record_read(&principal, &operation_envelope, "read:source")
                .map_err(ApiFailure::from)
            {
                Ok(()) => {}
                Err(ApiFailure(error)) if error.error_code == ErrorCode::ForbiddenSpace => continue,
                Err(error) => return Err(error),
            }
            let receipt = repository
                .operation(&space, &head.operation_id)
                .await?
                .ok_or_else(|| {
                    ApiFailure::new(ErrorCode::NotReady, "Inventory operation unavailable")
                })?;
            if receipt.source_id != head.source_id || receipt.source_generation != head.generation {
                return Err(ApiFailure::new(
                    ErrorCode::NotReady,
                    "Inventory head changed; retry",
                ));
            }
            if visible == query.limit {
                // Only an authorized lookahead may establish a continuation. Retain
                // its observation for the same final policy fence as returned rows.
                observed.push((head, authorization, receipt));
                has_more = true;
                break 'pages;
            }
            visible += 1;
            last_visible_key = Some(elephant_storage::source_inventory::source_head_cursor_key(
                &head,
            ));
            let review = if query.review_due {
                let review = active_source_review(&state, &principal, &head).await?;
                if review.is_none() || authorization.source_deleted_at.is_some() {
                    observed.push((head, authorization, receipt));
                    continue;
                }
                review
            } else {
                None
            };
            let due_claims = if let Some(review) = &review {
                let Some(rows) =
                    review_claims::due(&state, &principal, &head, review, as_of).await?
                else {
                    observed.push((head, authorization, receipt));
                    continue;
                };
                rows
            } else {
                Vec::new()
            };
            let source = elephant_storage::SourceRepository::new(state.storage.clone())
                .get_with_deleted(&space, &head.source_id)
                .await?;
            if source
                .as_ref()
                .is_some_and(|source| SourceAuthorizationSnapshot::from(source) != authorization)
            {
                return Err(ApiFailure::new(
                    ErrorCode::NotReady,
                    "Inventory authorization changed; retry",
                ));
            }
            let mut row = elephant_types::publication_wire::head(&head, &receipt);
            row["external_source_id"] = json!(source
                .as_ref()
                .and_then(|source| source.external_id.as_deref()));
            row["source_type"] = json!(source.as_ref().map(|source| source.type_));
            if let Some(review) = review {
                row["decision"] = json!(review);
                row["claims"] = json!(due_claims);
            }
            sources.push(row);
            observed.push((head, authorization, receipt));
        }
        let Some(next) = page.next_key else {
            break;
        };
        after = Some(next);
    }
    // No cross-request snapshot promise; do reject changed observations within
    // this response, including reclassification after the initial ABAC check.
    for (head, authorization, receipt) in observed {
        if repository.head(&space, &head.source_id).await?.as_ref() != Some(&head)
            || repository
                .authorization_snapshot(&space, &head.source_id)
                .await?
                .as_ref()
                != Some(&authorization)
            || repository
                .operation(&space, &head.operation_id)
                .await?
                .as_ref()
                != Some(&receipt)
        {
            return Err(ApiFailure::new(
                ErrorCode::NotReady,
                "Source inventory changed while reading; retry",
            ));
        }
    }
    if let Some((assignment, epoch)) = assignment {
        if review_assignment(&state, &principal, &space).await? != assignment
            || canonical.observe_epoch(&space).await? != epoch
        {
            return Err(ApiFailure::new(
                ErrorCode::NotReady,
                "Source review assignment changed",
            ));
        }
    }
    let next_cursor = if has_more {
        last_visible_key
            .map(|after| encode_cursor(&state.cursor_secret, &space, &principal.subject, after))
            .transpose()?
    } else {
        None
    };
    Ok(Json(json!({"sources":sources,"next_cursor":next_cursor})))
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the existing dispatch future layout and ownership across the original await; Retain guard, repository and runtime owners through the original response or state transition scope"
)]
async fn mutate_source(
    state: &PublicSourcesState,
    principal: &Principal,
    space: &str,
    external_id: &str,
    action: &str,
    headers: &HeaderMap,
    input: LifecycleRequest,
) -> Result<AcceptedSource, ApiFailure> {
    require_space(state, principal, space, "write:source").await?;
    if !valid_identifier(&input.expected_generation, 256) {
        return Err(ApiFailure::new(
            ErrorCode::InvalidRequest,
            "Expected generation is required",
        ));
    }
    let publication = state.publication();
    let head = publication
        .external_head(space, SourceType::Manual, external_id)
        .await?
        .ok_or_else(|| ApiFailure::new(ErrorCode::NotFound, "Source head not found"))?;
    let authorized = authorize_source(state, principal, space, &head.source_id, true).await?;
    let identity = fingerprint(&json!([
        action,
        space,
        external_id,
        input.expected_generation
    ]))?;
    let request = SourceMutation {
        authorized_document: None,
        space_id: space.into(),
        source_id: head.source_id,
        expected: SourcePrecondition::Generation(input.expected_generation),
        idempotency_key: request_key(headers, &identity)?,
        request_fingerprint: identity,
        actor: principal.subject.clone(),
        authorized,
    };
    let receipt = if action == "erase" {
        publication.erase_live(request).await?
    } else {
        publication.retract(request).await?
    };
    let envelope = publication
        .operation_authorization(space, &receipt.operation_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::NotReady,
                "Operation authorization envelope unavailable",
            )
        })?;
    state
        .authz
        .authorize_record_read(principal, &envelope, "read:source")?;
    Ok(accepted_response(&receipt))
}

async fn lifecycle_action(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path((space, source_action)): Path<(String, String)>,
    headers: HeaderMap,
    body: Result<Json<LifecycleRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<AcceptedSource>), ApiFailure> {
    let (external_id, action) = source_action
        .rsplit_once(':')
        .ok_or_else(|| ApiFailure::new(ErrorCode::NotFound, "Unknown source operation"))?;
    if !matches!(action, "retract" | "erase") {
        return Err(ApiFailure::new(
            ErrorCode::NotFound,
            "Unknown source operation",
        ));
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(
            mutate_source(
                &state,
                &principal,
                &space,
                external_id,
                action,
                &headers,
                decode_body(body)?,
            )
            .await?,
        ),
    ))
}

async fn get_operation(
    State(state): State<Arc<PublicSourcesState>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
) -> Result<Json<OperationResponse>, ApiFailure> {
    let space = principal.space_id.as_deref().ok_or_else(|| {
        ApiFailure::new(
            ErrorCode::ForbiddenSpace,
            "Select the operation's space with X-Space-Id",
        )
    })?;
    require_space(&state, &principal, space, "read:source").await?;
    let receipt = state
        .publication()
        .operation(space, &id)
        .await?
        .ok_or_else(|| ApiFailure::new(ErrorCode::NotFound, "Operation not found"))?;
    let authorization = state
        .publication()
        .operation_authorization(space, &receipt.operation_id)
        .await?
        .ok_or_else(|| {
            ApiFailure::new(
                ErrorCode::Unavailable,
                "Operation authorization envelope unavailable",
            )
        })?;
    state
        .authz
        .authorize_record_read(&principal, &authorization, "read:source")?;
    Ok(Json(elephant_types::publication_wire::operation(&receipt)))
}

pub fn public_source_routes() -> Router<Arc<PublicSourcesState>> {
    // Axum parameters occupy whole segments. The POST handler parses the final
    // :retract/:erase suffix; PUT treats the complete segment as external identity.
    Router::new()
        .route("/v1/spaces/{space}/sources", get(list_sources))
        .route(
            "/v1/spaces/{space}/sources/{external_id}",
            put(put_source).post(lifecycle_action),
        )
        .route(
            "/v1/spaces/{space}/sources/{external_id}/head",
            get(get_head),
        )
        .route(
            "/v1/spaces/{space}/sources/{external_id}/decision",
            get(get_current_decision),
        )
        .route(
            "/v1/spaces/{space}/sources/{external_id}/revisions/{revision}/decision",
            get(get_revision_decision),
        )
        .route("/v1/operations/{id}", get(get_operation))
        .layer(DefaultBodyLimit::max(MAX_SOURCE_JSON_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::public_error::PublicError;

    include!("public_source_review_tests.rs");
    fn request(text: String) -> PutSourceRequest {
        PutSourceRequest {
            revision: "r1".into(),
            decision: None,
            title: None,
            text,
            media_type: "text/plain".into(),
            source_url: None,
            observed_at: Utc::now(),
            labels: BTreeMap::new(),
            expected_generation: None,
            reactivate: false,
            recreate_after_erasure: false,
            security: None,
            subjects: None,
            subjects_state: None,
            metadata: BTreeMap::new(),
        }
    }
    #[test]
    fn inventory_cursors_bind_space_caller_key_and_expiry() -> Result<(), ApiFailure> {
        let secret = b"inventory-test-key-at-least-32-bytes";
        let after = Uuid::new_v4().to_string();
        let token = encode_cursor(secret, "alpha", "service", after.clone())?;
        assert_eq!(decode_cursor(secret, "alpha", "service", &token)?, after);
        assert!(decode_cursor(secret, "beta", "service", &token).is_err());
        assert!(decode_cursor(secret, "alpha", "other", &token).is_err());
        assert!(decode_cursor(b"another-process-key", "alpha", "service", &token).is_err());
        let expired = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &InventoryCursor {
                version: 1,
                binding: cursor_binding("alpha", "service"),
                after,
                exp: Utc::now().timestamp() - 1,
            },
            &jsonwebtoken::EncodingKey::from_secret(secret),
        )
        .map_err(|_| ApiFailure::new(ErrorCode::Unavailable, "Test cursor encoding failed"))?;
        assert!(decode_cursor(secret, "alpha", "service", &expired).is_err());
        assert!(decode_cursor(secret, "alpha", "service", &"x".repeat(2049)).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn inventory_routes_page_physical_heads_and_keep_retracted_rows(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, _) = route_fixture(true).await?;
        let mut accepted = Vec::new();
        for external in ["one", "two", "with%2Fslash%3Acolon"] {
            let (status, receipt) = request_json(
                router.clone(),
                "PUT",
                &format!("/v1/spaces/alpha/sources/{external}"),
                json!({"revision":"r1","text":"source evidence","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            accepted.push(receipt);
        }
        let (status, _) = request_json(
            router.clone(),
            "POST",
            "/v1/spaces/alpha/sources/one:retract",
            json!({"expected_generation":accepted[0]["generation"]}),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        let mut path = "/v1/spaces/alpha/sources?limit=1".to_string();
        let mut rows = Vec::new();
        // A bounded test loop also catches a nonprogressing server cursor.
        for _ in 0..4 {
            let (status, page) = request_json(router.clone(), "GET", &path, Value::Null).await?;
            assert_eq!(status, StatusCode::OK);
            let page_rows = page["sources"].as_array().ok_or("missing sources")?;
            assert!(page_rows.len() <= 1);
            rows.extend(page_rows.iter().cloned());
            let Some(cursor) = page["next_cursor"].as_str() else {
                break;
            };
            path = format!("/v1/spaces/alpha/sources?limit=1&cursor={cursor}");
        }
        assert_eq!(rows.len(), 3);
        assert!(rows
            .iter()
            .any(|row| row["external_source_id"] == "one" && row["lifecycle"] == "retracted"));
        assert!(rows
            .iter()
            .any(|row| row["external_source_id"] == "with/slash:colon"));
        for row in rows {
            assert!(row["state"].is_string());
            assert!(accepted
                .iter()
                .any(|receipt| receipt["internal_source_id"] == row["internal_source_id"]));
        }
        for query in [
            "limit=0",
            "limit=101",
            "cursor=invalid",
            "unsupported=value",
        ] {
            let (status, body) = request_json(
                router.clone(),
                "GET",
                &format!("/v1/spaces/alpha/sources?{query}"),
                Value::Null,
            )
            .await?;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body["error_code"], "invalid_request");
        }
        Ok(())
    }

    async fn assert_due_inventory_access(
        state: &Arc<PublicSourcesState>,
        principal: &Principal,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut unassigned = principal.clone();
        unassigned.subject = "another-reader".into();
        let denied = list_sources(
            State(state.clone()),
            Extension(unassigned),
            Path("alpha".into()),
            Ok(Query(InventoryQuery {
                limit: 1,
                cursor: None,
                review_due: true,
            })),
        )
        .await
        .err()
        .ok_or("an unassigned caller was allowed to pull another reviewer's items")?;
        assert_eq!(denied.0.error_code, ErrorCode::ForbiddenSpace);
        let Json(due) = list_sources(
            State(state.clone()),
            Extension(principal.clone()),
            Path("alpha".into()),
            Ok(Query(InventoryQuery {
                limit: 1,
                cursor: None,
                review_due: true,
            })),
        )
        .await?;
        assert_eq!(due, json!({"sources":[],"next_cursor":null}));
        Ok(())
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn inventory_continuations_never_enumerate_denied_heads(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, storage) = route_fixture(true).await?;
        for index in 0..3 {
            let (status, _) = request_json(
                router.clone(),
                "PUT",
                &format!("/v1/spaces/alpha/sources/hidden-{index}"),
                json!({"revision":"r1","text":"classified source","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null,
                    "decision":fixture_decision("r1","2001-01-01T00:00:00Z"),
                    "security":{"policy_id":"default","level":9,"labels":[],"handling":[]}}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        let state = Arc::new(PublicSourcesState::new(
            storage.clone(),
            Arc::new(AuthzService::new()),
            Arc::new(RuntimeManager::new_preconfigured(storage)),
        ));
        grant_review(&state.storage, "reader").await?;
        let principal = Principal {
            subject: "reader".into(),
            space_id: Some("alpha".into()),
            scopes: vec!["read:source".into(), "review:source".into()],
            ..Principal::default()
        };
        let Json(empty) = list_sources(
            State(state.clone()),
            Extension(principal.clone()),
            Path("alpha".into()),
            Ok(Query(InventoryQuery {
                limit: 1,
                cursor: None,
                review_due: false,
            })),
        )
        .await?;
        assert_eq!(empty, json!({"sources":[],"next_cursor":null}));
        assert_due_inventory_access(&state, &principal).await?;
        for index in 0..3 {
            let (status, _) = request_json(
                router.clone(),
                "PUT",
                &format!("/v1/spaces/alpha/sources/visible-{index}"),
                json!({"revision":"r1","text":"readable source","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        let mut cursor = None;
        let mut visible = std::collections::BTreeSet::new();
        for index in 0..3 {
            let Json(page) = list_sources(
                State(state.clone()),
                Extension(principal.clone()),
                Path("alpha".into()),
                Ok(Query(InventoryQuery {
                    limit: 1,
                    cursor,
                    review_due: false,
                })),
            )
            .await?;
            let rows = page["sources"].as_array().ok_or("missing sources")?;
            assert_eq!(
                rows.len(),
                1,
                "denied rows must not create extra empty pages"
            );
            let external = rows[0]["external_source_id"]
                .as_str()
                .ok_or("missing external")?;
            assert!(external.starts_with("visible-"));
            assert!(visible.insert(external.to_string()));
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            assert_eq!(cursor.is_some(), index < 2);
            if let Some(token) = &cursor {
                let after = decode_cursor(&state.cursor_secret, "alpha", "reader", token)?;
                let head = state
                    .publication()
                    .external_head("alpha", SourceType::Manual, external)
                    .await?
                    .ok_or("missing visible head")?;
                assert_eq!(
                    after,
                    elephant_storage::source_inventory::source_head_cursor_key(&head)
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn managed_listener_keeps_inventory_cursor_across_requests(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use axum::body::{to_bytes, Body};
        use axum::http::Request;
        use jsonwebtoken::{encode, EncodingKey, Header};
        use tower::ServiceExt as _;

        let (writer, storage) = route_fixture(true).await?;
        for id in ["one", "two"] {
            let (status, _) = request_json(
                writer.clone(),
                "PUT",
                &format!("/v1/spaces/alpha/sources/{id}"),
                json!({"revision":"r1","text":"readable source","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        let secret = "synthetic-managed-cursor-test-secret";
        let app = crate::managed_api_router(
            crate::AuthConfig {
                secret: secret.into(),
                ..Default::default()
            },
            Arc::new(RuntimeManager::new_with_storage_for_tests(storage)),
        )
        .await?;
        let now = Utc::now().timestamp();
        let claims: crate::auth::Claims = serde_json::from_value(json!({
            "sub":"reader", "iat":now, "exp":now+300, "space_id":"alpha", "scopes":["read:source"],
            "clearances":[{"policy_id":"default","max_level":0,"labels":[],"handling_allow":[]}]
        }))?;
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )?;
        let mut path = String::from("/v1/spaces/alpha/sources?limit=1");
        let mut seen = std::collections::BTreeSet::new();
        for index in 0..2 {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(&path)
                        .header("Authorization", format!("Bearer {token}"))
                        .header("X-Space-Id", "alpha")
                        .body(Body::empty())?,
                )
                .await?;
            let status = response.status();
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 32768).await?)?;
            assert_eq!(status, StatusCode::OK, "{body}");
            let rows = body["sources"].as_array().ok_or("missing sources")?;
            assert_eq!(rows.len(), 1);
            assert!(seen.insert(
                rows[0]["external_source_id"]
                    .as_str()
                    .ok_or("missing source ID")?
                    .to_owned()
            ));
            if index == 0 {
                let cursor = body["next_cursor"].as_str().ok_or("missing continuation")?;
                path.push_str("&cursor=");
                path.push_str(cursor);
            } else {
                assert!(body["next_cursor"].is_null());
            }
        }
        Ok(())
    }

    #[test]
    fn decoded_utf8_bytes_define_the_source_limit() {
        let mut input = request("é".repeat(1_000_000));
        assert!(input.validate().is_ok());
        input.text.push('x');
        assert!(matches!(
            input.validate(),
            Err(ApiFailure(PublicError {
                error_code: ErrorCode::PayloadTooLarge,
                ..
            }))
        ));
    }
    #[test]
    fn labels_and_deliberate_lifecycle_flags_are_validated() {
        let mut input = request("{\"structured\":true}".into());
        input.labels.insert(
            "initiative".into(),
            SourceLabel::List(vec!["a".into(), "b".into()]),
        );
        assert!(input.validate().is_ok());
        input
            .labels
            .insert("initiative".into(), SourceLabel::List(vec![]));
        assert!(input.validate().is_err());
        input.labels.clear();
        input.reactivate = true;
        assert!(input.validate().is_err());
        input.expected_generation = Some("current".into());
        assert!(input.validate().is_ok());
        input.recreate_after_erasure = true;
        assert!(input.validate().is_err());
    }
    #[test]
    fn semantic_fingerprint_ignores_observation_and_retry_precondition() -> Result<(), ApiFailure> {
        let base = BaseFields::new(
            RecordId::new_v4(TableName::Source),
            "alpha".into(),
            "service".into(),
        );
        let mut input = request("exact evidence".into());
        let original = source_fingerprint("alpha", "external", &input, &base)?;
        input.observed_at += chrono::Duration::hours(1);
        input.expected_generation = Some("newly-read".into());
        assert_eq!(
            original,
            source_fingerprint("alpha", "external", &input, &base)?
        );
        input
            .labels
            .insert("scope".into(), SourceLabel::Scalar("changed".into()));
        assert_ne!(
            original,
            source_fingerprint("alpha", "external", &input, &base)?
        );
        Ok(())
    }
    #[test]
    fn an_absent_title_keeps_the_fingerprint_and_the_staged_title_of_before(
    ) -> Result<(), ApiFailure> {
        let base = BaseFields::new(
            RecordId::new_v4(TableName::Source),
            "alpha".into(),
            "service".into(),
        );
        let mut input = request("exact evidence".into());
        // The request fingerprint exactly as it was computed before `title` existed.
        let before = fingerprint(
            &json!({"space":"alpha","external_source_id":"external","revision":input.revision,"text":input.text,"media_type":input.media_type,"source_url":input.source_url,"labels":input.labels,"metadata":input.metadata,"security":base.security,"subjects":base.subjects,"subjects_state":base.subjects_state,"reactivate":input.reactivate,"recreate_after_erasure":input.recreate_after_erasure}),
        )?;
        assert_eq!(
            before,
            source_fingerprint("alpha", "external", &input, &base)?
        );
        assert_eq!(staged_title(&input, "external"), "external");
        input.title = Some("Email: Synthetic subject".into());
        assert_ne!(
            before,
            source_fingerprint("alpha", "external", &input, &base)?
        );
        assert_eq!(staged_title(&input, "external"), "Email: Synthetic subject");
        Ok(())
    }
    #[test]
    fn a_null_title_is_an_absent_title() -> Result<(), Box<dyn std::error::Error>> {
        let base = BaseFields::new(
            RecordId::new_v4(TableName::Source),
            "alpha".into(),
            "service".into(),
        );
        let omitted: PutSourceRequest = serde_json::from_value(
            json!({"revision":"r1","text":"exact evidence",
            "media_type":"text/plain","observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
        )?;
        let null: PutSourceRequest = serde_json::from_value(
            json!({"revision":"r1","title":null,"text":"exact evidence",
            "media_type":"text/plain","observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
        )?;
        assert_eq!(null.title, None);
        assert!(null.validate().is_ok());
        assert_eq!(
            source_fingerprint("alpha", "external", &null, &base)?,
            source_fingerprint("alpha", "external", &omitted, &base)?
        );
        assert_eq!(staged_title(&null, "external"), "external");
        Ok(())
    }
    #[test]
    fn a_title_is_a_bounded_trimmed_line() {
        let mut input = request("exact evidence".into());
        for bad in [
            "",
            "   ",
            "\t",
            " leading",
            "trailing ",
            "two\nlines",
            &"x".repeat(1_025),
        ] {
            input.title = Some(bad.to_owned());
            assert!(input.validate().is_err(), "{bad:?}");
        }
        input.title = Some("Email: Ämne med åäö".into());
        assert!(input.validate().is_ok());
    }
    #[test]
    fn internal_erasing_never_leaks_as_a_public_lifecycle() {
        assert_eq!(head_lifecycle(SourceVisibility::Erasing), "erased");
        assert_eq!(head_lifecycle(SourceVisibility::Erased), "erased");
        assert_eq!(head_lifecycle(SourceVisibility::Retracted), "retracted");
    }
    async fn route_fixture(
        configure: bool,
    ) -> Result<(Router, StorageClient), Box<dyn std::error::Error>> {
        let storage = StorageClient::new_embedded().await?;
        route_fixture_on(storage, configure).await
    }
    /// Both storage backends: the embedded store and `SurrealDB` (in memory).
    async fn backends() -> Result<Vec<StorageClient>, Box<dyn std::error::Error>> {
        Ok(vec![
            StorageClient::new_embedded().await?,
            StorageClient::new_memory().await?,
        ])
    }
    async fn staged_title_of(
        storage: &StorageClient,
        receipt: &Value,
        revision: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let source_id: RecordId = serde_json::from_value(receipt["internal_source_id"].clone())?;
        let stored = SourcePublicationRepository::new(storage.clone())
            .revision("alpha", &source_id, revision)
            .await?
            .ok_or("revision not stored")?;
        Ok(stored
            .source
            .manual_doc_template()?
            .ok_or("no staged document")?
            .title)
    }
    async fn route_fixture_on(
        storage: StorageClient,
        configure: bool,
    ) -> Result<(Router, StorageClient), Box<dyn std::error::Error>> {
        use elephant_storage::Repository;
        if configure {
            let config: elephant_types::records::SpaceConfig = serde_json::from_value(
                json!({"id":RecordId::new_v4(TableName::SpaceConfig),"space_id":"alpha","created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"operator","security":{"policy_id":"default","level":0,"labels":[],"handling":[]},"provenance":{},"subjects":[],"subjects_state":"complete","embedding_provider":"fake","embedding_model":"fixture","embedding_dims":3,"purpose":null,"skill":null,"processing":null}),
            )?;
            SpaceConfigRepository::new(storage.clone())
                .create(config)
                .await?;
        }
        let runtime = Arc::new(RuntimeManager::new_with_storage_for_tests(storage.clone()));
        let state = Arc::new(PublicSourcesState::new(
            storage.clone(),
            Arc::new(AuthzService::new()),
            runtime,
        ));
        let principal = Principal {
            subject: "service".into(),
            space_id: Some("alpha".into()),
            bypass_abac: true,
            ..Principal::default()
        };
        Ok((
            public_source_routes()
                .with_state(state)
                .layer(Extension(principal)),
            storage,
        ))
    }
    async fn request_json(
        router: Router,
        method: &str,
        path: &str,
        body: Value,
    ) -> Result<(StatusCode, Value), Box<dyn std::error::Error>> {
        request_json_with_key(router, method, path, body, None).await
    }
    async fn request_json_with_key(
        router: Router,
        method: &str,
        path: &str,
        body: Value,
        key: Option<&str>,
    ) -> Result<(StatusCode, Value), Box<dyn std::error::Error>> {
        use tower::ServiceExt;
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        let response = router
            .oneshot(request.body(axum::body::Body::from(serde_json::to_vec(&body)?))?)
            .await?;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 32_768).await?;
        Ok((status, serde_json::from_slice(&bytes)?))
    }

    #[tokio::test]
    async fn source_text_nul_is_rejected_before_acceptance(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let path = "/v1/spaces/alpha/sources/example";
        let key = Some("source-text-check");
        let stores = backends().await?;
        for storage in stores {
            let (router, _) = route_fixture_on(storage, true).await?;
            let mut input = json!({
                "revision": "r1",
                "text": "private\0evidence",
                "media_type": "text/plain",
                "observed_at": "2026-10-06T20:11:00Z",
                "expected_generation": null
            });
            let (status, error) =
                request_json_with_key(router.clone(), "PUT", path, input.clone(), key).await?;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(error["error_code"], "invalid_request");
            assert_eq!(error["retryable"], false);
            assert_eq!(
                error["details"],
                json!({"field": "text", "reason": "contains_nul"})
            );
            assert!(!error.to_string().contains("private"));

            let (status, _) =
                request_json(router.clone(), "GET", &format!("{path}/head"), Value::Null).await?;
            assert_eq!(status, StatusCode::NOT_FOUND);

            // A literal escape and ordinary whitespace are valid document content.
            input["text"] = json!("Résumé\n\tliteral \\u0000");
            let (status, _) = request_json_with_key(router, "PUT", path, input, key).await?;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_title_names_the_staged_document_and_no_title_keeps_the_external_id(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let clients = backends().await?;
        for storage in clients {
            let (router, storage) = route_fixture_on(storage, true).await?;
            let (status, titled) = request_json(
                router.clone(),
                "PUT",
                "/v1/spaces/alpha/sources/titled",
                json!({"revision":"r1","title":"Email: Synthetic subject","text":"source evidence",
                    "media_type":"text/plain","observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(
                staged_title_of(&storage, &titled, "r1").await?,
                "Email: Synthetic subject"
            );
            let (status, untitled) = request_json(
                router.clone(),
                "PUT",
                "/v1/spaces/alpha/sources/untitled",
                json!({"revision":"r1","text":"source evidence","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(
                staged_title_of(&storage, &untitled, "r1").await?,
                "untitled"
            );
            let (status, null_titled) = request_json(
                router.clone(),
                "PUT",
                "/v1/spaces/alpha/sources/null-titled",
                json!({"revision":"r1","title":null,"text":"source evidence","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(
                staged_title_of(&storage, &null_titled, "r1").await?,
                "null-titled"
            );
            for blank in ["", "   "] {
                let (status, error) = request_json(
                    router.clone(),
                    "PUT",
                    "/v1/spaces/alpha/sources/blank-titled",
                    json!({"revision":"r1","title":blank,"text":"source evidence","media_type":"text/plain",
                        "observed_at":"2026-10-06T20:11:00Z","expected_generation":null}),
                )
                .await?;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{blank:?}");
                assert_eq!(error["error_code"], "invalid_request");
            }
            let (status, _) = request_json(
                router,
                "GET",
                "/v1/spaces/alpha/sources/blank-titled/head",
                Value::Null,
            )
            .await?;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "a refused title staged nothing"
            );
        }
        Ok(())
    }
    #[tokio::test]
    async fn a_revision_accepted_without_a_title_replays_and_a_title_is_new_content(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let clients = backends().await?;
        for storage in clients {
            let (router, storage) = route_fixture_on(storage, true).await?;
            let path = "/v1/spaces/alpha/sources/legacy";
            let untitled = json!({"revision":"r1","text":"source evidence","media_type":"text/plain",
                "observed_at":"2026-10-06T20:11:00Z","expected_generation":null});
            let (status, first) =
                request_json_with_key(router.clone(), "PUT", path, untitled.clone(), Some("k1"))
                    .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            // The same request under its key: the same operation, as before.
            let (status, replay) =
                request_json_with_key(router.clone(), "PUT", path, untitled.clone(), Some("k1"))
                    .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(replay["operation_id"], first["operation_id"]);
            // A fresh intent for the same revision, still without a title, re-accepts.
            let mut again = untitled.clone();
            again["expected_generation"] = first["generation"].clone();
            let (status, reaccepted) =
                request_json_with_key(router.clone(), "PUT", path, again.clone(), Some("k2"))
                    .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_ne!(reaccepted["operation_id"], first["operation_id"]);
            // A title is content: the same revision with one is a different request.
            let mut titled = again;
            titled["title"] = json!("Email: Synthetic subject");
            titled["expected_generation"] = reaccepted["generation"].clone();
            let (status, error) =
                request_json_with_key(router.clone(), "PUT", path, titled.clone(), Some("k3"))
                    .await?;
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(error["error_code"], "conflict_generation");
            // Nothing moved: the head is the re-accepted one and the stored revision
            // keeps the title it was accepted with (the storage layer's
            // immutable_revision_conflict, pinned in source_publication's tests).
            let (_, head) =
                request_json(router.clone(), "GET", &format!("{path}/head"), Value::Null).await?;
            assert_eq!(head["generation"], reaccepted["generation"]);
            assert_eq!(head["operation_id"], reaccepted["operation_id"]);
            assert_eq!(staged_title_of(&storage, &first, "r1").await?, "legacy");
            let (status, _) =
                request_json_with_key(router.clone(), "PUT", path, titled.clone(), Some("k1"))
                    .await?;
            assert_eq!(status, StatusCode::CONFLICT);
            // A new revision carries its title.
            titled["revision"] = json!("r2");
            let (status, second) =
                request_json_with_key(router.clone(), "PUT", path, titled, Some("k4")).await?;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(
                staged_title_of(&storage, &second, "r2").await?,
                "Email: Synthetic subject"
            );
            assert_eq!(staged_title_of(&storage, &first, "r1").await?, "legacy");
        }
        Ok(())
    }
    /// The source's current operation fails terminally, as a stage worker records it.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the repository owners alive through the whole failure fixture"
    )]
    async fn fail_terminally(
        storage: &StorageClient,
        source_id: &RecordId,
    ) -> Result<elephant_types::publication::SourceHead, Box<dyn std::error::Error>> {
        use elephant_storage::Repository;
        use elephant_types::records::{WorkItem, WorkItemStatus};
        let publication = SourcePublicationRepository::new(storage.clone());
        let head = publication
            .head("alpha", source_id)
            .await?
            .ok_or("no head")?;
        let fence = PublicationFence {
            source_id: source_id.clone(),
            generation: head.generation.clone(),
            revision_id: head.desired_revision.clone().ok_or("no desired revision")?,
            operation_id: head.operation_id.clone(),
        };
        let work = elephant_storage::WorkItemRepository::new(storage.clone());
        let item = work
            .create(WorkItem {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::WorkItem),
                    "alpha".into(),
                    "test".into(),
                ),
                kind: "extract_assertions".into(),
                payload: json!({"_publication":fence}),
                status: WorkItemStatus::Runnable,
                priority: 0,
                idempotency_key: "republish-title".into(),
                attempts: 0,
                lease_expires_at: None,
                leased_by: None,
                run_after: None,
                last_error: None,
            })
            .await?;
        let claimed = work
            .claim_with_lease(
                "alpha",
                &item.base.id,
                "worker",
                Utc::now() + chrono::Duration::minutes(5),
            )
            .await?
            .ok_or("not claimed")?;
        publication
            .record_execution_state(
                "alpha",
                &fence,
                &elephant_storage::work_attempt_repository::fence_from_claim(&claimed)?,
                OperationState::FailedTerminal,
                Some("terminal_failure"),
            )
            .await?;
        Ok(head)
    }
    #[tokio::test]
    async fn a_republish_keeps_the_title_the_revision_was_stored_with(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let clients = backends().await?;
        for storage in clients {
            if storage.embedded_store().is_none() {
                storage
                    .query_checked(include_str!(
                        "../../../../crates/migrations/sql/032_work_recovery.surql"
                    ))
                    .await?;
            }
            let (router, storage) = route_fixture_on(storage, true).await?;
            for (external, title) in [
                ("titled", Some("Email: Synthetic subject")),
                ("untitled", None),
            ] {
                let mut body = json!({"revision":"r1","text":"source evidence","media_type":"text/plain",
                    "observed_at":"2026-10-06T20:11:00Z","expected_generation":null});
                if let Some(title) = title {
                    body["title"] = json!(title);
                }
                let (status, receipt) = request_json(
                    router.clone(),
                    "PUT",
                    &format!("/v1/spaces/alpha/sources/{external}"),
                    body,
                )
                .await?;
                assert_eq!(status, StatusCode::ACCEPTED);
                let source_id: RecordId =
                    serde_json::from_value(receipt["internal_source_id"].clone())?;
                let head = fail_terminally(&storage, &source_id).await?;
                let (republished, revision) = SourcePublicationRepository::new(storage.clone())
                    .republish_failed("alpha", &source_id, &head.generation, "r1")
                    .await?;
                assert_ne!(republished.operation_id, head.operation_id);
                let expected = title.unwrap_or(external);
                let staged = revision
                    .source
                    .manual_doc_template()?
                    .ok_or("no staged document")?;
                assert_eq!(
                    staged.title, expected,
                    "the re-admitted input keeps its title"
                );
                assert_eq!(staged_title_of(&storage, &receipt, "r1").await?, expected);
            }
        }
        Ok(())
    }
    #[tokio::test]
    async fn fresh_intent_and_current_generation_reaccept_a_historical_revision(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, _) = route_fixture(true).await?;
        let path = "/v1/spaces/alpha/sources/reaccept";
        let original = json!({"revision":"content-A","text":"immutable A","media_type":"text/plain",
            "observed_at":"2026-10-06T20:11:00Z","expected_generation":null});
        let (status, first) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            original.clone(),
            Some("intent-A1"),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        let mut replacement = original.clone();
        replacement["revision"] = json!("content-B");
        replacement["text"] = json!("immutable B");
        replacement["expected_generation"] = first["generation"].clone();
        let (status, second) =
            request_json_with_key(router.clone(), "PUT", path, replacement, Some("intent-B"))
                .await?;
        assert_eq!(status, StatusCode::ACCEPTED);

        let (status, historical) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            original.clone(),
            Some("intent-A1"),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(historical["operation_id"], first["operation_id"]);
        let (_, head) =
            request_json(router.clone(), "GET", &format!("{path}/head"), Value::Null).await?;
        assert_eq!(head["generation"], second["generation"]);

        let (status, error) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            original.clone(),
            Some("intent-without-cas"),
        )
        .await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error["error_code"], "conflict_generation");
        let mut reaccept = original;
        reaccept["expected_generation"] = second["generation"].clone();
        let (status, third) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            reaccept.clone(),
            Some("intent-A2"),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_ne!(third["operation_id"], first["operation_id"]);
        assert_ne!(third["generation"], second["generation"]);
        assert_eq!(third["desired_revision"], "content-A");
        assert_eq!(third["internal_source_id"], first["internal_source_id"]);

        let (status, replay) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            reaccept.clone(),
            Some("intent-A2"),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(replay["operation_id"], third["operation_id"]);
        let (status, error) = request_json_with_key(
            router.clone(),
            "PUT",
            path,
            reaccept.clone(),
            Some("unseen-stale-intent"),
        )
        .await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error["error_code"], "conflict_generation");
        reaccept["expected_generation"] = third["generation"].clone();
        reaccept["text"] = json!("changed payload under content-A");
        let (status, error) =
            request_json_with_key(router.clone(), "PUT", path, reaccept, Some("changed-A")).await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error["error_code"], "conflict_generation");
        let (_, head) = request_json(router, "GET", &format!("{path}/head"), Value::Null).await?;
        assert_eq!(head["generation"], third["generation"]);
        assert_eq!(head["operation_id"], third["operation_id"]);
        assert_eq!(head["state"], "pending");
        Ok(())
    }
    #[tokio::test]
    async fn absent_source_and_absent_space_have_distinct_public_errors(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, _) = route_fixture(false).await?;
        let (status, body) = request_json(
            router,
            "GET",
            "/v1/spaces/alpha/sources/example/head",
            Value::Null,
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error_code"], "unknown_space");
        let (router, _) = route_fixture(true).await?;
        let (status, body) = request_json(
            router,
            "GET",
            "/v1/spaces/alpha/sources/example/head",
            Value::Null,
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error_code"], "not_found");
        Ok(())
    }
    #[tokio::test]
    async fn public_acceptance_replays_observations_and_requires_replacement_generation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, _) = route_fixture(true).await?;
        let mut input = json!({"revision":"r1","text":"exact UTF-8 evidence é","media_type":"text/plain","source_url":null,"observed_at":"2026-10-06T20:11:00Z","labels":{"scope":["one","two"]},"expected_generation":null});
        let (status, first) = request_json(
            router.clone(),
            "PUT",
            "/v1/spaces/alpha/sources/example",
            input.clone(),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert!(first["generation"]
            .as_str()
            .is_some_and(|value| !value.is_empty()));
        input["observed_at"] = json!("2026-10-07T20:11:00Z");
        let (status, replay) = request_json(
            router.clone(),
            "PUT",
            "/v1/spaces/alpha/sources/example",
            input.clone(),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(first, replay);
        input["revision"] = json!("r2");
        input["text"] = json!("replacement");
        let (status, conflict) = request_json(
            router.clone(),
            "PUT",
            "/v1/spaces/alpha/sources/example",
            input.clone(),
        )
        .await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(conflict["error_code"], "conflict_generation");
        input["expected_generation"] = first["generation"].clone();
        let (status, second) = request_json(
            router.clone(),
            "PUT",
            "/v1/spaces/alpha/sources/example",
            input,
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_ne!(first["generation"], second["generation"]);
        let (status, head) = request_json(
            router,
            "GET",
            "/v1/spaces/alpha/sources/example/head",
            Value::Null,
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(head["desired_revision"], "r2");
        assert_eq!(head["state"], "pending");
        assert_eq!(head["lifecycle"], "active");
        assert!(head.get("text").is_none());
        Ok(())
    }
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original test fixture and route-state owners alive through the complete assertion scope"
    )]
    async fn metadata_only_operation_reads_still_require_original_classification(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (router, storage) = route_fixture(true).await?;
        let (_,accepted)=request_json(router,"PUT","/v1/spaces/alpha/sources/classified",json!({"revision":"r1","text":"classified source payload","media_type":"text/plain","observed_at":"2026-10-06T20:11:00Z","security":{"policy_id":"default","level":2,"labels":[],"handling":[]}})).await?;
        let operation = accepted["operation_id"].as_str().ok_or("missing receipt")?;
        for (level, expected) in [(0, StatusCode::FORBIDDEN), (3, StatusCode::OK)] {
            let principal = Principal {
                subject: "metadata-reader".into(),
                space_id: Some("alpha".into()),
                scopes: vec!["read:source".into()],
                security_level: level,
                ..Principal::default()
            };
            let runtime = Arc::new(RuntimeManager::new_with_storage_for_tests(storage.clone()));
            let state = Arc::new(PublicSourcesState::new(
                storage.clone(),
                Arc::new(AuthzService::new()),
                runtime,
            ));
            let reader = public_source_routes()
                .with_state(state)
                .layer(Extension(principal));
            let (status, body) = request_json(
                reader,
                "GET",
                &format!("/v1/operations/{operation}"),
                Value::Null,
            )
            .await?;
            assert_eq!(status, expected);
            assert!(body.get("text").is_none());
        }
        Ok(())
    }
}
