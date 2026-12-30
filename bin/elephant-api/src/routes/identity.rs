//! Identity API routes.
//!
//! Implements the following endpoints:
//! - POST /v1/identity/candidates - Create identity candidate
//! - GET /v1/identity/candidates - List pending identity candidates
//! - POST /v1/identity/merge - Merge two entities

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use elephant_extensions::load_runtime_reference_registry_from_env;
use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::public_mutation::{inherit_public_envelope, PublicMutation};
use elephant_storage::{
    parse_id, EntityIdentityKeyRepository, EntityMergeRepository, EntityRepository,
    IdentityCandidateRepository, RelRepository, Repository, StorageClient, SystemEventRepository,
};
use elephant_types::ids::TableName;
use elephant_types::records::base::{Security, SubjectsState};
use elephant_types::records::{Entity, IdentityCandidate, IdentityCandidateStatus, MergeStrategy};

use crate::routes::entities::ApiError;

use crate::auth::Principal as AuthPrincipal;
use crate::authz::AuthzState;
use crate::routes::require_space_id;

#[path = "protected_identity.rs"]
mod protected;

#[allow(dead_code)]
fn remove_nulls(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            for v in map.values_mut() {
                remove_nulls(v);
            }
        }
        serde_json::Value::Array(arr) => {
            for v in arr.iter_mut() {
                remove_nulls(v);
            }
        }
        _ => {}
    }
}

/// Identity-specific application state.
#[derive(Clone)]
pub struct IdentityState {
    decision_secret: Arc<[u8]>,
    /// Shared storage client (used for transactions).
    pub storage: StorageClient,
    /// Identity candidate repository.
    pub candidate_repo: IdentityCandidateRepository,
    /// Entity repository for merge operations.
    pub entity_repo: EntityRepository,
    /// Relationship repository for repointing during merge.
    pub rel_repo: RelRepository,
    /// Event repository for repointing during merge.
    pub event_repo: SystemEventRepository,
    /// Entity merge repository for lineage tracking.
    pub merge_repo: EntityMergeRepository,
    /// Identity key repository (source-of-truth for stable keys).
    #[allow(dead_code)]
    pub identity_key_repo: EntityIdentityKeyRepository,
    /// Authorization service.
    pub authz: AuthzState,
}

impl IdentityState {
    /// Creates new identity state from a storage client.
    #[must_use]
    pub fn new(client: StorageClient, authz: AuthzState) -> Self {
        Self::with_decision_secret(
            client,
            authz,
            super::public_sources::PublicSourcesState::new_cursor_secret(),
        )
    }

    pub(crate) fn with_decision_secret(
        client: StorageClient,
        authz: AuthzState,
        decision_secret: Arc<[u8]>,
    ) -> Self {
        Self {
            decision_secret,
            storage: client.clone(),
            candidate_repo: IdentityCandidateRepository::new(client.clone()),
            entity_repo: EntityRepository::new(client.clone()),
            rel_repo: RelRepository::new(client.clone()),
            event_repo: SystemEventRepository::new(client.clone()),
            merge_repo: EntityMergeRepository::new(client.clone()),
            identity_key_repo: EntityIdentityKeyRepository::new(client),
            authz,
        }
    }
}

/// Create identity candidate request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateCandidateRequest {
    /// The candidate data.
    #[serde(flatten)]
    pub candidate: IdentityCandidate,
}

/// List candidates query parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListCandidatesQuery {
    /// Space ID to filter candidates.
    #[serde(default)]
    pub space_id: Option<String>,
    /// Only return pending candidates.
    #[serde(default)]
    pub pending_only: bool,
    /// Candidate decision status.
    #[serde(default)]
    pub status: Option<IdentityCandidateStatus>,
    /// Filter by either member of a candidate pair.
    #[serde(default)]
    pub entity_id: Option<String>,
    /// Resume after the last returned candidate ID.
    #[serde(default)]
    pub after: Option<String>,
    /// Minimum confidence threshold.
    #[serde(default)]
    pub min_confidence: Option<f64>,
    /// Maximum results to return.
    #[serde(default = "default_limit")]
    pub limit: usize,
}

const fn default_limit() -> usize {
    50
}

/// Merge request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeRequest {
    /// First entity to merge.
    pub entity_a: String,
    /// Second entity to merge.
    pub entity_b: String,
    /// Merge strategy to apply.
    pub strategy: MergeStrategy,
}

/// Merge response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeResponse {
    /// The surviving entity.
    pub entity: Entity,
    /// Every entity redirected by this commit.
    #[serde(default)]
    pub merged_ids: Vec<String>,
    /// Message about the merge.
    pub message: String,
    /// Number of relationships repointed.
    pub relationships_repointed: usize,
    /// Number of events repointed.
    pub events_repointed: usize,
    /// Entity merge lineage record IDs.
    pub merge_record_ids: Vec<String>,
}

type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

/// POST /v1/identity/candidates - Create identity candidate.
async fn create_candidate(
    State(state): State<Arc<IdentityState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<CreateCandidateRequest>,
) -> Result<(StatusCode, Json<IdentityCandidate>), (StatusCode, Json<ApiError>)> {
    // Override space_id with principal's space to prevent cross-space writes
    let mut candidate = req.candidate;
    candidate.base.space_id = require_space_id(&principal)?;
    // A public caller speaks only for its authenticated principal.
    candidate.proposed_by.clone_from(&principal.subject);
    if candidate.status == IdentityCandidateStatus::Pending {
        candidate.decided_by = None;
        candidate.decided_at = None;
    } else {
        candidate.decided_by = Some(principal.subject.clone());
        candidate.decided_at = Some(chrono::Utc::now());
    }

    let mut mutation = PublicMutation::begin(state.storage.clone(), &candidate.base.space_id)
        .await
        .map_err(crate::public_error::legacy_storage_failure)?;
    for id in [candidate.entity_a.id(), candidate.entity_b.id()] {
        let entity = state
            .entity_repo
            .get(&candidate.base.space_id, id)
            .await
            .map_err(crate::public_error::legacy_storage_failure)?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    Json(ApiError::not_found("Identity target", &id.to_string())),
                )
            })?;
        state
            .authz
            .authorize_record_read(&principal, &entity, "read:entity")
            .map_err(|error| {
                (
                    StatusCode::FORBIDDEN,
                    Json(ApiError::validation(error.message)),
                )
            })?;
        inherit_public_envelope(&mut candidate.base, &entity.base).map_err(|error| {
            (
                StatusCode::FORBIDDEN,
                Json(ApiError::validation(error.to_string())),
            )
        })?;
        mutation.depend_on(CanonicalRecord::Entity(Box::new(entity)));
    }
    state
        .authz
        .authorize_record_write(&principal, &candidate, "write:entity")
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
        .authorize_record_read(&principal, &candidate, "read:entity")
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

    match mutation.create(candidate, &principal.subject).await {
        Ok(candidate) => {
            state
                .authz
                .authorize_record_read(&principal, &candidate, "read:entity")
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

            Ok((StatusCode::CREATED, Json(candidate)))
        }
        Err(error) => Err(crate::public_error::legacy_storage_failure(error)),
    }
}

fn candidate_query_id(
    value: Option<&str>,
    table: TableName,
) -> Result<Option<elephant_types::RecordId>, String> {
    value
        .map(|value| {
            let id = parse_id(value, table).map_err(|error| error.to_string())?;
            if id.table() != table {
                return Err(format!("expected {table} ID"));
            }
            Ok(id)
        })
        .transpose()
}

/// GET /v1/identity/candidates - List identity candidates.
async fn list_candidates(
    State(state): State<Arc<IdentityState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Query(query): Query<ListCandidatesQuery>,
) -> ApiResult<Vec<IdentityCandidate>> {
    let space_id = require_space_id(&principal)?;
    if let Some(req_space_id) = &query.space_id {
        if req_space_id != &space_id {
            return Err((
                StatusCode::FORBIDDEN,
                Json(ApiError::validation("Access to space denied")),
            ));
        }
    }

    let policy_id = state
        .authz
        .to_abac_principal(&principal)
        .clearances
        .first()
        .map_or_else(|| "default".to_string(), |c| c.policy_id.clone());
    let record = elephant_policy::RecordAttributes {
        space_id: space_id.clone(),
        security: Security {
            policy_id,
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        },
        subjects: Vec::new(),
        subjects_state: SubjectsState::Complete,
    };
    state
        .authz
        .evaluate(&principal, &record, "read:entity")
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

    let invalid = |message: String| (StatusCode::BAD_REQUEST, Json(ApiError::validation(message)));
    let entity =
        candidate_query_id(query.entity_id.as_deref(), TableName::Entity).map_err(invalid)?;
    let after = candidate_query_id(query.after.as_deref(), TableName::IdentityCandidate)
        .map_err(invalid)?;
    if query
        .min_confidence
        .is_some_and(|min| !(0.0..=1.0).contains(&min))
    {
        return Err(invalid("min_confidence must be in [0, 1]".into()));
    }
    if query.pending_only
        && query
            .status
            .is_some_and(|status| status != IdentityCandidateStatus::Pending)
    {
        return Err(invalid(
            "pending_only conflicts with the requested status".into(),
        ));
    }
    let status = query.status.or_else(|| {
        (query.pending_only || query.min_confidence.is_some())
            .then_some(IdentityCandidateStatus::Pending)
    });
    let reader = state.authz.prepare(&principal);
    let candidates = elephant_pipeline::maintenance::identity_sweep::visible_candidates(
        &state.storage,
        &space_id,
        after.as_ref(),
        query.limit,
        |row| {
            status.is_none_or(|s| row.status == s)
                && entity
                    .as_ref()
                    .is_none_or(|id| row.entity_a.id() == id || row.entity_b.id() == id)
                && query.min_confidence.is_none_or(|min| row.confidence >= min)
                && state
                    .authz
                    .authorize_prepared_read(&reader, row, "read:entity")
                    .is_ok()
        },
        &|base, scope| super::current_read::authorized_prepared(&state.authz, &reader, base, scope),
    )
    .await
    .map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(error.to_string())),
        )
    })?;
    Ok(Json(candidates))
}

/// POST /v1/identity/merge - Merge two entities.
#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
#[expect(
    clippy::result_large_err,
    clippy::significant_drop_tightening,
    reason = "Keep the reviewed route body, guard lifetimes, and public contract intact."
)]
async fn merge_entities(
    State(state): State<Arc<IdentityState>>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    Json(req): Json<elephant_identity::EntityMergeInput<MergeRequest>>,
) -> ApiResult<MergeResponse> {
    use elephant_storage::entity_merge_repository::MergeSelection;
    let space_id = require_space_id(&principal)?;
    let parse = |value: &str| {
        parse_id(value, TableName::Entity).map_err(super::source_intake::storage_error)
    };
    let registry = load_runtime_reference_registry_from_env().map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError::internal(error.to_string())),
        )
    })?;
    let (a, others, selection) = match req {
        elephant_identity::EntityMergeInput::Group(group) => {
            let (survivor, redirects) = group.parse().map_err(|error| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(ApiError::validation(error.to_string())),
                )
            })?;
            (survivor, redirects, MergeSelection::KeepA)
        }
        elephant_identity::EntityMergeInput::Pair(pair) => {
            let selection = match pair.strategy {
                MergeStrategy::KeepA => MergeSelection::KeepA,
                MergeStrategy::KeepB => MergeSelection::KeepB,
                MergeStrategy::Combine => MergeSelection::Combine,
            };
            (
                parse(&pair.entity_a)?,
                vec![parse(&pair.entity_b)?],
                selection,
            )
        }
    };
    let prepared = elephant_identity::prepare_entity_merge_group(
        &state.storage,
        &space_id,
        &a,
        &others,
        selection,
        &principal.subject,
        &registry,
    )
    .await
    .map_err(|error| match error {
        elephant_identity::IdentityError::StorageError(error) => {
            super::source_intake::storage_error(error)
        }
        other => (
            StatusCode::CONFLICT,
            Json(ApiError::validation(other.to_string())),
        ),
    })?;
    for envelope in prepared
        .authorizations()
        .map_err(super::source_intake::storage_error)?
    {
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
            .authorize_record_read(&principal, &envelope, envelope.read_scope)
            .map_err(denied)?;
        state
            .authz
            .authorize_record_write(&principal, &envelope, envelope.write_scope)
            .map_err(denied)?;
    }
    let outcome = prepared
        .commit()
        .await
        .map_err(super::source_intake::storage_error)?;
    Ok(Json(MergeResponse {
        merged_ids: outcome.merged.iter().map(ToString::to_string).collect(),
        entity: outcome.survivor,
        message: format!(
            "Merge completed. {} relationships and {} events repointed.",
            outcome.relationships_repointed, outcome.events_repointed
        ),
        relationships_repointed: outcome.relationships_repointed,
        events_repointed: outcome.events_repointed,
        merge_record_ids: outcome
            .merge_record_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
    }))
}

/// Returns identity routes.
pub fn identity_routes() -> Router<Arc<IdentityState>> {
    Router::new()
        .route("/v1/identity/candidates", post(create_candidate))
        .route("/v1/identity/candidates", get(list_candidates))
        .route("/v1/identity/merge", post(merge_entities))
        .route("/v1/identity/reviews", get(protected::reviews))
        .route(
            "/v1/identity/decisions/{left}/{right}",
            get(protected::get).put(protected::answer),
        )
        .route(
            "/v1/identity/decisions/{left}/{right}/withdraw",
            post(protected::withdraw),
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
        clippy::cognitive_complexity
    )]
    use super::*;
    use elephant_types::records::base::BaseFields;
    use elephant_types::{Link, RecordId};

    async fn register_merge_space(storage: &StorageClient, space: &str) {
        elephant_storage::SpaceConfigRepository::new(storage.clone())
            .create(elephant_types::records::SpaceConfig {
                base: elephant_types::records::base::BaseFields::new(
                    RecordId::new_v4(TableName::SpaceConfig),
                    space.into(),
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
            .unwrap();
    }

    #[test]
    fn test_list_candidates_query_defaults() {
        let json = r"{}";
        let query: ListCandidatesQuery = serde_json::from_str(json).expect("deserialize");
        assert_eq!(query.limit, 50);
        assert!(!query.pending_only);
    }
    #[tokio::test]
    async fn candidate_filter_fills_pages_after_denials_and_preserves_id_order() {
        let target = RecordId::new_v4(TableName::Entity);
        let other = RecordId::new_v4(TableName::Entity);
        let principal = AuthPrincipal {
            subject: "viewer".into(),
            space_id: Some("home".into()),
            scopes: vec!["read:entity".into()],
            ..Default::default()
        };
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let storage = StorageClient::new_memory().await.unwrap();
                Box::pin(elephant_migrations::apply_schema(&storage))
                    .await
                    .unwrap();
                storage
            };
            register_merge_space(&storage, "home").await;
            let entities = EntityRepository::new(storage.clone());
            for id in [&target, &other] {
                entities
                    .create(Entity::new(
                        BaseFields::new(id.clone(), "home".into(), "fixture".into()),
                        elephant_types::records::entity::EntityType::new("person"),
                        "Visible".into(),
                    ))
                    .await
                    .unwrap();
            }
            drop(entities);
            let state = Arc::new(IdentityState::new(
                storage,
                Arc::new(crate::authz::AuthzService::new()),
            ));
            for ix in 1..=132 {
                let id = RecordId::new(TableName::IdentityCandidate, uuid::Uuid::from_u128(ix));
                let mut base = BaseFields::new(id, "home".into(), "fixture".into());
                base.security.level = i32::from(ix <= 128);
                let candidate = IdentityCandidate {
                    base,
                    entity_a: Link::new(other.clone()),
                    entity_b: Link::new(target.clone()),
                    status: if ix == 130 {
                        IdentityCandidateStatus::Rejected
                    } else {
                        IdentityCandidateStatus::Pending
                    },
                    proposed_by: "fixture".into(),
                    signals: serde_json::json!({}),
                    confidence: 0.8,
                    decided_by: None,
                    decided_at: None,
                };
                state.candidate_repo.create(candidate).await.unwrap();
            }
            let mut query: ListCandidatesQuery = serde_json::from_value(serde_json::json!({
                "entity_id":target, "status":"pending","limit":2
            }))
            .unwrap();
            let Json(first) = list_candidates(
                State(state.clone()),
                axum::Extension(principal.clone()),
                Query(query.clone()),
            )
            .await
            .unwrap();
            assert_eq!(
                first
                    .iter()
                    .map(|row| row.base.id.id().as_u128())
                    .collect::<Vec<_>>(),
                [129, 131]
            );
            query.after = Some(first.last().unwrap().base.id.to_string());
            let Json(second) = list_candidates(
                State(state),
                axum::Extension(principal.clone()),
                Query(query),
            )
            .await
            .unwrap();
            assert_eq!(second.len(), 1);
            assert_eq!(second[0].base.id.id().as_u128(), 132);
        }
    }

    #[test]
    fn merge_wire_selects_one_shape_and_validates_normalized_ids() {
        use elephant_identity::EntityMergeInput;
        use serde_json::json;
        let a = RecordId::new_v4(TableName::Entity);
        let b = RecordId::new_v4(TableName::Entity);
        let parse = serde_json::from_value::<EntityMergeInput<MergeRequest>>;
        assert!(matches!(
            parse(json!({"entity_a":a,"entity_b":b,"strategy":"keep_a","client_note":"legacy"})),
            Ok(EntityMergeInput::Pair(_))
        ));
        for field in [
            json!({"merged_ids":null}),
            json!({"survivor_id":a}),
            json!({"merged_ids":[b]}),
        ] {
            let mut input = json!({"entity_a":a,"entity_b":b,"strategy":"keep_a"});
            input
                .as_object_mut()
                .unwrap()
                .extend(field.as_object().unwrap().clone());
            assert!(parse(input).is_err());
        }
        let EntityMergeInput::Group(group) =
            parse(json!({"survivor_id":a, "merged_ids":[b,b.id()]})).unwrap()
        else {
            panic!("expected group")
        };
        assert!(group.parse().is_err());
    }
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn merge_rejects_hidden_dependent_relationship_before_any_write() {
        use elephant_types::records::{entity::EntityType, rel::ClaimStatus, Rel};
        let storage = StorageClient::new_embedded().await.unwrap();
        register_merge_space(&storage, "home").await;
        let entities = EntityRepository::new(storage.clone());
        let make = |name: &str| {
            Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    "home".into(),
                    "test".into(),
                ),
                EntityType::new("person"),
                name.into(),
            )
        };
        let a = entities.create(make("A")).await.unwrap();
        let b = entities.create(make("B")).await.unwrap();
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Rel),
            "home".into(),
            "test".into(),
        );
        base.security.level = 5;
        let rel = RelRepository::new(storage.clone())
            .create(Rel {
                base,
                subject: Link::new(b.base.id.clone()),
                object: Link::new(a.base.id.clone()),
                rel_type: "knows".into(),
                status: ClaimStatus::Approved,
                confidence: 1.0,
                validity_window: None,
                evidence: vec![],
                temporal_audit: None,
            })
            .await
            .unwrap();
        let principal = AuthPrincipal {
            subject: "test".into(),
            space_id: Some("home".into()),
            spaces: Some(vec!["home".into()]),
            scopes: vec!["*".into()],
            security_level: 0,
            security_labels: vec![],
            clearances: vec![],
            subject_allowlist: None,
            purpose: vec![],
            bypass_abac: false,
        };
        let state = Arc::new(IdentityState::new(
            storage.clone(),
            Arc::new(crate::authz::AuthzService::new()),
        ));
        let c = entities.create(make("C")).await.unwrap();
        let grouped = serde_json::from_value(serde_json::json!({
            "survivor_id":a.base.id, "merged_ids":[c.base.id,b.base.id]
        }))
        .unwrap();
        let refused = Box::pin(merge_entities(
            State(state.clone()),
            axum::Extension(principal.clone()),
            Json(grouped),
        ))
        .await
        .unwrap_err();
        assert_eq!(refused.0, StatusCode::FORBIDDEN);
        assert_eq!(entities.get("home", &c.base.id).await.unwrap().unwrap(), c);
        let error = Box::pin(merge_entities(
            State(state),
            axum::Extension(principal),
            Json(elephant_identity::EntityMergeInput::Pair(MergeRequest {
                entity_a: a.base.id.to_string(),
                entity_b: b.base.id.to_string(),
                strategy: MergeStrategy::KeepA,
            })),
        ))
        .await
        .unwrap_err();
        assert_eq!(error.0, StatusCode::FORBIDDEN);
        assert_eq!(entities.get("home", &a.base.id).await.unwrap().unwrap(), a);
        assert_eq!(entities.get("home", &b.base.id).await.unwrap().unwrap(), b);
        assert_eq!(
            RelRepository::new(storage.clone())
                .get("home", &rel.base.id)
                .await
                .unwrap()
                .unwrap(),
            rel
        );
        assert!(SystemEventRepository::new(storage)
            .list("home", 100, None)
            .await
            .unwrap()
            .is_empty());
    }
}
