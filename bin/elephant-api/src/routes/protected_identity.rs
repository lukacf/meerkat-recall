//! Authenticated, versioned human identity decisions. All reads and writes
//! pass current read authority for both entity records and their source support.

use super::{ApiError, AuthPrincipal, IdentityState};
use crate::routes::{current_read, require_space_id};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use chrono::Utc;
use elephant_auth::VerifiedCallerContext;
use elephant_storage::{
    canonical_commit::CanonicalRepository,
    protected_identity::{
        Answer, DecisionAuthor, EntityPair, HistoryEntry, PairAction, PairDecisionRepository,
        PairEvent, PairHistory, PairWrite, AUTHORITY_CHANGED, STALE, WRITE_SCOPE, WRONG_OWNER,
    },
    read_eligibility::ReadEligibility,
    space_grant_repository::SpaceGrantRepository,
    Repository, StorageError,
};
use elephant_types::{
    records::Entity,
    space_grant::{intersect_scopes, SpaceGrant},
    RecordId, TableName,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

type Failure = (StatusCode, Json<ApiError>);
type Result<T> = std::result::Result<T, Failure>;

fn failure(status: StatusCode, code: &str, message: &str) -> Failure {
    (
        status,
        Json(ApiError {
            code: code.into(),
            message: message.into(),
            details: None,
        }),
    )
}
fn forbidden() -> Failure {
    failure(
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
        "Protected identity decision authority is required",
    )
}
fn missing() -> Failure {
    failure(
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
        "Entity pair unavailable",
    )
}
fn stale() -> Failure {
    failure(
        StatusCode::CONFLICT,
        "IDENTITY_DECISION_STALE",
        "Read the pair again before answering",
    )
}
fn unavailable() -> Failure {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "STORAGE_ERROR",
        "Identity decision unavailable",
    )
}

fn storage_error(error: &StorageError) -> Failure {
    match error {
        StorageError::Conflict(reason) if reason == STALE => stale(),
        StorageError::Conflict(reason) if reason == AUTHORITY_CHANGED => forbidden(),
        StorageError::Conflict(reason) if reason == WRONG_OWNER => failure(
            StatusCode::CONFLICT,
            "IDENTITY_DECISION_NOT_OWNED",
            "The requested version is not your active answer",
        ),
        _ => unavailable(),
    }
}

fn human(
    caller: Option<&VerifiedCallerContext>,
    principal: &AuthPrincipal,
) -> Option<DecisionAuthor> {
    let caller = caller.filter(|ctx| ctx.claims().sub == principal.subject)?;
    DecisionAuthor::from_caller(caller, principal.space_id.as_deref()?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AnswerRequest {
    expected_version: u64,
    endpoint_snapshot: String,
    answer: Answer,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WithdrawRequest {
    expected_version: u64,
    endpoint_snapshot: String,
    #[serde(default)]
    decision_version: Option<u64>,
}

#[derive(Serialize)]
pub(super) struct View {
    pair: EntityPair,
    pair_version: u64,
    records: serde_json::Value,
    standing: Option<PairEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    machine_review: Option<serde_json::Value>,
    my_decision_version: Option<u64>,
    history: Vec<HistoryEntry>,
    endpoint_snapshot: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    recorded_version: Option<u64>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum MutationResult {
    Current(Box<View>),
    /// Another request can change or revoke access immediately after commit.
    /// Acknowledge the successful CAS without exposing the newly hidden pair.
    Committed {
        recorded_version: u64,
        refresh_required: bool,
    },
}

struct AuthorizedPair {
    principal: AuthPrincipal,
    records: serde_json::Value,
    epoch: Option<String>,
    space: String,
    pair: EntityPair,
    actor: Option<DecisionAuthor>,
    grant: SpaceGrant,
    binding: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    binding: String,
    pair_version: u64,
    exp: i64,
}

fn digest<T: Serialize>(value: &T) -> serde_json::Result<String> {
    let bytes = serde_json::to_vec(value)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn snapshot_matches(secret: &[u8], token: &str, binding: &str, version: u64) -> bool {
    if token.len() > 2048 {
        return false;
    }
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
    validation.leeway = 0;
    jsonwebtoken::decode::<Snapshot>(
        token,
        &jsonwebtoken::DecodingKey::from_secret(secret),
        &validation,
    )
    .is_ok_and(|token| token.claims.binding == binding && token.claims.pair_version == version)
}

impl AuthorizedPair {
    async fn read(
        state: &IdentityState,
        mut principal: AuthPrincipal,
        caller: Option<&VerifiedCallerContext>,
        raw: (String, String),
        writing: bool,
    ) -> Result<Self> {
        let space = require_space_id(&principal)?;
        if principal.bypass_abac {
            return Err(forbidden());
        }
        let parse = |s: &str| elephant_storage::parse_id(s, TableName::Entity);
        let invalid = || {
            failure(
                StatusCode::BAD_REQUEST,
                "INVALID_IDENTITY_PAIR",
                "Two distinct entity IDs are required",
            )
        };
        let pair = EntityPair::new(
            parse(&raw.0).map_err(|_| invalid())?,
            parse(&raw.1).map_err(|_| invalid())?,
        )
        .map_err(|_| invalid())?;
        let epoch = CanonicalRepository::new(state.storage.clone())
            .observe_epoch(&space)
            .await
            .map_err(|_| unavailable())?;
        let grant = SpaceGrantRepository::new(state.storage.clone())
            .get(&space, &principal.subject)
            .await
            .map_err(|_| unavailable())?
            .filter(|g| g.active)
            .ok_or_else(forbidden)?;
        principal.scopes = intersect_scopes(&principal.scopes, &grant.scopes);
        let has = |name| {
            principal
                .scopes
                .iter()
                .any(|scope| scope == "*" || scope == name)
        };
        let actor = human(caller, &principal);
        if !has("read:entity")
            || (writing
                && (!principal.scopes.iter().any(|scope| scope == WRITE_SCOPE) || actor.is_none()))
        {
            return Err(forbidden());
        }
        let reader = ReadEligibility::new(state.storage.clone());
        let left = endpoint(state, &reader, &principal, &space, &pair.left).await?;
        let right = endpoint(state, &reader, &principal, &space, &pair.right).await?;
        drop(reader);
        // Full stored endpoint rows include creation/last-change times. Current
        // projections and all dependency grants are freshly checked before use.
        let binding = digest(&(
            "recall.protected-entity-pair.v1",
            PairDecisionRepository::new(state.storage.clone())
                .store_binding()
                .map_err(|_| unavailable())?,
            &space,
            &pair,
            &principal.subject,
            &actor,
            &grant.generation,
            &left,
            &right,
        ))
        .map_err(|_| unavailable())?;
        let records = serde_json::Value::Array(
            [&left, &right]
                .into_iter()
                .map(|row| {
                    serde_json::json!({
                        "id":row.base.id,"display_name":row.display_name,"type":row.entity_type
                    })
                })
                .collect(),
        );
        Ok(Self {
            principal,
            records,
            epoch,
            space,
            pair,
            actor,
            grant,
            binding,
        })
    }

    async fn view(&self, state: &IdentityState, history: PairHistory) -> Result<Json<View>> {
        let allowed = |base: &elephant_types::records::BaseFields| {
            let scope = match base.id.table() {
                TableName::Source => "read:source",
                TableName::Doc | TableName::DocRevision | TableName::DocNode => "read:doc:raw",
                TableName::Assertion => "read:assertion",
                TableName::Entity => "read:entity",
                _ => return false,
            };
            current_read::authorized(&state.authz, &self.principal, base, scope)
        };
        let machine_review = Box::pin(elephant_storage::identity_review::certified(
            &state.storage,
            &self.space,
            &self.pair,
            &allowed,
        ))
        .await
        .map_err(|_| unavailable())?
        .map(|(review, body)| {
            serde_json::json!({
                "in_force":history.version()==0 && review.answer().is_some(),
                "answer":review.answer(), "votes":review.votes, "context":body.context,
                "binding":review.binding, "generation":review.generation, "receipt":review.receipt
            })
        });
        if CanonicalRepository::new(state.storage.clone())
            .observe_epoch(&self.space)
            .await
            .map_err(|_| unavailable())?
            != self.epoch
        {
            return Err(stale());
        }
        // A grant can change without altering either endpoint. Recheck it and
        // the canonical read epoch after assembling an independently read page.
        let grant = SpaceGrantRepository::new(state.storage.clone())
            .get(&self.space, &self.grant.subject)
            .await
            .map_err(|_| unavailable())?;
        if grant
            .as_ref()
            .is_none_or(|g| !g.active || g.generation != self.grant.generation)
        {
            return Err(forbidden());
        }
        let endpoint_snapshot = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &Snapshot {
                binding: self.binding.clone(),
                pair_version: history.version(),
                exp: Utc::now().timestamp() + 900,
            },
            &jsonwebtoken::EncodingKey::from_secret(&state.decision_secret),
        )
        .map_err(|_| unavailable())?;
        Ok(Json(View {
            pair_version: history.version(),
            records: self.records.clone(),
            machine_review,
            standing: history.standing().map_err(|_| unavailable())?.cloned(),
            my_decision_version: self
                .actor
                .as_ref()
                .map(|actor| history.actor_version(actor))
                .transpose()
                .map_err(|_| unavailable())?
                .flatten(),
            history: history.entries().map_err(|_| unavailable())?,
            pair: history.pair,
            endpoint_snapshot,
            recorded_version: None,
        }))
    }
}

async fn endpoint(
    state: &IdentityState,
    reader: &ReadEligibility,
    principal: &AuthPrincipal,
    space: &str,
    id: &RecordId,
) -> Result<Entity> {
    let entity = state
        .entity_repo
        .get(space, id)
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(missing)?;
    if state
        .authz
        .authorize_record_read(principal, &entity, "read:entity")
        .is_err()
    {
        return Err(missing());
    }
    let authorize = |base: &elephant_types::records::base::BaseFields| {
        if base.id == *id {
            return true;
        }
        let scope = match base.id.table() {
            TableName::Source => "read:source",
            TableName::Doc | TableName::DocRevision | TableName::DocNode => "read:doc:raw",
            TableName::Assertion => "read:assertion",
            _ => "read:entity",
        };
        current_read::authorized(&state.authz, principal, base, scope)
    };
    reader
        .project(entity, &authorize)
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(missing)
}

#[derive(Deserialize)]
pub(super) struct QueueQuery {
    after_left: Option<RecordId>,
    after_right: Option<RecordId>,
    limit: Option<usize>,
}

/// Seek by the last visible pair. Redacted entries never appear as gaps or totals.
pub(super) async fn reviews(
    State(state): State<Arc<IdentityState>>,
    Extension(principal): Extension<AuthPrincipal>,
    caller: Option<Extension<VerifiedCallerContext>>,
    Query(query): Query<QueueQuery>,
) -> Result<Json<Vec<View>>> {
    let space = require_space_id(&principal)?;
    let repo = PairDecisionRepository::new(state.storage.clone());
    let epoch = repo.observe(&space).await.map_err(|_| unavailable())?;
    let pairs = elephant_storage::identity_review::pairs(&state.storage, &space)
        .await
        .map_err(|_| unavailable())?;
    let mut views = Vec::new();
    let after = query.after_left.zip(query.after_right);
    for pair in pairs {
        if after
            .as_ref()
            .is_some_and(|(a, b)| (&pair.left, &pair.right) <= (a, b))
        {
            continue;
        }
        let raw = (pair.left.to_string(), pair.right.to_string());
        match Box::pin(current_view(
            &state,
            principal.clone(),
            caller.as_ref().map(|c| &c.0),
            raw,
        ))
        .await
        {
            Ok(Json(view)) if view.machine_review.is_some() || view.pair_version > 0 => {
                views.push(view);
            }
            Ok(_) | Err((StatusCode::NOT_FOUND, _)) => (),
            Err(error) => return Err(error),
        }
        if views.len() >= query.limit.unwrap_or(20).clamp(1, 50) {
            break;
        }
    }
    if repo.observe(&space).await.map_err(|_| unavailable())? != epoch {
        return Err(stale());
    }
    drop(repo);
    Ok(Json(views))
}

pub(super) async fn get(
    State(state): State<Arc<IdentityState>>,
    Extension(principal): Extension<AuthPrincipal>,
    caller: Option<Extension<VerifiedCallerContext>>,
    Path(pair): Path<(String, String)>,
) -> Result<Json<View>> {
    current_view(&state, principal, caller.as_ref().map(|c| &c.0), pair).await
}

async fn current_view(
    state: &IdentityState,
    principal: AuthPrincipal,
    caller: Option<&VerifiedCallerContext>,
    pair: (String, String),
) -> Result<Json<View>> {
    let auth = AuthorizedPair::read(state, principal, caller, pair, false).await?;
    let repo = PairDecisionRepository::new(state.storage.clone());
    let history = repo
        .read(&auth.space, &auth.pair)
        .await
        .map_err(|e| storage_error(&e))?;
    if repo.observe(&auth.space).await.map_err(|_| unavailable())? != auth.epoch {
        return Err(stale());
    }
    drop(repo);
    auth.view(state, history).await
}

pub(super) async fn answer(
    State(state): State<Arc<IdentityState>>,
    Extension(principal): Extension<AuthPrincipal>,
    caller: Option<Extension<VerifiedCallerContext>>,
    Path(pair): Path<(String, String)>,
    Json(req): Json<AnswerRequest>,
) -> Result<Json<MutationResult>> {
    change(
        &state,
        principal,
        caller,
        pair,
        req.expected_version,
        &req.endpoint_snapshot,
        Some(PairAction::Answer { answer: req.answer }),
    )
    .await
}

pub(super) async fn withdraw(
    State(state): State<Arc<IdentityState>>,
    Extension(principal): Extension<AuthPrincipal>,
    caller: Option<Extension<VerifiedCallerContext>>,
    Path(pair): Path<(String, String)>,
    Json(req): Json<WithdrawRequest>,
) -> Result<Json<MutationResult>> {
    change(
        &state,
        principal,
        caller,
        pair,
        req.expected_version,
        &req.endpoint_snapshot,
        req.decision_version
            .map(|decision_version| PairAction::Withdraw { decision_version }),
    )
    .await
}

async fn change(
    state: &IdentityState,
    principal: AuthPrincipal,
    caller: Option<Extension<VerifiedCallerContext>>,
    pair: (String, String),
    expected_version: u64,
    token: &str,
    action: Option<PairAction>,
) -> Result<Json<MutationResult>> {
    let auth = AuthorizedPair::read(
        state,
        principal.clone(),
        caller.as_ref().map(|c| &c.0),
        pair.clone(),
        true,
    )
    .await?;
    if !snapshot_matches(
        &state.decision_secret,
        token,
        &auth.binding,
        expected_version,
    ) {
        return Err(stale());
    }
    let repo = PairDecisionRepository::new(state.storage.clone());
    let Some(action) = action else {
        let history = repo
            .read(&auth.space, &auth.pair)
            .await
            .map_err(|e| storage_error(&e))?;
        if history.version() != expected_version
            || history
                .actor_version(auth.actor.as_ref().ok_or_else(forbidden)?)
                .map_err(|_| unavailable())?
                .is_some()
        {
            return Err(stale());
        }
        if repo.observe(&auth.space).await.map_err(|_| unavailable())? != auth.epoch {
            return Err(stale());
        }
        return auth
            .view(state, history)
            .await
            .map(|Json(view)| Json(MutationResult::Current(Box::new(view))));
    };
    let history = repo
        .record(PairWrite {
            space: &auth.space,
            pair: &auth.pair,
            epoch: auth.epoch.as_deref(),
            grant: &auth.grant,
            caller: &caller.as_ref().ok_or_else(forbidden)?.0,
            expected_version,
            action,
        })
        .await
        .map_err(|e| storage_error(&e))?;
    drop(repo);
    let recorded_version = history.version();
    // Never report a stale-write refusal after a successful transaction. Read
    // the response again under current authorization, and if it changed return
    // only the acknowledgement the original writer is entitled to.
    let response = current_view(state, principal, caller.as_ref().map(|c| &c.0), pair).await;
    Ok(Json(match response {
        Ok(Json(mut view)) => {
            view.recorded_version = Some(recorded_version);
            MutationResult::Current(Box::new(view))
        }
        Err(_) => MutationResult::Committed {
            recorded_version,
            refresh_required: true,
        },
    }))
}

#[cfg(test)]
#[path = "protected_identity_tests.rs"]
mod tests;
