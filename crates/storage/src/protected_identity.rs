//! Human answers about two entity records. Pair history is private core state.
//! Claiming a pair never rewrites an entity, its aliases, or its graph.

use crate::canonical_commit::{epoch_tx, CanonicalRepository};
use crate::source_publication::{control_thing, integrity, stable_key};
use crate::{StorageClient, StorageError, StorageResult};
use chrono::{DateTime, Utc};
use elephant_types::space_grant::SpaceGrant;
use elephant_types::{RecordId, TableName};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use surrealdb::sql::Value;

pub(crate) const TABLE: &str = "canonical_human_identity_pair";
/// A caller must obtain a fresh answer and endpoint snapshot after this conflict.
pub const STALE: &str = "identity_decision_stale";
/// This actor has no still-active decision with the requested exact version.
pub const WRONG_OWNER: &str = "identity_decision_not_owned";
/// The verified caller or its grant no longer authorizes a human answer.
pub const AUTHORITY_CHANGED: &str = "identity_decision_authority_changed";
/// Explicit human decision authority.
pub const WRITE_SCOPE: &str = "manage:identity:decision";

/// A pair in canonical ID order. Both endpoints must be entities in the selected space.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EntityPair {
    /// The lesser entity record ID.
    pub left: RecordId,
    /// The greater entity record ID.
    pub right: RecordId,
}

impl EntityPair {
    /// Normalize a pair or refuse two identical or non-entity records.
    pub fn new(mut left: RecordId, mut right: RecordId) -> StorageResult<Self> {
        if left.table() != TableName::Entity || right.table() != TableName::Entity || left == right
        {
            return Err(StorageError::Conflict("identity_pair_invalid".into()));
        }
        if left > right {
            std::mem::swap(&mut left, &mut right);
        }
        Ok(Self { left, right })
    }

    pub(crate) fn key(&self, space: &str) -> String {
        stable_key(&[space, &self.left.to_string(), &self.right.to_string()])
    }
}

/// A verified human qualified by their trusted identity domain.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct DecisionAuthor {
    /// Trust domain asserted by the configured verifier.
    pub domain: String,
    /// Human identifier within this domain.
    pub id: String,
}

impl DecisionAuthor {
    /// Only a domain-qualified human mapped by trusted authentication can own a decision.
    #[must_use]
    pub fn from_caller(caller: &elephant_auth::VerifiedCallerContext, space: &str) -> Option<Self> {
        let claims = caller.claims();
        let identity = caller.mapped_identity()?;
        (identity.kind == elephant_auth::PrincipalKind::Human
            && claims.permits_space(space)
            && claims.exp > Utc::now().timestamp()
            && claims.bootstrap_space.is_none())
        .then(|| Self {
            domain: identity.domain().as_str().into(),
            id: identity.id.as_str().into(),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// A standing human answer for the exact pair.
pub enum Answer {
    /// The records identify the same real-world entity.
    Same,
    /// The records identify different real-world entities.
    Different,
}

/// The authority named at the boundary, with authentication performed by the adapter.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PairAction {
    /// Record a new answer, superseding this person’s earlier answer.
    Answer {
        /// The human’s choice.
        answer: Answer,
    },
    /// Withdraw this author’s exact active version.
    Withdraw {
        /// Revision of the answer to remove.
        decision_version: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// One committed answer or one exact withdrawal.
pub struct PairEvent {
    /// Monotonic pair revision allocated by its committing transaction.
    pub version: u64,
    /// Authenticated author of this event.
    pub actor: DecisionAuthor,
    /// Server-observed UTC time.
    pub at: DateTime<Utc>,
    /// Answer or withdrawal recorded at this revision.
    pub action: PairAction,
}

/// Current disposition of an event within the human record-level history.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventState {
    /// This answer governs the pair.
    InForce,
    /// Another person's later answer currently governs the pair.
    Displaced,
    /// The author later supplied a new answer.
    Superseded,
    /// The author explicitly withdrew this exact answer.
    Withdrawn,
    /// The historical act of withdrawal.
    Withdrawal,
}

#[derive(Clone, Debug, Serialize)]
/// Historical event together with its current disposition.
pub struct HistoryEntry {
    #[serde(flatten)]
    /// Original immutable event.
    pub event: PairEvent,
    /// Current disposition derived from all answers and withdrawals.
    pub state: EventState,
}

/// Ordered history. The latest still-active answer governs this exact pair.
/// Each person has at most one active answer. Withdrawal never revives one of
/// that same person's superseded answers.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairHistory {
    /// Selected space.
    pub space_id: String,
    /// The two entity records in canonical order.
    pub pair: EntityPair,
    /// All committed human events in revision order.
    pub events: Vec<PairEvent>,
}

impl PairHistory {
    #[must_use]
    /// Latest human decision revision, or zero for an untouched pair.
    pub fn version(&self) -> u64 {
        self.events.last().map_or(0, |event| event.version)
    }

    fn active(&self) -> StorageResult<BTreeMap<&DecisionAuthor, &PairEvent>> {
        let mut active: BTreeMap<&DecisionAuthor, &PairEvent> = BTreeMap::new();
        for (index, event) in self.events.iter().enumerate() {
            if usize::try_from(event.version).ok() != index.checked_add(1)
                || event.actor.domain.is_empty()
                || event.actor.id.is_empty()
            {
                return Err(integrity("invalid protected identity decision history"));
            }
            match event.action {
                PairAction::Answer { .. } => {
                    active.insert(&event.actor, event);
                }
                PairAction::Withdraw { decision_version } => {
                    if active.remove(&event.actor).map(|previous| previous.version)
                        != Some(decision_version)
                    {
                        return Err(integrity("invalid protected identity withdrawal"));
                    }
                }
            }
        }
        Ok(active)
    }

    /// Return the most recent still-active human answer.
    pub fn standing(&self) -> StorageResult<Option<&PairEvent>> {
        Ok(self
            .active()?
            .into_values()
            .max_by_key(|event| event.version))
    }

    /// Return the exact still-active revision belonging to this author.
    pub fn actor_version(&self, actor: &DecisionAuthor) -> StorageResult<Option<u64>> {
        Ok(self.active()?.get(actor).map(|event| event.version))
    }

    /// A disposition is derived from immutable answers and exact withdrawals.
    /// Displaced answers may return when a newer person's answer is withdrawn.
    pub fn entries(&self) -> StorageResult<Vec<HistoryEntry>> {
        let active = self.active()?;
        let winner = active.values().map(|event| event.version).max();
        let withdrawn: std::collections::BTreeSet<_> = self
            .events
            .iter()
            .filter_map(|event| match event.action {
                PairAction::Withdraw { decision_version } => Some(decision_version),
                PairAction::Answer { .. } => None,
            })
            .collect();
        Ok(self
            .events
            .iter()
            .map(|event| {
                let state = match event.action {
                    PairAction::Withdraw { .. } => EventState::Withdrawal,
                    _ if Some(event.version) == winner => EventState::InForce,
                    _ if withdrawn.contains(&event.version) => EventState::Withdrawn,
                    _ if active
                        .get(&event.actor)
                        .is_some_and(|active| active.version == event.version) =>
                    {
                        EventState::Displaced
                    }
                    PairAction::Answer { .. } => EventState::Superseded,
                };
                HistoryEntry {
                    event: event.clone(),
                    state,
                }
            })
            .collect())
    }
}

/// This private table is outside the extension writer's namespace.
///
/// Each mutation compares the exact prior history, current grant and authorizing read epoch in
/// the transaction that appends the answer. A lookup never creates a pair.
pub struct PairDecisionRepository {
    client: StorageClient,
}

impl PairDecisionRepository {
    #[must_use]
    /// Use the active storage client.
    pub const fn new(client: StorageClient) -> Self {
        Self { client }
    }

    /// Opaque process-local binding for a particular backing store.
    pub fn store_binding(&self) -> StorageResult<String> {
        Ok(stable_key(&[
            self.client.erasure_journal()?.identity(),
            &self.client.incarnation_id().to_string(),
        ]))
    }

    async fn stored(&self, space: &str, pair: &EntityPair) -> StorageResult<Option<String>> {
        if pair.left.table() != TableName::Entity
            || pair.right.table() != TableName::Entity
            || pair.left >= pair.right
        {
            return Err(StorageError::Conflict("identity_pair_invalid".into()));
        }
        let key = pair.key(space);
        let row: Option<serde_json::Value> = if let Some(store) = self.client.embedded_store() {
            store
                .extension_row_by_key(TABLE, &format!("{TABLE}:{key}"))
                .await?
        } else {
            let mut response = self
                .client
                .query_bind_checked(
                    "SELECT space_id, left, right, payload FROM ONLY $id",
                    crate::bindings! { "id" => control_thing(TABLE, &key) },
                )
                .await?;
            response
                .take(0)
                .map_err(|error| integrity(&error.to_string()))?
        };
        row.map(|row| {
            if row["space_id"].as_str() != Some(space)
                || row["left"].as_str() != Some(&pair.left.to_string())
                || row["right"].as_str() != Some(&pair.right.to_string())
            {
                return Err(integrity("invalid protected identity envelope"));
            }
            row["payload"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| integrity("invalid protected identity payload"))
        })
        .transpose()
    }

    pub(crate) fn decode(
        space: &str,
        pair: &EntityPair,
        payload: Option<&str>,
    ) -> StorageResult<PairHistory> {
        let Some(payload) = payload else {
            return Ok(PairHistory {
                space_id: space.into(),
                pair: pair.clone(),
                events: Vec::new(),
            });
        };
        let history: PairHistory =
            serde_json::from_str(payload).map_err(|error| integrity(&error.to_string()))?;
        if history.pair != *pair || history.space_id != space || history.events.is_empty() {
            return Err(integrity("protected identity owner mismatch"));
        }
        history.active()?;
        Ok(history)
    }

    /// Read the original history without creating a row for an untouched pair.
    pub async fn read(&self, space: &str, pair: &EntityPair) -> StorageResult<PairHistory> {
        Self::decode(space, pair, self.stored(space, pair).await?.as_deref())
    }

    /// The caller authorizes the two current entity rows and signs the person’s
    /// viewed snapshot before calling this method. The grant belongs to the
    /// authenticated subject, distinct from its qualified human mapping.
    pub async fn record(&self, request: PairWrite<'_>) -> StorageResult<PairHistory> {
        let PairWrite {
            space,
            pair,
            epoch,
            grant,
            caller,
            expected_version,
            action,
        } = request;
        let actor = DecisionAuthor::from_caller(caller, space)
            .ok_or_else(|| StorageError::Conflict(AUTHORITY_CHANGED.into()))?;
        let effective =
            elephant_types::space_grant::intersect_scopes(&caller.claims().scopes, &grant.scopes);
        if !grant.active
            || grant.space_id != space
            || grant.subject != caller.claims().sub
            || !effective.iter().any(|scope| scope == WRITE_SCOPE)
            || !effective
                .iter()
                .any(|scope| scope == "*" || scope == "read:entity")
        {
            return Err(StorageError::Conflict(AUTHORITY_CHANGED.into()));
        }
        let old = self.stored(space, pair).await?;
        let mut current = Self::decode(space, pair, old.as_deref())?;
        if current.version() != expected_version {
            return Err(stale());
        }
        if let PairAction::Withdraw { decision_version } = action {
            if current.actor_version(&actor)? != Some(decision_version) {
                return Err(StorageError::Conflict(WRONG_OWNER.into()));
            }
        }
        let version = expected_version
            .checked_add(1)
            .ok_or_else(|| integrity("identity decision version exhausted"))?;
        current.events.push(PairEvent {
            version,
            actor,
            at: Utc::now(),
            action,
        });
        let payload =
            serde_json::to_string(&current).map_err(|error| integrity(&error.to_string()))?;
        let grant_payload =
            serde_json::to_string(grant).map_err(|error| integrity(&error.to_string()))?;
        let grant_key = crate::space_grant_repository::grant_key(space, &grant.subject);
        let key = pair.key(space);
        let mut row = serde_json::json!({"space_id": space,"left":pair.left,"right":pair.right,"payload":payload});
        if let Some(store) = self.client.embedded_store() {
            row["id"] = serde_json::Value::String(format!("{TABLE}:{key}"));
            store
                .mutate(|tx| {
                    let previous = tx.extension_row_by_key(TABLE, &format!("{TABLE}:{key}"))?;
                    let stored_grant = tx
                        .extension_row_by_key("space_grant", &format!("space_grant:{grant_key}"))?;
                    if previous.as_ref().and_then(|row| row["payload"].as_str()) != old.as_deref()
                        || epoch_tx(tx, space)?.as_deref() != epoch
                        || stored_grant
                            .as_ref()
                            .and_then(|row| row["payload"].as_str())
                            != Some(&grant_payload)
                    {
                        return Err(stale());
                    }
                    // The embedded extension writer advances this space’s epoch atomically.
                    tx.upsert_extension_row(TABLE, row)?;
                    Ok(())
                })
                .await?;
        } else {
            let native = crate::surreal::json_to_surreal(row)?;
            let write = self.client.query_bind_checked(
                "BEGIN TRANSACTION; IF (SELECT VALUE epoch FROM ONLY $epoch_id) != $epoch OR (SELECT VALUE payload FROM ONLY $id) != $old OR (SELECT VALUE payload FROM ONLY $grant) != $grant_payload { THROW 'publication:identity_decision_stale'; }; UPSERT $id CONTENT $row; UPSERT $epoch_id SET space_id = $space, epoch = <string>rand::uuid(); COMMIT TRANSACTION;",
                crate::bindings!{"id"=>control_thing(TABLE,&key),"epoch_id"=>control_thing("canonical_epoch",space),"epoch"=>epoch.map_or(Value::None, Value::from),"space"=>space,
                "old"=>old.as_deref().map_or(Value::None, Value::from),"row"=>native,"grant"=>control_thing("space_grant",&grant_key),"grant_payload"=>grant_payload}
            ).await;
            if let Err(error) = write {
                // A concurrent native transaction can abort before reaching our
                // explicit THROW. Classify it from the durable preconditions.
                if error
                    .to_string()
                    .contains("publication:identity_decision_stale")
                    || self.stored(space, pair).await? != old
                    || self.observe(space).await?.as_deref() != epoch
                {
                    return Err(stale());
                }
                return Err(error);
            }
        }
        Ok(current)
    }

    /// Capture the canonical epoch before authorizing a pair.
    pub async fn observe(&self, space: &str) -> StorageResult<Option<String>> {
        CanonicalRepository::new(self.client.clone())
            .observe_epoch(space)
            .await
    }
}

fn stale() -> StorageError {
    StorageError::Conflict(STALE.into())
}

/// A conditional append under the authenticated caller and the validated endpoint read.
pub struct PairWrite<'a> {
    /// Current selected space.
    pub space: &'a str,
    /// Canonical pair authorized by the reader.
    pub pair: &'a EntityPair,
    /// Space epoch observed before reading either endpoint.
    pub epoch: Option<&'a str>,
    /// Current space grant used to attenuate the verified caller.
    pub grant: &'a SpaceGrant,
    /// Signature-verified caller with a qualified human mapping.
    pub caller: &'a elephant_auth::VerifiedCallerContext,
    /// Exact decision version the person saw.
    pub expected_version: u64,
    /// Answer or withdrawal recorded at this revision.
    pub action: PairAction,
}
