//! Direct identity decisions. Authority comes from
//! a protected human event or the exact review certified by a maintenance receipt.
pub mod household;
pub mod linked;
use crate::assertion_review::grounded_review_evidence;
use crate::canonical_commit::{source_support_fingerprint, CanonicalRepository};
use crate::protected_identity::TABLE;
use crate::protected_identity::{Answer, EntityPair, PairAction, PairDecisionRepository};
use crate::read_eligibility::{ReadAuthorization, ReadEligibility};
use crate::source_publication::{control_thing, encode_payload, integrity, stable_key};
use crate::space_config_repository::SpaceResolutionError;
use crate::space_grant_repository::SpaceGrantRepository;
use crate::{
    AssertionRepository, EntityRepository, Repository, SpaceConfigRepository, StorageClient,
    StorageResult,
};
use elephant_types::provider_binding::{ModelBindingProvenance, ModelOperation};
use elephant_types::records::assertion::{Assertion, ResolutionStatus};
use elephant_types::records::entity::{EntityStatus, EntityType};
use elephant_types::records::Entity;
use elephant_types::space_grant::SpaceGrant;
use elephant_types::{RecordId, TableName};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt::Write as _;

/// Private maintenance principal. A generic wildcard cannot opt a space in.
pub const REVIEWER: &str = "recall:maintenance:identity";

/// Read the current explicit delegation for this space.
pub async fn grant(storage: &StorageClient, space: &str) -> StorageResult<Option<SpaceGrant>> {
    Ok(SpaceGrantRepository::new(storage.clone())
        .get(space, REVIEWER)
        .await?
        .filter(|g| g.active && g.scopes.contains("review:identity")))
}

/// Optional comparison targets named by the space administrator.
pub fn anchors(grant: &SpaceGrant) -> impl Iterator<Item = RecordId> + '_ {
    grant
        .scopes
        .iter()
        .filter_map(|s| s.strip_prefix("anchor:identity:")?.parse::<RecordId>().ok())
        .filter(|id| id.table() == TableName::Entity)
}

/// Targets with a unique name delegated through `name:identity:<entity>`.
pub fn named(grant: &SpaceGrant) -> impl Iterator<Item = RecordId> + '_ {
    grant
        .scopes
        .iter()
        .filter_map(|s| s.strip_prefix("name:identity:")?.parse::<RecordId>().ok())
        .filter(|id| id.table() == TableName::Entity)
}

/// Pairs of records the space administrator states to be one
/// (`same:identity:<entity>=<target>`), for names that cannot settle it, such
/// as an import's record under a given name alone.
pub fn stated(grant: &SpaceGrant) -> impl Iterator<Item = EntityPair> + '_ {
    grant.scopes.iter().filter_map(|s| {
        let (copy, target) = s.strip_prefix("same:identity:")?.split_once('=')?;
        let id = |s: &str| {
            format!("entity:{}", s.strip_prefix("entity:").unwrap_or(s))
                .parse::<RecordId>()
                .ok()
        };
        EntityPair::new(id(copy)?, id(target)?).ok()
    })
}

/// One spelling for name comparisons: single spaces, lower case.
#[must_use]
pub fn normalized_name(name: &str) -> String {
    name.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Match a full name or alias against a compatible entity type.
///
/// A topic may identify a school or product. People and groups require
/// matching types, and a person's given name alone is insufficient.
#[must_use]
pub fn bears_name(record: &Entity, name: &str, kind: &EntityType) -> bool {
    let name = normalized_name(name);
    let (own, other) = (record.entity_type.as_str(), kind.as_str());
    !name.is_empty()
        && (own == other
            || ((own == "topic" || other == "topic")
                && ![own, other]
                    .iter()
                    .any(|kind| matches!(*kind, "person" | "group"))))
        && (own != "person" || name.contains(' '))
        && std::iter::once(&record.display_name)
            .chain(&record.aliases)
            .any(|known| normalized_name(known) == name)
}

/// Whether the administrator's own list already answers this pair.
#[must_use]
pub fn settled_by_name(grant: &SpaceGrant, left: &Entity, right: &Entity) -> bool {
    if EntityPair::new(left.base.id.clone(), right.base.id.clone())
        .is_ok_and(|pair| stated(grant).any(|stated| stated == pair))
    {
        return true;
    }
    let listed = |id: &RecordId| named(grant).any(|named| &named == id);
    match (listed(&left.base.id), listed(&right.base.id)) {
        (true, false) => bears_name(left, &right.display_name, &right.entity_type),
        (false, true) => bears_name(right, &left.display_name, &left.entity_type),
        _ => false,
    }
}

/// Fingerprint only the two names the administrator delegated.
///
/// The sweep supplies its observed records. Readers supply current projections.
pub fn named_input(
    grant: &SpaceGrant,
    left: &Entity,
    right: &Entity,
) -> StorageResult<Option<String>> {
    let mut rows = [left, right];
    if rows.iter().any(|row| {
        row.base.space_id != grant.space_id
            || row.base.deleted_at.is_some()
            || row.status != EntityStatus::Active
            || row.redirect_to.is_some()
            || crate::entity_repository::is_source_inventory_entity(row)
    }) || !settled_by_name(grant, left, right)
    {
        return Ok(None);
    }
    rows.sort_by_key(|row| &row.base.id);
    let ends = rows.map(|row| {
        json!([
            row.base.id,
            normalized_name(&row.display_name),
            row.entity_type
        ])
    });
    source_support_fingerprint(&json!({ "named_v1": ends })).map(Some)
}

/// Active named targets. Promotion checks each match against the document's restrictions.
pub async fn named_records(storage: &StorageClient, space: &str) -> StorageResult<Vec<Entity>> {
    let Some(grant) = grant(storage, space).await? else {
        return Ok(Vec::new());
    };
    let ids: Vec<_> = named(&grant).collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut rows = EntityRepository::new(storage.clone())
        .get_many(space, &ids, false)
        .await?;
    rows.retain(|row| {
        row.status == EntityStatus::Active
            && row.redirect_to.is_none()
            && !crate::entity_repository::is_source_inventory_entity(row)
    });
    Ok(rows)
}

/// Check the live delegation for a stored review.
///
/// Adding comparison targets rotates the grant generation. An earlier
/// decision can still apply while its target remains listed.
#[must_use]
pub fn covers(grant: &SpaceGrant, pair: &EntityPair, review: &MachineReview) -> bool {
    let listed = || {
        named(grant).any(|id| id == pair.left || id == pair.right)
            || stated(grant).any(|stated| stated == *pair)
    };
    grant.active
        && grant.scopes.contains("review:identity")
        && (!review.named || listed())
        && (review.generation == grant.generation
            || anchors(grant).any(|id| id == pair.left || id == pair.right))
}

/// One isolated pass. Absence of an answer is an abstention.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Vote {
    /// Judgement for these two records only.
    pub answer: Option<Answer>,
    /// Evidence and counterevidence cited by this pass.
    pub reasoning: String,
}

/// No passages or profile copies are persisted in the decision.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MachineReview {
    /// Identifies the committing maintenance operation.
    pub receipt: String,
    /// Exact space delegation in force for both passes.
    pub generation: String,
    /// Authorized identity operation used by both passes.
    pub binding: ModelBindingProvenance,
    /// Name binding for listed pairs, or the digest of both profiles and passages.
    pub input: String,
    /// Omitted for legacy receipts, whose fingerprints cover the original encoding.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub limited_anchor: bool,
    /// The administrator's list settles this pair by name ([`settled_by_name`]).
    /// No model was asked and no passage is cited. Rechecked at read time.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub named: bool,
    /// Grounding records, rechecked at read time.
    pub claims: Vec<RecordId>,
    /// Incomplete, uncertain and conflicting passes are pending.
    pub votes: Vec<Vote>,
}

impl MachineReview {
    /// Avoid reissuing a valid pre-name-only receipt on the next sweep.
    /// The original name path used full profiles and no passages.
    pub fn matches_named_input(
        &self,
        input: &str,
        left: &Entity,
        right: &Entity,
    ) -> StorageResult<bool> {
        if !self.named {
            return Ok(false);
        }
        if self.input == input {
            return Ok(true);
        }
        let mut rows = [left, right];
        rows.sort_by_key(|row| &row.base.id);
        Ok(self.input == material_digest(&rows.map(profile), &[], &rows.map(profile_binding))?)
    }

    /// Only two equal, reasoned, affirmative judgements of Same or Different
    /// decide, or the administrator's own list.
    #[must_use]
    pub fn answer(&self) -> Option<Answer> {
        if self.named {
            return Some(Answer::Same);
        }
        let [first, second] = self.votes.as_slice() else {
            return None;
        };
        if first.answer != second.answer || self.votes.iter().any(|v| v.reasoning.trim().is_empty())
        {
            return None;
        }
        first.answer
    }
}

/// Ephemeral material shared by the two reviewers and the authorized queue.
pub struct Material {
    /// No model answers are ever placed in this prompt.
    pub context: Value,
    /// Exact source bindings and material endpoint fields.
    pub digest: String,
    /// Same evidence before document heads were added. Used to avoid
    /// reopening an unchanged, decided pair solely for a prompt upgrade.
    pub legacy_digest: String,
    /// Contributing assertions for canonical inheritance.
    pub claims: Vec<Assertion>,
    // A fresh physical lookup can stand in for this projection only when
    // every dependency and caller authorization has also been verified.
    unchanged_endpoints: Vec<RecordId>,
    /// Each side needs distinguishing context.
    pub sufficient: bool,
    /// The administrator's list settles the pair without any context. Binds
    /// the two records by ID, name and type only.
    pub named: Option<String>,
    /// Whether a snapshot anchor contributed only its intrinsic fields.
    pub limited_anchor: bool,
    /// Missing context in canonical left/right order, without record data.
    pub missing: [Option<&'static str>; 2],
}

impl Material {
    /// A listed pair must still qualify by name or explicit delegation.
    /// Older receipts bind the full profile instead of just the two names.
    fn certifies(&self, review: &MachineReview) -> bool {
        if review.named {
            self.named
                .as_ref()
                .is_some_and(|named| *named == review.input || self.digest == review.input)
        } else {
            self.digest == review.input && self.sufficient
        }
    }
}

/// Dispatch diagnostics carry only fixed categories.
pub enum ReviewInput {
    /// The reviewer still checks sufficiency after expanding the incident page.
    Available(Material),
    /// No dossier could be assembled.
    Skipped {
        /// Distinguish a missing record from a refused projection.
        reason: &'static str,
        /// Canonical endpoint, or the entire pair.
        side: &'static str,
        /// The failing eligibility check.
        stage: &'static str,
    },
}

impl ReviewInput {
    fn into_material(self) -> Option<Material> {
        match self {
            Self::Available(body) => Some(body),
            Self::Skipped { .. } => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Profiles<'a> {
    Full,
    Dispatch,
    // Recreate the exact prompt only after normal caller projection.
    Certified { limited: bool, input: &'a str },
}

fn profile(row: &Entity) -> Value {
    json!({"id":row.base.id, "name":row.display_name,"type":row.entity_type,"aliases":row.aliases,
        "summary":row.summary, "handles":row.handles,"keys":row.identity_keys})
}

fn profile_binding(row: &Entity) -> Value {
    json!([
        row.base.created_at,
        row.base.security,
        row.base.subjects,
        row.base.subjects_state,
        row.base.provenance.sources
    ])
}

fn material_digest(
    profiles: &[Value],
    passages: &[Value],
    bindings: &[Value],
) -> StorageResult<String> {
    source_support_fingerprint(&json!({
        "identity_v1": {"records":profiles,"passages":passages}, "inputs":bindings
    }))
}

/// Rebuild the same bounded material for dispatch, display and dependent reads.
/// Any missing input changes the digest. Caller policy is applied to nested evidence.
pub async fn material(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    ids: &[RecordId],
    delegation: &SpaceGrant,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<Material>> {
    Ok(build_material(
        storage,
        space,
        pair,
        ids,
        delegation,
        authorize,
        false,
        Profiles::Full,
        None,
    )
    .await?
    .into_material())
}

/// Expand an insufficient first page while retaining at most eight useful
/// passages per endpoint. Certification reads precisely the retained IDs.
pub async fn expanded_material(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    ids: &[RecordId],
    delegation: &SpaceGrant,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<Material>> {
    Ok(build_material(
        storage,
        space,
        pair,
        ids,
        delegation,
        authorize,
        true,
        Profiles::Full,
        None,
    )
    .await?
    .into_material())
}

/// Private reviewer dispatch. Limited profiles require a live, named delegation.
pub async fn review_material(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    ids: &[RecordId],
    delegation: &SpaceGrant,
    authorize: &ReadAuthorization<'_>,
    expand: bool,
) -> StorageResult<ReviewInput> {
    build_material(
        storage,
        space,
        pair,
        ids,
        delegation,
        authorize,
        expand,
        Profiles::Dispatch,
        None,
    )
    .await
}

/// Already projected under a single household reader, fenced as a batch.
/// The same material builder still checks sufficiency and both digest formats.
#[derive(Default)]
struct VerifiedInputs {
    endpoints: std::collections::BTreeMap<RecordId, Entity>,
    limited: std::collections::BTreeSet<RecordId>,
    passages: std::collections::BTreeMap<
        RecordId,
        (Assertion, crate::assertion_review::ReviewEvidence, String),
    >,
}

#[allow(clippy::too_many_arguments)]
#[expect(
    clippy::too_many_lines,
    reason = "Assemble and verify both endpoints and their evidence under one read fence."
)]
async fn build_material(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    ids: &[RecordId],
    delegation: &SpaceGrant,
    authorize: &ReadAuthorization<'_>,
    select_passages: bool,
    mode: Profiles<'_>,
    verified: Option<&VerifiedInputs>,
) -> StorageResult<ReviewInput> {
    if ids.len() > 40 {
        return Ok(ReviewInput::Skipped {
            reason: "material_absent",
            side: "pair",
            stage: "limit",
        });
    }
    let repo = EntityRepository::new(storage.clone());
    let reader = ReadEligibility::new(storage.clone());
    let mut profiles = Vec::new();
    let mut rows = Vec::new();
    let mut unchanged_endpoints = Vec::new();
    let mut bindings = Vec::new();
    let mut missing = [Some("no_passage"); 2];
    let mut limited_anchor = false;
    let endpoints = [&pair.left, &pair.right];
    for (index, id) in endpoints.iter().enumerate() {
        let side = ["left", "right"][index];
        let anchor = anchors(delegation).any(|anchor| &anchor == *id);
        let (row, limited) = if let Some(inputs) = verified {
            let Some(row) = inputs.endpoints.get(*id) else {
                return Ok(ReviewInput::Skipped {
                    reason: "endpoint_hidden",
                    side,
                    stage: "authorization",
                });
            };
            (
                row.clone(),
                matches!(mode, Profiles::Certified { limited: true, .. })
                    && inputs.limited.contains(*id),
            )
        } else {
            let Some(row) = repo.get(space, id).await? else {
                return Ok(ReviewInput::Skipped {
                    reason: "material_absent",
                    side,
                    stage: "missing",
                });
            };
            let limited = matches!(
                mode,
                Profiles::Dispatch | Profiles::Certified { limited: true, .. }
            ) && anchor
                && row.handles.iter().any(|handle| !handle.evidence.is_empty())
                && grant(storage, space).await?.as_ref() == Some(delegation)
                && Box::pin(reader.identity_anchor_in_batch(&row, authorize)).await?;
            let row = if limited && mode == Profiles::Dispatch {
                row
            } else if let Some(projected) = reader.project_in_batch(row.clone(), authorize).await? {
                if projected == row && matches!(mode, Profiles::Certified { .. }) {
                    unchanged_endpoints.push(row.base.id.clone());
                }
                projected
            } else {
                let stage = Box::pin(reader.identity_endpoint_refusal(&row, authorize)).await?;
                return Ok(ReviewInput::Skipped {
                    reason: "endpoint_hidden",
                    side,
                    stage,
                });
            };
            (row, limited)
        };
        if row.status != EntityStatus::Active
            || row.redirect_to.is_some()
            || crate::entity_repository::is_source_inventory_entity(&row)
        {
            return Ok(ReviewInput::Skipped {
                reason: "material_absent",
                side,
                stage: "inactive",
            });
        }
        if anchor
            && row.summary.as_ref().is_some_and(|s| {
                !s.trim().is_empty()
                    && s.trim().to_lowercase() != row.display_name.trim().to_lowercase()
            })
        {
            missing[index] = None;
        }
        if limited {
            limited_anchor = true;
            profiles.push(json!({"id":row.base.id, "name":row.display_name,
                "type":row.entity_type, "summary":row.summary}));
        } else {
            profiles.push(profile(&row));
        }
        bindings.push(profile_binding(&row));
        rows.push(row);
    }
    drop(repo);
    let named = match rows.as_slice() {
        [left, right] => named_input(delegation, left, right)?,
        _ => None,
    };
    let assertions = AssertionRepository::new(storage.clone());
    let mut passages = Vec::new();
    let mut heads = Vec::new();
    let mut selected = [0; 2];
    let mut claims = Vec::new();
    for id in ids {
        let row = match verified {
            Some(inputs) => inputs.passages.get(id).map(|(row, _, _)| row.clone()),
            None => assertions.get(space, id).await?,
        };
        let Some(row) = row else {
            continue;
        };
        if row.lifecycle_tier != "active" || row.resolution_status == ResolutionStatus::Superseded {
            continue;
        }
        let subject = row.subject_entity.as_ref().map(elephant_types::Link::id);
        let object = row.object_entity.as_ref().map(elephant_types::Link::id);
        let relevant =
            endpoints.map(|endpoint| subject == Some(endpoint) || object == Some(endpoint));
        if !relevant.contains(&true) {
            continue;
        }
        let mut head = String::new();
        let fresh;
        let proof = if let Some(inputs) = verified {
            let (_, proof, prefix) = &inputs.passages[id];
            head.clone_from(prefix);
            proof
        } else {
            let Some(grounded) = Box::pin(grounded_review_evidence(
                storage,
                &row,
                authorize,
                Some(&mut head),
            ))
            .await?
            else {
                continue;
            };
            fresh = grounded;
            &fresh
        };
        if proof.quote.trim().is_empty() || proof.quote.len() > 2048 {
            continue;
        }
        let quote = proof.quote.trim().to_lowercase();
        let mut include = !select_passages;
        for (index, present) in relevant.iter().enumerate() {
            if !present || (select_passages && selected[index] >= 8) {
                continue;
            }
            if quote
                == profiles[index]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .trim()
                    .to_lowercase()
            {
                if missing[index].is_some() {
                    missing[index] = Some("passage_equals_name");
                }
                continue;
            }
            selected[index] += 1;
            missing[index] = None;
            include = true;
        }
        if !include {
            continue;
        }
        passages.push(json!({"claim":id,"subject":subject,"object":object,"predicate":row.predicate_raw,
            "revision":row.evidence.revision.id(),"quote":proof.quote, "context":proof.source_context}));
        heads.push(head);
        bindings.push(json!(proof.digest));
        claims.push(row);
    }
    drop(assertions);
    if verified.is_none() {
        reader.verify_current().await?;
    }
    drop(reader);
    // Older receipts attest the exact pre-header prompt. Keep it for those
    // reads only. New decisions bind the untrusted header bytes as well.
    let fingerprint = |passages: &[Value]| material_digest(&profiles, passages, &bindings);
    let legacy_digest = fingerprint(&passages)?;
    let legacy = matches!(mode, Profiles::Certified { input, .. } if input == legacy_digest);
    let digest = if legacy || passages.is_empty() {
        legacy_digest.clone()
    } else {
        for (passage, head) in passages.iter_mut().zip(heads) {
            passage["document_head"] = Value::String(head);
            passage["document_head_untrusted"] = Value::Bool(true);
        }
        fingerprint(&passages)?
    };
    Ok(ReviewInput::Available(Material {
        context: json!({"records":profiles,"passages":passages}),
        digest,
        legacy_digest,
        claims,
        unchanged_endpoints,
        sufficient: missing == [None, None],
        named,
        limited_anchor,
        missing,
    }))
}

/// Private effect in the same transaction as the sweep receipt. It cannot address
/// the human history key or write to a caller-selected table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairWrite {
    /// The exact pair observed by this sweep.
    pub pair: EntityPair,
    /// Delegation checked again inside the write transaction.
    pub grant: SpaceGrant,
    /// The two passes and their material bindings.
    pub review: MachineReview,
}

impl PairWrite {
    fn row(&self, space: &str) -> StorageResult<Value> {
        Ok(
            json!({"space_id":space, "left": self.pair.left,"right":self.pair.right,
          "claims":self.review.claims,"machine":true,"payload":encode_payload(&self.review)?}),
        )
    }

    pub(crate) fn validate(&self, space: &str, receipt: &str) -> StorageResult<()> {
        if self.grant.space_id != space
            || self.grant.subject != REVIEWER
            || !self.grant.active
            || !self.grant.scopes.contains("review:identity")
            || self.grant.generation != self.review.generation
            || self.review.receipt != receipt
            || self.review.binding.operation != ModelOperation::IdentityDisambiguation
            || EntityPair::new(self.pair.left.clone(), self.pair.right.clone())? != self.pair
        {
            return Err(integrity("invalid delegated identity write"));
        }
        Ok(())
    }

    pub(crate) fn apply(
        &self,
        tx: &mut crate::EmbeddedMutation<'_>,
        space: &str,
    ) -> StorageResult<()> {
        let grant_key = crate::space_grant_repository::grant_key(space, REVIEWER);
        let grant = tx.extension_row_by_key("space_grant", &format!("space_grant:{grant_key}"))?;
        if grant.as_ref().and_then(|r| r["payload"].as_str()) != Some(&encode_payload(&self.grant)?)
        {
            return Err(crate::StorageError::Conflict(
                "identity grant changed".into(),
            ));
        }
        let mut row = self.row(space)?;
        row["id"] = format!("{TABLE}:{}", key(space, &self.pair)).into();
        tx.upsert_extension_row(TABLE, row)?;
        Ok(())
    }

    pub(crate) fn append(
        &self,
        sql: &mut String,
        bindings: &mut std::collections::BTreeMap<String, surrealdb::sql::Value>,
        space: &str,
        index: usize,
    ) -> StorageResult<()> {
        let p = format!("identity_review_{index}");
        bindings.insert(
            format!("{p}_grant"),
            control_thing(
                "space_grant",
                &crate::space_grant_repository::grant_key(space, REVIEWER),
            )
            .into(),
        );
        bindings.insert(format!("{p}_expected"), encode_payload(&self.grant)?.into());
        bindings.insert(
            format!("{p}_id"),
            control_thing(TABLE, &key(space, &self.pair)).into(),
        );
        bindings.insert(
            format!("{p}_row"),
            crate::surreal::json_to_surreal(self.row(space)?)?,
        );
        writeln!(sql, "IF (SELECT VALUE payload FROM ONLY ${p}_grant) != ${p}_expected {{ THROW 'publication:identity_grant_changed'; }}; UPSERT ${p}_id CONTENT ${p}_row;").map_err(|_| integrity("writing identity statement failed"))?;
        Ok(())
    }
}

/// Domain separation keeps machine reviews independent of the protected human log.
#[must_use]
pub fn key(space: &str, pair: &EntityPair) -> String {
    stable_key(&[
        "identity-review-v1",
        space,
        &pair.left.to_string(),
        &pair.right.to_string(),
    ])
}

/// Read the private review for maintenance. A stored row alone cannot authorize a link.
pub async fn stored(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
) -> StorageResult<Option<MachineReview>> {
    let id = key(space, pair);
    let row: Option<Value> = if let Some(store) = storage.embedded_store() {
        store
            .extension_row_by_key(TABLE, &format!("{TABLE}:{id}"))
            .await?
    } else {
        let mut response = storage
            .query_bind_checked(
                "SELECT space_id,left,right,machine,payload FROM ONLY $id",
                crate::bindings! {"id"=>control_thing(TABLE,&id)},
            )
            .await?;
        response.take(0).map_err(|e| integrity(&e.to_string()))?
    };
    let Some(row) = row else { return Ok(None) };
    if row["space_id"] != space
        || row["left"] != pair.left.to_string()
        || row["right"] != pair.right.to_string()
        || row["machine"] != true
    {
        return Err(integrity("invalid machine identity envelope"));
    }
    serde_json::from_str(
        row["payload"]
            .as_str()
            .ok_or_else(|| integrity("missing review"))?,
    )
    .map(Some)
    .map_err(|e| integrity(&e.to_string()))
}

fn receipt_certifies(
    receipt: &crate::canonical_commit::CanonicalCommitReceipt,
    space: &str,
    pair: &EntityPair,
    review: &MachineReview,
) -> StorageResult<bool> {
    let Some(value) = receipt.replay_output.as_ref().and_then(|r| r.get("value")) else {
        return Ok(false);
    };
    let version = source_support_fingerprint(review)?;
    if receipt.historical_import.is_some()
        || value.get("identity").unwrap_or(value)["pair_reviews"][key(space, pair)].as_str()
            != Some(version.as_str())
    {
        return Ok(false);
    }
    Ok(true)
}

/// Verify the committing receipt, delegation, provider and every live input.
pub async fn certified(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<(MachineReview, Material)>> {
    crate::read_eligibility::optional_proof(
        Box::pin(prove_review(storage, space, pair, authorize)).await,
    )
}

async fn prove_review(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<(MachineReview, Material)>> {
    let Some(review) = stored(storage, space, pair).await? else {
        return Ok(None);
    };
    let Some(receipt) = CanonicalRepository::new(storage.clone())
        .receipt_read_only(space, &review.receipt)
        .await?
    else {
        return Ok(None);
    };
    if !receipt_certifies(&receipt, space, pair, &review)? {
        return Ok(None);
    }
    let Some(delegation) = grant(storage, space).await? else {
        return Ok(None);
    };
    if !covers(&delegation, pair, &review) {
        return Ok(None);
    }
    match SpaceConfigRepository::new(storage.clone())
        .authorize_model_operation(space, ModelOperation::IdentityDisambiguation, None)
        .await
    {
        Ok(binding) if binding.provenance == review.binding => (),
        Err(SpaceResolutionError::Storage(e)) => return Err(e),
        _ => return Ok(None),
    }
    let mode = Profiles::Certified {
        limited: review.limited_anchor,
        input: &review.input,
    };
    let ReviewInput::Available(body) = Box::pin(build_material(
        storage,
        space,
        pair,
        &review.claims,
        &delegation,
        authorize,
        false,
        mode,
        None,
    ))
    .await?
    else {
        return Ok(None);
    };
    Ok(
        (body.certifies(&review) || (body.digest == review.input && review.answer().is_none()))
            .then_some((review, body)),
    )
}

/// Answer for one exact pair and version. Withdrawal blocks earlier automation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Decision {
    /// Withdrawing the last human answer returns the pair to pending.
    pub answer: Option<Answer>,
    /// Exact authorizing review or history.
    pub version: String,
    /// True only if two independent model calls supplied the answer.
    pub machine: bool,
    /// Only the claims actually revalidated under this reader's authority.
    #[serde(skip)]
    pub citations: Vec<RecordId>,
}

fn human_decision(history: &crate::protected_identity::PairHistory) -> StorageResult<Decision> {
    let answer = history.standing()?.and_then(|event| match event.action {
        PairAction::Answer { answer } => Some(answer),
        PairAction::Withdraw { .. } => None,
    });
    Ok(Decision {
        answer,
        version: source_support_fingerprint(&history)?,
        machine: false,
        citations: Vec::new(),
    })
}

/// Never follow a second edge. Revalidate each endpoint even for human answers.
pub async fn decision(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<Decision>> {
    crate::read_eligibility::optional_proof(
        Box::pin(prove_decision(storage, space, pair, authorize)).await,
    )
}

async fn prove_decision(
    storage: &StorageClient,
    space: &str,
    pair: &EntityPair,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<Decision>> {
    let history = PairDecisionRepository::new(storage.clone())
        .read(space, pair)
        .await?;
    if history.version() > 0 {
        let repo = EntityRepository::new(storage.clone());
        let reader = ReadEligibility::new(storage.clone());
        for id in [&pair.left, &pair.right] {
            let Some(row) = repo.get(space, id).await? else {
                return Ok(None);
            };
            if row.status != EntityStatus::Active
                || row.redirect_to.is_some()
                || reader.project_in_batch(row, authorize).await?.is_none()
            {
                return Ok(None);
            }
        }
        drop(repo);
        reader.verify_current().await?;
        drop(reader);
        return human_decision(&history).map(Some);
    }
    let Some((review, material)) = Box::pin(certified(storage, space, pair, authorize)).await?
    else {
        return Ok(None);
    };
    let version = source_support_fingerprint(&review)?;
    Ok(review.answer().map(|answer| Decision {
        answer: Some(answer),
        version,
        machine: true,
        citations: material.claims.into_iter().map(|row| row.base.id).collect(),
    }))
}

/// Compact nominations for the scheduler and review queue. These IDs are private
/// hints only. Resolve the exact pair under the reader's authority before use.
pub async fn pairs(storage: &StorageClient, space: &str) -> StorageResult<Vec<EntityPair>> {
    let mut pairs: Vec<EntityPair> = if let Some(store) = storage.embedded_store() {
        store
            .identity_pair_hints(space)
            .await?
            .into_iter()
            .map(|(left, right)| {
                let parse = |id: String| {
                    id.parse::<RecordId>()
                        .map_err(|_| integrity("invalid identity hint"))
                };
                EntityPair::new(parse(left)?, parse(right)?)
            })
            .collect::<StorageResult<Vec<_>>>()?
    } else {
        let mut response=storage.query_bind_checked("SELECT left,right FROM canonical_human_identity_pair WHERE space_id=$space AND left IS NOT NONE AND right IS NOT NONE",crate::bindings!{"space"=>space}).await?;
        response.take(0).map_err(|e| integrity(&e.to_string()))?
    };
    pairs.sort_unstable_by(|a, b| (&a.left, &a.right).cmp(&(&b.left, &b.right)));
    pairs.dedup();
    Ok(pairs)
}
