//! Cheap scheduling hints only. Re-read selected targets and verify their complete
//! evidence, owner dispositions and receipts before calling the reviewer.
use super::{expected_end, review_due};
use crate::maintenance::control::ReviewCursor;
use chrono::{DateTime, Utc};
use elephant_storage::{StorageClient, StorageError, StorageResult};
use elephant_types::records::assertion::{Assertion, Currentness, TemporalKind, TemporalScope};
use elephant_types::records::freshness::Freshness;
use elephant_types::RecordId;
use serde::Deserialize;
use std::cmp::Reverse;
use std::collections::HashMap;

#[derive(Deserialize)]
pub(super) struct Claim {
    pub id: RecordId,
    predicate_raw: String,
    predicate_id: Option<String>,
    pub observed_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    source_event_time: Option<DateTime<Utc>>,
    temporal_scope: Option<TemporalScope>,
    subject_entity: Option<RecordId>,
    object_entity: Option<RecordId>,
}

impl Claim {
    fn predicate(&self) -> &str {
        self.predicate_id.as_deref().unwrap_or(&self.predicate_raw)
    }

    fn priority(&self) -> u8 {
        if self.predicate().eq_ignore_ascii_case("requires_action")
            || self.predicate_raw.eq_ignore_ascii_case("requires_action")
        {
            0
        } else if self.source_event_time.is_some()
            || self.predicate().eq_ignore_ascii_case("scheduled_for")
            || self.temporal_scope.as_ref().is_some_and(|scope| {
                matches!(
                    scope.kind,
                    TemporalKind::Occurrence | TemporalKind::TimeLimitedState
                ) || scope.expected_end.is_some()
            })
        {
            1
        } else {
            2
        }
    }

    pub fn task(&self) -> bool {
        self.priority() == 0
            || self
                .temporal_scope
                .as_ref()
                .is_some_and(|s| s.kind == TemporalKind::Task)
    }

    pub fn anchors(&self) -> impl Iterator<Item = &RecordId> {
        self.subject_entity.iter().chain(&self.object_entity)
    }
}

#[derive(Deserialize)]
struct Stamp {
    id: RecordId,
    as_of: DateTime<Utc>,
    state: Option<Currentness>,
    review_by: Option<DateTime<Utc>>,
    document_due: Option<DateTime<Utc>>,
    inputs: Vec<RecordId>,
}

async fn snapshot(storage: &StorageClient, space: &str) -> StorageResult<(Vec<Claim>, Vec<Stamp>)> {
    if let Some(store) = storage.embedded_store() {
        let claims = store
            .scan::<Assertion>()
            .await?
            .into_iter()
            .filter(|row| {
                row.base.space_id == space && row.base.deleted_at.is_none() && super::candidate(row)
            })
            .map(|row| Claim {
                id: row.base.id,
                predicate_raw: row.predicate_raw,
                predicate_id: row.predicate_id,
                observed_at: row.observed_at,
                updated_at: row.base.updated_at,
                source_event_time: row.source_event_time,
                temporal_scope: row.temporal_scope.map(|scope| *scope),
                subject_entity: row.subject_entity.map(elephant_types::Link::into_id),
                object_entity: row.object_entity.map(elephant_types::Link::into_id),
            })
            .collect();
        let stamps = store
            .scan::<Freshness>()
            .await?
            .into_iter()
            .filter(|row| row.base.space_id == space && row.base.deleted_at.is_none())
            .filter_map(|row| {
                let review = row.assertion_review?;
                let assessment = review.assessment;
                Some(Stamp {
                    id: row.base.id,
                    as_of: assessment.as_of,
                    state: assessment.state,
                    review_by: assessment.review_by,
                    document_due: assessment.document.map(|d| d.review_by),
                    inputs: review.inputs.into_keys().collect(),
                })
            })
            .collect();
        return Ok((claims, stamps));
    }

    // Two space-scoped scans, independent of backlog size. Omit passages,
    // provenance, model answers, and evidence digests from this projection.
    let mut response = storage.query_bind_checked(
        "SELECT string::concat('assertion:', meta::id(id)) AS id,
            predicate_raw, predicate_id, observed_at, updated_at, source_event_time, temporal_scope,
            IF type::is::record(subject_entity) THEN string::concat(meta::tb(subject_entity), ':', meta::id(subject_entity)) ELSE subject_entity END AS subject_entity,
            IF type::is::record(object_entity) THEN string::concat(meta::tb(object_entity), ':', meta::id(object_entity)) ELSE object_entity END AS object_entity
         FROM assertion WHERE space_id = $space AND deleted_at IS NONE
            AND (lifecycle_tier IS NONE OR lifecycle_tier = 'active') AND resolution_status != 'superseded';
         SELECT string::concat('freshness:', meta::id(id)) AS id,
            assertion_review.assessment.as_of AS as_of,
            assertion_review.assessment.state AS state,
            assertion_review.assessment.review_by AS review_by,
            assertion_review.assessment.document.review_by AS document_due,
            object::keys(assertion_review.inputs) AS inputs
         FROM freshness WHERE space_id = $space AND deleted_at IS NONE AND assertion_review IS NOT NONE",
        elephant_storage::bindings! { "space" => space },
    ).await?;
    let claims = response
        .take(0)
        .map_err(|e| StorageError::QueryError(format!("Review candidates: {e}")))?;
    let stamps = response
        .take(1)
        .map_err(|e| StorageError::QueryError(format!("Review schedule: {e}")))?;
    Ok((claims, stamps))
}

pub(super) struct Schedule {
    pub ids: Vec<RecordId>,
    pub names: HashMap<RecordId, Vec<super::names::Nomination>>,
}

pub(super) async fn candidates(
    storage: &StorageClient,
    space: &str,
    cursor: &ReviewCursor,
    limit: usize,
) -> StorageResult<Schedule> {
    let (claims, mut stamps) = snapshot(storage, space).await?;
    for value in elephant_storage::identity_review::linked::stamps(storage, space).await? {
        stamps.push(
            serde_json::from_value(value).map_err(|e| StorageError::QueryError(e.to_string()))?,
        );
    }
    stamps.sort_by_key(|s| s.as_of);
    let names = super::names::nominations(storage, space, &claims).await?;
    let now = Utc::now();
    let mut changed = HashMap::new();
    let mut notice = None;
    for claim in &claims {
        changed.insert(&claim.id, claim.updated_at);
        for anchor in claim.anchors() {
            let time = changed.entry(anchor).or_insert(claim.updated_at);
            *time = (*time).max(claim.updated_at);
        }
        if claim.predicate().eq_ignore_ascii_case("changed_to") {
            notice = notice.max(Some(claim.updated_at));
        }
    }
    let history: HashMap<_, _> = stamps.iter().map(|s| (&s.id, s)).collect();
    let mut ready = Vec::new();
    let mut cold = Vec::new();
    let mut neighbors = Vec::new();
    for claim in &claims {
        let key = (
            claim.priority(),
            Reverse(claim.observed_at),
            claim.id.clone(),
        );
        let previous = history.get(&Freshness::for_target_id(space, &claim.id));
        if let Some(old) = previous {
            let end = expected_end(claim.temporal_scope.as_ref(), claim.source_event_time);
            let due = review_due(
                old.as_of,
                old.state,
                old.review_by,
                old.document_due,
                end,
                now,
            );
            let inputs_changed = old
                .inputs
                .iter()
                .any(|id| changed.get(id).is_none_or(|time| *time > old.as_of));
            let new_neighbor = claim.anchors().any(|id| changed[id] > old.as_of);
            let new_notice = claim.priority() == 1 && notice.is_some_and(|time| time > old.as_of);
            // A name match may predate this release, or arrive on a new record ID.
            // Probe those old receipts within the same bounded neighbor budget.
            let new_name = names.get(&claim.id).is_some_and(|rows| {
                rows.iter().any(|n| n.direct)
                    || !rows.iter().any(|n| old.inputs.contains(&n.claim))
                    || rows.iter().any(|n| changed[&n.claim] > old.as_of)
            });
            if !due && !inputs_changed {
                if new_neighbor || new_notice || new_name {
                    neighbors.push(key);
                } else {
                    cold.push(claim.id.clone());
                }
                continue;
            }
        }
        ready.push(key);
    }
    // One busy entity or unrelated change notice can flag thousands of old rows.
    // Bound speculative reads separately from known deadlines and changed inputs.
    neighbors.sort_unstable();
    cold.sort_unstable();
    let (probe, retry) = cursor.update(space, |position| {
        position
            .invalid_attempts
            .retain(|_, (_, retry_at)| *retry_at > now);
        if !neighbors.is_empty() {
            let start = position.neighbors % neighbors.len();
            neighbors.rotate_left(start);
            position.neighbors = start + limit.min(neighbors.len());
        }
        // A source-only change or owner withdrawal may leave assertion dates intact.
        let index = position
            .unchanged
            .as_ref()
            .map_or(0, |last| cold.partition_point(|id| id <= last));
        position.unchanged = cold.get(index).or_else(|| cold.first()).cloned();
        (position.unchanged.clone(), position.invalid.take())
    });
    ready.extend(neighbors.into_iter().take(limit));
    ready.sort_unstable();
    let mut ids: Vec<_> = ready.into_iter().map(|(_, _, id)| id).collect();
    // Resume past invalid model output so one malformed answer cannot monopolize a space.
    if let Some(index) = retry.and_then(|id| ids.iter().position(|key| *key == id)) {
        ids.rotate_left(index + 1);
    }
    ids.extend(probe);
    Ok(Schedule { ids, names })
}
