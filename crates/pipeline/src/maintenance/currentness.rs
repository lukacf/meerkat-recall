//! Contextual assertion reviews produced by Recall's ordinary maintenance worker.
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, NaiveDate, Utc, Weekday};
use elephant_storage::assertion_review::{
    agreed_occurrence_change, occurrence_target, review_evidence, review_version,
    same_occurrence_change, ReviewSourceContext, MAX_REVIEW_INPUTS,
};
use elephant_storage::{
    AssertionRepository, FreshnessRepository, Repository, SearchCriteria, SearchRepository,
    StorageClient,
};
use elephant_types::publication::StatementClass;
use elephant_types::records::assertion::{
    Assertion, Currentness, CurrentnessAssessment, ResolutionStatus, ReviewDocument, TemporalKind,
};
use elephant_types::records::freshness::{
    AssertionReview, Freshness, ReviewBasis, ReviewPass as Decision,
};
use elephant_types::records::{BaseFields, HasSecurity};
use elephant_types::RecordId;
use serde_json::{json, Value};

use super::{control::MaintenanceControl, MaintenanceConfig};

mod names;
mod schedule;
use crate::freshness::{prepare_claim_freshness, ClaimFreshnessObservation};
use crate::maintenance_commit::{contains_authorization, PlanningTruthMaintenanceStorage};
use crate::{PipelineError, PipelineResult};

fn candidate(row: &Assertion) -> bool {
    row.lifecycle_tier == "active" && row.resolution_status != ResolutionStatus::Superseded
}

fn legacy_candidate(row: &Assertion) -> bool {
    row.temporal_scope.is_some()
        || occurrence_target(row)
        || row.predicate_raw.eq_ignore_ascii_case("requires_action")
        || row.predicate_id.as_deref() == Some("requires_action")
}

struct Context {
    rows: Vec<Assertion>,
    matches: BTreeMap<RecordId, names::Match>,
    hashes: BTreeMap<RecordId, String>,
    facts: Vec<Value>,
    document: Option<ReviewDocument>,
    sources: BTreeMap<RecordId, ReviewSourceContext>,
}

/// A calendar date without a zone can refer to any instant of that local day.
fn document_interval(source: &ReviewSourceContext) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    if let Some(instant) = source.document_time {
        return Some((instant, instant));
    }
    let day = source.document_date?;
    let offset = chrono::Duration::hours(14);
    let earliest = day
        .and_time(chrono::NaiveTime::MIN)
        .and_utc()
        .checked_sub_signed(offset)?;
    let latest = day
        .and_hms_nano_opt(23, 59, 59, 999_999_999)?
        .and_utc()
        .checked_add_signed(offset)?;
    Some((earliest, latest))
}

fn document_order(
    left: &ReviewSourceContext,
    right: &ReviewSourceContext,
) -> Option<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (left.document_time, right.document_time) {
        return Some(a.cmp(&b));
    }
    let (a_start, a_end) = document_interval(left)?;
    let (b_start, b_end) = document_interval(right)?;
    if a_end < b_start {
        Some(std::cmp::Ordering::Less)
    } else if b_end < a_start {
        Some(std::cmp::Ordering::Greater)
    } else {
        None
    }
}

fn available_by(source: &ReviewSourceContext, as_of: DateTime<Utc>) -> bool {
    document_interval(source).is_some_and(|(_, latest)| latest <= as_of)
}

fn occurrence_terms(row: &Assertion) -> BTreeSet<String> {
    [row.object_text.as_deref(), Some(&row.subject_text)]
        .into_iter()
        .flatten()
        .flat_map(|text| text.split(|c: char| !c.is_alphanumeric()))
        .filter(|term| term.chars().count() >= 3)
        .map(str::to_lowercase)
        .filter(|term| {
            !matches!(
                term.as_str(),
                "and"
                    | "the"
                    | "for"
                    | "with"
                    | "was"
                    | "has"
                    | "are"
                    | "from"
                    | "och"
                    | "att"
                    | "som"
                    | "den"
                    | "det"
            )
        })
        .take(24)
        .collect()
}

async fn reviewable_evidence(
    storage: &StorageClient,
    row: &Assertion,
) -> PipelineResult<Option<elephant_storage::assertion_review::ReviewEvidence>> {
    let mut domain = row.base.clone();
    domain.subjects = row.subjects();
    let allowed = |base: &BaseFields| contains_authorization(&domain, base).unwrap_or(false);
    Ok(review_evidence(storage, row, &allowed).await?)
}

async fn neighboring_claims(
    storage: &StorageClient,
    target: &Assertion,
) -> elephant_storage::StorageResult<Vec<Assertion>> {
    let anchors: std::collections::BTreeSet<_> = target
        .subject_entity
        .iter()
        .chain(&target.object_entity)
        .map(|link| link.id())
        .collect();
    let repo = AssertionRepository::new(storage.clone());
    let mut neighbors = BTreeMap::new();
    for id in anchors {
        let rows = repo
            .find_by_resolved_entity(&target.base.space_id, id, 64)
            .await?;
        for row in rows {
            neighbors.insert(row.base.id.clone(), row);
        }
    }
    if occurrence_target(target) {
        let mut terms = occurrence_terms(target);
        // An issuer or object may be normalized differently on the two records.
        // Let a timed change enter the bounded search even with no shared entity.
        if target.source_event_time.is_some() {
            terms.insert("changed_to".into());
        }
        if !terms.is_empty() {
            let query = terms.iter().cloned().collect::<Vec<_>>().join(" ");
            let search = SearchCriteria {
                query: Some(query),
                space_id: Some(target.base.space_id.clone()),
                limit: 32,
                without_total: true,
                ..Default::default()
            };
            for row in repo.search(&search).await?.results {
                if same_occurrence_change(target, &row)
                    || occurrence_terms(&row).intersection(&terms).take(2).count() == 2
                {
                    neighbors.insert(row.base.id.clone(), row);
                }
            }
        }
    }
    drop(repo);
    let mut others: Vec<_> = neighbors
        .into_values()
        .filter(|r| {
            r.base.id != target.base.id
                && r.resolution_status != ResolutionStatus::Superseded
                && r.lifecycle_tier == "active"
        })
        .collect();
    order_neighbors(target, &mut others);
    Ok(others)
}

fn order_neighbors(target: &Assertion, others: &mut [Assertion]) {
    // Reserve space for a matching change before recent, incidental entity matches.
    // Only the verified authorship fields can establish that a statement is later.
    others.sort_by_key(|r| {
        std::cmp::Reverse((
            same_occurrence_change(target, r),
            r.observed_at,
            r.base.id.clone(),
        ))
    });
}

fn same_predicate(left: &Assertion, right: &Assertion) -> bool {
    left.predicate_id
        .as_deref()
        .unwrap_or(&left.predicate_raw)
        .eq_ignore_ascii_case(
            right
                .predicate_id
                .as_deref()
                .unwrap_or(&right.predicate_raw),
        )
}

/// Bounded readable context proposed alongside a target's direct passage.
#[derive(Default)]
pub struct ReviewSuggestions {
    /// Exact dependencies for verifying all material shown, including uncited candidates.
    pub inputs: BTreeMap<RecordId, String>,
    /// Nominations from demonstrably newer source documents.
    pub claims: Vec<Value>,
    /// Related nominations whose authored dates cannot establish their order.
    pub unordered_claims: Vec<Value>,
}

/// Later or chronologically unresolved source documents the named reviewer can verify.
pub async fn newer_review_inputs(
    storage: &StorageClient,
    target: &Assertion,
    target_source: &ReviewSourceContext,
    authorize: &elephant_storage::read_eligibility::ReadAuthorization<'_>,
) -> elephant_storage::StorageResult<ReviewSuggestions> {
    let mut output = ReviewSuggestions::default();
    let mut bytes = 0;
    for row in neighboring_claims(storage, target).await? {
        if !same_predicate(target, &row) && !occurrence_target(target) {
            continue;
        }
        let Some(proof) = review_evidence(storage, &row, authorize).await? else {
            continue;
        };
        let source_context = &proof.source_context;
        let nominations = match document_order(target_source, source_context) {
            Some(std::cmp::Ordering::Less) => &mut output.claims,
            None => &mut output.unordered_claims,
            _ => continue,
        };
        let source = json!({"id":row.base.id,"fingerprint":proof.digest,"document_time":source_context.document_time,
            "document_date":source_context.document_date,"document_time_basis":source_context.document_time_basis,
            "relative_reference":source_context.relative_reference,"source_observed_at":source_context.source_observed_at,
            "source_kind":source_context.source_kind,"source_event_time":row.source_event_time,
            "observed_at":row.observed_at,"evidence":row.evidence,"passage":proof.quote,
            "subject":row.subject_text,"predicate":row.predicate_raw,"object":row.object_text,"object_literal":row.object_literal});
        let size = source.to_string().len();
        if size <= 8192 && bytes + size <= 24_576 {
            bytes += size;
            output.inputs.insert(row.base.id, proof.digest);
            nominations.push(source);
        }
        if output.inputs.len() == MAX_REVIEW_INPUTS - 1 {
            break;
        }
    }
    Ok(output)
}

async fn context(
    storage: &StorageClient,
    target: &Assertion,
    nominations: &[names::Nomination],
) -> PipelineResult<Option<Context>> {
    let mut original = reviewable_evidence(storage, target).await?;
    if original
        .as_ref()
        .is_none_or(|proof| proof.document.is_none() && !legacy_candidate(target))
    {
        return Ok(None);
    }
    let mut others = neighboring_claims(storage, target).await?;
    let mut matches = names::live(storage, target, nominations).await?;
    if !matches.is_empty() {
        let repo = AssertionRepository::new(storage.clone());
        for (id, pair) in &matches {
            if let Some(row) = repo.get(&target.base.space_id, id).await?.filter(candidate) {
                if pair.permits(&row) {
                    others.push(row);
                }
            }
        }
        order_neighbors(target, &mut others);
        others.dedup_by(|a, b| a.base.id == b.base.id);
    }
    let mut result = Context {
        rows: vec![],
        matches: BTreeMap::new(),
        hashes: BTreeMap::new(),
        facts: vec![],
        document: None,
        sources: BTreeMap::new(),
    };
    let mut bytes_remaining = 24_576;
    for row in std::iter::once(target.clone()).chain(others) {
        if row.base.security.policy_id != target.base.security.policy_id
            && !matches
                .get(&row.base.id)
                .is_some_and(|m| m.support.is_some() && m.permits(&row))
        {
            continue;
        }
        let fact = if row.base.id == target.base.id {
            original.take()
        } else {
            reviewable_evidence(storage, &row).await?
        };
        if let Some(proof) = fact {
            let document_hint = proof.document.as_ref().map(|d| {
                json!({
                    "statement_class":d.statement_class,"unconfirmed":d.unconfirmed,
                    "review_by":d.review_by,"source_declared_end":d.source_declared_end
                })
            });
            let mut value = json!({"id":row.base.id,"subject":row.subject_text,"predicate":row.predicate_raw,
                "predicate_id":row.predicate_id,
                "object":row.object_text,"literal":row.object_literal,"source_event_time":row.source_event_time,
                "observed_at":row.observed_at,"temporal_scope":row.temporal_scope,"quote":proof.quote,
                "passage":row.evidence,"document":document_hint,"document_time":proof.source_context.document_time,
                "document_date":proof.source_context.document_date,"document_time_basis":proof.source_context.document_time_basis,
                "relative_reference":proof.source_context.relative_reference,"source_observed_at":proof.source_context.source_observed_at,
                "source_kind":proof.source_context.source_kind});
            if row.base.id == target.base.id {
                result.document = proof.document;
            }
            let matched = matches.remove(&row.base.id).filter(|m| m.permits(&row));
            if let Some(pair) = &matched {
                let key = if pair.support.is_some() {
                    "direct_identity_decision"
                } else {
                    "same_name_candidate"
                };
                value[key] = pair.hint(target, &row);
            }
            let size = value.to_string().len();
            if size <= 8192 && size <= bytes_remaining {
                if let Some(pair) = matched {
                    result.matches.insert(row.base.id.clone(), pair);
                }
                bytes_remaining -= size;
                result
                    .sources
                    .insert(row.base.id.clone(), proof.source_context);
                result.facts.push(value);
                let digest = match result
                    .matches
                    .get(&row.base.id)
                    .and_then(|m| m.support.as_ref())
                {
                    Some(support) => support.digest(&proof.digest)?,
                    None => proof.digest,
                };
                result.hashes.insert(row.base.id.clone(), digest);
                result.rows.push(row);
            }
        }
        if result.rows.is_empty() {
            return Ok(None);
        }
        if result.rows.len() == MAX_REVIEW_INPUTS {
            break;
        }
    }
    Ok(Some(result))
}

fn expected_end_date(target: &Assertion) -> Option<NaiveDate> {
    expected_end(target.temporal_scope.as_deref(), target.source_event_time)
}

fn expected_end(
    scope: Option<&elephant_types::records::assertion::TemporalScope>,
    event_time: Option<DateTime<Utc>>,
) -> Option<NaiveDate> {
    let scope = scope?;
    if !matches!(
        scope.kind,
        TemporalKind::TimeLimitedState | TemporalKind::Task
    ) {
        return None;
    }
    let end = scope.expected_end.as_deref()?;
    if let Ok(date) = NaiveDate::parse_from_str(end, "%Y-%m-%d") {
        return Some(date);
    }
    // A named week needs a source-supplied event date that actually falls inside it.
    // Ingestion time alone cannot supply its year or identify a past period.
    let date = event_time?.date_naive().iso_week();
    let words = end.to_lowercase();
    let week = words
        .strip_prefix("week ")
        .or_else(|| words.strip_prefix("vecka "))?
        .parse::<u32>()
        .ok()?;
    if week != date.week() {
        return None;
    }
    NaiveDate::from_isoywd_opt(date.year(), week, Weekday::Sun)
}

fn related_to(
    target: &Assertion,
    other: &Assertion,
    context: &Context,
    class: elephant_types::publication::StatementClass,
) -> bool {
    let shared = target
        .subject_entity
        .iter()
        .chain(&target.object_entity)
        .any(|anchor| {
            other
                .subject_entity
                .iter()
                .chain(&other.object_entity)
                .any(|candidate| candidate.id() == anchor.id())
        });
    if shared || (class == StatementClass::Task && context.matches.contains_key(&other.base.id)) {
        return true;
    }
    if class != elephant_types::publication::StatementClass::DatedOccurrence {
        return false;
    }
    let words = occurrence_terms(target);
    let other_words = occurrence_terms(other);
    words.intersection(&other_words).take(2).count() == 2
}

fn later_source(
    context: &Context,
    target: &Assertion,
    other: &Assertion,
    now: DateTime<Utc>,
) -> bool {
    let Some(original) = context.sources.get(&target.base.id) else {
        return false;
    };
    context.sources.get(&other.base.id).is_some_and(|source| {
        available_by(source, now)
            && document_order(original, source) == Some(std::cmp::Ordering::Less)
    })
}

#[derive(serde::Serialize)]
struct DeclaredEnd {
    statement_class: StatementClass,
    end: String,
}

// Keep the model's choices and the validator on one clock and one rule.
fn eligible_declared_ends(
    target: &Assertion,
    context: &Context,
    now: DateTime<Utc>,
) -> Vec<DeclaredEnd> {
    let mut ends = Vec::new();
    if occurrence_target(target) {
        return ends;
    }
    let class = target
        .temporal_scope
        .as_ref()
        .map(|scope| StatementClass::from(scope.kind));
    if let (Some(statement_class), Some(end)) = (class, expected_end_date(target)) {
        if end < now.date_naive() {
            ends.push(DeclaredEnd {
                statement_class,
                end: end.to_string(),
            });
        }
    }
    if class.is_none_or(|kind| kind == StatementClass::TimeLimitedState) {
        if let Some(end) = context
            .document
            .as_ref()
            .and_then(|d| d.source_declared_end)
            .filter(|end| *end <= now)
        {
            ends.push(DeclaredEnd {
                statement_class: StatementClass::TimeLimitedState,
                end: end.to_rfc3339(),
            });
        }
    }
    ends
}

// Keep model text and record identifiers out of operational diagnostics.
fn validate(
    target: &Assertion,
    context: &Context,
    decision: &Decision,
    now: DateTime<Utc>,
) -> Result<(), &'static str> {
    if decision.rationale.trim().is_empty() {
        return Err("empty_rationale");
    }
    if decision.rationale.len() > 4096 {
        return Err("rationale_too_long");
    }
    if decision.uncertainty.len() > 4096 {
        return Err("uncertainty_too_long");
    }
    if decision.review_by.is_some_and(|date| date <= now) {
        return Err("review_by_not_future");
    }
    if occurrence_target(target) && decision.statement_class != StatementClass::DatedOccurrence {
        return Err("occurrence_class_mismatch");
    }
    if let Some(scope) = &target.temporal_scope {
        if StatementClass::from(scope.kind) != decision.statement_class {
            return Err("statement_class_mismatch");
        }
        if scope
            .unconfirmed
            .is_some_and(|value| value != decision.unconfirmed)
        {
            return Err("unconfirmed_mismatch");
        }
    }
    if decision.evidence.is_empty() {
        return Err("missing_citations");
    }
    if decision.evidence.len() > MAX_REVIEW_INPUTS {
        return Err("too_many_citations");
    }
    let mut unique = BTreeSet::new();
    for id in &decision.evidence {
        if !context.hashes.contains_key(id) {
            return Err("unknown_citation");
        }
        if !unique.insert(id) {
            return Err("duplicate_citation");
        }
    }
    let explicit_end = eligible_declared_ends(target, context, now)
        .iter()
        .any(|end| end.statement_class == decision.statement_class);
    let later = context.rows.iter().any(|other| {
        let event_change = decision.statement_class == StatementClass::DatedOccurrence
            && same_occurrence_change(target, other);
        other.base.id != target.base.id
            && decision.evidence.contains(&other.base.id)
            && (event_change
                || ((decision.basis != ReviewBasis::Correction || same_predicate(target, other))
                    && related_to(target, other, context, decision.statement_class)))
            && later_source(context, target, other, now)
    });
    match decision.basis {
        ReviewBasis::Correction | ReviewBasis::Cancellation | ReviewBasis::LaterContext
            if !later =>
        {
            Err("no_qualifying_later_evidence")
        }
        ReviewBasis::DeclaredEnd if !explicit_end => Err("no_elapsed_declared_end"),
        ReviewBasis::InsufficientEvidence if decision.state != Currentness::NeedsConfirmation => {
            Err("insufficient_evidence_requires_confirmation")
        }
        ReviewBasis::DirectEvidence if decision.state == Currentness::LikelyLapsed => {
            Err("direct_evidence_cannot_lapse")
        }
        _ => Ok(()),
    }
}

const REVIEW_KIND: &str = "run_maintenance_sweep.currentness";
const SUBMITTED_KIND: &str = "submit_assertion_currentness";

enum Answers {
    Independent([Decision; 2]),
    Submitted(Decision),
}

fn confirmed_change(
    target: &Assertion,
    context: &Context,
    passes: &[Decision; 2],
    as_of: DateTime<Utc>,
) -> bool {
    agreed_occurrence_change(&target.base.id, passes).is_some_and(|id| {
        context.rows.iter().any(|row| {
            &row.base.id == id
                && same_occurrence_change(target, row)
                && later_source(context, target, row, as_of)
        })
    })
}

// Retain the original passes for inspection, even when only their state labels agree.
// A proposed occurrence lapse needs agreement on a specific, verified change.
fn adjudicated_state(
    target: &Assertion,
    context: &Context,
    answers: &Answers,
    as_of: DateTime<Utc>,
) -> PipelineResult<Option<Currentness>> {
    let passes = match answers {
        Answers::Submitted(decision) => {
            if decision.state == Currentness::LikelyLapsed
                && (occurrence_target(target)
                    || decision.statement_class == StatementClass::DatedOccurrence)
            {
                return Err(PipelineError::ValidationError(
                    "an occurrence lapse requires two independent reviews".into(),
                ));
            }
            return Ok(Some(decision.state));
        }
        Answers::Independent(passes) => passes,
    };
    let [first, second] = passes;
    if first.state != second.state {
        return Ok(None);
    }
    // Two unrelated homonyms can yield the same state for different reasons.
    // A name-based lapse requires agreement on the same later passage.
    if first.state == Currentness::LikelyLapsed
        && passes
            .iter()
            .any(|p| p.evidence.iter().any(|id| context.matches.contains_key(id)))
        && !context.rows.iter().any(|row| {
            context.matches.contains_key(&row.base.id)
                && later_source(context, target, row, as_of)
                && passes.iter().all(|p| {
                    p.statement_class == StatementClass::Task
                        && p.evidence.contains(&target.base.id)
                        && p.evidence.contains(&row.base.id)
                })
        })
    {
        return Ok(None);
    }
    if first.state == Currentness::LikelyLapsed
        && (occurrence_target(target)
            || passes
                .iter()
                .any(|pass| pass.statement_class == StatementClass::DatedOccurrence))
        && !confirmed_change(target, context, passes, as_of)
    {
        return Ok(None);
    }
    Ok(Some(first.state))
}

fn stage(
    planning: &PlanningTruthMaintenanceStorage,
    target: &Assertion,
    previous: Option<Freshness>,
    context: &Context,
    answers: Answers,
    as_of: DateTime<Utc>,
    reviewer: String,
) -> PipelineResult<(String, Option<Currentness>)> {
    let (first, second) = match &answers {
        Answers::Independent([first, second]) => (first, second),
        Answers::Submitted(decision) => (decision, decision),
    };
    let state = adjudicated_state(target, context, &answers, as_of)?;
    let statement_class =
        (first.statement_class == second.statement_class).then_some(first.statement_class);
    let unconfirmed = (first.unconfirmed == second.unconfirmed).then_some(first.unconfirmed);
    let review_by = (first.review_by == second.review_by)
        .then_some(first.review_by)
        .flatten();
    let evidence: std::collections::BTreeSet<_> = first
        .evidence
        .iter()
        .chain(&second.evidence)
        .cloned()
        .collect();
    let id = &target.base.id;
    let mut row = prepare_claim_freshness(
        previous.as_ref(),
        id,
        "assertion",
        &target.base,
        ClaimFreshnessObservation {
            // The numerical freshness metric records observation recency.
            evidence_times: &[target.observed_at],
            evidence_strength: target.confidence,
            conflict_severity: 0.,
            corroboration_count: evidence.len(),
        },
    );
    // Contextual review owns this projection. The numerical decay sweep has no review scheduled.
    row.next_review_at = None;
    row.demote = state == Some(Currentness::LikelyLapsed);
    row.rationale = None;
    if let Some(old) = &previous {
        elephant_storage::public_mutation::inherit_public_envelope(&mut row.base, &old.base)?;
    }
    let links: BTreeMap<_, _> = context
        .matches
        .iter()
        .filter_map(|(id, m)| Some((id.clone(), m.support.clone()?)))
        .collect();
    let mut inputs = Vec::new();
    let mut observed = BTreeSet::new();
    for pair in context.matches.values() {
        for entity in [&pair.target, &pair.other] {
            if observed.insert(&entity.base.id) {
                planning.observe(entity)?;
                if links.is_empty() {
                    elephant_storage::public_mutation::inherit_public_envelope(
                        &mut row.base,
                        &entity.base,
                    )?;
                }
                inputs.push(entity.base.clone());
            }
        }
    }
    for claim in &context.rows {
        planning.observe(claim)?;
        let mut envelope = claim.base.clone();
        envelope.subjects = claim.subjects();
        if links.is_empty() {
            elephant_storage::public_mutation::inherit_public_envelope(&mut row.base, &envelope)?;
        }
        inputs.push(claim.base.clone());
    }
    let receipt_id = match &answers {
        Answers::Independent(_) => planning.commit_identity(REVIEW_KIND, &target.base.space_id)?,
        Answers::Submitted(_) => {
            planning.commit_identity(SUBMITTED_KIND, &target.base.id.to_string())?
        }
    };
    let (passes, submitted) = match answers {
        Answers::Independent(pair) => (Some(pair), None),
        Answers::Submitted(outcome) => (None, Some(outcome)),
    };
    let mut review = AssertionReview {
        receipt_id,
        inputs: context.hashes.clone(),
        assessment: CurrentnessAssessment {
            version: String::new(),
            state,
            statement_class,
            unconfirmed,
            review_by,
            document: context.document.clone(),
            rationale: String::new(),
            reviewer,
            as_of,
            evidence: evidence.into_iter().collect(),
        },
        passes,
        submitted,
    };
    let version = review_version(id, &review)?;
    review.assessment.version.clone_from(&version);
    if links.is_empty() {
        row.assertion_review = Some(review);
        planning.stage_inherited(previous, row, &inputs)?;
    } else {
        let before = planning.prepared_plan()?;
        let mut plan = before.clone();
        plan.linked_reviews
            .push(elephant_storage::identity_review::linked::LinkedReview {
                target: id.clone(),
                review,
                links,
            });
        planning.adopt_plan(&before, plan)?;
    }
    Ok((version, state))
}

fn review_due(
    last: DateTime<Utc>,
    state: Option<Currentness>,
    review_by: Option<DateTime<Utc>>,
    document_due: Option<DateTime<Utc>>,
    end: Option<NaiveDate>,
    now: DateTime<Utc>,
) -> bool {
    end.is_some_and(|date| last.date_naive() <= date && date < now.date_naive())
        || [review_by, document_due]
            .into_iter()
            .flatten()
            .any(|due| last < due && due <= now)
        || (matches!(state, None | Some(Currentness::NeedsConfirmation))
            && now - last >= chrono::Duration::days(1))
}

#[derive(Default)]
pub(super) struct Round {
    pub(super) versions: BTreeMap<RecordId, String>,
    pub(super) counts: Counts,
}

#[derive(Default)]
pub(super) struct Counts {
    reviewed: usize,
    lapsed: usize,
    needs_confirmation: usize,
    undecided: usize,
    invalid: usize,
}

impl Counts {
    pub(super) fn log(&self, space: &str) {
        tracing::warn!(
            space,
            reviewed = self.reviewed,
            lapsed = self.lapsed,
            needs_confirmation = self.needs_confirmation,
            undecided = self.undecided,
            invalid = self.invalid,
            "Currentness review round"
        );
    }
}

pub(super) async fn prepare(
    planning: &PlanningTruthMaintenanceStorage,
    storage: &StorageClient,
    space: &str,
    config: &MaintenanceConfig,
    control: &MaintenanceControl,
) -> PipelineResult<Option<Round>> {
    use elephant_storage::space_config_repository::SpaceResolutionError;
    use elephant_types::provider_binding::{ModelOperation, ProviderAuthorizationError};
    if !cfg!(feature = "meerkat-extraction")
        || config.max_candidates_per_sweep == 0
        || config.reviews_per_round == 0
    {
        return Ok(None);
    }
    match elephant_storage::SpaceConfigRepository::new(storage.clone())
        .authorize_model_operation(space, ModelOperation::TruthMaintenance, None)
        .await
    {
        Ok(_) => {}
        Err(SpaceResolutionError::Storage(e)) => return Err(e.into()),
        Err(SpaceResolutionError::Authorization(reason)) => {
            match reason {
                ProviderAuthorizationError::MissingBinding
                | ProviderAuthorizationError::MissingConfiguration => {
                    tracing::warn!(
                        space,
                        "Currentness review skipped: missing truth_maintenance binding"
                    );
                }
                _ => tracing::warn!(
                    space,
                    "Currentness review skipped: truth_maintenance authorization unavailable"
                ),
            }
            return Ok(None);
        }
    }
    review_round(
        planning,
        storage,
        space,
        control,
        config.reviews_per_round,
        super::REVIEW_ROUND_BUDGET,
        |input| decide(storage, space, config, input),
    )
    .await
    .map(Some)
}

enum Outcome {
    Invalid(String),
    Reviewed(String, Option<Currentness>),
}

async fn review_round<F, Fut>(
    planning: &PlanningTruthMaintenanceStorage,
    storage: &StorageClient,
    space: &str,
    control: &MaintenanceControl,
    limit: usize,
    budget: std::time::Duration,
    reviewer: F,
) -> PipelineResult<Round>
where
    F: Fn(Value) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = PipelineResult<(Decision, String)>> + Send,
{
    let cancel = &control.cancel;
    let mut round = Round::default();
    if limit == 0 {
        return Ok(round);
    }
    cancel.checkpoint("maintenance.currentness")?;
    let assertions = AssertionRepository::new(storage.clone());
    let started = std::time::Instant::now();
    let schedule = schedule::candidates(storage, space, &control.review_cursor, limit).await?;
    for id in schedule.ids {
        let nominations = schedule.names.get(&id).map_or(&[][..], Vec::as_slice);
        cancel.checkpoint("maintenance.currentness")?;
        let Some(target) = assertions.get(space, &id).await?.filter(candidate) else {
            continue;
        };
        let Some(outcome) = Box::pin(assess_target(
            planning,
            storage,
            &target,
            nominations,
            control,
            &reviewer,
        ))
        .await?
        else {
            continue;
        };
        let counts = &mut round.counts;
        match outcome {
            Outcome::Invalid(digest) => {
                counts.invalid += 1;
                control.review_cursor.update(space, |position| {
                    position
                        .invalid_attempts
                        .insert(id.clone(), (digest, Utc::now() + chrono::Duration::days(1)));
                    position.invalid = Some(id);
                });
            }
            Outcome::Reviewed(version, state) => {
                round.versions.insert(id, version);
                counts.reviewed += 1;
                match state {
                    Some(Currentness::LikelyLapsed) => counts.lapsed += 1,
                    Some(Currentness::NeedsConfirmation) => counts.needs_confirmation += 1,
                    None => counts.undecided += 1,
                    Some(Currentness::LikelyCurrent) => {}
                }
            }
        }
        // Invalid model output still consumed a target's provider budget.
        if counts.reviewed + counts.invalid >= limit || started.elapsed() >= budget {
            break;
        }
    }
    drop(assertions);
    Ok(round)
}

/// Run one ordinary currentness transaction with an injected reviewer in integration tests.
#[cfg(any(test, feature = "test-utils"))]
pub async fn review_with_fixture<F, Fut>(
    storage: &StorageClient,
    space: &str,
    reviewer: F,
) -> PipelineResult<BTreeMap<RecordId, String>>
where
    F: Fn(Value) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = PipelineResult<(Decision, String)>> + Send,
{
    let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), space, None).await?;
    let versions = review_round(
        &planning,
        storage,
        space,
        &MaintenanceControl::default(),
        1,
        super::REVIEW_ROUND_BUDGET,
        reviewer,
    )
    .await?
    .versions;
    if !versions.is_empty() {
        let result = super::MaintenanceSweepResult {
            currentness_reviews: versions.clone(),
            ..Default::default()
        };
        planning.audit_pending_effects(REVIEW_KIND).await?;
        planning
            .commit(REVIEW_KIND, space, &json!({}), &result)
            .await?;
    }
    Ok(versions)
}

async fn valid_pass<F, Fut>(
    pass: u8,
    reviewer: &F,
    input: Value,
    target: &Assertion,
    context: &Context,
    as_of: DateTime<Utc>,
) -> PipelineResult<Option<(Decision, String)>>
where
    F: Fn(Value) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = PipelineResult<(Decision, String)>> + Send,
{
    let reason = match Box::pin(reviewer(input)).await {
        Ok((decision, principal)) => match validate(target, context, &decision, as_of) {
            Ok(()) => return Ok(Some((decision, principal))),
            Err(reason) => reason,
        },
        Err(PipelineError::ValidationError(message)) => match message.as_str() {
            "Invalid structured currentness assessment" => "invalid_structured_output",
            "missing structured currentness decision" => "missing_structured_output",
            _ => "decision_decode_failed",
        },
        Err(error) => return Err(error),
    };
    tracing::warn!(pass, reason, "invalid currentness review");
    Ok(None)
}

async fn assess_target<F, Fut>(
    planning: &PlanningTruthMaintenanceStorage,
    storage: &StorageClient,
    target: &Assertion,
    nominations: &[names::Nomination],
    control: &MaintenanceControl,
    reviewer: &F,
) -> PipelineResult<Option<Outcome>>
where
    F: Fn(Value) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = PipelineResult<(Decision, String)>> + Send,
{
    let cancel = &control.cancel;
    let space = &target.base.space_id;
    // If owner precedence cannot be proven, defer just this target. Never
    // let a stale owner receipt authorize a new maintenance review.
    let last_word = match Box::pin(
        elephant_storage::action_disposition::ActionDispositionRepository::new(storage.clone())
            .latest_word(space, &target.base.id, &|_| true),
    )
    .await
    {
        Err(elephant_storage::StorageError::Conflict(code))
            if code == "receipt_source_not_current" =>
        {
            return Ok(None)
        }
        result => result?,
    };
    if last_word
        .as_ref()
        .is_some_and(|word| word.state == "closed_by_owner")
    {
        return Ok(None);
    }
    let Some(context) = Box::pin(context(storage, target, nominations)).await? else {
        return Ok(None);
    };
    if context.document.is_none() && !legacy_candidate(target) {
        return Ok(None);
    }
    let head = Freshness::for_target_id(space, &target.base.id);
    let previous = FreshnessRepository::new(storage.clone())
        .get(space, &head)
        .await?;
    let as_of = Utc::now();
    let public = previous.as_ref().and_then(|r| r.assertion_review.as_ref());
    let private =
        elephant_storage::identity_review::linked::latest(storage, space, &target.base.id, public)
            .await?;
    let prior = private.as_ref().map(|row| &row.review).or(public);
    if prior.is_none()
        && last_word.is_none()
        && context
            .document
            .as_ref()
            .is_some_and(|decision| decision.review_by > as_of)
        && !context.rows.iter().any(|row| {
            (same_occurrence_change(target, row) || context.matches.contains_key(&row.base.id))
                && later_source(&context, target, row, as_of)
        })
    {
        return Ok(None);
    }
    if let Some(old) = prior {
        let due = review_due(
            old.assessment.as_of,
            old.assessment.state,
            old.assessment.review_by,
            context.document.as_ref().map(|d| d.review_by),
            expected_end_date(target),
            as_of,
        );
        // Older receipts can record a lone submission or agreement only on a state label.
        let unsupported_lapse = occurrence_target(target)
            && old.assessment.state == Some(Currentness::LikelyLapsed)
            && old.passes.as_ref().is_none_or(|passes| {
                !confirmed_change(target, &context, passes, old.assessment.as_of)
            });
        if (old.passes.is_some() || old.submitted.is_some())
            && !unsupported_lapse
            && last_word
                .as_ref()
                .is_none_or(|word| word.recorded_at <= old.assessment.as_of)
            && !due
            && old.inputs == context.hashes
            && elephant_storage::assertion_review::certified_review(
                storage,
                space,
                &target.base.id,
                old,
            )
            .await?
        {
            return Ok(None);
        }
    }
    cancel.checkpoint("maintenance.currentness")?;
    // The clock advances every sweep. Include its semantic consequence
    // (a newly eligible end), not the changing timestamp, in the retry key.
    let mut input = json!({"target":target.base.id, "claims":context.facts,
        "eligible_declared_ends":eligible_declared_ends(target, &context, as_of)});
    let digest = crate::maintenance_commit::request_fingerprint(&(
        &input,
        &context.hashes,
        last_word.as_ref().map(|word| &word.request_fingerprint),
    ))?;
    let cooling_down = control.review_cursor.update(space, |position| {
        if position
            .invalid_attempts
            .get(&target.base.id)
            .is_some_and(|(previous, retry_at)| previous == &digest && as_of < *retry_at)
        {
            return true;
        }
        position.invalid_attempts.remove(&target.base.id);
        false
    });
    if cooling_down {
        return Ok(None);
    }
    input["as_of"] = json!(as_of);
    let Some((a, principal)) =
        valid_pass(1, &reviewer, input.clone(), target, &context, as_of).await?
    else {
        return Ok(Some(Outcome::Invalid(digest)));
    };
    cancel.checkpoint("maintenance.currentness")?;
    let Some((b, second_principal)) =
        valid_pass(2, &reviewer, input, target, &context, as_of).await?
    else {
        return Ok(Some(Outcome::Invalid(digest)));
    };
    if principal != second_principal {
        return Err(PipelineError::ValidationError(
            "reviewer binding changed between passes".into(),
        ));
    }
    let (version, state) = stage(
        planning,
        target,
        previous,
        &context,
        Answers::Independent([a, b]),
        as_of,
        principal,
    )?;
    Ok(Some(Outcome::Reviewed(version, state)))
}

/// A submitted outcome names the exact reviewed statements and their version fingerprints.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmittedReview {
    /// Previously observed visible review, or absent on an initial or inapplicable decision.
    pub expected_version: Option<String>,
    /// Every item in the dossier, including the target, as returned by the evidence endpoint.
    pub inputs: BTreeMap<RecordId, String>,
    /// A signed caller supplies its judgement alone; it never attests to two internal passes.
    pub outcome: Decision,
}

/// Apply one review for the named space reviewer under its current grant, input and epoch fences.
/// All earlier and newly declared evidence must be readable by the authenticated caller.
pub async fn submit_review(
    storage: &StorageClient,
    space: &str,
    actor: &str,
    target_id: &RecordId,
    submission: SubmittedReview,
    authorize: &elephant_storage::read_eligibility::ReadAuthorization<'_>,
) -> PipelineResult<String> {
    use elephant_storage::space_grant_repository::SpaceGrantRepository;
    let canonical = elephant_storage::canonical_commit::CanonicalRepository::new(storage.clone());
    let read_epoch = canonical.observe_epoch(space).await?;
    let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), space, None).await?;
    if !SpaceGrantRepository::new(storage.clone())
        .get(space, actor)
        .await?
        .is_some_and(|g| g.active && g.scopes.contains("review:source"))
    {
        return Err(PipelineError::SecurityViolation(
            "reviewer assignment required".into(),
        ));
    }
    if submission.inputs.is_empty()
        || submission.inputs.len() > MAX_REVIEW_INPUTS
        || !submission.inputs.contains_key(target_id)
    {
        return Err(PipelineError::ValidationError(
            "invalid review input set".into(),
        ));
    }
    let repo = AssertionRepository::new(storage.clone());
    let mut context = Context {
        rows: vec![],
        matches: BTreeMap::new(),
        hashes: submission.inputs,
        facts: vec![],
        document: None,
        sources: BTreeMap::new(),
    };
    for (id, hash) in &context.hashes {
        let missing = || PipelineError::NotFound("Review input unavailable".into());
        let row = repo
            .get(space, id)
            .await?
            .filter(candidate)
            .ok_or_else(missing)?;
        let proof = review_evidence(storage, &row, authorize)
            .await?
            .ok_or_else(missing)?;
        if proof.digest != *hash {
            return Err(elephant_storage::StorageError::Conflict(
                "currentness_review_input_changed".into(),
            )
            .into());
        }
        if id == target_id {
            context.document = proof.document;
        }
        context.sources.insert(id.clone(), proof.source_context);
        context.rows.push(row);
    }
    if context.document.is_none() {
        return Err(PipelineError::ValidationError(
            "review requires a published source decision".into(),
        ));
    }
    let target = context
        .rows
        .iter()
        .find(|row| &row.base.id == target_id)
        .ok_or_else(|| PipelineError::NotFound("Review target absent".into()))?;
    let target_source = context
        .sources
        .get(target_id)
        .ok_or_else(|| PipelineError::NotFound("Review target evidence absent".into()))?;
    let suggestions = newer_review_inputs(storage, target, target_source, authorize).await?;
    if suggestions
        .inputs
        .iter()
        .any(|(id, hash)| context.hashes.get(id) != Some(hash))
    {
        return Err(elephant_storage::StorageError::Conflict(
            "currentness_review_context_changed".into(),
        )
        .into());
    }
    if Box::pin(
        elephant_storage::action_disposition::ActionDispositionRepository::new(storage.clone())
            .latest_word(space, target_id, authorize),
    )
    .await?
    .is_some_and(|word| word.state == "closed_by_owner")
    {
        return Err(
            elephant_storage::StorageError::Conflict("owner_disposition_in_force".into()).into(),
        );
    }
    let head = Freshness::for_target_id(space, target_id);
    let previous = FreshnessRepository::new(storage.clone())
        .get(space, &head)
        .await?;
    if previous.as_ref().is_some_and(|row| !authorize(&row.base)) {
        return Err(PipelineError::SecurityViolation(
            "Review target unavailable".into(),
        ));
    }
    let current =
        elephant_storage::assertion_review::verified_claim_review(storage, target, authorize)
            .await?;
    if let Some(replay) = current.as_ref().filter(|r| {
        r.assessment.reviewer == actor
            && r.inputs == context.hashes
            && r.submitted.as_ref() == Some(&submission.outcome)
    }) {
        if canonical.observe_epoch(space).await? != read_epoch {
            return Err(elephant_storage::StorageError::Conflict(
                "currentness_review_changed".into(),
            )
            .into());
        }
        return Ok(replay.assessment.version.clone());
    }
    if current.as_ref().map(|r| &r.assessment.version) != submission.expected_version.as_ref() {
        return Err(
            elephant_storage::StorageError::Conflict("currentness_review_changed".into()).into(),
        );
    }
    let public = previous
        .as_ref()
        .and_then(|row| row.assertion_review.as_ref());
    if current.is_none()
        && (public.is_some()
            || elephant_storage::identity_review::linked::latest(storage, space, target_id, public)
                .await?
                .is_some())
    {
        // A superseded or unreadable prior assessment may not be overwritten by a low-scope caller.
        // Governed maintenance can prepare a fresh version after an input is withdrawn.
        return Err(PipelineError::SecurityViolation(
            "Review target unavailable".into(),
        ));
    }
    let now = Utc::now();
    validate(target, &context, &submission.outcome, now).map_err(|reason| {
        PipelineError::ValidationError(format!("invalid currentness assessment: {reason}"))
    })?;
    let (version, _) = stage(
        &planning,
        target,
        previous,
        &context,
        Answers::Submitted(submission.outcome),
        now,
        actor.into(),
    )?;
    let result = super::MaintenanceSweepResult {
        currentness_reviews: BTreeMap::from([(target_id.clone(), version.clone())]),
        ..Default::default()
    };
    planning.audit_pending_effects(SUBMITTED_KIND).await?;
    planning
        .commit(
            SUBMITTED_KIND,
            &target_id.to_string(),
            &json!({"claim":target_id,"review_version":version,"reviewer":actor}),
            &result,
        )
        .await?;
    Ok(version)
}

#[cfg(feature = "meerkat-extraction")]
async fn decide(
    storage: &StorageClient,
    space: &str,
    config: &MaintenanceConfig,
    input: Value,
) -> PipelineResult<(Decision, String)> {
    use meerkat::{AgentBuildConfig, BudgetLimits, OutputSchema};
    use meerkat_core::SystemPromptOverride;
    use std::time::Duration;
    let schema = json!({"type":"object","additionalProperties":false,"required":["state","basis","statement_class","unconfirmed","review_by","rationale","uncertainty","evidence"],
        "properties":{"state":{"type":"string","enum":["likely_current","likely_lapsed","needs_confirmation"]},
        "basis":{"type":"string","enum":["direct_evidence","declared_end","correction","cancellation","later_context","insufficient_evidence"]},
        "statement_class":{"type":"string","enum":["standing_fact","dated_occurrence","time_limited_state","task"]},
        "unconfirmed":{"type":"boolean"}, "review_by":{"type":["string","null"],"format":"date-time"},
        "uncertainty":{"type":"string"}, "rationale":{"type":"string"},"evidence":{"type":"array","items":{"type":"string"}}}});
    let mut build = AgentBuildConfig::new(config.model.clone());
    build.system_prompt =
        SystemPromptOverride::Set(include_str!("../../prompts/currentness_review.txt").into());
    build.output_schema = Some(
        OutputSchema::new(schema)
            .map_err(|e| PipelineError::ConfigError(e.to_string()))?
            .with_name("currentness_review")
            .strict(),
    );
    build.budget_limits = Some(
        BudgetLimits::default()
            .with_max_tokens(16000)
            .with_max_duration(Duration::from_secs(60)),
    );
    build.max_tokens = Some(1200);
    build.structured_output_retries = Some(1);
    let (result, binding) = Box::pin(super::reviewer::run(
        storage,
        space,
        elephant_types::provider_binding::ModelOperation::TruthMaintenance,
        build,
        input.to_string(),
    ))
    .await?;
    if result.terminal_cause_kind.is_some() {
        return Err(PipelineError::ExtractionError(
            "Maintenance review agent did not complete".into(),
        ));
    }
    if result.extraction_error.is_some() {
        return Err(PipelineError::ValidationError(
            "Invalid structured currentness assessment".into(),
        ));
    }
    let value = result.structured_output.ok_or_else(|| {
        PipelineError::ValidationError("missing structured currentness decision".into())
    })?;
    Ok((
        serde_json::from_value(value).map_err(|e| PipelineError::ValidationError(e.to_string()))?,
        format!("recall:maintenance:{}", binding.profile_id),
    ))
}

#[cfg(not(feature = "meerkat-extraction"))]
async fn decide(
    _: &StorageClient,
    _: &str,
    _: &MaintenanceConfig,
    _: Value,
) -> PipelineResult<(Decision, String)> {
    Err(PipelineError::ConfigError(
        "Recall review agent is unavailable in this build".into(),
    ))
}

#[cfg(test)]
#[path = "currentness_import_tests.rs"]
mod imported_occurrence;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use elephant_storage::read_eligibility::{CurrentRead, ReadEligibility};
    use elephant_storage::{
        DocRepository, DocRevisionRepository, EntityRepository, SpaceConfigRepository,
    };
    use elephant_types::records::assertion::EvidenceSpan;
    use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
    use elephant_types::records::entity::EntityType;
    use elephant_types::records::{Doc, DocRevision, Entity, SpaceConfig};
    use elephant_types::{Link, TableName};
    const SPACE: &str = "currentness-test";
    const FIRST: &str = "2024-09-01T10:00:00Z";
    const SECOND: &str = "2024-09-02T10:00:00Z";
    const THIRD: &str = "2024-09-03T10:00:00Z";
    const SOURCE_OBSERVATION: &str = "2025-01-15T12:00:00Z";
    const RECEIVED: &str = "2025-01-15T12:30:00+01:00";

    fn base(table: TableName) -> BaseFields {
        BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into())
    }
    async fn claim(
        storage: &StorageClient,
        subject: &RecordId,
        predicate: &str,
        text: &str,
        authored: Option<&str>,
    ) -> Assertion {
        use elephant_types::records::{Source, SourceType};
        let digest = crate::extraction::AssertionValidator::hash_quote(text);
        let mut source = Source::new(base(TableName::Source), SourceType::Email, digest.clone());
        // A connector normalizes an observation into both timestamp fields even on undated mail.
        source.metadata = json!({"observed_at": SOURCE_OBSERVATION, "timestamp": SOURCE_OBSERVATION,
                "relative_reference_time": RECEIVED, "relative_reference_basis": "received"});
        source.timestamp = Some(SOURCE_OBSERVATION.parse().unwrap());
        if let Some(authored) = authored {
            if authored.len() == 10 {
                source.metadata["document_date"] = json!(authored);
            } else {
                source.timestamp = Some(authored.parse().unwrap());
                source.metadata["timestamp"] = json!(authored);
                source.metadata["timestamp_basis"] = json!("authored");
            }
        }
        let source = elephant_storage::SourceRepository::new(storage.clone())
            .create(source)
            .await
            .unwrap();
        let doc = DocRepository::new(storage.clone())
            .create(Doc {
                base: base(TableName::Doc),
                title: "Project notes".into(),
                text: text.into(),
                sidecar_text: None,
                source: Some(Link::new(source.base.id.clone())),
                media_attachments: vec![],
                rendition_key: digest.clone(),
                metadata: json!({}),
            })
            .await
            .unwrap();
        let rev = DocRevisionRepository::new(storage.clone())
            .create(DocRevision {
                base: base(TableName::DocRevision),
                doc: Link::new(doc.base.id),
                text: text.into(),
                text_hash: digest.clone(),
                renderer: RendererMetadata {
                    name: "text".into(),
                    version: "1".into(),
                    config_hash: None,
                },
                manifest: None,
                supersedes: None,
                status: RevisionStatus::Active,
                rendered_at: Utc::now(),
            })
            .await
            .unwrap();
        let span = EvidenceSpan {
            revision: Link::new(rev.base.id),
            node: None,
            start: 0,
            end: u32::try_from(text.len()).unwrap(),
            quote_hash: digest,
        };
        let mut claim_base = base(TableName::Assertion);
        claim_base.provenance.sources.push(source.base.id);
        let mut value = json!(claim_base);
        value.as_object_mut().unwrap().extend(
            json!({"subject_text":"Project","predicate_raw":predicate,
            "object_text":text,"subject_entity":subject,"evidence":span,"asserted_at":Utc::now(),
            "resolution_status":"resolved","observed_at":Utc::now(),"assertion_key":text})
            .as_object()
            .unwrap()
            .clone(),
        );
        AssertionRepository::new(storage.clone())
            .create(serde_json::from_value(value).unwrap())
            .await
            .unwrap()
    }
    #[test]
    fn currentness_due_times_and_old_sweep_inputs() {
        let serialized = json!(MaintenanceConfig::default());
        assert!(serialized.get("reviews_per_round").is_none());
        let old: MaintenanceConfig = serde_json::from_value(serialized).unwrap();
        assert_eq!(old.reviews_per_round, 1);
        let last = DateTime::parse_from_rfc3339(FIRST).unwrap().to_utc();
        let day = last + chrono::Duration::days(1);
        let before = day - chrono::Duration::seconds(1);
        for state in [None, Some(Currentness::NeedsConfirmation)] {
            assert!(!review_due(last, state, None, None, None, before));
            assert!(review_due(last, state, None, None, None, day));
        }
        let current = Some(Currentness::LikelyCurrent);
        assert!(!review_due(
            last,
            current,
            Some(last),
            Some(last),
            None,
            day
        ));
        assert!(review_due(last, current, Some(day), None, None, day));
        assert!(review_due(last, current, None, Some(day), None, day));
        assert!(review_due(
            last,
            current,
            None,
            None,
            Some(last.date_naive()),
            day
        ));
    }

    #[tokio::test]
    #[expect(clippy::panic, reason = "An unexpected reviewer call fails the test")]
    async fn currentness_prioritizes_newest_actions_and_certifies_a_batch() {
        for storage in [
            StorageClient::new_embedded().await.unwrap(),
            StorageClient::new_memory().await.unwrap(),
        ] {
            if storage.embedded_store().is_none() {
                elephant_migrations::apply_schema(&storage).await.unwrap();
            }
            SpaceConfigRepository::new(storage.clone())
                .create(SpaceConfig {
                    base: base(TableName::SpaceConfig),
                    embedding_provider: "unconfigured".into(),
                    embedding_model: "unconfigured".into(),
                    embedding_dims: 1,
                    processing: None,
                    purpose: None,
                    skill: None,
                })
                .await
                .unwrap();
            let subject = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("project"),
                    "Project".into(),
                ))
                .await
                .unwrap()
                .base
                .id;
            let older = claim(
                &storage,
                &subject,
                "requires_action",
                "Return the form.",
                Some(FIRST),
            )
            .await;
            let newer = claim(
                &storage,
                &subject,
                "REQUIRES_ACTION",
                "Send the proof.",
                Some(SECOND),
            )
            .await;
            let dated = claim(
                &storage,
                &subject,
                "scheduled_for",
                "Visit on Friday.",
                Some(SECOND),
            )
            .await;
            let note = claim(&storage, &subject, "said", "See attached.", Some(THIRD)).await;
            let control = MaintenanceControl::default();
            let ids = schedule::candidates(&storage, SPACE, &control.review_cursor, 2)
                .await
                .unwrap()
                .ids;
            assert_eq!(
                ids,
                [&newer, &older, &dated, &note].map(|row| row.base.id.clone())
            );

            let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
                .await
                .unwrap();
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let reviewer = |input: Value| {
                let index = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let target = [&newer, &older][index / 2];
                assert_eq!(input["target"], json!(target.base.id));
                let decision = Decision {
                    state: if index == 3 {
                        Currentness::LikelyCurrent
                    } else {
                        Currentness::NeedsConfirmation
                    },
                    basis: ReviewBasis::DirectEvidence,
                    statement_class: StatementClass::Task,
                    unconfirmed: false,
                    review_by: None,
                    uncertainty: String::new(),
                    rationale: "The request is present.".into(),
                    evidence: vec![target.base.id.clone()],
                };
                async move { Ok((decision, "recall:maintenance:test".into())) }
            };
            let invalid_control = MaintenanceControl::default();
            let invalid = review_round(
                &planning,
                &storage,
                SPACE,
                &invalid_control,
                60,
                std::time::Duration::ZERO,
                |_| async { Err(PipelineError::ValidationError("invalid response".into())) },
            )
            .await
            .unwrap();
            assert_eq!(invalid.counts.invalid, 1);
            assert!(invalid.versions.is_empty());
            let resumed = schedule::candidates(&storage, SPACE, &invalid_control.review_cursor, 1)
                .await
                .unwrap()
                .ids;
            assert_eq!(resumed[0], older.base.id);
            // Both targets retain independent refusals across subsequent rounds.
            let reject = |input: Value| {
                assert_eq!(input["eligible_declared_ends"], json!([]));
                async { Err(PipelineError::ValidationError("invalid response".into())) }
            };
            let second = Box::pin(review_round(
                &planning,
                &storage,
                SPACE,
                &invalid_control,
                1,
                super::super::REVIEW_ROUND_BUDGET,
                &reject,
            ))
            .await
            .unwrap();
            assert_eq!(second.counts.invalid, 1);
            for target in [&newer, &older, &newer] {
                assert!(Box::pin(assess_target(
                    &planning,
                    &storage,
                    target,
                    &[],
                    &invalid_control,
                    &|_| async { panic!("retried unchanged invalid input") }
                ))
                .await
                .unwrap()
                .is_none());
            }
            invalid_control.review_cursor.update(SPACE, |position| {
                let attempts = &mut position.invalid_attempts;
                assert!(attempts[&newer.base.id].1 > Utc::now() + chrono::Duration::hours(23));
                attempts.get_mut(&newer.base.id).unwrap().1 = Utc::now();
                attempts.get_mut(&older.base.id).unwrap().0 = "earlier context".into();
            });
            let retry = Box::pin(review_round(
                &planning,
                &storage,
                SPACE,
                &invalid_control,
                2,
                super::super::REVIEW_ROUND_BUDGET,
                &reject,
            ))
            .await
            .unwrap();
            assert_eq!(retry.counts.invalid, 2);
            let disabled = review_round(
                &planning,
                &storage,
                SPACE,
                &control,
                0,
                super::super::REVIEW_ROUND_BUDGET,
                &reviewer,
            )
            .await
            .unwrap();
            assert!(disabled.versions.is_empty());
            let round = review_round(
                &planning,
                &storage,
                SPACE,
                &control,
                2,
                super::super::REVIEW_ROUND_BUDGET,
                reviewer,
            )
            .await
            .unwrap();
            assert_eq!(calls.into_inner(), 4);
            assert_eq!(round.counts.reviewed, 2);
            assert_eq!(round.counts.needs_confirmation, 1);
            assert_eq!(round.counts.undecided, 1);
            assert_eq!(round.counts.lapsed, 0);
            let result = super::super::MaintenanceSweepResult {
                currentness_reviews: round.versions,
                ..Default::default()
            };
            planning.audit_pending_effects(REVIEW_KIND).await.unwrap();
            planning
                .commit(REVIEW_KIND, SPACE, &json!({}), &result)
                .await
                .unwrap();
            drop(planning);
            for target in [&newer, &older] {
                let review = elephant_storage::assertion_review::verified_claim_review(
                    &storage,
                    target,
                    &|_| true,
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(
                    review.assessment.version,
                    result.currentness_reviews[&target.base.id]
                );
            }
            let next = schedule::candidates(&storage, SPACE, &control.review_cursor, 2)
                .await
                .unwrap()
                .ids;
            assert_eq!(&next[..2], &[dated.base.id, note.base.id]);
            assert_eq!(next.len(), 3);
            let again = schedule::candidates(&storage, SPACE, &control.review_cursor, 2)
                .await
                .unwrap()
                .ids;
            assert_ne!(next[2], again[2]);

            // Both attempts race a write. The final one must prove the same
            // assessment again, and must refuse a withdrawn assessment.
            for withdraw in [false, true] {
                let run = |attempt| {
                    let storage = storage.clone();
                    let mut row = newer.clone();
                    Box::pin(async move {
                        let reader = ReadEligibility::new(storage.clone());
                        row.project_for_view(&reader, &|_| true, true)
                            .await
                            .unwrap();
                        assert!(row.currentness.is_some());
                        if withdraw && attempt == 1 {
                            let id = Freshness::for_target_id(SPACE, &row.base.id);
                            elephant_storage::FreshnessRepository::new(storage)
                                .delete(SPACE, &id)
                                .await
                                .unwrap();
                        } else {
                            EntityRepository::new(storage)
                                .create(Entity::new(
                                    base(TableName::Entity),
                                    EntityType::new("project"),
                                    "Unrelated".into(),
                                ))
                                .await
                                .unwrap();
                        }
                        attempt
                    })
                };
                let read = Box::pin(elephant_storage::read_eligibility::with_read_fence_retry(
                    storage.clone(),
                    2,
                    run,
                ))
                .await;
                if withdraw {
                    assert!(matches!(
                        read,
                        Err(elephant_storage::StorageError::Conflict(_))
                    ));
                } else {
                    assert_eq!(read.unwrap(), 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn task_review_reopens_for_authorized_namesakes_and_requires_the_same_passage() {
        for storage in [
            StorageClient::new_embedded().await.unwrap(),
            StorageClient::new_memory().await.unwrap(),
        ] {
            if storage.embedded_store().is_none() {
                elephant_migrations::apply_schema(&storage).await.unwrap();
            }
            SpaceConfigRepository::new(storage.clone())
                .create(SpaceConfig {
                    base: base(TableName::SpaceConfig),
                    embedding_provider: "unconfigured".into(),
                    embedding_model: "unconfigured".into(),
                    embedding_dims: 1,
                    processing: None,
                    purpose: None,
                    skill: None,
                })
                .await
                .unwrap();
            let entities = EntityRepository::new(storage.clone());
            let claims = AssertionRepository::new(storage.clone());
            let mut records = Vec::new();
            for (kind, name, level) in [
                ("person", "Alex Example", 0),
                ("person", " ALEX  Example ", 0),
                ("person", "Sender", 0),
                ("org", "Alex Example", 0),
                ("person", "Alex Example", 1),
                ("person", "Alex Example", 0),
            ] {
                let mut fields = base(TableName::Entity);
                fields.security.level = level;
                records.push(
                    entities
                        .create(Entity::new(fields, EntityType::new(kind), name.into()))
                        .await
                        .unwrap(),
                );
            }
            let id = |i: usize| &records[i].base.id;
            let mut task = claim(
                &storage,
                id(0),
                "requires_action",
                "Alex, please send proof for invoice 42.",
                Some(FIRST),
            )
            .await;
            task.base.subjects.push(Link::new(id(0).clone()));
            let task = claims
                .update(SPACE, &task.base.id.clone(), task)
                .await
                .unwrap();
            let decision = |later: Option<&RecordId>| Decision {
                state: if later.is_some() {
                    Currentness::LikelyLapsed
                } else {
                    Currentness::NeedsConfirmation
                },
                basis: if later.is_some() {
                    ReviewBasis::LaterContext
                } else {
                    ReviewBasis::InsufficientEvidence
                },
                statement_class: StatementClass::Task,
                unconfirmed: false,
                review_by: None,
                rationale: "Check the sender and invoice number.".into(),
                uncertainty: String::new(),
                evidence: std::iter::once(task.base.id.clone())
                    .chain(later.cloned())
                    .collect(),
            };
            review_with_fixture(&storage, SPACE, |_| {
                let first = decision(None);
                async move { Ok((first, "recall:maintenance:test".into())) }
            })
            .await
            .unwrap();
            let other = claim(
                &storage,
                id(5),
                "said",
                "Alex will send a receipt for invoice 43.",
                Some(SECOND),
            )
            .await;
            let mut sent = claim(
                &storage,
                id(2),
                "sent_to",
                "Alex, attached is proof for invoice 42.",
                Some(THIRD),
            )
            .await;
            sent.object_entity = Some(Link::new(id(1).clone()));
            sent.base.subjects.push(Link::new(id(2).clone()));
            let sent = claims
                .update(SPACE, &sent.base.id.clone(), sent)
                .await
                .unwrap();
            claim(
                &storage,
                id(3),
                "said",
                "Unrelated organization.",
                Some(THIRD),
            )
            .await;
            claim(&storage, id(4), "said", "Restricted person.", Some(THIRD)).await;
            let schedule = schedule::candidates(
                &storage,
                SPACE,
                &MaintenanceControl::default().review_cursor,
                1,
            )
            .await
            .unwrap();
            assert_eq!(schedule.ids[0], task.base.id);
            let nominated = &schedule.names[&task.base.id];
            assert_eq!(nominated.len(), 2);
            let ctx = context(&storage, &task, nominated).await.unwrap().unwrap();
            let now = Utc::now();
            let mut wrong_class = decision(Some(&sent.base.id));
            wrong_class.statement_class = StatementClass::StandingFact;
            assert!(validate(&task, &ctx, &wrong_class, now).is_err());
            let disagreement = Answers::Independent([
                decision(Some(&sent.base.id)),
                decision(Some(&other.base.id)),
            ]);
            assert_eq!(
                adjudicated_state(&task, &ctx, &disagreement, now).unwrap(),
                None
            );
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let versions = review_with_fixture(&storage, SPACE, |input| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(input["target"], json!(task.base.id));
                let facts = input["claims"].as_array().unwrap();
                assert_eq!(facts.len(), 3);
                assert_eq!(facts[1]["id"], json!(sent.base.id));
                assert_eq!(facts[2]["id"], json!(other.base.id));
                let hint = &facts[1]["same_name_candidate"];
                assert_eq!(hint["target_entity"], json!(id(0)));
                assert_eq!(hint["candidate_entity"], json!(id(1)));
                assert_eq!(hint["candidate_role"], "object");
                assert_eq!(hint["normalized_name"], "alex example");
                assert_eq!(hint["separate_records"], true);
                let pass = decision(Some(&sent.base.id));
                async move { Ok((pass, "recall:maintenance:test".into())) }
            })
            .await
            .unwrap();
            assert_eq!(calls.into_inner(), 2);
            assert!(versions.contains_key(&task.base.id));
            let review =
                elephant_storage::assertion_review::verified_claim_review(&storage, &task, &|_| {
                    true
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(review.assessment.state, Some(Currentness::LikelyLapsed));
            // A joined review is read-time state. It cannot become a later
            // edit to the canonical assertion during source withdrawal.
            let stored = claims.get(SPACE, &task.base.id).await.unwrap().unwrap();
            let fingerprint = elephant_storage::canonical_commit::source_support_fingerprint;
            assert_eq!(fingerprint(&stored).unwrap(), fingerprint(&task).unwrap());
            let inverse =
                elephant_storage::source_decision::SourceDecisionRepository::new(storage.clone())
                    .invalidation(SPACE, &task.base.provenance.sources[0])
                    .await
                    .unwrap();
            assert!(inverse.effects.iter().any(|effect| {
                matches!(&effect.before, Some(elephant_storage::canonical_commit::CanonicalRecord::Freshness(row))
                    if row.target == task.base.id.to_string() && row.assertion_review.is_some())
                    && effect.after.is_none()
            }));
            for record in records {
                assert_eq!(
                    entities.get(SPACE, &record.base.id).await.unwrap(),
                    Some(record)
                );
            }
            claims.delete(SPACE, &sent.base.id).await.unwrap();
            assert!(elephant_storage::assertion_review::verified_claim_review(
                &storage,
                &task,
                &|_| true
            )
            .await
            .unwrap()
            .is_none());
        }
    }

    #[tokio::test]
    async fn task_names_bound_both_roles_together_before_loading_context() {
        let storage = StorageClient::new_embedded().await.unwrap();
        let entities = EntityRepository::new(storage.clone());
        let mut ids = vec![];
        for name in ["A", "B", "a", "b"] {
            let entity = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    name.into(),
                ))
                .await
                .unwrap();
            ids.push(entity.base.id);
        }
        let mut rows = vec![];
        for i in 0..70 {
            let observed = Utc::now() + chrono::Duration::minutes(i);
            let anchor = if i == 0 {
                0
            } else if i % 2 == 0 {
                2
            } else {
                3
            };
            rows.push(
                serde_json::from_value::<schedule::Claim>(json!({
                    "id": RecordId::new_v4(TableName::Assertion),
                    "predicate_raw": if i == 0 { "requires_action" } else { "sent" },
                    "observed_at": observed, "updated_at": observed, "subject_entity": ids[anchor],
                    "object_entity": (i == 0).then_some(&ids[1])
                }))
                .unwrap(),
            );
        }
        let nominations = names::nominations(&storage, SPACE, &rows).await.unwrap();
        assert_eq!(nominations.len(), 1);
        let selected = &nominations[&rows[0].id];
        assert_eq!(selected.len(), 32);
        for (candidate, expected) in selected.iter().zip(rows.iter().rev()) {
            assert_eq!(candidate.claim, expected.id);
        }
    }

    async fn decide_and_commit(
        storage: &StorageClient,
        target: &Assertion,
        supporting: &Assertion,
        state: Currentness,
    ) -> String {
        let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
            .await
            .unwrap();
        let versions = review_round(
            &planning,
            storage,
            SPACE,
            &MaintenanceControl::default(),
            1,
            super::super::REVIEW_ROUND_BUDGET,
            |input| async move {
                assert_eq!(input["target"], json!(target.base.id));
                assert!(input["claims"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == json!(supporting.base.id)
                        && c["quote"] == json!(supporting.object_text)));
                Ok((
                    Decision {
                        state,
                        basis: ReviewBasis::LaterContext,
                        statement_class: elephant_types::publication::StatementClass::Task,
                        unconfirmed: false,
                        review_by: None,
                        uncertainty: String::new(),
                        rationale: "The later project note addresses this exact obligation.".into(),
                        evidence: vec![supporting.base.id.clone()],
                    },
                    "recall:maintenance:test-model".into(),
                ))
            },
        )
        .await
        .unwrap();
        let versions = versions.versions;
        let version = versions[&target.base.id].clone();
        let result = super::super::MaintenanceSweepResult {
            currentness_reviews: versions,
            ..Default::default()
        };
        let kind = "run_maintenance_sweep.currentness";
        planning.audit_pending_effects(kind).await.unwrap();
        planning
            .commit(kind, SPACE, &json!({}), &result)
            .await
            .unwrap();
        let next = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
            .await
            .unwrap();
        let unchanged = review_round(
            &next,
            storage,
            SPACE,
            &MaintenanceControl::default(),
            1,
            super::super::REVIEW_ROUND_BUDGET,
            |_| async {
                Err(PipelineError::InvalidState(
                    "unchanged evidence triggered another review".into(),
                ))
            },
        )
        .await
        .unwrap();
        assert!(unchanged.versions.is_empty());
        version
    }

    async fn reviewed_tasks(storage: &StorageClient) -> Vec<(Assertion, String, Currentness)> {
        SpaceConfigRepository::new(storage.clone())
            .create(SpaceConfig {
                base: base(TableName::SpaceConfig),
                embedding_provider: "unconfigured".into(),
                embedding_model: "unconfigured".into(),
                embedding_dims: 1,
                processing: None,
                purpose: None,
                skill: None,
            })
            .await
            .unwrap();
        let mut tasks = Vec::new();
        for index in 0..100 {
            let entity = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("project"),
                    format!("Project {index}"),
                ))
                .await
                .unwrap();
            let target = claim(
                storage,
                &entity.base.id,
                "requires_action",
                &format!("Book the audit for project {index}."),
                Some(FIRST),
            )
            .await;
            let ctx = context(storage, &target, &[]).await.unwrap().unwrap();
            let state = if index % 5 == 0 {
                Currentness::LikelyCurrent
            } else {
                Currentness::NeedsConfirmation
            };
            let answer = Decision {
                state,
                basis: ReviewBasis::DirectEvidence,
                statement_class: StatementClass::Task,
                unconfirmed: false,
                review_by: None,
                uncertainty: String::new(),
                rationale: "The request is present.".into(),
                evidence: vec![target.base.id.clone()],
            };
            // Separate canonical receipts keep this from benchmarking one shared receipt.
            let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
                .await
                .unwrap();
            let (version, _) = stage(
                &planning,
                &target,
                None,
                &ctx,
                Answers::Independent([answer.clone(), answer]),
                Utc::now(),
                "recall:maintenance:test".into(),
            )
            .unwrap();
            let result = super::super::MaintenanceSweepResult {
                currentness_reviews: BTreeMap::from([(target.base.id.clone(), version.clone())]),
                ..Default::default()
            };
            planning.audit_pending_effects(REVIEW_KIND).await.unwrap();
            planning
                .commit(REVIEW_KIND, SPACE, &json!({}), &result)
                .await
                .unwrap();
            tasks.push((target, version, state));
        }
        tasks
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hundred_reviewed_tasks_recheck_policy_and_withdrawn_evidence() {
        use elephant_storage::read_eligibility::{with_read_fence, ReadView};
        let storage = StorageClient::new_memory().await.unwrap();
        elephant_migrations::apply_schema(&storage).await.unwrap();
        let tasks = reviewed_tasks(&storage).await;
        let rows: Vec<_> = tasks.iter().map(|(row, _, _)| row.clone()).collect();
        let revision = rows[0].evidence.revision.id();
        for mode in ["scalar", "parallel", "cold", "warm", "denied", "allowed"] {
            // Detached readers cannot rely on the enclosing request's proof fence.
            let detached = matches!(mode, "scalar" | "parallel")
                .then(|| ReadEligibility::new(storage.clone()));
            let start = std::time::Instant::now();
            with_read_fence(storage.clone(), async {
                let reader = detached.unwrap_or_else(|| ReadEligibility::new(storage.clone()));
                for (chunk, expected) in rows.chunks(32).zip(tasks.chunks(32)) {
                    reader.prefetch_assertion_support(chunk).await;
                    let authorize = |base: &BaseFields| mode != "denied" || &base.id != revision;
                    let reviewed = if mode == "scalar" {
                        let mut results = Vec::new();
                        for mut row in chunk.iter().cloned() {
                            let result = row
                                .project_for_read(&reader, &authorize, ReadView::History)
                                .await;
                            results.push((row, result));
                        }
                        results
                    } else {
                        reader
                            .project_reviews(chunk.to_vec(), &authorize, ReadView::History)
                            .await
                    };
                    assert_eq!(reviewed.len(), expected.len());
                    for ((row, result), (target, version, state)) in
                        reviewed.into_iter().zip(expected)
                    {
                        assert!(result.unwrap());
                        assert_eq!(row.base.id, target.base.id);
                        if mode == "denied" && target.base.id == rows[0].base.id {
                            assert!(row.currentness.is_none());
                        } else {
                            let assessment = row.currentness.unwrap();
                            assert_eq!(&assessment.version, version);
                            assert_eq!(assessment.state, Some(*state));
                        }
                    }
                }
                reader.verify_current().await.unwrap();
            })
            .await
            .unwrap();
            eprintln!(
                "100 reviewed tasks {mode} including fence: {:?}",
                start.elapsed()
            );
        }

        let result = with_read_fence(storage.clone(), async {
            let reader = ReadEligibility::new(storage.clone());
            reader.prefetch_assertion_support(&rows[..2]).await;
            let mut row = rows[0].clone();
            row.project_action_state(&reader, &|_| true).await.unwrap();
            assert!(row.currentness.is_some());
            DocRevisionRepository::new(storage.clone())
                .delete(SPACE, revision)
                .await
                .unwrap();
        })
        .await;
        assert!(matches!(
            result,
            Err(elephant_storage::StorageError::Conflict(_))
        ));
        with_read_fence(storage.clone(), async {
            let reader = ReadEligibility::new(storage.clone());
            reader.prefetch_assertion_support(&rows[..2]).await;
            let mut row = rows[0].clone();
            row.project_action_state(&reader, &|_| true).await.unwrap();
            assert!(row.currentness.is_none());
            let mut other = rows[1].clone();
            other
                .project_action_state(&reader, &|_| true)
                .await
                .unwrap();
            assert!(other.currentness.is_some());
        })
        .await
        .unwrap();

        // A receipt-only change does not move the canonical epoch. A warm hit
        // skips that payload, so the review fence itself must refuse this read.
        let result = with_read_fence(storage.clone(), async {
            let reader = ReadEligibility::new(storage.clone());
            let mut other = rows[1].clone();
            other
                .project_action_state(&reader, &|_| true)
                .await
                .unwrap();
            assert!(other.currentness.is_some());
            storage
                .query_checked("DELETE source_commit_receipt WHERE space_id = 'currentness-test'")
                .await
                .unwrap();
        })
        .await;
        assert!(
            matches!(&result, Err(elephant_storage::StorageError::Conflict(reason))
                if reason == "Review inputs changed during read; retry"),
            "unexpected warm receipt fence result {result:?}"
        );
        with_read_fence(storage.clone(), async {
            let reader = ReadEligibility::new(storage.clone());
            let mut other = rows[1].clone();
            other
                .project_action_state(&reader, &|_| true)
                .await
                .unwrap();
            assert!(other.currentness.is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn native_review_revises_with_context_and_withholds_withdrawn_evidence() {
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let s = StorageClient::new_memory().await.unwrap();
                elephant_migrations::apply_schema(&s).await.unwrap();
                s
            };
            SpaceConfigRepository::new(storage.clone())
                .create(SpaceConfig {
                    base: base(TableName::SpaceConfig),
                    embedding_provider: "unconfigured".into(),
                    embedding_model: "unconfigured".into(),
                    embedding_dims: 1,
                    processing: None,
                    purpose: None,
                    skill: None,
                })
                .await
                .unwrap();
            let entity = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("project"),
                    "Project".into(),
                ))
                .await
                .unwrap();
            let target = claim(
                &storage,
                &entity.base.id,
                "requires_action",
                "Book the audit after the plan is approved.",
                Some(FIRST),
            )
            .await;
            assert!(candidate(&target));
            let lonely = context(&storage, &target, &[]).await.unwrap().unwrap();
            let old_alone = Decision {
                state: Currentness::LikelyLapsed,
                basis: ReviewBasis::LaterContext,
                statement_class: elephant_types::publication::StatementClass::Task,
                unconfirmed: false,
                review_by: None,
                uncertainty: String::new(),
                rationale: "Time elapsed".into(),
                evidence: vec![target.base.id.clone()],
            };
            assert!(validate(&target, &lonely, &old_alone, Utc::now()).is_err());
            let suspended = claim(
                &storage,
                &entity.base.id,
                "decision",
                "The project was shelved, including the audit.",
                Some(SECOND),
            )
            .await;
            let first =
                decide_and_commit(&storage, &target, &suspended, Currentness::LikelyLapsed).await;
            let mut projected = target.clone();
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert!(projected.likely_lapsed());
            assert_eq!(projected.currentness.as_ref().unwrap().version, first);
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|base| {
                    base.id != suspended.base.id
                })
                .await
                .unwrap();
            assert!(projected.currentness.is_none());
            let renewal = claim(
                &storage,
                &entity.base.id,
                "decision",
                "The audit has been reinstated and still needs booking.",
                Some(THIRD),
            )
            .await;
            let next =
                decide_and_commit(&storage, &target, &renewal, Currentness::LikelyCurrent).await;
            assert_ne!(first, next);
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert_eq!(
                projected.currentness.as_ref().unwrap().state,
                Some(Currentness::LikelyCurrent)
            );
            assert_eq!(projected.resolution_status, ResolutionStatus::Resolved);
            assert_eq!(projected.evidence, target.evidence);
            DocRevisionRepository::new(storage.clone())
                .delete(SPACE, renewal.evidence.revision.id())
                .await
                .unwrap();
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert!(projected.currentness.is_none());
        }
    }
    #[tokio::test]
    #[expect(clippy::panic, reason = "An unexpected review outcome fails the test")]
    async fn cross_record_cancellation_and_disagreement_use_both_passes() {
        use elephant_types::publication::StatementClass;
        use elephant_types::records::assertion::TemporalScope;
        use std::sync::atomic::{AtomicUsize, Ordering};
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let s = StorageClient::new_memory().await.unwrap();
                elephant_migrations::apply_schema(&s).await.unwrap();
                s
            };
            SpaceConfigRepository::new(storage.clone())
                .create(SpaceConfig {
                    base: base(TableName::SpaceConfig),
                    embedding_provider: "unconfigured".into(),
                    embedding_model: "unconfigured".into(),
                    embedding_dims: 1,
                    processing: None,
                    purpose: None,
                    skill: None,
                })
                .await
                .unwrap();
            let entities = EntityRepository::new(storage.clone());
            let club = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("club"),
                    "Swim club".into(),
                ))
                .await
                .unwrap();
            let pool = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("facility"),
                    "Norrvik pool".into(),
                ))
                .await
                .unwrap();
            let gala = "Autumn gala at the Norrvik pool on 12 December.";
            let mut target = claim(&storage, &club.base.id, "has_event", gala, Some(FIRST)).await;
            target.temporal_scope = Some(Box::new(TemporalScope {
                unconfirmed: None,
                kind: TemporalKind::Occurrence,
                basis: gala.into(),
                expected_end: None,
            }));
            let target = AssertionRepository::new(storage.clone())
                .update(SPACE, &target.base.id.clone(), target)
                .await
                .unwrap();
            let notice = claim(
                &storage,
                &pool.base.id,
                "announced",
                "The swim club's autumn gala on 12 December is cancelled. The pool is closed for repairs.",
                Some(SECOND),
            ).await;
            let original = reviewable_evidence(&storage, &target)
                .await
                .unwrap()
                .unwrap();
            let suggestions =
                newer_review_inputs(&storage, &target, &original.source_context, &|_| true)
                    .await
                    .unwrap();
            assert_eq!(
                suggestions.inputs.get(&notice.base.id),
                Some(
                    &reviewable_evidence(&storage, &notice)
                        .await
                        .unwrap()
                        .unwrap()
                        .digest
                )
            );
            let nomination = &suggestions.claims[0];
            assert_eq!(nomination["document_time"], SECOND);
            assert_eq!(nomination["document_time_basis"], "authored");
            assert_eq!(
                nomination["relative_reference"],
                json!({"time":RECEIVED,"basis":"received"})
            );
            assert_eq!(nomination["source_observed_at"], SOURCE_OBSERVATION);
            assert_eq!(nomination["source_kind"], "email");
            assert_eq!(nomination["observed_at"], json!(notice.observed_at));
            assert_eq!(nomination.get("document_date"), Some(&Value::Null));
            let redacted =
                newer_review_inputs(&storage, &target, &original.source_context, &|base| {
                    base.id.table() != TableName::Source
                })
                .await
                .unwrap();
            assert!(
                redacted.inputs.is_empty()
                    && redacted.claims.is_empty()
                    && redacted.unordered_claims.is_empty()
            );
            let calls = AtomicUsize::new(0);
            let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
                .await
                .unwrap();
            let outcome = assess_target(
                &planning,
                &storage,
                &target,
                &[],
                &MaintenanceControl::default(),
                &|input| {
                    let pass = calls.fetch_add(1, Ordering::SeqCst);
                    for (claim, authored) in [(&target, FIRST), (&notice, SECOND)] {
                        let fact = input["claims"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|r| r["id"] == json!(claim.base.id))
                            .unwrap();
                        assert_eq!(fact["quote"], json!(claim.object_text));
                        assert_eq!(fact["document_time"], authored);
                        assert_eq!(fact["document_time_basis"], "authored");
                        assert_eq!(
                            fact["relative_reference"],
                            json!({"time":RECEIVED,"basis":"received"})
                        );
                        assert_eq!(fact["source_observed_at"], SOURCE_OBSERVATION);
                        assert_eq!(fact["source_kind"], "email");
                        assert_eq!(fact["observed_at"], json!(claim.observed_at));
                        assert_eq!(fact.get("source_event_time"), Some(&Value::Null));
                    }
                    let result = Decision {
                        state: if pass == 0 {
                            Currentness::LikelyLapsed
                        } else {
                            Currentness::NeedsConfirmation
                        },
                        basis: if pass == 0 {
                            ReviewBasis::Cancellation
                        } else {
                            ReviewBasis::InsufficientEvidence
                        },
                        statement_class: StatementClass::DatedOccurrence,
                        unconfirmed: false,
                        review_by: None,
                        rationale: "The pool notice names the gala.".into(),
                        uncertainty: "The club has not issued a second notice.".into(),
                        evidence: vec![notice.base.id.clone()],
                    };
                    async move { Ok((result, "recall:maintenance:case-reviewer".into())) }
                },
            )
            .await
            .unwrap()
            .unwrap();
            let Outcome::Reviewed(version, _) = outcome else {
                panic!("expected two valid passes")
            };
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            let result = super::super::MaintenanceSweepResult {
                currentness_reviews: BTreeMap::from([(target.base.id.clone(), version)]),
                ..Default::default()
            };
            let kind = "run_maintenance_sweep.currentness";
            planning.audit_pending_effects(kind).await.unwrap();
            planning
                .commit(kind, SPACE, &json!({}), &result)
                .await
                .unwrap();
            let review = elephant_storage::assertion_review::verified_claim_review(
                &storage,
                &target,
                &|_| true,
            )
            .await
            .unwrap()
            .unwrap();
            assert!(review.assessment.state.is_none());
            assert_eq!(
                review.assessment.statement_class,
                Some(StatementClass::DatedOccurrence)
            );
            assert_ne!(
                review.passes.as_ref().unwrap()[0].state,
                review.passes.as_ref().unwrap()[1].state
            );
            let mut view = target.clone();
            let reader = ReadEligibility::new(storage.clone());
            assert!(view
                .project_for_view(&reader, &|_| true, false)
                .await
                .unwrap());
            assert!(view.currentness.as_ref().unwrap().state.is_none());
            reader.verify_current().await.unwrap();
            view.project_action_state(&ReadEligibility::new(storage.clone()), &|base| {
                base.id != notice.base.id
            })
            .await
            .unwrap();
            assert!(view.currentness.is_none());
            assert!(!view.likely_lapsed());
        }
    }

    #[tokio::test]
    async fn legacy_schedule_needs_two_reviews_of_the_same_explicit_change() {
        let storage = StorageClient::new_embedded().await.unwrap();
        let entities = EntityRepository::new(storage.clone());
        let mut issuers = vec![];
        for name in ["Teatern", "Arrangören"] {
            let issuer = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("group"),
                    name.into(),
                ))
                .await
                .unwrap();
            issuers.push(issuer.base.id);
        }
        let repo = AssertionRepository::new(storage.clone());
        let slot = "2024-12-01T17:00:00Z";
        let mut rows = vec![];
        for (issuer, predicate, quote, authored, event) in [
            (
                0,
                "scheduled_for",
                "Blå scen spelar 1 december kl 17 UTC.",
                Some(FIRST),
                slot,
            ),
            (
                1,
                "changed_to",
                "Blå scen den 1 december kl 17 UTC flyttas till 8 december.",
                Some(SECOND),
                slot,
            ),
            (
                1,
                "changed_to",
                "Blå scen den 8 december kl 17 UTC ställs in.",
                Some(SECOND),
                "2024-12-08T17:00:00Z",
            ),
            (
                1,
                "lists",
                "Programmet för scenen 1 december kl 17 UTC innehåller Grön scen.",
                Some(THIRD),
                slot,
            ),
            (
                1,
                "changed_to",
                "Blå scen den 1 december kl 17 UTC ställs in.",
                None,
                slot,
            ),
            (
                1,
                "changed_to",
                "En föreställning på scenen den 1 december kl 17 UTC flyttas.",
                Some(THIRD),
                slot,
            ),
        ] {
            let mut row = claim(&storage, &issuers[issuer], predicate, quote, authored).await;
            row.source_event_time = Some(event.parse().unwrap());
            rows.push(repo.update(SPACE, &row.base.id.clone(), row).await.unwrap());
        }
        let target = &rows[0];
        let notice = &rows[1];
        let ctx = context(&storage, target, &[]).await.unwrap().unwrap();
        let now = Utc::now();
        let suggestions =
            newer_review_inputs(&storage, target, &ctx.sources[&target.base.id], &|_| true)
                .await
                .unwrap();
        assert!(suggestions
            .claims
            .iter()
            .any(|row| row["id"] == json!(notice.base.id)));
        assert_eq!(
            suggestions.unordered_claims[0]["id"],
            json!(rows[4].base.id)
        );
        let answer = Decision {
            state: Currentness::LikelyLapsed,
            basis: ReviewBasis::Correction,
            statement_class: StatementClass::DatedOccurrence,
            unconfirmed: false,
            review_by: None,
            rationale: "The organizer explicitly moves the December 1 performance.".into(),
            uncertainty: String::new(),
            evidence: vec![target.base.id.clone(), notice.base.id.clone()],
        };
        assert!(validate(target, &ctx, &answer, now).is_ok());
        let mut misclassified = answer.clone();
        misclassified.basis = ReviewBasis::Cancellation;
        misclassified.statement_class = StatementClass::Task;
        assert!(validate(target, &ctx, &misclassified, now).is_err());
        let mut contradictory = target.clone();
        contradictory.temporal_scope = Some(Box::new(
            elephant_types::records::assertion::TemporalScope {
                unconfirmed: Some(false),
                kind: TemporalKind::Task,
                basis: target.object_text.clone().unwrap(),
                expected_end: Some("2024-12-01".into()),
            },
        ));
        misclassified.basis = ReviewBasis::DeclaredEnd;
        assert!(validate(&contradictory, &ctx, &misclassified, now).is_err());
        assert!(eligible_declared_ends(target, &ctx, now).is_empty());
        let mut request = contradictory.clone();
        request.predicate_raw = "requires_action".into();
        request.predicate_id = None;
        let end = "2024-12-01T23:59:59Z".parse::<DateTime<Utc>>().unwrap();
        assert!(eligible_declared_ends(&request, &ctx, end).is_empty());
        let later = end + chrono::Duration::seconds(1);
        assert_eq!(
            json!(eligible_declared_ends(&request, &ctx, later)),
            json!([{"statement_class":"task","end":"2024-12-01"}])
        );
        assert!(validate(&request, &ctx, &misclassified, later).is_ok());
        let mut expired = answer.clone();
        expired.basis = ReviewBasis::DeclaredEnd;
        assert_eq!(
            validate(target, &ctx, &expired, now),
            Err("no_elapsed_declared_end")
        );
        let mut invalid = answer.clone();
        invalid.evidence.push(target.base.id.clone());
        assert_eq!(
            validate(target, &ctx, &invalid, now),
            Err("duplicate_citation")
        );
        invalid.evidence.clear();
        assert_eq!(
            validate(target, &ctx, &invalid, now),
            Err("missing_citations")
        );
        invalid.review_by = Some(now);
        assert_eq!(
            validate(target, &ctx, &invalid, now),
            Err("review_by_not_future")
        );
        let adjudicate = |first, second| {
            adjudicated_state(target, &ctx, &Answers::Independent([first, second]), now).unwrap()
        };
        assert_eq!(
            adjudicate(answer.clone(), answer.clone()),
            Some(Currentness::LikelyLapsed)
        );
        assert!(adjudicated_state(target, &ctx, &Answers::Submitted(answer.clone()), now).is_err());
        for other in &rows[2..5] {
            assert!(ctx.hashes.contains_key(&other.base.id));
            let mut unsupported = answer.clone();
            unsupported.evidence[1] = other.base.id.clone();
            unsupported.basis = ReviewBasis::Cancellation;
            assert_eq!(adjudicate(unsupported.clone(), unsupported.clone()), None);
            assert_eq!(adjudicate(answer.clone(), unsupported), None);
        }
        let mut alternative = answer.clone();
        alternative.evidence[1] = rows[5].base.id.clone();
        assert_eq!(adjudicate(answer.clone(), alternative.clone()), None);
        alternative.state = Currentness::NeedsConfirmation;
        alternative.basis = ReviewBasis::InsufficientEvidence;
        alternative.rationale = "A shared time and venue leave the identity ambiguous.".into();
        assert!(validate(target, &ctx, &alternative, now).is_ok());
        assert_eq!(adjudicate(answer.clone(), alternative.clone()), None);
        assert_eq!(
            adjudicate(alternative.clone(), alternative),
            Some(Currentness::NeedsConfirmation)
        );
        let mut alternative = answer.clone();
        alternative.basis = ReviewBasis::Cancellation;
        assert_eq!(adjudicate(answer.clone(), alternative.clone()), None);
        alternative.basis = ReviewBasis::LaterContext;
        assert_eq!(adjudicate(alternative.clone(), alternative), None);
        let mut missing_target = answer.clone();
        missing_target.evidence.remove(0);
        assert_eq!(adjudicate(answer, missing_target), None);
    }

    #[tokio::test]
    async fn late_import_and_event_time_cannot_establish_later_authorship() {
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let storage = StorageClient::new_memory().await.unwrap();
                elephant_migrations::apply_schema(&storage).await.unwrap();
                storage
            };
            let subject = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("club"),
                    "Swim club".into(),
                ))
                .await
                .unwrap();
            let target = claim(
                &storage,
                &subject.base.id,
                "requires_action",
                "Please book the pool.",
                Some(SECOND),
            )
            .await;
            let source = reviewable_evidence(&storage, &target)
                .await
                .unwrap()
                .unwrap()
                .source_context;
            let as_of = Utc::now();
            let mut rows = vec![];
            for (text, date) in [
                ("Cancel the booking as of December.", Some(FIRST)),
                ("The booking was cancelled.", None),
                ("The booking is cancelled today.", Some("2024-09-02")),
                ("The club sent a cancellation.", Some("2024-09-03")),
                (
                    "The club has called off the pool booking.",
                    Some("2024-09-05"),
                ),
            ] {
                let mut row =
                    claim(&storage, &subject.base.id, "requires_action", text, date).await;
                assert!(row.observed_at > target.observed_at);
                row.source_event_time = Some("2024-12-01T10:00:00Z".parse().unwrap());
                let id = row.base.id.clone();
                rows.push(
                    AssertionRepository::new(storage.clone())
                        .update(SPACE, &id, row)
                        .await
                        .unwrap(),
                );
            }
            let ctx = context(&storage, &target, &[]).await.unwrap().unwrap();
            let suggestions = newer_review_inputs(&storage, &target, &source, &|_| true)
                .await
                .unwrap();
            assert_eq!(suggestions.claims.len(), 1);
            assert_eq!(suggestions.claims[0]["id"], json!(rows[4].base.id));
            assert_eq!(suggestions.claims[0]["document_date"], "2024-09-05");
            assert!(suggestions.claims[0]["document_time"].is_null());
            assert_eq!(suggestions.unordered_claims.len(), 3);
            assert!(!suggestions.inputs.contains_key(&rows[0].base.id));
            let unknown = suggestions
                .unordered_claims
                .iter()
                .find(|r| r["id"] == json!(rows[1].base.id))
                .unwrap();
            assert_eq!(unknown.get("document_time"), Some(&Value::Null));
            assert_eq!(unknown.get("document_date"), Some(&Value::Null));
            assert_eq!(unknown.get("document_time_basis"), Some(&Value::Null));
            assert_eq!(
                unknown["relative_reference"],
                json!({"time":RECEIVED,"basis":"received"})
            );
            assert_eq!(unknown["source_observed_at"], SOURCE_OBSERVATION);
            assert_eq!(
                unknown["source_event_time"],
                json!(rows[1].source_event_time)
            );
            for (index, row) in rows.iter().enumerate() {
                let mut answer = Decision {
                    state: Currentness::LikelyLapsed,
                    basis: ReviewBasis::Cancellation,
                    statement_class: elephant_types::publication::StatementClass::Task,
                    unconfirmed: false,
                    review_by: None,
                    rationale: "The club's notice cancels the booking.".into(),
                    uncertainty: String::new(),
                    evidence: vec![row.base.id.clone()],
                };
                for basis in [
                    ReviewBasis::Correction,
                    ReviewBasis::Cancellation,
                    ReviewBasis::LaterContext,
                ] {
                    answer.basis = basis;
                    assert_eq!(
                        validate(&target, &ctx, &answer, as_of).is_ok(),
                        index == 4,
                        "{basis:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn classes_and_evidence_rules_for_standing_facts_bounded_states_and_tasks() {
        use elephant_types::publication::StatementClass;
        use elephant_types::records::assertion::TemporalScope;
        for storage in [
            StorageClient::new_embedded().await.unwrap(),
            StorageClient::new_memory().await.unwrap(),
        ] {
            if storage.embedded_store().is_none() {
                elephant_migrations::apply_schema(&storage).await.unwrap();
            }
            let entity = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Coach".into(),
                ))
                .await
                .unwrap();
            let repo = AssertionRepository::new(storage.clone());
            let as_of = (Utc::now() + chrono::Duration::minutes(1))
                .max("2026-12-07T00:00:00Z".parse().unwrap());
            for (predicate, text, kind, state, basis, end) in [
                (
                    "has_account",
                    "Salary account at Nordbank.",
                    TemporalKind::StandingFact,
                    Currentness::LikelyCurrent,
                    ReviewBasis::DirectEvidence,
                    None,
                ),
                (
                    "located_in",
                    "The flat is at Lake Road.",
                    TemporalKind::StandingFact,
                    Currentness::LikelyCurrent,
                    ReviewBasis::DirectEvidence,
                    None,
                ),
                (
                    "requires_action",
                    "Return the swimming form by 3 February.",
                    TemporalKind::Task,
                    Currentness::NeedsConfirmation,
                    ReviewBasis::InsufficientEvidence,
                    Some("3 February"),
                ),
                (
                    "closed_for",
                    "Roadworks between numbers 5 and 19 during week 47.",
                    TemporalKind::TimeLimitedState,
                    Currentness::LikelyLapsed,
                    ReviewBasis::DeclaredEnd,
                    Some("week 47"),
                ),
                (
                    "arrangement",
                    "The autumn school pickup is on Mondays.",
                    TemporalKind::StandingFact,
                    Currentness::LikelyCurrent,
                    ReviewBasis::DirectEvidence,
                    None,
                ),
            ] {
                let mut claim = claim(&storage, &entity.base.id, predicate, text, None).await;
                claim.temporal_scope = Some(Box::new(TemporalScope {
                    kind,
                    basis: text.into(),
                    expected_end: end.map(str::to_string),
                    unconfirmed: Some(false),
                }));
                claim.source_event_time = Some("2026-11-16T00:00:00Z".parse().unwrap());
                let claim = repo
                    .update(SPACE, &claim.base.id.clone(), claim)
                    .await
                    .unwrap();
                let ctx = context(&storage, &claim, &[]).await.unwrap().unwrap();
                let answer = Decision {
                    state,
                    basis,
                    statement_class: StatementClass::from(kind),
                    unconfirmed: false,
                    review_by: None,
                    rationale: "Grounded in the supplied passage.".into(),
                    uncertainty: String::new(),
                    evidence: vec![claim.base.id.clone()],
                };
                assert!(validate(&claim, &ctx, &answer, as_of).is_ok(), "{text}");
                if kind == TemporalKind::Task {
                    let mut lapse = answer.clone();
                    lapse.state = Currentness::LikelyLapsed;
                    lapse.basis = ReviewBasis::Cancellation;
                    assert!(validate(&claim, &ctx, &lapse, as_of).is_err());
                }
            }
            let mut first = claim(
                &storage,
                &entity.base.id,
                "has_phone",
                "The coach's number is 070-555 01 43.",
                Some(FIRST),
            )
            .await;
            first.temporal_scope = Some(Box::new(TemporalScope {
                kind: TemporalKind::StandingFact,
                basis: first.object_text.clone().unwrap(),
                expected_end: None,
                unconfirmed: None,
            }));
            let first = repo
                .update(SPACE, &first.base.id.clone(), first)
                .await
                .unwrap();
            let correction = claim(
                &storage,
                &entity.base.id,
                "has_phone",
                "The coach's number is 070-555 01 87; the September newsletter was wrong.",
                Some(SECOND),
            )
            .await;
            let ctx = context(&storage, &first, &[]).await.unwrap().unwrap();
            let corrected = Decision {
                state: Currentness::LikelyLapsed,
                basis: ReviewBasis::Correction,
                statement_class: StatementClass::StandingFact,
                unconfirmed: false,
                review_by: None,
                rationale: "Subsequent correction identifies the earlier number.".into(),
                uncertainty: String::new(),
                evidence: vec![correction.base.id.clone()],
            };
            assert!(validate(&first, &ctx, &corrected, as_of).is_ok());
            let mut unsupported = corrected;
            unsupported.evidence = vec![first.base.id.clone()];
            assert!(validate(&first, &ctx, &unsupported, as_of).is_err());
            assert!(
                repo.get(SPACE, &first.base.id).await.unwrap().is_some()
                    && repo
                        .get(SPACE, &correction.base.id)
                        .await
                        .unwrap()
                        .is_some()
            );
        }
    }

    #[tokio::test]
    async fn withdrawing_a_persons_word_reassesses_unchanged_evidence() {
        use elephant_storage::action_disposition::{ActionDispositionRepository, CloseActionInput};
        for storage in [
            StorageClient::new_embedded().await.unwrap(),
            StorageClient::new_memory().await.unwrap(),
        ] {
            if storage.embedded_store().is_none() {
                elephant_migrations::apply_schema(&storage).await.unwrap();
            }
            SpaceConfigRepository::new(storage.clone())
                .create(SpaceConfig {
                    base: base(TableName::SpaceConfig),
                    embedding_provider: "unconfigured".into(),
                    embedding_model: "unconfigured".into(),
                    embedding_dims: 1,
                    processing: None,
                    purpose: None,
                    skill: None,
                })
                .await
                .unwrap();
            let subject = EntityRepository::new(storage.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Parent".into(),
                ))
                .await
                .unwrap();
            let target = claim(
                &storage,
                &subject.base.id,
                "requires_action",
                "Return the form by 3 February.",
                Some(FIRST),
            )
            .await;
            let closed_note = claim(
                &storage,
                &subject.base.id,
                "said",
                "I returned the swimming form.",
                Some(SECOND),
            )
            .await;
            let uncertain = claim(
                &storage,
                &subject.base.id,
                "said",
                "I no longer know if I returned the form.",
                Some(THIRD),
            )
            .await;
            let first = decide_and_commit(
                &storage,
                &target,
                &uncertain,
                Currentness::NeedsConfirmation,
            )
            .await;
            let owner = ActionDispositionRepository::new(storage.clone());
            let mut action = CloseActionInput {
                action_id: target.base.id.clone(),
                subject_entity: subject.base.id.clone(),
                owner_statement: closed_note.evidence,
                reason: "I returned it.".into(),
                effective_at: Utc::now(),
            };
            let closed = owner
                .close(
                    SPACE,
                    owner.begin(SPACE).await.unwrap(),
                    "parent",
                    action.clone(),
                    &|_| true,
                )
                .await
                .unwrap();
            let planning = PlanningTruthMaintenanceStorage::new(storage.clone(), SPACE, None)
                .await
                .unwrap();
            assert!(assess_target(
                &planning,
                &storage,
                &target,
                &[],
                &MaintenanceControl::default(),
                &|_| async {
                    Err(PipelineError::InvalidState(
                        "reviewed a person's closed action".into(),
                    ))
                }
            )
            .await
            .unwrap()
            .is_none());
            let mut projected = target.clone();
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert!(projected.currentness.is_none());
            action.owner_statement = uncertain.evidence.clone();
            action.reason = "I don't know.".into();
            let prior_source = &closed_note.base.provenance.sources[0];
            assert!(owner
                .change(
                    SPACE,
                    owner.begin(SPACE).await.unwrap(),
                    "parent",
                    action.clone(),
                    true,
                    &closed.request_fingerprint,
                    &|base| &base.id != prior_source,
                )
                .await
                .is_err());
            owner
                .change(
                    SPACE,
                    owner.begin(SPACE).await.unwrap(),
                    "parent",
                    action,
                    true,
                    &closed.request_fingerprint,
                    &|_| true,
                )
                .await
                .unwrap();
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert!(projected.currentness.is_none());
            let next = decide_and_commit(
                &storage,
                &target,
                &uncertain,
                Currentness::NeedsConfirmation,
            )
            .await;
            assert_ne!(first, next);
            projected
                .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
                .await
                .unwrap();
            assert_eq!(projected.currentness.as_ref().unwrap().version, next);
        }
    }

    #[test]
    fn declared_task_cannot_be_completed_by_review_or_clock() {
        use elephant_types::records::assertion::TemporalScope;
        let quote = "Please return the swimming form by 3 February.";
        assert!(TemporalScope {
            unconfirmed: None,
            kind: TemporalKind::Task,
            basis: quote.into(),
            expected_end: Some("3 February".into())
        }
        .grounded_in(quote));
        for forbidden in ["done", "completed"] {
            assert!(serde_json::from_value::<Currentness>(json!(forbidden)).is_err());
        }
        assert!(serde_json::from_value::<Currentness>(json!("likely_lapsed")).is_ok());
    }
}
