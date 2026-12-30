//! Source-bound evidence and authorized projections for Recall's maintenance reviewer.
use crate::canonical_commit::{source_support_fingerprint, CanonicalRepository};
use crate::read_eligibility::{review_cache, ReadAuthorization, ReadEligibility};
use crate::{AssertionRepository, FreshnessRepository, Repository, StorageClient, StorageResult};
use elephant_types::publication::StatementClass;
use elephant_types::records::assertion::{
    Assertion, Currentness, CurrentnessAssessment, ReviewDocument, TemporalKind,
};
use elephant_types::records::freshness::{AssertionReview, Freshness, ReviewBasis, ReviewPass};
pub use elephant_types::records::source_context::ReviewSourceContext;
use elephant_types::records::HasSecurity;
use elephant_types::RecordId;
use std::collections::BTreeMap;

/// Bound on the number of claims the model can see in one decision.
pub const MAX_REVIEW_INPUTS: usize = 12;

/// Return the single change notice independently cited alongside the original
/// by both reviewers. The union of their evidence cannot establish agreement.
#[must_use]
pub fn agreed_occurrence_change<'a>(
    target: &RecordId,
    passes: &'a [ReviewPass; 2],
) -> Option<&'a RecordId> {
    let [first, second] = passes;
    if first.basis != second.basis
        || !matches!(
            first.basis,
            ReviewBasis::Cancellation | ReviewBasis::Correction
        )
        || !passes.iter().all(|pass| {
            pass.state == Currentness::LikelyLapsed
                && pass.statement_class == StatementClass::DatedOccurrence
                && !pass.unconfirmed
                && pass.evidence.len() == 2
                && pass.evidence.contains(target)
        })
    {
        return None;
    }
    first
        .evidence
        .iter()
        .find(|id| *id != target && second.evidence.contains(id))
}

fn predicate(claim: &Assertion) -> &str {
    claim
        .predicate_id
        .as_deref()
        .unwrap_or(&claim.predicate_raw)
}

/// Identify a listing, including schedules adopted before temporal scopes.
/// A change notice is evidence about the listing, never the listing itself.
#[must_use]
pub fn occurrence_target(row: &Assertion) -> bool {
    let relation = predicate(row);
    relation.eq_ignore_ascii_case("scheduled_for")
        || (!relation.eq_ignore_ascii_case("changed_to")
            && row
                .temporal_scope
                .as_ref()
                .is_some_and(|scope| scope.kind == TemporalKind::Occurrence))
}

/// Check the typed occurrence and direction of a change before accepting an
/// independently reviewed match.
#[must_use]
pub fn same_occurrence_change(target: &Assertion, notice: &Assertion) -> bool {
    occurrence_target(target)
        && predicate(notice).eq_ignore_ascii_case("changed_to")
        && target.source_event_time.is_some()
        && target.source_event_time == notice.source_event_time
        && target.evidence.revision.id() != notice.evidence.revision.id()
        && [target, notice].iter().all(|claim| {
            claim.temporal_scope.as_ref().is_none_or(|scope| {
                scope.kind == TemporalKind::Occurrence && scope.unconfirmed != Some(true)
            })
        })
}

/// Live ground truth for one claim made available to a reviewer.
pub struct ReviewEvidence {
    /// Fingerprint of everything observed under the original source authority.
    pub digest: String,
    /// Exact cited text, treated as untrusted evidence.
    pub quote: String,
    /// Typed contextual data only. Private decision prose stays in source storage.
    pub document: Option<ReviewDocument>,
    /// Exact source acceptance for a decision-bearing passage.
    pub publication: Option<elephant_types::publication::PublicationFence>,
    /// The chronology and content kind of this exact quotation.
    pub source_context: ReviewSourceContext,
}

/// Verify the claim, its source and its exact quotation. Bind changes in source
/// generation, claim content and visible evidence to any decision made from it.
pub fn review_evidence<'a>(
    storage: &'a StorageClient,
    row: &'a Assertion,
    authorize: &'a ReadAuthorization<'a>,
) -> impl std::future::Future<Output = StorageResult<Option<ReviewEvidence>>> + Send + 'a {
    Box::pin(grounded_review_evidence(storage, row, authorize, None))
}

/// The optional identity context is taken from the same authorized, fenced
/// revision as the quote. Other reviewers keep their original evidence digest.
pub(crate) async fn grounded_review_evidence(
    storage: &StorageClient,
    row: &Assertion,
    authorize: &ReadAuthorization<'_>,
    document_head: Option<&mut String>,
) -> StorageResult<Option<ReviewEvidence>> {
    grounded_review_evidence_in_batch(storage, row, authorize, document_head, None).await
}

pub(crate) async fn grounded_review_evidence_in_batch(
    storage: &StorageClient,
    row: &Assertion,
    authorize: &ReadAuthorization<'_>,
    document_head: Option<&mut String>,
    batch: Option<std::sync::Arc<crate::read_eligibility::HouseholdRows>>,
) -> StorageResult<Option<ReviewEvidence>> {
    crate::read_eligibility::optional_proof(
        Box::pin(prove_evidence(
            storage,
            row,
            authorize,
            document_head,
            batch,
        ))
        .await,
    )
}

async fn prove_evidence(
    storage: &StorageClient,
    row: &Assertion,
    authorize: &ReadAuthorization<'_>,
    document_head: Option<&mut String>,
    batch: Option<std::sync::Arc<crate::read_eligibility::HouseholdRows>>,
) -> StorageResult<Option<ReviewEvidence>> {
    let reader = ReadEligibility::review_input(storage.clone()).with_household_rows(batch);
    let space = &row.base.space_id;
    let mut envelope = row.base.clone();
    envelope.subjects = row.subjects();
    let allowed = |base: &elephant_types::records::BaseFields| {
        if base == &row.base {
            authorize(&envelope)
        } else {
            authorize(base)
        }
    };
    let Some(evidence) = Box::pin(reader.project_review_evidence(row, &allowed)).await? else {
        return Ok(None);
    };
    if row
        .temporal_scope
        .as_ref()
        .is_some_and(|scope| !scope.grounded_in(&evidence.quote))
    {
        return Ok(None);
    }
    let mut fences = match reader.action_source_fences(space).await {
        Ok((fences, _)) => fences,
        Err(crate::StorageError::Conflict(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    fences.sort_by(|left, right| left.source_id().cmp(right.source_id()));
    let Some((source_context, published_decision_fence, document)) = Box::pin(published_decision(
        storage, space, &evidence, &fences, authorize,
    ))
    .await?
    else {
        return Ok(None);
    };
    reader.verify_current().await?;
    drop(reader);
    // A pending successor rotates the head generation while the earlier rendered
    // publication remains current. Bind the exact original completion for this
    // document. Preserve the previous representation for unrelated and legacy sources.
    let sources = fences
        .iter()
        .map(|fence| match &published_decision_fence {
            Some(published) if &published.source_id == fence.source_id() => {
                serde_json::json!({"published_document":published})
            }
            _ => serde_json::json!(fence),
        })
        .collect::<Vec<_>>();
    let mut binding = serde_json::json!({
        "assertion": source_support_fingerprint(row)?, "quotation": evidence.quote,
        "document": evidence.doc.base, "revision": evidence.revision.base,
        "node": evidence.node.as_ref().map(|node| &node.base), "sources": sources,
        "review_source_context": source_context
    });
    if let Some(decision) = &document {
        binding["published_decision"] = serde_json::json!(decision);
    }
    let digest = source_support_fingerprint(&binding)?;
    if let Some(head) = document_head {
        let text = &evidence.revision.text;
        text[..text.floor_char_boundary(600)].clone_into(head);
    }
    Ok(Some(ReviewEvidence {
        digest,
        quote: evidence.quote,
        publication: published_decision_fence,
        document,
        source_context,
    }))
}

type PublishedDecision = (
    ReviewSourceContext,
    Option<elephant_types::publication::PublicationFence>,
    Option<ReviewDocument>,
);

/// Resolve the source context of evidence verified by this reader.
///
/// The caller supplies the same authorization used to read the quotation.
/// A lost source grant or a changed publication withholds the evidence.
pub async fn review_source_context(
    storage: &StorageClient,
    reader: &ReadEligibility,
    evidence: &crate::read_eligibility::CurrentEvidence,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<ReviewSourceContext>> {
    let space = &evidence.doc.base.space_id;
    if !authorize(&evidence.doc.base)
        || !authorize(&evidence.revision.base)
        || evidence
            .source
            .as_ref()
            .is_some_and(|s| !authorize(&s.base))
        || evidence.node.as_ref().is_some_and(|n| !authorize(&n.base))
    {
        return Ok(None);
    }
    let (fences, _) = match reader.action_source_fences(space).await {
        Err(crate::StorageError::Conflict(_)) => return Ok(None),
        result => result?,
    };
    let context = Box::pin(published_decision(
        storage, space, evidence, &fences, authorize,
    ))
    .await?;
    reader.verify_current().await?;
    Ok(context.map(|(context, _, _)| context))
}

async fn published_decision(
    storage: &StorageClient,
    space: &str,
    evidence: &crate::read_eligibility::CurrentEvidence,
    fences: &[crate::canonical_commit::PublishedSourceFence],
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<PublishedDecision>> {
    let mut context =
        ReviewSourceContext::from_metadata(&evidence.doc.metadata, evidence.source.as_ref());
    let mut published_decision_fence = None;
    let mut document = None;
    if let Some(source) = &evidence.source {
        if let Some(crate::canonical_commit::PublishedSourceFence::Head {
            published_revision,
            ..
        }) = fences.iter().find(|f| f.source_id() == &source.base.id)
        {
            // The evidence reader already verified the doc revision's mapping and
            // original completion against this publication. Never consult desired_revision.
            let Some(mapping) =
                crate::source_publication_manifest::SourcePublicationManifestRepository::new(
                    storage.clone(),
                )
                .source_revision_for_document_revision(space, &evidence.revision.base.id)
                .await?
            else {
                return Ok(None);
            };
            if mapping.space_id != space
                || mapping.doc_id != evidence.doc.base.id
                || mapping.doc_revision_id != evidence.revision.base.id
                || mapping.publication.source_id != source.base.id
                || mapping.publication.revision_id != *published_revision
            {
                return Ok(None);
            }
            let Some(revision) = crate::SourcePublicationRepository::new(storage.clone())
                .revision_at_publication(space, &mapping.publication)
                .await?
            else {
                return Ok(None);
            };
            if revision.space_id != space
                || revision.source_id != source.base.id
                || revision.source.base.id != source.base.id
                || revision.revision_id != *published_revision
                || !authorize(&revision.source.base)
            {
                return Ok(None);
            }
            context = ReviewSourceContext::at_publication(&evidence.doc, &revision.source);
            if let Some(review) = revision.review {
                if review.decision_revision != *published_revision {
                    return Ok(None);
                }
                published_decision_fence = Some(mapping.publication);
                document = Some(ReviewDocument {
                    source_id: source.base.id.clone(),
                    decision_revision: review.decision_revision,
                    committed_by: review.committed_by,
                    statement_class: review.statement_class,
                    review_by: review.review_by,
                    source_declared_end: review.source_declared_end,
                    unconfirmed: review.unconfirmed,
                });
            }
        }
    }
    Ok(Some((context, published_decision_fence, document)))
}

/// Bind all content, including uncited material the agent saw, to the canonical receipt.
pub fn review_version(target: &RecordId, review: &AssertionReview) -> StorageResult<String> {
    let a = &review.assessment;
    let mut value = serde_json::json!({
        "format": "recall-assertion-review-v1", "target": target, "receipt": review.receipt_id,
        "inputs": review.inputs, "reviewer": a.reviewer, "as_of": a.as_of, "state": a.state,
        "rationale": a.rationale, "evidence": a.evidence
    });
    if a.statement_class.is_some()
        || a.unconfirmed.is_some()
        || a.review_by.is_some()
        || a.document.is_some()
    {
        value["claim_fields"] =
            serde_json::json!([a.statement_class, a.unconfirmed, a.review_by, a.document]);
    }
    if let Some(passes) = &review.passes {
        value["passes"] = serde_json::json!(passes);
    }
    if let Some(submitted) = &review.submitted {
        value["submitted"] = serde_json::json!(submitted);
    }
    source_support_fingerprint(&value)
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct VisibleReview {
    pub assessment: CurrentnessAssessment,
    pub changed_start: Option<chrono::DateTime<chrono::Utc>>,
    pub cancellation_notice: Option<RecordId>,
}

/// Compare the exact verified rows, including for already committed reviews.
fn changed_start(
    id: &RecordId,
    review: &AssertionReview,
    inputs: &[Assertion],
) -> Option<chrono::DateTime<chrono::Utc>> {
    let notice_id = agreed_occurrence_change(id, review.passes.as_ref()?)?;
    let assessment = &review.assessment;
    if review.submitted.is_some()
        || assessment.state != Some(Currentness::LikelyLapsed)
        || assessment.statement_class != Some(StatementClass::DatedOccurrence)
        || assessment.unconfirmed != Some(false)
        || !assessment.evidence.contains(id)
        || !assessment.evidence.contains(notice_id)
    {
        return None;
    }
    let target = inputs.iter().find(|claim| &claim.base.id == id)?;
    let notice = inputs.iter().find(|claim| &claim.base.id == notice_id)?;
    target
        .source_event_time
        .filter(|_| same_occurrence_change(target, notice))
}

/// Assertion and event reads use the same authorized evidence and owner precedence.
pub(crate) async fn visible_review(
    storage: &StorageClient,
    space: &str,
    id: &RecordId,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<VisibleReview>> {
    visible_review_in_batch(storage, space, id, authorize, None).await
}

pub(crate) async fn visible_review_in_batch(
    storage: &StorageClient,
    space: &str,
    id: &RecordId,
    authorize: &ReadAuthorization<'_>,
    proofs: Option<&review_cache::Read>,
) -> StorageResult<Option<VisibleReview>> {
    let Some((review, review_cache::ValidatedInputs { changed_start })) =
        Box::pin(verified_inputs(storage, space, id, authorize, proofs)).await?
    else {
        return Ok(None);
    };
    // A stale owner word cannot authorize an older review either.
    let word = match Box::pin(
        crate::action_disposition::ActionDispositionRepository::new(storage.clone())
            .latest_word(space, id, authorize),
    )
    .await
    {
        Err(crate::StorageError::Conflict(code)) if code == "receipt_source_not_current" => {
            return Ok(None)
        }
        result => result?,
    };
    if word.is_some_and(|word| {
        word.state == "closed_by_owner" || word.recorded_at > review.assessment.as_of
    }) {
        return Ok(None);
    }
    let cancellation_notice = changed_start.and_then(|_| {
        let passes = review
            .passes
            .as_ref()
            .filter(|p| p[0].basis == ReviewBasis::Cancellation)?;
        agreed_occurrence_change(id, passes).cloned()
    });
    let mut assessment = review.assessment;
    assessment.rationale.clear();
    Ok(Some(VisibleReview {
        assessment,
        changed_start,
        cancellation_notice,
    }))
}

type NoticeTargets = BTreeMap<RecordId, Vec<RecordId>>;

/// An index of nominations only. Never cache an authorization or verdict.
/// Build it lazily for requests that actually encounter a dated change.
#[derive(Default)]
pub(crate) struct CancellationCandidates(tokio::sync::Mutex<BTreeMap<String, NoticeTargets>>);

impl CancellationCandidates {
    async fn load(storage: &StorageClient, space: &str) -> StorageResult<NoticeTargets> {
        let rows = FreshnessRepository::new(storage.clone())
            .list_cancellations(space)
            .await?;
        let mut targets = NoticeTargets::new();
        for row in rows {
            let Some(passes) = row
                .assertion_review
                .as_ref()
                .and_then(|review| review.passes.as_ref())
            else {
                continue;
            };
            let Ok(target) = row.target.parse::<RecordId>() else {
                continue;
            };
            if let Some(notice) = agreed_occurrence_change(&target, passes) {
                targets.entry(notice.clone()).or_default().push(target);
            }
        }
        Ok(targets)
    }

    pub(crate) async fn verified_notice(
        &self,
        storage: &StorageClient,
        space: &str,
        notice: &RecordId,
        start: chrono::DateTime<chrono::Utc>,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let Some(claim) = AssertionRepository::new(storage.clone())
            .get(space, notice)
            .await?
        else {
            return Ok(false);
        };
        if !authorize(&claim.base)
            || claim.source_event_time != Some(start)
            || !predicate(&claim).eq_ignore_ascii_case("changed_to")
        {
            return Ok(false);
        }
        let targets = {
            let mut spaces = self.0.lock().await;
            if !spaces.contains_key(space) {
                spaces.insert(space.to_owned(), Self::load(storage, space).await?);
            }
            spaces[space].get(notice).cloned().unwrap_or_default()
        };
        for target in targets {
            if Box::pin(visible_review(storage, space, &target, authorize))
                .await?
                .is_some_and(|review| {
                    review.changed_start == Some(start)
                        && review.cancellation_notice.as_ref() == Some(notice)
                })
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Return the certified receipt and its private pass details only after proving the whole input.
/// The caller controls the distinct permission to disclose private reasons.
pub async fn verified_claim_review(
    storage: &StorageClient,
    target: &Assertion,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<AssertionReview>> {
    Ok(verified_inputs(
        storage,
        &target.base.space_id,
        &target.base.id,
        authorize,
        None,
    )
    .await?
    .map(|(review, _)| review))
}

async fn verified_inputs(
    storage: &StorageClient,
    space: &str,
    id: &RecordId,
    authorize: &ReadAuthorization<'_>,
    proofs: Option<&review_cache::Read>,
) -> StorageResult<Option<(AssertionReview, review_cache::ValidatedInputs)>> {
    crate::read_eligibility::optional_proof(
        Box::pin(prove_inputs(storage, space, id, authorize, proofs)).await,
    )
}

async fn prove_inputs(
    storage: &StorageClient,
    space: &str,
    id: &RecordId,
    authorize: &ReadAuthorization<'_>,
    proofs: Option<&review_cache::Read>,
) -> StorageResult<Option<(AssertionReview, review_cache::ValidatedInputs)>> {
    let head = Freshness::for_target_id(space, id);
    let public = FreshnessRepository::new(storage.clone())
        .get(space, &head)
        .await?;
    let linked = crate::identity_review::linked::latest(
        storage,
        space,
        id,
        public.as_ref().and_then(|r| r.assertion_review.as_ref()),
    )
    .await?;
    // Always resolve private precedence, public authorization and the owner
    // word afresh. A linked review depends on additional identity policy.
    let proofs = proofs.filter(|_| linked.is_none());
    let mut links = BTreeMap::new();
    let review = if let Some(private) = linked {
        if !Box::pin(private.valid_links(storage, space, authorize)).await? {
            return Ok(None);
        }
        links = private.links;
        private.review
    } else {
        let Some(row) = public else { return Ok(None) };
        if row.target != id.to_string() || !authorize(&row.base) {
            return Ok(None);
        }
        let Some(review) = row.assertion_review else {
            return Ok(None);
        };
        review
    };
    let active = match proofs {
        Some(read) => read.for_space(storage, space).await,
        None => None,
    };
    let key = if let Some(read) = active {
        let fingerprint = source_support_fingerprint(&review)?;
        if let Some(inputs) = read.lookup(storage, id, &fingerprint, authorize) {
            return Ok(Some((review, inputs)));
        }
        Some((read, fingerprint))
    } else {
        None
    };
    if !certified_review(storage, space, id, &review).await? {
        return Ok(None);
    }
    let trace = crate::read_closure_memo::Decisions::default();
    let capture = |base: &elephant_types::records::BaseFields| {
        let allowed = authorize(base);
        if key.is_some() {
            trace.record(base, allowed);
        }
        allowed
    };
    let repo = AssertionRepository::new(storage.clone());
    let mut inputs = Vec::with_capacity(review.inputs.len());
    for (input, expected) in &review.inputs {
        let Some(claim) = repo.get(space, input).await? else {
            return Ok(None);
        };
        let Some(proof) = review_evidence(storage, &claim, &capture).await? else {
            return Ok(None);
        };
        let digest = match links.get(input) {
            Some(support) => support.digest(&proof.digest)?,
            None => proof.digest,
        };
        if digest != *expected {
            return Ok(None);
        }
        inputs.push(claim);
    }
    drop(repo);
    let validated = review_cache::ValidatedInputs {
        changed_start: changed_start(id, &review, &inputs),
    };
    if let Some((read, fingerprint)) = key {
        if let Some(decisions) = trace.finish() {
            read.stage(id, fingerprint, decisions, validated);
        }
    }
    Ok(Some((review, validated)))
}

/// Verify that this exact review was emitted by a canonical maintenance decision.
/// Reads separately validate every live evidence dependency under the caller's policy.
pub async fn certified_review(
    storage: &StorageClient,
    space: &str,
    id: &RecordId,
    review: &AssertionReview,
) -> StorageResult<bool> {
    let head = Freshness::for_target_id(space, id);
    if review.inputs.len() > MAX_REVIEW_INPUTS
        || !review.inputs.contains_key(id)
        || !review
            .assessment
            .evidence
            .iter()
            .all(|e| review.inputs.contains_key(e))
        || review_version(id, review)? != review.assessment.version
    {
        return Ok(false);
    }
    let Some(receipt) = crate::read_eligibility::optional_proof(
        CanonicalRepository::new(storage.clone())
            .receipt_read_only(space, &review.receipt_id)
            .await,
    )?
    else {
        return Ok(false);
    };
    if receipt.historical_import.is_some()
        || (!receipt.effect_ids.contains(&head)
            && crate::identity_review::linked::latest(storage, space, id, None)
                .await?
                .is_none_or(|row| {
                    row.review.assessment.version != review.assessment.version
                        || row.review.receipt_id != review.receipt_id
                }))
        || receipt
            .replay_output
            .as_ref()
            .and_then(|v| v.get("value"))
            .and_then(|v| v.get("currentness_reviews"))
            .and_then(|v| v.get(id.to_string()))
            .and_then(|v| v.as_str())
            != Some(review.assessment.version.as_str())
    {
        return Ok(false);
    }
    Ok(true)
}
