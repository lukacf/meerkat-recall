//! Published claim evidence and per-reader settlement for the source review pull.
use super::{ApiFailure, Principal, PublicSourcesState, SourceHead, SourceReview};
use chrono::{DateTime, Utc};
use elephant_storage::{
    assertion_review::{review_evidence, verified_claim_review},
    source_publication_manifest::SourcePublicationManifestRepository,
    AssertionRepository,
};
use elephant_types::{publication::PublicationFence, records::assertion::Currentness, TableName};
use serde_json::{json, Value};

#[allow(
    clippy::significant_drop_tightening,
    reason = "Retain source and claim repositories for the bounded source inventory read."
)]
pub(super) async fn due(
    state: &PublicSourcesState,
    principal: &Principal,
    head: &SourceHead,
    decision: &SourceReview,
    as_of: DateTime<Utc>,
) -> Result<Option<Vec<Value>>, ApiFailure> {
    // Accepted, unrendered and oversized sources remain on the source-level queue.
    // Never call a document settled from a truncated inventory.
    let document_due = decision.review_by <= as_of;
    let source_only = || document_due.then(Vec::new);
    if head.published_revision.as_deref() != Some(&decision.decision_revision) {
        return Ok(source_only());
    }
    let publication = PublicationFence {
        source_id: head.source_id.clone(),
        generation: head.generation.clone(),
        revision_id: decision.decision_revision.clone(),
        operation_id: head.operation_id.clone(),
    };
    let manifests = SourcePublicationManifestRepository::new(state.storage.clone());
    let Some(manifest) = manifests.get(&head.space_id, &publication).await? else {
        return Ok(source_only());
    };
    if manifest.space_id != head.space_id
        || manifest.publication != publication
        || manifest.documents.len() > 32
    {
        return Ok(source_only());
    }
    let allowed = |base: &elephant_types::records::BaseFields| {
        let scope = match base.id.table() {
            TableName::Doc | TableName::DocRevision | TableName::DocNode => "read:doc:raw",
            TableName::Source => "read:source",
            TableName::Entity => "read:entity",
            _ => "read:assertion",
        };
        super::super::current_read::authorized(&state.authz, principal, base, scope)
    };
    let repo = AssertionRepository::new(state.storage.clone());
    let mut due = Vec::new();
    let mut visible = 0;
    let mut remaining = 128;
    for mapping in manifest.documents {
        if mapping.space_id != head.space_id || mapping.publication != publication {
            return Ok(source_only());
        }
        let claims = repo
            .find_by_revision(&head.space_id, &mapping.doc_revision_id, remaining + 1)
            .await?;
        if claims.len() > remaining {
            return Ok(source_only());
        }
        remaining -= claims.len();
        for claim in claims {
            let Some(proof) = review_evidence(&state.storage, &claim, &allowed).await? else {
                continue;
            };
            if proof.document.as_ref().is_none_or(|d| {
                d.source_id != head.source_id || d.decision_revision != decision.decision_revision
            }) {
                continue;
            }
            visible += 1;
            let owner = Box::pin(
                elephant_storage::action_disposition::ActionDispositionRepository::new(
                    state.storage.clone(),
                )
                .latest_word(&head.space_id, &claim.base.id, &allowed),
            )
            .await?;
            if owner
                .as_ref()
                .is_some_and(|word| word.state == "closed_by_owner")
            {
                continue;
            }
            let review = verified_claim_review(&state.storage, &claim, &allowed)
                .await?
                .map(|review| review.assessment);
            let previous = review.as_ref().filter(|r| r.document == proof.document);
            let due_now = claim_due(
                decision.review_by,
                as_of,
                previous,
                owner.as_ref().map(|word| word.recorded_at),
            );
            if !due_now {
                continue;
            }
            due.push(json!({"assertion_id":claim.base.id,"fingerprint":proof.digest,"review_version":review.as_ref().map(|r|&r.version),"document_id":mapping.doc_id,"evidence":claim.evidence,
                "passage":proof.quote,"document_time":proof.source_context.document_time,"document_date":proof.source_context.document_date,
                "document_time_basis":proof.source_context.document_time_basis,"relative_reference":proof.source_context.relative_reference,
                "source_observed_at":proof.source_context.source_observed_at,"source_kind":proof.source_context.source_kind,"subject":claim.subject_text,"predicate":claim.predicate_raw,"object":claim.object_text,
                "object_literal":claim.object_literal,"observed_at":claim.observed_at,"source_event_time":claim.source_event_time,
                "statement_class":claim.temporal_scope.as_ref().map(|s|elephant_types::publication::StatementClass::from(s.kind))
                    .or_else(||review.as_ref().and_then(|r|r.statement_class)),
                "unconfirmed":claim.temporal_scope.as_ref().and_then(|s|s.unconfirmed).or_else(||review.as_ref().and_then(|r|r.unconfirmed)),"state":review.as_ref().and_then(|r|r.state),
                "review_by":review.as_ref().and_then(|r|r.review_by).unwrap_or(decision.review_by)}));
        }
    }
    Ok(((visible == 0 && document_due) || !due.is_empty()).then_some(due))
}

fn claim_due(
    deadline: DateTime<Utc>,
    as_of: DateTime<Utc>,
    previous: Option<&elephant_types::records::assertion::CurrentnessAssessment>,
    withdrawn: Option<DateTime<Utc>>,
) -> bool {
    let document_due = deadline <= as_of;
    let withdrawn_since_assessment =
        withdrawn.is_some_and(|when| previous.is_none_or(|r| r.as_of < when));
    withdrawn_since_assessment
        || previous.map_or(document_due, |r| {
            let settled = matches!(
                r.state,
                Some(Currentness::LikelyCurrent | Currentness::LikelyLapsed)
            );
            if settled {
                r.review_by
                    .map_or(document_due && r.as_of < deadline, |at| at <= as_of)
            } else {
                document_due || r.review_by.is_some_and(|at| at <= as_of)
            }
        })
}
