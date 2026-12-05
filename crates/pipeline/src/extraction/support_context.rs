//! What the independent support verifier may read besides a claim's own quote.
//!
//! The default contract is quote-only: a claim is supported when its complete
//! meaning follows from its one exact quote. A correct claim then fails when
//! the quote states the fact but the document names the subject in a heading
//! or gives the date in a week heading or a date line. The `document` context
//! gives the verifier what the extractor had: the text of the SAME immutable
//! revision, the time and zone the source declares, and the stored records of
//! the entities the claims point to by id. It then judges whether the claim
//! is true of that document, with the quote as the pointer to where. The
//! document must establish what is asserted and when; entity records may
//! only settle who a mention is. Anything the document does not establish
//! stays unsupported, and the exact check that every quote is a slice of the
//! revision is unchanged.
//!
//! Nothing is added to a claim, its evidence span or its receipt format. The
//! verifier identity bound into every receipt carries the composed prompt's
//! hash, the context contract and a digest of the evidence that was shown
//! (revision text, declared time and zone, entity records with their update
//! times), so a receipt names the contract and the evidence that minted it.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::support::SupportCandidate;
use crate::error::PipelineError;

/// Environment variable that selects the verifier's evidence context:
/// `quote` (default; also unset or blank) or `document`.
pub const SUPPORT_EVIDENCE_CONTEXT_ENV: &str = "PIPELINE_SUPPORT_EVIDENCE_CONTEXT";

/// Largest selected text, in bytes, that is given to the verifier as document
/// context. A larger window is verified quote-only, which is the stricter
/// contract.
pub const SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES: usize = 262_144;

/// Label of the document-context contract inside the verifier identity.
const DOCUMENT_CONTEXT_CONTRACT: &str = "document-context-v1";

/// Most entity records shown to the verifier in one call.
pub(crate) const SUPPORT_ENTITY_LIMIT: usize = 24;

/// Most stored facts shown per entity record.
pub(crate) const SUPPORT_ENTITY_FACT_LIMIT: usize = 8;

/// A stored entity that a claim points to by id, as shown to the verifier:
/// the same record the extractor could read before it declared the id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SupportEntity {
    /// Record id, as the claim's `subject_entity` or `object_entity` has it.
    pub id: String,
    /// Stored display name.
    pub display_name: String,
    /// Stored entity type.
    pub entity_type: String,
    /// Other stored names.
    pub aliases: Vec<String>,
    /// A few stored facts about the entity, as short texts.
    pub facts: Vec<String>,
    /// Update time of the record: the version that was shown.
    pub updated_at: String,
}

/// The distinct entity ids the candidates point to, in first-seen order.
pub(crate) fn pointed_entity_ids(candidates: &[SupportCandidate]) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for candidate in candidates {
        for field in ["subject_entity", "object_entity"] {
            if let Some(id) = candidate.claim.get(field).and_then(Value::as_str) {
                let id = id.trim();
                if !id.is_empty() && !ids.iter().any(|seen| seen == id) {
                    ids.push(id.to_string());
                }
            }
        }
    }
    ids.truncate(SUPPORT_ENTITY_LIMIT);
    ids
}

/// What the verifier may read besides each claim's own quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SupportEvidenceContext {
    /// Each claim is judged against its exact quote alone.
    #[default]
    Quote,
    /// The quote establishes the asserted content; the selected text of the
    /// same revision and the source's declared time and zone may resolve
    /// referents and dates.
    Document,
}

/// Read the setting of [`SUPPORT_EVIDENCE_CONTEXT_ENV`].
///
/// # Errors
///
/// `PipelineError::ConfigError` for a value that is neither blank, `quote`
/// nor `document`, or that is present but not valid Unicode. The value is
/// not echoed. An invalid setting never selects the wider context.
pub fn parse_support_evidence_context(
    read: Result<String, std::env::VarError>,
) -> Result<SupportEvidenceContext, PipelineError> {
    let invalid = || {
        PipelineError::ConfigError(format!(
            "support_evidence_context_invalid: {SUPPORT_EVIDENCE_CONTEXT_ENV} must be `quote` or `document`"
        ))
    };
    match read {
        Err(std::env::VarError::NotPresent) => Ok(SupportEvidenceContext::Quote),
        Err(std::env::VarError::NotUnicode(_)) => Err(invalid()),
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "" | "quote" => Ok(SupportEvidenceContext::Quote),
            "document" => Ok(SupportEvidenceContext::Document),
            _ => Err(invalid()),
        },
    }
}

/// The configured evidence context of this process.
///
/// # Errors
///
/// See [`parse_support_evidence_context`].
pub fn configured_support_evidence_context() -> Result<SupportEvidenceContext, PipelineError> {
    parse_support_evidence_context(std::env::var(SUPPORT_EVIDENCE_CONTEXT_ENV))
}

/// The document a batch of candidates was quoted from, as the verifier may
/// read it. Every field is source data or source-declared metadata.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SupportDocument<'a> {
    /// Selected text of the immutable revision; every quote is a slice of it.
    pub text: &'a str,
    /// Time the source declares for the document, if any.
    pub source_time: Option<DateTime<Utc>>,
    /// Zone declared for the source's offset-less clock times, if any.
    pub local_timezone: Option<chrono_tz::Tz>,
    /// Stored records of the entities the claims point to.
    pub entities: &'a [SupportEntity],
    /// The operator's extraction guidance the extractor was given (space
    /// purpose and extraction strategy) and the document title. Trusted
    /// operator context, never source evidence.
    pub guidance: SupportGuidance<'a>,
}

/// Largest guidance text, in bytes, handed to the verifier; a longer one is
/// left out.
pub(crate) const SUPPORT_GUIDANCE_MAX_BYTES: usize = 65_536;

/// What the extractor was told besides the document, as the verifier may
/// read it.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SupportGuidance<'a> {
    /// Purpose of the knowledge space.
    pub purpose: Option<&'a str>,
    /// Extraction strategy (skill) text.
    pub strategy: Option<&'a str>,
    /// Title of the document.
    pub title: Option<&'a str>,
}

impl SupportGuidance<'_> {
    fn value(&self) -> Value {
        let bounded = |text: Option<&str>| {
            text.map(str::trim)
                .filter(|text| !text.is_empty() && text.len() <= SUPPORT_GUIDANCE_MAX_BYTES)
                .map(str::to_string)
        };
        json!({
            "purpose": bounded(self.purpose),
            "strategy": bounded(self.strategy),
            "document_title": bounded(self.title),
        })
    }
}

/// Digest of everything besides the claims that the verifier is shown in
/// `context`: `None` for quote-only. It goes into the verifier identity, so
/// a receipt is bound to the revision text, the declared time and zone and
/// the exact entity records (with their update times) used for the verdict.
pub(crate) fn evidence_digest(
    context: SupportEvidenceContext,
    document: &SupportDocument<'_>,
) -> Option<String> {
    if context == SupportEvidenceContext::Quote {
        return None;
    }
    let mut digest = Sha256::new();
    digest.update(DOCUMENT_CONTEXT_CONTRACT.as_bytes());
    digest.update(document_value(document).to_string().as_bytes());
    Some(hex::encode(digest.finalize()))
}

fn document_value(document: &SupportDocument<'_>) -> Value {
    json!({
        "document": {
            "text": document.text,
            "source_time": document.source_time.map(|time| time.to_rfc3339()),
            "local_timezone": document.local_timezone.map(|zone| zone.name()),
        },
        "entities": document.entities,
        "guidance": document.guidance.value(),
    })
}

/// The context that applies to one verification call: the configured one,
/// narrowed to quote-only when the selected text is empty or too large to
/// hand to the verifier. Narrowing is always toward the stricter contract.
pub(crate) fn effective_context(
    configured: SupportEvidenceContext,
    document: &SupportDocument<'_>,
) -> SupportEvidenceContext {
    match configured {
        SupportEvidenceContext::Document
            if !document.text.is_empty()
                && document.text.len() <= SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES =>
        {
            SupportEvidenceContext::Document
        }
        _ => SupportEvidenceContext::Quote,
    }
}

/// System prompt of the verifier for `context`. Quote-only is the base
/// prompt, byte for byte.
pub(crate) fn support_system_prompt(context: SupportEvidenceContext) -> String {
    let base = include_str!("../../prompts/assertion_support.txt");
    match context {
        SupportEvidenceContext::Quote => base.to_string(),
        SupportEvidenceContext::Document => format!(
            "{base}\n{}",
            include_str!("../../prompts/assertion_support_document.txt")
        ),
    }
}

/// Contract label for the verifier identity; `None` for quote-only, whose
/// identity is unchanged.
pub(crate) const fn context_contract(context: SupportEvidenceContext) -> Option<&'static str> {
    match context {
        SupportEvidenceContext::Quote => None,
        SupportEvidenceContext::Document => Some(DOCUMENT_CONTEXT_CONTRACT),
    }
}

/// The claimed event time restated for comparison with document text: a
/// calendar date for day or coarser precision, otherwise the local clock
/// time in the declared zone. `None` when the claim has no time, or has a
/// clock time and no zone is declared.
fn event_time_reading(claim: &Value, zone: Option<chrono_tz::Tz>) -> Option<String> {
    let time: DateTime<Utc> = serde_json::from_value(claim.get("event_time")?.clone()).ok()?;
    // The precision as the claim serializes it (`TimePrecision`, snake case).
    match claim.get("event_precision").and_then(Value::as_str) {
        Some("day") => Some(format!("calendar date {}", time.format("%Y-%m-%d"))),
        Some("month") => Some(format!("calendar month {}", time.format("%Y-%m"))),
        Some("year") => Some(format!("calendar year {}", time.format("%Y"))),
        _ => zone.map(|zone| {
            format!(
                "local time {} in {}",
                time.with_timezone(&zone).format("%Y-%m-%dT%H:%M:%S%:z"),
                zone.name()
            )
        }),
    }
}

/// The verifier's input for one batch. Quote-only: the bare candidate list,
/// byte for byte as before. Document: one object with the document and the
/// candidates, each claim's time restated for comparison.
///
/// # Errors
///
/// `PipelineError::ConfigError` when the input cannot be serialized.
pub(crate) fn support_batch_input(
    context: SupportEvidenceContext,
    batch: &[SupportCandidate],
    document: &SupportDocument<'_>,
) -> Result<String, PipelineError> {
    let config = |error: serde_json::Error| PipelineError::ConfigError(error.to_string());
    if context == SupportEvidenceContext::Quote {
        return serde_json::to_string(batch).map_err(config);
    }
    let mut candidates = Vec::with_capacity(batch.len());
    for candidate in batch {
        let mut value = serde_json::to_value(candidate).map_err(config)?;
        if let (Some(reading), Some(object)) = (
            event_time_reading(&candidate.claim, document.local_timezone),
            value.as_object_mut(),
        ) {
            object.insert("event_time_reading".into(), json!(reading));
        }
        candidates.push(value);
    }
    let mut input = document_value(document);
    if let Some(object) = input.as_object_mut() {
        object.insert("candidates".into(), Value::Array(candidates));
    }
    serde_json::to_string(&input).map_err(config)
}

/// The identity verdict values, as the verifier returns them.
pub(crate) const IDENTITY_VERDICTS: [&str; 4] = ["accepted", "refused", "unresolved", "none"];

/// The verifier's verdict on one entity pointer of a claim, separate from
/// the factual verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentityVerdict {
    /// The document's mention is the pointed-to entity.
    Accepted,
    /// It is a different one, or the record conflicts with the document.
    Refused,
    /// The verifier could not tell.
    Unresolved,
    /// No pointer at that position, or no record was shown for it.
    None,
}

impl IdentityVerdict {
    /// Read a returned verdict. A missing or unknown value is a verifier
    /// failure: it is neither an acceptance nor a refusal.
    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, PipelineError> {
        match raw {
            Some("accepted") => Ok(Self::Accepted),
            Some("refused") => Ok(Self::Refused),
            Some("unresolved") => Ok(Self::Unresolved),
            Some("none") => Ok(Self::None),
            _ => Err(PipelineError::ValidationError(
                "Support verifier returned no valid identity verdict".into(),
            )),
        }
    }
}

/// The verifier's identity verdict for one entity position of a claim,
/// with the document's own wording for that position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PositionVerdict {
    /// Verdict on the claim's entity pointer at this position.
    pub identity: IdentityVerdict,
    /// How the document itself writes this subject or object at the quote,
    /// as returned by the verifier. Used only after the exact check that it
    /// occurs in the document.
    pub as_written: Option<String>,
}

/// Both positions of one candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClaimIdentityVerdicts {
    /// Candidate index.
    pub index: usize,
    /// Subject position.
    pub subject: PositionVerdict,
    /// Object position.
    pub object: PositionVerdict,
}

/// Counts of identity verdicts over the entity pointers of one call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IdentityTally {
    /// Entity pointers the claims carried.
    pub pointers: usize,
    /// Pointers kept.
    pub accepted: usize,
    /// Pointers removed on an explicit refusal.
    pub refused: usize,
    /// Pointers removed because the verifier could not tell.
    pub unresolved: usize,
    /// Pointers removed because the verifier had no record to judge.
    pub none: usize,
    /// Claims whose name was put back to the document's own wording when
    /// their pointer was removed.
    pub reworded: usize,
    /// Claims that cannot stand without their pointer: the claimed name is
    /// not the document's wording and no wording from the document is
    /// available. Their factual verdict must not mint a receipt.
    pub unsupportable: Vec<usize>,
}

/// Apply the identity verdicts to the claims, before receipts are minted.
///
/// A pointer survives only an accepted verdict. Any other verdict costs the
/// link and never the fact: the pointer is removed and the claim continues
/// as a claim about the document's own occurrence, under the document's own
/// wording. That wording is the claim's name if the document contains it,
/// else the wording the verifier returned, accepted only when it occurs in
/// `document` exactly and is a form of the claimed name (shares a name
/// word with it). When no such wording is in the document the claim cannot
/// be published and its index is returned in `unsupportable`.
pub(crate) fn apply_identity_verdicts(
    assertions: &mut [super::RawAssertion],
    verdicts: &[ClaimIdentityVerdicts],
    document: &str,
) -> IdentityTally {
    /// The name the claim keeps without its pointer, if the document has one.
    fn own_wording(claimed: &str, verdict: &PositionVerdict, document: &str) -> Option<String> {
        let claimed = claimed.trim();
        if !claimed.is_empty() && document.contains(claimed) {
            return Some(claimed.to_string());
        }
        verdict
            .as_written
            .as_deref()
            .map(str::trim)
            .filter(|written| {
                !written.is_empty()
                    && document.contains(written)
                    && shares_a_name_word(claimed, written)
            })
            .map(str::to_string)
    }
    /// Whether the document's wording is a form of the claimed name: they
    /// share a word of at least three letters, compared without case. A
    /// pronoun or a bare description ("you", "the sender") is not a name
    /// under which a fact can be stored.
    fn shares_a_name_word(claimed: &str, written: &str) -> bool {
        let words = |text: &str| {
            text.split(|ch: char| !ch.is_alphanumeric())
                .filter(|word| word.chars().count() >= 3)
                .map(str::to_lowercase)
                .collect::<Vec<_>>()
        };
        let claimed = words(claimed);
        words(written).iter().any(|word| claimed.contains(word))
    }
    let mut tally = IdentityTally::default();
    for verdict in verdicts {
        let Some(assertion) = assertions.get_mut(verdict.index) else {
            continue;
        };
        let mut unsupportable = false;
        for subject in [true, false] {
            let (pointer, position) = if subject {
                (&mut assertion.subject_entity_id, &verdict.subject)
            } else {
                (&mut assertion.object_entity_id, &verdict.object)
            };
            if pointer.as_deref().is_none_or(|id| id.trim().is_empty()) {
                continue;
            }
            tally.pointers += 1;
            match position.identity {
                IdentityVerdict::Accepted => {
                    tally.accepted += 1;
                    continue;
                }
                IdentityVerdict::Refused => tally.refused += 1,
                IdentityVerdict::Unresolved => tally.unresolved += 1,
                IdentityVerdict::None => tally.none += 1,
            }
            *pointer = None;
            let claimed = if subject {
                assertion.subject_text.clone()
            } else {
                assertion.object_text.clone().unwrap_or_default()
            };
            match own_wording(&claimed, position, document) {
                Some(wording) if wording == claimed.trim() => {}
                Some(wording) => {
                    if subject {
                        assertion.subject_text = wording;
                    } else {
                        assertion.object_text = Some(wording);
                    }
                    tally.reworded += 1;
                }
                None => unsupportable = true,
            }
        }
        if unsupportable {
            tally.unsupportable.push(verdict.index);
        }
    }
    tally
}

/// Version of the per-claim verdict record.
pub const CLAIM_VERDICT_CONTRACT: &str = "claim-verdict-v1";

/// The verifier's decision on one entity pointer, as recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct IdentityDecisionRecord {
    /// `accepted`, `refused`, `unresolved` or `none`.
    pub decision: String,
    /// The entity the extractor proposed for this position.
    pub target: String,
    /// Update time of the target record shown to the verifier, when one was
    /// shown: the incarnation the decision is about.
    pub target_updated_at: Option<String>,
}

/// What independent verification decided about one PROPOSED claim, whether
/// or not the claim was accepted. Kept beside the accepted assertions of the
/// staged extraction, so a refused claim and an unresolved identity are
/// records and a retry cannot mistake a rejected sibling for an accepted one.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize)]
pub struct ClaimVerdictRecord {
    /// [`CLAIM_VERDICT_CONTRACT`].
    pub contract: String,
    /// Position of the claim in the extractor's proposal.
    pub proposal_index: usize,
    /// Subject as proposed.
    pub subject_text: String,
    /// Predicate as proposed.
    pub predicate_text: String,
    /// Object text as proposed, for an entity object.
    pub object_text: Option<String>,
    /// Literal as proposed, for a literal object.
    pub object_literal: Option<Value>,
    /// Evidence span as proposed (offsets in the revision once staged).
    pub evidence_start: u32,
    /// Evidence span end.
    pub evidence_end: u32,
    /// Event time as proposed and parsed.
    pub source_event_time: Option<DateTime<Utc>>,
    /// Whether the claim reached the verifier: false when its evidence span
    /// failed the exact checks, in which case no verdict exists.
    pub verified: bool,
    /// The factual verdict, when the claim was verified.
    pub supported: Option<bool>,
    /// The occurrence decision, when one was given.
    pub occurrence: Option<bool>,
    /// Identity decision for a proposed subject entity, when one was proposed
    /// and the verifier decides identity.
    pub subject_identity: Option<IdentityDecisionRecord>,
    /// Identity decision for a proposed object entity.
    pub object_identity: Option<IdentityDecisionRecord>,
    /// Whether the claim holds a valid support receipt after verification:
    /// the exact accepted set is the records with `accepted`.
    pub accepted: bool,
    /// Subject under which the claim continues, when it differs from the
    /// proposed one (the document's own wording after a lost link).
    pub accepted_subject_text: Option<String>,
    /// Object under which the claim continues, when it differs.
    pub accepted_object_text: Option<String>,
    /// Digest of the evidence shown to the verifier (document context).
    pub evidence_digest: Option<String>,
}

/// A proposed claim as it stood before verification changed anything.
#[derive(Debug, Clone)]
pub(crate) struct ProposedClaim {
    subject_text: String,
    predicate_text: String,
    object_text: Option<String>,
    object_literal: Option<Value>,
    evidence_start: u32,
    evidence_end: u32,
    source_event_time: Option<DateTime<Utc>>,
    subject_entity_id: Option<String>,
    object_entity_id: Option<String>,
}

impl ProposedClaim {
    /// Snapshot every proposed claim.
    pub(crate) fn snapshot(assertions: &[super::RawAssertion]) -> Vec<Self> {
        assertions
            .iter()
            .map(|assertion| Self {
                subject_text: assertion.subject_text.clone(),
                predicate_text: assertion.predicate_text.clone(),
                object_text: assertion.object_text.clone(),
                object_literal: assertion
                    .object_literal
                    .as_ref()
                    .and_then(|literal| serde_json::to_value(literal).ok()),
                evidence_start: assertion.evidence_span.start,
                evidence_end: assertion.evidence_span.end,
                source_event_time: assertion.source_event_time,
                subject_entity_id: assertion.subject_entity_id.clone(),
                object_entity_id: assertion.object_entity_id.clone(),
            })
            .collect()
    }
}

/// One record per proposed claim, from the proposal snapshot, the verdicts
/// and the claims as they stand after verification.
///
/// `verdicts`: (proposal index, supported, occurrence) for every claim that
/// reached the verifier. `identity`: the identity verdicts (empty when the
/// verifier does not decide identity). `entities`: the records shown.
pub(crate) fn claim_verdict_records(
    proposed: &[ProposedClaim],
    after: &[super::RawAssertion],
    verdicts: &[(usize, bool, Option<bool>)],
    identity: &[ClaimIdentityVerdicts],
    entities: &[SupportEntity],
    evidence_digest: Option<&str>,
) -> Vec<ClaimVerdictRecord> {
    let decision = |verdict: IdentityVerdict| match verdict {
        IdentityVerdict::Accepted => "accepted",
        IdentityVerdict::Refused => "refused",
        IdentityVerdict::Unresolved => "unresolved",
        IdentityVerdict::None => "none",
    };
    let identity_record = |target: &Option<String>, verdict: Option<IdentityVerdict>| {
        let target = target
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())?;
        Some(IdentityDecisionRecord {
            decision: decision(verdict?).to_string(),
            target: target.to_string(),
            target_updated_at: entities
                .iter()
                .find(|entity| entity.id == target)
                .map(|entity| entity.updated_at.clone()),
        })
    };
    proposed
        .iter()
        .enumerate()
        .map(|(index, claim)| {
            let verdict = verdicts.iter().find(|(at, _, _)| *at == index);
            let identities = identity.iter().find(|verdict| verdict.index == index);
            let now = after.get(index);
            let accepted = now.is_some_and(|assertion| assertion.validate_support().is_ok());
            ClaimVerdictRecord {
                contract: CLAIM_VERDICT_CONTRACT.to_string(),
                proposal_index: index,
                subject_text: claim.subject_text.clone(),
                predicate_text: claim.predicate_text.clone(),
                object_text: claim.object_text.clone(),
                object_literal: claim.object_literal.clone(),
                evidence_start: claim.evidence_start,
                evidence_end: claim.evidence_end,
                source_event_time: claim.source_event_time,
                verified: verdict.is_some(),
                supported: verdict.map(|(_, supported, _)| *supported),
                occurrence: verdict.and_then(|(_, _, occurrence)| *occurrence),
                subject_identity: identity_record(
                    &claim.subject_entity_id,
                    identities.map(|verdict| verdict.subject.identity),
                ),
                object_identity: identity_record(
                    &claim.object_entity_id,
                    identities.map(|verdict| verdict.object.identity),
                ),
                accepted,
                accepted_subject_text: now
                    .filter(|assertion| accepted && assertion.subject_text != claim.subject_text)
                    .map(|assertion| assertion.subject_text.clone()),
                accepted_object_text: now
                    .filter(|assertion| accepted && assertion.object_text != claim.object_text)
                    .and_then(|assertion| assertion.object_text.clone()),
                evidence_digest: evidence_digest.map(str::to_string),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    const TEXT: &str = "Weekly letter, week 46\nThursday: the library closes at 15:30.";

    fn candidate(event_time: Option<&str>, precision: Option<&str>) -> SupportCandidate {
        SupportCandidate {
            index: 3,
            claim: json!({
                "subject": "The library",
                "predicate": "closes_at",
                "event_time": event_time,
                "event_precision": precision,
            }),
            quote: "Thursday: the library closes at 15:30.".into(),
            predicate_truth: None,
        }
    }

    fn document(zone: Option<chrono_tz::Tz>) -> SupportDocument<'static> {
        SupportDocument {
            text: TEXT,
            source_time: Some("2026-11-13T09:00:00Z".parse().unwrap()),
            local_timezone: zone,
            entities: &[],
            guidance: SupportGuidance::default(),
        }
    }

    #[test]
    fn operator_guidance_reaches_the_verifier_as_context_and_is_bound() {
        let guided = SupportDocument {
            guidance: SupportGuidance {
                purpose: Some("Library operations"),
                strategy: Some(" A week-only item is dated on its Monday. "),
                title: Some("Weekly letter"),
            },
            ..document(None)
        };
        let input: Value = serde_json::from_str(
            &support_batch_input(
                SupportEvidenceContext::Document,
                &[candidate(None, None)],
                &guided,
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(input["guidance"]["purpose"], "Library operations");
        assert_eq!(
            input["guidance"]["strategy"],
            "A week-only item is dated on its Monday."
        );
        assert_eq!(input["guidance"]["document_title"], "Weekly letter");
        // Guidance is not part of the document text.
        assert_eq!(input["document"]["text"], TEXT);
        // The verdict is bound to the guidance that was shown.
        assert_ne!(
            evidence_digest(SupportEvidenceContext::Document, &guided),
            evidence_digest(SupportEvidenceContext::Document, &document(None))
        );
        // Absent or oversized guidance is null, never truncated.
        let large = "x".repeat(SUPPORT_GUIDANCE_MAX_BYTES + 1);
        let oversized = SupportDocument {
            guidance: SupportGuidance {
                purpose: None,
                strategy: Some(&large),
                title: Some("  "),
            },
            ..document(None)
        };
        let input: Value = serde_json::from_str(
            &support_batch_input(
                SupportEvidenceContext::Document,
                &[candidate(None, None)],
                &oversized,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(input["guidance"]["purpose"].is_null());
        assert!(input["guidance"]["strategy"].is_null());
        assert!(input["guidance"]["document_title"].is_null());
    }

    fn entity(id: &str, updated_at: &str) -> SupportEntity {
        SupportEntity {
            id: id.into(),
            display_name: "Riverside Library".into(),
            entity_type: "org".into(),
            aliases: vec!["the library".into()],
            facts: vec!["Riverside Library located_in Riverside".into()],
            updated_at: updated_at.into(),
        }
    }

    #[test]
    fn entity_records_reach_the_verifier_and_bind_the_verdict_to_their_version() {
        let mut pointed = candidate(None, None);
        pointed.claim["subject_entity"] = json!("entity:one");
        pointed.claim["object_entity"] = json!("entity:two");
        let mut again = candidate(None, None);
        again.claim["subject_entity"] = json!(" entity:one ");
        again.claim["object_entity"] = Value::Null;
        // Distinct ids in first-seen order; null and repeats add nothing.
        assert_eq!(
            pointed_entity_ids(&[pointed.clone(), again]),
            ["entity:one", "entity:two"]
        );
        assert!(pointed_entity_ids(&[candidate(None, None)]).is_empty());

        let shown = [entity("entity:one", "2026-11-01T00:00:00Z")];
        let with_entity = SupportDocument {
            entities: &shown,
            ..document(None)
        };
        let input: Value = serde_json::from_str(
            &support_batch_input(SupportEvidenceContext::Document, &[pointed], &with_entity)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(input["entities"][0]["id"], "entity:one");
        assert_eq!(input["entities"][0]["display_name"], "Riverside Library");
        assert_eq!(input["entities"][0]["aliases"][0], "the library");
        assert_eq!(
            input["candidates"][0]["claim"]["subject_entity"],
            "entity:one"
        );

        // The digest covers the document and the exact record version shown.
        let document_only = evidence_digest(SupportEvidenceContext::Document, &document(None));
        let digest = evidence_digest(SupportEvidenceContext::Document, &with_entity);
        assert!(digest.is_some());
        assert_ne!(digest, document_only);
        let newer = [entity("entity:one", "2026-11-02T00:00:00Z")];
        let changed_record = SupportDocument {
            entities: &newer,
            ..document(None)
        };
        assert_ne!(
            digest,
            evidence_digest(SupportEvidenceContext::Document, &changed_record)
        );
        let changed_text = SupportDocument {
            text: "Another revision.",
            entities: &shown,
            ..document(None)
        };
        assert_ne!(
            digest,
            evidence_digest(SupportEvidenceContext::Document, &changed_text)
        );
        assert_eq!(
            digest,
            evidence_digest(SupportEvidenceContext::Document, &with_entity)
        );
        // Quote-only shows no such evidence and binds none.
        assert_eq!(
            evidence_digest(SupportEvidenceContext::Quote, &with_entity),
            None
        );
    }

    #[test]
    fn evidence_context_setting_defaults_to_quote_and_refuses_unknown_values() {
        use std::env::VarError;
        let parse = parse_support_evidence_context;
        assert_eq!(
            parse(Err(VarError::NotPresent)).unwrap(),
            SupportEvidenceContext::Quote
        );
        for quote in ["", "  ", "quote", " Quote "] {
            assert_eq!(
                parse(Ok(quote.into())).unwrap(),
                SupportEvidenceContext::Quote
            );
        }
        assert_eq!(
            parse(Ok(" DOCUMENT ".into())).unwrap(),
            SupportEvidenceContext::Document
        );
        // A misspelt or unknown value is an error, never the wider context,
        // and the value is not echoed.
        for bad in ["documents", "all", "true", "1"] {
            let error = parse(Ok(bad.into())).unwrap_err().to_string();
            assert!(error.contains("support_evidence_context_invalid"));
            assert!(!error.contains(&format!("`{bad}`")));
        }
        assert!(parse(Err(VarError::NotUnicode("x".into()))).is_err());
    }

    #[test]
    fn quote_context_keeps_the_prompt_and_the_input_byte_for_byte() {
        let batch = [candidate(Some("2026-11-19T14:30:00Z"), Some("minute"))];
        assert_eq!(
            support_system_prompt(SupportEvidenceContext::Quote),
            include_str!("../../prompts/assertion_support.txt")
        );
        assert_eq!(
            support_batch_input(
                SupportEvidenceContext::Quote,
                &batch,
                &document(Some(chrono_tz::Europe::Stockholm))
            )
            .unwrap(),
            serde_json::to_string(&batch).unwrap()
        );
        assert_eq!(context_contract(SupportEvidenceContext::Quote), None);
    }

    #[test]
    fn document_context_carries_the_revision_text_declared_time_and_zone() {
        let batch = [candidate(Some("2026-11-19T14:30:00Z"), Some("minute"))];
        let input: Value = serde_json::from_str(
            &support_batch_input(
                SupportEvidenceContext::Document,
                &batch,
                &document(Some(chrono_tz::Europe::Stockholm)),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(input["document"]["text"], TEXT);
        assert_eq!(
            input["document"]["source_time"],
            "2026-11-13T09:00:00+00:00"
        );
        assert_eq!(input["document"]["local_timezone"], "Europe/Stockholm");
        let sent = &input["candidates"][0];
        // The candidate is unchanged apart from the restated time.
        assert_eq!(sent["index"], 3);
        assert_eq!(sent["quote"], batch[0].quote);
        assert_eq!(sent["claim"], batch[0].claim);
        assert_eq!(
            sent["event_time_reading"],
            "local time 2026-11-19T15:30:00+01:00 in Europe/Stockholm"
        );
        let prompt = support_system_prompt(SupportEvidenceContext::Document);
        assert!(prompt.starts_with(include_str!("../../prompts/assertion_support.txt")));
        assert!(prompt.ends_with(include_str!("../../prompts/assertion_support_document.txt")));
        assert_eq!(
            context_contract(SupportEvidenceContext::Document),
            Some("document-context-v1")
        );
    }

    #[test]
    fn event_time_reading_is_a_calendar_value_or_a_declared_local_time_never_a_guess() {
        let zone = Some(chrono_tz::Europe::Stockholm);
        let reading =
            |time, precision, zone| event_time_reading(&candidate(time, precision).claim, zone);
        assert_eq!(
            reading(Some("2026-11-12T00:00:00Z"), Some("day"), zone).unwrap(),
            "calendar date 2026-11-12"
        );
        // A calendar value does not depend on any zone.
        assert_eq!(
            reading(Some("2026-11-12T00:00:00Z"), Some("day"), None).unwrap(),
            "calendar date 2026-11-12"
        );
        assert_eq!(
            reading(Some("2026-11-01T00:00:00Z"), Some("month"), None).unwrap(),
            "calendar month 2026-11"
        );
        assert_eq!(
            reading(Some("2027-01-01T00:00:00Z"), Some("year"), None).unwrap(),
            "calendar year 2027"
        );
        // Summer time: the offset is the zone's, not a fixed one.
        assert_eq!(
            reading(Some("2026-06-10T13:00:00Z"), Some("minute"), zone).unwrap(),
            "local time 2026-06-10T15:00:00+02:00 in Europe/Stockholm"
        );
        // A clock time without a declared zone is not restated.
        assert_eq!(
            reading(Some("2026-11-19T14:30:00Z"), Some("minute"), None),
            None
        );
        assert_eq!(reading(Some("2026-11-19T14:30:00Z"), None, None), None);
        assert_eq!(reading(None, Some("day"), zone), None);
    }

    #[test]
    fn document_context_narrows_to_quote_for_an_empty_or_oversized_selection() {
        let configured = SupportEvidenceContext::Document;
        assert_eq!(
            effective_context(configured, &document(None)),
            SupportEvidenceContext::Document
        );
        let empty = SupportDocument {
            text: "",
            ..document(None)
        };
        assert_eq!(
            effective_context(configured, &empty),
            SupportEvidenceContext::Quote
        );
        let large = "x".repeat(SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES + 1);
        let oversized = SupportDocument {
            text: &large,
            ..document(None)
        };
        assert_eq!(
            effective_context(configured, &oversized),
            SupportEvidenceContext::Quote
        );
        let limit = SupportDocument {
            text: &large[1..],
            ..document(None)
        };
        assert_eq!(
            effective_context(configured, &limit),
            SupportEvidenceContext::Document
        );
        // Quote-only is never widened.
        assert_eq!(
            effective_context(SupportEvidenceContext::Quote, &document(None)),
            SupportEvidenceContext::Quote
        );
    }
    #[test]
    fn identity_verdict_is_explicit_and_only_acceptance_keeps_a_pointer() {
        use crate::extraction::AssertionValidator;
        use elephant_types::records::assertion::EvidenceSpan;
        use elephant_types::{Link, RecordId, TableName};
        // A missing or unknown verdict is a failure, not a refusal.
        assert!(IdentityVerdict::parse(None).is_err());
        assert!(IdentityVerdict::parse(Some("yes")).is_err());
        assert!(IdentityVerdict::parse(Some("Accepted")).is_err());
        for (text, verdict) in IDENTITY_VERDICTS.iter().zip([
            IdentityVerdict::Accepted,
            IdentityVerdict::Refused,
            IdentityVerdict::Unresolved,
            IdentityVerdict::None,
        ]) {
            assert_eq!(IdentityVerdict::parse(Some(text)).unwrap(), verdict);
        }

        let claim = |subject: Option<&str>, object: Option<&str>| super::super::RawAssertion {
            support_verification: None,
            subject_text: "Ada".into(),
            predicate_text: "member_of".into(),
            object_text: Some("the board".into()),
            object_literal: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                start: 0,
                end: 4,
                quote_hash: AssertionValidator::hash_quote("text"),
            },
            confidence: 0.9,
            quote: Some("text".into()),
            source_event_time: None,
            source_event_time_precision: None,
            event_title: None,
            event_lineage_key: None,
            subject_entity_id: subject.map(str::to_string),
            subject_entity_type: None,
            object_entity_id: object.map(str::to_string),
            object_entity_type: None,
            significance: None,
        };
        let verdict = |index, subject, object| ClaimIdentityVerdicts {
            index,
            subject: PositionVerdict {
                identity: subject,
                as_written: None,
            },
            object: PositionVerdict {
                identity: object,
                as_written: None,
            },
        };
        const DOCUMENT: &str = "Ada joined the board. A. chaired it.";
        let mut assertions = vec![
            claim(Some("entity:a"), Some("entity:b")),
            claim(Some("entity:a"), None),
            claim(Some("entity:c"), Some("entity:d")),
            claim(Some("entity:e"), None),
        ];
        let tally = apply_identity_verdicts(
            &mut assertions,
            &[
                verdict(0, IdentityVerdict::Accepted, IdentityVerdict::Refused),
                verdict(1, IdentityVerdict::Unresolved, IdentityVerdict::Accepted),
                verdict(2, IdentityVerdict::None, IdentityVerdict::Accepted),
                // No verdict for claim 3 is supplied here; the caller treats
                // an incomplete batch as a verifier failure before this.
            ],
            DOCUMENT,
        );
        assert_eq!(assertions[0].subject_entity_id.as_deref(), Some("entity:a"));
        assert_eq!(assertions[0].object_entity_id, None, "refused");
        assert_eq!(assertions[1].subject_entity_id, None, "unresolved");
        assert_eq!(
            assertions[1].object_entity_id, None,
            "no pointer stays none"
        );
        assert_eq!(assertions[2].subject_entity_id, None, "no record shown");
        assert_eq!(assertions[2].object_entity_id.as_deref(), Some("entity:d"));
        assert_eq!(assertions[3].subject_entity_id.as_deref(), Some("entity:e"));
        assert_eq!(
            (
                tally.pointers,
                tally.accepted,
                tally.refused,
                tally.unresolved,
                tally.none
            ),
            (5, 2, 1, 1, 1)
        );
        // The names "Ada" and "the board" are the document's own wording:
        // losing the link costs nothing else.
        assert_eq!(tally.reworded, 0);
        assert!(tally.unsupportable.is_empty());
        assert_eq!(assertions[0].object_text.as_deref(), Some("the board"));

        // A claim written with a fuller name than the document has: without
        // an accepted identity it continues under the document's wording,
        // taken from the verifier only if the document contains it exactly.
        let fuller = |pointer: Option<&str>| {
            let mut raw = claim(pointer, None);
            raw.subject_text = "Ada Lovelace".into();
            raw
        };
        let written = |identity, as_written: Option<&str>| ClaimIdentityVerdicts {
            index: 0,
            subject: PositionVerdict {
                identity,
                as_written: as_written.map(str::to_string),
            },
            object: PositionVerdict {
                identity: IdentityVerdict::None,
                as_written: None,
            },
        };
        for identity in [IdentityVerdict::Unresolved, IdentityVerdict::Refused] {
            let mut assertions = vec![fuller(Some("entity:a"))];
            let tally = apply_identity_verdicts(
                &mut assertions,
                &[written(identity, Some(" Ada "))],
                DOCUMENT,
            );
            assert_eq!(assertions[0].subject_entity_id, None, "the link is lost");
            assert_eq!(assertions[0].subject_text, "Ada", "the fact is kept");
            assert_eq!(tally.reworded, 1);
            assert!(tally.unsupportable.is_empty());
        }
        // A wording the document does not contain is not taken on trust, a
        // wording that is no form of the claimed name ("it" is in the
        // document) is not a name to store a fact under, and a missing
        // wording leaves nothing to publish under.
        for as_written in [
            Some("Countess Ada"),
            Some("it"),
            Some("the board"),
            Some(""),
            None,
        ] {
            let mut assertions = vec![fuller(Some("entity:a"))];
            let tally = apply_identity_verdicts(
                &mut assertions,
                &[written(IdentityVerdict::Unresolved, as_written)],
                DOCUMENT,
            );
            assert_eq!(assertions[0].subject_entity_id, None);
            assert_eq!(assertions[0].subject_text, "Ada Lovelace", "not rewritten");
            assert_eq!(tally.unsupportable, [0]);
        }
        // An accepted identity keeps the fuller name and the pointer.
        let mut assertions = vec![fuller(Some("entity:a"))];
        let tally = apply_identity_verdicts(
            &mut assertions,
            &[written(IdentityVerdict::Accepted, Some("Ada"))],
            DOCUMENT,
        );
        assert_eq!(assertions[0].subject_text, "Ada Lovelace");
        assert_eq!(assertions[0].subject_entity_id.as_deref(), Some("entity:a"));
        assert!(tally.unsupportable.is_empty() && tally.reworded == 0);
        // A claim without a pointer is never touched.
        let mut assertions = vec![fuller(None)];
        let tally = apply_identity_verdicts(
            &mut assertions,
            &[written(IdentityVerdict::None, Some("Ada"))],
            DOCUMENT,
        );
        assert_eq!(assertions[0].subject_text, "Ada Lovelace");
        assert_eq!(tally.pointers, 0);
    }
    #[test]
    fn every_proposed_claim_gets_a_verdict_record_accepted_or_not() {
        use crate::extraction::{AssertionValidator, SupportVerification};
        use elephant_types::records::assertion::EvidenceSpan;
        use elephant_types::{Link, RecordId, TableName};
        let claim = |subject: &str, pointer: Option<&str>| super::super::RawAssertion {
            support_verification: None,
            subject_text: subject.into(),
            predicate_text: "member_of".into(),
            object_text: Some("the board".into()),
            object_literal: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                start: 0,
                end: 4,
                quote_hash: AssertionValidator::hash_quote("text"),
            },
            confidence: 0.9,
            quote: Some("text".into()),
            source_event_time: None,
            source_event_time_precision: None,
            event_title: None,
            event_lineage_key: None,
            subject_entity_id: pointer.map(str::to_string),
            subject_entity_type: None,
            object_entity_id: None,
            object_entity_type: None,
            significance: None,
        };
        // Proposal: an accepted claim with an accepted identity, a claim
        // whose identity is unresolved and that continues under the
        // document's wording, a refused claim, and a claim that never
        // reached the verifier.
        let mut assertions = vec![
            claim("Ada Lovelace", Some("entity:a")),
            claim("Ada Lovelace", Some("entity:a")),
            claim("Grace", None),
            claim("Edith", None),
        ];
        let proposed = ProposedClaim::snapshot(&assertions);
        let position = |identity, as_written: Option<&str>| PositionVerdict {
            identity,
            as_written: as_written.map(str::to_string),
        };
        let identity = vec![
            ClaimIdentityVerdicts {
                index: 0,
                subject: position(IdentityVerdict::Accepted, Some("Ada")),
                object: position(IdentityVerdict::None, None),
            },
            ClaimIdentityVerdicts {
                index: 1,
                subject: position(IdentityVerdict::Unresolved, Some("Ada")),
                object: position(IdentityVerdict::None, None),
            },
            ClaimIdentityVerdicts {
                index: 2,
                subject: position(IdentityVerdict::None, None),
                object: position(IdentityVerdict::None, None),
            },
        ];
        apply_identity_verdicts(&mut assertions, &identity, "Ada joined the board.");
        for index in [0, 1] {
            assertions[index].support_verification =
                Some(SupportVerification::verified(&assertions[index], "fixture"));
        }
        let shown = [entity("entity:a", "2026-11-01T00:00:00Z")];
        let records = claim_verdict_records(
            &proposed,
            &assertions,
            &[(0, true, Some(false)), (1, true, None), (2, false, None)],
            &identity,
            &shown,
            Some("digest"),
        );
        assert_eq!(records.len(), 4, "one record per proposed claim");
        assert!(records
            .iter()
            .all(|record| record.contract == CLAIM_VERDICT_CONTRACT));
        // Accepted with its identity: bound to the target incarnation shown.
        assert!(records[0].accepted && records[0].supported == Some(true));
        assert_eq!(records[0].occurrence, Some(false));
        let decision = records[0].subject_identity.as_ref().unwrap();
        assert_eq!(decision.decision, "accepted");
        assert_eq!(decision.target, "entity:a");
        assert_eq!(
            decision.target_updated_at.as_deref(),
            Some("2026-11-01T00:00:00Z")
        );
        assert_eq!(records[0].accepted_subject_text, None);
        // Unresolved is a recorded decision; the fact is accepted under the
        // document's wording, and the proposal is kept as proposed.
        assert!(records[1].accepted);
        assert_eq!(
            records[1].subject_identity.as_ref().unwrap().decision,
            "unresolved"
        );
        assert_eq!(records[1].subject_text, "Ada Lovelace");
        assert_eq!(records[1].accepted_subject_text.as_deref(), Some("Ada"));
        // A refused claim is recorded with its verdict and is not accepted.
        assert!(records[2].verified && records[2].supported == Some(false));
        assert!(!records[2].accepted);
        assert_eq!(records[2].subject_identity, None);
        // A claim that never reached the verifier has no verdict at all,
        // which differs from a refusal.
        assert!(!records[3].verified && records[3].supported.is_none());
        assert!(!records[3].accepted);
        assert!(records
            .iter()
            .all(|record| record.evidence_digest.as_deref() == Some("digest")));
        // The exact accepted set.
        let accepted: Vec<_> = records
            .iter()
            .filter(|record| record.accepted)
            .map(|record| record.proposal_index)
            .collect();
        assert_eq!(accepted, [0, 1]);
        // Round trip through the staged form.
        let staged = serde_json::to_value(&records).unwrap();
        let back: Vec<ClaimVerdictRecord> = serde_json::from_value(staged).unwrap();
        assert_eq!(back, records);
    }
}
