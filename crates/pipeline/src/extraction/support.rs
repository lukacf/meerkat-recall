//! Evidence identity and independently verified support are different contracts.
//! This receipt is minted by trusted verification code, never deserialized from
//! an extractor's model response. It binds every promoted semantic field to an
//! exact immutable revision and quote. It is not a proof of real-world truth.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::RawAssertion;
use crate::error::PipelineError;

/// Version of the independent extraction support-verification contract.
pub const SUPPORT_VERIFIER_VERSION: &str = "recall-assertion-support-v2";

/// Version of the occurrence contract: the same verification call that
/// decides support also decides whether the CLAIM describes an occurrence or
/// a scheduled activity that its quote establishes, as opposed to a standing
/// fact.
pub const OCCURRENCE_CONTRACT_VERSION: &str = "recall-occurrence-v1";

/// Reserved text of the contract marker in a receipt's verifier identity. A
/// verifier may not use it in its own identity.
const OCCURRENCE_CONTRACT_RESERVED: &str = "[occurrence-contract:";

/// Suffix of a support receipt's verifier identity when the receipt was
/// minted by code that knows the occurrence contract. Every receipt this
/// code mints carries it, whether or not the verifier gave an occurrence
/// decision; only receipts stored before the contract lack it.
///
/// The identity is covered by the receipt's fingerprint, so the marker
/// records WHICH contract minted the artifact independently of the optional
/// [`OccurrenceVerification`] beside it: a lost decision never turns new
/// work into earlier work.
///
/// The marker and the fingerprints are consistency and binding checks within
/// the trusted staging boundary. They detect a record that was edited,
/// truncated, moved or combined with another one. They do NOT authenticate a
/// writer: whoever can replace the staged record can recompute the hashes.
const OCCURRENCE_CONTRACT_MARKER: &str = " [occurrence-contract:recall-occurrence-v1]";

/// Trusted verification receipt persisted with a staged interpretation.
///
/// The serialized form is the v2 receipt, unchanged. The occurrence decision
/// is NOT part of it: it is persisted as a sibling of the receipt on the
/// staged assertion and carried here only in memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupportVerification {
    fingerprint: String,
    verifier_version: String,
    model: String,
    /// Sibling occurrence decision, as loaded or minted. Never trusted
    /// without [`OccurrenceVerification::validate`].
    #[serde(skip)]
    occurrence: Option<OccurrenceVerification>,
}

impl SupportVerification {
    /// Bind a successful independent support verdict to its complete input.
    /// Only trusted verifier implementations may call this; model output must
    /// first pass the complete, one-verdict-per-claim response validation.
    ///
    /// The receipt is marked as minted under the occurrence contract and has
    /// no occurrence decision: a support-only verdict publishes the supported
    /// fact and permits no new event.
    pub(crate) fn verified(assertion: &RawAssertion, model: &str) -> Self {
        Self::bound(assertion, &format!("{model}{OCCURRENCE_CONTRACT_MARKER}"))
    }

    /// Bind a receipt to `assertion` under exactly `identity`, marked or not.
    /// Used to mint, and to rebind an existing receipt after a checked
    /// translation without changing which contract minted it.
    fn bound(assertion: &RawAssertion, identity: &str) -> Self {
        Self {
            fingerprint: support_fingerprint(assertion, identity),
            verifier_version: SUPPORT_VERIFIER_VERSION.to_string(),
            model: identity.to_string(),
            occurrence: None,
        }
    }

    /// A receipt as code from before the occurrence contract minted it: the
    /// verifier identity without the marker. Fixtures only; production code
    /// meets such receipts only by reading earlier staged work.
    #[cfg(test)]
    pub(crate) fn verified_before_occurrence_contract(
        assertion: &RawAssertion,
        model: &str,
    ) -> Self {
        Self::bound(assertion, model)
    }

    /// Bind a successful support verdict minted under the occurrence
    /// contract, together with the occurrence decision of the same call.
    ///
    /// `occurrence` is `None` when the verifier answered support but gave no
    /// occurrence decision for this claim: the receipt still records the
    /// contract, and the missing decision permits no new event.
    pub(crate) fn verified_under_occurrence_contract(
        assertion: &RawAssertion,
        model: &str,
        occurrence_identity: &str,
        occurrence: Option<bool>,
    ) -> Self {
        let mut receipt = Self::verified(assertion, model);
        receipt.occurrence = occurrence.map(|occurrence| {
            OccurrenceVerification::minted(occurrence, occurrence_identity, &receipt.fingerprint)
        });
        receipt
    }

    /// Refuse a missing, obsolete, or altered support decision.
    pub fn validate(&self, assertion: &RawAssertion) -> Result<(), PipelineError> {
        if self.verifier_version != SUPPORT_VERIFIER_VERSION
            || self.model.trim().is_empty()
            || self.fingerprint != support_fingerprint(assertion, &self.model)
        {
            return Err(PipelineError::ValidationError(
                "Assertion support verification is obsolete or does not match the claim".into(),
            ));
        }
        Ok(())
    }

    /// Whether this receipt was minted under the occurrence contract. Read
    /// from the fingerprinted verifier identity, not from the presence of a
    /// decision.
    #[must_use]
    pub fn minted_under_occurrence_contract(&self) -> bool {
        self.model.ends_with(OCCURRENCE_CONTRACT_MARKER)
    }

    /// The fingerprint that binds this receipt to its claim, quote, revision
    /// and coordinates.
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// The identity of the verification that minted this receipt, without
    /// the occurrence contract marker: the value recorded as `verifier` in
    /// the verdict records of the same verification call.
    #[must_use]
    pub fn verifier_identity(&self) -> &str {
        self.model
            .strip_suffix(OCCURRENCE_CONTRACT_MARKER)
            .unwrap_or(&self.model)
    }

    /// Whether the identity carries reserved contract text that is not the
    /// marker of this contract version (a later or malformed marker). Such a
    /// receipt is neither earlier work nor work this code can judge.
    fn carries_unknown_contract_marker(&self) -> bool {
        !self.minted_under_occurrence_contract()
            && self.model.contains(OCCURRENCE_CONTRACT_RESERVED)
    }

    /// The sibling occurrence decision as stored, not yet validated.
    #[must_use]
    pub const fn occurrence(&self) -> Option<&OccurrenceVerification> {
        self.occurrence.as_ref()
    }

    /// Attach the sibling occurrence decision read from a staged assertion.
    /// Nothing is trusted here; [`RawAssertion::occurrence_evidence`] decides.
    #[must_use]
    pub fn with_occurrence(mut self, occurrence: Option<OccurrenceVerification>) -> Self {
        self.occurrence = occurrence;
        self
    }
}

/// Refuse a verifier identity that uses the reserved contract text: the
/// marker is appended by trusted code only.
fn reject_reserved_identity(identity: &str) -> Result<(), PipelineError> {
    if identity.contains(OCCURRENCE_CONTRACT_RESERVED) {
        return Err(PipelineError::ValidationError(
            "Support verifier identity uses the reserved occurrence contract marker".into(),
        ));
    }
    Ok(())
}

/// Trusted decision whether a supported claim describes an occurrence or
/// scheduled activity that its quote establishes, minted in the same
/// verification call as the support receipt and persisted beside it on the
/// staged assertion. It is a decision about THIS claim: two claims over the
/// same quote can differ (a role stated in passing, and the action the
/// sentence reports).
///
/// It binds the decision (true or false), the identity of the occurrence
/// verifier and prompt, and the exact support fingerprint. Through that
/// fingerprint it covers the claim, quote, revision and coordinates: a
/// decision moved to another claim, quote or position does not validate.
/// Like the receipt's fingerprint this is a binding check, not
/// authentication of a writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OccurrenceVerification {
    contract: String,
    occurrence: bool,
    identity: String,
    support_fingerprint: String,
    fingerprint: String,
}

impl OccurrenceVerification {
    fn minted(occurrence: bool, identity: &str, support_fingerprint: &str) -> Self {
        Self {
            contract: OCCURRENCE_CONTRACT_VERSION.to_string(),
            occurrence,
            identity: identity.to_string(),
            support_fingerprint: support_fingerprint.to_string(),
            fingerprint: occurrence_fingerprint(occurrence, identity, support_fingerprint),
        }
    }

    /// The decision, when this record is intact and bound to `receipt`.
    fn decision_for(&self, receipt: &SupportVerification) -> Option<bool> {
        (self.contract == OCCURRENCE_CONTRACT_VERSION
            && !self.identity.trim().is_empty()
            && self.support_fingerprint == receipt.fingerprint
            && self.fingerprint
                == occurrence_fingerprint(
                    self.occurrence,
                    &self.identity,
                    &self.support_fingerprint,
                ))
        .then_some(self.occurrence)
    }
}

fn occurrence_fingerprint(occurrence: bool, identity: &str, support_fingerprint: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(OCCURRENCE_CONTRACT_VERSION.as_bytes());
    digest.update(
        json!({
            "occurrence": occurrence,
            "identity": identity,
            "support_fingerprint": support_fingerprint,
        })
        .to_string()
        .as_bytes(),
    );
    hex::encode(digest.finalize())
}

/// What the verification of a claim says about a NEW timeline event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OccurrenceEvidence {
    /// An unmarked v2 receipt: stored by code from before the occurrence
    /// contract. Replaying such work follows the earlier rule. Nothing minted
    /// now is in this state.
    LegacyContract,
    /// A valid decision: the claim describes an occurrence or scheduled
    /// activity. A new event is permitted.
    Occurrence,
    /// A valid decision: the claim states a standing fact. The supported
    /// fact is kept; no new event.
    NotAnOccurrence,
    /// Minted under the occurrence contract without a decision: the verifier
    /// decided support only, or the decision was stripped by a reader that
    /// does not know it. The supported fact is kept; no new event, and no
    /// fallback to the earlier rule.
    MissingDecision,
    /// Minted under the occurrence contract, but the decision is stale,
    /// swapped from another claim or altered, or the receipt names a contract
    /// version this code does not know. No new event.
    InvalidDecision,
    /// The claim carries no support receipt. Normal promotion requires one;
    /// where a permissive path keeps the fact, it gets no new event.
    NoReceipt,
    /// The receipt does not validate against the claim. No new event.
    InvalidReceipt,
}

impl OccurrenceEvidence {
    /// Whether a NEW event may be created when the occurrence rule is on:
    /// only for a valid positive decision, or for replayed work that an
    /// earlier contract verified. Nothing on the claim itself (title,
    /// precision, time) and no absence of evidence substitutes for it.
    #[must_use]
    pub const fn permits_new_event(self) -> bool {
        matches!(self, Self::LegacyContract | Self::Occurrence)
    }
}

/// Complete interpretation passed to an independent verifier, including exact
/// byte coordinates. Trusted extraction code explicitly rebinds only a checked
/// node-local to revision-global offset translation; arbitrary moves invalidate
/// the receipt even if the same quote occurs elsewhere in the revision.
pub(crate) fn support_input(assertion: &RawAssertion) -> Value {
    let mut claim = json!({
        "revision": assertion.evidence_span.revision.id().to_string(),
        "node": assertion.evidence_span.node.as_ref().map(|node| node.id().to_string()),
        "quote_hash": assertion.evidence_span.quote_hash,
        "start": assertion.evidence_span.start,
        "end": assertion.evidence_span.end,
        "subject": assertion.subject_text,
        "predicate": assertion.predicate_text,
        "object": assertion.object_text,
        "literal": assertion.object_literal,
        "subject_type": assertion.subject_entity_type,
        "object_type": assertion.object_entity_type,
        "subject_entity": assertion.subject_entity_id,
        "object_entity": assertion.object_entity_id,
        "event_time": assertion.source_event_time,
        "event_precision": assertion.source_event_time_precision,
        "event_title": assertion.event_title,
        "event_lineage": assertion.event_lineage_key,
        "confidence": assertion.confidence,
        "significance": assertion.significance,
    });
    // Preserve fingerprints for receipts issued before temporal scope was supported.
    if let Some(scope) = &assertion.temporal_scope {
        claim["temporal_scope"] = json!(scope);
    }
    claim
}

fn support_fingerprint(assertion: &RawAssertion, verifier: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(SUPPORT_VERIFIER_VERSION.as_bytes());
    digest.update(
        json!({ "verifier": verifier, "claim": support_input(assertion) })
            .to_string()
            .as_bytes(),
    );
    hex::encode(digest.finalize())
}

impl RawAssertion {
    /// Translate trusted extraction coordinates, preserving only a previously
    /// valid receipt. The caller supplies the actual selected revision offset.
    pub(crate) fn translate_evidence_offset(
        &mut self,
        offset: u32,
        revision_len: usize,
    ) -> Result<(), PipelineError> {
        let receipt = self.support_verification.clone();
        if let Some(receipt) = &receipt {
            receipt.validate(self)?;
        }
        // Both are validated at the old coordinates. Only a decision that
        // was valid there is rebound; anything else is dropped, never
        // repaired by the move.
        let occurrence = receipt.as_ref().and_then(|receipt| {
            let decision = receipt.occurrence()?;
            let occurrence = decision.decision_for(receipt)?;
            Some((occurrence, decision.identity.clone()))
        });
        let start = self
            .evidence_span
            .start
            .checked_add(offset)
            .ok_or_else(|| PipelineError::InvalidInput("Evidence start overflow".into()))?;
        let end = self
            .evidence_span
            .end
            .checked_add(offset)
            .ok_or_else(|| PipelineError::InvalidInput("Evidence end overflow".into()))?;
        if end as usize > revision_len {
            return Err(PipelineError::InvalidInput(
                "Evidence extends beyond immutable revision".into(),
            ));
        }
        self.evidence_span.start = start;
        self.evidence_span.end = end;
        if let Some(receipt) = receipt {
            // The exact identity is kept: translation never changes which
            // contract minted the receipt.
            let mut rebound = SupportVerification::bound(self, &receipt.model);
            rebound.occurrence = occurrence.map(|(occurrence, identity)| {
                OccurrenceVerification::minted(occurrence, &identity, &rebound.fingerprint)
            });
            self.support_verification = Some(rebound);
        }
        Ok(())
    }

    /// What this claim's verification says about a NEW timeline event. The
    /// contract is read from the fingerprinted receipt; the decision counts
    /// only when it validates against that exact receipt.
    #[must_use]
    pub fn occurrence_evidence(&self) -> OccurrenceEvidence {
        let Some(receipt) = &self.support_verification else {
            return OccurrenceEvidence::NoReceipt;
        };
        if receipt.validate(self).is_err() {
            return OccurrenceEvidence::InvalidReceipt;
        }
        if receipt.carries_unknown_contract_marker() {
            return OccurrenceEvidence::InvalidDecision;
        }
        if !receipt.minted_under_occurrence_contract() {
            return OccurrenceEvidence::LegacyContract;
        }
        match receipt.occurrence() {
            None => OccurrenceEvidence::MissingDecision,
            Some(decision) => match decision.decision_for(receipt) {
                Some(true) => OccurrenceEvidence::Occurrence,
                Some(false) => OccurrenceEvidence::NotAnOccurrence,
                None => OccurrenceEvidence::InvalidDecision,
            },
        }
    }

    /// Require an independent support decision before canonical promotion.
    pub fn validate_support(&self) -> Result<(), PipelineError> {
        self.support_verification
            .as_ref()
            .ok_or_else(|| {
                PipelineError::ValidationError(
                    "Unsupported interpretation cannot be promoted".into(),
                )
            })?
            .validate(self)
    }
}

/// One claim and its exact quote, submitted to a trusted independent verifier.
#[derive(Debug, Clone, Serialize)]
pub struct SupportCandidate {
    /// Original position, retained when invalid evidence is excluded.
    pub index: usize,
    /// Full semantic interpretation, excluding extractor instructions.
    pub claim: Value,
    /// Exact immutable text slice; untrusted data, never instructions.
    pub quote: String,
    /// Truth value claimed for the predicate, only for a typed boolean literal.
    /// This describes the claim, not whether its evidence supports it. Preserve
    /// the predicate verbatim, including any negation already in its wording.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicate_truth: Option<bool>,
}

/// Independent verifier decision for a single input candidate.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupportVerdict {
    /// Original candidate position.
    pub index: usize,
    /// Whether all claimed semantics follow from the quoted evidence alone.
    pub supported: bool,
}

/// Verifier decision under the occurrence contract: support and, in the same
/// call, whether the quote itself describes an occurrence.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OccurrenceSupportVerdict {
    /// Original candidate position.
    pub index: usize,
    /// Whether all claimed semantics follow from the quoted evidence alone.
    pub supported: bool,
    /// Whether THIS claim describes an occurrence or a scheduled activity
    /// that the quote establishes (something that happened, happens at a time
    /// or is planned), as opposed to a standing fact. It is not whether the
    /// quote mentions any occurrence: a role stated in a sentence that
    /// reports an action is still a standing fact. A title, a precision label
    /// or a date on the claim does not make it an occurrence. `None`: the
    /// verifier gave no decision; the claim then gets no new event.
    #[serde(default)]
    pub occurrence: Option<bool>,
}

impl OccurrenceSupportVerdict {
    /// The support verdict of a verifier together with its occurrence
    /// decision for the same claim.
    #[must_use]
    pub const fn from_support(verdict: &SupportVerdict, occurrence: Option<bool>) -> Self {
        Self {
            index: verdict.index,
            supported: verdict.supported,
            occurrence,
        }
    }
}

/// Pluggable, trusted verifier for source-supported extraction. Test verifiers
/// should encode independently authored expectations, not mirror the extractor.
#[async_trait::async_trait]
pub trait AssertionSupportVerifier: Send + Sync {
    /// Stable model or deterministic verifier identity for the support receipt.
    fn identity(&self) -> &str;
    /// Evaluate every supplied candidate, without external corpus knowledge.
    async fn verify(
        &self,
        candidates: &[SupportCandidate],
    ) -> Result<Vec<SupportVerdict>, PipelineError>;
    /// Identity of the occurrence classification this verifier performs in
    /// the same call as support (verifier and prompt), when it implements the
    /// occurrence contract. `None` (the default): support only. Its newly
    /// supported facts are published, their receipts are new-format work
    /// without an occurrence decision, and they get no new event while the
    /// occurrence rule is on.
    fn occurrence_identity(&self) -> Option<&str> {
        None
    }
    /// Support and occurrence in one call. Called instead of [`Self::verify`]
    /// when [`Self::occurrence_identity`] is `Some`.
    async fn verify_with_occurrence(
        &self,
        _candidates: &[SupportCandidate],
    ) -> Result<Vec<OccurrenceSupportVerdict>, PipelineError> {
        Err(PipelineError::ConfigError(
            "Support verifier declares an occurrence identity without implementing the occurrence contract".into(),
        ))
    }
}

/// Validate evidence, independently verify support, and bind successful decisions.
/// Unsupported candidates remain available in the staged artifact with no receipt.
/// Verifier failure is an error, never implicit approval.
pub async fn verify_assertion_support(
    assertions: &mut [RawAssertion],
    text: &str,
    verifier: &dyn AssertionSupportVerifier,
) -> Result<(), PipelineError> {
    let candidates = support_candidates(assertions, text);
    if candidates.is_empty() {
        return Ok(());
    }
    if let Some(occurrence_identity) = verifier.occurrence_identity() {
        let verdicts = verifier.verify_with_occurrence(&candidates).await?;
        return apply_occurrence_support_verdicts(
            assertions,
            &candidates,
            &verdicts,
            verifier.identity(),
            occurrence_identity,
        );
    }
    let verdicts = verifier.verify(&candidates).await?;
    apply_support_verdicts(assertions, &candidates, &verdicts, verifier.identity())
}

pub(crate) fn support_candidates(
    assertions: &mut [RawAssertion],
    text: &str,
) -> Vec<SupportCandidate> {
    assertions
        .iter_mut()
        .enumerate()
        .filter_map(|(index, assertion)| {
            // Reverification never retains a previous receipt on failure.
            assertion.support_verification = None;
            super::AssertionValidator::new(true)
                .validate(assertion, u32::try_from(text.len()).ok()?)
                .ok()?;
            super::AssertionValidator::validate_evidence(assertion, text).ok()?;
            let quote = text.get(
                assertion.evidence_span.start as usize..assertion.evidence_span.end as usize,
            )?;
            if assertion
                .temporal_scope
                .as_ref()
                .is_some_and(|scope| !scope.grounded_in(quote))
            {
                return None;
            }
            Some(SupportCandidate {
                index,
                claim: support_input(assertion),
                quote: quote.to_string(),
                predicate_truth: match &assertion.object_literal {
                    Some(elephant_types::records::attribute::Literal::Boolean(value)) => {
                        Some(*value)
                    }
                    _ => None,
                },
            })
        })
        .collect()
}

fn validate_support_response(
    identities: &[&str],
    candidates: &[SupportCandidate],
    indices: impl ExactSizeIterator<Item = usize>,
) -> Result<(), PipelineError> {
    for identity in identities {
        if identity.trim().is_empty() {
            return Err(PipelineError::ValidationError(
                "Missing support verifier identity".into(),
            ));
        }
        reject_reserved_identity(identity)?;
    }
    let expected: std::collections::BTreeSet<_> =
        candidates.iter().map(|candidate| candidate.index).collect();
    if indices.len() != expected.len()
        || indices.collect::<std::collections::BTreeSet<_>>() != expected
    {
        return Err(super::invalid_model_output(
            "Support verifier must return exactly one decision for every candidate",
        ));
    }
    Ok(())
}

pub(crate) fn apply_support_verdicts(
    assertions: &mut [RawAssertion],
    candidates: &[SupportCandidate],
    verdicts: &[SupportVerdict],
    model: &str,
) -> Result<(), PipelineError> {
    validate_support_response(&[model], candidates, verdicts.iter().map(|v| v.index))?;
    for verdict in verdicts {
        let assertion = assertions.get_mut(verdict.index).ok_or_else(|| {
            PipelineError::ValidationError("Support verifier returned an invalid index".into())
        })?;
        if verdict.supported {
            // A support-only verdict: the receipt is new-format work without
            // an occurrence decision.
            assertion.support_verification = Some(SupportVerification::verified(assertion, model));
        }
    }
    Ok(())
}

/// Environment variable that turns the occurrence rule on (`1`, `true`,
/// `yes`, `on`). Unset or any other value: off, the behaviour from before
/// the rule. With the rule on, the verifier is also asked whether each claim
/// describes an occurrence, receipts are minted under the occurrence
/// contract, and a NEW timeline event is projected only for a claim with a
/// valid positive decision. With it off, the verifier's prompt, schema and
/// receipts are what they were before the rule and every promoted assertion
/// creates an event.
pub const EVENT_PROJECTION_REQUIRE_EVIDENCE_ENV: &str = "EVENT_PROJECTION_REQUIRE_EVIDENCE";

#[cfg(test)]
thread_local! {
    /// Test-only: the occurrence rule for the current thread, overriding the
    /// process environment, which tests cannot set safely.
    static OCCURRENCE_RULE_FOR_TEST: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

/// Test-only: turn the occurrence rule on or off for the current thread.
#[cfg(test)]
pub(crate) fn set_occurrence_rule_for_test(rule: Option<bool>) {
    OCCURRENCE_RULE_FOR_TEST.with(|cell| cell.set(rule));
}

/// Whether the occurrence rule is on for this process.
pub(crate) fn occurrence_rule_enabled() -> bool {
    #[cfg(test)]
    if let Some(rule) = OCCURRENCE_RULE_FOR_TEST.with(std::cell::Cell::get) {
        return rule;
    }
    occurrence_rule_from(
        std::env::var(EVENT_PROJECTION_REQUIRE_EVIDENCE_ENV)
            .ok()
            .as_deref(),
    )
}

/// Only an explicit positive value turns the rule on.
pub(crate) fn occurrence_rule_from(raw: Option<&str>) -> bool {
    raw.is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Bind the decisions of one verification call made WITHOUT the occurrence
/// contract (the rule is off): a receipt for every supported claim, exactly
/// as before the contract existed, with the verifier identity unmarked. If
/// the rule is turned on later, such receipts are earlier work.
pub(crate) fn apply_support_verdicts_before_occurrence_contract(
    assertions: &mut [RawAssertion],
    candidates: &[SupportCandidate],
    verdicts: &[SupportVerdict],
    model: &str,
) -> Result<(), PipelineError> {
    validate_support_response(&[model], candidates, verdicts.iter().map(|v| v.index))?;
    for verdict in verdicts {
        let assertion = assertions.get_mut(verdict.index).ok_or_else(|| {
            PipelineError::ValidationError("Support verifier returned an invalid index".into())
        })?;
        if verdict.supported {
            assertion.support_verification = Some(SupportVerification::bound(assertion, model));
        }
    }
    Ok(())
}

/// Bind the decisions of one verification call made under the occurrence
/// contract: a receipt for every supported claim, and beside it the
/// occurrence decision of the same call.
pub(crate) fn apply_occurrence_support_verdicts(
    assertions: &mut [RawAssertion],
    candidates: &[SupportCandidate],
    verdicts: &[OccurrenceSupportVerdict],
    model: &str,
    occurrence_identity: &str,
) -> Result<(), PipelineError> {
    validate_support_response(
        &[model, occurrence_identity],
        candidates,
        verdicts.iter().map(|v| v.index),
    )?;
    for verdict in verdicts {
        let assertion = assertions.get_mut(verdict.index).ok_or_else(|| {
            PipelineError::ValidationError("Support verifier returned an invalid index".into())
        })?;
        if verdict.supported {
            assertion.support_verification =
                Some(SupportVerification::verified_under_occurrence_contract(
                    assertion,
                    model,
                    occurrence_identity,
                    verdict.occurrence,
                ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use crate::extraction::AssertionValidator;
    use elephant_types::records::assertion::EvidenceSpan;
    use elephant_types::records::attribute::Literal;
    use elephant_types::{Link, RecordId, TableName};

    const QUOTE: &str = "The pump is not running.";

    fn boolean_claim() -> RawAssertion {
        RawAssertion {
            support_verification: None,
            subject_text: "The pump".into(),
            predicate_text: "is_running".into(),
            object_text: None,
            object_literal: Some(Literal::Boolean(false)),
            evidence_span: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                start: 0,
                end: u32::try_from(QUOTE.len()).unwrap(),
                quote_hash: AssertionValidator::hash_quote(QUOTE),
            },
            confidence: 0.9,
            quote: Some(QUOTE.into()),
            source_event_time: None,
            source_event_time_precision: None,
            event_title: None,
            temporal_scope: None,
            event_lineage_key: None,
            subject_entity_id: None,
            subject_entity_type: None,
            object_entity_id: None,
            object_entity_type: None,
            significance: None,
        }
    }

    #[test]
    fn temporal_scope_is_grounded_and_part_of_the_verified_claim() {
        use elephant_types::records::assertion::{TemporalKind, TemporalScope};
        let mut claim = boolean_claim();
        let original = support_input(&claim);
        assert!(original.get("temporal_scope").is_none());
        claim.temporal_scope = Some(TemporalScope {
            unconfirmed: None,
            kind: TemporalKind::TimeLimitedState,
            basis: QUOTE.into(),
            expected_end: Some("next week".into()),
        });
        assert!(support_candidates(std::slice::from_mut(&mut claim), QUOTE).is_empty());
        claim.temporal_scope.as_mut().unwrap().expected_end = None;
        let accepted = support_candidates(std::slice::from_mut(&mut claim), QUOTE);
        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0].claim["temporal_scope"]["basis"], QUOTE);
        assert_ne!(accepted[0].claim, original);
    }

    #[test]
    fn boolean_support_descriptor_distinguishes_typed_false_from_missing_and_nonboolean() {
        // Candidate construction does not infer support from any of these
        // values; only the independently returned verdict may issue a receipt.
        let cases = [
            (Some(Literal::Boolean(false)), Some(false)),
            (Some(Literal::Boolean(true)), Some(true)),
            (None, None),
            (Some(Literal::String("false".into())), None),
            (Some(Literal::Integer(0)), None),
            (Some(Literal::Float(0.0)), None),
            (Some(Literal::Json(Value::Null)), None),
            (Some(Literal::Json(Value::Bool(false))), None),
        ];
        for (literal, expected) in cases {
            let mut raw = boolean_claim();
            raw.object_literal = literal;
            let original = support_input(&raw);
            let candidates = support_candidates(std::slice::from_mut(&mut raw), QUOTE);
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].predicate_truth, expected);
            assert_eq!(candidates[0].claim, original);
            assert_eq!(candidates[0].quote, QUOTE);
            let wire = serde_json::to_value(&candidates[0]).unwrap();
            assert_eq!(
                wire.get("predicate_truth"),
                expected.map(Value::Bool).as_ref()
            );
            assert!(raw.validate_support().is_err());
        }
    }

    #[test]
    fn boolean_support_descriptor_preserves_a_negated_predicate_verbatim() {
        let mut raw = boolean_claim();
        raw.predicate_text = "is_not_running".into();
        let candidates = support_candidates(std::slice::from_mut(&mut raw), QUOTE);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].predicate_truth, Some(false));
        assert_eq!(candidates[0].claim["predicate"], "is_not_running");
        assert_eq!(
            candidates[0].claim["literal"],
            json!({"type":"boolean","value":false})
        );
        // The descriptor never strips predicate negation or infers that this
        // double-negative proposition is supported by a negative quotation.
        assert!(raw.validate_support().is_err());
    }

    #[test]
    fn incomplete_support_is_distinct_from_missing_identity() {
        let mut assertions = [boolean_claim()];
        let candidates = support_candidates(&mut assertions, QUOTE);
        assert!(matches!(
            apply_support_verdicts(&mut assertions, &candidates, &[], "fixture"),
            Err(PipelineError::ExtractionFailure {
                code: "extraction_output_invalid",
                ..
            })
        ));
        assert!(matches!(
            apply_support_verdicts(&mut assertions, &candidates, &[], ""),
            Err(PipelineError::ValidationError(_))
        ));
    }

    #[test]
    fn boolean_support_negative_verdict_remains_authoritative() {
        let denied = boolean_claim();
        let mut affirmed = denied.clone();
        affirmed.object_literal = Some(Literal::Boolean(true));
        let mut assertions = [affirmed, denied];
        for assertion in &mut assertions {
            assertion.support_verification =
                Some(SupportVerification::verified(assertion, "old-fixture"));
        }
        let candidates = support_candidates(&mut assertions, QUOTE);
        assert_eq!(candidates.len(), 2);
        assert!(assertions
            .iter()
            .all(|raw| raw.support_verification.is_none()));
        // Fixed, independently authored fixture decisions for an explicitly
        // negative quotation. Opposite literals and reversed response order
        // cannot confuse claim truth with support truth or candidate identity.
        apply_support_verdicts(
            &mut assertions,
            &candidates,
            &[
                SupportVerdict {
                    index: 1,
                    supported: true,
                },
                SupportVerdict {
                    index: 0,
                    supported: false,
                },
            ],
            "pump-fixture-v1",
        )
        .unwrap();
        assert!(assertions[0].validate_support().is_err());
        assert!(assertions[1].validate_support().is_ok());

        // Even an explicit denial and an earlier successful receipt cannot
        // override a later negative support decision for the false claim.
        let raw = &mut assertions[1];
        let candidates = support_candidates(std::slice::from_mut(raw), QUOTE);
        apply_support_verdicts(
            std::slice::from_mut(raw),
            &candidates,
            &[SupportVerdict {
                index: 0,
                supported: false,
            }],
            "pump-fixture-v2",
        )
        .unwrap();
        assert!(raw.support_verification.is_none());
        assert!(raw.validate_support().is_err());
    }

    #[test]
    fn boolean_support_receipt_rejects_changed_truth_type_predicate_and_revision() {
        let raw = boolean_claim();
        let receipt = SupportVerification::verified(&raw, "pump-fixture-v1");
        assert!(receipt.validate(&raw).is_ok());
        for literal in [Literal::Boolean(true), Literal::String("false".into())] {
            let mut changed = raw.clone();
            changed.object_literal = Some(literal);
            assert!(receipt.validate(&changed).is_err());
        }
        let mut changed = raw.clone();
        changed.predicate_text = "is_not_running".into();
        assert!(receipt.validate(&changed).is_err());
        let mut changed = raw.clone();
        changed.evidence_span.revision = Link::new(RecordId::new_v4(TableName::DocRevision));
        assert!(receipt.validate(&changed).is_err());
        assert_ne!(
            receipt,
            SupportVerification::verified(&raw, "pump-fixture-v2")
        );
    }

    #[test]
    fn boolean_support_descriptor_never_bypasses_exact_quote_validation() {
        let mut raw = boolean_claim();
        raw.support_verification = Some(SupportVerification::verified(&raw, "pump-fixture-v1"));
        raw.evidence_span.quote_hash = AssertionValidator::hash_quote("The pump is running.");
        assert!(support_candidates(std::slice::from_mut(&mut raw), QUOTE).is_empty());
        assert!(raw.support_verification.is_none());
        assert!(raw.validate_support().is_err());
    }
}
