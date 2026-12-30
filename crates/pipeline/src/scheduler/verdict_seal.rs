//! The sealed reference for a verified extraction.
//!
//! A staged extraction artifact carries its assertions, their receipts and
//! the verdict records of the proposal in ONE payload. Anything inside that
//! payload can be edited together, so the payload cannot vouch for itself.
//! The work run that produces the artifact is the independent reference. It
//! holds two things, both outside the payload:
//!
//! - the FORMAT of the attempt, written before the extractor is dispatched:
//!   the frozen verification settings ([`VerificationSnapshot`]) when they
//!   select the sealed format. A run without it is earlier work or an
//!   attempt with every setting at its default; only such a run's artifacts
//!   are read as before.
//! - one SEAL per artifact, committed with the artifact: the outcome
//!   the verifier's complete verdicts call for. It names the revision and
//!   node, a digest of the verdict records, the ordered accepted subset of
//!   the proposal, whether the staged rows are that accepted set or a
//!   rejected proposal that may enter one repair, and for every staged row
//!   its position in the proposal and a digest of the complete row (claim,
//!   evidence span and quote hash, support receipt, occurrence decision).
//!
//! Before an artifact can be published, at first validation, whenever a
//! previously validated artifact is resumed and again at the final bundle
//! comparison before a new commit, the staged payload must agree with its
//! seal exactly. A disagreement, a missing required seal and unreadable
//! provenance are integrity failures: the artifact is refused as a whole.
//! It is never repaired, trimmed to the claims that still check out, or
//! validated by its receipts alone. The settings used for publication are
//! the sealed ones, never those of the publishing process.

use elephant_storage::work_run_repository::WorkRunRepository;
use elephant_storage::{Repository, StorageClient};
use elephant_types::records::work::{WorkArtifact, WorkRun};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::extraction_work_kinds::{
    ExtractionArtifactData, SerializedRawAssertion, CLAIM_VERDICTS_ARTIFACT_KEY,
};
use crate::error::PipelineError;
use crate::extraction::{
    ClaimDisposition, ClaimVerdictRecord, VerificationSnapshot, CLAIM_VERDICT_CONTRACT,
};

/// Key of the work run's custom metrics under which seals are kept, one per
/// artifact id (`extraction_verdict_seals`). The store treats every entry
/// as write-once: no run update can replace or lose it.
pub const VERDICT_SEALS_KEY: &str =
    elephant_storage::work_run_repository::WRITE_ONCE_RUN_METRIC_MAPS[0];

/// Key of the work run's custom metrics under which the frozen verification
/// settings of an attempt in the sealed format are kept
/// (`extraction_verification_format`). Write-once in the store.
pub const VERIFICATION_FORMAT_KEY: &str =
    elephant_storage::work_run_repository::WRITE_ONCE_RUN_METRICS[0];

/// Version of the seal.
pub const VERDICT_SEAL_CONTRACT: &str = "extraction-verdict-seal-v1";

/// Prefix of every integrity failure, so it can be told apart from an
/// ordinary validation error and from a grounding outcome.
pub const INTEGRITY_FAILURE_PREFIX: &str = "extraction_integrity:";

/// What the staged rows of a sealed artifact are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SealedOutcome {
    /// Exactly the claims the verifier accepted, in proposal order. The
    /// artifact may be published.
    Accepted,
    /// The whole proposal, of which the verifier did not accept every
    /// claim. It can never be published; it is the trusted input of the one
    /// repair.
    RejectedProposal,
}

/// One staged row as sealed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedClaim {
    /// Position of the claim in the extractor's proposal.
    pub proposal_index: usize,
    /// SHA-256 over the canonical form of the complete staged row: the
    /// claim with its literal, types, entity ids, event time and title, the
    /// evidence span and quote hash, the support receipt and the occurrence
    /// decision.
    pub row_sha256: String,
    /// Fingerprint of the row's support receipt; `None` when it holds none.
    pub receipt: Option<String>,
    /// SHA-256 over the canonical form of the row's serialized occurrence
    /// decision, which is stored beside the receipt; `None` when it has none.
    pub occurrence_sha256: Option<String>,
}

/// One correlated verifier request of the verification, as sealed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedRequest {
    /// The opaque id generated before dispatch and echoed by the response.
    pub id: String,
    /// Position of the batch in the verification, from 0.
    pub batch: usize,
    /// The binding of the id to its request (run, revision, node, repair
    /// flag, batch, prompt, exact input, evidence digest, effective
    /// settings), as recorded.
    pub request_sha256: String,
    /// The evidence context IN EFFECT for the batch (`quote` or
    /// `document`). The configured one is in [`VerdictSeal::settings`]; a
    /// configured `document` run can narrow to `quote`.
    pub evidence_context: String,
    /// The node's byte window in the text shown to the verifier, if any.
    pub selected_window: Option<[usize; 2]>,
    /// The proposal positions the response to this request decided.
    pub decided: Vec<usize>,
}

/// What the producer sealed about one staged extraction artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerdictSeal {
    /// [`VERDICT_SEAL_CONTRACT`].
    pub contract: String,
    /// Revision the proposal was verified against.
    pub revision_id: String,
    /// Node the proposal was verified against.
    pub node_id: String,
    /// The frozen settings of the attempt. Publication uses these.
    pub settings: VerificationSnapshot,
    /// SHA-256 over the canonical form of the staged verdict records.
    pub records_sha256: String,
    /// Number of claims in the verified proposal.
    pub proposed: usize,
    /// The proposal positions the verifier accepted, in order, derived from
    /// the complete verdicts.
    pub accepted: Vec<usize>,
    /// Whether the proposal answers a repair request. With the frozen
    /// policy and the complete verdicts it determines which rows must be
    /// staged.
    pub repair: bool,
    /// What the staged rows are.
    pub outcome: SealedOutcome,
    /// The staged rows, in staged order.
    pub staged: Vec<SealedClaim>,
    /// Identity of the verification, as recorded in the verdict records.
    pub verifier: Option<String>,
    /// The correlated verifier requests whose responses decided the
    /// proposal, in batch order, with the positions each one decided.
    pub requests: Vec<SealedRequest>,
}

/// SHA-256 over a canonical rendering of `value`: object keys sorted, no
/// insignificant whitespace, every number written losslessly. Independent
/// of the key order a store returns. Nothing is rounded: a factual value
/// that differs in its last digit has another digest.
#[must_use]
pub fn canonical_sha256(value: &Value) -> String {
    fn write(value: &Value, out: &mut String) {
        match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (position, key) in keys.into_iter().enumerate() {
                    if position > 0 {
                        out.push(',');
                    }
                    out.push_str(&Value::String(key.clone()).to_string());
                    out.push(':');
                    write(&map[key], out);
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for (position, item) in items.iter().enumerate() {
                    if position > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            // Numbers are written losslessly. An integer is its decimal
            // digits. Any other number is the shortest decimal text that
            // reads back as exactly the same 64-bit float, so two different
            // floats never share a rendering and one float has only one.
            other => out.push_str(&other.to_string()),
        }
    }
    let mut canonical = String::new();
    write(value, &mut canonical);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

fn row_sha256(assertion: &SerializedRawAssertion) -> Result<String, String> {
    serde_json::to_value(assertion)
        .map(|value| canonical_sha256(&value))
        .map_err(|_| "a staged row cannot be encoded".to_string())
}

fn occurrence_sha256(assertion: &SerializedRawAssertion) -> Option<String> {
    assertion
        .occurrence_verification
        .as_ref()
        .and_then(|decision| serde_json::to_value(decision).ok())
        .map(|value| canonical_sha256(&value))
}

/// Whether a staged row is not the proposed claim of `record` as the
/// verifier was asked about it.
///
/// Compared with the snapshot of the proposal: subject, predicate, object
/// and literal; the entity types and entity ids; the event time, its
/// precision and the event title; confidence and significance. All of them
/// are part of the verified claim (the receipt binds them), and two rows can
/// share triple and quote and differ only there. For a claim that was asked
/// about, also the evidence span and quote shown.
fn claim_mismatch(record: &ClaimVerdictRecord, assertion: &SerializedRawAssertion) -> bool {
    let recorded = |key: &str| record.claim.get(key).unwrap_or(&Value::Null);
    let staged = |value: Result<Value, serde_json::Error>| value.unwrap_or(Value::Null);
    let same_claim = [
        (
            "subject",
            staged(serde_json::to_value(&assertion.subject_text)),
        ),
        (
            "predicate",
            staged(serde_json::to_value(&assertion.predicate_text)),
        ),
        (
            "object",
            staged(serde_json::to_value(&assertion.object_text)),
        ),
        (
            "literal",
            staged(serde_json::to_value(&assertion.typed_object_literal)),
        ),
        (
            "subject_type",
            staged(serde_json::to_value(&assertion.subject_entity_type)),
        ),
        (
            "object_type",
            staged(serde_json::to_value(&assertion.object_entity_type)),
        ),
        (
            "subject_entity",
            staged(serde_json::to_value(&assertion.subject_entity_id)),
        ),
        (
            "object_entity",
            staged(serde_json::to_value(&assertion.object_entity_id)),
        ),
        (
            "event_time",
            staged(serde_json::to_value(assertion.source_event_time)),
        ),
        (
            "event_precision",
            staged(serde_json::to_value(assertion.source_event_time_precision)),
        ),
        (
            "event_title",
            staged(serde_json::to_value(&assertion.event_title)),
        ),
        (
            "confidence",
            staged(serde_json::to_value(assertion.confidence)),
        ),
        (
            "temporal_scope",
            staged(serde_json::to_value(&assertion.temporal_scope)),
        ),
        (
            "significance",
            staged(serde_json::to_value(&assertion.significance)),
        ),
    ]
    .iter()
    .all(|(key, value)| recorded(key) == value);
    let same_evidence = record.evidence_shown.as_ref().is_none_or(|shown| {
        shown.start == assertion.evidence_start
            && shown.end == assertion.evidence_end
            && Some(shown.quote_sha256.as_str()) == assertion.quote_hash.as_deref()
    });
    !(same_claim && same_evidence)
}

/// Why the occurrence decision a staged row carries is not the one the
/// verifier gave under the frozen settings, if it is not.
///
/// The row's decision is read the way publication reads it: validated
/// against the row's own receipt. With the occurrence rule on, an accepted
/// claim carries exactly the verifier's decision, and none when the
/// verifier gave none. With the rule off the verifier was not asked: the
/// record holds no decision and the receipt is not one of the occurrence
/// contract. A claim that was not accepted carries no decision at all.
fn occurrence_disagreement(
    record: &ClaimVerdictRecord,
    assertion: &SerializedRawAssertion,
    settings: &VerificationSnapshot,
    revision_id: &str,
    node_id: &str,
) -> Option<&'static str> {
    use crate::extraction::OccurrenceEvidence;
    if record.disposition != ClaimDisposition::Accepted {
        return assertion
            .occurrence_verification
            .is_some()
            .then_some("a claim the verifier did not accept carries an occurrence decision");
    }
    let (Ok(revision), Ok(node)) = (revision_id.parse::<RecordId>(), node_id.parse::<RecordId>())
    else {
        return Some("the verified revision or node cannot be read");
    };
    let Ok(raw) = assertion.to_raw(&revision, &node) else {
        return Some("an accepted claim cannot be read with its evidence");
    };
    let expected = if settings.occurrence_rule {
        match record.occurrence {
            Some(true) => OccurrenceEvidence::Occurrence,
            Some(false) => OccurrenceEvidence::NotAnOccurrence,
            None => OccurrenceEvidence::MissingDecision,
        }
    } else {
        if record.occurrence.is_some() {
            return Some("an occurrence decision is recorded although the rule was off");
        }
        OccurrenceEvidence::LegacyContract
    };
    (raw.occurrence_evidence() != expected)
        .then_some("a staged claim does not carry the occurrence decision the verifier gave")
}

/// The proposal positions the verifier accepted, in order.
fn accepted_indices(records: &[ClaimVerdictRecord]) -> Vec<usize> {
    records
        .iter()
        .filter(|record| record.disposition == ClaimDisposition::Accepted)
        .map(|record| record.proposal_index)
        .collect()
}

fn records_malformed(records: &[ClaimVerdictRecord]) -> bool {
    records.iter().enumerate().any(|(index, record)| {
        record.contract != CLAIM_VERDICT_CONTRACT || record.proposal_index != index
    })
}

/// The correlated requests of a verification, from its records.
///
/// Under the sealed format every verdict is the response to a correlated
/// request: a record with a verdict names its request, a record without one
/// names none, a request id belongs to one batch with one binding, and the
/// batches are numbered from 0 in the order they decide the proposal.
fn sealed_requests(records: &[ClaimVerdictRecord]) -> Result<Vec<SealedRequest>, String> {
    let mut requests: Vec<SealedRequest> = Vec::new();
    for record in records {
        let Some(request) = &record.verification_request else {
            if record.supported.is_some() {
                return Err("a verdict names no correlated verifier request".into());
            }
            continue;
        };
        if record.supported.is_none() {
            return Err("a claim without a verdict names a verifier request".into());
        }
        match requests.iter_mut().find(|known| known.id == request.id) {
            Some(known) => {
                if known.batch != request.batch
                    || known.request_sha256 != request.request_sha256
                    || known.evidence_context != request.evidence_context
                    || known.selected_window != request.selected_window
                {
                    return Err("one request id is recorded with two bindings".into());
                }
                known.decided.push(record.proposal_index);
            }
            None => {
                if request.batch != requests.len() {
                    return Err("the verifier requests are not in batch order".into());
                }
                requests.push(SealedRequest {
                    id: request.id.clone(),
                    batch: request.batch,
                    request_sha256: request.request_sha256.clone(),
                    evidence_context: request.evidence_context.clone(),
                    selected_window: request.selected_window,
                    decided: vec![record.proposal_index],
                });
            }
        }
    }
    Ok(requests)
}

/// The rows the frozen policy requires to be staged for these verdicts in
/// this phase, and what they are.
fn required_outcome(
    records: &[ClaimVerdictRecord],
    settings: &VerificationSnapshot,
    repair: bool,
) -> (Vec<usize>, SealedOutcome) {
    let required = crate::extraction::unsupported_claims::required_positions(
        records,
        settings.policy(),
        repair,
    );
    let outcome = if required == accepted_indices(records) {
        SealedOutcome::Accepted
    } else {
        SealedOutcome::RejectedProposal
    };
    (required, outcome)
}

/// Build the seal of an extraction about to be staged.
///
/// The permissible outcome is derived first, from the frozen policy, the
/// phase (`repair`: the proposal answers a repair request) and the
/// verifier's complete verdicts (`records`), never from the rows about to
/// be staged: [`required_positions`] says which proposal positions must be
/// staged, and the outcome is `accepted` when those are exactly the claims
/// the records accept, otherwise a rejected proposal kept whole for the one
/// repair. Only then is `kept`, the producer's statement of which proposal
/// position each staged row is, compared with it; a producer cannot choose
/// between the two. Each row must be the claim at its position as the
/// verifier was asked about it.
///
/// # Errors
///
/// `PipelineError::ValidationError` when the staged rows are neither of the
/// two, or a row is not the recorded claim, or a receipt sits on a claim the
/// records do not accept.
pub(crate) fn build_seal(
    revision_id: &RecordId,
    node_id: &RecordId,
    records: &[ClaimVerdictRecord],
    assertions: &[SerializedRawAssertion],
    kept: &[usize],
    repair: bool,
    settings: &VerificationSnapshot,
) -> Result<VerdictSeal, PipelineError> {
    let refuse = |reason: &str| {
        PipelineError::ValidationError(format!(
            "The extraction to stage is not the outcome of its verification: {reason}"
        ))
    };
    if records_malformed(records) {
        return Err(refuse("the verdict records are out of order"));
    }
    let requests = sealed_requests(records).map_err(|reason| refuse(&reason))?;
    let accepted = accepted_indices(records);
    let (required, outcome) = required_outcome(records, settings, repair);
    if kept != required.as_slice() {
        return Err(refuse(
            "the staged rows are not the ones the frozen policy requires for these verdicts",
        ));
    }
    if kept.len() != assertions.len() {
        return Err(refuse("a staged row has no position in the proposal"));
    }
    let mut staged = Vec::with_capacity(assertions.len());
    for (index, assertion) in kept.iter().zip(assertions) {
        let record = &records[*index];
        if claim_mismatch(record, assertion) {
            return Err(refuse("a staged row is not the claim at its position"));
        }
        let accepted_claim = record.disposition == ClaimDisposition::Accepted;
        if assertion.support_verification.is_some() != accepted_claim {
            return Err(refuse("a receipt and the verdict of its claim disagree"));
        }
        // The decision the row carries is the verifier's, under the frozen
        // setting, before anything is sealed.
        if let Some(reason) = occurrence_disagreement(
            record,
            assertion,
            settings,
            &revision_id.to_string(),
            &node_id.to_string(),
        ) {
            return Err(refuse(reason));
        }
        staged.push(SealedClaim {
            proposal_index: *index,
            row_sha256: row_sha256(assertion).map_err(|reason| refuse(&reason))?,
            receipt: assertion
                .support_verification
                .as_ref()
                .map(|receipt| receipt.fingerprint().to_string()),
            occurrence_sha256: occurrence_sha256(assertion),
        });
    }
    let records_value = serde_json::to_value(records)
        .map_err(|error| PipelineError::ValidationError(error.to_string()))?;
    Ok(VerdictSeal {
        contract: VERDICT_SEAL_CONTRACT.to_string(),
        revision_id: revision_id.to_string(),
        node_id: node_id.to_string(),
        settings: settings.clone(),
        records_sha256: canonical_sha256(&records_value),
        proposed: records.len(),
        accepted,
        repair,
        outcome,
        staged,
        verifier: records.iter().find_map(|record| record.verifier.clone()),
        requests,
    })
}

/// Freeze `settings` as the format of the attempt `work_run_id`, before its
/// extractor is dispatched, and return the settings the attempt runs under.
///
/// A run that already froze its format keeps it: the frozen settings are
/// returned and `settings` is ignored. Settings that do not select the
/// sealed format write nothing.
///
/// # Errors
///
/// Storage errors; `PipelineError::ValidationError` when the run is missing
/// or its frozen format is unreadable.
pub(crate) async fn freeze_format(
    storage: &StorageClient,
    space_id: &str,
    work_run_id: &RecordId,
    settings: VerificationSnapshot,
) -> Result<VerificationSnapshot, PipelineError> {
    let repo = WorkRunRepository::new(storage.clone());
    let mut run = repo
        .get(space_id, work_run_id)
        .await
        .map_err(PipelineError::StorageError)?
        .ok_or_else(|| {
            PipelineError::ValidationError("Extraction run to freeze is missing".into())
        })?;
    if let Some(frozen) = frozen_format(&run).map_err(integrity_error)? {
        return Ok(frozen);
    }
    if !settings.sealed_format() {
        return Ok(settings);
    }
    run.metrics.custom.insert(
        VERIFICATION_FORMAT_KEY.to_string(),
        serde_json::to_value(&settings)
            .map_err(|error| PipelineError::ValidationError(error.to_string()))?,
    );
    repo.update(space_id, work_run_id, run)
        .await
        .map_err(PipelineError::from)?;
    Ok(settings)
}

/// The verification settings the attempt `work_run_id` runs under, frozen
/// in the run when they select the sealed format.
///
/// - A run that already froze its format keeps it.
/// - An attempt that follows a rejected proposal of the same work item (the
///   one repair) runs under the settings of the attempt that produced that
///   proposal, whatever the process settings are now.
/// - Any other attempt freezes the settings of this process.
///
/// # Errors
///
/// Storage and configuration errors; an integrity failure when a frozen
/// format is unreadable.
pub(crate) async fn attempt_settings(
    storage: &StorageClient,
    space_id: &str,
    work_run_id: &RecordId,
) -> Result<VerificationSnapshot, PipelineError> {
    let repo = WorkRunRepository::new(storage.clone());
    let run = repo
        .get(space_id, work_run_id)
        .await
        .map_err(PipelineError::StorageError)?
        .ok_or_else(|| {
            PipelineError::ValidationError("Extraction run to freeze is missing".into())
        })?;
    if let Some(frozen) = frozen_format(&run).map_err(integrity_error)? {
        return Ok(frozen);
    }
    let process = VerificationSnapshot::from_env()?;
    let mut origin: Option<WorkRun> = None;
    for earlier in repo
        .find_by_work_item(run.work_item.id())
        .await
        .map_err(PipelineError::StorageError)?
    {
        if earlier.base.id != run.base.id
            && earlier.base.space_id == space_id
            && earlier
                .metrics
                .custom
                .contains_key(super::extraction_repair::REJECTION_KEY)
            && origin
                .as_ref()
                .is_none_or(|latest| earlier.started_at > latest.started_at)
        {
            origin = Some(earlier);
        }
    }
    let settings = match origin {
        None => process,
        Some(origin) => match frozen_format(&origin).map_err(integrity_error)? {
            Some(frozen) => frozen,
            // The rejected proposal was produced with every setting at its
            // default: so is its repair.
            None => VerificationSnapshot::new(
                crate::extraction::SupportEvidenceContext::Quote,
                crate::extraction::UnsupportedClaims::Reject,
                false,
                process.local_timezone,
            ),
        },
    };
    freeze_format(storage, space_id, work_run_id, settings).await
}

/// The format a run froze, if any.
pub(crate) fn frozen_format(run: &WorkRun) -> Result<Option<VerificationSnapshot>, String> {
    let Some(value) = run.metrics.custom.get(VERIFICATION_FORMAT_KEY) else {
        return Ok(None);
    };
    let frozen: VerificationSnapshot = serde_json::from_value(value.clone())
        .map_err(|_| "the run's frozen verification format is unreadable".to_string())?;
    if !frozen.is_known_version() || !frozen.sealed_format() {
        return Err("the run's frozen verification format is not one this build seals".into());
    }
    Ok(Some(frozen))
}

/// Create the staged `artifact` and commit `seal` for it in the work run
/// that produces it, as one storage transaction
/// ([`WorkRunRepository::create_sealed_artifact`]). Nothing else adds a
/// seal: run updates and the success settlement carry stored seals forward
/// and refuse an addition or a replacement.
///
/// - No seal for the artifact: the seal and the artifact are stored
///   together; if either cannot be stored, neither is.
/// - The identical seal with its artifact is already stored (the same
///   operation retried): nothing is written.
/// - A different seal, a seal without its artifact, or the artifact without
///   a seal: refused, nothing changes.
///
/// Crash recovery: the pair is atomic, so no recovery path exists. An
/// interrupted producer leaves either the artifact with its seal, which the
/// producer replays without verifying again, or neither, which is an
/// ordinary retry. A failure after verification therefore cannot leave a
/// seal that ends the attempt and discards the verified proposal, and a
/// seal never exists without its artifact to vouch for a later candidate.
///
/// # Errors
///
/// `PipelineError::ValidationError` when the run is missing or has not
/// frozen the seal's settings as its format; an integrity failure
/// ([`INTEGRITY_FAILURE_PREFIX`], terminal, neither retried nor repaired)
/// when the run cannot seal this artifact; storage errors otherwise.
pub(crate) async fn write_sealed_artifact(
    storage: &StorageClient,
    space_id: &str,
    work_run_id: &RecordId,
    artifact: WorkArtifact,
    seal: &VerdictSeal,
) -> Result<(), PipelineError> {
    let repo = WorkRunRepository::new(storage.clone());
    let run = repo
        .get(space_id, work_run_id)
        .await
        .map_err(PipelineError::StorageError)?
        .ok_or_else(|| {
            PipelineError::ValidationError("Extraction run to seal is missing".into())
        })?;
    // The format is write-once in the store: what is read here stays.
    if frozen_format(&run).map_err(integrity_error)?.as_ref() != Some(&seal.settings) {
        return Err(PipelineError::ValidationError(
            "Extraction run did not freeze the settings of the seal before dispatch".into(),
        ));
    }
    let value = serde_json::to_value(seal)
        .map_err(|error| PipelineError::ValidationError(error.to_string()))?;
    match repo
        .create_sealed_artifact(space_id, work_run_id, artifact, value)
        .await
    {
        Ok(_) => Ok(()),
        Err(elephant_storage::StorageError::DataIntegrityError(code)) => Err(integrity_error(
            format!("the producing run cannot seal this artifact ({code})"),
        )),
        Err(error) => Err(PipelineError::StorageError(error)),
    }
}

/// Test fixture: a run that holds `seal` for `artifact_id` while no artifact
/// is stored under that id, so that a test can judge payloads it holds in
/// memory or stages itself against the seal. The product cannot reach this
/// state ([`write_sealed_artifact`] stores both or neither); the fixture
/// commits the pair with a placeholder artifact and removes the placeholder.
/// Sealing the same value again is a no-op, a different one is refused.
#[cfg(test)]
pub(crate) async fn write_seal(
    storage: &StorageClient,
    space_id: &str,
    work_run_id: &RecordId,
    artifact_id: &RecordId,
    seal: &VerdictSeal,
) -> Result<(), PipelineError> {
    use elephant_types::records::base::BaseFields;
    let run = WorkRunRepository::new(storage.clone())
        .get(space_id, work_run_id)
        .await
        .map_err(PipelineError::StorageError)?;
    let value = serde_json::to_value(seal)
        .map_err(|error| PipelineError::ValidationError(error.to_string()))?;
    let existing = run
        .as_ref()
        .and_then(|run| run.metrics.custom.get(VERDICT_SEALS_KEY))
        .and_then(|seals| seals.get(artifact_id.to_string()));
    match existing {
        Some(existing) if existing == &value => return Ok(()),
        Some(_) => {
            return Err(PipelineError::ValidationError(
                "Extraction run already seals a different proposal for this artifact".into(),
            ))
        }
        None => {}
    }
    let placeholder = WorkArtifact {
        base: BaseFields::new(artifact_id.clone(), space_id.into(), "test".into()),
        work_run: elephant_types::Link::new(work_run_id.clone()),
        artifact_type: super::extraction_work_kinds::KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE.into(),
        data: serde_json::json!({}),
        status: elephant_types::records::work::ArtifactStatus::Draft,
        validation_errors: None,
        validated_at: None,
        committed_at: None,
    };
    write_sealed_artifact(storage, space_id, work_run_id, placeholder, seal).await?;
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| {
                tx.hard_delete::<WorkArtifact>(space_id, artifact_id)?;
                Ok(())
            })
            .await
            .map_err(PipelineError::StorageError)?;
    } else {
        storage
            .query_bind_checked(
                "DELETE $id;",
                elephant_storage::bindings! {
                    "id" => elephant_storage::surreal::thing_from_record_id(artifact_id),
                },
            )
            .await
            .map_err(PipelineError::StorageError)?;
    }
    Ok(())
}

/// What the producing run says about a staged extraction artifact that
/// agrees with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Provenance {
    /// The run froze no format and sealed nothing: earlier work, or an
    /// attempt with every verification setting at its default. The artifact
    /// is read as before.
    Unsealed,
    /// The artifact is exactly what its run sealed.
    Sealed(Box<VerdictSeal>),
}

impl Provenance {
    /// Whether the artifact is a rejected proposal kept for the one repair.
    pub(crate) fn is_rejected_proposal(&self) -> bool {
        matches!(self, Self::Sealed(seal) if seal.outcome == SealedOutcome::RejectedProposal)
    }
}

/// An integrity failure as the error every caller returns for it.
pub(crate) fn integrity_error(reason: String) -> PipelineError {
    PipelineError::ValidationError(format!("{INTEGRITY_FAILURE_PREFIX} {reason}"))
}

/// Whether the store refused a work run update because it would add or
/// change a verdict seal or change the frozen verification format.
#[must_use]
pub fn is_write_once_refusal(error: &elephant_storage::StorageError) -> bool {
    matches!(error, elephant_storage::StorageError::Conflict(code)
        if code == elephant_storage::work_run_repository::WRITE_ONCE_CONFLICT)
}

/// Whether `error` is an integrity failure.
#[must_use]
pub fn is_integrity_failure(error: &PipelineError) -> bool {
    matches!(error, PipelineError::ValidationError(message)
        if message.starts_with(INTEGRITY_FAILURE_PREFIX))
}

/// Resolve the producing run of a staged extraction artifact and compare
/// the artifact with what that run froze and sealed.
///
/// The inner `Err` is the reason for an integrity failure: the run is
/// missing or belongs to another space, its format or seals are unreadable,
/// a seal its format requires is missing, or the payload disagrees with the
/// seal.
///
/// # Errors
///
/// Storage errors only.
pub(crate) async fn provenance(
    storage: &StorageClient,
    space_id: &str,
    artifact: &WorkArtifact,
) -> Result<Result<Provenance, String>, PipelineError> {
    let run = WorkRunRepository::new(storage.clone())
        .get(space_id, artifact.work_run.id())
        .await
        .map_err(PipelineError::StorageError)?;
    Ok(run_provenance(run.as_ref(), space_id, artifact))
}

fn run_provenance(
    run: Option<&WorkRun>,
    space_id: &str,
    artifact: &WorkArtifact,
) -> Result<Provenance, String> {
    let staged_records = artifact
        .data
        .get(CLAIM_VERDICTS_ARTIFACT_KEY)
        .filter(|records| !records.is_null());
    let Some(run) = run else {
        return Err("the producing run of the artifact cannot be found".into());
    };
    if run.base.space_id != space_id || artifact.base.space_id != space_id {
        return Err("the producing run belongs to another space".into());
    }
    let format = frozen_format(run)?;
    let sealed = match run.metrics.custom.get(VERDICT_SEALS_KEY) {
        None => None,
        Some(Value::Object(seals)) => seals.get(&artifact.base.id.to_string()),
        Some(_) => return Err("the run's verdict seals are unreadable".into()),
    };
    let Some(sealed) = sealed else {
        if staged_records.is_some() {
            return Err("verdict records are present but the producing run sealed none".into());
        }
        return match format {
            // Nothing frozen, nothing sealed, no records: unsealed work.
            None => Ok(Provenance::Unsealed),
            // A node this run withheld publishes no claim and has no
            // verified proposal of its own to seal.
            Some(_) if is_withheld_marker(artifact) => Ok(Provenance::Unsealed),
            Some(_) => Err("the run requires a seal and holds none for the artifact".into()),
        };
    };
    let Some(format) = format else {
        return Err("the run holds a seal without a frozen verification format".into());
    };
    let seal: VerdictSeal = serde_json::from_value(sealed.clone())
        .map_err(|_| "the run's verdict seal is unreadable".to_string())?;
    if seal.contract != VERDICT_SEAL_CONTRACT {
        return Err("the run's verdict seal has an unknown contract".into());
    }
    if seal.settings != format {
        return Err("the seal was not made under the run's frozen settings".into());
    }
    let Ok(payload) = serde_json::from_value::<ExtractionArtifactData>(artifact.data.clone())
    else {
        return Err("the staged payload is unreadable".into());
    };
    if payload.revision_id != seal.revision_id || payload.node_id != seal.node_id {
        return Err("the staged payload names another revision or node than was verified".into());
    }
    let Some(staged_records) = staged_records else {
        return Err("the run requires verdict records and the staged payload has none".into());
    };
    if canonical_sha256(staged_records) != seal.records_sha256 {
        return Err("the staged verdict records differ from the sealed ones".into());
    }
    let Ok(records) = serde_json::from_value::<Vec<ClaimVerdictRecord>>(staged_records.clone())
    else {
        return Err("the staged verdict records are unreadable".into());
    };
    if records_malformed(&records) || records.len() != seal.proposed {
        return Err("the verdict records have an unknown contract, order or count".into());
    }
    // Every verdict is the response to the request sealed for it.
    if sealed_requests(&records)? != seal.requests {
        return Err("the verifier requests of the records are not the sealed ones".into());
    }
    // The expected outcome is re-derived from the complete verdicts.
    let accepted = accepted_indices(&records);
    if accepted != seal.accepted {
        return Err("the accepted claims of the records are not the sealed ones".into());
    }
    // Which rows must be staged, and what they are, follows from the
    // frozen policy, the phase and the verdicts; the seal agrees or fails.
    let (expected, outcome) = required_outcome(&records, &seal.settings, seal.repair);
    if outcome != seal.outcome {
        return Err("the sealed outcome is not the one the frozen policy requires".into());
    }
    let sealed_positions: Vec<usize> = seal
        .staged
        .iter()
        .map(|claim| claim.proposal_index)
        .collect();
    if sealed_positions != expected || payload.assertions.len() != expected.len() {
        return Err("the staged claims are not the sealed set".into());
    }
    for (assertion, sealed_claim) in payload.assertions.iter().zip(&seal.staged) {
        let record = &records[sealed_claim.proposal_index];
        if claim_mismatch(record, assertion) {
            return Err("a staged claim is not the sealed claim at its position".into());
        }
        let receipt = assertion.support_verification.as_ref();
        if receipt.map(|receipt| receipt.fingerprint()) != sealed_claim.receipt.as_deref() {
            return Err("a staged claim does not hold the sealed receipt".into());
        }
        if let Some(receipt) = receipt {
            if record.disposition != ClaimDisposition::Accepted || record.supported != Some(true) {
                return Err("a receipt sits on a claim the verifier did not accept".into());
            }
            if record.verifier.as_deref() != Some(receipt.verifier_identity())
                || record.verifier != seal.verifier
            {
                return Err("a receipt names another verification than was sealed".into());
            }
        }
        if occurrence_sha256(assertion) != sealed_claim.occurrence_sha256 {
            return Err("a staged claim does not hold the sealed occurrence decision".into());
        }
        if row_sha256(assertion)? != sealed_claim.row_sha256 {
            return Err("a staged claim differs from the sealed row".into());
        }
        if let Some(reason) = occurrence_disagreement(
            record,
            assertion,
            &seal.settings,
            &seal.revision_id,
            &seal.node_id,
        ) {
            return Err(reason.into());
        }
    }
    Ok(Provenance::Sealed(Box::new(seal)))
}

/// Whether the artifact is the marker of a withheld node: no claims and no
/// records, only the statement that the node publishes nothing.
fn is_withheld_marker(artifact: &WorkArtifact) -> bool {
    serde_json::from_value::<ExtractionArtifactData>(artifact.data.clone())
        .is_ok_and(|payload| payload.withheld.is_some() && payload.assertions.is_empty())
}

#[cfg(test)]
#[path = "verdict_seal_persistence_tests.rs"]
mod persistence_tests;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use serde_json::json;

    /// Numeric literals that differ in the last digits are different facts.
    /// The digest tells them apart and survives both stores unchanged.
    #[tokio::test]
    async fn close_numeric_literals_have_distinct_digests_that_survive_the_store() {
        use elephant_storage::work_artifact_repository::WorkArtifactRepository;
        let literals = [
            1.000_000_000_001_f64,
            1.000_000_000_002,
            0.1 + 0.2,
            0.3,
            0.9,
            2.0,
            1e-7,
            123_456_789.123_456_79,
            f64::MIN_POSITIVE,
            f64::MAX,
            -0.5,
        ];
        let digest = |value: f64| {
            canonical_sha256(&json!({"claim": {"literal": {"type": "float", "value": value}}}))
        };
        // No two of them share a digest; before this they did when they
        // agreed in twelve significant digits.
        for (position, one) in literals.iter().enumerate() {
            for other in &literals[position + 1..] {
                assert_ne!(digest(*one), digest(*other), "{one} and {other}");
            }
        }
        assert_ne!(
            canonical_sha256(&json!(1.000_000_000_001_f64)),
            canonical_sha256(&json!(1.000_000_000_002_f64))
        );
        // An integer and the float of the same value are not the same
        // staged value either.
        assert_ne!(canonical_sha256(&json!(2)), canonical_sha256(&json!(2.0)));

        // A refused numeric claim has no receipt to bind its value; its
        // record is all there is. Stored and read back on both backends the
        // records keep their digest, value by value.
        let data = json!({
            "assertions": [],
            CLAIM_VERDICTS_ARTIFACT_KEY: literals
                .iter()
                .map(|value| json!({
                    "claim": {"literal": {"type": "float", "value": value}, "confidence": value},
                    "disposition": "refused_by_verifier",
                }))
                .collect::<Vec<_>>(),
        });
        for storage in [
            StorageClient::new_memory().await.expect("storage"),
            StorageClient::new_embedded().await.expect("storage"),
        ] {
            let repo = WorkArtifactRepository::new(storage);
            let artifact = WorkArtifact {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::WorkArtifact),
                    SPACE.into(),
                    "test".into(),
                ),
                work_run: Link::new(RecordId::new_v4(TableName::WorkRun)),
                artifact_type: "knowledge_candidates".into(),
                data: data.clone(),
                status: ArtifactStatus::Draft,
                validation_errors: None,
                validated_at: None,
                committed_at: None,
            };
            let id = artifact.base.id.clone();
            repo.create(artifact).await.expect("stored");
            let read = repo.get(SPACE, &id).await.expect("read").expect("artifact");
            let stored = &read.data[CLAIM_VERDICTS_ARTIFACT_KEY];
            assert_eq!(
                canonical_sha256(stored),
                canonical_sha256(&data[CLAIM_VERDICTS_ARTIFACT_KEY])
            );
            for (position, value) in literals.iter().enumerate() {
                assert_eq!(
                    stored[position]["claim"]["literal"]["value"].as_f64(),
                    Some(*value),
                    "{value} is read back exactly"
                );
                assert_eq!(
                    canonical_sha256(&stored[position]),
                    canonical_sha256(&data[CLAIM_VERDICTS_ARTIFACT_KEY][position]),
                    "{value}"
                );
            }
            // The close pair is still two different records after the store.
            assert_ne!(canonical_sha256(&stored[0]), canonical_sha256(&stored[1]));
        }
    }

    #[test]
    fn canonical_digest_ignores_key_order_and_sees_every_value() {
        let one = json!({"b": [1, {"y": null, "x": "v"}], "a": 0.9});
        let reordered: Value =
            serde_json::from_str(r#"{"a":0.9,"b":[1,{"x":"v","y":null}]}"#).unwrap();
        assert_eq!(canonical_sha256(&one), canonical_sha256(&reordered));
        for changed in [
            json!({"b": [1, {"y": null, "x": "w"}], "a": 0.9}),
            json!({"b": [{"y": null, "x": "v"}, 1], "a": 0.9}),
            json!({"b": [1, {"y": null, "x": "v"}], "a": 0.9, "c": null}),
        ] {
            assert_ne!(canonical_sha256(&one), canonical_sha256(&changed));
        }
    }
    use crate::extraction::support_context::{claim_verdict_records, ProposedClaim};
    use crate::extraction::{AssertionValidator, RawAssertion, SupportVerification};
    use crate::scheduler::staged_commit::{validate_artifacts, StagedCommit};
    use elephant_types::ids::TableName;
    use elephant_types::records::assertion::EvidenceSpan;
    use elephant_types::records::base::BaseFields;
    use elephant_types::records::work::{
        ArtifactStatus, WorkItem, WorkItemStatus, WorkRun, WorkRunMetrics,
    };
    use elephant_types::Link;

    const SPACE: &str = "default";

    /// Settings that select the sealed format.
    fn settings() -> VerificationSnapshot {
        VerificationSnapshot::new(
            crate::extraction::SupportEvidenceContext::Document,
            crate::extraction::UnsupportedClaims::Drop,
            false,
            None,
        )
    }

    /// Sealed-format settings under which one refusal rejects the proposal.
    fn rejecting() -> VerificationSnapshot {
        VerificationSnapshot::new(
            crate::extraction::SupportEvidenceContext::Document,
            crate::extraction::UnsupportedClaims::Reject,
            false,
            None,
        )
    }

    /// The reason the artifact is refused, if it is.
    async fn integrity_failure(
        storage: &StorageClient,
        space: &str,
        artifact: &WorkArtifact,
    ) -> Result<Option<String>, PipelineError> {
        Ok(provenance(storage, space, artifact).await?.err())
    }
    const TEXT: &str = "The pump runs. The valve is open.";

    struct Sealed {
        storage: StorageClient,
        run_id: RecordId,
        artifact: WorkArtifact,
        /// The proposal with its receipts: accepted, refused, accepted.
        proposal: Vec<RawAssertion>,
    }

    fn serialized(raw: &RawAssertion) -> SerializedRawAssertion {
        SerializedRawAssertion::from_raw(raw).expect("staged assertion")
    }

    /// A run that verified three proposed claims (accepted, refused,
    /// accepted), staged the two accepted ones and sealed them. `seal`:
    /// whether the run sealed (false = earlier work without records).
    async fn sealed_extraction(seal: bool) -> Sealed {
        let storage = StorageClient::new_memory().await.expect("storage");
        let run_id = RecordId::new_v4(TableName::WorkRun);
        let item_id = RecordId::new_v4(TableName::WorkItem);
        elephant_storage::WorkItemRepository::new(storage.clone())
            .create(WorkItem {
                base: BaseFields::new(item_id.clone(), SPACE.into(), "test".into()),
                kind: "extract_assertions".into(),
                payload: json!({}),
                status: WorkItemStatus::Runnable,
                priority: 0,
                idempotency_key: format!("test:{item_id}"),
                attempts: 0,
                lease_expires_at: None,
                leased_by: None,
                run_after: None,
                last_error: None,
            })
            .await
            .expect("work item");
        WorkRunRepository::new(storage.clone())
            .create(WorkRun {
                base: BaseFields::new(run_id.clone(), SPACE.into(), "test".into()),
                work_item: Link::new(item_id),
                attempt: 1,
                started_at: chrono::Utc::now(),
                completed_at: None,
                success: false,
                error: None,
                metrics: WorkRunMetrics::default(),
                worker_id: "test-worker".into(),
                worker_version: "test".into(),
                model_version: None,
                prompt_id: None,
                config_hash: None,
            })
            .await
            .expect("work run");

        let revision = RecordId::new_v4(TableName::DocRevision);
        let node = RecordId::new_v4(TableName::DocNode);
        let claim = |subject: &str| RawAssertion {
            support_verification: None,
            subject_text: subject.into(),
            predicate_text: "has_state".into(),
            object_text: None,
            object_literal: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(revision.clone()),
                node: Some(Link::new(node.clone())),
                start: 0,
                end: 14,
                quote_hash: AssertionValidator::hash_quote(&TEXT[0..14]),
            },
            confidence: 0.9,
            quote: Some(TEXT[0..14].into()),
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
        };
        let mut proposal = vec![claim("The pump"), claim("The valve"), claim("The tank")];
        let proposed = ProposedClaim::snapshot(&proposal);
        for index in [0, 2] {
            proposal[index].support_verification =
                Some(SupportVerification::verified_before_occurrence_contract(
                    &proposal[index],
                    "verifier-a",
                ));
        }
        let mut records = claim_verdict_records(
            &proposed,
            &proposal,
            &[0, 1, 2],
            &[(0, true, None), (1, false, None), (2, true, None)],
            Some("digest"),
            Some("verifier-a"),
        );
        crate::extraction::support_context::correlate_for_test(&mut records);
        let staged = vec![serialized(&proposal[0]), serialized(&proposal[2])];
        let mut data = serde_json::to_value(ExtractionArtifactData {
            source_id: None,
            node_id: node.to_string(),
            revision_id: revision.to_string(),
            assertions: staged.clone(),
            tokens_used: 0,
            model: "test".into(),
            revision_text_len: 33,
            withheld: None,
        })
        .expect("payload");
        let artifact_id = RecordId::new_v4(TableName::WorkArtifact);
        if seal {
            data[CLAIM_VERDICTS_ARTIFACT_KEY] = serde_json::to_value(&records).expect("records");
            let seal = build_seal(
                &revision,
                &node,
                &records,
                &staged,
                &[0, 2],
                false,
                &settings(),
            )
            .expect("seal");
            // The attempt froze its format before dispatch.
            assert_eq!(
                freeze_format(&storage, SPACE, &run_id, settings())
                    .await
                    .expect("frozen"),
                settings()
            );
            write_seal(&storage, SPACE, &run_id, &artifact_id, &seal)
                .await
                .expect("sealed");
            // Sealing the same proposal again is a no-op; a different one
            // for the same artifact is refused.
            write_seal(&storage, SPACE, &run_id, &artifact_id, &seal)
                .await
                .expect("idempotent");
            let mut other = seal.clone();
            other.staged.pop();
            assert!(write_seal(&storage, SPACE, &run_id, &artifact_id, &other)
                .await
                .is_err());
        }
        let artifact = WorkArtifact {
            base: BaseFields::new(artifact_id, SPACE.into(), "test".into()),
            work_run: Link::new(run_id.clone()),
            artifact_type:
                crate::scheduler::extraction_work_kinds::KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE.into(),
            data,
            status: ArtifactStatus::Draft,
            validation_errors: None,
            validated_at: None,
            committed_at: None,
        };
        Sealed {
            storage,
            run_id,
            artifact,
            proposal,
        }
    }

    /// Two proposed claims with the same subject, predicate and object that
    /// differ only in the literal; the verifier refused the first.
    #[test]
    fn a_claim_sharing_its_triple_with_a_refused_one_is_sealed_at_its_own_position() {
        use elephant_types::records::attribute::Literal;
        let revision = RecordId::new_v4(TableName::DocRevision);
        let node = RecordId::new_v4(TableName::DocNode);
        let claim = |literal: &str| RawAssertion {
            support_verification: None,
            subject_text: "The pump".into(),
            predicate_text: "has_state".into(),
            object_text: None,
            object_literal: Some(Literal::String(literal.into())),
            evidence_span: EvidenceSpan {
                revision: Link::new(revision.clone()),
                node: Some(Link::new(node.clone())),
                start: 0,
                end: 14,
                quote_hash: AssertionValidator::hash_quote(&TEXT[0..14]),
            },
            confidence: 0.9,
            quote: Some(TEXT[0..14].into()),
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
        };
        let mut proposal = vec![claim("stopped"), claim("running")];
        let proposed = ProposedClaim::snapshot(&proposal);
        proposal[1].support_verification = Some(
            SupportVerification::verified_before_occurrence_contract(&proposal[1], "verifier-a"),
        );
        let mut records = claim_verdict_records(
            &proposed,
            &proposal,
            &[0, 1],
            &[(0, false, None), (1, true, None)],
            Some("digest"),
            Some("verifier-a"),
        );
        crate::extraction::support_context::correlate_for_test(&mut records);
        let staged = vec![serialized(&proposal[1])];
        let seal = build_seal(
            &revision,
            &node,
            &records,
            &staged,
            &[1],
            false,
            &settings(),
        )
        .expect("seal");
        assert_eq!(seal.staged.len(), 1);
        assert_eq!(seal.staged[0].proposal_index, 1);
        assert!(seal.staged[0].receipt.is_some());
        // The refused claim's position is not the staged claim, and a
        // statement that is incomplete or out of order seals nothing.
        for wrong in [&[0][..], &[][..], &[0, 1][..]] {
            assert!(build_seal(
                &revision,
                &node,
                &records,
                &staged,
                wrong,
                false,
                &settings()
            )
            .is_err());
        }
        let both = vec![serialized(&proposal[0]), serialized(&proposal[1])];
        assert!(build_seal(
            &revision,
            &node,
            &records,
            &both,
            &[1, 0],
            false,
            &settings()
        )
        .is_err());
    }

    /// A run of `item` (a new item when `None`), with nothing frozen.
    async fn new_run(storage: &StorageClient, item: Option<RecordId>) -> WorkRun {
        let item_id = match item {
            Some(item) => item,
            None => {
                let item_id = RecordId::new_v4(TableName::WorkItem);
                elephant_storage::WorkItemRepository::new(storage.clone())
                    .create(WorkItem {
                        base: BaseFields::new(item_id.clone(), SPACE.into(), "test".into()),
                        kind: "extract_assertions".into(),
                        payload: json!({}),
                        status: WorkItemStatus::Runnable,
                        priority: 0,
                        idempotency_key: format!("test:{item_id}"),
                        attempts: 0,
                        lease_expires_at: None,
                        leased_by: None,
                        run_after: None,
                        last_error: None,
                    })
                    .await
                    .expect("work item");
                item_id
            }
        };
        WorkRunRepository::new(storage.clone())
            .create(WorkRun {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::WorkRun),
                    SPACE.into(),
                    "test".into(),
                ),
                work_item: Link::new(item_id),
                attempt: 1,
                started_at: chrono::Utc::now(),
                completed_at: None,
                success: false,
                error: None,
                metrics: WorkRunMetrics::default(),
                worker_id: "test-worker".into(),
                worker_version: "test".into(),
                model_version: None,
                prompt_id: None,
                config_hash: None,
            })
            .await
            .expect("work run")
    }

    /// Stage `rows` (positions `kept` of the sealed fixture's proposal) as a
    /// new artifact of a new run, sealed from the fixture's records.
    async fn restaged(
        sealed: &Sealed,
        kept: &[usize],
        settings: VerificationSnapshot,
    ) -> (WorkArtifact, VerdictSeal) {
        let run = new_run(&sealed.storage, None).await;
        freeze_format(&sealed.storage, SPACE, &run.base.id, settings.clone())
            .await
            .expect("frozen");
        let records: Vec<ClaimVerdictRecord> =
            serde_json::from_value(sealed.artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY].clone())
                .expect("records");
        let rows: Vec<_> = kept
            .iter()
            .map(|index| serialized(&sealed.proposal[*index]))
            .collect();
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).expect("payload");
        let seal = build_seal(
            &payload.revision_id.parse().expect("revision"),
            &payload.node_id.parse().expect("node"),
            &records,
            &rows,
            kept,
            false,
            &settings,
        )
        .expect("seal");
        let mut artifact = sealed.artifact.clone();
        artifact.base.id = RecordId::new_v4(TableName::WorkArtifact);
        artifact.work_run = Link::new(run.base.id.clone());
        set_assertions(&mut artifact, &rows);
        write_seal(
            &sealed.storage,
            SPACE,
            &run.base.id,
            &artifact.base.id,
            &seal,
        )
        .await
        .expect("sealed");
        (artifact, seal)
    }

    #[tokio::test]
    async fn a_rejected_proposal_is_sealed_whole_and_can_never_be_published() {
        let sealed = sealed_extraction(true).await;
        // The accepted set is derived from the verdicts, not from the rows.
        let (_, accepted) = restaged(&sealed, &[0, 2], settings()).await;
        assert_eq!(accepted.outcome, SealedOutcome::Accepted);
        assert_eq!(accepted.accepted, [0, 2]);
        assert_eq!(accepted.proposed, 3);
        // The whole proposal, of which one claim was refused.
        let (artifact, seal) = restaged(&sealed, &[0, 1, 2], rejecting()).await;
        assert_eq!(seal.outcome, SealedOutcome::RejectedProposal);
        assert_eq!(seal.accepted, [0, 2]);
        let read = provenance(&sealed.storage, SPACE, &artifact)
            .await
            .unwrap()
            .expect("intact");
        assert!(read.is_rejected_proposal());

        // The receiptless row is repair input: its literal and its span are
        // as sealed, although neither changes subject, predicate or object.
        let mut literal = sealed.proposal[1].clone();
        literal.object_literal = Some(elephant_types::records::attribute::Literal::String(
            "another value".into(),
        ));
        let mut span = sealed.proposal[1].clone();
        span.evidence_span.start = 15;
        span.evidence_span.end = 33;
        span.evidence_span.quote_hash = AssertionValidator::hash_quote(&TEXT[15..33]);
        for (name, row) in [("literal", literal), ("span", span)] {
            let mut edited = artifact.clone();
            set_assertions(
                &mut edited,
                &[
                    serialized(&sealed.proposal[0]),
                    serialized(&row),
                    serialized(&sealed.proposal[2]),
                ],
            );
            assert!(
                integrity_failure(&sealed.storage, SPACE, &edited)
                    .await
                    .unwrap()
                    .is_some(),
                "a changed {name} of a refused claim must be refused"
            );
        }
        // A subset that is neither the accepted set nor the whole proposal
        // cannot be sealed at all.
        let records: Vec<ClaimVerdictRecord> =
            serde_json::from_value(sealed.artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY].clone())
                .unwrap();
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        assert!(build_seal(
            &payload.revision_id.parse().unwrap(),
            &payload.node_id.parse().unwrap(),
            &records,
            &[serialized(&sealed.proposal[0])],
            &[0],
            false,
            &settings(),
        )
        .is_err());

        // First validation records it as a rejected proposal (the outcome a
        // repair starts from), never as validated.
        let staged = StagedCommit::new(sealed.storage.clone());
        let run_id = artifact.work_run.id().clone();
        staged.stage(artifact.clone()).await.expect("stage");
        let validated = validate_artifacts::execute(&staged, SPACE, &run_id)
            .await
            .expect("validation ran");
        assert_eq!(validated.len(), 1);
        assert_eq!(validated[0].status, ArtifactStatus::Rejected);

        // Marked validated behind validation's back: an integrity failure.
        let (mut forged, _) = restaged(&sealed, &[0, 1, 2], rejecting()).await;
        forged.status = ArtifactStatus::Validated;
        forged.validated_at = Some(chrono::Utc::now());
        let forged_run = forged.work_run.id().clone();
        elephant_storage::work_artifact_repository::WorkArtifactRepository::new(
            sealed.storage.clone(),
        )
        .create(forged)
        .await
        .expect("stored");
        let error = validate_artifacts::execute(&staged, SPACE, &forged_run)
            .await
            .expect_err("a rejected proposal cannot be resumed as validated");
        assert!(is_integrity_failure(&error), "{error}");
    }

    /// The producer does not choose the outcome. Which rows must be staged
    /// follows from the frozen policy, the phase and the verdicts.
    #[tokio::test]
    async fn the_outcome_is_derived_from_policy_phase_and_verdicts_not_from_the_kept_rows() {
        let sealed = sealed_extraction(true).await;
        let records: Vec<ClaimVerdictRecord> =
            serde_json::from_value(sealed.artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY].clone())
                .unwrap();
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        let revision: RecordId = payload.revision_id.parse().unwrap();
        let node: RecordId = payload.node_id.parse().unwrap();
        let rows = |kept: &[usize]| -> Vec<SerializedRawAssertion> {
            kept.iter()
                .map(|index| serialized(&sealed.proposal[*index]))
                .collect()
        };
        let dropping = settings();
        let after_repair = VerificationSnapshot::new(
            crate::extraction::SupportEvidenceContext::Document,
            crate::extraction::UnsupportedClaims::DropAfterRepair,
            false,
            None,
        );
        // The fixture's verdicts: accepted, refused, accepted.
        for (name, settings, repair, kept, outcome) in [
            // Mixed first proposal under reject: whole, and rejected. Staged
            // as only its accepted rows it cannot be sealed.
            (
                "reject first whole",
                rejecting(),
                false,
                &[0, 1, 2][..],
                Some(SealedOutcome::RejectedProposal),
            ),
            (
                "reject first accepted rows only",
                rejecting(),
                false,
                &[0, 2][..],
                None,
            ),
            (
                "reject repair accepted rows only",
                rejecting(),
                true,
                &[0, 2][..],
                None,
            ),
            (
                "reject repair whole",
                rejecting(),
                true,
                &[0, 1, 2][..],
                Some(SealedOutcome::RejectedProposal),
            ),
            // Drop: the accepted rows, in both phases; never the whole.
            (
                "drop first accepted",
                dropping.clone(),
                false,
                &[0, 2][..],
                Some(SealedOutcome::Accepted),
            ),
            (
                "drop first whole",
                dropping.clone(),
                false,
                &[0, 1, 2][..],
                None,
            ),
            (
                "drop repair accepted",
                dropping.clone(),
                true,
                &[0, 2][..],
                Some(SealedOutcome::Accepted),
            ),
            // Drop after repair: whole first, accepted rows in the repair.
            (
                "drop_after_repair first whole",
                after_repair.clone(),
                false,
                &[0, 1, 2][..],
                Some(SealedOutcome::RejectedProposal),
            ),
            (
                "drop_after_repair first accepted",
                after_repair.clone(),
                false,
                &[0, 2][..],
                None,
            ),
            (
                "drop_after_repair repair accepted",
                after_repair.clone(),
                true,
                &[0, 2][..],
                Some(SealedOutcome::Accepted),
            ),
            (
                "drop_after_repair repair whole",
                after_repair,
                true,
                &[0, 1, 2][..],
                None,
            ),
        ] {
            let seal = build_seal(
                &revision,
                &node,
                &records,
                &rows(kept),
                kept,
                repair,
                &settings,
            );
            assert_eq!(seal.ok().map(|seal| seal.outcome), outcome, "{name}");
        }

        // An all-negative first proposal under drop: the whole proposal is
        // required (it takes the one repair); nothing staged is not an
        // accepted empty set. In the repair phase the empty set is.
        let mut refused = sealed.proposal.clone();
        for claim in &mut refused {
            claim.support_verification = None;
        }
        let proposed = ProposedClaim::snapshot(&refused);
        let mut negative = claim_verdict_records(
            &proposed,
            &refused,
            &[0, 1, 2],
            &[(0, false, None), (1, false, None), (2, false, None)],
            Some("digest"),
            Some("verifier-a"),
        );
        crate::extraction::support_context::correlate_for_test(&mut negative);
        let whole: Vec<SerializedRawAssertion> = refused.iter().map(serialized).collect();
        assert!(build_seal(&revision, &node, &negative, &[], &[], false, &dropping).is_err());
        let first = build_seal(
            &revision,
            &node,
            &negative,
            &whole,
            &[0, 1, 2],
            false,
            &dropping,
        )
        .expect("the whole all-negative proposal");
        assert_eq!(first.outcome, SealedOutcome::RejectedProposal);
        assert!(first.accepted.is_empty());
        let repaired = build_seal(&revision, &node, &negative, &[], &[], true, &dropping)
            .expect("an empty repair result");
        assert_eq!(repaired.outcome, SealedOutcome::Accepted);
        assert!(repaired.repair);
        assert!(build_seal(
            &revision,
            &node,
            &negative,
            &whole,
            &[0, 1, 2],
            true,
            &dropping
        )
        .is_err());

        // Validation derives the same thing again: a seal that states
        // another outcome than its policy, phase and verdicts require is
        // refused, whatever the staged rows are.
        let run = WorkRunRepository::new(sealed.storage.clone())
            .get(SPACE, &sealed.run_id)
            .await
            .unwrap()
            .expect("run");
        let key = sealed.artifact.base.id.to_string();
        let mut edited = run.clone();
        edited.metrics.custom.get_mut(VERDICT_SEALS_KEY).unwrap()[&key]["outcome"] =
            json!("rejected_proposal");
        let reason = run_provenance(Some(&edited), SPACE, &sealed.artifact)
            .err()
            .unwrap_or_default();
        assert!(reason.contains("frozen policy"), "{reason}");
        // Under reject the fixture's two accepted rows are not publishable.
        let mut edited = run.clone();
        edited.metrics.custom.insert(
            VERIFICATION_FORMAT_KEY.into(),
            serde_json::to_value(rejecting()).unwrap(),
        );
        edited.metrics.custom.get_mut(VERDICT_SEALS_KEY).unwrap()[&key]["settings"] =
            serde_json::to_value(rejecting()).unwrap();
        let reason = run_provenance(Some(&edited), SPACE, &sealed.artifact)
            .err()
            .unwrap_or_default();
        assert!(reason.contains("frozen policy"), "{reason}");
    }

    #[tokio::test]
    async fn an_empty_proposal_in_the_sealed_format_is_sealed_and_never_read_as_earlier_work() {
        let sealed = sealed_extraction(true).await;
        let run = new_run(&sealed.storage, None).await;
        freeze_format(&sealed.storage, SPACE, &run.base.id, settings())
            .await
            .expect("frozen");
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        let seal = build_seal(
            &payload.revision_id.parse().unwrap(),
            &payload.node_id.parse().unwrap(),
            &[],
            &[],
            &[],
            false,
            &settings(),
        )
        .expect("an empty proposal is sealed");
        assert_eq!(seal.outcome, SealedOutcome::Accepted);
        assert_eq!(seal.proposed, 0);
        let mut artifact = sealed.artifact.clone();
        artifact.base.id = RecordId::new_v4(TableName::WorkArtifact);
        artifact.work_run = Link::new(run.base.id.clone());
        set_assertions(&mut artifact, &[]);
        artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY] = json!([]);

        // Before its seal exists the run requires one: refused, not legacy.
        let missing = integrity_failure(&sealed.storage, SPACE, &artifact)
            .await
            .unwrap()
            .expect("a required seal is missing");
        assert!(missing.contains("sealed none"), "{missing}");
        let mut bare = artifact.clone();
        bare.data
            .as_object_mut()
            .unwrap()
            .remove(CLAIM_VERDICTS_ARTIFACT_KEY);
        let missing = integrity_failure(&sealed.storage, SPACE, &bare)
            .await
            .unwrap()
            .expect("a required seal is missing");
        assert!(missing.contains("requires a seal"), "{missing}");

        write_seal(
            &sealed.storage,
            SPACE,
            &run.base.id,
            &artifact.base.id,
            &seal,
        )
        .await
        .expect("sealed");
        assert_eq!(
            integrity_failure(&sealed.storage, SPACE, &artifact)
                .await
                .unwrap(),
            None
        );
        // Sealed empty: a claim added afterwards, with a valid receipt of
        // its own, is refused; so is the payload without its empty records.
        let mut grown = artifact.clone();
        set_assertions(&mut grown, &[serialized(&sealed.proposal[0])]);
        assert!(integrity_failure(&sealed.storage, SPACE, &grown)
            .await
            .unwrap()
            .is_some());
        assert!(integrity_failure(&sealed.storage, SPACE, &bare)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn missing_or_malformed_provenance_is_refused_and_told_apart_from_earlier_work() {
        let sealed = sealed_extraction(true).await;
        let run_repo = WorkRunRepository::new(sealed.storage.clone());
        let reason = |artifact: WorkArtifact| {
            let storage = sealed.storage.clone();
            async move {
                integrity_failure(&storage, SPACE, &artifact)
                    .await
                    .unwrap()
                    .unwrap_or_default()
            }
        };
        // The producing run cannot be found.
        let mut orphan = sealed.artifact.clone();
        orphan.work_run = Link::new(RecordId::new_v4(TableName::WorkRun));
        assert!(reason(orphan).await.contains("cannot be found"));
        // Earlier work without records whose run cannot be found either:
        // not the same thing as a run that sealed nothing.
        let legacy = sealed_extraction(false).await;
        let mut lost = legacy.artifact.clone();
        lost.work_run = Link::new(RecordId::new_v4(TableName::WorkRun));
        assert!(integrity_failure(&legacy.storage, SPACE, &lost)
            .await
            .unwrap()
            .is_some_and(|reason| reason.contains("cannot be found")));

        let stored = run_repo
            .get(SPACE, &sealed.run_id)
            .await
            .unwrap()
            .expect("run");
        let with = |change: &dyn Fn(&mut WorkRun)| {
            let mut run = stored.clone();
            change(&mut run);
            run_provenance(Some(&run), SPACE, &sealed.artifact).err()
        };
        assert_eq!(with(&|_| {}), None);
        for (name, expected, change) in [
            (
                "seal map",
                "seals are unreadable",
                (&|run: &mut WorkRun| {
                    run.metrics
                        .custom
                        .insert(VERDICT_SEALS_KEY.into(), json!("lost"));
                }) as &dyn Fn(&mut WorkRun),
            ),
            ("format", "format is unreadable", &|run: &mut WorkRun| {
                run.metrics
                    .custom
                    .insert(VERIFICATION_FORMAT_KEY.into(), json!({"version": 2}));
            }),
            (
                "seal without format",
                "without a frozen",
                &|run: &mut WorkRun| {
                    run.metrics.custom.remove(VERIFICATION_FORMAT_KEY);
                },
            ),
            (
                "absent entry under a frozen format",
                "requires a seal",
                &|run: &mut WorkRun| {
                    run.metrics.custom.remove(VERDICT_SEALS_KEY);
                },
            ),
            (
                "seal under other settings",
                "frozen settings",
                &|run: &mut WorkRun| {
                    let other = VerificationSnapshot::new(
                        crate::extraction::SupportEvidenceContext::Document,
                        crate::extraction::UnsupportedClaims::Drop,
                        true,
                        None,
                    );
                    run.metrics.custom.insert(
                        VERIFICATION_FORMAT_KEY.into(),
                        serde_json::to_value(other).unwrap(),
                    );
                },
            ),
            ("another space", "another space", &|run: &mut WorkRun| {
                run.base.space_id = "elsewhere".into()
            }),
        ] {
            let mut artifact = sealed.artifact.clone();
            if name == "absent entry under a frozen format" {
                artifact
                    .data
                    .as_object_mut()
                    .unwrap()
                    .remove(CLAIM_VERDICTS_ARTIFACT_KEY);
            }
            let mut run = stored.clone();
            change(&mut run);
            let found = run_provenance(Some(&run), SPACE, &artifact)
                .err()
                .unwrap_or_default();
            assert!(found.contains(expected), "{name}: {found}");
        }
    }

    #[tokio::test]
    async fn the_one_repair_runs_under_the_settings_of_the_attempt_it_repairs() {
        let sealed = sealed_extraction(true).await;
        let run_repo = WorkRunRepository::new(sealed.storage.clone());
        let mut origin = run_repo
            .get(SPACE, &sealed.run_id)
            .await
            .unwrap()
            .expect("run");
        // A fresh attempt of an item nobody rejected: the process settings,
        // which in this test process select nothing to freeze.
        let fresh = new_run(&sealed.storage, Some(origin.work_item.id().clone())).await;
        let process = attempt_settings(&sealed.storage, SPACE, &fresh.base.id)
            .await
            .expect("settings");
        assert!(!process.sealed_format());
        let fresh = run_repo.get(SPACE, &fresh.base.id).await.unwrap().unwrap();
        assert!(!fresh.metrics.custom.contains_key(VERIFICATION_FORMAT_KEY));

        // The origin recorded a rejected proposal: the next attempt of the
        // same item is its repair and inherits the origin's frozen settings,
        // although the process would freeze nothing.
        origin.metrics.custom.insert(
            crate::scheduler::extraction_repair::REJECTION_KEY.into(),
            json!({"artifact_id": sealed.artifact.base.id.to_string()}),
        );
        run_repo
            .update(SPACE, &sealed.run_id, origin.clone())
            .await
            .expect("origin");
        let repair = new_run(&sealed.storage, Some(origin.work_item.id().clone())).await;
        assert_eq!(
            attempt_settings(&sealed.storage, SPACE, &repair.base.id)
                .await
                .expect("settings"),
            settings()
        );
        let repair = run_repo.get(SPACE, &repair.base.id).await.unwrap().unwrap();
        assert_eq!(frozen_format(&repair).unwrap(), Some(settings()));
        // Asked again, the run answers with what it froze.
        assert_eq!(
            attempt_settings(&sealed.storage, SPACE, &repair.base.id)
                .await
                .expect("settings"),
            settings()
        );
        // An attempt of another item is unaffected.
        let other = new_run(&sealed.storage, None).await;
        assert!(!attempt_settings(&sealed.storage, SPACE, &other.base.id)
            .await
            .expect("settings")
            .sealed_format());
    }

    /// A seal under which no artifact is stored (the fixture's state; the
    /// producer stores both or neither) cannot be replaced and authorizes
    /// no other candidate.
    #[tokio::test]
    async fn a_seal_without_a_stored_artifact_cannot_be_replaced_and_authorizes_nothing() {
        let sealed = sealed_extraction(true).await;
        let run = new_run(&sealed.storage, None).await;
        freeze_format(&sealed.storage, SPACE, &run.base.id, settings())
            .await
            .expect("frozen");
        let (staged, seal) = restaged(&sealed, &[0, 2], settings()).await;
        let artifact_id = RecordId::new_v4(TableName::WorkArtifact);
        write_seal(&sealed.storage, SPACE, &run.base.id, &artifact_id, &seal)
            .await
            .expect("sealed");
        // Another outcome cannot replace the seal, through the paired
        // write or through a plain run update.
        // The other seal is made under the settings the run froze, so only
        // the write-once rule can refuse it.
        let (mut candidate, _) = restaged(&sealed, &[0, 2], settings()).await;
        let mut other = seal.clone();
        other.staged.pop();
        candidate.base.id = artifact_id.clone();
        candidate.work_run = Link::new(run.base.id.clone());
        let error = write_sealed_artifact(&sealed.storage, SPACE, &run.base.id, candidate, &other)
            .await
            .expect_err("another seal for a sealed artifact is refused");
        assert!(
            matches!(&error, PipelineError::ValidationError(reason)
                if reason.starts_with(INTEGRITY_FAILURE_PREFIX)),
            "{error}"
        );
        let repo = WorkRunRepository::new(sealed.storage.clone());
        let mut replaced = repo.get(SPACE, &run.base.id).await.unwrap().unwrap();
        replaced.metrics.custom.insert(
            VERDICT_SEALS_KEY.into(),
            json!({artifact_id.to_string(): serde_json::to_value(&other).unwrap()}),
        );
        assert!(repo.update(SPACE, &run.base.id, replaced).await.is_err());
        // An update from a copy read before the seal keeps the seal.
        let mut stale = repo.get(SPACE, &run.base.id).await.unwrap().unwrap();
        stale.metrics.custom.remove(VERDICT_SEALS_KEY);
        stale.metrics.custom.remove(VERIFICATION_FORMAT_KEY);
        stale.success = true;
        repo.update(SPACE, &run.base.id, stale)
            .await
            .expect("update");
        let kept = repo.get(SPACE, &run.base.id).await.unwrap().unwrap();
        assert!(kept.success);
        assert_eq!(frozen_format(&kept).unwrap(), Some(settings()));
        assert_eq!(
            kept.metrics.custom[VERDICT_SEALS_KEY][artifact_id.to_string()],
            serde_json::to_value(&seal).unwrap()
        );
        // The orphan seal authorizes no other candidate: the same rows
        // under another artifact id of this run, or under the sealed id in
        // another run, find no seal of their own.
        let mut same_run = staged.clone();
        same_run.work_run = Link::new(run.base.id.clone());
        let reason = integrity_failure(&sealed.storage, SPACE, &same_run)
            .await
            .unwrap()
            .expect("no seal for this artifact id");
        assert!(reason.contains("sealed none"), "{reason}");
        let other_run = new_run(&sealed.storage, None).await;
        let mut elsewhere = staged.clone();
        elsewhere.base.id = artifact_id.clone();
        elsewhere.work_run = Link::new(other_run.base.id.clone());
        assert!(integrity_failure(&sealed.storage, SPACE, &elsewhere)
            .await
            .unwrap()
            .is_some());
        // And under its own run and id it matches only the rows it sealed.
        let mut edited = staged.clone();
        edited.base.id = artifact_id.clone();
        edited.work_run = Link::new(run.base.id.clone());
        set_assertions(&mut edited, &[serialized(&sealed.proposal[0])]);
        assert!(integrity_failure(&sealed.storage, SPACE, &edited)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn every_verdict_is_sealed_with_the_correlated_request_that_decided_it() {
        let sealed = sealed_extraction(true).await;
        let records: Vec<ClaimVerdictRecord> =
            serde_json::from_value(sealed.artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY].clone())
                .unwrap();
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        let revision: RecordId = payload.revision_id.parse().unwrap();
        let node: RecordId = payload.node_id.parse().unwrap();
        let rows = [
            serialized(&sealed.proposal[0]),
            serialized(&sealed.proposal[2]),
        ];
        let seal = build_seal(
            &revision,
            &node,
            &records,
            &rows,
            &[0, 2],
            false,
            &settings(),
        )
        .unwrap();
        // One batch decided all three claims; the seal lists it with the
        // effective context, which is separate from the configured one.
        assert_eq!(seal.requests.len(), 1);
        assert_eq!(seal.requests[0].id, "request-0");
        assert_eq!(seal.requests[0].batch, 0);
        assert_eq!(seal.requests[0].decided, [0, 1, 2]);
        assert_eq!(seal.requests[0].evidence_context, "quote");
        assert_eq!(
            seal.settings.evidence_context,
            crate::extraction::SnapshotEvidenceContext::Document
        );

        // A verdict that names no request, a second binding for one id and
        // requests out of batch order cannot be sealed.
        let mut unbound = records.clone();
        unbound[1].verification_request = None;
        let mut rebound = records.clone();
        if let Some(request) = &mut rebound[2].verification_request {
            request.request_sha256 = "binding-of-another-request".into();
        }
        let mut disordered = records.clone();
        if let Some(request) = &mut disordered[0].verification_request {
            request.id = "request-late".into();
            request.batch = 1;
        }
        for (name, edited) in [
            ("unbound", &unbound),
            ("rebound", &rebound),
            ("disordered", &disordered),
        ] {
            assert!(
                build_seal(&revision, &node, edited, &rows, &[0, 2], false, &settings()).is_err(),
                "{name}"
            );
        }

        // Records whose verdicts name another request than the sealed one
        // are refused, like any other change of the records.
        let mut foreign = sealed.artifact.clone();
        for index in 0..3 {
            foreign.data[CLAIM_VERDICTS_ARTIFACT_KEY][index]["verification_request"]["id"] =
                json!("request-of-another-run");
        }
        assert!(integrity_failure(&sealed.storage, SPACE, &foreign)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn the_occurrence_decision_is_sealed_beside_the_receipt() {
        let sealed = sealed_extraction(true).await;
        let run = new_run(&sealed.storage, None).await;
        // Frozen with the occurrence rule on.
        let ruled = VerificationSnapshot::new(
            crate::extraction::SupportEvidenceContext::Document,
            crate::extraction::UnsupportedClaims::Drop,
            true,
            None,
        );
        freeze_format(&sealed.storage, SPACE, &run.base.id, ruled.clone())
            .await
            .expect("frozen");
        let mut claim = sealed.proposal[0].clone();
        claim.support_verification = None;
        let proposed = ProposedClaim::snapshot(std::slice::from_ref(&claim));
        claim.support_verification = Some(SupportVerification::verified_under_occurrence_contract(
            &claim,
            "verifier-a",
            "verifier-a",
            Some(false),
        ));
        let verifier = claim
            .support_verification
            .as_ref()
            .unwrap()
            .verifier_identity()
            .to_string();
        let mut records = claim_verdict_records(
            &proposed,
            std::slice::from_ref(&claim),
            &[0],
            &[(0, true, Some(false))],
            Some("digest"),
            Some(&verifier),
        );
        crate::extraction::support_context::correlate_for_test(&mut records);
        let row = serialized(&claim);
        assert!(row.occurrence_verification.is_some());
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        let seal = build_seal(
            &payload.revision_id.parse().unwrap(),
            &payload.node_id.parse().unwrap(),
            &records,
            std::slice::from_ref(&row),
            &[0],
            false,
            &ruled,
        )
        .expect("seal");
        assert!(seal.staged[0].occurrence_sha256.is_some());

        // A disagreement that is already there BEFORE sealing: the row
        // carries another decision than the verifier gave, each time with a
        // receipt and a decision that validate on their own.
        let revision: RecordId = payload.revision_id.parse().unwrap();
        let node: RecordId = payload.node_id.parse().unwrap();
        let mut bare = claim.clone();
        bare.support_verification = None;
        let minted = |occurrence: Option<bool>| {
            let mut row = bare.clone();
            row.support_verification =
                Some(SupportVerification::verified_under_occurrence_contract(
                    &row,
                    "verifier-a",
                    "verifier-a",
                    occurrence,
                ));
            serialized(&row)
        };
        let before_contract = {
            let mut row = bare.clone();
            row.support_verification = Some(
                SupportVerification::verified_before_occurrence_contract(&row, "verifier-a"),
            );
            serialized(&row)
        };
        let recorded = |decision: Option<bool>| {
            let mut records = records.clone();
            records[0].occurrence = decision;
            records
        };
        for (name, verifier_said, row, rule, sealable) in [
            (
                "the verifier's decision",
                Some(false),
                minted(Some(false)),
                true,
                true,
            ),
            (
                "the opposite decision",
                Some(false),
                minted(Some(true)),
                true,
                false,
            ),
            (
                "a decision the verifier never gave",
                None,
                minted(Some(true)),
                true,
                false,
            ),
            (
                "no decision where the verifier gave one",
                Some(true),
                minted(None),
                true,
                false,
            ),
            ("no decision and none given", None, minted(None), true, true),
            (
                "a receipt from before the contract, rule on",
                Some(false),
                before_contract.clone(),
                true,
                false,
            ),
            // Rule off: the verifier is not asked and no decision exists.
            (
                "a decision although the rule was off",
                None,
                minted(Some(false)),
                false,
                false,
            ),
            (
                "a contract receipt although the rule was off",
                None,
                minted(None),
                false,
                false,
            ),
            (
                "a recorded decision although the rule was off",
                Some(false),
                before_contract.clone(),
                false,
                false,
            ),
            (
                "the receipt from before the contract, rule off",
                None,
                before_contract,
                false,
                true,
            ),
        ] {
            let frozen = VerificationSnapshot::new(
                crate::extraction::SupportEvidenceContext::Document,
                crate::extraction::UnsupportedClaims::Drop,
                rule,
                None,
            );
            let sealed_row = build_seal(
                &revision,
                &node,
                &recorded(verifier_said),
                std::slice::from_ref(&row),
                &[0],
                false,
                &frozen,
            );
            assert_eq!(
                sealed_row.is_ok(),
                sealable,
                "{name}: {:?}",
                sealed_row.err()
            );
        }
        // A refused claim carries no decision of any kind.
        let mut refused = recorded(Some(false));
        refused[0].supported = Some(false);
        refused[0].disposition = ClaimDisposition::RefusedByVerifier;
        let mut smuggled = serialized(&bare);
        smuggled.occurrence_verification = row.occurrence_verification.clone();
        assert!(build_seal(
            &revision,
            &node,
            &refused,
            std::slice::from_ref(&smuggled),
            &[0],
            false,
            &VerificationSnapshot::new(
                crate::extraction::SupportEvidenceContext::Document,
                crate::extraction::UnsupportedClaims::Reject,
                true,
                None,
            ),
        )
        .is_err());
        let mut artifact = sealed.artifact.clone();
        artifact.base.id = RecordId::new_v4(TableName::WorkArtifact);
        artifact.work_run = Link::new(run.base.id.clone());
        set_assertions(&mut artifact, std::slice::from_ref(&row));
        artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY] = serde_json::to_value(&records).unwrap();
        write_seal(
            &sealed.storage,
            SPACE,
            &run.base.id,
            &artifact.base.id,
            &seal,
        )
        .await
        .expect("sealed");
        assert_eq!(
            integrity_failure(&sealed.storage, SPACE, &artifact)
                .await
                .unwrap(),
            None
        );
        // The decision removed (a reader would then find a missing decision)
        // and the decision turned around: both are refused, although the
        // receipt beside it is untouched.
        let mut removed = artifact.clone();
        removed.data["assertions"][0]
            .as_object_mut()
            .unwrap()
            .remove("occurrence_verification");
        let mut turned = artifact.clone();
        turned.data["assertions"][0]["occurrence_verification"]["occurrence"] = json!(true);
        for (name, edited) in [("removed", removed), ("turned", turned)] {
            let reason = integrity_failure(&sealed.storage, SPACE, &edited)
                .await
                .unwrap()
                .unwrap_or_default();
            assert!(reason.contains("occurrence decision"), "{name}: {reason}");
        }
    }

    /// Two proposed claims can share subject, predicate, object, literal
    /// and quote and differ only in what else was verified: the entity type
    /// or id, the event time, its precision or title.
    #[tokio::test]
    async fn the_whole_verified_claim_is_compared_not_only_triple_and_quote() {
        use elephant_types::records::TimePrecision;
        let sealed = sealed_extraction(true).await;
        let payload: ExtractionArtifactData =
            serde_json::from_value(sealed.artifact.data.clone()).unwrap();
        let revision: RecordId = payload.revision_id.parse().unwrap();
        let node: RecordId = payload.node_id.parse().unwrap();
        let mut bare = sealed.proposal[0].clone();
        bare.support_verification = None;
        bare.source_event_time = Some(chrono::DateTime::UNIX_EPOCH);
        bare.source_event_time_precision = Some(TimePrecision::Day);
        bare.event_title = Some("Pump inspection".into());
        bare.subject_entity_type = Some("equipment".into());
        bare.subject_entity_id = Some("entity:pump".into());
        let receipted = |claim: &RawAssertion| {
            let mut claim = claim.clone();
            claim.support_verification = Some(
                SupportVerification::verified_before_occurrence_contract(&claim, "verifier-a"),
            );
            claim
        };
        let verified = receipted(&bare);
        let proposed = ProposedClaim::snapshot(std::slice::from_ref(&bare));
        let mut records = claim_verdict_records(
            &proposed,
            std::slice::from_ref(&verified),
            &[0],
            &[(0, true, None)],
            Some("digest"),
            Some("verifier-a"),
        );
        crate::extraction::support_context::correlate_for_test(&mut records);
        let seal = |row: &RawAssertion| {
            build_seal(
                &revision,
                &node,
                &records,
                &[serialized(row)],
                &[0],
                false,
                &settings(),
            )
        };
        seal(&verified).expect("the verified claim");
        // Each variant holds a valid receipt of its own for what it says.
        type Change = fn(&mut RawAssertion);
        let changes: [(&str, Change); 7] = [
            ("event time", |claim| {
                claim.source_event_time =
                    Some(chrono::DateTime::UNIX_EPOCH + chrono::Duration::days(1));
            }),
            ("event precision", |claim| {
                claim.source_event_time_precision = Some(TimePrecision::Month);
            }),
            ("event title", |claim| {
                claim.event_title = Some("Pump replaced".into());
            }),
            ("subject type", |claim| {
                claim.subject_entity_type = Some("person".into());
            }),
            ("subject entity", |claim| {
                claim.subject_entity_id = Some("entity:another-pump".into());
            }),
            ("object entity", |claim| {
                claim.object_entity_id = Some("entity:added".into());
            }),
            ("significance", |claim| {
                claim.significance = Some("high".into());
            }),
        ];
        for (name, change) in changes {
            let mut other = bare.clone();
            change(&mut other);
            assert!(
                seal(&receipted(&other)).is_err(),
                "another {name} is another claim"
            );
        }
    }

    fn set_assertions(artifact: &mut WorkArtifact, assertions: &[SerializedRawAssertion]) {
        artifact.data["assertions"] = serde_json::to_value(assertions).expect("assertions");
    }

    #[tokio::test]
    async fn an_intact_sealed_artifact_and_earlier_work_without_a_seal_pass() {
        let sealed = sealed_extraction(true).await;
        assert_eq!(
            integrity_failure(&sealed.storage, SPACE, &sealed.artifact)
                .await
                .unwrap(),
            None
        );
        // Earlier work: the run sealed nothing and the payload has no
        // records. It is validated by its receipts alone, as before.
        let legacy = sealed_extraction(false).await;
        assert_eq!(
            integrity_failure(&legacy.storage, SPACE, &legacy.artifact)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn an_edited_accepted_set_is_refused_whatever_still_checks_out() {
        let sealed = sealed_extraction(true).await;
        let pump = serialized(&sealed.proposal[0]);
        let tank = serialized(&sealed.proposal[2]);
        // The refused claim with a freshly minted, valid receipt of its own.
        let mut forged = sealed.proposal[1].clone();
        forged.support_verification = Some(SupportVerification::verified(&forged, "verifier-a"));
        let forged = serialized(&forged);
        // An accepted claim altered after verification.
        let mut altered_raw = sealed.proposal[0].clone();
        altered_raw.subject_text = "The boiler".into();
        let altered = serialized(&altered_raw);
        // An accepted claim with a receipt from another verification.
        let mut foreign_raw = sealed.proposal[0].clone();
        foreign_raw.support_verification =
            Some(SupportVerification::verified(&foreign_raw, "verifier-b"));
        let foreign = serialized(&foreign_raw);
        // An accepted claim stripped of its receipt.
        let mut bare_raw = sealed.proposal[0].clone();
        bare_raw.support_verification = None;
        let bare = serialized(&bare_raw);

        for (name, assertions) in [
            ("a claim added", vec![pump.clone(), forged, tank.clone()]),
            ("a claim removed", vec![pump.clone()]),
            ("a claim repeated", vec![pump.clone(), pump.clone()]),
            ("claims reordered", vec![tank.clone(), pump.clone()]),
            ("a claim altered", vec![altered, tank.clone()]),
            (
                "a receipt from another verification",
                vec![foreign, tank.clone()],
            ),
            ("a receipt removed", vec![bare, tank.clone()]),
        ] {
            let mut artifact = sealed.artifact.clone();
            set_assertions(&mut artifact, &assertions);
            assert!(
                integrity_failure(&sealed.storage, SPACE, &artifact)
                    .await
                    .unwrap()
                    .is_some(),
                "{name} must be refused"
            );
        }
    }

    #[tokio::test]
    async fn stripped_edited_or_unsealed_records_are_refused() {
        let sealed = sealed_extraction(true).await;
        // The run requires records: missing or null records fail closed.
        let mut stripped = sealed.artifact.clone();
        stripped
            .data
            .as_object_mut()
            .unwrap()
            .remove(CLAIM_VERDICTS_ARTIFACT_KEY);
        let mut nulled = sealed.artifact.clone();
        nulled.data[CLAIM_VERDICTS_ARTIFACT_KEY] = Value::Null;
        // Records edited so that the refused claim reads as accepted.
        let mut flipped = sealed.artifact.clone();
        flipped.data[CLAIM_VERDICTS_ARTIFACT_KEY][1]["disposition"] = json!("accepted");
        flipped.data[CLAIM_VERDICTS_ARTIFACT_KEY][1]["supported"] = json!(true);
        // The payload moved to another node.
        let mut moved = sealed.artifact.clone();
        moved.data["node_id"] = json!(RecordId::new_v4(TableName::DocNode).to_string());
        for (name, artifact) in [
            ("stripped records", stripped),
            ("null records", nulled),
            ("edited records", flipped),
            ("another node", moved),
        ] {
            assert!(
                integrity_failure(&sealed.storage, SPACE, &artifact)
                    .await
                    .unwrap()
                    .is_some(),
                "{name} must be refused"
            );
        }
        // Records on a payload whose run sealed nothing vouch for nothing.
        let legacy = sealed_extraction(false).await;
        let mut smuggled = legacy.artifact.clone();
        smuggled.data[CLAIM_VERDICTS_ARTIFACT_KEY] =
            sealed.artifact.data[CLAIM_VERDICTS_ARTIFACT_KEY].clone();
        assert!(integrity_failure(&legacy.storage, SPACE, &smuggled)
            .await
            .unwrap()
            .is_some());
        // The same payload under another run, which sealed nothing for it.
        let mut other_run = sealed.artifact.clone();
        other_run.work_run = Link::new(legacy.run_id.clone());
        assert!(integrity_failure(&sealed.storage, SPACE, &other_run)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn validation_refuses_a_tampered_artifact_at_first_validation_and_on_resume() {
        let is_integrity_failure = |error: &PipelineError| {
            matches!(error, PipelineError::ValidationError(message)
                if message.starts_with(INTEGRITY_FAILURE_PREFIX))
        };
        // First validation of a staged draft whose accepted set was edited.
        let sealed = sealed_extraction(true).await;
        let staged = StagedCommit::new(sealed.storage.clone());
        let mut draft = sealed.artifact.clone();
        set_assertions(&mut draft, &[serialized(&sealed.proposal[0])]);
        staged.stage(draft).await.expect("stage");
        let error = validate_artifacts::execute(&staged, SPACE, &sealed.run_id)
            .await
            .expect_err("an edited accepted set cannot be validated");
        assert!(is_integrity_failure(&error), "{error}");
        // The artifact was not turned into a rejected proposal: nothing for
        // a grounding repair to pick up.
        let after = staged
            .get_artifacts_for_run(&sealed.run_id)
            .await
            .expect("artifacts");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].status, ArtifactStatus::Draft);

        // Resume of a previously validated artifact that was edited since.
        let sealed = sealed_extraction(true).await;
        let staged = StagedCommit::new(sealed.storage.clone());
        let mut validated = sealed.artifact.clone();
        validated.status = ArtifactStatus::Validated;
        validated.validated_at = Some(chrono::Utc::now());
        validated
            .data
            .as_object_mut()
            .unwrap()
            .remove(CLAIM_VERDICTS_ARTIFACT_KEY);
        // Stored as validated, the state of a bundle interrupted after
        // validation and resumed after a restart.
        elephant_storage::work_artifact_repository::WorkArtifactRepository::new(
            sealed.storage.clone(),
        )
        .create(validated)
        .await
        .expect("validated artifact");
        let resumed = staged
            .get_artifacts_for_run(&sealed.run_id)
            .await
            .expect("artifacts");
        assert_eq!(resumed[0].status, ArtifactStatus::Validated);
        let error = validate_artifacts::execute(&staged, SPACE, &sealed.run_id)
            .await
            .expect_err("a stripped validated artifact cannot be resumed");
        assert!(is_integrity_failure(&error), "{error}");
    }
}
