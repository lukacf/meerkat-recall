//! The sealed reference for a verified extraction.
//!
//! A staged extraction artifact carries its assertions, their receipts and
//! the verdict records of the proposal in ONE payload. Anything inside that
//! payload can be edited together, so the payload cannot vouch for itself.
//! When verification produced verdict records, the producer therefore seals
//! what it staged in the work run record that owns the artifact: which
//! revision and node were verified, a digest of the verdict records, which
//! proposed claims were staged and the receipt each one holds, the verifier
//! identity and the settings in force.
//!
//! Before an artifact of such a run can be published, at first validation
//! and whenever a previously validated artifact is resumed, the staged
//! payload must agree with that seal exactly. A disagreement is an integrity
//! failure: the artifact is refused as a whole. It is never repaired,
//! trimmed to the claims that still check out, or validated by its receipts
//! alone.
//!
//! A run without a seal is earlier work, or work produced with the new
//! verification settings off: its artifacts carry no verdict records and are
//! validated as before. Which format a run requires is decided by the seal
//! its producer wrote, not by the settings of the process that validates.

use elephant_storage::work_run_repository::WorkRunRepository;
use elephant_storage::{Repository, StorageClient};
use elephant_types::records::work::WorkArtifact;
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::extraction_work_kinds::{
    ExtractionArtifactData, SerializedRawAssertion, CLAIM_VERDICTS_ARTIFACT_KEY,
};
use crate::error::PipelineError;
use crate::extraction::{ClaimDisposition, ClaimVerdictRecord, CLAIM_VERDICT_CONTRACT};

/// Key of the work run's custom metrics under which seals are kept, one per
/// artifact id.
pub const VERDICT_SEALS_KEY: &str = "extraction_verdict_seals";

/// Version of the seal.
pub const VERDICT_SEAL_CONTRACT: &str = "extraction-verdict-seal-v1";

/// Prefix of every integrity failure, so it can be told apart from an
/// ordinary validation error and from a grounding outcome.
pub const INTEGRITY_FAILURE_PREFIX: &str = "extraction_integrity:";

/// One staged claim as sealed: its position in the proposal and the
/// fingerprint of the receipt it holds, if any.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedClaim {
    /// Position of the claim in the extractor's proposal.
    pub proposal_index: usize,
    /// Fingerprint of the claim's support receipt; `None` when it holds none.
    pub receipt: Option<String>,
}

/// What the producer sealed about one staged extraction artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerdictSeal {
    /// [`VERDICT_SEAL_CONTRACT`].
    pub contract: String,
    /// Revision the proposal was verified against.
    pub revision_id: String,
    /// Node the proposal was verified against.
    pub node_id: String,
    /// SHA-256 over the canonical form of the staged verdict records.
    pub records_sha256: String,
    /// The staged claims, in staged order.
    pub staged: Vec<SealedClaim>,
    /// Identity of the verification, as recorded in the verdict records.
    pub verifier: Option<String>,
    /// The verification settings in force for the run (evidence context,
    /// unsupported-claims policy, occurrence rule, zone). Sealed for the
    /// record; validation never compares them with the validating process.
    pub settings: Value,
}

/// SHA-256 over a canonical rendering of `value`: object keys sorted, no
/// insignificant whitespace. Independent of the key order a store returns.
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
            other => out.push_str(&other.to_string()),
        }
    }
    let mut canonical = String::new();
    write(value, &mut canonical);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// Whether a staged assertion is the proposed claim of `record`: the same
/// subject, predicate, object and literal.
fn is_claim(record: &ClaimVerdictRecord, assertion: &SerializedRawAssertion) -> bool {
    let text = |key: &str| record.claim.get(key).and_then(Value::as_str);
    let literal = serde_json::to_value(&assertion.typed_object_literal).unwrap_or(Value::Null);
    text("subject") == Some(assertion.subject_text.as_str())
        && text("predicate") == Some(assertion.predicate_text.as_str())
        && text("object") == assertion.object_text.as_deref()
        && record.claim.get("literal").unwrap_or(&Value::Null) == &literal
}

/// Build the seal of an extraction about to be staged.
///
/// # Errors
///
/// `PipelineError::ValidationError` when the staged assertions are not, in
/// order, claims of the recorded proposal.
pub(crate) fn build_seal(
    revision_id: &RecordId,
    node_id: &RecordId,
    records: &[ClaimVerdictRecord],
    assertions: &[SerializedRawAssertion],
    indices: &[usize],
    settings: Value,
) -> Result<VerdictSeal, PipelineError> {
    // The producer states which proposed claim each staged assertion is;
    // the statement must be complete, ordered and true of the content.
    let consistent = indices.len() == assertions.len()
        && indices.windows(2).all(|pair| pair[0] < pair[1])
        && indices.iter().zip(assertions).all(|(index, assertion)| {
            records
                .get(*index)
                .is_some_and(|record| is_claim(record, assertion))
        });
    if !consistent {
        return Err(PipelineError::ValidationError(
            "Staged assertions are not, in order, claims of the verified proposal".into(),
        ));
    }
    let records_value = serde_json::to_value(records)
        .map_err(|error| PipelineError::ValidationError(error.to_string()))?;
    Ok(VerdictSeal {
        contract: VERDICT_SEAL_CONTRACT.to_string(),
        revision_id: revision_id.to_string(),
        node_id: node_id.to_string(),
        records_sha256: canonical_sha256(&records_value),
        staged: indices
            .iter()
            .zip(assertions)
            .map(|(proposal_index, assertion)| SealedClaim {
                proposal_index: *proposal_index,
                receipt: assertion
                    .support_verification
                    .as_ref()
                    .map(|receipt| receipt.fingerprint().to_string()),
            })
            .collect(),
        verifier: records.iter().find_map(|record| record.verifier.clone()),
        settings,
    })
}

/// Seal `seal` for `artifact_id` in the work run that produces the artifact.
/// A seal already present for the artifact must be identical.
///
/// # Errors
///
/// Storage errors; `PipelineError::ValidationError` when the run is missing
/// or already holds a different seal for the artifact.
pub(crate) async fn write_seal(
    storage: &StorageClient,
    space_id: &str,
    work_run_id: &RecordId,
    artifact_id: &RecordId,
    seal: &VerdictSeal,
) -> Result<(), PipelineError> {
    let repo = WorkRunRepository::new(storage.clone());
    let mut run = repo
        .get(space_id, work_run_id)
        .await
        .map_err(PipelineError::StorageError)?
        .ok_or_else(|| {
            PipelineError::ValidationError("Extraction run to seal is missing".into())
        })?;
    let value = serde_json::to_value(seal)
        .map_err(|error| PipelineError::ValidationError(error.to_string()))?;
    let seals = run
        .metrics
        .custom
        .entry(VERDICT_SEALS_KEY.to_string())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    let Some(map) = seals.as_object_mut() else {
        return Err(PipelineError::ValidationError(
            "Extraction run holds unreadable verdict seals".into(),
        ));
    };
    let key = artifact_id.to_string();
    match map.get(&key) {
        Some(existing) if existing == &value => return Ok(()),
        Some(_) => {
            return Err(PipelineError::ValidationError(
                "Extraction run already seals a different proposal for this artifact".into(),
            ))
        }
        None => {
            map.insert(key, value);
        }
    }
    repo.update(space_id, work_run_id, run)
        .await
        .map_err(PipelineError::StorageError)?;
    Ok(())
}

/// The reason, if any, why a staged extraction artifact disagrees with what
/// its producing run sealed. `None`: the artifact is intact, or it is earlier
/// work that never had a seal or records.
///
/// # Errors
///
/// Storage errors only. Every disagreement is returned as a reason.
pub(crate) async fn integrity_failure(
    storage: &StorageClient,
    space_id: &str,
    artifact: &WorkArtifact,
) -> Result<Option<String>, PipelineError> {
    let run = WorkRunRepository::new(storage.clone())
        .get(space_id, artifact.work_run.id())
        .await
        .map_err(PipelineError::StorageError)?;
    let sealed = run
        .as_ref()
        .and_then(|run| run.metrics.custom.get(VERDICT_SEALS_KEY))
        .and_then(|seals| seals.get(artifact.base.id.to_string()));
    Ok(seal_disagreement(sealed, artifact))
}

/// Compare a staged artifact with the seal found for it in its run.
fn seal_disagreement(sealed: Option<&Value>, artifact: &WorkArtifact) -> Option<String> {
    let staged_records = artifact
        .data
        .get(CLAIM_VERDICTS_ARTIFACT_KEY)
        .filter(|records| !records.is_null());
    let Some(sealed) = sealed else {
        // No seal: earlier work or the new settings were off. Such a payload
        // has no verdict records; records without a seal vouch for nothing.
        return staged_records
            .is_some()
            .then(|| "verdict records are present but the producing run sealed none".into());
    };
    let Ok(seal) = serde_json::from_value::<VerdictSeal>(sealed.clone()) else {
        return Some("the run's verdict seal is unreadable".into());
    };
    if seal.contract != VERDICT_SEAL_CONTRACT {
        return Some("the run's verdict seal has an unknown contract".into());
    }
    let Ok(payload) = serde_json::from_value::<ExtractionArtifactData>(artifact.data.clone())
    else {
        return Some("the staged payload is unreadable".into());
    };
    if payload.revision_id != seal.revision_id || payload.node_id != seal.node_id {
        return Some("the staged payload names another revision or node than was verified".into());
    }
    let Some(staged_records) = staged_records else {
        return Some("the run requires verdict records and the staged payload has none".into());
    };
    if canonical_sha256(staged_records) != seal.records_sha256 {
        return Some("the staged verdict records differ from the sealed ones".into());
    }
    let Ok(records) = serde_json::from_value::<Vec<ClaimVerdictRecord>>(staged_records.clone())
    else {
        return Some("the staged verdict records are unreadable".into());
    };
    if records.iter().enumerate().any(|(index, record)| {
        record.contract != CLAIM_VERDICT_CONTRACT || record.proposal_index != index
    }) {
        return Some("the verdict records have an unknown contract or order".into());
    }
    // Exact ordered equality of the staged claims with the sealed ones,
    // including multiplicity, and of the receipt each one holds.
    if payload.assertions.len() != seal.staged.len() {
        return Some("the staged claims are not the sealed set".into());
    }
    for (assertion, sealed_claim) in payload.assertions.iter().zip(&seal.staged) {
        let Some(record) = records.get(sealed_claim.proposal_index) else {
            return Some("a sealed claim is outside the recorded proposal".into());
        };
        if !is_claim(record, assertion) {
            return Some("a staged claim is not the sealed claim at its position".into());
        }
        let receipt = assertion.support_verification.as_ref();
        if receipt.map(|receipt| receipt.fingerprint()) != sealed_claim.receipt.as_deref() {
            return Some("a staged claim does not hold the sealed receipt".into());
        }
        if let Some(receipt) = receipt {
            if record.disposition != ClaimDisposition::Accepted || record.supported != Some(true) {
                return Some("a receipt sits on a claim the verifier did not accept".into());
            }
            if record.verifier.as_deref() != Some(receipt.verifier_identity())
                || record.verifier != seal.verifier
            {
                return Some("a receipt names another verification than was sealed".into());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use serde_json::json;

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
            proposal[index].support_verification = Some(SupportVerification::verified(
                &proposal[index],
                "verifier-a",
            ));
        }
        let records = claim_verdict_records(
            &proposed,
            &proposal,
            &[0, 1, 2],
            &[(0, true, None), (1, false, None), (2, true, None)],
            Some("digest"),
            Some("verifier-a"),
        );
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
                json!({"evidence_context": "document", "unsupported_claims": "drop"}),
            )
            .expect("seal");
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
            event_lineage_key: None,
            subject_entity_id: None,
            subject_entity_type: None,
            object_entity_id: None,
            object_entity_type: None,
            significance: None,
        };
        let mut proposal = vec![claim("stopped"), claim("running")];
        let proposed = ProposedClaim::snapshot(&proposal);
        proposal[1].support_verification =
            Some(SupportVerification::verified(&proposal[1], "verifier-a"));
        let records = claim_verdict_records(
            &proposed,
            &proposal,
            &[0, 1],
            &[(0, false, None), (1, true, None)],
            Some("digest"),
            Some("verifier-a"),
        );
        let staged = vec![serialized(&proposal[1])];
        let seal = build_seal(&revision, &node, &records, &staged, &[1], json!({})).expect("seal");
        assert_eq!(seal.staged.len(), 1);
        assert_eq!(seal.staged[0].proposal_index, 1);
        assert!(seal.staged[0].receipt.is_some());
        // The refused claim's position is not the staged claim, and a
        // statement that is incomplete or out of order seals nothing.
        for wrong in [&[0][..], &[][..], &[0, 1][..]] {
            assert!(build_seal(&revision, &node, &records, &staged, wrong, json!({})).is_err());
        }
        let both = vec![serialized(&proposal[0]), serialized(&proposal[1])];
        assert!(build_seal(&revision, &node, &records, &both, &[1, 0], json!({})).is_err());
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
