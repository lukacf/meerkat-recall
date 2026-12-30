//! What happens to claims the independent verifier did not support.
//!
//! The default contract rejects the whole proposal of a text window when any
//! claim in it lacks support, asks the extractor once for a complete new
//! proposal, and withholds the window when that one is rejected again. A
//! window with many correct claims and one unsupported claim can therefore
//! publish nothing.
//!
//! The other policies remove unsupported claims from the proposal instead,
//! so the supported claims of the same window are published. They never
//! publish an unsupported claim and never mint or keep a receipt: a claim
//! stays only when its own receipt validates against it.

use super::RawAssertion;
use crate::error::PipelineError;

/// Environment variable that selects the policy: `reject` (default; also
/// unset or blank), `drop_after_repair` or `drop`.
pub const UNSUPPORTED_CLAIMS_ENV: &str = "PIPELINE_UNSUPPORTED_CLAIMS";

/// Policy for claims without a valid support receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnsupportedClaims {
    /// One unsupported claim rejects the window's proposal; one repair; a
    /// second rejection withholds the window.
    #[default]
    Reject,
    /// The first proposal is rejected and repaired as with `Reject`. Claims
    /// still unsupported in the repair proposal are removed from it.
    DropAfterRepair,
    /// A claim the verifier explicitly refused is removed from a first
    /// proposal that it otherwise decided in full; no repair is requested
    /// for it. A first proposal it did not decide in full (every claim
    /// refused, a claim with invalid evidence, a supported claim without a
    /// receipt) is kept whole and takes the one repair, from whose proposal
    /// unsupported claims are removed.
    Drop,
}

/// Read the setting of [`UNSUPPORTED_CLAIMS_ENV`].
///
/// # Errors
///
/// `PipelineError::ConfigError` for a value that is not blank and not one of
/// the three policies, or that is present but not valid Unicode. The value
/// is not echoed. An invalid setting never selects a dropping policy.
pub fn parse_unsupported_claims(
    read: Result<String, std::env::VarError>,
) -> Result<UnsupportedClaims, PipelineError> {
    let invalid = || {
        PipelineError::ConfigError(format!(
            "unsupported_claims_invalid: {UNSUPPORTED_CLAIMS_ENV} must be `reject`, `drop_after_repair` or `drop`"
        ))
    };
    match read {
        Err(std::env::VarError::NotPresent) => Ok(UnsupportedClaims::Reject),
        Err(std::env::VarError::NotUnicode(_)) => Err(invalid()),
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "" | "reject" => Ok(UnsupportedClaims::Reject),
            "drop_after_repair" => Ok(UnsupportedClaims::DropAfterRepair),
            "drop" => Ok(UnsupportedClaims::Drop),
            _ => Err(invalid()),
        },
    }
}

/// The configured policy of this process.
///
/// # Errors
///
/// See [`parse_unsupported_claims`].
pub fn configured_unsupported_claims() -> Result<UnsupportedClaims, PipelineError> {
    parse_unsupported_claims(std::env::var(UNSUPPORTED_CLAIMS_ENV))
}

/// Apply `policy` to a verified proposal and return how many claims were
/// removed. `records` are the verdict records of the same proposal, in
/// proposal order (one per claim of `assertions` as verified). `is_repair`:
/// the proposal answers a repair request.
///
/// A FIRST proposal under `Drop` loses only claims the verifier explicitly
/// refused, and only when it is a mixed proposal: at least one claim was
/// accepted and every claim was actually judged. It is left whole, so that
/// the window is rejected and the one bounded repair runs as under `Reject`,
/// when
///
/// - nothing was accepted (an all-negative proposal is not turned into an
///   empty one), or
/// - a claim never reached the verifier because its evidence failed the
///   exact checks, or holds a positive decision without a receipt. Malformed
///   evidence is not a refusal; the extractor gets its chance to correct it.
///
/// A REPAIR proposal under either dropping policy keeps exactly the claims
/// whose own receipt validates, the test promotion applies. The correction
/// was bounded and has been used; what is still unsupported is not published.
///
/// No receipt is minted, kept or moved here.
#[cfg(test)]
pub(crate) fn apply_unsupported_claims_policy(
    assertions: &mut Vec<RawAssertion>,
    records: &[super::ClaimVerdictRecord],
    policy: UnsupportedClaims,
    is_repair: bool,
) -> usize {
    let before = assertions.len();
    before - staged_after_policy(assertions, records, policy, is_repair).len()
}

/// The proposal positions that `policy` requires to be staged, derived from
/// the complete verdicts alone: independent of what a producer kept.
///
/// - `Reject`, and the first proposal under `DropAfterRepair`: the whole
///   proposal. It is publishable only when every claim was accepted.
/// - The first proposal under `Drop`: the accepted claims when the verifier
///   accepted at least one and decided every claim (no invalid evidence, no
///   supported claim without a receipt); otherwise the whole proposal, which
///   then takes the one repair.
/// - A repair proposal under either dropping policy: the accepted claims.
pub(crate) fn required_positions(
    records: &[super::ClaimVerdictRecord],
    policy: UnsupportedClaims,
    is_repair: bool,
) -> Vec<usize> {
    use super::ClaimDisposition;
    let all = || (0..records.len()).collect::<Vec<_>>();
    let accepted = || {
        records
            .iter()
            .enumerate()
            .filter(|(_, record)| record.disposition == ClaimDisposition::Accepted)
            .map(|(index, _)| index)
            .collect::<Vec<_>>()
    };
    match (policy, is_repair) {
        (UnsupportedClaims::Reject, _) | (UnsupportedClaims::DropAfterRepair, false) => all(),
        (UnsupportedClaims::Drop, false) => {
            let undecided = records.iter().any(|record| {
                matches!(
                    record.disposition,
                    ClaimDisposition::InvalidEvidence | ClaimDisposition::SupportedWithoutReceipt
                )
            });
            let accepted = accepted();
            if accepted.is_empty() || undecided {
                all()
            } else {
                accepted
            }
        }
        (UnsupportedClaims::DropAfterRepair | UnsupportedClaims::Drop, true) => accepted(),
    }
}

/// [`apply_unsupported_claims_policy`], returning the positions in the
/// verified proposal of the claims that remain, in order.
pub(crate) fn staged_after_policy(
    assertions: &mut Vec<RawAssertion>,
    records: &[super::ClaimVerdictRecord],
    policy: UnsupportedClaims,
    is_repair: bool,
) -> Vec<usize> {
    use super::ClaimDisposition;
    let all: Vec<usize> = (0..assertions.len()).collect();
    let keep: Vec<bool> = match (policy, is_repair) {
        (UnsupportedClaims::Reject, _) | (UnsupportedClaims::DropAfterRepair, false) => {
            return all;
        }
        (UnsupportedClaims::Drop, false) => {
            let complete = records.len() == assertions.len();
            let accepted = records
                .iter()
                .any(|record| record.disposition == ClaimDisposition::Accepted);
            let undecided = records.iter().any(|record| {
                matches!(
                    record.disposition,
                    ClaimDisposition::InvalidEvidence | ClaimDisposition::SupportedWithoutReceipt
                )
            });
            if !complete || !accepted || undecided {
                return all;
            }
            // Removed only on an explicit refusal; an accepted claim must
            // also still hold its receipt.
            assertions
                .iter()
                .zip(records)
                .map(|(assertion, record)| {
                    record.disposition == ClaimDisposition::Accepted
                        && assertion.validate_support().is_ok()
                })
                .collect()
        }
        (UnsupportedClaims::DropAfterRepair | UnsupportedClaims::Drop, true) => assertions
            .iter()
            .map(|assertion| assertion.validate_support().is_ok())
            .collect(),
    };
    let mut position = 0;
    assertions.retain(|_| {
        position += 1;
        keep[position - 1]
    });
    all.into_iter().filter(|index| keep[*index]).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use crate::extraction::support_context::{claim_verdict_records, ProposedClaim};
    use crate::extraction::{AssertionValidator, ClaimVerdictRecord, SupportVerification};
    use elephant_types::records::assertion::EvidenceSpan;
    use elephant_types::{Link, RecordId, TableName};

    const TEXT: &str = "The pump runs. The valve is open.";

    fn claim(subject: &str, start: usize, end: usize) -> RawAssertion {
        RawAssertion {
            support_verification: None,
            subject_text: subject.into(),
            predicate_text: "has_state".into(),
            object_text: None,
            object_literal: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                start: u32::try_from(start).unwrap(),
                end: u32::try_from(end).unwrap(),
                quote_hash: AssertionValidator::hash_quote(&TEXT[start..end]),
            },
            confidence: 0.9,
            quote: Some(TEXT[start..end].into()),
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

    /// A verified proposal and its records. `verdicts[i]`: `Some(supported)`
    /// when claim `i` reached the verifier, `None` when its evidence was
    /// invalid and it was never asked.
    fn verified(verdicts: &[Option<bool>]) -> (Vec<RawAssertion>, Vec<ClaimVerdictRecord>) {
        let subjects = ["The pump", "The valve", "The tank", "The pipe"];
        let mut assertions: Vec<RawAssertion> = verdicts
            .iter()
            .enumerate()
            .map(|(index, _)| claim(subjects[index], 0, 14))
            .collect();
        let proposed = ProposedClaim::snapshot(&assertions);
        for (assertion, verdict) in assertions.iter_mut().zip(verdicts) {
            if *verdict == Some(true) {
                assertion.support_verification =
                    Some(SupportVerification::verified(assertion, "fixture"));
            }
        }
        let asked: Vec<usize> = verdicts
            .iter()
            .enumerate()
            .filter_map(|(index, verdict)| verdict.map(|_| index))
            .collect();
        let decided: Vec<(usize, bool, Option<bool>)> = verdicts
            .iter()
            .enumerate()
            .filter_map(|(index, verdict)| verdict.map(|supported| (index, supported, None)))
            .collect();
        let records = claim_verdict_records(
            &proposed,
            &assertions,
            &asked,
            &decided,
            None,
            Some("fixture"),
        );
        (assertions, records)
    }

    fn subjects(assertions: &[RawAssertion]) -> Vec<&str> {
        assertions
            .iter()
            .map(|assertion| assertion.subject_text.as_str())
            .collect()
    }

    #[test]
    fn unsupported_claims_setting_defaults_to_reject_and_refuses_unknown_values() {
        use std::env::VarError;
        let parse = parse_unsupported_claims;
        assert_eq!(
            parse(Err(VarError::NotPresent)).unwrap(),
            UnsupportedClaims::Reject
        );
        for reject in ["", " ", "reject", " REJECT "] {
            assert_eq!(parse(Ok(reject.into())).unwrap(), UnsupportedClaims::Reject);
        }
        assert_eq!(
            parse(Ok("drop_after_repair".into())).unwrap(),
            UnsupportedClaims::DropAfterRepair
        );
        assert_eq!(parse(Ok(" Drop ".into())).unwrap(), UnsupportedClaims::Drop);
        for bad in ["dropall", "true", "keep", "drop-after-repair"] {
            let error = parse(Ok(bad.into())).unwrap_err().to_string();
            assert!(error.contains("unsupported_claims_invalid"));
            assert!(!error.contains(&format!("`{bad}`")));
        }
        assert!(parse(Err(VarError::NotUnicode("x".into()))).is_err());
    }

    #[test]
    fn reject_policy_leaves_every_proposal_untouched() {
        for is_repair in [false, true] {
            let (mut assertions, records) = verified(&[Some(true), Some(false), None]);
            let untouched = assertions.clone();
            assert_eq!(
                apply_unsupported_claims_policy(
                    &mut assertions,
                    &records,
                    UnsupportedClaims::Reject,
                    is_repair
                ),
                0
            );
            assert_eq!(assertions, untouched);
        }
    }

    #[test]
    fn drop_removes_explicit_refusals_from_a_mixed_first_proposal_only() {
        // Mixed and fully judged: the refused claim goes, the accepted stay.
        let (mut assertions, records) = verified(&[Some(true), Some(false), Some(true)]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut assertions,
                &records,
                UnsupportedClaims::Drop,
                false
            ),
            1
        );
        assert_eq!(subjects(&assertions), ["The pump", "The tank"]);
        assert!(assertions
            .iter()
            .all(|assertion| assertion.validate_support().is_ok()));
    }

    #[test]
    fn drop_leaves_an_all_negative_first_proposal_whole_for_the_bounded_repair() {
        let (mut assertions, records) = verified(&[Some(false), Some(false)]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut assertions,
                &records,
                UnsupportedClaims::Drop,
                false
            ),
            0
        );
        // Not an empty proposal: the window is rejected and repaired as
        // under the default policy.
        assert_eq!(assertions.len(), 2);
    }

    #[test]
    fn drop_does_not_treat_malformed_evidence_as_a_refusal() {
        // One accepted claim, one explicit refusal, and one claim whose
        // evidence never reached the verifier: nothing is removed, so the
        // extractor gets the bounded correction for the malformed claim.
        let (mut assertions, records) = verified(&[Some(true), Some(false), None]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut assertions,
                &records,
                UnsupportedClaims::Drop,
                false
            ),
            0
        );
        assert_eq!(assertions.len(), 3);
        // The same holds when the records do not cover the proposal.
        let (mut assertions, records) = verified(&[Some(true), Some(false)]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut assertions,
                &records[..1],
                UnsupportedClaims::Drop,
                false
            ),
            0
        );
        assert_eq!(assertions.len(), 2);
    }

    #[test]
    fn a_repair_proposal_keeps_exactly_the_claims_with_a_valid_receipt() {
        for policy in [UnsupportedClaims::DropAfterRepair, UnsupportedClaims::Drop] {
            let (mut assertions, records) = verified(&[Some(true), Some(false), None]);
            // A receipt minted for another claim does not validate either.
            let (other, _) = verified(&[Some(true)]);
            assertions[2].support_verification = other[0].support_verification.clone();
            assert_eq!(
                apply_unsupported_claims_policy(&mut assertions, &records, policy, true),
                2
            );
            assert_eq!(subjects(&assertions), ["The pump"]);
        }
        // The first proposal is untouched under drop_after_repair.
        let (mut first, records) = verified(&[Some(true), Some(false)]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut first,
                &records,
                UnsupportedClaims::DropAfterRepair,
                false
            ),
            0
        );
        assert_eq!(first.len(), 2);
        // A repair can end empty; the caller withholds the window then.
        let (mut all_refused, records) = verified(&[Some(false)]);
        assert_eq!(
            apply_unsupported_claims_policy(
                &mut all_refused,
                &records,
                UnsupportedClaims::Drop,
                true
            ),
            1
        );
        assert!(all_refused.is_empty());
    }

    /// The positions a producer keeps and the positions the verdicts
    /// require are the same thing, derived twice: once while the proposal
    /// is trimmed, once from the records alone for the seal.
    #[test]
    fn the_positions_the_verdicts_require_are_the_positions_the_policy_keeps() {
        use UnsupportedClaims::{Drop, DropAfterRepair, Reject};
        let proposals: [&[Option<bool>]; 7] = [
            &[],
            &[Some(true), Some(true)],
            &[Some(true), Some(false), Some(true)],
            &[Some(false), Some(false)],
            &[Some(true), None],
            &[Some(false), None],
            &[None],
        ];
        for verdicts in proposals {
            for policy in [Reject, DropAfterRepair, Drop] {
                for is_repair in [false, true] {
                    let (mut assertions, records) = verified(verdicts);
                    let kept = staged_after_policy(&mut assertions, &records, policy, is_repair);
                    assert_eq!(
                        required_positions(&records, policy, is_repair),
                        kept,
                        "{verdicts:?} {policy:?} repair={is_repair}"
                    );
                }
            }
        }
        // The two controls by name. A mixed first proposal under reject is
        // required whole; an all-negative first proposal under drop too.
        let (_, mixed) = verified(&[Some(true), Some(false), Some(true)]);
        assert_eq!(required_positions(&mixed, Reject, false), [0, 1, 2]);
        assert_eq!(required_positions(&mixed, Drop, false), [0, 2]);
        let (_, negative) = verified(&[Some(false), Some(false)]);
        assert_eq!(required_positions(&negative, Drop, false), [0, 1]);
        assert_eq!(
            required_positions(&negative, Drop, true),
            Vec::<usize>::new()
        );
    }
}
