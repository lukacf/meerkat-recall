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
    /// Unsupported claims are removed from every proposal; no repair is
    /// requested for them.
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
/// removed. `is_repair`: the proposal answers a repair request.
///
/// A claim is kept only when its own receipt validates against it, the same
/// test promotion applies. Removal is by that test alone, never by a stored
/// index or an earlier verdict.
pub(crate) fn apply_unsupported_claims_policy(
    assertions: &mut Vec<RawAssertion>,
    policy: UnsupportedClaims,
    is_repair: bool,
) -> usize {
    let drops = match policy {
        UnsupportedClaims::Reject => false,
        UnsupportedClaims::DropAfterRepair => is_repair,
        UnsupportedClaims::Drop => true,
    };
    if !drops {
        return 0;
    }
    let before = assertions.len();
    assertions.retain(|assertion| assertion.validate_support().is_ok());
    before - assertions.len()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use crate::extraction::{AssertionValidator, SupportVerification};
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
            event_lineage_key: None,
            subject_entity_id: None,
            subject_entity_type: None,
            object_entity_id: None,
            object_entity_type: None,
            significance: None,
        }
    }

    /// A proposal of three claims: supported, unsupported, and one whose
    /// receipt was minted for a different claim.
    fn proposal() -> Vec<RawAssertion> {
        let mut supported = claim("The pump", 0, 14);
        supported.support_verification =
            Some(SupportVerification::verified(&supported, "fixture"));
        let unsupported = claim("The valve", 15, 33);
        let mut moved = claim("The tank", 15, 33);
        moved.support_verification = Some(SupportVerification::verified(&supported, "fixture"));
        vec![supported, unsupported, moved]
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
            let mut assertions = proposal();
            let untouched = assertions.clone();
            assert_eq!(
                apply_unsupported_claims_policy(
                    &mut assertions,
                    UnsupportedClaims::Reject,
                    is_repair
                ),
                0
            );
            assert_eq!(assertions, untouched);
        }
    }

    #[test]
    fn drop_after_repair_keeps_a_first_proposal_and_trims_only_the_repair() {
        let mut first = proposal();
        assert_eq!(
            apply_unsupported_claims_policy(&mut first, UnsupportedClaims::DropAfterRepair, false),
            0
        );
        assert_eq!(first.len(), 3, "the first proposal still goes to repair");

        let mut repair = proposal();
        assert_eq!(
            apply_unsupported_claims_policy(&mut repair, UnsupportedClaims::DropAfterRepair, true),
            2
        );
        assert_eq!(subjects(&repair), ["The pump"]);
    }

    #[test]
    fn drop_keeps_only_claims_whose_own_receipt_validates() {
        for is_repair in [false, true] {
            let mut assertions = proposal();
            assert_eq!(
                apply_unsupported_claims_policy(
                    &mut assertions,
                    UnsupportedClaims::Drop,
                    is_repair
                ),
                2
            );
            // The claim without a receipt and the claim carrying another
            // claim's receipt are both gone; the kept claim still validates.
            assert_eq!(subjects(&assertions), ["The pump"]);
            assert!(assertions[0].validate_support().is_ok());
        }
    }

    #[test]
    fn drop_can_leave_an_empty_proposal_and_never_supplies_support() {
        let mut assertions = vec![claim("The valve", 15, 33)];
        assert_eq!(
            apply_unsupported_claims_policy(&mut assertions, UnsupportedClaims::Drop, false),
            1
        );
        assert!(assertions.is_empty());
    }
}
