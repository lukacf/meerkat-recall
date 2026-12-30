//! Extraction framework for document assertion extraction.
//!
//! Per spec: Extractors transform document nodes into raw assertions
//! that are later resolved to entities.
//!
//! The extraction architecture follows the plugin model:
//! - Extractors declare manifests specifying capabilities and constraints
//! - Core provides the pipeline stage and storage
//! - Extraction logic is implemented by extractor plugins

mod action_disposition;
pub use action_disposition::*;
mod allowed_tools;
mod extractor;
mod plan;
pub(crate) mod support;
pub(crate) mod support_context;
pub(crate) mod unsupported_claims;
mod validator;
mod verification_snapshot;

#[cfg(feature = "meerkat-extraction")]
mod agentic_extractor;
#[cfg(feature = "meerkat-extraction")]
mod failure;

pub use allowed_tools::*;
pub(crate) use extractor::ExtractionRepairContext;
pub use extractor::*;
pub use plan::*;
pub(crate) use support::occurrence_rule_enabled;
#[cfg(test)]
pub(crate) use support::occurrence_rule_from;
pub use support::EVENT_PROJECTION_REQUIRE_EVIDENCE_ENV;
pub use support::{
    verify_assertion_support, AssertionSupportVerifier, OccurrenceEvidence,
    OccurrenceSupportVerdict, OccurrenceVerification, SupportCandidate, SupportVerdict,
    SupportVerification, OCCURRENCE_CONTRACT_VERSION, SUPPORT_VERIFIER_VERSION,
};
pub use support_context::{
    configured_support_evidence_context, new_verification_contract, parse_support_evidence_context,
    ClaimDisposition, ClaimVerdictRecord, EvidenceShown, GuidanceOrigin, SupportEvidenceContext,
    CLAIM_VERDICT_CONTRACT, SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES, SUPPORT_EVIDENCE_CONTEXT_ENV,
};
pub use unsupported_claims::{
    configured_unsupported_claims, parse_unsupported_claims, UnsupportedClaims,
    UNSUPPORTED_CLAIMS_ENV,
};
pub use validator::*;
pub use verification_snapshot::{
    SnapshotEvidenceContext, SnapshotUnsupportedClaims, VerificationSnapshot,
    VERIFICATION_SNAPSHOT_VERSION,
};

#[cfg(feature = "meerkat-extraction")]
pub use agentic_extractor::*;

// Only malformed model proposals and support decisions carry this code.
// Authority, request correlation and immutable input checks stay separate.
fn invalid_model_output(detail: &'static str) -> crate::PipelineError {
    crate::PipelineError::ExtractionFailure {
        stage: "output_validation",
        code: "extraction_output_invalid",
        detail: detail.into(),
    }
}

/// Recognize a monetary amount only when the currency marker qualifies the entire label.
/// Both callers pass trimmed, lower-case text.
pub(crate) fn is_currency_amount(label: &str) -> bool {
    ["kr", "sek", "usd", "eur", "gbp", "$", "€", "£"]
        .iter()
        .filter_map(|unit| {
            label
                .strip_prefix(unit)
                .or_else(|| label.strip_suffix(unit))
        })
        .any(|amount| {
            amount.bytes().any(|byte| byte.is_ascii_digit())
                && amount.chars().all(|ch| {
                    ch.is_ascii_digit()
                        || ch.is_whitespace()
                        || matches!(ch, '.' | ',' | '+' | '-' | '\'' | '’')
                })
        })
}
