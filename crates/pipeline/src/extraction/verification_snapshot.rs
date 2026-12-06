//! The verification settings of one extraction attempt, frozen once.
//!
//! The evidence context, the unsupported-claims policy and the occurrence
//! rule decide what the verifier is asked, what a refusal does to a proposal
//! and whether a supported claim may open a timeline event. A process may be
//! restarted with other settings between the moment a proposal is verified
//! and the moment it is published. The settings are therefore read once,
//! before the extractor is dispatched, and travel with the attempt: the
//! extractor, the staged payload's seal, validation and publication all use
//! this snapshot and never read the process settings again.

use serde::{Deserialize, Serialize};

use super::support_context::{SupportEvidenceContext, VerifierSettings};
use super::unsupported_claims::UnsupportedClaims;
use crate::error::PipelineError;

/// Version of [`VerificationSnapshot`].
pub const VERIFICATION_SNAPSHOT_VERSION: &str = "extraction-verification-settings-v1";

/// Name of the setting that declares the zone of offset-less source times.
const SOURCE_LOCAL_TIMEZONE_SETTING: &str = "PIPELINE_SOURCE_LOCAL_TIMEZONE";

/// The frozen verification settings of one extraction attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerificationSnapshot {
    /// [`VERIFICATION_SNAPSHOT_VERSION`].
    pub version: String,
    /// What the verifier may read besides each quote, as configured. The
    /// context actually used for a batch can be narrower and is recorded
    /// with that batch.
    pub evidence_context: SnapshotEvidenceContext,
    /// What happens to claims without a valid support receipt.
    pub unsupported_claims: SnapshotUnsupportedClaims,
    /// Whether the verifier decides occurrences and a new timeline event
    /// needs such a decision.
    pub occurrence_rule: bool,
    /// The declared zone of offset-less source times, by IANA name.
    pub local_timezone: Option<String>,
}

/// Serialized form of [`SupportEvidenceContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotEvidenceContext {
    /// See [`SupportEvidenceContext::Quote`].
    Quote,
    /// See [`SupportEvidenceContext::Document`].
    Document,
}

/// Serialized form of [`UnsupportedClaims`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotUnsupportedClaims {
    /// See [`UnsupportedClaims::Reject`].
    Reject,
    /// See [`UnsupportedClaims::DropAfterRepair`].
    DropAfterRepair,
    /// See [`UnsupportedClaims::Drop`].
    Drop,
}

impl VerificationSnapshot {
    /// A snapshot of the given settings.
    #[must_use]
    pub fn new(
        evidence_context: SupportEvidenceContext,
        unsupported_claims: UnsupportedClaims,
        occurrence_rule: bool,
        local_timezone: Option<String>,
    ) -> Self {
        Self {
            version: VERIFICATION_SNAPSHOT_VERSION.to_string(),
            evidence_context: match evidence_context {
                SupportEvidenceContext::Quote => SnapshotEvidenceContext::Quote,
                SupportEvidenceContext::Document => SnapshotEvidenceContext::Document,
            },
            unsupported_claims: match unsupported_claims {
                UnsupportedClaims::Reject => SnapshotUnsupportedClaims::Reject,
                UnsupportedClaims::DropAfterRepair => SnapshotUnsupportedClaims::DropAfterRepair,
                UnsupportedClaims::Drop => SnapshotUnsupportedClaims::Drop,
            },
            occurrence_rule,
            local_timezone,
        }
    }

    /// The settings of this process, read once.
    ///
    /// # Errors
    ///
    /// `PipelineError::ConfigError` for a setting with an unknown value.
    pub fn from_env() -> Result<Self, PipelineError> {
        Ok(Self::new(
            super::support_context::configured_support_evidence_context()?,
            super::unsupported_claims::configured_unsupported_claims()?,
            super::support::occurrence_rule_enabled(),
            // Validated where extraction is configured; recorded here as set.
            std::env::var(SOURCE_LOCAL_TIMEZONE_SETTING)
                .ok()
                .map(|zone| zone.trim().to_string())
                .filter(|zone| !zone.is_empty()),
        ))
    }

    /// Whether this attempt is under the new verification contract and
    /// therefore produces the sealed verification format: correlated
    /// verifier requests, verdict records beside the staged claims and a
    /// seal in the producing run. This is the single decision point: the
    /// answer is that of [`super::new_verification_contract`] for the frozen
    /// settings, and correlation, records, the seal, validation and
    /// publication all take it from the snapshot.
    /// True as soon as any of the three settings that change verification
    /// or publication is away from its default. With all three at their
    /// defaults the attempt stages what it always staged and nothing is
    /// sealed. The zone alone does not select the format: it changes how a
    /// time is read at extraction and nothing at publication.
    #[must_use]
    pub const fn sealed_format(&self) -> bool {
        super::support_context::new_verification_contract(
            self.context(),
            self.policy(),
            self.occurrence_rule,
        )
    }

    /// The configured evidence context.
    #[must_use]
    pub const fn context(&self) -> SupportEvidenceContext {
        match self.evidence_context {
            SnapshotEvidenceContext::Quote => SupportEvidenceContext::Quote,
            SnapshotEvidenceContext::Document => SupportEvidenceContext::Document,
        }
    }

    /// The unsupported-claims policy.
    #[must_use]
    pub const fn policy(&self) -> UnsupportedClaims {
        match self.unsupported_claims {
            SnapshotUnsupportedClaims::Reject => UnsupportedClaims::Reject,
            SnapshotUnsupportedClaims::DropAfterRepair => UnsupportedClaims::DropAfterRepair,
            SnapshotUnsupportedClaims::Drop => UnsupportedClaims::Drop,
        }
    }

    /// The verifier's part of the snapshot.
    pub(crate) const fn verifier(&self) -> VerifierSettings {
        VerifierSettings {
            context: self.context(),
            occurrence_rule: self.occurrence_rule,
            new_contract: self.sealed_format(),
        }
    }

    /// Whether the snapshot is of a version this build understands.
    #[must_use]
    pub fn is_known_version(&self) -> bool {
        self.version == VERIFICATION_SNAPSHOT_VERSION
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    fn snapshot(
        context: SupportEvidenceContext,
        policy: UnsupportedClaims,
        occurrence: bool,
    ) -> VerificationSnapshot {
        VerificationSnapshot::new(context, policy, occurrence, None)
    }

    #[test]
    fn only_the_all_default_attempt_stays_on_the_unsealed_format() {
        use SupportEvidenceContext::{Document, Quote};
        use UnsupportedClaims::{Drop, DropAfterRepair, Reject};
        assert!(!snapshot(Quote, Reject, false).sealed_format());
        // A declared zone alone changes nothing that is verified or sealed.
        assert!(
            !VerificationSnapshot::new(Quote, Reject, false, Some("Europe/Stockholm".into()))
                .sealed_format()
        );
        for (context, policy, occurrence) in [
            // The occurrence rule alone: its decision must reach publication.
            (Quote, Reject, true),
            (Document, Reject, false),
            (Quote, Drop, false),
            (Quote, DropAfterRepair, false),
            (Document, Drop, true),
        ] {
            assert!(
                snapshot(context, policy, occurrence).sealed_format(),
                "{context:?} {policy:?} {occurrence}"
            );
        }
    }

    #[test]
    fn the_snapshot_round_trips_and_refuses_unknown_fields() {
        let frozen = snapshot(
            SupportEvidenceContext::Document,
            UnsupportedClaims::DropAfterRepair,
            true,
        );
        let value = serde_json::to_value(&frozen).expect("value");
        assert_eq!(
            value,
            serde_json::json!({
                "version": VERIFICATION_SNAPSHOT_VERSION,
                "evidence_context": "document",
                "unsupported_claims": "drop_after_repair",
                "occurrence_rule": true,
                "local_timezone": null,
            })
        );
        let read: VerificationSnapshot = serde_json::from_value(value.clone()).expect("read");
        assert_eq!(read, frozen);
        assert_eq!(read.verifier().context, SupportEvidenceContext::Document);
        assert!(read.verifier().occurrence_rule);
        let mut extended = value;
        extended["later_field"] = serde_json::json!(1);
        assert!(serde_json::from_value::<VerificationSnapshot>(extended).is_err());
    }
}
