//! Assertion types for raw extracted claims.
//!
//! Per spec §2.3 and §9.5, assertions are unresolved claims extracted from documents.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

use crate::error::TypeError;
use crate::records::base::BaseFields;
use crate::records::entity::Entity;
use crate::{Link, RecordId};

use super::doc_node::DocNode;
use super::doc_revision::DocRevision;

/// Temporal meaning of this particular cited claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TemporalKind {
    /// A fact described as holding, with no asserted end.
    StandingFact,
    /// Something that happened or was scheduled.
    Occurrence,
    /// A state whose duration is bounded by time or a condition.
    TimeLimitedState,
    /// An instruction, request, or obligation whose completion is unknown.
    Task,
}

impl From<TemporalKind> for crate::publication::StatementClass {
    fn from(kind: TemporalKind) -> Self {
        match kind {
            TemporalKind::StandingFact => Self::StandingFact,
            TemporalKind::Occurrence => Self::DatedOccurrence,
            TemporalKind::TimeLimitedState => Self::TimeLimitedState,
            TemporalKind::Task => Self::Task,
        }
    }
}

/// Source-supported temporal scope. Dates and conditions stay in the source's words.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemporalScope {
    /// Meaning of the supported claim.
    pub kind: TemporalKind,
    /// Verbatim basis within the assertion's existing citation.
    pub basis: String,
    /// Source-declared end date or condition, if stated.
    pub expected_end: Option<String>,
    /// Uncertainty of this claim, independently supported by its quotation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unconfirmed: Option<bool>,
}

impl TemporalScope {
    /// Both the classification and any stated ending must be grounded in this quote.
    #[must_use]
    pub fn grounded_in(&self, quote: &str) -> bool {
        !self.basis.trim().is_empty()
            && self.basis.len() <= 4096
            && quote.contains(&self.basis)
            && self.expected_end.as_deref().is_none_or(|end| {
                matches!(
                    self.kind,
                    TemporalKind::TimeLimitedState | TemporalKind::Task
                ) && !end.trim().is_empty()
                    && self.basis.contains(end)
            })
    }
}

/// A reviewer's present judgment. None of these outcomes closes an action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Currentness {
    /// Current evidence supports continued applicability.
    #[serde(alias = "still_current", alias = "current")]
    LikelyCurrent,
    /// Current evidence supports reduced reliance on this claim.
    LikelyLapsed,
    /// The reviewer found insufficient evidence to choose.
    NeedsConfirmation,
}

/// Authorized read projection of the latest applicable assessment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentnessAssessment {
    /// Opaque revision used to replace this review.
    pub version: String,
    /// Review conclusion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<Currentness>,
    /// Grounded classification of this claim. A document decision is contextual only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement_class: Option<crate::publication::StatementClass>,
    /// Per-claim uncertainty, independently agreed from the cited passages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unconfirmed: Option<bool>,
    /// Agreed next review instant for this claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_by: Option<DateTime<Utc>>,
    /// Source-owned context verified against the exact published input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document: Option<ReviewDocument>,
    /// Authenticated reviewer.
    pub reviewer: String,
    /// Time to which the assessment applies.
    pub as_of: DateTime<Utc>,
    /// Explanation of the judgement.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
    /// Assertions supplying the reviewer's evidence.
    pub evidence: Vec<crate::RecordId>,
}

/// Typed parts of the decision on the published document supporting a claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewDocument {
    /// Physical source owning this decision.
    pub source_id: crate::RecordId,
    /// Published source input, as distinct from the extracted document revision.
    pub decision_revision: String,
    /// Authenticated principal that committed the decision.
    pub committed_by: String,
    /// Primary class of the document.
    pub statement_class: crate::publication::StatementClass,
    /// Time to ask for a decision.
    pub review_by: DateTime<Utc>,
    /// End declared by the source.
    pub source_declared_end: Option<DateTime<Utc>>,
    /// Document-level uncertainty; the claim has its own assessment.
    pub unconfirmed: bool,
}

/// Resolution status of an assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionStatus {
    /// Not yet attempted resolution.
    #[default]
    Pending,
    /// Successfully resolved to entities.
    Resolved,
    /// Partially resolved (subject or object resolved, not both).
    Partial,
    /// Resolution abstained due to ambiguity/low confidence.
    Abstained,
    /// Resolution failed after max attempts.
    Failed,
    /// Replaced by a newer assertion from reprocessing.
    Superseded,
}

impl std::fmt::Display for ResolutionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => write!(f, "pending"),
            Self::Resolved => write!(f, "resolved"),
            Self::Partial => write!(f, "partial"),
            Self::Abstained => write!(f, "abstained"),
            Self::Failed => write!(f, "failed"),
            Self::Superseded => write!(f, "superseded"),
        }
    }
}

impl FromStr for ResolutionStatus {
    type Err = TypeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "resolved" => Ok(Self::Resolved),
            "partial" => Ok(Self::Partial),
            "abstained" => Ok(Self::Abstained),
            "failed" => Ok(Self::Failed),
            "superseded" => Ok(Self::Superseded),
            _ => Err(TypeError::InvalidEnumVariant {
                field: "resolution_status".to_string(),
                value: s.to_string(),
            }),
        }
    }
}

impl<'de> Deserialize<'de> for ResolutionStatus {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, Visitor};
        use std::fmt;

        struct ResolutionStatusVisitor;

        impl Visitor<'_> for ResolutionStatusVisitor {
            type Value = ResolutionStatus;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string for ResolutionStatus")
            }

            fn visit_str<E>(self, value: &str) -> Result<ResolutionStatus, E>
            where
                E: de::Error,
            {
                ResolutionStatus::from_str(value).map_err(|e| de::Error::custom(e.to_string()))
            }
        }

        deserializer.deserialize_any(ResolutionStatusVisitor)
    }
}

/// Retry state for assertion resolution.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AssertionRetryState {
    /// Number of resolution attempts.
    #[serde(default)]
    pub resolution_attempts: u32,

    /// When resolution was last attempted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_resolution_at: Option<DateTime<Utc>>,

    /// Reason for abstention (if abstained).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abstention_reason: Option<String>,
}

/// Evidence reference pointing to a span in a document revision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceSpan {
    /// The document revision containing the evidence.
    pub revision: Link<DocRevision>,

    /// The specific node within the revision (if applicable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<Link<DocNode>>,

    /// Start offset in the revision text (byte index).
    pub start: u32,

    /// End offset in the revision text (byte index).
    pub end: u32,

    /// Hash of the quoted text (for integrity, avoids storing raw quote).
    pub quote_hash: String,
}

/// A raw assertion extracted from a document.
///
/// Per spec §2.3: assertions are unresolved claims with raw mention strings.
/// They are resolved to entities in a later stage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Assertion {
    /// Base fields common to all records.
    #[serde(flatten)]
    pub base: BaseFields,

    /// Raw subject mention string (not yet resolved to entity).
    pub subject_text: String,

    /// Uncanonicalized predicate from extraction.
    pub predicate_raw: String,

    /// Canonical predicate ID (from predicate registry), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate_id: Option<String>,

    /// Raw object mention string (for entity-to-entity claims).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_text: Option<String>,

    /// Literal value (for entity-to-literal claims).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_literal: Option<serde_json::Value>,

    /// Evidence span pointing to source document.
    pub evidence: EvidenceSpan,

    /// When the asserted claim occurred in the real world (if known).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_event_time: Option<DateTime<Utc>>,

    /// When the document was observed/ingested.
    pub observed_at: DateTime<Utc>,

    /// When this assertion was extracted.
    pub asserted_at: DateTime<Utc>,

    /// Idempotency key for deduplication.
    pub assertion_key: String,

    /// Resolution status.
    #[serde(default)]
    pub resolution_status: ResolutionStatus,

    /// Method used to resolve (or abstain).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_method: Option<String>,

    /// Confidence of the resolution decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_confidence: Option<f32>,

    /// Retry state for resolution.
    #[serde(default)]
    pub retry_state: AssertionRetryState,

    /// Resolved subject entity (if resolution succeeded).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_entity: Option<Link<Entity>>,

    /// Resolved object entity (if resolution succeeded for entity-to-entity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_entity: Option<Link<Entity>>,

    /// Confidence score from extraction (0.0 to 1.0).
    #[serde(default)]
    pub confidence: f32,

    /// Entity type classification for the subject (e.g. "person", "org", "topic").
    /// Populated during extraction for use in inline promotion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject_entity_type: Option<String>,

    /// Entity type classification for the object (e.g. "person", "org", "topic").
    /// Populated during extraction for use in inline promotion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_entity_type: Option<String>,

    /// Significance assessment given the space purpose: "skip", "low", "medium", "high".
    /// Populated during extraction for use in inline promotion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub significance: Option<String>,

    /// Temporal scope supported by this assertion's quoted source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temporal_scope: Option<Box<TemporalScope>>,

    /// Computed on authorized reads. Never accepted from a stored or supplied assertion.
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub currentness: Option<Box<CurrentnessAssessment>>,

    /// Lifecycle tier for assertion archival: "active" or "archived".
    /// Assertions older than a configurable threshold with `resolution_status` = resolved
    /// get moved to "archived". Archived assertions are excluded from default queries
    /// but remain for audit and provenance tracing.
    #[serde(default = "default_lifecycle_tier")]
    pub lifecycle_tier: String,
}

fn default_lifecycle_tier() -> String {
    "active".to_string()
}

/// Identifies the occurrence and supporting passage when comparing assertions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AssertionCitationKey {
    event_time: Option<DateTime<Utc>>,
    sources: Vec<RecordId>,
    revision: RecordId,
    node: Option<RecordId>,
    start: u32,
    end: u32,
    quote_hash: String,
}

impl Assertion {
    /// Two extractions may cite the same occurrence even across different runs.
    #[must_use]
    pub fn citation_key(&self) -> AssertionCitationKey {
        let EvidenceSpan {
            revision,
            node,
            start,
            end,
            quote_hash,
        } = &self.evidence;
        let mut sources = self.base.provenance.sources.clone();
        sources.sort_unstable();
        sources.dedup();
        AssertionCitationKey {
            event_time: self.source_event_time,
            sources,
            revision: revision.id().clone(),
            node: node.as_ref().map(|link| link.id().clone()),
            start: *start,
            end: *end,
            quote_hash: quote_hash.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code
    )]
    use super::*;

    #[test]
    fn test_resolution_status_roundtrip() {
        for status in [
            ResolutionStatus::Pending,
            ResolutionStatus::Resolved,
            ResolutionStatus::Partial,
            ResolutionStatus::Abstained,
            ResolutionStatus::Failed,
        ] {
            let s = status.to_string();
            let parsed = ResolutionStatus::from_str(&s).unwrap();
            assert_eq!(status, parsed);
        }
    }

    #[test]
    fn test_resolution_status_serde() {
        let status = ResolutionStatus::Abstained;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"abstained\"");

        let parsed: ResolutionStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, status);
    }

    #[test]
    fn test_retry_state_default() {
        let state = AssertionRetryState::default();
        assert_eq!(state.resolution_attempts, 0);
        assert!(state.last_resolution_at.is_none());
        assert!(state.abstention_reason.is_none());
    }

    #[test]
    fn test_assertion_lifecycle_defaults_to_active() {
        // Verify the default function
        assert_eq!(default_lifecycle_tier(), "active");

        // Verify deserialization with explicit value
        let json = r#"{"lifecycle_tier": "active"}"#;
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(value["lifecycle_tier"], "active");

        // Verify deserialization with "archived" value
        let json = r#"{"lifecycle_tier": "archived"}"#;
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(value["lifecycle_tier"], "archived");
    }
}
