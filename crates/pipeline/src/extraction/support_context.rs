//! What the independent support verifier may read besides a claim's own quote.
//!
//! The default contract is quote-only: a claim is supported when its complete
//! meaning follows from its one exact quote. A correct claim then fails when
//! the quote states the fact but the document names the subject in a heading
//! or gives the date in a week heading or a date line. The `document` context
//! gives the verifier what the extractor had: the text of the SAME immutable
//! revision, the time and zone the source declares, and the guidance the
//! extractor was given, each piece with its origin. It then judges whether
//! the claim is true of that document, with the quote as the pointer to
//! where. The document must establish what is asserted and when. Guidance
//! is never evidence, and its origin decides its role: what an operator set
//! independently of any document (the space configuration, a deployment
//! default, the operator's extraction strategy) is trusted operator context
//! that may settle whom a document concerns and which writing conventions
//! apply; what arrived with the source (the document title, a purpose taken
//! from document or source metadata) is source metadata, context about the
//! source without authority. The strategy text is operator context only
//! when operator configuration independently binds that template to the
//! space or input scope; a template that only document or source metadata
//! selected keeps its writing conventions and loses the authority to settle
//! whom a document concerns. Anything the document does not establish stays
//! unsupported, and the exact check that every quote is a slice of the
//! revision is unchanged.
//!
//! The quote is anchored in the text the verifier reads. The extracted node
//! is one byte window of the revision; the request names that window and,
//! for every claim, the position of its quote in the revision, so the same
//! words under two headings are two different places. The revision is shown
//! only when slicing it by the window yields the node text exactly;
//! otherwise verification narrows to the quote-only context.
//!
//! Nothing is added to a claim, its evidence span or its receipt format. The
//! verifier identity bound into every receipt carries the composed prompt's
//! hash, the context contract and a digest of the evidence that was shown
//! (revision text, the node's window, every quote position, declared time
//! and zone, guidance), so a receipt names the contract and the evidence
//! that minted it.
//!
//! This module also defines the per-claim verdict record and the correlation
//! of each verifier request with its response: an opaque id generated
//! before dispatch, sent with the candidates, echoed exactly by the response
//! and checked before any decision is applied, bound to the request and to
//! the verdicts it produced.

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

/// The verifier settings of one extraction run. They are read once, so the
/// verifier's prompt, response schema and response decoder, and what the
/// extractor is told about verification, cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct VerifierSettings {
    /// What the verifier may read besides each quote, as configured.
    pub context: SupportEvidenceContext,
    /// Whether the verifier is asked about occurrences.
    pub occurrence_rule: bool,
    /// Whether this run is under the new verification contract, as decided
    /// by [`new_verification_contract`] from the settings the run started
    /// with, before anything is dispatched. Under it every verifier request
    /// carries an id that the response must echo. It does not depend on
    /// what a verification later narrows to or produces.
    pub new_contract: bool,
}

impl VerifierSettings {
    /// The settings of this process.
    ///
    /// # Errors
    ///
    /// See [`parse_support_evidence_context`].
    #[cfg(test)]
    pub(crate) fn from_env() -> Result<Self, PipelineError> {
        Ok(super::VerificationSnapshot::from_env()?.verifier())
    }
}

/// Whether an extraction run with these CONFIGURED settings is under the
/// new verification contract: any of the evidence context, the
/// unsupported-claims policy and the occurrence rule is not at its default.
///
/// This is the one eligibility decision, taken from the settings a run
/// starts with and before any request is dispatched. Request correlation
/// follows it, and sealing is meant to follow it too. A `document` run whose
/// verification narrows to quote-only, and a quote-only run with the
/// rejecting policy and the occurrence rule on, are new-contract runs. With
/// all three at their defaults the request, prompt, schema and decoder are
/// the ones from before the contract.
#[must_use]
pub const fn new_verification_contract(
    context: SupportEvidenceContext,
    policy: super::UnsupportedClaims,
    occurrence_rule: bool,
) -> bool {
    occurrence_rule
        || !matches!(
            (context, policy),
            (
                SupportEvidenceContext::Quote,
                super::UnsupportedClaims::Reject
            )
        )
}

/// The document a batch of candidates was quoted from, as the verifier may
/// read it. Every field is source data or source-declared metadata.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SupportDocument<'a> {
    /// Selected text of the immutable revision; every quote is a slice of it.
    pub text: &'a str,
    /// Byte offset in `text` where the extracted node begins.
    pub window_start: usize,
    /// Byte offset in `text` where the extracted node ends.
    pub window_end: usize,
    /// Time the source declares for the document, if any.
    pub source_time: Option<DateTime<Utc>>,
    /// Structured source metadata, when available for this extraction.
    pub source_context: Option<&'a elephant_types::records::source_context::ReviewSourceContext>,
    /// Zone declared for the source's offset-less clock times, if any.
    pub local_timezone: Option<chrono_tz::Tz>,
    /// The guidance the extractor was given (purpose, extraction strategy,
    /// document title), each with its origin. Never source evidence; only
    /// what an operator set has the role of trusted operator context.
    pub guidance: SupportGuidance<'a>,
}

/// Largest guidance text, in bytes, handed to the verifier; a longer one is
/// left out.
pub(crate) const SUPPORT_GUIDANCE_MAX_BYTES: usize = 65_536;

/// Where a piece of extraction guidance came from. The origin decides the
/// role the guidance has for the verifier: only what an operator set
/// independently of any document is trusted operator context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GuidanceOrigin {
    /// The space configuration, written by an authorized operator of the
    /// space.
    SpaceConfig,
    /// A default of the deployment (process environment or built-in).
    DeploymentDefault,
    /// Metadata of the document, supplied with the document.
    DocumentMetadata,
    /// Metadata of the source, supplied with the source.
    SourceMetadata,
    /// The caller did not state an origin. Never operator context.
    #[default]
    Unspecified,
}

impl GuidanceOrigin {
    /// The origin for a source label of the guidance resolution cascade
    /// (`space_config`, `doc.metadata`, `source.metadata`, `env.*`, ...).
    /// An unknown label is [`Self::Unspecified`].
    #[must_use]
    pub fn from_resolution_source(source: &str) -> Self {
        match source {
            "space_config" => Self::SpaceConfig,
            "env.default_purpose"
            | "env.default_skill"
            | "env.source_type_map"
            | "source.type_default" => Self::DeploymentDefault,
            "doc.metadata" | "doc.domain" => Self::DocumentMetadata,
            "source.metadata" | "source.domain" => Self::SourceMetadata,
            _ => Self::Unspecified,
        }
    }

    /// The label carried in the verifier request.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::SpaceConfig => "space_config",
            Self::DeploymentDefault => "deployment_default",
            Self::DocumentMetadata => "document_metadata",
            Self::SourceMetadata => "source_metadata",
            Self::Unspecified => "unspecified",
        }
    }

    /// Whether an operator set this independently of any document. Only
    /// then may the guidance have the role of trusted operator context.
    #[must_use]
    pub const fn is_operator_setting(self) -> bool {
        matches!(self, Self::SpaceConfig | Self::DeploymentDefault)
    }
}

/// What the extractor was told besides the document, as the verifier may
/// read it, with the origin of each piece.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SupportGuidance<'a> {
    /// Purpose the extractor was given.
    pub purpose: Option<&'a str>,
    /// Where that purpose came from.
    pub purpose_origin: GuidanceOrigin,
    /// Extraction strategy (skill) text. It is always read from the
    /// operator's skill directory, never from a source.
    pub strategy: Option<&'a str>,
    /// What selected that strategy among the operator's templates.
    pub strategy_selected_by: GuidanceOrigin,
    /// Whether operator-controlled configuration independently binds this
    /// template to the space or input scope, whatever selected it for the
    /// extractor. Only then is the strategy operator context. That an
    /// operator wrote the template does not establish that its roster or
    /// conventions apply to this document.
    pub strategy_operator_bound: bool,
    /// Title of the document: always metadata of the source.
    pub title: Option<&'a str>,
}

impl SupportGuidance<'_> {
    /// The three guidance objects of the verifier request:
    /// `operator_context` (what an operator set for this space or input
    /// scope), `source_selected_guidance` (an operator template that only
    /// metadata of the source selected) and `source_metadata` (what arrived
    /// with the source). A purpose is operator context only when an
    /// operator set it; a purpose from document or source metadata, or of
    /// unstated origin, and the document title are source metadata. The
    /// strategy is operator context only when operator configuration binds
    /// its template.
    fn values(&self) -> (Value, Value, Value) {
        let bounded = |text: Option<&str>| {
            text.map(str::trim)
                .filter(|text| !text.is_empty() && text.len() <= SUPPORT_GUIDANCE_MAX_BYTES)
                .map(str::to_string)
        };
        let purpose = bounded(self.purpose)
            .map(|text| json!({ "text": text, "origin": self.purpose_origin.label() }));
        let (operator_purpose, source_purpose) = if self.purpose_origin.is_operator_setting() {
            (purpose, None)
        } else {
            (None, purpose)
        };
        let strategy = bounded(self.strategy).map(|text| {
            json!({
                "text": text,
                "origin": "operator_template",
                "selected_by": self.strategy_selected_by.label(),
            })
        });
        let (bound_strategy, selected_strategy) = if self.strategy_operator_bound {
            (strategy, None)
        } else {
            (None, strategy)
        };
        let title = bounded(self.title).map(|text| json!({ "text": text, "origin": "document" }));
        (
            json!({ "purpose": operator_purpose, "strategy": bound_strategy }),
            json!({ "strategy": selected_strategy }),
            json!({ "document_title": title, "purpose": source_purpose }),
        )
    }
}

/// The text the verifier reads in one verification and where the extracted
/// node lies in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvidenceWindow<'a> {
    /// The revision text, or the node text when the node is all there is.
    pub text: &'a str,
    /// Byte offset in `text` where the node begins.
    pub start: usize,
    /// Byte offset in `text` where the node ends.
    pub end: usize,
}

/// The context that applies to one extraction and the text it is judged in.
///
/// The verifier is told that the text it reads is the document. That is
/// true in exactly two cases, and each needs its own proof. `whole_revision`
/// states that `node_text` IS the complete revision; the node text is then
/// the document. Otherwise `document_text` is the revision the node is a
/// part of and `document_window` the byte window the node was sliced from,
/// and the revision is used only when slicing it by that window yields
/// `node_text` exactly; a search for the node text is never used, because
/// the same text can occur more than once. An excerpt whose revision was
/// not supplied (it was too large to copy, or the caller stated nothing) is
/// never presented as a document. The configured context is narrowed to
/// quote-only when neither proof holds, or when the text is empty or larger
/// than [`SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES`]. Narrowing is always
/// toward the stricter contract, and the extractor's instructions follow the
/// same result.
pub(crate) fn resolve_evidence_window<'a>(
    configured: SupportEvidenceContext,
    node_text: &'a str,
    whole_revision: bool,
    document_text: Option<&'a str>,
    document_window: Option<(usize, usize)>,
) -> (SupportEvidenceContext, EvidenceWindow<'a>) {
    let node_only = EvidenceWindow {
        text: node_text,
        start: 0,
        end: node_text.len(),
    };
    if configured != SupportEvidenceContext::Document {
        return (SupportEvidenceContext::Quote, node_only);
    }
    let selected = match document_text {
        // The node is the complete revision.
        _ if whole_revision => Some(node_only),
        // An excerpt without its revision is not a document.
        None => None,
        // `get` is `None` for a reversed or out-of-range window and for one
        // that splits a character.
        Some(document) => document_window
            .filter(|(start, end)| document.get(*start..*end) == Some(node_text))
            .map(|(start, end)| EvidenceWindow {
                text: document,
                start,
                end,
            }),
    };
    match selected {
        Some(window)
            if !window.text.is_empty()
                && window.text.len() <= SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES =>
        {
            (SupportEvidenceContext::Document, window)
        }
        _ => (SupportEvidenceContext::Quote, node_only),
    }
}

/// Where one candidate's quote lies in the text shown to the verifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuotePosition {
    /// The candidate's proposal index.
    pub index: usize,
    /// Byte offset of the quote in [`SupportDocument::text`].
    pub start: usize,
    /// Byte offset of the quote's end in [`SupportDocument::text`].
    pub end: usize,
}

/// The position of every candidate's quote in the text shown to the
/// verifier: the claim's span, which is relative to the node, moved by the
/// node's window start. Empty for quote-only.
///
/// # Errors
///
/// `PipelineError::ValidationError` when a quote is not found at its
/// position. Verification then fails as a whole; it never approves a claim
/// whose quote cannot be placed.
pub(crate) fn quote_positions(
    context: SupportEvidenceContext,
    candidates: &[SupportCandidate],
    assertions: &[super::RawAssertion],
    document: &SupportDocument<'_>,
) -> Result<Vec<QuotePosition>, PipelineError> {
    if context == SupportEvidenceContext::Quote {
        return Ok(Vec::new());
    }
    let misplaced = || {
        PipelineError::ValidationError(
            "support_quote_position_mismatch: a quote is not at its position in the text shown to the verifier".into(),
        )
    };
    candidates
        .iter()
        .map(|candidate| {
            let span = &assertions
                .get(candidate.index)
                .ok_or_else(misplaced)?
                .evidence_span;
            let offset = |relative: u32| {
                usize::try_from(relative)
                    .ok()
                    .and_then(|relative| document.window_start.checked_add(relative))
                    .ok_or_else(misplaced)
            };
            let (start, end) = (offset(span.start)?, offset(span.end)?);
            if end > document.window_end
                || document.text.get(start..end) != Some(candidate.quote.as_str())
            {
                return Err(misplaced());
            }
            Ok(QuotePosition {
                index: candidate.index,
                start,
                end,
            })
        })
        .collect()
}

/// Digest of everything besides the claims that the verifier is shown in
/// `context`: `None` for quote-only. It goes into the verifier identity, so
/// a receipt is bound to the revision text, the node's window in it, the
/// position of every quote of this verification, the declared time and zone
/// and the guidance.
pub(crate) fn evidence_digest(
    context: SupportEvidenceContext,
    document: &SupportDocument<'_>,
    positions: &[QuotePosition],
) -> Option<String> {
    if context == SupportEvidenceContext::Quote {
        return None;
    }
    let positions: Vec<[usize; 3]> = positions
        .iter()
        .map(|position| [position.index, position.start, position.end])
        .collect();
    let mut digest = Sha256::new();
    digest.update(DOCUMENT_CONTEXT_CONTRACT.as_bytes());
    digest.update(document_value(document).to_string().as_bytes());
    digest.update(json!(positions).to_string().as_bytes());
    Some(hex::encode(digest.finalize()))
}

fn document_value(document: &SupportDocument<'_>) -> Value {
    let (operator_context, source_selected_guidance, source_metadata) = document.guidance.values();
    let mut input = json!({
        "document": {
            "text": document.text,
            "selected_window": {
                "start": document.window_start,
                "end": document.window_end,
            },
            "source_time": document.source_time.map(|time| time.to_rfc3339()),
            "local_timezone": document.local_timezone.map(|zone| zone.name()),
        },
        "operator_context": operator_context,
        "source_selected_guidance": source_selected_guidance,
        "source_metadata": source_metadata,
    });
    if let Some(context) = document
        .source_context
        .filter(|c| **c != Default::default())
    {
        input["document"]["source_context"] = json!(context);
    }
    input
}

/// System prompt of the verifier for `context`. Quote-only without the
/// occurrence rule is the base prompt, byte for byte; `occurrence` adds the
/// occurrence section of the rule.
pub(crate) fn support_system_prompt(
    context: SupportEvidenceContext,
    occurrence: bool,
    correlate: bool,
) -> String {
    let mut prompt = include_str!("../../prompts/assertion_support.txt").to_string();
    if occurrence {
        prompt.push('\n');
        prompt.push_str(include_str!(
            "../../prompts/assertion_support_occurrence.txt"
        ));
    }
    if context == SupportEvidenceContext::Document {
        prompt.push('\n');
        prompt.push_str(include_str!("../../prompts/assertion_support_document.txt"));
        if occurrence {
            prompt.push('\n');
            prompt.push_str(include_str!(
                "../../prompts/assertion_support_document_occurrence.txt"
            ));
        }
    }
    if correlate {
        prompt.push('\n');
        prompt.push_str(include_str!(
            "../../prompts/assertion_support_correlation.txt"
        ));
        // A correlated request is sent without an output schema (so that no
        // schema compilation and no repair turn of the agent stands between
        // the verifier's reply and the echo check); the exact shape is
        // stated here.
        prompt.push('\n');
        prompt.push_str(if occurrence {
            CORRELATED_SHAPE_WITH_OCCURRENCE
        } else {
            CORRELATED_SHAPE
        });
    }
    prompt
}

const CORRELATED_SHAPE: &str = "Respond with one JSON object of exactly this shape and nothing else: {\"request_id\": \"<the request_id of the input>\", \"decisions\": [{\"index\": <candidate index>, \"supported\": <true or false>}]}";
const CORRELATED_SHAPE_WITH_OCCURRENCE: &str = "Respond with one JSON object of exactly this shape and nothing else: {\"request_id\": \"<the request_id of the input>\", \"decisions\": [{\"index\": <candidate index>, \"supported\": <true or false>, \"occurrence\": <true or false>}]}";

/// Parse the plain text a correlated verifier request returns. The text is
/// the JSON document itself, optionally inside one Markdown code fence.
/// `None` when it is not JSON.
pub(crate) fn parse_verdict_text(text: &str) -> Option<Value> {
    let text = text.trim();
    let unfenced = text
        .strip_prefix("```")
        .and_then(|rest| rest.strip_suffix("```"))
        .map(|inner| {
            // Drop an optional language tag on the opening fence line.
            match inner.split_once('\n') {
                Some((tag, body)) if !tag.trim_start().starts_with(['{', '[']) => body,
                _ => inner,
            }
        })
        .unwrap_or(text);
    serde_json::from_str(unfenced.trim()).ok()
}

/// Whether a parsed verifier response is a recognizable verdict envelope:
/// a JSON object that has a `request_id` member or a `decisions` member,
/// whatever their values and whatever else it holds. Such a response is
/// held to the echo rule on the spot. Anything else (text that is not JSON,
/// a JSON value that is not an object, an object with neither member) is
/// malformed output that says nothing about which request it answers.
pub(crate) fn is_verdict_envelope(response: &Value) -> bool {
    response
        .as_object()
        .is_some_and(|object| object.contains_key("request_id") || object.contains_key("decisions"))
}

/// Validate a correlated verdict envelope completely, after its echo was
/// accepted: the same shape the uncorrelated strict schema enforces, plus
/// the id. The reason names the rule that failed and never a value.
///
/// # Errors
///
/// The first rule the envelope breaks.
pub(crate) fn validate_correlated_envelope(
    envelope: &Value,
    occurrence: bool,
) -> Result<(), String> {
    let object = envelope
        .as_object()
        .ok_or("the response is not an object")?;
    if object
        .keys()
        .any(|key| key != "request_id" && key != "decisions")
    {
        return Err("the response has an unknown property".into());
    }
    let decisions = object
        .get("decisions")
        .ok_or("\"decisions\" is a required property")?
        .as_array()
        .ok_or("\"decisions\" is not an array")?;
    for decision in decisions {
        let decision = decision.as_object().ok_or("a decision is not an object")?;
        if decision
            .keys()
            .any(|key| key != "index" && key != "supported" && !(occurrence && key == "occurrence"))
        {
            return Err("a decision has an unknown property".into());
        }
        if !decision.get("index").is_some_and(Value::is_u64) {
            return Err("a decision has no non-negative integer \"index\"".into());
        }
        if !decision.get("supported").is_some_and(Value::is_boolean) {
            return Err("a decision has no boolean \"supported\"".into());
        }
        if occurrence && !decision.get("occurrence").is_some_and(Value::is_boolean) {
            return Err("a decision has no boolean \"occurrence\"".into());
        }
    }
    Ok(())
}

/// Label of the request correlation contract inside a request binding.
const REQUEST_CORRELATION_CONTRACT: &str = "verifier-request-v1";

/// Prefix of the error for a verifier response that does not belong to the
/// request it answers. A protocol failure: nothing of that response is
/// applied, no receipt is minted, and it is not a grounding outcome.
pub const SUPPORT_PROTOCOL_FAILURE_PREFIX: &str = "support_protocol_failure:";

/// One request to the verifier (one batch of candidates), as bound to the
/// decisions it produced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct VerificationRequest {
    /// Opaque id generated before dispatch, sent with the candidates and
    /// echoed exactly by the response whose decisions were applied.
    pub id: String,
    /// Position of the batch in its verification, from 0.
    pub batch: usize,
    /// SHA-256 that binds the id to the request: the work run, revision and
    /// node, whether it is a repair, the batch position, the hash of the
    /// composed system prompt, the hash of the exact input that was sent
    /// (the id, the ordered candidates and, in the document context, the
    /// document, the node's window and every quote position), the evidence
    /// digest and the effective settings.
    pub request_sha256: String,
    /// The evidence context in effect for the request: `quote` or
    /// `document`.
    pub evidence_context: String,
    /// The node's byte window (start, end) in the text shown to the
    /// verifier; `None` in the quote-only context.
    pub selected_window: Option<[usize; 2]>,
}

/// A new opaque request id. Random, so an original request and a repair
/// request are distinct also when their batches are equal.
pub(crate) fn new_request_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// What a request id is bound to, besides the exact input.
pub(crate) struct RequestScope<'a> {
    /// The work run of the extraction, when it has one.
    pub work_run: Option<String>,
    /// Revision the claims were extracted from.
    pub revision: String,
    /// Node the claims were extracted from.
    pub node: String,
    /// Whether the extraction is a repair of a rejected proposal.
    pub repair: bool,
    /// The composed system prompt of the verifier.
    pub system_prompt: &'a str,
    /// The effective evidence context.
    pub context: SupportEvidenceContext,
    /// The node's window in the text shown to the verifier.
    pub window: (usize, usize),
    /// Whether the verifier is asked about occurrences.
    pub occurrence_rule: bool,
    /// The evidence digest of the verification.
    pub evidence_digest: Option<&'a str>,
}

/// Bind request `id` of batch `batch` to the exact `input` that is sent and
/// to its scope.
pub(crate) fn bind_request(
    id: &str,
    batch: usize,
    input: &str,
    scope: &RequestScope<'_>,
) -> VerificationRequest {
    let sha256 = |text: &str| hex::encode(Sha256::digest(text.as_bytes()));
    let (evidence_context, selected_window) = match scope.context {
        SupportEvidenceContext::Quote => ("quote", None),
        SupportEvidenceContext::Document => ("document", Some([scope.window.0, scope.window.1])),
    };
    let bound = json!({
        "contract": REQUEST_CORRELATION_CONTRACT,
        "id": id,
        "batch": batch,
        "work_run": scope.work_run,
        "revision": scope.revision,
        "node": scope.node,
        "repair": scope.repair,
        "system_prompt_sha256": sha256(scope.system_prompt),
        "input_sha256": sha256(input),
        "evidence": scope.evidence_digest,
        "settings": {
            "evidence_context": evidence_context,
            "selected_window": selected_window,
            "occurrence_rule": scope.occurrence_rule,
        },
    });
    VerificationRequest {
        id: id.to_string(),
        batch,
        request_sha256: sha256(&bound.to_string()),
        evidence_context: evidence_context.to_string(),
        selected_window,
    }
}

/// Require the exact echo of the request id. `returned` is the raw
/// `request_id` of the response envelope, whatever its type.
///
/// # Errors
///
/// `PipelineError::ValidationError` with
/// [`SUPPORT_PROTOCOL_FAILURE_PREFIX`] when the response carries no id, an
/// id that is not a string, or another id. Neither id is echoed in the
/// error.
pub(crate) fn require_request_echo(
    sent: &str,
    returned: Option<&Value>,
) -> Result<(), PipelineError> {
    let failure = |what: &str| {
        Err(PipelineError::ValidationError(format!(
            "{SUPPORT_PROTOCOL_FAILURE_PREFIX} the verifier response carries {what}"
        )))
    };
    match returned {
        Some(Value::String(returned)) if returned == sent => Ok(()),
        Some(Value::String(_)) => failure("the id of another request"),
        None | Some(Value::Null) => failure("no request id"),
        Some(_) => failure("an unusable request id"),
    }
}

/// One verifier request whose response passed its checks.
pub(crate) struct AnsweredBatch {
    /// Proposal indices of the candidates of the batch.
    pub indices: Vec<usize>,
    /// The correlated request; `None` when requests are not correlated.
    pub request: Option<VerificationRequest>,
}

/// SHA-256 over the correlated requests of one verification, in batch
/// order: each id with its request binding. `None` when requests are not
/// correlated. It can be recomputed from the `verification_request` of the
/// verdict records.
pub(crate) fn requests_digest(batches: &[AnsweredBatch]) -> Option<String> {
    let requests: Vec<[&str; 2]> = batches
        .iter()
        .filter_map(|batch| batch.request.as_ref())
        .map(|request| [request.id.as_str(), request.request_sha256.as_str()])
        .collect();
    (!requests.is_empty())
        .then(|| hex::encode(Sha256::digest(json!(requests).to_string().as_bytes())))
}

/// The verifier identity of a verification with correlated requests: the
/// identity with the digest of its requests beside it, so every receipt
/// names the requests whose responses minted it. One identity for the whole
/// verification. Without correlated requests the identity is unchanged.
pub(crate) fn correlated_identity(identity: &str, batches: &[AnsweredBatch]) -> String {
    let Some(digest) = requests_digest(batches) else {
        return identity.to_string();
    };
    match serde_json::from_str::<Value>(identity) {
        Ok(Value::Object(mut fields)) => {
            fields.insert("requests".into(), json!(digest));
            Value::Object(fields).to_string()
        }
        _ => json!({ "verifier": identity, "requests": digest }).to_string(),
    }
}

/// Name, in every record of a claim the verifier was asked about, the
/// request that decided it.
pub(crate) fn bind_verification_requests(
    records: &mut [ClaimVerdictRecord],
    batches: &[AnsweredBatch],
) {
    for record in records
        .iter_mut()
        .filter(|record| record.supported.is_some())
    {
        if let Some(batch) = batches
            .iter()
            .find(|batch| batch.indices.contains(&record.proposal_index))
        {
            record.verification_request = batch.request.clone();
        }
    }
}

/// Test-only: bind every verdict of `records` to one correlated request,
/// as a verification with a single batch does.
#[cfg(test)]
pub(crate) fn correlate_for_test(records: &mut [ClaimVerdictRecord]) {
    let indices = records
        .iter()
        .filter(|record| record.supported.is_some())
        .map(|record| record.proposal_index)
        .collect();
    bind_verification_requests(
        records,
        &[AnsweredBatch {
            indices,
            request: Some(VerificationRequest {
                id: "request-0".into(),
                batch: 0,
                request_sha256: "binding-0".into(),
                evidence_context: "quote".into(),
                selected_window: None,
            }),
        }],
    );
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

/// Most occurrences of one quote that are counted to tell the verifier
/// which occurrence a quote is. Beyond it only the byte position is given.
const QUOTE_OCCURRENCE_SCAN_MAX: usize = 256;

/// Which occurrence of its own words a quote at `start` is, and how many
/// there are, counted from the start of `text` (overlapping occurrences
/// included). `None` when there are more than
/// [`QUOTE_OCCURRENCE_SCAN_MAX`] or the quote is not at `start`.
fn quote_occurrence(text: &str, quote: &str, start: usize) -> Option<(usize, usize)> {
    let step = quote.chars().next()?.len_utf8();
    let (mut from, mut count, mut number) = (0_usize, 0_usize, None);
    while let Some(found) = text.get(from..).and_then(|rest| rest.find(quote)) {
        let at = from + found;
        count += 1;
        if count > QUOTE_OCCURRENCE_SCAN_MAX {
            return None;
        }
        if at == start {
            number = Some(count);
        }
        from = at + step;
    }
    number.map(|number| (number, count))
}

/// The verifier's input for one batch. Quote-only: the bare candidate list,
/// byte for byte as before. Document: one object with the document and the
/// candidates, each with the position of its quote in the document and its
/// time restated for comparison. `positions` are those of
/// [`quote_positions`].
///
/// # Errors
///
/// `PipelineError::ConfigError` when the input cannot be serialized;
/// `PipelineError::ValidationError` when a candidate has no position.
pub(crate) fn support_batch_input(
    context: SupportEvidenceContext,
    batch: &[SupportCandidate],
    document: &SupportDocument<'_>,
    positions: &[QuotePosition],
    request_id: Option<&str>,
) -> Result<String, PipelineError> {
    let config = |error: serde_json::Error| PipelineError::ConfigError(error.to_string());
    if context == SupportEvidenceContext::Quote {
        return match request_id {
            // Uncorrelated quote-only: the bare list, byte for byte.
            None => serde_json::to_string(batch).map_err(config),
            Some(id) => serde_json::to_string(&json!({
                "request_id": id,
                "candidates": batch,
            }))
            .map_err(config),
        };
    }
    let mut candidates = Vec::with_capacity(batch.len());
    for candidate in batch {
        let mut value = serde_json::to_value(candidate).map_err(config)?;
        let position = positions
            .iter()
            .find(|position| position.index == candidate.index)
            .ok_or_else(|| {
                PipelineError::ValidationError(
                    "support_quote_position_mismatch: a candidate has no position in the text shown to the verifier".into(),
                )
            })?;
        if let Some(object) = value.as_object_mut() {
            object.insert("quote_start".into(), json!(position.start));
            object.insert("quote_end".into(), json!(position.end));
            if let Some((number, of)) =
                quote_occurrence(document.text, &candidate.quote, position.start)
            {
                object.insert(
                    "quote_occurrence".into(),
                    json!({ "number": number, "of": of }),
                );
            }
        }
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
        if let Some(id) = request_id {
            object.insert("request_id".into(), json!(id));
        }
    }
    serde_json::to_string(&input).map_err(config)
}

/// Version of the per-claim verdict record.
pub const CLAIM_VERDICT_CONTRACT: &str = "claim-verdict-v1";

/// Why a proposed claim is or is not part of the accepted set. The factual
/// decision of the verifier is recorded separately in
/// [`ClaimVerdictRecord::supported`]; the two are different facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimDisposition {
    /// The verifier supported the claim and it holds a valid receipt.
    Accepted,
    /// The verifier was asked and explicitly did not support the claim.
    RefusedByVerifier,
    /// The claim's evidence span failed the exact checks against the text,
    /// so the verifier was never asked. This is not a negative verdict.
    InvalidEvidence,
    /// The verifier supported the claim but it holds no valid receipt.
    SupportedWithoutReceipt,
}

/// What independent verification decided about one PROPOSED claim, whether
/// or not the claim was accepted. Kept beside the accepted assertions of the
/// staged extraction: a refused claim is a record, a claim with malformed
/// evidence is a different record, and the accepted set is explicit.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize)]
pub struct ClaimVerdictRecord {
    /// [`CLAIM_VERDICT_CONTRACT`].
    pub contract: String,
    /// Position of the claim in the extractor's proposal as parsed: the
    /// claims the parser kept, in the order returned. Rows the parser does
    /// not treat as claims at all (no object and no literal, or bookkeeping
    /// about the source itself) are not part of the proposal and are not
    /// counted.
    pub proposal_index: usize,
    /// The complete claim exactly as the extractor proposed it, before any
    /// normalization: subject, predicate, object, literal, entity types and
    /// ids, confidence, significance, event time, precision and title.
    pub claim: Value,
    /// Evidence span as proposed (offsets in the revision once staged).
    pub evidence_start: u32,
    /// Evidence span end as proposed.
    pub evidence_end: u32,
    /// SHA-256 of the exact quote as proposed, when the extractor gave one.
    pub quote_sha256: Option<String>,
    /// The evidence the verifier was asked about: the span and quote after
    /// normalization, which can differ from the proposed ones (a unique
    /// exact quote is placed, an absent span is recovered). `None` when the
    /// evidence failed the exact checks and the verifier was not asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_shown: Option<EvidenceShown>,
    /// Whether the proposed evidence passed the exact checks against the
    /// text, which is the condition for asking the verifier.
    pub evidence_valid: bool,
    /// The verifier's factual decision exactly as returned; `None` when the
    /// verifier was not asked about this claim.
    pub supported: Option<bool>,
    /// The verifier's occurrence decision, when one was returned.
    pub occurrence: Option<bool>,
    /// Whether and why the claim is part of the accepted set.
    pub disposition: ClaimDisposition,
    /// Digest of the evidence shown to the verifier (document context).
    pub evidence_digest: Option<String>,
    /// Identity of the verification that decided this claim: the model, the
    /// governed provider binding, the request policy, the prompt hash and,
    /// in the document context, the contract label and evidence digest. The
    /// same identity is bound into the receipts of the accepted claims, so a
    /// negative decision names its verification as exactly as a positive
    /// one. Absent when the verifier was not asked.
    pub verifier: Option<String>,
    /// The correlated verifier request whose response decided this claim.
    /// Absent when the verifier was not asked or requests are not
    /// correlated, and in records written before correlation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_request: Option<VerificationRequest>,
}

/// The normalized evidence of a claim as the verifier was asked about it
/// (offsets in the revision once staged).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct EvidenceShown {
    /// Span start.
    pub start: u32,
    /// Span end.
    pub end: u32,
    /// SHA-256 of the exact quote at that span.
    pub quote_sha256: String,
}

/// A proposed claim exactly as the extractor returned it, captured before
/// normalization or verification changes anything.
#[derive(Debug, Clone)]
pub(crate) struct ProposedClaim {
    claim: Value,
    evidence_start: u32,
    evidence_end: u32,
    quote_sha256: Option<String>,
}

impl ProposedClaim {
    /// Snapshot every proposed claim. Call on the parsed extractor output,
    /// before evidence normalization.
    pub(crate) fn snapshot(assertions: &[super::RawAssertion]) -> Vec<Self> {
        assertions
            .iter()
            .map(|assertion| Self {
                claim: json!({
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
                    "confidence": assertion.confidence,
                    "significance": assertion.significance,
                    "temporal_scope": assertion.temporal_scope,
                }),
                evidence_start: assertion.evidence_span.start,
                evidence_end: assertion.evidence_span.end,
                quote_sha256: assertion
                    .quote
                    .as_deref()
                    .map(super::AssertionValidator::hash_quote),
            })
            .collect()
    }
}

/// One record per proposed claim.
///
/// `proposed`: the snapshot taken before normalization, in proposal order
/// (normalization keeps order and count). `after`: the claims after
/// verification. `asked`: the proposal indices that reached the verifier.
/// `verdicts`: (proposal index, supported, occurrence) exactly as returned.
pub(crate) fn claim_verdict_records(
    proposed: &[ProposedClaim],
    after: &[super::RawAssertion],
    asked: &[usize],
    verdicts: &[(usize, bool, Option<bool>)],
    evidence_digest: Option<&str>,
    verifier: Option<&str>,
) -> Vec<ClaimVerdictRecord> {
    proposed
        .iter()
        .enumerate()
        .map(|(index, claim)| {
            let evidence_valid = asked.contains(&index);
            let verdict = verdicts.iter().find(|(at, _, _)| *at == index);
            let supported = verdict.map(|(_, supported, _)| *supported);
            let receipt = after
                .get(index)
                .is_some_and(|assertion| assertion.validate_support().is_ok());
            let disposition = match (evidence_valid, supported, receipt) {
                (false, _, _) => ClaimDisposition::InvalidEvidence,
                (true, Some(true), true) => ClaimDisposition::Accepted,
                (true, Some(true), false) => ClaimDisposition::SupportedWithoutReceipt,
                (true, _, _) => ClaimDisposition::RefusedByVerifier,
            };
            ClaimVerdictRecord {
                contract: CLAIM_VERDICT_CONTRACT.to_string(),
                proposal_index: index,
                claim: claim.claim.clone(),
                evidence_start: claim.evidence_start,
                evidence_end: claim.evidence_end,
                quote_sha256: claim.quote_sha256.clone(),
                evidence_shown: after
                    .get(index)
                    .filter(|_| evidence_valid)
                    .map(|assertion| EvidenceShown {
                        start: assertion.evidence_span.start,
                        end: assertion.evidence_span.end,
                        quote_sha256: assertion.evidence_span.quote_hash.clone(),
                    }),
                evidence_valid,
                supported,
                occurrence: verdict.and_then(|(_, _, occurrence)| *occurrence),
                disposition,
                evidence_digest: evidence_digest.map(str::to_string),
                verifier: verdict.and(verifier).map(str::to_string),
                verification_request: None,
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

    /// Where the quote of [`candidate`] lies in [`TEXT`].
    fn positions() -> [QuotePosition; 1] {
        let start = TEXT.find("Thursday:").unwrap();
        [QuotePosition {
            index: 3,
            start,
            end: TEXT.len(),
        }]
    }

    fn document(zone: Option<chrono_tz::Tz>) -> SupportDocument<'static> {
        SupportDocument {
            text: TEXT,
            window_start: 0,
            window_end: TEXT.len(),
            source_time: Some("2026-11-13T09:00:00Z".parse().unwrap()),
            source_context: None,
            local_timezone: zone,
            guidance: SupportGuidance::default(),
        }
    }

    fn guided_input(guidance: SupportGuidance<'_>) -> Value {
        let guided = SupportDocument {
            guidance,
            ..document(None)
        };
        serde_json::from_str(
            &support_batch_input(
                SupportEvidenceContext::Document,
                &[candidate(None, None)],
                &guided,
                &positions(),
                None,
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn guidance_reaches_the_verifier_with_its_origin_and_is_bound() {
        let guidance = SupportGuidance {
            purpose: Some("Library operations"),
            purpose_origin: GuidanceOrigin::SpaceConfig,
            strategy: Some(" A week-only item is dated on its Monday. "),
            strategy_selected_by: GuidanceOrigin::DocumentMetadata,
            strategy_operator_bound: true,
            title: Some("Weekly letter"),
        };
        let input = guided_input(guidance);
        // An operator setting is operator context, labelled with its origin.
        assert_eq!(
            input["operator_context"]["purpose"],
            json!({"text": "Library operations", "origin": "space_config"})
        );
        // The strategy is the operator's template, bound to the space by
        // operator configuration; what selected it is carried beside it.
        assert_eq!(
            input["operator_context"]["strategy"],
            json!({
                "text": "A week-only item is dated on its Monday.",
                "origin": "operator_template",
                "selected_by": "document_metadata",
            })
        );
        assert!(input["source_selected_guidance"]["strategy"].is_null());
        // The same template when only metadata selected it: it reaches the
        // verifier, outside operator context, and is other evidence.
        let unbound = SupportGuidance {
            strategy_operator_bound: false,
            ..guidance
        };
        let selected = guided_input(unbound);
        assert!(selected["operator_context"]["strategy"].is_null());
        assert_eq!(
            selected["source_selected_guidance"]["strategy"],
            input["operator_context"]["strategy"]
        );
        assert!(!selected["operator_context"]
            .to_string()
            .contains("week-only"));
        // The title arrived with the source: source metadata, never
        // operator context.
        assert_eq!(
            input["source_metadata"]["document_title"],
            json!({"text": "Weekly letter", "origin": "document"})
        );
        assert!(input["source_metadata"]["purpose"].is_null());
        assert!(!input["operator_context"]
            .to_string()
            .contains("Weekly letter"));
        // The request has no undifferentiated guidance object.
        assert!(input.get("guidance").is_none());
        // Guidance is not part of the document text.
        assert_eq!(input["document"]["text"], TEXT);
        // The verdict is bound to the guidance that was shown and to its
        // origin: the same words in another role are other evidence.
        let digest = |guidance| {
            evidence_digest(
                SupportEvidenceContext::Document,
                &SupportDocument {
                    guidance,
                    ..document(None)
                },
                &positions(),
            )
        };
        assert_ne!(digest(guidance), digest(SupportGuidance::default()));
        assert_ne!(digest(guidance), digest(unbound));
        assert_ne!(
            digest(guidance),
            digest(SupportGuidance {
                purpose_origin: GuidanceOrigin::DocumentMetadata,
                ..guidance
            })
        );
        // Absent or oversized guidance is null, never truncated.
        let large = "x".repeat(SUPPORT_GUIDANCE_MAX_BYTES + 1);
        let input = guided_input(SupportGuidance {
            purpose: None,
            strategy: Some(&large),
            title: Some("  "),
            ..guidance
        });
        assert!(input["operator_context"]["purpose"].is_null());
        assert!(input["operator_context"]["strategy"].is_null());
        assert!(input["source_metadata"]["document_title"].is_null());
        assert!(input["source_metadata"]["purpose"].is_null());
    }

    #[test]
    fn only_an_operator_setting_is_operator_context() {
        const PURPOSE: &str = "This space concerns Bo Ek.";
        for (origin, label, operator) in [
            (GuidanceOrigin::SpaceConfig, "space_config", true),
            (
                GuidanceOrigin::DeploymentDefault,
                "deployment_default",
                true,
            ),
            (GuidanceOrigin::DocumentMetadata, "document_metadata", false),
            (GuidanceOrigin::SourceMetadata, "source_metadata", false),
            // An origin nobody stated is never an operator setting.
            (GuidanceOrigin::Unspecified, "unspecified", false),
        ] {
            assert_eq!(origin.is_operator_setting(), operator, "{label}");
            let input = guided_input(SupportGuidance {
                purpose: Some(PURPOSE),
                purpose_origin: origin,
                ..SupportGuidance::default()
            });
            let entry = json!({"text": PURPOSE, "origin": label});
            let (holds, lacks) = if operator {
                ("operator_context", "source_metadata")
            } else {
                ("source_metadata", "operator_context")
            };
            assert_eq!(input[holds]["purpose"], entry, "{label}");
            assert!(input[lacks]["purpose"].is_null(), "{label}");
            assert!(!input[lacks].to_string().contains("Bo Ek"), "{label}");
        }
        assert_eq!(GuidanceOrigin::default(), GuidanceOrigin::Unspecified);
        // The labels of the resolution cascade.
        let from = GuidanceOrigin::from_resolution_source;
        assert_eq!(from("space_config"), GuidanceOrigin::SpaceConfig);
        for deployment in [
            "env.default_purpose",
            "env.default_skill",
            "env.source_type_map",
            "source.type_default",
        ] {
            assert_eq!(from(deployment), GuidanceOrigin::DeploymentDefault);
        }
        for document in ["doc.metadata", "doc.domain"] {
            assert_eq!(from(document), GuidanceOrigin::DocumentMetadata);
        }
        for source in ["source.metadata", "source.domain"] {
            assert_eq!(from(source), GuidanceOrigin::SourceMetadata);
        }
        for unknown in ["none", "", "operator", "SPACE_CONFIG"] {
            assert_eq!(from(unknown), GuidanceOrigin::Unspecified);
        }
    }

    #[test]
    fn the_document_prompt_gives_authority_to_operator_context_only() {
        let prompt = include_str!("../../prompts/assertion_support_document.txt");
        // The two roles are named as the request serializes them.
        assert!(prompt.contains("- `operator_context`:"));
        assert!(prompt.contains("- `source_metadata`:"));
        assert!(!prompt.contains("`guidance`"));
        assert!(prompt.contains("`operator_context` may settle it, and nothing else may"));
        assert!(prompt.contains("- `source_selected_guidance`:"));
        assert!(prompt
            .contains("Neither `source_selected_guidance` nor `source_metadata` can settle it"));
        assert!(prompt.contains("Being listed in `operator_context` proves no claim"));
        assert!(prompt.contains("it has no authority"));
        // No conventions of one application in the product prompt.
        let lower = prompt.to_lowercase();
        for word in ["household", "a child", "a pet", "week-only", "holiday"] {
            assert!(!lower.contains(word), "{word}");
        }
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
            support_system_prompt(SupportEvidenceContext::Quote, false, false),
            include_str!("../../prompts/assertion_support.txt")
        );
        assert_eq!(
            support_batch_input(
                SupportEvidenceContext::Quote,
                &batch,
                &document(Some(chrono_tz::Europe::Stockholm)),
                &[],
                None,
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
                &positions(),
                None,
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
        let prompt = support_system_prompt(SupportEvidenceContext::Document, false, false);
        assert!(prompt.starts_with(include_str!("../../prompts/assertion_support.txt")));
        assert!(prompt.ends_with(include_str!("../../prompts/assertion_support_document.txt")));
        // Without the occurrence rule the verifier is not asked about
        // occurrences in either context; with it, in both.
        assert!(!prompt.to_lowercase().contains("decide occurrence"));
        assert!(
            !support_system_prompt(SupportEvidenceContext::Quote, false, false)
                .to_lowercase()
                .contains("decide occurrence")
        );
        let with_rule = support_system_prompt(SupportEvidenceContext::Document, true, false);
        assert!(with_rule.contains(include_str!(
            "../../prompts/assertion_support_occurrence.txt"
        )));
        assert!(with_rule.ends_with(include_str!(
            "../../prompts/assertion_support_document_occurrence.txt"
        )));
        assert_eq!(
            support_system_prompt(SupportEvidenceContext::Quote, true, false),
            format!(
                "{}\n{}",
                include_str!("../../prompts/assertion_support.txt"),
                include_str!("../../prompts/assertion_support_occurrence.txt")
            )
        );
        // The request carries no entity records and asks for no identity.
        assert!(input.get("entities").is_none());
        assert!(!prompt.contains("subject_identity"));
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
    fn document_context_narrows_to_quote_for_an_empty_oversized_or_unplaced_selection() {
        let configured = SupportEvidenceContext::Document;
        let resolve = resolve_evidence_window;
        // The node is the whole document: it is its own window.
        assert_eq!(
            resolve(configured, TEXT, true, None, None),
            (
                SupportEvidenceContext::Document,
                EvidenceWindow {
                    text: TEXT,
                    start: 0,
                    end: TEXT.len()
                }
            )
        );
        assert_eq!(
            resolve(configured, "", true, None, None).0,
            SupportEvidenceContext::Quote
        );
        let large = "x".repeat(SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES + 1);
        assert_eq!(
            resolve(configured, &large, true, None, None).0,
            SupportEvidenceContext::Quote
        );
        assert_eq!(
            resolve(configured, &large[1..], true, None, None).0,
            SupportEvidenceContext::Document
        );
        // A small node in a revision that is too large: quote-only, and the
        // text is the node, never the oversized revision.
        let narrowed = resolve(configured, &large[..4], false, Some(&large), Some((0, 4)));
        assert_eq!(narrowed.0, SupportEvidenceContext::Quote);
        assert_eq!(narrowed.1.text, &large[..4]);
        assert_eq!(
            resolve(
                configured,
                &large[..4],
                false,
                Some(&large[1..]),
                Some((0, 4))
            )
            .0,
            SupportEvidenceContext::Document
        );
        // An excerpt whose revision was not supplied (too large to copy, or
        // nothing stated) is never presented as a document: quote-only,
        // with the excerpt as the only text.
        let excerpt = resolve(configured, "library", false, None, None);
        assert_eq!(excerpt.0, SupportEvidenceContext::Quote);
        assert_eq!(
            excerpt.1,
            EvidenceWindow {
                text: "library",
                start: 0,
                end: "library".len()
            }
        );
        // A window alone proves nothing without the revision.
        assert_eq!(
            resolve(configured, "library", false, None, Some((100, 107))).0,
            SupportEvidenceContext::Quote
        );
        // A revision without the node's window is not shown.
        assert_eq!(
            resolve(configured, "library", false, Some(TEXT), None).0,
            SupportEvidenceContext::Quote
        );
        // Quote-only is never widened.
        assert_eq!(
            resolve(
                SupportEvidenceContext::Quote,
                TEXT,
                true,
                Some(TEXT),
                Some((0, TEXT.len()))
            )
            .0,
            SupportEvidenceContext::Quote
        );
    }

    /// The same line under two headings.
    const REPEATED: &str = "# Ada\nMoves on Friday.\n\n# Bo\nMoves on Friday.\n";
    const LINE: &str = "Moves on Friday.";

    fn windowed(text: &str, start: usize, end: usize) -> SupportDocument<'_> {
        SupportDocument {
            text,
            window_start: start,
            window_end: end,
            source_time: None,
            source_context: None,
            local_timezone: None,
            guidance: SupportGuidance::default(),
        }
    }

    /// A claim whose span is relative to its node, as extraction leaves it.
    fn node_claim(subject: &str, start: usize, quote: &str) -> super::super::RawAssertion {
        use elephant_types::records::assertion::EvidenceSpan;
        use elephant_types::{Link, RecordId, TableName};
        super::super::RawAssertion {
            support_verification: None,
            subject_text: subject.into(),
            predicate_text: "moves_on".into(),
            object_text: None,
            object_literal: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                start: u32::try_from(start).unwrap(),
                end: u32::try_from(start + quote.len()).unwrap(),
                quote_hash: crate::extraction::AssertionValidator::hash_quote(quote),
            },
            confidence: 0.9,
            quote: Some(quote.into()),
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

    fn quoting(claim: &super::super::RawAssertion) -> SupportCandidate {
        SupportCandidate {
            index: 0,
            claim: json!({
                "subject": claim.subject_text,
                "start": claim.evidence_span.start,
                "end": claim.evidence_span.end,
            }),
            quote: claim.quote.clone().unwrap(),
            predicate_truth: None,
        }
    }

    #[test]
    fn a_repeated_line_is_anchored_at_the_occurrence_its_node_was_cut_from() {
        let context = SupportEvidenceContext::Document;
        let first = REPEATED.find(LINE).unwrap();
        let second = REPEATED.rfind(LINE).unwrap();
        assert_ne!(first, second);
        // The node is the second line alone. Its text cannot tell the two
        // places apart; only its window can.
        let (effective, window) = resolve_evidence_window(
            context,
            LINE,
            false,
            Some(REPEATED),
            Some((second, second + LINE.len())),
        );
        assert_eq!(effective, context);
        assert_eq!(
            window,
            EvidenceWindow {
                text: REPEATED,
                start: second,
                end: second + LINE.len()
            }
        );
        let document = windowed(window.text, window.start, window.end);
        let claims = [node_claim("Bo", 0, LINE)];
        let batch = [quoting(&claims[0])];
        let positions = quote_positions(context, &batch, &claims, &document).unwrap();
        assert_eq!(
            positions,
            [QuotePosition {
                index: 0,
                start: second,
                end: second + LINE.len()
            }]
        );
        // The verifier request shows that position.
        let input: Value = serde_json::from_str(
            &support_batch_input(context, &batch, &document, &positions, None).unwrap(),
        )
        .unwrap();
        assert_eq!(input["document"]["text"], REPEATED);
        assert_eq!(
            input["document"]["selected_window"],
            json!({"start": second, "end": second + LINE.len()})
        );
        let sent = &input["candidates"][0];
        assert_eq!(sent["quote"], LINE);
        assert_eq!(sent["quote_start"], json!(second));
        assert_eq!(sent["quote_end"], json!(second + LINE.len()));
        assert_eq!(sent["quote_occurrence"], json!({"number": 2, "of": 2}));
        // The claim itself is unchanged: its span stays relative to the node.
        assert_eq!(sent["claim"], batch[0].claim);
        assert_eq!(sent["claim"]["start"], 0);
        // What governs that position is the second heading.
        assert!(REPEATED[..second].ends_with("# Bo\n"));

        // The same words cut from the first section are another place and
        // another evidence digest.
        let first_document = windowed(REPEATED, first, first + LINE.len());
        let first_positions = quote_positions(context, &batch, &claims, &first_document).unwrap();
        assert_eq!(first_positions[0].start, first);
        let first_input: Value = serde_json::from_str(
            &support_batch_input(context, &batch, &first_document, &first_positions, None).unwrap(),
        )
        .unwrap();
        assert_eq!(
            first_input["candidates"][0]["quote_occurrence"],
            json!({"number": 1, "of": 2})
        );
        assert_ne!(
            evidence_digest(context, &document, &positions),
            evidence_digest(context, &first_document, &first_positions)
        );
        // The digest also binds each quote position inside one window.
        let moved = [QuotePosition {
            start: positions[0].start + 1,
            ..positions[0]
        }];
        assert_ne!(
            evidence_digest(context, &document, &positions),
            evidence_digest(context, &document, &moved)
        );

        // Quote-only carries no positions and no digest.
        let quote_only = SupportEvidenceContext::Quote;
        assert!(quote_positions(quote_only, &batch, &claims, &document)
            .unwrap()
            .is_empty());
        assert_eq!(evidence_digest(quote_only, &document, &[]), None);
        // A document request without a position for a candidate is refused.
        assert!(support_batch_input(context, &batch, &document, &[], None).is_err());
    }

    #[test]
    fn multibyte_text_before_the_node_keeps_byte_offsets_exact() {
        let context = SupportEvidenceContext::Document;
        // Two, three and four byte characters precede the node.
        const DOCUMENT: &str =
            "\u{c5}sa, Zo\u{eb}, \u{6771}\u{4eac} \u{1d11e}\n\u{d6}ppet p\u{e5} fredag.\n";
        const NODE: &str = "\u{d6}ppet p\u{e5} fredag.";
        const QUOTE: &str = "p\u{e5} fredag";
        let start = DOCUMENT.find(NODE).unwrap();
        let end = start + NODE.len();
        assert!(start > DOCUMENT[..start].chars().count());
        let (effective, window) =
            resolve_evidence_window(context, NODE, false, Some(DOCUMENT), Some((start, end)));
        assert_eq!(effective, context);
        assert_eq!((window.start, window.end), (start, end));
        let document = windowed(window.text, window.start, window.end);
        let in_node = NODE.find(QUOTE).unwrap();
        let claims = [node_claim("Butiken", in_node, QUOTE)];
        let batch = [quoting(&claims[0])];
        let positions = quote_positions(context, &batch, &claims, &document).unwrap();
        assert_eq!(positions[0].start, start + in_node);
        assert_eq!(&DOCUMENT[positions[0].start..positions[0].end], QUOTE);
        let input: Value = serde_json::from_str(
            &support_batch_input(context, &batch, &document, &positions, None).unwrap(),
        )
        .unwrap();
        assert_eq!(
            input["candidates"][0]["quote_start"],
            json!(start + in_node)
        );
        assert_eq!(
            input["candidates"][0]["quote_occurrence"],
            json!({"number": 1, "of": 1})
        );

        // A window that splits a character, is reversed, is out of range or
        // yields other text never panics and never shows the revision.
        let node_only = EvidenceWindow {
            text: NODE,
            start: 0,
            end: NODE.len(),
        };
        for unplaced in [
            (start + 1, end),
            (start, end - 2),
            (1, end),
            (end, start),
            (start, DOCUMENT.len() + 4),
            (0, NODE.len()),
            (start - 1, end - 1),
        ] {
            assert_eq!(
                resolve_evidence_window(context, NODE, false, Some(DOCUMENT), Some(unplaced)),
                (SupportEvidenceContext::Quote, node_only),
                "window {unplaced:?}"
            );
        }

        // A quote that is not at its position fails verification; nothing
        // is approved from a misplaced quote.
        let mut misplaced = claims.clone();
        misplaced[0].evidence_span.start += 1;
        misplaced[0].evidence_span.end += 1;
        for wrong in [
            quote_positions(context, &batch, &misplaced, &document),
            // The span runs past the node's window.
            quote_positions(
                context,
                &batch,
                &claims,
                &windowed(DOCUMENT, start, start + in_node),
            ),
            // No claim at the candidate's index.
            quote_positions(context, &batch, &[], &document),
        ] {
            let error = wrong.unwrap_err().to_string();
            assert!(error.contains("support_quote_position_mismatch"), "{error}");
        }
    }

    fn request_scope<'a>(system_prompt: &'a str, repair: bool) -> RequestScope<'a> {
        RequestScope {
            work_run: Some("work_run:fixture".into()),
            revision: "doc_revision:fixture".into(),
            node: "doc_node:fixture".into(),
            repair,
            system_prompt,
            context: SupportEvidenceContext::Document,
            window: (0, TEXT.len()),
            occurrence_rule: false,
            evidence_digest: Some("digest"),
        }
    }

    #[test]
    fn a_correlated_request_carries_its_id_and_an_uncorrelated_one_is_unchanged() {
        let batch = [candidate(None, None)];
        let quote = SupportEvidenceContext::Quote;
        let context = SupportEvidenceContext::Document;
        // Quote-only, correlated: an object with the id and the same list.
        let input: Value = serde_json::from_str(
            &support_batch_input(quote, &batch, &document(None), &[], Some("id-1")).unwrap(),
        )
        .unwrap();
        assert_eq!(input["request_id"], "id-1");
        assert_eq!(input["candidates"], serde_json::to_value(&batch).unwrap());
        assert_eq!(input.as_object().unwrap().len(), 2);
        // Document, correlated: the id beside the document and candidates.
        let input: Value = serde_json::from_str(
            &support_batch_input(context, &batch, &document(None), &positions(), Some("id-2"))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(input["request_id"], "id-2");
        assert_eq!(input["document"]["text"], TEXT);
        // Uncorrelated: no id anywhere, and quote-only is the bare list.
        let plain =
            support_batch_input(context, &batch, &document(None), &positions(), None).unwrap();
        assert!(!plain.contains("request_id"));
        assert_eq!(
            support_batch_input(quote, &batch, &document(None), &[], None).unwrap(),
            serde_json::to_string(&batch).unwrap()
        );
        // The prompt: the correlation section is added last and only then.
        let section = include_str!("../../prompts/assertion_support_correlation.txt");
        for (context, occurrence) in [(quote, false), (quote, true), (context, false)] {
            let plain = support_system_prompt(context, occurrence, false);
            assert!(!plain.contains("request_id"));
            let correlated = support_system_prompt(context, occurrence, true);
            assert!(correlated.starts_with(&format!("{plain}\n{section}\n")));
            // The exact response shape is stated, with the occurrence
            // member only under the occurrence rule.
            assert!(correlated.contains("\"decisions\": [{\"index\""));
            assert_eq!(
                correlated.contains("\"occurrence\": <true or false>"),
                occurrence
            );
        }
    }

    #[test]
    fn the_new_contract_is_decided_from_the_configured_settings() {
        use crate::extraction::UnsupportedClaims::{Drop, DropAfterRepair, Reject};
        use SupportEvidenceContext::{Document, Quote};
        // Everything at its default: the contract from before.
        assert!(!new_verification_contract(Quote, Reject, false));
        // Any one setting off its default is the new contract, also the
        // occurrence rule alone with quote-only and the rejecting policy.
        for (context, policy, occurrence_rule) in [
            (Quote, Reject, true),
            (Document, Reject, false),
            (Quote, Drop, false),
            (Quote, DropAfterRepair, false),
            (Document, Drop, true),
        ] {
            assert!(new_verification_contract(context, policy, occurrence_rule));
        }
        assert!(!VerifierSettings::default().new_contract);
    }

    #[test]
    fn a_verdict_envelope_is_recognized_parsed_and_validated_locally() {
        // What counts as a verdict envelope: an object with either member.
        for envelope in [
            json!({"request_id": "x"}),
            json!({"decisions": []}),
            json!({"request_id": null, "extra": true}),
            json!({"decisions": "nonsense", "extra": 1}),
        ] {
            assert!(is_verdict_envelope(&envelope), "{envelope}");
        }
        for other in [
            json!([]),
            json!([{"request_id": "x", "decisions": []}]),
            json!("text"),
            json!(7),
            json!(null),
            json!({}),
            json!({"error": "overloaded"}),
        ] {
            assert!(!is_verdict_envelope(&other), "{other}");
        }
        // The reply text is the JSON document, optionally in one code fence.
        let envelope = json!({"request_id": "x", "decisions": []});
        for text in [
            envelope.to_string(),
            format!("  {envelope}\n"),
            format!("```json\n{envelope}\n```"),
            format!("```\n{envelope}\n```"),
            format!("```{envelope}```"),
        ] {
            assert_eq!(
                parse_verdict_text(&text).as_ref(),
                Some(&envelope),
                "{text}"
            );
        }
        assert_eq!(parse_verdict_text("[1, 2, 3]"), Some(json!([1, 2, 3])));
        for text in [
            "",
            "   ",
            "not json",
            "Here it is: {\"decisions\": []}",
            "```json\n```",
        ] {
            assert_eq!(parse_verdict_text(text), None, "{text}");
        }
        // The complete shape, checked locally.
        let valid = json!({"request_id": "x", "decisions": [{"index": 0, "supported": true}]});
        assert_eq!(validate_correlated_envelope(&valid, false), Ok(()));
        let with_occurrence = json!({"request_id": "x", "decisions": [
            {"index": 0, "supported": true, "occurrence": false}]});
        assert_eq!(validate_correlated_envelope(&with_occurrence, true), Ok(()));
        assert_eq!(
            validate_correlated_envelope(&json!({"decisions": []}), false),
            Ok(())
        );
        for (envelope, occurrence) in [
            (json!([]), false),
            (json!({"request_id": "x"}), false),
            (json!({"request_id": "x", "decisions": {}}), false),
            (
                json!({"request_id": "x", "decisions": [], "note": 1}),
                false,
            ),
            (json!({"decisions": [7]}), false),
            (json!({"decisions": [{"index": 0}]}), false),
            (json!({"decisions": [{"supported": true}]}), false),
            (
                json!({"decisions": [{"index": -1, "supported": true}]}),
                false,
            ),
            (
                json!({"decisions": [{"index": "0", "supported": true}]}),
                false,
            ),
            (
                json!({"decisions": [{"index": 0, "supported": "yes"}]}),
                false,
            ),
            (
                json!({"decisions": [{"index": 0, "supported": true, "why": "x"}]}),
                false,
            ),
            // The occurrence member belongs to the occurrence rule only.
            (with_occurrence.clone(), false),
            (valid.clone(), true),
            (
                json!({"decisions": [{"index": 0, "supported": true, "occurrence": 1}]}),
                true,
            ),
        ] {
            let reason = validate_correlated_envelope(&envelope, occurrence).unwrap_err();
            assert!(!reason.is_empty());
        }
    }

    #[test]
    fn a_request_id_is_bound_to_its_request_and_must_be_echoed_exactly() {
        // Ids are opaque and distinct.
        let (one, two) = (new_request_id(), new_request_id());
        assert_ne!(one, two);
        assert_eq!(one.len(), 32);
        // Exact echo only.
        assert!(require_request_echo(&one, Some(&json!(one))).is_ok());
        for (returned, what) in [
            (None, "no request id"),
            (Some(Value::Null), "no request id"),
            (Some(json!(two)), "the id of another request"),
            (Some(json!("")), "the id of another request"),
            (Some(json!(&one[1..])), "the id of another request"),
            // An id that is not a string is unusable, also when its text
            // would match.
            (Some(json!(7)), "an unusable request id"),
            (Some(json!([one])), "an unusable request id"),
            (Some(json!({"id": one})), "an unusable request id"),
            (Some(json!(true)), "an unusable request id"),
        ] {
            let error = require_request_echo(&one, returned.as_ref())
                .unwrap_err()
                .to_string();
            assert!(error.contains(SUPPORT_PROTOCOL_FAILURE_PREFIX), "{error}");
            assert!(error.ends_with(what), "{error}");
            // Neither id is echoed.
            assert!(!error.contains(&one) && !error.contains(&two));
        }
        // The binding covers the id, the batch, the exact input, the run,
        // whether it is a repair, the prompt and the evidence.
        let bound = bind_request(&one, 0, "input", &request_scope("prompt", false));
        assert_eq!(bound.id, one);
        assert_eq!(bound.batch, 0);
        assert_eq!(bound.evidence_context, "document");
        assert_eq!(bound.selected_window, Some([0, TEXT.len()]));
        let other_run = RequestScope {
            work_run: Some("work_run:other".into()),
            ..request_scope("prompt", false)
        };
        let other_evidence = RequestScope {
            evidence_digest: Some("other"),
            ..request_scope("prompt", false)
        };
        let quote_only = RequestScope {
            context: SupportEvidenceContext::Quote,
            ..request_scope("prompt", false)
        };
        for different in [
            bind_request(&two, 0, "input", &request_scope("prompt", false)),
            bind_request(&one, 1, "input", &request_scope("prompt", false)),
            bind_request(&one, 0, "other input", &request_scope("prompt", false)),
            bind_request(&one, 0, "input", &request_scope("other prompt", false)),
            bind_request(&one, 0, "input", &request_scope("prompt", true)),
            bind_request(&one, 0, "input", &other_run),
            bind_request(&one, 0, "input", &other_evidence),
            bind_request(&one, 0, "input", &quote_only),
        ] {
            assert_ne!(different.request_sha256, bound.request_sha256);
        }
        let narrowed = bind_request(&one, 0, "input", &quote_only);
        assert_eq!(narrowed.evidence_context, "quote");
        assert_eq!(narrowed.selected_window, None);

        // The identity of a verification names its correlated requests;
        // without any it is unchanged.
        let batches = [
            AnsweredBatch {
                indices: vec![0, 1],
                request: Some(bound.clone()),
            },
            AnsweredBatch {
                indices: vec![2],
                request: Some(bind_request(
                    &two,
                    1,
                    "input",
                    &request_scope("prompt", false),
                )),
            },
        ];
        let digest = requests_digest(&batches).unwrap();
        let identity: Value =
            serde_json::from_str(&correlated_identity(r#"{"model":"m"}"#, &batches)).unwrap();
        assert_eq!(identity, json!({"model": "m", "requests": digest}));
        let plain: Value =
            serde_json::from_str(&correlated_identity("mock-model", &batches)).unwrap();
        assert_eq!(plain, json!({"verifier": "mock-model", "requests": digest}));
        assert_ne!(requests_digest(&batches[..1]), Some(digest));
        let uncorrelated = [AnsweredBatch {
            indices: vec![0],
            request: None,
        }];
        assert_eq!(requests_digest(&uncorrelated), None);
        assert_eq!(
            correlated_identity("mock-model", &uncorrelated),
            "mock-model"
        );
        // A record written before correlation still reads, and a record
        // without a request serializes without the field.
        let record = json!({
            "contract": CLAIM_VERDICT_CONTRACT, "proposal_index": 0, "claim": {},
            "evidence_start": 0, "evidence_end": 1, "quote_sha256": null,
            "evidence_valid": true, "supported": true, "occurrence": null,
            "disposition": "accepted", "evidence_digest": null, "verifier": "v"
        });
        let read: ClaimVerdictRecord = serde_json::from_value(record.clone()).unwrap();
        assert_eq!(read.verification_request, None);
        assert_eq!(serde_json::to_value(&read).unwrap(), record);
    }

    #[test]
    fn quote_occurrence_counts_from_the_start_and_is_bounded() {
        assert_eq!(quote_occurrence("abc abc abc", "abc", 4), Some((2, 3)));
        // Overlapping occurrences are separate places.
        assert_eq!(quote_occurrence("aaa", "aa", 1), Some((2, 2)));
        // Not an occurrence at that position.
        assert_eq!(quote_occurrence("abc abc", "abc", 1), None);
        assert_eq!(quote_occurrence("abc", "", 0), None);
        // Multibyte text.
        assert_eq!(
            quote_occurrence("\u{e5}\u{e5}\u{e5}", "\u{e5}\u{e5}", 2),
            Some((2, 2))
        );
        // Beyond the bound only the byte position is given.
        let many = "a".repeat(QUOTE_OCCURRENCE_SCAN_MAX + 1);
        assert_eq!(quote_occurrence(&many, "a", 0), None);
        assert_eq!(
            quote_occurrence(&many[1..], "a", 0),
            Some((1, QUOTE_OCCURRENCE_SCAN_MAX))
        );
    }

    #[test]
    fn every_proposed_claim_gets_a_record_of_its_original_form_decision_and_disposition() {
        use crate::extraction::{AssertionValidator, SupportVerification};
        use elephant_types::records::assertion::EvidenceSpan;
        use elephant_types::{Link, RecordId, TableName};
        const TEXT: &str = "Ada joined the board.";
        let claim =
            |subject: &str, start: u32, end: u32, quote: Option<&str>| super::super::RawAssertion {
                support_verification: None,
                subject_text: subject.into(),
                predicate_text: "member_of".into(),
                object_text: Some("the board".into()),
                object_literal: None,
                evidence_span: EvidenceSpan {
                    revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                    node: Some(Link::new(RecordId::new_v4(TableName::DocNode))),
                    start,
                    end,
                    quote_hash: quote
                        .map(AssertionValidator::hash_quote)
                        .unwrap_or_default(),
                },
                confidence: 0.9,
                quote: quote.map(str::to_string),
                source_event_time: None,
                source_event_time_precision: None,
                event_title: Some("Board".into()),
                temporal_scope: None,
                event_lineage_key: None,
                subject_entity_id: Some("entity:hint".into()),
                subject_entity_type: Some("person".into()),
                object_entity_id: None,
                object_entity_type: Some("group".into()),
                significance: Some("high".into()),
            };
        // As proposed: an accepted claim, a refused claim, a claim whose
        // evidence does not match the text, and a supported claim that for
        // some reason ends without a receipt.
        let proposal = vec![
            claim("Ada", 0, 21, Some(TEXT)),
            claim("Grace", 0, 21, Some(TEXT)),
            claim("Edith", 3, 9, Some("not in the text")),
            claim("Mary", 0, 21, Some(TEXT)),
        ];
        let proposed = ProposedClaim::snapshot(&proposal);
        // Normalization then clears the evidence of the mismatched claim and
        // verification mints one receipt; the records must not follow that.
        let mut after = proposal.clone();
        after[2].evidence_span.start = 0;
        after[2].evidence_span.end = 0;
        after[2].quote = None;
        after[0].support_verification = Some(SupportVerification::verified(&after[0], "fixture"));
        let records = claim_verdict_records(
            &proposed,
            &after,
            &[0, 1, 3],
            &[(0, true, Some(false)), (1, false, None), (3, true, None)],
            Some("digest"),
            Some("verifier-identity"),
        );
        assert_eq!(records.len(), 4, "one record per proposed claim");
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.contract, CLAIM_VERDICT_CONTRACT);
            assert_eq!(record.proposal_index, index);
            assert_eq!(record.evidence_digest.as_deref(), Some("digest"));
        }
        // The complete original claim, not the normalized one.
        assert_eq!(records[0].claim["subject"], "Ada");
        assert_eq!(records[0].claim["subject_entity"], "entity:hint");
        assert_eq!(records[0].claim["object_type"], "group");
        assert_eq!(records[0].claim["event_title"], "Board");
        assert_eq!(records[0].claim["significance"], "high");
        assert_eq!(
            records[0].quote_sha256.as_deref(),
            Some(AssertionValidator::hash_quote(TEXT).as_str())
        );
        assert_eq!((records[2].evidence_start, records[2].evidence_end), (3, 9));
        assert_eq!(
            records[2].quote_sha256.as_deref(),
            Some(AssertionValidator::hash_quote("not in the text").as_str())
        );
        // The factual decision and the disposition are separate facts.
        assert_eq!(records[0].supported, Some(true));
        assert_eq!(records[0].occurrence, Some(false));
        assert_eq!(records[0].disposition, ClaimDisposition::Accepted);
        assert_eq!(records[1].supported, Some(false));
        assert_eq!(records[1].disposition, ClaimDisposition::RefusedByVerifier);
        // Malformed evidence is not a negative verdict: the verifier was
        // never asked, and no verification is named.
        assert!(!records[2].evidence_valid);
        assert_eq!(records[2].supported, None);
        assert_eq!(records[2].disposition, ClaimDisposition::InvalidEvidence);
        assert_eq!(records[2].verifier, None);
        // A positive decision without a receipt is not acceptance.
        assert_eq!(records[3].supported, Some(true));
        assert_eq!(
            records[3].disposition,
            ClaimDisposition::SupportedWithoutReceipt
        );
        // Positive and negative decisions name the same verification.
        for index in [0, 1, 3] {
            assert_eq!(
                records[index].verifier.as_deref(),
                Some("verifier-identity")
            );
        }
        // The exact accepted set.
        let accepted: Vec<_> = records
            .iter()
            .filter(|record| record.disposition == ClaimDisposition::Accepted)
            .map(|record| record.proposal_index)
            .collect();
        assert_eq!(accepted, [0]);
        // Round trip through the staged form.
        let staged = serde_json::to_value(&records).unwrap();
        assert_eq!(staged[2]["disposition"], "invalid_evidence");
        let back: Vec<ClaimVerdictRecord> = serde_json::from_value(staged).unwrap();
        assert_eq!(back, records);
    }
}
