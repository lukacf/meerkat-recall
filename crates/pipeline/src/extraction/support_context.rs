//! What the independent support verifier may read besides a claim's own quote.
//!
//! The default contract is quote-only: a claim is supported when its complete
//! meaning follows from its one exact quote. A correct claim then fails when
//! the quote states the fact but the document names the subject in a heading
//! or gives the date in a week heading or a date line. The `document` context
//! lets the verifier read the selected text of the SAME immutable revision,
//! and the time and zone the source declares, to resolve who and when. The
//! asserted content must still follow from the quote, and anything that is
//! not in that revision stays unsupported.
//!
//! Nothing is added to a claim, its evidence span or its receipt format. The
//! verifier identity bound into every receipt carries the composed prompt's
//! hash and the context mode, so a receipt names the contract that minted it.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::support::SupportCandidate;
use crate::error::PipelineError;

/// Environment variable that selects the verifier's evidence context:
/// `quote` (default; also unset or blank) or `document`.
pub const SUPPORT_EVIDENCE_CONTEXT_ENV: &str = "PIPELINE_SUPPORT_EVIDENCE_CONTEXT";

/// Largest selected text, in bytes, that is given to the verifier as document
/// context. A larger window is verified quote-only, which is the stricter
/// contract.
pub const SUPPORT_DOCUMENT_CONTEXT_MAX_BYTES: usize = 65_536;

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
    serde_json::to_string(&json!({
        "document": {
            "text": document.text,
            "source_time": document.source_time.map(|time| time.to_rfc3339()),
            "local_timezone": document.local_timezone.map(|zone| zone.name()),
        },
        "candidates": candidates,
    }))
    .map_err(config)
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
        assert!(prompt.ends_with(include_str!(
            "../../prompts/assertion_support_document.txt"
        )));
        assert_eq!(
            context_contract(SupportEvidenceContext::Document),
            Some("document-context-v1")
        );
    }

    #[test]
    fn event_time_reading_is_a_calendar_value_or_a_declared_local_time_never_a_guess() {
        let zone = Some(chrono_tz::Europe::Stockholm);
        let reading = |time, precision, zone| {
            event_time_reading(&candidate(time, precision).claim, zone)
        };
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
        assert_eq!(reading(Some("2026-11-19T14:30:00Z"), Some("minute"), None), None);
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
}
