//! Source metadata for dating a quotation and interpreting relative wording.
use crate::records::{Doc, Source, SourceType};
use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What happened at a producer-supplied timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceTimeBasis {
    /// The content was written.
    Authored,
    /// The sender says the message was sent.
    Sent,
    /// The content was published.
    Published,
    /// A carrier received the item.
    Received,
    /// The provider last updated the item.
    Modified,
}

/// An explicit reference for relative wording, including its original offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SourceReferenceTime {
    /// Producer-declared instant.
    pub time: DateTime<FixedOffset>,
    /// What occurred at this instant.
    pub basis: SourceTimeBasis,
}

/// Source context accompanying a verified quotation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReviewSourceContext {
    /// Declared timestamp of the source content, if supplied.
    pub document_time: Option<DateTime<Utc>>,
    /// What establishes the declared document instant.
    pub document_time_basis: Option<SourceTimeBasis>,
    /// A calendar date when no exact document timestamp is known.
    pub document_date: Option<NaiveDate>,
    /// When the producer observed the source.
    pub source_observed_at: Option<DateTime<Utc>>,
    /// Structured content kind such as `email`, `calendar` or `agent_note`.
    pub source_kind: Option<String>,
    /// Context for source wording that refers to a particular event.
    pub relative_reference: Option<SourceReferenceTime>,
}

fn basis(metadata: &Value, key: &str) -> Option<SourceTimeBasis> {
    SourceTimeBasis::deserialize(metadata.get(key)?).ok()
}

fn has_document_clock(metadata: &Value) -> bool {
    metadata.get("timestamp_basis").is_some()
        || metadata.get("document_date").is_some()
        || Source::declared_time_field(metadata).is_some()
}

fn relative_reference(doc: &Value, source: &Value) -> Option<SourceReferenceTime> {
    let metadata = if doc.get("relative_reference_time").is_some()
        || doc.get("relative_reference_basis").is_some()
    {
        doc
    } else {
        source
    };
    Some(SourceReferenceTime {
        time: DateTime::parse_from_rfc3339(metadata.get("relative_reference_time")?.as_str()?)
            .ok()?,
        basis: basis(metadata, "relative_reference_basis")?,
    })
}

impl ReviewSourceContext {
    /// Read structured document fields and their source fallback. Each time and
    /// its basis must come from the same metadata record.
    #[must_use]
    pub fn from_metadata(doc: &Value, source: Option<&Source>) -> Self {
        let source_metadata = source.map_or(&Value::Null, |s| &s.metadata);
        let (clock, instant) = if has_document_clock(doc) {
            (doc, Source::declared_metadata_time(doc))
        } else if Source::declared_time_field(source_metadata).is_some() {
            (
                source_metadata,
                Source::declared_metadata_time(source_metadata),
            )
        } else {
            (source_metadata, source.and_then(|s| s.timestamp))
        };
        let declared = basis(clock, "timestamp_basis")
            .filter(|b| {
                matches!(
                    b,
                    SourceTimeBasis::Authored | SourceTimeBasis::Sent | SourceTimeBasis::Published
                )
            })
            .zip(instant);
        let (document_time_basis, document_time) = declared.unzip();
        let document_date = if document_time.is_some() {
            None
        } else {
            clock
                .get("document_date")
                .and_then(Value::as_str)
                .filter(|s| s.len() == 10)
                .and_then(|s| {
                    s.parse::<NaiveDate>()
                        .ok()
                        .filter(|day| day.to_string() == s)
                })
        };
        let source_observed_at = source_metadata
            .get("observed_at")
            .or_else(|| doc.get("observed_at"))
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.to_utc());
        let source_kind = doc
            .get("extraction_domain")
            .or_else(|| source_metadata.get("extraction_domain"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
            .map(str::to_owned)
            .or_else(|| {
                let kind = source?.type_;
                (kind != SourceType::Manual).then(|| kind.as_str().to_owned())
            });
        Self {
            document_time,
            document_time_basis,
            document_date,
            source_observed_at,
            source_kind,
            relative_reference: relative_reference(doc, source_metadata),
        }
    }

    /// Prefer the matching immutable manual document template when present.
    #[must_use]
    pub fn at_publication(doc: &Doc, source: &Source) -> Self {
        let doc_id = doc.base.id.to_string();
        let metadata = source
            .metadata
            .get(crate::records::source::SOURCE_MANUAL_DOC_TEMPLATE_KEY)
            .filter(|v| v.get("doc_id").and_then(Value::as_str) == Some(doc_id.as_str()))
            .map_or(&doc.metadata, |v| &v["metadata"]);
        Self::from_metadata(metadata, Some(source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::BaseFields;
    use crate::{RecordId, TableName};
    use serde_json::json;

    #[test]
    fn connector_observation_does_not_date_a_document() -> Result<(), chrono::ParseError> {
        let metadata = json!({
            "observed_at": "2026-11-03T08:14:22Z",
            "extraction_domain": "email",
            "timestamp":"2023-01-05T05:30:00Z",
            "extraction_purpose": "Mail sent on 1 January",
        });
        let context = ReviewSourceContext::from_metadata(&metadata, None);
        assert_eq!(
            context.source_observed_at,
            Some("2026-11-03T08:14:22Z".parse()?)
        );
        assert_eq!(context.source_kind.as_deref(), Some("email"));
        assert_eq!(context.document_time, None);
        assert_eq!(context.document_date, None);
        Ok(())
    }

    #[test]
    fn document_only_date_keeps_its_precision_and_ignores_routing_prose() {
        let metadata = json!({"document_date": "2020-02-29", "source_type": "text/html",
                              "extraction_purpose": "This was written today."});
        let context = ReviewSourceContext::from_metadata(&metadata, None);
        assert_eq!(context.document_time, None);
        assert_eq!(context.document_date, NaiveDate::from_ymd_opt(2020, 2, 29));
        assert_eq!(context.source_observed_at, None);
        assert_eq!(context.source_kind, None);
        for value in [
            "2021-02-29",
            "+123-02-01",
            "2024-2-03",
            "2026-03-04T00:00:00Z",
        ] {
            let invalid = json!({"document_date": value});
            assert_eq!(
                ReviewSourceContext::from_metadata(&invalid, None),
                ReviewSourceContext::default()
            );
        }
    }

    #[test]
    fn only_a_clock_with_its_own_document_basis_can_date_the_content(
    ) -> Result<(), chrono::ParseError> {
        let typed_instant = "2026-07-01T10:00:00Z".parse()?;
        let sent = "2023-02-14T12:15:00Z";
        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "test".into(),
                "fixture".into(),
            ),
            SourceType::Email,
            "hash".into(),
        );
        source.timestamp = Some(typed_instant);
        source.metadata = json!({"extraction_domain":"agent_note"});
        let read = |metadata: &Value, source: &Source| {
            ReviewSourceContext::from_metadata(metadata, Some(source))
        };
        assert_eq!(read(&Value::Null, &source).document_time, None);
        assert_eq!(
            read(&json!({"timestamp_basis":"sent"}), &source).document_time,
            None
        );
        source.metadata = json!({"timestamp_basis":"sent"});
        assert_eq!(
            read(&Value::Null, &source).document_time,
            Some(typed_instant)
        );
        for (marker, expected) in [
            ("authored", SourceTimeBasis::Authored),
            ("sent", SourceTimeBasis::Sent),
            ("published", SourceTimeBasis::Published),
        ] {
            source.metadata = json!({"timestamp":sent, "timestamp_basis":marker});
            let context = read(&Value::Null, &source);
            assert_eq!(context.document_time, Some(sent.parse()?));
            assert_eq!(context.document_time_basis, Some(expected));
        }
        for marker in ["received", "modified", "polled"] {
            source.metadata = json!({"timestamp":sent, "timestamp_basis":marker});
            assert_eq!(read(&Value::Null, &source).document_time, None);
        }
        for invalid in [Value::Null, json!("invalid")] {
            source.metadata = json!({"timestamp":invalid, "time":sent, "timestamp_basis":"sent"});
            assert_eq!(read(&Value::Null, &source).document_time, None);
        }
        Ok(())
    }

    #[test]
    fn relative_wording_keeps_its_offset_and_reference_separate_from_authorship(
    ) -> Result<(), chrono::ParseError> {
        let anchor = "2026-10-12T23:45:00-07:00";
        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "test".into(),
                "fixture".into(),
            ),
            SourceType::Email,
            "hash".into(),
        );
        source.metadata =
            json!({"relative_reference_time":anchor, "relative_reference_basis":"received"});
        let context = ReviewSourceContext::from_metadata(&Value::Null, Some(&source));
        assert_eq!(
            context.relative_reference,
            Some(SourceReferenceTime {
                time: DateTime::parse_from_rfc3339(anchor)?,
                basis: SourceTimeBasis::Received,
            })
        );
        assert_eq!(
            serde_json::to_value(context.relative_reference).ok(),
            Some(json!({
                "time":anchor, "basis":"received",
            }))
        );
        assert_eq!(context.document_time, None);
        for partial in [
            json!({"relative_reference_basis":"authored"}),
            json!({"relative_reference_time":anchor}),
            json!({"relative_reference_time":anchor,"relative_reference_basis":"poll"}),
        ] {
            assert_eq!(
                ReviewSourceContext::from_metadata(&partial, Some(&source)).relative_reference,
                None
            );
        }
        Ok(())
    }

    #[test]
    fn accepted_document_metadata_takes_precedence_over_the_live_document(
    ) -> Result<(), chrono::ParseError> {
        let doc = Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "test".into(),
                "fixture".into(),
            ),
            title: "Letter".into(),
            text: "Letter".into(),
            sidecar_text: None,
            source: None,
            media_attachments: Vec::new(),
            rendition_key: "r1".into(),
            metadata: json!({"timestamp":"2026-11-30T00:00:00Z","extraction_domain":"later"}),
        };
        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "test".into(),
                "fixture".into(),
            ),
            SourceType::Manual,
            "hash".into(),
        );
        source.metadata = json!({"observed_at":"2026-11-20T02:00:00Z","_manual_doc":{
            "doc_id":doc.base.id.to_string(),
            "metadata":{"timestamp":"2024-06-02T15:00:00+02:00","timestamp_basis":"authored","extraction_domain":"agent_note"}
        }});
        let context = ReviewSourceContext::at_publication(&doc, &source);
        assert_eq!(context.document_time, Some("2024-06-02T13:00:00Z".parse()?));
        assert_eq!(
            context.source_observed_at,
            Some("2026-11-20T02:00:00Z".parse()?)
        );
        assert_eq!(context.source_kind.as_deref(), Some("agent_note"));
        Ok(())
    }
}
