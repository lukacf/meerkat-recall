#![allow(
    clippy::panic,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stderr)]
use super::*;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::{Link, TableName};
use std::hash::{Hash, Hasher};

/// Today's std `DefaultHasher` over a `str`, as the legacy writer called it.
fn std_legacy(quote: &str) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    quote.hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

const VECTORS: &[&str] = &[
    "",
    "a",
    "abcdefg",
    "abcdefgh",
    "abcdefghi",
    "Alice works at Acme Corp",
    "Hej på dig, åäö ÅÄÖ",
    "emoji \u{1F418} and CJK \u{8A18}\u{61B6}",
    "embedded\0NUL\0bytes",
    "line\nbreak\ttab",
];

/// The pinned implementation equals the hasher the legacy writer used, on
/// ASCII, non-ASCII, NUL, empty and block-boundary inputs.
#[test]
fn pinned_siphash13_equals_the_legacy_writer_hasher() {
    for quote in VECTORS {
        assert_eq!(legacy_quote_hash(quote), std_legacy(quote), "{quote:?}");
    }
}

const PINNED: &[&str] = &[
    "30406ea523c53def",
    "719b50b9a4f0e9f3",
    "2295ef44bd078ae9",
    "5cd7657fa7f96c16",
    "c8ebc5efcb27092d",
    "4511f94244a19cb0",
    "5190989360e31096",
    "690cbfb763b9beaf",
    "ac9e91164c02595e",
    "a16b0b874f21eeb2",
];
/// The first `q{n}` whose output has a leading zero nibble.
const LEADING_ZERO: (&str, &str) = ("q35", "f85482e3ada5090");

/// Fixed outputs, so the conversion never depends on a later std hasher.
#[test]
fn pinned_outputs_do_not_depend_on_std() {
    let pinned: Vec<String> = VECTORS
        .iter()
        .map(|quote| legacy_quote_hash(quote))
        .collect();
    assert_eq!(
        pinned,
        PINNED.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()
    );
}

/// Unpadded formatting: an output with leading zero nibbles is shorter than
/// 16 characters and must be compared exactly so.
#[test]
fn unpadded_hex_is_compared_exactly() {
    let (quote, hash) = (0..100_000)
        .map(|n| format!("q{n}"))
        .map(|quote| {
            let hash = legacy_quote_hash(&quote);
            (quote, hash)
        })
        .find(|(_, hash)| hash.len() < 16)
        .expect("a short output exists");
    assert_eq!(hash, std_legacy(&quote));
    assert_eq!(hash, LEADING_ZERO.1);
    assert_eq!(quote, LEADING_ZERO.0);
    assert!(!is_sha256_encoding(&hash));
}

fn revision(text: &str) -> DocRevision {
    DocRevision {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocRevision),
            "space".into(),
            "fixture".into(),
        ),
        doc: Link::new(RecordId::new_v4(TableName::Doc)),
        text: text.into(),
        text_hash: hex::encode(Sha256::digest(text.as_bytes())),
        renderer: RendererMetadata {
            name: "fixture".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: chrono::Utc::now(),
    }
}

fn span(revision: &DocRevision, start: u32, end: u32, quote_hash: String) -> EvidenceSpan {
    EvidenceSpan {
        revision: Link::new(revision.base.id.clone()),
        node: None,
        start,
        end,
        quote_hash,
    }
}

#[test]
fn only_a_verified_legacy_value_over_the_exact_bytes_converts() {
    let text = "Före: Alice works at Acme Corp. Efter.";
    let rev = revision(text);
    let revisions = BTreeMap::from([(rev.base.id.clone(), &rev)]);
    let start = u32::try_from(text.find("Alice").unwrap()).unwrap();
    let end = start + u32::try_from("Alice works at Acme Corp".len()).unwrap();
    let legacy = legacy_quote_hash("Alice works at Acme Corp");
    assert_eq!(
        convert_span(&span(&rev, start, end, legacy.clone()), &revisions),
        QuoteOutcome::Converted {
            original: legacy.clone(),
            converted: hex::encode(Sha256::digest(b"Alice works at Acme Corp")),
        }
    );
    // Modern values stay, prefixed or not.
    let sha = hex::encode(Sha256::digest(b"Alice works at Acme Corp"));
    for modern in [sha.clone(), format!("sha256:{sha}")] {
        assert_eq!(
            convert_span(&span(&rev, start, end, modern), &revisions),
            QuoteOutcome::Kept(QuoteKept::Modern)
        );
    }
    // An explicit 0..0 span is never converted.
    assert_eq!(
        convert_span(&span(&rev, 0, 0, legacy.clone()), &revisions),
        QuoteOutcome::Kept(QuoteKept::ZeroSpan)
    );
    // Wrong value, shifted range, wrong encoding: kept, never re-hashed.
    for (s, e, hash, why) in [
        (
            start,
            end,
            legacy_quote_hash("Alice works at Acme"),
            QuoteKept::LegacyMismatch,
        ),
        (start + 1, end, legacy.clone(), QuoteKept::LegacyMismatch),
        (
            start,
            end,
            "not-a-legacy-hash".into(),
            QuoteKept::LegacyMismatch,
        ),
        (end, start, legacy.clone(), QuoteKept::DegenerateSpan),
        (start, start, legacy.clone(), QuoteKept::DegenerateSpan),
        (start, 10_000, legacy.clone(), QuoteKept::SpanOutOfRange),
        // Inside the two-byte "ö": not a UTF-8 boundary.
        (2, 6, legacy.clone(), QuoteKept::SpanOutOfRange),
    ] {
        assert_eq!(
            convert_span(&span(&rev, s, e, hash), &revisions),
            QuoteOutcome::Kept(why)
        );
    }
    let blank = revision("a    b");
    let blanks = BTreeMap::from([(blank.base.id.clone(), &blank)]);
    assert_eq!(
        convert_span(&span(&blank, 1, 4, legacy_quote_hash("   ")), &blanks),
        QuoteOutcome::Kept(QuoteKept::BlankQuote)
    );
    // A revision whose own text hash fails is never used, and an absent
    // revision is never substituted.
    let mut broken = revision(text);
    broken.text_hash = legacy_quote_hash(text);
    let broken_revisions = BTreeMap::from([(broken.base.id.clone(), &broken)]);
    assert_eq!(
        convert_span(
            &span(&broken, start, end, legacy.clone()),
            &broken_revisions
        ),
        QuoteOutcome::Kept(QuoteKept::RevisionTextHash)
    );
    let other = revision(text);
    assert_eq!(
        convert_span(&span(&other, start, end, legacy), &revisions),
        QuoteOutcome::Kept(QuoteKept::RevisionUnavailable)
    );
}

#[test]
fn every_span_copy_of_a_record_is_converted_identically_and_recorded() {
    use elephant_types::records::rel::{EvidenceRef, TimeBasis};
    let text = "Bob lives in Lund.";
    let rev = revision(text);
    let revisions = BTreeMap::from([(rev.base.id.clone(), &rev)]);
    let quote = "Bob lives in Lund";
    let end = u32::try_from(quote.len()).unwrap();
    let legacy = legacy_quote_hash(quote);
    let sha = hex::encode(Sha256::digest(quote.as_bytes()));
    let evidence = |span: EvidenceSpan| EvidenceRef {
        assertion: Link::new(RecordId::new_v4(TableName::Assertion)),
        span,
        time_basis: TimeBasis::ObservedAt,
        time_value: chrono::Utc::now(),
    };
    let mut attribute = elephant_types::records::Attribute {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Attribute),
            "space".into(),
            "fixture".into(),
        ),
        subject: Link::new(RecordId::new_v4(TableName::Entity)),
        attr_type: "home".into(),
        value: elephant_types::records::attribute::Literal::String("Lund".into()),
        status: elephant_types::records::rel::ClaimStatus::default(),
        confidence: 0.9,
        validity_window: None,
        evidence: Vec::new(),
        temporal_audit: None,
    };
    attribute.evidence = vec![
        evidence(span(&rev, 0, end, legacy.clone())),
        evidence(span(&rev, 0, 0, legacy.clone())),
        evidence(span(&rev, 0, end, sha.clone())),
    ];
    let record = CanonicalRecord::Attribute(Box::new(attribute));
    let result = convert_record(&record, &revisions);
    assert_eq!(
        result.conversions,
        vec![HistoricalQuoteConversion {
            path: "evidence[0].span".into(),
            revision: rev.base.id.clone(),
            original: legacy,
            converted: sha.clone(),
        }]
    );
    assert_eq!(
        result.kept,
        BTreeMap::from([(QuoteKept::Modern, 1), (QuoteKept::ZeroSpan, 1)])
    );
    let CanonicalRecord::Attribute(after) = &result.after else {
        panic!("same record type");
    };
    assert_eq!(after.evidence[0].span.quote_hash, sha);
    assert_eq!(after.evidence[2].span.quote_hash, sha);
    // Only the quote hash changed.
    let mut restored = after.as_ref().clone();
    restored.evidence[0].span.quote_hash = result.conversions[0].original.clone();
    assert_eq!(
        serde_json::to_value(CanonicalRecord::Attribute(Box::new(restored))).unwrap(),
        serde_json::to_value(&record).unwrap()
    );
}

/// A delta before image takes the recorded conversion only when the result is
/// exactly the row the proof certified; anything else refuses.
#[test]
fn a_recorded_conversion_applies_to_a_delta_row_only_onto_the_certified_row() {
    use crate::transfer_batch::TransferRecord;
    let text = "Bob lives in Lund.";
    let rev = revision(text);
    let revisions = BTreeMap::from([(rev.base.id.clone(), &rev)]);
    let quote = "Bob lives in Lund";
    let end = u32::try_from(quote.len()).unwrap();
    let legacy = legacy_quote_hash(quote);
    let assertion: elephant_types::records::Assertion = serde_json::from_value(
        serde_json::json!({
            "id": RecordId::new_v4(TableName::Assertion).to_string(),
            "space_id": "space", "created_at": chrono::Utc::now(),
            "updated_at": chrono::Utc::now(), "created_by": "fixture", "provenance": {},
            "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
            "subject_text": "Bob", "predicate_raw": "lives_in", "object_text": "Lund",
            "evidence": {"revision": rev.base.id.to_string(), "start": 0, "end": end, "quote_hash": legacy},
            "observed_at": chrono::Utc::now(), "asserted_at": chrono::Utc::now(),
            "assertion_key": "fixture", "confidence": 0.5,
        }),
    )
    .unwrap();
    let record = CanonicalRecord::Assertion(Box::new(assertion.clone()));
    let result = convert_record(&record, &revisions);
    let certified = result.after.fingerprint().unwrap();
    let mut row = TransferRecord::Assertion(assertion.clone());
    apply_recorded_transfer(&mut row, &result.conversions, &certified).unwrap();
    let sha = hex::encode(Sha256::digest(quote.as_bytes()));
    assert!(
        matches!(&row, TransferRecord::Assertion(converted) if converted.evidence.quote_hash == sha)
    );
    // A row that differs from the certified one refuses, as does a recorded
    // original that is not the stored value, or another table.
    let mut changed = assertion.clone();
    changed.confidence = 0.75;
    let mut row = TransferRecord::Assertion(changed);
    assert!(apply_recorded_transfer(&mut row, &result.conversions, &certified).is_err());
    let mut wrong = result.conversions.clone();
    wrong[0].original = legacy_quote_hash("Bob lives in Malmo");
    let mut row = TransferRecord::Assertion(assertion);
    assert!(apply_recorded_transfer(&mut row, &wrong, &certified).is_err());
    let mut row = TransferRecord::DocRevision(rev.clone());
    assert!(apply_recorded_transfer(&mut row, &result.conversions, &certified).is_err());
}
