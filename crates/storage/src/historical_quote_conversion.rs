//! Declared conversion of legacy evidence quote hashes (`legacy-quote-sha256-v1`).
//!
//! The legacy Elephant writer stored a quote hash as `DefaultHasher` over the
//! quote (`str` framing: the UTF-8 bytes followed by `0xFF`), formatted as
//! unpadded lowercase hex of the 64-bit result. `DefaultHasher` is not a stable
//! format, so this module pins the algorithm it used: SipHash-1-3 with both
//! keys zero. A legacy value is converted to the SHA-256 encoding the read
//! path verifies only when it matches the exact quote bytes of its own,
//! verified, immutable revision. Nothing else is normalized or guessed.
use crate::canonical_commit::CanonicalRecord;
use elephant_types::records::assertion::EvidenceSpan;
use elephant_types::records::DocRevision;
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Version of the declared transformation recorded in adoption proofs.
pub const LEGACY_QUOTE_CONVERSION_VERSION: &str = "legacy-quote-sha256-v1";

/// SipHash-1-3 over `data` with the given keys.
fn siphash13(k0: u64, k1: u64, data: &[u8]) -> u64 {
    let mut v0 = k0 ^ 0x736f_6d65_7073_6575;
    let mut v1 = k1 ^ 0x646f_7261_6e64_6f6d;
    let mut v2 = k0 ^ 0x6c79_6765_6e65_7261;
    let mut v3 = k1 ^ 0x7465_6462_7974_6573;
    let round = |v0: &mut u64, v1: &mut u64, v2: &mut u64, v3: &mut u64| {
        *v0 = v0.wrapping_add(*v1);
        *v1 = v1.rotate_left(13);
        *v1 ^= *v0;
        *v0 = v0.rotate_left(32);
        *v2 = v2.wrapping_add(*v3);
        *v3 = v3.rotate_left(16);
        *v3 ^= *v2;
        *v0 = v0.wrapping_add(*v3);
        *v3 = v3.rotate_left(21);
        *v3 ^= *v0;
        *v2 = v2.wrapping_add(*v1);
        *v1 = v1.rotate_left(17);
        *v1 ^= *v2;
        *v2 = v2.rotate_left(32);
    };
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut word = [0_u8; 8];
        word.copy_from_slice(chunk);
        let m = u64::from_le_bytes(word);
        v3 ^= m;
        round(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= m;
    }
    let mut last = [0_u8; 8];
    let tail = chunks.remainder();
    last[..tail.len()].copy_from_slice(tail);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "SipHash folds the low byte of the message length into the last word"
    )]
    {
        last[7] = data.len() as u8;
    }
    let m = u64::from_le_bytes(last);
    v3 ^= m;
    round(&mut v0, &mut v1, &mut v2, &mut v3);
    v0 ^= m;
    v2 ^= 0xff;
    for _ in 0..3 {
        round(&mut v0, &mut v1, &mut v2, &mut v3);
    }
    v0 ^ v1 ^ v2 ^ v3
}

/// The legacy quote hash: SipHash-1-3 (zero keys) over the `str` framing
/// (bytes, then `0xFF`), unpadded lowercase hex.
#[must_use]
pub fn legacy_quote_hash(quote: &str) -> String {
    let mut framed = Vec::with_capacity(quote.len() + 1);
    framed.extend_from_slice(quote.as_bytes());
    framed.push(0xff);
    format!("{:x}", siphash13(0, 0, &framed))
}

/// Whether a stored quote hash is already in the SHA-256 encoding the read
/// path accepts (64 hex digits, optionally prefixed `sha256:`).
#[must_use]
pub fn is_sha256_encoding(hash: &str) -> bool {
    let hash = hash.strip_prefix("sha256:").unwrap_or(hash);
    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Why a span keeps its stored quote hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteKept {
    /// Already SHA-256 encoded.
    Modern,
    /// An explicit empty (0..0) span: ungrounded, never converted.
    ZeroSpan,
    /// The span's revision is not among the verified revisions available.
    RevisionUnavailable,
    /// The revision's own text hash does not verify.
    RevisionTextHash,
    /// The span is empty or reversed (but not 0..0).
    DegenerateSpan,
    /// The range is outside the text or not on UTF-8 boundaries.
    SpanOutOfRange,
    /// The quoted bytes are blank.
    BlankQuote,
    /// The stored value is not the legacy hash of these exact bytes.
    LegacyMismatch,
}

/// The outcome for one evidence span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteOutcome {
    /// Converted from the verified legacy value to SHA-256 hex.
    Converted {
        /// Original stored value.
        original: String,
        /// SHA-256 hex of the exact quote bytes.
        converted: String,
    },
    /// Kept unchanged, with the reason.
    Kept(QuoteKept),
}

/// Decide the conversion of one span against the verified revisions.
#[must_use]
pub fn convert_span(
    span: &EvidenceSpan,
    revisions: &BTreeMap<RecordId, &DocRevision>,
) -> QuoteOutcome {
    if span.start == 0 && span.end == 0 {
        return QuoteOutcome::Kept(QuoteKept::ZeroSpan);
    }
    if is_sha256_encoding(&span.quote_hash) {
        return QuoteOutcome::Kept(QuoteKept::Modern);
    }
    let Some(revision) = revisions.get(span.revision.id()) else {
        return QuoteOutcome::Kept(QuoteKept::RevisionUnavailable);
    };
    if revision.base.id != *span.revision.id()
        || !crate::read_eligibility::hash_matches(&revision.text, &revision.text_hash)
    {
        return QuoteOutcome::Kept(QuoteKept::RevisionTextHash);
    }
    if span.start >= span.end {
        return QuoteOutcome::Kept(QuoteKept::DegenerateSpan);
    }
    let Some(quote) = revision.text.get(span.start as usize..span.end as usize) else {
        return QuoteOutcome::Kept(QuoteKept::SpanOutOfRange);
    };
    if quote.trim().is_empty() {
        return QuoteOutcome::Kept(QuoteKept::BlankQuote);
    }
    if legacy_quote_hash(quote) != span.quote_hash {
        return QuoteOutcome::Kept(QuoteKept::LegacyMismatch);
    }
    QuoteOutcome::Converted {
        original: span.quote_hash.clone(),
        converted: hex::encode(Sha256::digest(quote.as_bytes())),
    }
}

/// One converted span of one record, kept in the adoption proof so the
/// original stored value is never lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoricalQuoteConversion {
    /// Position of the span in the record (for example `evidence[2].span`).
    pub path: String,
    /// Revision the quote was verified against.
    pub revision: RecordId,
    /// Original stored legacy value.
    pub original: String,
    /// Converted SHA-256 hex.
    pub converted: String,
}

/// Every evidence span of a record, with its position, in a fixed order.
fn spans_mut(record: &mut CanonicalRecord) -> Vec<(String, &mut EvidenceSpan)> {
    match record {
        CanonicalRecord::Assertion(row) => vec![("evidence".to_owned(), &mut row.evidence)],
        CanonicalRecord::Rel(row) => row
            .evidence
            .iter_mut()
            .enumerate()
            .map(|(index, evidence)| (format!("evidence[{index}].span"), &mut evidence.span))
            .collect(),
        CanonicalRecord::Attribute(row) => row
            .evidence
            .iter_mut()
            .enumerate()
            .map(|(index, evidence)| (format!("evidence[{index}].span"), &mut evidence.span))
            .collect(),
        CanonicalRecord::TruthSlot(row) => row
            .current_values
            .iter_mut()
            .enumerate()
            .flat_map(|(value, current)| {
                current
                    .evidence
                    .iter_mut()
                    .enumerate()
                    .map(move |(index, evidence)| {
                        (
                            format!("current_values[{value}].evidence[{index}].span"),
                            &mut evidence.span,
                        )
                    })
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Revisions cited by the record's non-empty evidence spans.
#[must_use]
pub fn span_revisions(record: &CanonicalRecord) -> std::collections::BTreeSet<RecordId> {
    let mut record = record.clone();
    spans_mut(&mut record)
        .into_iter()
        .filter(|(_, span)| !(span.start == 0 && span.end == 0))
        .map(|(_, span)| span.revision.id().clone())
        .collect()
}

/// Outcome of converting every span of one record.
#[derive(Debug, Clone)]
pub struct RecordConversion {
    /// The record with every verified legacy value converted.
    pub after: CanonicalRecord,
    /// The converted spans (empty when nothing changed).
    pub conversions: Vec<HistoricalQuoteConversion>,
    /// Kept spans by reason.
    pub kept: BTreeMap<QuoteKept, u64>,
}

/// Apply [`convert_span`] to every evidence span of `record`.
#[must_use]
pub fn convert_record(
    record: &CanonicalRecord,
    revisions: &BTreeMap<RecordId, &DocRevision>,
) -> RecordConversion {
    let mut after = record.clone();
    let mut conversions = Vec::new();
    let mut kept = BTreeMap::new();
    for (path, span) in spans_mut(&mut after) {
        match convert_span(span, revisions) {
            QuoteOutcome::Converted {
                original,
                converted,
            } => {
                conversions.push(HistoricalQuoteConversion {
                    path,
                    revision: span.revision.id().clone(),
                    original,
                    converted: converted.clone(),
                });
                span.quote_hash = converted;
            }
            QuoteOutcome::Kept(reason) => *kept.entry(reason).or_insert(0) += 1,
        }
    }
    RecordConversion {
        after,
        conversions,
        kept,
    }
}

/// Re-apply conversions recorded in an adoption proof to the original record: every
/// recorded span must exist at its path, hold the recorded original value and cite the
/// recorded revision.
///
/// Used where the revision bytes are not at hand (replay of a committed adoption); the
/// commit itself verified them.
///
/// # Errors
/// Returns an integrity error when any recorded conversion does not apply
/// exactly.
pub fn apply_recorded(
    record: &mut CanonicalRecord,
    conversions: &[HistoricalQuoteConversion],
) -> crate::StorageResult<()> {
    let invalid =
        || crate::StorageError::DataIntegrityError("recorded quote conversion differs".into());
    let mut spans: BTreeMap<String, &mut EvidenceSpan> = spans_mut(record).into_iter().collect();
    for conversion in conversions {
        let span = spans.get_mut(&conversion.path).ok_or_else(invalid)?;
        if span.quote_hash != conversion.original || span.revision.id() != &conversion.revision {
            return Err(invalid());
        }
        span.quote_hash.clone_from(&conversion.converted);
    }
    Ok(())
}

/// [`apply_recorded`] for a typed historical delta row, checked against the
/// adoption proof: the converted row must be exactly the row the proof
/// certified (`certified` is its graph fingerprint). Only the graph tables
/// whose spans the conversion covers can carry recorded conversions.
///
/// # Errors
/// Returns an integrity error when the row is of another table, a recorded
/// conversion does not apply exactly, or the result is not the certified row.
pub(crate) fn apply_recorded_transfer(
    record: &mut crate::transfer_batch::TransferRecord,
    conversions: &[HistoricalQuoteConversion],
    certified: &str,
) -> crate::StorageResult<()> {
    use crate::transfer_batch::TransferRecord;
    let invalid =
        || crate::StorageError::DataIntegrityError("recorded quote conversion differs".into());
    let mut canonical = match record {
        TransferRecord::Assertion(row) => CanonicalRecord::Assertion(Box::new(row.clone())),
        TransferRecord::Attribute(row) => CanonicalRecord::Attribute(Box::new(row.clone())),
        TransferRecord::Rel(row) => CanonicalRecord::Rel(Box::new(row.clone())),
        TransferRecord::TruthSlot(row) => CanonicalRecord::TruthSlot(Box::new(row.clone())),
        _ => return Err(invalid()),
    };
    apply_recorded(&mut canonical, conversions)?;
    if canonical.fingerprint()? != certified {
        return Err(invalid());
    }
    *record = match canonical {
        CanonicalRecord::Assertion(row) => TransferRecord::Assertion(*row),
        CanonicalRecord::Attribute(row) => TransferRecord::Attribute(*row),
        CanonicalRecord::Rel(row) => TransferRecord::Rel(*row),
        CanonicalRecord::TruthSlot(row) => TransferRecord::TruthSlot(*row),
        _ => return Err(invalid()),
    };
    Ok(())
}

#[cfg(test)]
#[path = "historical_quote_conversion_tests.rs"]
mod tests;
