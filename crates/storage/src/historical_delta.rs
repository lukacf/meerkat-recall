//! Typed preparation for guarded historical catch-up. This module performs no
//! target writes and cannot construct historical maintenance authority.
use std::collections::BTreeSet;

use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub use crate::historical_delta_vectors::{
    runtime_embedding_fingerprint, HistoricalEmbeddingDelta,
};
use crate::transfer_batch::TransferRecord;
use crate::{StorageError, StorageResult};

const MAX_BATCH_ROWS: usize = 256;
const MAX_BATCH_BYTES: usize = 256 * 1024 * 1024;
const MAX_ROW_BYTES: usize = 64 * 1024 * 1024;

/// A requested historical row transition; deletion never implies erase authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalChangeKind {
    /// Create an absent original record.
    Create,
    /// Replace content while preserving the declared lifecycle.
    Update,
    /// Set the successor soft-deletion marker with explicit destructive intent.
    SoftDelete,
    /// Restore a previously soft-deleted original record.
    Restore,
    /// Remove the target row while retaining snapshot evidence; this is not physical erasure.
    Remove,
}

/// Full typed before/after images, supplied by the verified snapshot adapter.
/// These fingerprints are runtime-domain hashes, not Python planner row hashes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalDeltaRow {
    /// Original record identity shared by the before- and after-images.
    pub id: RecordId,
    /// Requested lifecycle or content transition.
    pub kind: HistoricalChangeKind,
    /// Complete original typed row, absent only for creation.
    pub before: Option<TransferRecord>,
    /// Complete successor typed row, absent only for removal.
    pub after: Option<TransferRecord>,
    /// Runtime-domain fingerprint of the before-image, or absent for creation.
    pub before_fingerprint: Option<String>,
    /// Runtime-domain fingerprint of the after-image, or absent for removal.
    pub after_fingerprint: Option<String>,
    /// Explicit caller intent for removal or soft deletion; never erasure authority.
    pub destructive_intent: bool,
}

/// Source-global maintenance evidence. This is retained as source provenance;
/// it never writes or grants authority over the target migration_history table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRetainedControlDelta {
    /// Original source-global receipt, without target mutation authority.
    pub before: Option<serde_json::Value>,
    /// Successor source-global receipt, without target mutation authority.
    pub after: Option<serde_json::Value>,
    /// Runtime-domain fingerprint of the before-image, or absent for creation.
    pub before_fingerprint: Option<String>,
    /// Runtime-domain fingerprint of the after-image, or absent for removal.
    pub after_fingerprint: Option<String>,
}
/// Validate and hash the supported source-global purge receipt in its distinct runtime domain.
pub fn retained_control_fingerprint(row: &serde_json::Value) -> StorageResult<String> {
    let fields = row
        .as_object()
        .ok_or_else(|| refused("retained_control_shape"))?;
    if fields.len() != 4
        || !["id", "name", "checksum", "applied_at"]
            .iter()
            .all(|key| fields.contains_key(*key))
        || row["id"].as_str() != Some("migration_history:fake_embedding_purge_v1")
        || row["name"].as_str() != Some(crate::fake_embedding_repair::RECEIPT_NAME)
        || row["checksum"].as_str() != Some(crate::fake_embedding_repair::RECEIPT_CHECKSUM)
        || row["applied_at"]
            .as_str()
            .is_none_or(|value| chrono::DateTime::parse_from_rfc3339(value).is_err())
    {
        return Err(refused("retained_control_identity"));
    }
    let mut hash = Sha256::new();
    hash.update(b"recall-historical-retained-control/v1\0");
    hash.update(serde_json::to_vec(row).map_err(|_| refused("retained_control_serialization"))?);
    Ok(hex::encode(hash.finalize()))
}
impl HistoricalRetainedControlDelta {
    fn validate(&self) -> StorageResult<()> {
        if self.before.is_none() && self.after.is_none() || self.before == self.after {
            return Err(refused("retained_control_no_change"));
        }
        for (row, hash) in [
            (&self.before, &self.before_fingerprint),
            (&self.after, &self.after_fingerprint),
        ] {
            match (row, hash) {
                (None, None) => (),
                (Some(row), Some(hash)) if retained_control_fingerprint(row)? == *hash => (),
                _ => return Err(refused("retained_control_hash")),
            }
        }
        Ok(())
    }
}

/// Input declarations are not a capability to write an existing target.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalDeltaBatch {
    /// Version of this serialized declaration.
    pub version: u32,
    /// Digest identifying the complete immutable catch-up input.
    pub migration_id: String,
    /// Original snapshot namespace before the declared relocation.
    pub source_space_id: String,
    /// Destination namespace covered by this declaration.
    pub space_id: String,
    /// SHA-256 of the complete original S0 snapshot file.
    pub before_snapshot_sha256: String,
    /// SHA-256 of the complete successor S1 snapshot file.
    pub after_snapshot_sha256: String,
    /// SHA-256 of the independently bound offline delta plan.
    pub planner_delta_sha256: String,
    /// Zero-based position in the complete ordered batch sequence.
    pub batch_ordinal: u64,
    /// Preceding durable receipt digest, absent only for the first batch.
    pub previous_batch_receipt: Option<String>,
    /// Exact destination epoch required before this transition.
    pub expected_epoch: String,
    /// Ordinary typed row transitions in this atomic batch.
    pub rows: Vec<HistoricalDeltaRow>,
    #[serde(default)]
    /// Exact legacy vector transitions, without current profile approval.
    pub embeddings: Vec<HistoricalEmbeddingDelta>,
    #[serde(default)]
    /// Source-global evidence transitions retained without target control writes.
    pub retained_controls: Vec<HistoricalRetainedControlDelta>,
    /// V2 exact-source transitions. Includes every ordinary V2 effect; a
    /// distinct source-only declaration may retain equal typed fingerprints.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_rows: Vec<crate::historical_source_pair_delta::HistoricalSourceDelta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    /// V2 exact chunk-embedding originals, including typed-equal transitions.
    pub source_embeddings: Vec<crate::historical_source_pair_delta::HistoricalSourceDelta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// V2 exact source-global receipt transition, without a target control write.
    pub source_control: Option<crate::historical_source_global::HistoricalSourceControlDelta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Stable initial import identity required by all V2 source transitions.
    pub source_lineage: Option<crate::historical_source_pair_delta::SourceLineage>,
}

/// Validated input only. Source-owned authority must still prove journal,
/// adoption receipt, epoch, source state, policy and every target before-image.
#[derive(Debug)]
pub struct PreparedDeltaBatch {
    pub(crate) input: HistoricalDeltaBatch,
    pub(crate) digest: String,
    pub(crate) native_rows: Vec<HistoricalDeltaRow>,
    pub(crate) source_rows: Vec<crate::historical_source_pair_delta::PreparedSourceDelta>,
    pub(crate) source_embeddings:
        Vec<crate::historical_source_embedding_delta::PreparedSourceEmbedding>,
}

fn refused(code: &str) -> StorageError {
    StorageError::DataIntegrityError(format!("historical_delta:{code}"))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Exact runtime row image hash, including timestamps and the typed table tag.
///
/// The fixed domain prevents confusion with semantic support fingerprints,
/// which deliberately exclude `updated_at`, or HomeCore's raw JSON hashes.
pub fn runtime_row_fingerprint(row: &TransferRecord) -> StorageResult<String> {
    let value = serde_json::to_value(row).map_err(|_| refused("row_serialization"))?;
    if value.get("table").and_then(serde_json::Value::as_str)
        != Some(row.base().id.table().as_str())
    {
        return Err(refused("typed_table_identity"));
    }
    let bytes = serde_json::to_vec(row).map_err(|_| refused("row_serialization"))?;
    let mut hash = Sha256::new();
    hash.update(b"recall-historical-runtime-row/v1\0");
    hash.update(bytes);
    Ok(hex::encode(hash.finalize()))
}

impl HistoricalDeltaRow {
    pub(crate) fn validate(&self, space: &str) -> StorageResult<()> {
        if self.before.is_none() && self.after.is_none() {
            return Err(refused("empty_effect"));
        }
        for (row, fingerprint) in [
            (&self.before, &self.before_fingerprint),
            (&self.after, &self.after_fingerprint),
        ] {
            match (row, fingerprint) {
                (None, None) => (),
                (Some(row), Some(fingerprint))
                    if row.base().id == self.id
                        && row.base().space_id == space
                        && valid_digest(fingerprint)
                        && runtime_row_fingerprint(row)? == *fingerprint => {}
                _ => return Err(refused("row_identity_space_or_hash")),
            }
        }
        let expected_kind = match (&self.before, &self.after) {
            (None, Some(_)) => HistoricalChangeKind::Create,
            (Some(_), None) => HistoricalChangeKind::Remove,
            (Some(before), Some(after)) => {
                if self.before_fingerprint == self.after_fingerprint {
                    return Err(refused("unchanged_effect"));
                }
                match (
                    before.base().deleted_at.is_some(),
                    after.base().deleted_at.is_some(),
                ) {
                    (false, true) => HistoricalChangeKind::SoftDelete,
                    (true, false) => HistoricalChangeKind::Restore,
                    _ => HistoricalChangeKind::Update,
                }
            }
            (None, None) => return Err(refused("empty_effect")),
        };
        if self.kind != expected_kind
            || (matches!(
                self.kind,
                HistoricalChangeKind::SoftDelete | HistoricalChangeKind::Remove
            ) && !self.destructive_intent)
        {
            return Err(refused("kind_or_destructive_intent"));
        }
        Ok(())
    }

    /// Pure target-image check; the executor must perform it under its original
    /// transaction/custody fence, not use this result as a reusable permission.
    #[cfg(test)]
    pub(crate) fn validate_target(&self, current: Option<&TransferRecord>) -> StorageResult<()> {
        let actual = current.map(runtime_row_fingerprint).transpose()?;
        if actual != self.before_fingerprint {
            return Err(StorageError::Conflict(
                "historical_delta:before_image_changed".into(),
            ));
        }
        Ok(())
    }
}

impl HistoricalDeltaBatch {
    /// Validate bounded typed declarations without reading or changing a target.
    ///
    /// # Errors
    /// Refuses malformed identity, unbound ordering, duplicates and altered rows.
    pub fn prepare(self) -> StorageResult<PreparedDeltaBatch> {
        let mut seen = self.validate_declared_rows()?;
        let bytes = self.bounded_source_declarations()?;
        let mut source_rows = Vec::new();
        let mut native_rows = self.rows.clone();
        let mut source_seen = BTreeSet::new();
        for original in &self.source_rows {
            if !source_seen.insert(original.id.clone()) {
                return Err(refused("duplicate_source_identity"));
            }
            let source = original.prepare(&self.source_space_id)?;
            if source.typed_equal {
                if !seen.insert(&original.id) {
                    return Err(refused("source_only_identity_collision"));
                }
                native_rows.push(source.typed.clone());
            } else {
                let typed = self
                    .rows
                    .iter()
                    .find(|row| row.id == original.id)
                    .ok_or_else(|| refused("source_typed_effect_missing"))?;
                if serde_json::to_vec(typed).map_err(|_| refused("source_typed_serialization"))?
                    != serde_json::to_vec(&source.typed)
                        .map_err(|_| refused("source_typed_serialization"))?
                {
                    return Err(refused("source_typed_effect_changed"));
                }
            }
            source_rows.push(source);
        }
        if self.version == 2 && self.rows.iter().any(|row| !source_seen.contains(&row.id)) {
            return Err(refused("source_coverage_incomplete"));
        }
        let mut source_embeddings = Vec::new();
        for original in &self.source_embeddings {
            if !source_seen.insert(original.id.clone()) {
                return Err(refused("duplicate_source_identity"));
            }
            let source =
                crate::historical_source_embedding_delta::prepare(original, &self.source_space_id)?;
            if source.typed_equal {
                if !seen.insert(&original.id) {
                    return Err(refused("source_embedding_identity_collision"));
                }
            } else {
                let typed = self
                    .embeddings
                    .iter()
                    .find(|row| row.id == original.id)
                    .ok_or_else(|| refused("source_embedding_effect_missing"))?;
                if serde_json::to_vec(typed)
                    .map_err(|_| refused("source_embedding_serialization"))?
                    != serde_json::to_vec(&source.typed)
                        .map_err(|_| refused("source_embedding_serialization"))?
                {
                    return Err(refused("source_embedding_effect_changed"));
                }
            }
            source_embeddings.push(source);
        }
        if self.version == 2
            && self
                .embeddings
                .iter()
                .any(|row| !source_seen.contains(&row.id))
        {
            return Err(refused("source_embedding_coverage_incomplete"));
        }
        if native_rows
            .len()
            .saturating_add(self.embeddings.len())
            .saturating_add(
                source_embeddings
                    .iter()
                    .filter(|row| row.typed_equal)
                    .count(),
            )
            .saturating_add(
                self.retained_controls
                    .len()
                    .max(usize::from(self.source_control.is_some())),
            )
            > MAX_BATCH_ROWS
        {
            return Err(refused("source_batch_rows"));
        }
        let digest = self.canonical_digest(&bytes);
        Ok(PreparedDeltaBatch {
            input: self,
            digest,
            native_rows,
            source_rows,
            source_embeddings,
        })
    }

    fn canonical_digest(&self, bytes: &[u8]) -> String {
        let mut hash = Sha256::new();
        hash.update(if self.version == 1 {
            b"recall-historical-runtime-batch/v1\0"
        } else {
            b"recall-historical-runtime-batch/v2\0"
        });
        hash.update(bytes);
        hex::encode(hash.finalize())
    }

    // Identity/count checks precede every lexical decode or native image preparation.
    fn validate_declared_rows(&self) -> StorageResult<BTreeSet<&RecordId>> {
        if !matches!(self.version, 1 | 2)
            || (self.version == 1
                && (!self.source_rows.is_empty()
                    || !self.source_embeddings.is_empty()
                    || self.source_control.is_some()
                    || self.source_lineage.is_some()))
            || (self.version == 2 && self.source_lineage.is_none())
            || !valid_digest(&self.migration_id)
            || self.source_space_id.is_empty()
            || self.space_id.is_empty()
            || self.space_id.trim() != self.space_id
            || self.expected_epoch.is_empty()
            || ![
                &self.before_snapshot_sha256,
                &self.after_snapshot_sha256,
                &self.planner_delta_sha256,
            ]
            .iter()
            .all(|value| valid_digest(value))
            || (self.rows.is_empty()
                && self.embeddings.is_empty()
                && self.retained_controls.is_empty()
                && self.source_rows.is_empty()
                && self.source_embeddings.is_empty()
                && self.source_control.is_none())
            || self
                .rows
                .len()
                .saturating_add(self.embeddings.len())
                .saturating_add(self.retained_controls.len())
                > MAX_BATCH_ROWS
            || self.retained_controls.len() > 1
            || self
                .source_rows
                .len()
                .saturating_add(self.source_embeddings.len())
                > MAX_BATCH_ROWS
            || (self.batch_ordinal == 0) != self.previous_batch_receipt.is_none()
            || self
                .previous_batch_receipt
                .as_ref()
                .is_some_and(|value| !valid_digest(value))
        {
            return Err(refused("batch_binding"));
        }
        for control in &self.retained_controls {
            control.validate()?;
        }
        let mut seen = BTreeSet::new();
        for row in &self.rows {
            if !seen.insert(&row.id) {
                return Err(refused("duplicate_identity"));
            }
            row.validate(&self.source_space_id)?;
            for original in [&row.before, &row.after].into_iter().flatten() {
                if serde_json::to_vec(original)
                    .map_err(|_| refused("row_serialization"))?
                    .len()
                    > MAX_ROW_BYTES
                {
                    return Err(refused("row_bytes"));
                }
            }
        }
        for row in &self.embeddings {
            if !seen.insert(&row.id) {
                return Err(refused("duplicate_identity"));
            }
            row.validate(&self.source_space_id)?;
        }
        if let Some(lineage) = &self.source_lineage {
            lineage.validate()?;
        }
        Ok(seen)
    }

    // Preserve the original raw/capped serialization and global coverage check order.
    fn bounded_source_declarations(&self) -> StorageResult<Vec<u8>> {
        // Bound both the new lexical input and its serialized declaration before
        // any paired decoding or native-image preparation can multiply memory.
        let mut raw_bytes = 0_usize;
        for raw in self
            .source_rows
            .iter()
            .chain(&self.source_embeddings)
            .flat_map(|row| row.before.iter().chain(&row.after))
        {
            raw_bytes = raw_bytes
                .checked_add(raw.len())
                .ok_or_else(|| refused("source_byte_overflow"))?;
            if raw.len() > MAX_ROW_BYTES || raw_bytes > MAX_BATCH_BYTES {
                return Err(refused("source_batch_bytes"));
            }
        }
        if let Some(control) = &self.source_control {
            for raw in control.before.iter().chain(&control.after) {
                raw_bytes = raw_bytes
                    .checked_add(raw.len())
                    .ok_or_else(|| refused("source_byte_overflow"))?;
                if raw.len() > MAX_ROW_BYTES || raw_bytes > MAX_BATCH_BYTES {
                    return Err(refused("source_batch_bytes"));
                }
            }
        }
        let bytes = bounded_batch_bytes(self)?;
        if let Some(control) = &self.source_control {
            control.validate()?;
            let before = control
                .before
                .as_deref()
                .map(crate::transfer_batch::strict_json)
                .transpose()?;
            let after = control
                .after
                .as_deref()
                .map(crate::transfer_batch::strict_json)
                .transpose()?;
            if before != after {
                let typed = self
                    .retained_controls
                    .first()
                    .ok_or_else(|| refused("source_control_missing"))?;
                if typed.before != before || typed.after != after {
                    return Err(refused("source_control_changed"));
                }
            } else if !self.retained_controls.is_empty() {
                return Err(refused("source_control_unchanged_typed"));
            }
        } else if self.version == 2 && !self.retained_controls.is_empty() {
            return Err(refused("source_control_coverage_incomplete"));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "historical_delta_tests.rs"]
mod tests;

// serde writes directly into a capped buffer; rejection does not first allocate
// an arbitrarily large serialized Vec. The byte sequence is unchanged for V1.
fn bounded_batch_bytes(batch: &HistoricalDeltaBatch) -> StorageResult<Vec<u8>> {
    bounded_batch_bytes_with_limit(batch, MAX_BATCH_BYTES)
}

fn bounded_batch_bytes_with_limit(
    batch: &HistoricalDeltaBatch,
    limit: usize,
) -> StorageResult<Vec<u8>> {
    struct Buffer {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self
                .bytes
                .len()
                .checked_add(bytes.len())
                .is_none_or(|size| size > self.limit)
            {
                return Err(std::io::Error::other("historical batch byte bound"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut bytes = Buffer {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut bytes, batch)
        .map_err(|_| refused("batch_serialization_or_bound"))?;
    Ok(bytes.bytes)
}
