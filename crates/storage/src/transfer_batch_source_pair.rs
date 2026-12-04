//! Paired compatibility view. Original bytes cannot be recovered from the typed
//! row and therefore travel with it into the guarded initial/delta transaction.

use super::{
    decode_transfer_rows, historical_record_projection, import_embedding_batch_with_pairs, invalid,
    normalized_original_representation, prepare_embedding_row, prepare_embedding_rows,
    prepare_transfer_rows, representation_equal, strict_json, transfer_statement, BaseFields,
    NodeEmbedding, PartitionIndex, StorageClient, StorageResult, TransferRecord, Value,
    WriteCensus, MAX_BATCH_BYTES, MAX_BATCH_ROWS, MAX_ROW_BYTES,
};
use crate::historical_entity_vector::HistoricalEntityVector;
use crate::historical_source_pair::{Lineage, NativeBinding, SourceState, SourceVersion};

#[derive(Clone)]
/// Supported typed/native view paired with the exact original source bytes.
pub struct PairedTransferRecord {
    record: TransferRecord,
    original: String,
    original_space: String,
    vector: Option<HistoricalEntityVector>,
}

impl std::fmt::Debug for PairedTransferRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PairedTransferRecord")
            .field("table", &self.record.table())
            .finish_non_exhaustive()
    }
}

impl PairedTransferRecord {
    /// Decode the supported view, retaining every original property and lexical
    /// byte. Omitted properties are history, not declared new native semantics.
    /// Changed scalar values/types or array shape still fail compatibility.
    pub fn from_json(table: &str, raw: &str) -> StorageResult<Self> {
        let mut vector_state = super::preparation::EntityVectorState::NotReached;
        Self::from_json_with_vector_state(table, raw, &mut vector_state)
    }

    pub(super) fn from_json_with_vector_state(
        table: &str,
        raw: &str,
        vector_state: &mut super::preparation::EntityVectorState,
    ) -> StorageResult<Self> {
        if raw.len() > MAX_ROW_BYTES {
            return Err(invalid("source pair row exceeds byte bound"));
        }
        let original = strict_json(raw)?;
        let projected = historical_record_projection(table, &original)?;
        let (projected, vector) = if table == "entity" {
            let result = crate::historical_entity_vector::project(&projected);
            *vector_state = match &result {
                Ok((_, Some(_))) => super::preparation::EntityVectorState::ValidPresent,
                Ok((_, None))
                    if [
                        "name_embedding",
                        "name_embedding_model",
                        "name_embedding_text_hash",
                        "name_embedding_dims",
                    ]
                    .iter()
                    .any(|field| projected.get(*field).is_some()) =>
                {
                    super::preparation::EntityVectorState::Null
                }
                Ok((_, None)) => super::preparation::EntityVectorState::Absent,
                Err(_) => super::preparation::EntityVectorState::Refused,
            };
            result?
        } else {
            (projected, None)
        };
        let record = TransferRecord::decode_projected(table, &projected)?;
        if record.id().table().as_str() != table || record.base().space_id.is_empty() {
            return Err(invalid("source pair typed identity differs"));
        }
        let normalized = normalized_paired_representation(table, &projected);
        if !supported_projection(&normalized, &record.json()?) {
            return Err(invalid("source pair supported projection changes values"));
        }
        let result = Self {
            original: raw.into(),
            original_space: record.base().space_id.clone(),
            record,
            vector,
        };
        result.native()?;
        Ok(result)
    }

    /// Borrow the supported typed row.
    #[must_use]
    pub const fn record(&self) -> &TransferRecord {
        &self.record
    }

    /// Borrow the exact original source bytes.
    #[must_use]
    pub fn original(&self) -> &str {
        &self.original
    }

    /// Borrow the current typed base fields.
    #[must_use]
    pub const fn base(&self) -> &BaseFields {
        self.record.base()
    }

    /// Serialize the supported typed view; exact originals remain separate.
    pub fn json(&self) -> StorageResult<serde_json::Value> {
        self.record.json()
    }

    /// Relocate the typed projection while retaining original source bytes.
    pub fn relocate_space(&mut self, source: &str, destination: &str) -> StorageResult<()> {
        self.record.relocate_space(source, destination)
    }

    /// Whether the pair carries a validated historical entity vector.
    #[must_use]
    pub const fn has_entity_vector(&self) -> bool {
        self.vector.is_some()
    }

    pub(crate) fn native(&self) -> StorageResult<Value> {
        self.native_for(&self.record)
    }

    pub(crate) fn native_for(&self, projected: &TransferRecord) -> StorageResult<Value> {
        if projected.id() != self.record.id() {
            return Err(invalid("source pair projected identity differs"));
        }
        let mut native = projected.native()?;
        if let Some(vector) = &self.vector {
            vector.attach(&mut native)?;
        }
        Ok(crate::surreal::stored_native_value(native))
    }

    pub(crate) fn initial_version(
        &self,
        source_sha256: &str,
        initial_plan_sha256: &str,
    ) -> StorageResult<SourceVersion> {
        let native = self.native()?;
        let version = SourceVersion {
            format: 1,
            lineage: Lineage {
                initial_snapshot_sha256: source_sha256.into(),
                initial_plan_sha256: initial_plan_sha256.into(),
                source_space_id: self.original_space.clone(),
                target_space_id: self.record.base().space_id.clone(),
                logical_id: self.record.id().clone(),
            },
            changed_at_snapshot_sha256: source_sha256.into(),
            projection_version: "typed-source-pair/v1".into(),
            state: if self.record.base().deleted_at.is_some() {
                SourceState::SoftDeleted
            } else {
                SourceState::Present
            },
            lexical: Some(self.original.clone()),
            lexical_sha256: Some(crate::digest::sha256_hex(&self.original)),
            runtime_fingerprint: Some(crate::historical_delta::runtime_row_fingerprint(
                &self.record,
            )?),
            native: vec![NativeBinding {
                identity: crate::surreal::thing_from_record_id(self.record.id()).to_string(),
                // Checked against the actual native hash INSIDE the transaction.
                fingerprint: crate::historical_source_pair::native_row_fingerprint(&native),
            }],
            predecessor: None,
        };
        version.validate()?;
        Ok(version)
    }
}

// Only explicitly declared current-schema defaults may explain a missing
// source member. These defaults describe the supported view; the original
// lexical row is never changed. Present values (including null) are untouched.
// Keep this allowance in the paired path: the strict unpaired importer retains
// its existing exact-field contract, and unknown nested payloads are not filled.
fn normalized_paired_representation(
    table: &str,
    original: &serde_json::Value,
) -> serde_json::Value {
    use serde_json::json;
    let mut normalized = normalized_original_representation(table, original);
    match table {
        "entity" => super::representation_defaults(
            &mut normalized,
            &[
                ("aliases", json!([])),
                ("handles", json!([])),
                ("identity_keys", json!([])),
                ("known_safe", json!(false)),
                ("first_seen", serde_json::Value::Null),
                ("last_seen", serde_json::Value::Null),
                (
                    "status",
                    json!(elephant_types::records::entity::EntityStatus::default()),
                ),
                ("metadata", json!({})),
            ],
        ),
        "source" => super::representation_defaults(
            &mut normalized,
            &[
                (
                    "lifecycle_status",
                    json!(elephant_types::records::source::SourceLifecycleStatus::default()),
                ),
                ("metadata", json!({})),
            ],
        ),
        _ => {}
    }
    normalized
}

fn supported_projection(original: &serde_json::Value, typed: &serde_json::Value) -> bool {
    match (original, typed) {
        (serde_json::Value::Object(original), serde_json::Value::Object(typed)) => {
            typed.iter().all(|(key, value)| {
                original
                    .get(key)
                    .is_some_and(|original| supported_projection(original, value))
            })
        }
        (serde_json::Value::Array(original), serde_json::Value::Array(typed)) => {
            original.len() == typed.len()
                && original
                    .iter()
                    .zip(typed)
                    .all(|(original, typed)| supported_projection(original, typed))
        }
        _ => representation_equal(original, typed),
    }
}

/// Original chunk identity and bytes remain separate from the partition's node
/// identity. The vector itself must survive the exact existing f32 conversion.
#[derive(Clone)]
pub struct PairedEmbedding {
    record: NodeEmbedding,
    original: String,
    original_space: String,
}

impl std::fmt::Debug for PairedEmbedding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PairedEmbedding")
            .finish_non_exhaustive()
    }
}

impl PairedEmbedding {
    /// Decode a chunk embedding while retaining its exact original bytes.
    pub fn from_json(raw: &str) -> StorageResult<Self> {
        if raw.len() > MAX_ROW_BYTES {
            return Err(invalid("source embedding byte bound"));
        }
        let original = strict_json(raw)?;
        let vector = crate::historical_entity_vector::exact_f32_vector(&original["vector"])?;
        let record: NodeEmbedding = serde_json::from_value(original.clone())
            .map_err(|_| invalid("source embedding typed decoding failed"))?;
        if record.base.id.table() != elephant_types::TableName::ChunkEmbedding
            || record.base.space_id.is_empty()
            || record.vector.len() != vector.len()
            || !record
                .vector
                .iter()
                .zip(&vector)
                .all(|(a, b)| a.to_bits() == b.to_bits())
        {
            return Err(invalid("source embedding identity or exact vector differs"));
        }
        let typed = serde_json::to_value(&record)
            .map_err(|_| invalid("source embedding serialization failed"))?;
        if !supported_projection(
            &normalized_original_representation("chunk_embedding", &original),
            &typed,
        ) {
            return Err(invalid("source embedding supported projection differs"));
        }
        prepare_embedding_row(&record)?;
        Ok(Self {
            original: raw.into(),
            original_space: record.base.space_id.clone(),
            record,
        })
    }

    /// Borrow the supported chunk-embedding row.
    #[must_use]
    pub const fn record(&self) -> &NodeEmbedding {
        &self.record
    }
    /// Borrow the exact original chunk-embedding bytes.
    #[must_use]
    pub fn original(&self) -> &str {
        &self.original
    }

    /// Relocate the typed embedding while retaining original source bytes.
    pub fn relocate_space(&mut self, source: &str, destination: &str) -> StorageResult<()> {
        if source.is_empty() || destination.is_empty() {
            return Err(invalid("source embedding space is empty"));
        }
        if self.record.base.space_id == source {
            self.record.base.space_id = destination.into();
        }
        Ok(())
    }

    /// The unvalidated initial version from this row's already prepared native
    /// image. Callers pass it to `transition`, which validates it.
    fn initial_version_of(
        &self,
        source: &str,
        plan: &str,
        identity: &surrealdb::sql::Thing,
        native: Value,
    ) -> StorageResult<SourceVersion> {
        let version = SourceVersion {
            format: 1,
            lineage: Lineage {
                initial_snapshot_sha256: source.into(),
                initial_plan_sha256: plan.into(),
                source_space_id: self.original_space.clone(),
                target_space_id: self.record.base.space_id.clone(),
                logical_id: self.record.base.id.clone(),
            },
            changed_at_snapshot_sha256: source.into(),
            projection_version: "typed-source-pair/v1".into(),
            state: if self.record.base.deleted_at.is_some() {
                SourceState::SoftDeleted
            } else {
                SourceState::Present
            },
            lexical: Some(self.original.clone()),
            lexical_sha256: Some(crate::digest::sha256_hex(&self.original)),
            runtime_fingerprint: Some(crate::historical_delta::runtime_embedding_fingerprint(
                &self.record,
            )?),
            native: vec![NativeBinding {
                identity: identity.to_string(),
                fingerprint: crate::digest::sha256_hex(
                    crate::surreal::stored_native_value(native).to_string(),
                ),
            }],
            predecessor: None,
        };
        Ok(version)
    }
}

/// Atomically import bounded native embeddings and their exact source pairs.
pub async fn import_paired_embedding_batch(
    client: &StorageClient,
    source: &str,
    plan: &str,
    manager: &elephant_embeddings::PartitionManager,
    rows: &[PairedEmbedding],
) -> StorageResult<Vec<String>> {
    import_paired_embedding_batch_counted(
        client,
        source,
        plan,
        manager,
        rows,
        PartitionIndex::Build,
    )
    .await
    .map(|(partitions, _)| partitions)
}

/// [`import_paired_embedding_batch`] with an explicit partition index mode,
/// also returning the census of native rows the transaction created.
pub async fn import_paired_embedding_batch_counted(
    client: &StorageClient,
    source: &str,
    plan: &str,
    manager: &elephant_embeddings::PartitionManager,
    rows: &[PairedEmbedding],
    index: PartitionIndex,
) -> StorageResult<(Vec<String>, WriteCensus)> {
    let (typed, prepared, pairs) = prepare_paired_embedding_rows(source, plan, rows)?;
    import_embedding_batch_with_pairs(
        client,
        source,
        manager,
        &typed,
        Some(prepared),
        &pairs,
        index,
    )
    .await
}

pub(super) fn prepare_paired_embeddings(
    source: &str,
    plan: &str,
    rows: &[PairedEmbedding],
) -> StorageResult<(
    Vec<NodeEmbedding>,
    Vec<crate::historical_source_pair::PairTransition>,
)> {
    prepare_paired_embedding_rows(source, plan, rows).map(|(typed, _, pairs)| (typed, pairs))
}

type PreparedPairedEmbeddingRows = (
    Vec<NodeEmbedding>,
    (Vec<super::PreparedEmbeddingRow>, usize),
    Vec<crate::historical_source_pair::PairTransition>,
);

/// [`prepare_paired_embeddings`], also returning the prepared native rows and
/// their byte count so the import does not prepare them again.
pub(super) fn prepare_paired_embedding_rows(
    source: &str,
    plan: &str,
    rows: &[PairedEmbedding],
) -> StorageResult<PreparedPairedEmbeddingRows> {
    if rows.is_empty() || rows.len() > MAX_BATCH_ROWS {
        return Err(invalid("source embedding batch bound"));
    }
    let typed: Vec<_> = rows.iter().map(|row| row.record.clone()).collect();
    let (prepared, native_bytes) = prepare_embedding_rows(&typed)?;
    let mut bytes = native_bytes;
    let mut pairs = Vec::with_capacity(rows.len());
    for (row, (_, identity, native)) in rows.iter().zip(&prepared) {
        let version = row.initial_version_of(source, plan, identity, native.clone())?;
        let pair = crate::historical_source_pair::transition(None, &version)?;
        for effect in &pair.effects {
            let size = effect
                .after
                .as_ref()
                .ok_or_else(|| invalid("source embedding pair image absent"))?
                .to_string()
                .len();
            bytes = bytes
                .checked_add(
                    size.checked_mul(3)
                        .ok_or_else(|| invalid("source embedding byte overflow"))?,
                )
                .ok_or_else(|| invalid("source embedding byte overflow"))?;
        }
        if bytes > MAX_BATCH_BYTES {
            return Err(invalid("source embedding batch exceeds byte bound"));
        }
        pairs.push(pair);
    }
    Ok((typed, (prepared, native_bytes), pairs))
}

/// Paired import is the only native writer for this view. The original strict
/// import API continues to reject unknown source properties.
pub async fn import_paired_batch(
    client: &StorageClient,
    source_sha256: &str,
    initial_plan_sha256: &str,
    rows: &[PairedTransferRecord],
) -> StorageResult<()> {
    import_paired_batch_counted(client, source_sha256, initial_plan_sha256, rows)
        .await
        .map(|_| ())
}

/// [`import_paired_batch`], also returning the census of created native rows.
pub async fn import_paired_batch_counted(
    client: &StorageClient,
    source_sha256: &str,
    initial_plan_sha256: &str,
    rows: &[PairedTransferRecord],
) -> StorageResult<WriteCensus> {
    client.require_transfer_custody()?;
    let marker = client
        .erasure_journal()?
        .transfer_marker()?
        .ok_or_else(|| invalid("missing transfer marker"))?;
    if marker.source_sha256 != source_sha256
        || rows.is_empty()
        || rows.len() > MAX_BATCH_ROWS
        || client.embedded_store().is_some()
    {
        return Err(invalid("source pair transfer custody or batch differs"));
    }
    let (typed, native, pairs) = prepare_paired_records(source_sha256, initial_plan_sha256, rows)?;
    let (sql, bindings) = transfer_statement(&typed, native, &pairs)?;
    let mut response = client.query_bind_checked(&sql, bindings).await?;
    decode_transfer_rows(&typed, &mut response)?;
    let mut census = WriteCensus::default();
    for row in &typed {
        census.create(row.table(), &row.base().space_id);
    }
    if let Some(row) = typed.first() {
        census.pairs(&row.base().space_id, &pairs);
    }
    Ok(census)
}

type PreparedPairs = (
    Vec<TransferRecord>,
    Vec<Value>,
    Vec<crate::historical_source_pair::PairTransition>,
);

pub(super) fn prepare_paired_records(
    source_sha256: &str,
    initial_plan_sha256: &str,
    rows: &[PairedTransferRecord],
) -> StorageResult<PreparedPairs> {
    if rows.is_empty() || rows.len() > MAX_BATCH_ROWS {
        return Err(invalid("source pair batch differs"));
    }
    let typed: Vec<_> = rows.iter().map(|row| row.record.clone()).collect();
    let (_, mut bytes) = prepare_transfer_rows(&typed)?;
    let mut native = Vec::with_capacity(rows.len());
    let mut pairs = Vec::with_capacity(rows.len());
    for row in rows {
        let version = row.initial_version(source_sha256, initial_plan_sha256)?;
        let pair = crate::historical_source_pair::transition(None, &version)?;
        // Include source bytes and both head/version native images, including
        // duplicated check bindings. This bound deliberately overcounts reuse.
        let pair_bytes = pair
            .effects
            .iter()
            .try_fold(row.original.len(), |bytes, effect| {
                bytes
                    .checked_add(
                        effect
                            .after
                            .as_ref()
                            .map_or(0, |value| value.to_string().len()),
                    )
                    .ok_or_else(|| invalid("source pair byte accounting overflow"))
            })?;
        bytes = checked_pair_bytes(bytes, pair_bytes)?;
        native.push(row.native()?);
        pairs.push(pair);
    }
    Ok((typed, native, pairs))
}

pub(super) fn checked_pair_bytes(bytes: usize, pair_bytes: usize) -> StorageResult<usize> {
    let total = bytes
        .checked_add(
            pair_bytes
                .checked_mul(3)
                .ok_or_else(|| invalid("source pair byte bound"))?,
        )
        .ok_or_else(|| invalid("source pair byte bound"))?;
    if total > MAX_BATCH_BYTES {
        return Err(invalid("source pair transaction exceeds byte bound"));
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use elephant_types::{
        records::{Source, SourceType},
        RecordId, TableName,
    };
    use serde_json::json;

    #[test]
    fn unknown_properties_require_pair_and_never_authorize_changed_typed_values(
    ) -> StorageResult<()> {
        let source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "source".into(),
                "fixture".into(),
            ),
            SourceType::Web,
            "hash".into(),
        );
        let mut original = serde_json::to_value(source).map_err(|_| invalid("fixture"))?;
        original["unclassified"] = json!({"nested":[null, -0.0, 9_007_199_254_740_993_u64]});
        let raw = serde_json::to_string_pretty(&original).map_err(|_| invalid("fixture"))?;
        assert!(TransferRecord::from_json("source", &raw).is_err());
        let paired = PairedTransferRecord::from_json("source", &raw)?;
        assert_eq!(paired.original(), raw);
        assert!(paired.record().json()?.get("unclassified").is_none());
        let native_pair = paired
            .initial_version(&"a".repeat(64), &"b".repeat(64))?
            .native_version()?;
        assert_eq!(
            crate::historical_source_pair::decode_version(&native_pair)?
                .lexical
                .as_deref(),
            Some(raw.as_str())
        );
        assert!(!supported_projection(
            &json!({"confidence":0.1}),
            &json!({"confidence":f64::from(0.1_f32)})
        ));
        assert!(!supported_projection(
            &json!({"metadata":{"array":[1,2]}}),
            &json!({"metadata":{"array":[1]}})
        ));
        assert!(!supported_projection(
            &json!({"value":-0.0}),
            &json!({"value":0.0})
        ));
        Ok(())
    }
}

#[cfg(test)]
#[path = "transfer_batch_paired_defaults_tests.rs"]
mod paired_defaults_tests;
