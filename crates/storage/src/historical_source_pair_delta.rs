//! Versioned exact-source delta declarations. The existing ordinary unchanged
//! effect guard stays intact; equal typed views use a distinct source-only proof.

use crate::historical_delta::{runtime_row_fingerprint, HistoricalChangeKind, HistoricalDeltaRow};
use crate::transfer_batch::{PairedTransferRecord, MAX_ROW_BYTES};
use crate::{StorageError, StorageResult};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Stable initial snapshot/plan identity shared by later source transitions.
pub struct SourceLineage {
    /// SHA-256 of the snapshot used by the initial import.
    pub initial_snapshot_sha256: String,
    /// SHA-256 of the plan used by the initial import.
    pub initial_plan_sha256: String,
}

impl SourceLineage {
    pub(crate) fn validate(&self) -> StorageResult<()> {
        for digest in [&self.initial_snapshot_sha256, &self.initial_plan_sha256] {
            if digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Exact original before/after bytes bound to a declared logical transition.
pub struct HistoricalSourceDelta {
    /// Logical source row identity; physical pair identities are derived separately.
    pub id: RecordId,
    /// Declared lifecycle transition, checked against the before/after rows.
    pub kind: HistoricalChangeKind,
    /// Exact prior source bytes, absent only when no prior row exists.
    pub before: Option<String>,
    /// Exact successor source bytes, absent for removal.
    pub after: Option<String>,
    /// Explicit destructive intent required by destructive lifecycle transitions.
    pub destructive_intent: bool,
}

impl std::fmt::Debug for HistoricalSourceDelta {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HistoricalSourceDelta")
            .field("table", &self.id.table().as_str())
            .finish_non_exhaustive()
    }
}

fn invalid() -> StorageError {
    StorageError::DataIntegrityError("historical source delta binding differs".into())
}

#[derive(Debug)]
pub(crate) struct PreparedSourceDelta {
    pub declaration: HistoricalSourceDelta,
    pub before: Option<PairedTransferRecord>,
    pub after: Option<PairedTransferRecord>,
    pub typed: HistoricalDeltaRow,
    pub source_only: bool,
    pub typed_equal: bool,
}

impl HistoricalSourceDelta {
    pub(crate) fn prepare(&self, source_space: &str) -> StorageResult<PreparedSourceDelta> {
        if self.before.is_none() && self.after.is_none() || self.before == self.after {
            return Err(invalid());
        }
        let decode = |raw: &str| -> StorageResult<PairedTransferRecord> {
            if raw.len() > MAX_ROW_BYTES {
                return Err(invalid());
            }
            let record = PairedTransferRecord::from_json(self.id.table().as_str(), raw)?;
            if record.record().id() != &self.id || record.base().space_id != source_space {
                return Err(invalid());
            }
            Ok(record)
        };
        let before = self.before.as_deref().map(decode).transpose()?;
        let after = self.after.as_deref().map(decode).transpose()?;
        let typed_before = before.as_ref().map(|row| row.record().clone());
        let typed_after = after.as_ref().map(|row| row.record().clone());
        let before_fingerprint = typed_before
            .as_ref()
            .map(runtime_row_fingerprint)
            .transpose()?;
        let after_fingerprint = typed_after
            .as_ref()
            .map(runtime_row_fingerprint)
            .transpose()?;
        let typed_equal = before_fingerprint.is_some() && before_fingerprint == after_fingerprint;
        let source_only = typed_equal
            && native_image_key(
                before
                    .as_ref()
                    .map(PairedTransferRecord::native)
                    .transpose()?
                    .as_ref(),
            ) == native_image_key(
                after
                    .as_ref()
                    .map(PairedTransferRecord::native)
                    .transpose()?
                    .as_ref(),
            );
        let kind = match (&typed_before, &typed_after) {
            (None, Some(_)) => HistoricalChangeKind::Create,
            (Some(_), None) => HistoricalChangeKind::Remove,
            (Some(before), Some(after)) => match (
                before.base().deleted_at.is_some(),
                after.base().deleted_at.is_some(),
            ) {
                (false, true) => HistoricalChangeKind::SoftDelete,
                (true, false) => HistoricalChangeKind::Restore,
                _ => HistoricalChangeKind::Update,
            },
            _ => return Err(invalid()),
        };
        if kind != self.kind
            || (matches!(
                kind,
                HistoricalChangeKind::Remove | HistoricalChangeKind::SoftDelete
            ) && !self.destructive_intent)
        {
            return Err(invalid());
        }
        let typed = HistoricalDeltaRow {
            id: self.id.clone(),
            kind,
            before: typed_before,
            after: typed_after,
            before_fingerprint,
            after_fingerprint,
            destructive_intent: self.destructive_intent,
        };
        // The source-only branch is a new declaration contract. It proves exact
        // source change and equal typed identity/view, never parse acceptance alone.
        if !typed_equal {
            typed.validate(source_space)?;
        }
        Ok(PreparedSourceDelta {
            declaration: self.clone(),
            before,
            after,
            typed,
            source_only,
            typed_equal,
        })
    }
}

#[derive(Debug)]
pub(crate) struct SourceNativeImages {
    pub before: Option<surrealdb::sql::Value>,
    pub after: Option<surrealdb::sql::Value>,
}

// Match the exact native binding domain. Value::PartialEq merges signed zero
// and cannot decide whether a physical image changed.
pub(crate) fn native_image_key(value: Option<&surrealdb::sql::Value>) -> Option<String> {
    value.map(ToString::to_string)
}

impl SourceNativeImages {
    pub(crate) fn unchanged(&self) -> bool {
        native_image_key(self.before.as_ref()) == native_image_key(self.after.as_ref())
    }
}

#[derive(Debug, Default)]
pub(crate) struct PreparedSourceEffects {
    pub pairs: Vec<crate::historical_source_pair::PairTransition>,
    pub native: std::collections::BTreeMap<RecordId, SourceNativeImages>,
}

/// Resolve only this bounded batch's exact head/version identities. These
/// observations become full transaction predicates; they confer no write grant.
// Keep one bounded source/native preimage and successor proof in validation order.
#[allow(clippy::too_many_lines)]
pub(crate) async fn prepare_effects(
    client: &crate::StorageClient,
    batch: &crate::historical_delta::PreparedDeltaBatch,
    projected: &[HistoricalDeltaRow],
) -> StorageResult<PreparedSourceEffects> {
    use crate::historical_source_pair::{Lineage, NativeBinding, SourceState, SourceVersion};
    use sha2::{Digest, Sha256};
    let mut effects = PreparedSourceEffects::default();
    if batch.source_rows.is_empty() {
        return Ok(effects);
    }
    if client.embedded_store().is_some() {
        return Err(invalid());
    }
    let initial = batch.input.source_lineage.as_ref().ok_or_else(invalid)?;
    initial.validate()?;
    for source in &batch.source_rows {
        let row = projected
            .iter()
            .find(|row| row.id == source.declaration.id)
            .ok_or_else(invalid)?;
        let lineage = Lineage {
            initial_snapshot_sha256: initial.initial_snapshot_sha256.clone(),
            initial_plan_sha256: initial.initial_plan_sha256.clone(),
            source_space_id: batch.input.source_space_id.clone(),
            target_space_id: batch.input.space_id.clone(),
            logical_id: row.id.clone(),
        };
        let before_version = load_previous(client, &lineage).await?;
        match (&source.before, &before_version) {
            (Some(original), Some(version))
                if version.lexical.as_deref() == Some(original.original()) => {}
            (None, Some(version)) if version.state == SourceState::Removed => (),
            (None, None) => (),
            _ => return Err(invalid()),
        }
        let image =
            |original: &Option<PairedTransferRecord>,
             projected: &Option<crate::transfer_batch::TransferRecord>| {
                match (original, projected) {
                    (Some(original), Some(projected)) => original.native_for(projected).map(Some),
                    (None, None) => Ok(None),
                    _ => Err(invalid()),
                }
            };
        let before = image(&source.before, &row.before)?;
        let after = image(&source.after, &row.after)?;
        if source.source_only
            && native_image_key(before.as_ref()) != native_image_key(after.as_ref())
        {
            return Err(invalid());
        }
        if let (Some(version), Some(native)) = (&before_version, &before) {
            let binding = NativeBinding {
                identity: crate::surreal::thing_from_record_id(&row.id).to_string(),
                fingerprint: crate::historical_source_pair::native_row_fingerprint(native),
            };
            if version.native != vec![binding] {
                return Err(invalid());
            }
        }
        let version = SourceVersion {
            format: 1,
            lineage,
            changed_at_snapshot_sha256: batch.input.after_snapshot_sha256.clone(),
            projection_version: "typed-source-pair/v1".into(),
            state: row.after.as_ref().map_or(SourceState::Removed, |row| {
                if row.base().deleted_at.is_some() {
                    SourceState::SoftDeleted
                } else {
                    SourceState::Present
                }
            }),
            lexical: source.declaration.after.clone(),
            lexical_sha256: source
                .declaration
                .after
                .as_ref()
                .map(|raw| hex::encode(Sha256::digest(raw.as_bytes()))),
            runtime_fingerprint: row
                .after
                .as_ref()
                .map(runtime_row_fingerprint)
                .transpose()?,
            native: after
                .as_ref()
                .map(|native| NativeBinding {
                    identity: crate::surreal::thing_from_record_id(&row.id).to_string(),
                    fingerprint: crate::historical_source_pair::native_row_fingerprint(native),
                })
                .into_iter()
                .collect(),
            predecessor: before_version
                .as_ref()
                .map(SourceVersion::version_key)
                .transpose()?,
        };
        effects
            .pairs
            .push(crate::historical_source_pair::transition(
                before_version.as_ref(),
                &version,
            )?);
        crate::historical_source_pair::validate_transition_budget(&effects.pairs)?;
        if effects
            .native
            .insert(row.id.clone(), SourceNativeImages { before, after })
            .is_some()
        {
            return Err(invalid());
        }
    }
    Ok(effects)
}

/// Preparation reads are never authority; the returned full images become CAS
/// predicates in the one native mutation transaction.
pub(crate) async fn load_previous(
    client: &crate::StorageClient,
    lineage: &crate::historical_source_pair::Lineage,
) -> StorageResult<Option<crate::historical_source_pair::SourceVersion>> {
    use surrealdb::sql::{Id, Thing, Value};
    let head = crate::canonical_extension::load_extension_record(
        client,
        &lineage.target_space_id,
        &lineage.head_id()?,
    )
    .await?;
    let before_version = if let Some(head) = head {
        let Value::Object(fields) = &head else {
            return Err(invalid());
        };
        let Some(Value::Strand(key)) = fields.get("current_version_key") else {
            return Err(invalid());
        };
        let Some(hash) = key.as_str().strip_prefix("v_") else {
            return Err(invalid());
        };
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid());
        }
        let identity = Thing::from((
            crate::historical_source_pair::TABLE,
            Id::String(key.as_str().into()),
        ));
        let native = crate::canonical_extension::load_extension_record(
            client,
            &lineage.target_space_id,
            &identity,
        )
        .await?
        .ok_or_else(invalid)?;
        let version = crate::historical_source_pair::decode_version(&native)?;
        if version.lineage != *lineage
            || version.native_head()? != head
            || version.version_id()? != identity
        {
            return Err(invalid());
        }
        Some(version)
    } else {
        None
    };
    Ok(before_version)
}

/// Reconstruct pair identities from the exact receipt's immutable versions,
/// never from a head that a later batch may already have advanced.
// Keep the complete immutable replay proof and its ordered refusal clauses together.
#[allow(clippy::too_many_lines)]
pub(crate) async fn replay_identities(
    client: &crate::StorageClient,
    batch: &crate::historical_delta::PreparedDeltaBatch,
    ordinary: &[HistoricalDeltaRow],
    embeddings: &[crate::historical_delta::HistoricalEmbeddingDelta],
    declared: &[surrealdb::sql::Thing],
) -> StorageResult<Vec<surrealdb::sql::Thing>> {
    use crate::historical_source_pair::{Lineage, NativeBinding, SourceState};
    use surrealdb::sql::{Id, Thing};
    let count = batch.source_rows.len() + batch.source_embeddings.len();
    if count == 0 {
        return Ok(Vec::new());
    }
    let initial = batch.input.source_lineage.as_ref().ok_or_else(invalid)?;
    let mut remaining: std::collections::BTreeMap<_, _> = batch
        .source_rows
        .iter()
        .map(|source| (source.declaration.id.clone(), &source.declaration))
        .chain(
            batch
                .source_embeddings
                .iter()
                .map(|source| (source.declaration.id.clone(), &source.declaration)),
        )
        .collect();
    if remaining.len() != count {
        return Err(invalid());
    }
    let mut result = Vec::new();
    for id in declared {
        let Id::String(key) = &id.id else {
            continue;
        };
        if id.tb != crate::historical_source_pair::TABLE || !key.starts_with("v_") {
            continue;
        }
        let native =
            crate::canonical_extension::load_extension_record(client, &batch.input.space_id, id)
                .await?
                .ok_or_else(invalid)?;
        let version = crate::historical_source_pair::decode_version(&native)?;
        let original = remaining
            .remove(&version.lineage.logical_id)
            .ok_or_else(invalid)?;
        let lineage = Lineage {
            initial_snapshot_sha256: initial.initial_snapshot_sha256.clone(),
            initial_plan_sha256: initial.initial_plan_sha256.clone(),
            source_space_id: batch.input.source_space_id.clone(),
            target_space_id: batch.input.space_id.clone(),
            logical_id: original.id.clone(),
        };
        if version.lineage != lineage
            || version.version_id()? != *id
            || version.changed_at_snapshot_sha256 != batch.input.after_snapshot_sha256
            || version.lexical != original.after
            || version.projection_version != "typed-source-pair/v1"
        {
            return Err(invalid());
        }
        let prior = if let Some(key) = &version.predecessor {
            let identity = Thing::from((
                crate::historical_source_pair::TABLE,
                Id::String(key.clone()),
            ));
            let native = crate::canonical_extension::load_extension_record(
                client,
                &batch.input.space_id,
                &identity,
            )
            .await?
            .ok_or_else(invalid)?;
            let prior = crate::historical_source_pair::decode_version(&native)?;
            if prior.version_id()? != identity {
                return Err(invalid());
            }
            Some(prior)
        } else {
            None
        };
        if prior.as_ref().and_then(|prior| prior.lexical.as_ref()) != original.before.as_ref()
            || (original.before.is_none()
                && prior
                    .as_ref()
                    .is_some_and(|prior| prior.state != SourceState::Removed))
        {
            return Err(invalid());
        }
        let (runtime, physical) = if let Some(source) = batch
            .source_rows
            .iter()
            .find(|source| source.declaration.id == original.id)
        {
            let row = ordinary
                .iter()
                .find(|row| row.id == original.id)
                .ok_or_else(invalid)?;
            let physical = match (&source.after, &row.after) {
                (Some(source), Some(row)) => Some((
                    crate::surreal::thing_from_record_id(&original.id),
                    source.native_for(row)?,
                )),
                (None, None) => None,
                _ => return Err(invalid()),
            };
            (
                row.after
                    .as_ref()
                    .map(runtime_row_fingerprint)
                    .transpose()?,
                physical,
            )
        } else {
            let source = batch
                .source_embeddings
                .iter()
                .find(|source| source.declaration.id == original.id)
                .ok_or_else(invalid)?;
            let mut row = if source.typed_equal {
                source.typed.clone()
            } else {
                embeddings
                    .iter()
                    .find(|row| row.id == original.id)
                    .ok_or_else(invalid)?
                    .clone()
            };
            if source.typed_equal {
                for image in [&mut row.before, &mut row.after].into_iter().flatten() {
                    image.base.space_id.clone_from(&batch.input.space_id);
                }
            }
            (
                row.after
                    .as_ref()
                    .map(crate::historical_delta::runtime_embedding_fingerprint)
                    .transpose()?,
                row.after
                    .as_ref()
                    .map(crate::historical_delta_vectors::native)
                    .transpose()?
                    .map(|(_, id, value)| (id, value)),
            )
        };
        let expected: Vec<_> = physical
            .into_iter()
            .map(|(id, value)| NativeBinding {
                identity: id.to_string(),
                fingerprint: crate::historical_source_pair::native_row_fingerprint(&value),
            })
            .collect();
        if version.runtime_fingerprint != runtime || version.native != expected {
            return Err(invalid());
        }
        let transition = crate::historical_source_pair::transition(prior.as_ref(), &version)?;
        result.extend(transition.effects.into_iter().map(|effect| effect.id));
    }
    if !remaining.is_empty() {
        return Err(invalid());
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use elephant_types::{
        records::{BaseFields, Source, SourceType},
        TableName,
    };
    use serde_json::json;

    #[test]
    fn typed_equal_historical_vector_change_is_a_native_change() -> StorageResult<()> {
        use elephant_types::records::Entity;
        let id = RecordId::new_v4(TableName::Entity);
        let entity = Entity::new(
            BaseFields::new(id.clone(), "source".into(), "fixture".into()),
            "person".into(),
            "name".into(),
        );
        let mut before = serde_json::to_value(entity).map_err(|_| invalid())?;
        before["name_embedding"] = json!([0.5, -0.25]);
        before["name_embedding_model"] = json!("historical-model");
        before["name_embedding_text_hash"] = json!("historical-hash");
        let mut after = before.clone();
        after["name_embedding"] = json!([0.25, -0.5]);
        let prepared = HistoricalSourceDelta {
            id: id.clone(),
            kind: HistoricalChangeKind::Update,
            before: Some(before.to_string()),
            after: Some(after.to_string()),
            destructive_intent: false,
        }
        .prepare("source")?;
        assert!(prepared.typed_equal);
        assert!(!prepared.source_only);
        assert_eq!(
            prepared.typed.before_fingerprint,
            prepared.typed.after_fingerprint
        );
        assert_ne!(
            prepared
                .before
                .as_ref()
                .map(PairedTransferRecord::native)
                .transpose()?,
            prepared
                .after
                .as_ref()
                .map(PairedTransferRecord::native)
                .transpose()?
        );
        assert!(prepared.typed.validate("source").is_err());
        before["name_embedding"] = json!([-0.0, 0.5]);
        after = before.clone();
        after["name_embedding"] = json!([0.0, 0.5]);
        let signed_zero = HistoricalSourceDelta {
            id,
            kind: HistoricalChangeKind::Update,
            before: Some(before.to_string()),
            after: Some(after.to_string()),
            destructive_intent: false,
        }
        .prepare("source")?;
        assert!(signed_zero.typed_equal);
        assert!(!signed_zero.source_only);
        let images = SourceNativeImages {
            before: signed_zero
                .before
                .as_ref()
                .map(PairedTransferRecord::native)
                .transpose()?,
            after: signed_zero
                .after
                .as_ref()
                .map(PairedTransferRecord::native)
                .transpose()?,
        };
        assert!(!images.unchanged());
        Ok(())
    }

    #[test]
    fn source_only_changes_have_a_distinct_proof_and_do_not_relax_ordinary_unchanged_guard(
    ) -> StorageResult<()> {
        let id = RecordId::new_v4(TableName::Source);
        let source = Source::new(
            BaseFields::new(id.clone(), "source".into(), "fixture".into()),
            SourceType::Web,
            "hash".into(),
        );
        let mut before = serde_json::to_value(source).map_err(|_| invalid())?;
        before["unknown"] = json!({"retained":1});
        let mut after = before.clone();
        after["unknown"] = json!({"retained":2});
        let declaration = HistoricalSourceDelta {
            id,
            kind: HistoricalChangeKind::Update,
            before: Some(before.to_string()),
            after: Some(after.to_string()),
            destructive_intent: false,
        };
        let prepared = declaration.prepare("source")?;
        assert!(prepared.source_only);
        assert_eq!(
            prepared.typed.before_fingerprint,
            prepared.typed.after_fingerprint
        );
        assert!(prepared.typed.validate("source").is_err());
        assert_ne!(
            prepared.before.as_ref().map(PairedTransferRecord::original),
            prepared.after.as_ref().map(PairedTransferRecord::original)
        );
        let mut unchanged = declaration;
        unchanged.after.clone_from(&unchanged.before);
        assert!(unchanged.prepare("source").is_err());
        Ok(())
    }
}
