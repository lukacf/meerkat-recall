//! Chunk originals retain their logical ID while native images use partition/node IDs.
use crate::historical_delta::{
    runtime_embedding_fingerprint, HistoricalChangeKind, HistoricalEmbeddingDelta,
};
use crate::historical_source_pair_delta::{HistoricalSourceDelta, PreparedSourceEffects};
use crate::transfer_batch::PairedEmbedding;
use crate::{StorageError, StorageResult};

fn invalid() -> StorageError {
    StorageError::DataIntegrityError("historical source embedding binding differs".into())
}

#[derive(Debug)]
pub struct PreparedSourceEmbedding {
    pub declaration: HistoricalSourceDelta,
    pub before: Option<PairedEmbedding>,
    pub typed: HistoricalEmbeddingDelta,
    pub typed_equal: bool,
}

pub fn prepare(
    original: &HistoricalSourceDelta,
    source: &str,
) -> StorageResult<PreparedSourceEmbedding> {
    if original.id.table() != elephant_types::TableName::ChunkEmbedding
        || original.before == original.after
    {
        return Err(invalid());
    }
    let decode = |raw: &str| {
        let row = PairedEmbedding::from_json(raw)?;
        if row.record().base.id != original.id || row.record().base.space_id != source {
            return Err(invalid());
        }
        Ok(row)
    };
    let before = original.before.as_deref().map(decode).transpose()?;
    let after = original.after.as_deref().map(decode).transpose()?;
    let typed_before = before.as_ref().map(|row| row.record().clone());
    let typed_after = after.as_ref().map(|row| row.record().clone());
    let before_fingerprint = typed_before
        .as_ref()
        .map(runtime_embedding_fingerprint)
        .transpose()?;
    let after_fingerprint = typed_after
        .as_ref()
        .map(runtime_embedding_fingerprint)
        .transpose()?;
    let typed_equal = before_fingerprint.is_some() && before_fingerprint == after_fingerprint;
    let kind = match (&typed_before, &typed_after) {
        (None, Some(_)) => HistoricalChangeKind::Create,
        (Some(_), None) => HistoricalChangeKind::Remove,
        (Some(before), Some(after)) => match (
            before.base.deleted_at.is_some(),
            after.base.deleted_at.is_some(),
        ) {
            (false, true) => HistoricalChangeKind::SoftDelete,
            (true, false) => HistoricalChangeKind::Restore,
            _ => HistoricalChangeKind::Update,
        },
        _ => return Err(invalid()),
    };
    if original.kind != kind
        || (matches!(
            kind,
            HistoricalChangeKind::Remove | HistoricalChangeKind::SoftDelete
        ) && !original.destructive_intent)
    {
        return Err(invalid());
    }
    let typed = HistoricalEmbeddingDelta {
        id: original.id.clone(),
        kind,
        before: typed_before,
        after: typed_after,
        before_fingerprint,
        after_fingerprint,
        destructive_intent: original.destructive_intent,
    };
    // A raw-only declaration is distinct from the unchanged-vector API, whose
    // existing equality refusal stays intact. Native values must also be equal.
    if typed_equal {
        if typed
            .before
            .as_ref()
            .map(crate::historical_delta_vectors::native)
            .transpose()?
            .map(|(_, id, value)| (id.to_string(), value.to_string()))
            != typed
                .after
                .as_ref()
                .map(crate::historical_delta_vectors::native)
                .transpose()?
                .map(|(_, id, value)| (id.to_string(), value.to_string()))
        {
            return Err(invalid());
        }
    } else {
        typed.validate(source)?;
    }
    Ok(PreparedSourceEmbedding {
        declaration: original.clone(),
        before,
        typed,
        typed_equal,
    })
}

// Keep the bounded partition/native/source proof in the original validation order.
#[allow(clippy::too_many_lines)]
pub async fn prepare_effects(
    client: &crate::StorageClient,
    batch: &crate::historical_delta::PreparedDeltaBatch,
    projected: &[HistoricalEmbeddingDelta],
    effects: &mut PreparedSourceEffects,
) -> StorageResult<()> {
    use crate::historical_source_pair::{Lineage, NativeBinding, SourceState, SourceVersion};
    use sha2::{Digest, Sha256};
    if batch.source_embeddings.is_empty() {
        return Ok(());
    }
    if client.embedded_store().is_some() {
        return Err(invalid());
    }
    let initial = batch.input.source_lineage.as_ref().ok_or_else(invalid)?;
    for source in &batch.source_embeddings {
        let lineage = Lineage {
            initial_snapshot_sha256: initial.initial_snapshot_sha256.clone(),
            initial_plan_sha256: initial.initial_plan_sha256.clone(),
            source_space_id: batch.input.source_space_id.clone(),
            target_space_id: batch.input.space_id.clone(),
            logical_id: source.declaration.id.clone(),
        };
        let prior = crate::historical_source_pair_delta::load_previous(client, &lineage).await?;
        match (&source.before, &prior) {
            (Some(before), Some(prior)) if prior.lexical.as_deref() == Some(before.original()) => {}
            (None, Some(prior)) if prior.state == SourceState::Removed => (),
            (None, None) => (),
            _ => return Err(invalid()),
        }
        let mut row = source.typed.clone();
        for image in [&mut row.before, &mut row.after].into_iter().flatten() {
            image.base.space_id.clone_from(&batch.input.space_id);
        }
        row.before_fingerprint = row
            .before
            .as_ref()
            .map(runtime_embedding_fingerprint)
            .transpose()?;
        row.after_fingerprint = row
            .after
            .as_ref()
            .map(runtime_embedding_fingerprint)
            .transpose()?;
        if !source.typed_equal {
            let actual = projected
                .iter()
                .find(|row| row.id == source.declaration.id)
                .ok_or_else(invalid)?;
            if serde_json::to_vec(actual).map_err(|_| invalid())?
                != serde_json::to_vec(&row).map_err(|_| invalid())?
            {
                return Err(invalid());
            }
        }
        let binding =
            |image: &elephant_types::records::NodeEmbedding| -> StorageResult<NativeBinding> {
                let (_, identity, native) = crate::historical_delta_vectors::native(image)?;
                Ok(NativeBinding {
                    identity: identity.to_string(),
                    fingerprint: hex::encode(Sha256::digest(native.to_string().as_bytes())),
                })
            };
        let before = row.before.as_ref().map(binding).transpose()?;
        let after = row.after.as_ref().map(binding).transpose()?;
        if let (Some(prior), Some(before)) = (&prior, before) {
            if prior.native != vec![before] {
                return Err(invalid());
            }
        }
        let version = SourceVersion {
            format: 1,
            lineage,
            changed_at_snapshot_sha256: batch.input.after_snapshot_sha256.clone(),
            projection_version: "typed-source-pair/v1".into(),
            state: row.after.as_ref().map_or(SourceState::Removed, |row| {
                if row.base.deleted_at.is_some() {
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
                .map(runtime_embedding_fingerprint)
                .transpose()?,
            native: after.into_iter().collect(),
            predecessor: prior.as_ref().map(SourceVersion::version_key).transpose()?,
        };
        effects
            .pairs
            .push(crate::historical_source_pair::transition(
                prior.as_ref(),
                &version,
            )?);
        crate::historical_source_pair::validate_transition_budget(&effects.pairs)?;
    }
    Ok(())
}
