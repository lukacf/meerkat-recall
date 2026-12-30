//! Read a maintenance nomination only while the original inputs are still readable.
use super::{
    build_dossier_for_seal, current_pair, format_dossier_prompt, BaseFields, CandidatePair,
    IdentityCandidate, IdentityCandidateRepository, PipelineError, PlanningTruthMaintenanceStorage,
    RecordId, StorageClient, TableName,
};
use elephant_storage::{
    canonical_commit::{CanonicalRecord, CanonicalRepository},
    read_eligibility::{CurrentRead, ReadAuthorization, ReadEligibility},
    EntityRepository, Repository, StorageError,
};
use elephant_types::records::HasSecurity;
use std::collections::{BTreeMap, BTreeSet};

const CHRONOLOGY_SEAL: &str = "chronology-v1:";

/// Bind the material and identities that reached the prompt.
pub(super) fn dossier_version(
    planning: &PlanningTruthMaintenanceStorage,
    pair: &CandidatePair,
    context: &[BaseFields],
    prompt: &str,
    uses_passage_context: bool,
) -> Result<String, PipelineError> {
    let digest = version(
        &dossier_rows(planning, pair, context)?,
        prompt,
        uses_passage_context,
    )?;
    Ok(if uses_passage_context {
        format!("{CHRONOLOGY_SEAL}{digest}")
    } else {
        digest
    })
}

fn version(
    inputs: &BTreeMap<RecordId, CanonicalRecord>,
    prompt: &str,
    passage_chronology: bool,
) -> Result<String, PipelineError> {
    let versions: BTreeMap<_, _> = inputs
        .iter()
        .map(|(id, row)| {
            // Entity names and summaries are already in the prompt. Embedding and bookkeeping
            // changes do not change what the reviewer saw.
            let digest = match row {
                CanonicalRecord::Entity(r) => crate::maintenance_commit::request_fingerprint(
                    &super::review_contributor(&r.base),
                )?,
                // The exact revision, verified text and typed metadata are bound below.
                // Live staging fields of a source or document can belong to a pending successor.
                CanonicalRecord::Source(_) | CanonicalRecord::Doc(_) if passage_chronology => {
                    crate::maintenance_commit::request_fingerprint(&super::review_contributor(
                        row.base(),
                    ))?
                }
                _ => row.fingerprint()?,
            };
            Ok((id, digest))
        })
        .collect::<Result<_, PipelineError>>()?;
    crate::maintenance_commit::request_fingerprint(&(
        "recall-identity-dossier-v1",
        prompt,
        versions,
    ))
}

fn dossier_rows(
    planning: &PlanningTruthMaintenanceStorage,
    pair: &CandidatePair,
    context: &[BaseFields],
) -> Result<BTreeMap<RecordId, CanonicalRecord>, PipelineError> {
    let ids: BTreeSet<_> = [&pair.entity_a.base, &pair.entity_b.base]
        .into_iter()
        .chain(context)
        .map(|base| &base.id)
        .collect();
    let plan = planning.prepared_plan()?;
    // A row continued from an earlier phase has its staged version in the dossier.
    let rows: BTreeMap<_, _> = plan
        .dependencies
        .into_iter()
        .chain(plan.effects.into_iter().filter_map(|effect| effect.after))
        .filter(|row| ids.contains(&row.base().id))
        .map(|row| (row.base().id.clone(), row))
        .collect();
    if rows.len() != ids.len() {
        return Err(PipelineError::InvalidState(
            "Identity dossier input was not observed".into(),
        ));
    }
    Ok(rows)
}

async fn readable<T: CurrentRead + HasSecurity>(
    reader: &ReadEligibility,
    row: T,
    authorize: &ReadAuthorization<'_>,
) -> Result<bool, PipelineError> {
    let mut envelope = row.read_base().clone();
    envelope.subjects = row.subjects();
    envelope.subjects_state = row.subjects_state();
    let allowed = |base: &BaseFields| {
        if base.id == envelope.id {
            authorize(&envelope)
        } else {
            authorize(base)
        }
    };
    Ok(reader.project_in_batch(row, &allowed).await?.is_some())
}

async fn visible(
    storage: &StorageClient,
    space: &str,
    epoch: Option<&str>,
    row: &IdentityCandidate,
    reader: &ReadEligibility,
    authorize: &ReadAuthorization<'_>,
) -> Result<bool, PipelineError> {
    let entities = EntityRepository::new(storage.clone());
    for id in [row.entity_a.id(), row.entity_b.id()] {
        let Some(entity) = entities.get(space, id).await? else {
            return Ok(false);
        };
        if !readable(reader, entity, authorize).await? {
            return Ok(false);
        }
    }
    let allowed = |base: &BaseFields| {
        if base.id == row.base.id {
            let mut envelope = base.clone();
            envelope.subjects = row.subjects();
            envelope.subjects_state = row.subjects_state();
            authorize(&envelope)
        } else {
            authorize(base)
        }
    };
    if !reader.base_support(&row.base, &allowed).await? {
        return Ok(false);
    }
    if row
        .signals
        .get("method")
        .and_then(serde_json::Value::as_str)
        != Some("maintenance_sweep")
    {
        return Ok(true);
    }
    let Some(expected) = row
        .signals
        .get("dossier_version")
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(row
            .signals
            .get("model_advice")
            .and_then(serde_json::Value::as_str)
            == Some("none"));
    };
    let Some(epoch) = epoch else {
        return Ok(false);
    };
    let planning =
        PlanningTruthMaintenanceStorage::at_epoch(storage.clone(), space, None, epoch.into());
    let Some(pair) = current_pair(&planning, space, row.entity_a.id(), row.entity_b.id()).await?
    else {
        return Ok(false);
    };
    if !super::compatible_readers(&pair.entity_a.base, &pair.entity_b.base) {
        return Ok(false);
    }
    let denied = std::sync::atomic::AtomicBool::new(false);
    let context_reader = |base: &BaseFields| {
        if !super::compatible_readers(&pair.entity_a.base, base) {
            return false;
        }
        let allowed = authorize(base);
        if !allowed {
            denied.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        allowed
    };
    let digest = expected.strip_prefix(CHRONOLOGY_SEAL);
    let legacy = digest.is_none();
    let (dossier, inputs) = Box::pin(build_dossier_for_seal(
        &planning,
        storage,
        space,
        &pair,
        &context_reader,
        legacy,
    ))
    .await?;
    if denied.load(std::sync::atomic::Ordering::Relaxed) || dossier.legacy_source_unproven {
        return Ok(false);
    }
    let rows = dossier_rows(&planning, &pair, &inputs)?;
    if version(&rows, &format_dossier_prompt(&dossier), !legacy)? != digest.unwrap_or(expected) {
        return Ok(false);
    }
    for input in rows.into_values() {
        let allowed = match input {
            CanonicalRecord::Entity(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::Rel(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::Assertion(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::Source(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::Doc(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::DocRevision(r) => readable(reader, *r, authorize).await?,
            CanonicalRecord::DocNode(r) => readable(reader, *r, authorize).await?,
            _ => false,
        };
        if !allowed {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Page candidates after checking the reader against every current input.
///
/// # Errors
/// Returns an error on storage failure or if the canonical state changes during the read.
pub async fn visible_candidates(
    storage: &StorageClient,
    space: &str,
    after: Option<&RecordId>,
    limit: usize,
    matches: impl Fn(&IdentityCandidate) -> bool + Send + Sync,
    authorize: &(dyn Fn(&BaseFields, &str) -> bool + Send + Sync),
) -> Result<Vec<IdentityCandidate>, PipelineError> {
    let canonical = CanonicalRepository::new(storage.clone());
    let epoch = canonical.observe_epoch(space).await?;
    let repository = IdentityCandidateRepository::new(storage.clone());
    let reader = ReadEligibility::new(storage.clone());
    let allowed = |base: &BaseFields| {
        let scope = match base.id.table() {
            TableName::Entity | TableName::IdentityCandidate => "read:entity",
            TableName::Rel => "read:relationship",
            TableName::Assertion => "read:assertion",
            TableName::Source => "read:source",
            TableName::Doc | TableName::DocRevision | TableName::DocNode => "read:doc:raw",
            _ => return false,
        };
        authorize(base, scope)
    };
    let mut cursor = after.cloned();
    let mut output = Vec::new();
    while output.len() < limit {
        let count = (limit - output.len()).min(32);
        let page = repository
            .list_matching(space, cursor.as_ref(), count, &matches)
            .await?;
        let done = page.len() < count;
        for mut row in page {
            cursor = Some(row.base.id.clone());
            if Box::pin(visible(
                storage,
                space,
                epoch.as_deref(),
                &row,
                &reader,
                &allowed,
            ))
            .await?
            {
                if let Some(signals) = row.signals.as_object_mut() {
                    signals.remove("dossier_version");
                }
                output.push(row);
            }
        }
        if done {
            break;
        }
    }
    reader.verify_current().await?;
    if canonical.observe_epoch(space).await? != epoch {
        return Err(
            StorageError::Conflict("Identity inputs changed during the read".into()).into(),
        );
    }
    Ok(output)
}
