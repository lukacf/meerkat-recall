//! Pure inspection of the exact importer preparation, never destination admission.

use super::source_pair::{prepare_paired_embeddings, prepare_paired_records};
use super::{PairedEmbedding, PairedTransferRecord};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
/// One row's applicability/preparation result, independent of typed equivalence.
pub enum PreparationDisposition {
    /// Full single-row native/source-version/head/size preparation succeeded.
    Prepared,
    /// An applicable row refused a shared preparation stage.
    Refused,
    /// Global receipts have a separate fixed importer route.
    NotApplicableGlobal,
    /// Space configuration has a separate importer route.
    NotApplicableSpace,
    /// No supported paired row route exists.
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
/// A sequential preparation stage; earlier refusal leaves later stages unattempted.
pub enum PreparationStageState {
    /// Prerequisites for this stage have not succeeded.
    NotAttempted,
    /// The actual shared stage returned success.
    Passed,
    /// The actual shared stage refused; its raw error remains unreported.
    Refused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
/// Actual entity-tuple evaluation, not a count inferred from omitted properties.
pub enum EntityVectorState {
    /// This is not an entity row.
    NotApplicable,
    /// Earlier JSON/projection/input failure prevented tuple evaluation.
    NotReached,
    /// A complete exact tuple was validated; later preparation may still refuse.
    ValidPresent,
    /// The historical tuple is absent from root and metadata.
    Absent,
    /// Explicit native null options with no metadata tuple represent no vector.
    Null,
    /// The historical tuple evaluator refused.
    Refused,
}

/// Already bound snapshot/plan and the importer's original relocation mapping.
pub struct PairedPreparationContext<'a> {
    /// Exact initial snapshot digest.
    pub snapshot_sha256: &'a str,
    /// Exact initial plan digest.
    pub plan_sha256: &'a str,
    /// The source space selected for relocation.
    pub source_space: &'a str,
    /// Target space for that source; other source tenants remain unchanged.
    pub target_space: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
/// Fixed, value-free result. Contains no identifiers, original bytes or native hashes.
pub struct PairedPreparationInspection {
    /// Exclusive row disposition.
    pub disposition: PreparationDisposition,
    /// Actual paired constructor, including exact-original and vector checks.
    pub paired_decode: PreparationStageState,
    /// Actual importer space relocation.
    pub relocation: PreparationStageState,
    /// Shared full native/source-version/head/size preparation for one row.
    pub native_source_pair_and_size: PreparationStageState,
    /// Entity tuple state independent of later source/native preparation success.
    pub entity_vector: EntityVectorState,
}

impl PairedPreparationInspection {
    fn new(table: &str) -> Self {
        Self {
            disposition: PreparationDisposition::Refused,
            paired_decode: PreparationStageState::NotAttempted,
            relocation: PreparationStageState::NotAttempted,
            native_source_pair_and_size: PreparationStageState::NotAttempted,
            entity_vector: if table == "entity" {
                EntityVectorState::NotReached
            } else {
                EntityVectorState::NotApplicable
            },
        }
    }
}

/// Evaluate the real bounded single-row preparation without a client or database.
///
/// Input lexical/index/hash custody must be established by the caller first.
/// Batch/global collisions, writes, current readback and runtime semantics remain
/// outside this result. Failures never expose storage error messages.
#[must_use]
pub fn inspect_paired_preparation(
    table: &str,
    raw: &str,
    context: &PairedPreparationContext<'_>,
) -> PairedPreparationInspection {
    tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
        inspect(table, raw, context)
    })
}

fn inspect(
    table: &str,
    raw: &str,
    context: &PairedPreparationContext<'_>,
) -> PairedPreparationInspection {
    let mut result = PairedPreparationInspection::new(table);
    result.disposition = match table {
        "migration_history" => PreparationDisposition::NotApplicableGlobal,
        "space_config" => PreparationDisposition::NotApplicableSpace,
        "chunk_embedding" => return inspect_embedding(raw, context, result),
        table if super::diagnostics::ordinary_table(table) => {
            return inspect_ordinary(table, raw, context, result);
        }
        _ => PreparationDisposition::Unsupported,
    };
    result
}

fn inspect_ordinary(
    table: &str,
    raw: &str,
    context: &PairedPreparationContext<'_>,
    mut result: PairedPreparationInspection,
) -> PairedPreparationInspection {
    result.paired_decode = PreparationStageState::Refused;
    let Ok(mut row) =
        PairedTransferRecord::from_json_with_vector_state(table, raw, &mut result.entity_vector)
    else {
        return result;
    };
    result.paired_decode = PreparationStageState::Passed;
    result.relocation = PreparationStageState::Refused;
    if row
        .relocate_space(context.source_space, context.target_space)
        .is_err()
    {
        return result;
    }
    result.relocation = PreparationStageState::Passed;
    result.native_source_pair_and_size = PreparationStageState::Refused;
    if prepare_paired_records(context.snapshot_sha256, context.plan_sha256, &[row]).is_ok() {
        result.native_source_pair_and_size = PreparationStageState::Passed;
        result.disposition = PreparationDisposition::Prepared;
    }
    result
}

fn inspect_embedding(
    raw: &str,
    context: &PairedPreparationContext<'_>,
    mut result: PairedPreparationInspection,
) -> PairedPreparationInspection {
    result.paired_decode = PreparationStageState::Refused;
    let Ok(mut row) = PairedEmbedding::from_json(raw) else {
        return result;
    };
    result.paired_decode = PreparationStageState::Passed;
    result.relocation = PreparationStageState::Refused;
    if row
        .relocate_space(context.source_space, context.target_space)
        .is_err()
    {
        return result;
    }
    result.relocation = PreparationStageState::Passed;
    result.native_source_pair_and_size = PreparationStageState::Refused;
    if prepare_paired_embeddings(context.snapshot_sha256, context.plan_sha256, &[row]).is_ok() {
        result.native_source_pair_and_size = PreparationStageState::Passed;
        result.disposition = PreparationDisposition::Prepared;
    }
    result
}

#[cfg(test)]
#[path = "transfer_batch_preparation_tests.rs"]
mod tests;
