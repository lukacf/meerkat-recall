//! Separate aggregate evidence for pure paired preparation; v1 remains unchanged.

use super::{digest, Serialize};
use anyhow::{ensure, Context};
use elephant_storage::transfer_batch::{
    inspect_paired_preparation, EntityVectorState, PairedPreparationContext,
    PairedPreparationInspection, PreparationDisposition, PreparationStageState,
};
use std::collections::BTreeMap;

pub(super) struct BoundContext {
    snapshot: String,
    plan: String,
    source_space: String,
    target_space: String,
}

impl BoundContext {
    pub(super) fn from_plan(
        plan: &serde_json::Value,
        snapshot_sha256: &str,
        plan_sha256: &str,
    ) -> anyhow::Result<Self> {
        let source = plan["space_id"]
            .as_str()
            .context("plan source space missing")?;
        ensure!(!source.trim().is_empty(), "empty source space");
        let target =
            if plan.get("source_space_id").is_some() || plan.get("target_space_id").is_some() {
                ensure!(
                    plan["source_space_id"].as_str() == Some(source),
                    "plan scope differs"
                );
                plan["target_space_id"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .context("target space missing")?
            } else {
                source
            };
        Ok(Self {
            snapshot: digest(snapshot_sha256)?.into(),
            plan: digest(plan_sha256)?.into(),
            source_space: source.into(),
            target_space: target.into(),
        })
    }

    fn borrowed(&self) -> PairedPreparationContext<'_> {
        PairedPreparationContext {
            snapshot_sha256: &self.snapshot,
            plan_sha256: &self.plan,
            source_space: &self.source_space,
            target_space: &self.target_space,
        }
    }
}

#[derive(Default, Serialize)]
pub(super) struct StageCounts {
    not_attempted: u64,
    passed: u64,
    refused: u64,
}

impl StageCounts {
    const fn add(&mut self, state: PreparationStageState) {
        match state {
            PreparationStageState::NotAttempted => self.not_attempted += 1,
            PreparationStageState::Passed => self.passed += 1,
            PreparationStageState::Refused => self.refused += 1,
        }
    }
    const fn total(&self) -> u64 {
        self.not_attempted + self.passed + self.refused
    }
}

#[derive(Default, Serialize)]
pub(super) struct VectorCounts {
    not_applicable: u64,
    not_reached: u64,
    valid_present: u64,
    absent: u64,
    null: u64,
    refused: u64,
}

impl VectorCounts {
    const fn add(&mut self, state: EntityVectorState) {
        match state {
            EntityVectorState::NotApplicable => self.not_applicable += 1,
            EntityVectorState::NotReached => self.not_reached += 1,
            EntityVectorState::ValidPresent => self.valid_present += 1,
            EntityVectorState::Absent => self.absent += 1,
            EntityVectorState::Null => self.null += 1,
            EntityVectorState::Refused => self.refused += 1,
        }
    }
    const fn total(&self) -> u64 {
        self.not_applicable
            + self.not_reached
            + self.valid_present
            + self.absent
            + self.null
            + self.refused
    }
}

#[derive(Default, Serialize)]
pub(super) struct Counts {
    scanned: u64,
    input_invalid: u64,
    prepared: u64,
    refused: u64,
    not_applicable_global: u64,
    not_applicable_space: u64,
    unsupported: u64,
    paired_decode: StageCounts,
    relocation: StageCounts,
    native_source_pair_and_size: StageCounts,
    entity_vector: VectorCounts,
}

impl Counts {
    const fn invalid(&mut self, entity: bool) {
        self.scanned += 1;
        self.input_invalid += 1;
        self.paired_decode.add(PreparationStageState::NotAttempted);
        self.relocation.add(PreparationStageState::NotAttempted);
        self.native_source_pair_and_size
            .add(PreparationStageState::NotAttempted);
        self.entity_vector.add(if entity {
            EntityVectorState::NotReached
        } else {
            EntityVectorState::NotApplicable
        });
    }

    const fn observe(&mut self, value: &PairedPreparationInspection) {
        self.scanned += 1;
        match value.disposition {
            PreparationDisposition::Prepared => self.prepared += 1,
            PreparationDisposition::Refused => self.refused += 1,
            PreparationDisposition::NotApplicableGlobal => self.not_applicable_global += 1,
            PreparationDisposition::NotApplicableSpace => self.not_applicable_space += 1,
            PreparationDisposition::Unsupported => self.unsupported += 1,
        }
        self.paired_decode.add(value.paired_decode);
        self.relocation.add(value.relocation);
        self.native_source_pair_and_size
            .add(value.native_source_pair_and_size);
        self.entity_vector.add(value.entity_vector);
    }

    const fn valid(&self) -> bool {
        self.scanned
            == self.input_invalid
                + self.prepared
                + self.refused
                + self.not_applicable_global
                + self.not_applicable_space
                + self.unsupported
            && self.paired_decode.total() == self.scanned
            && self.relocation.total() == self.scanned
            && self.native_source_pair_and_size.total() == self.scanned
            && self.entity_vector.total() == self.scanned
            && self.native_source_pair_and_size.passed == self.prepared
    }

    const fn has_refusals(&self) -> bool {
        self.input_invalid != 0 || self.refused != 0 || self.unsupported != 0
    }
}

#[derive(Serialize)]
pub(super) struct Coverage {
    format: &'static str,
    #[serde(rename = "coverage")]
    scope: &'static str,
    strict_typed_status: &'static str,
    status: &'static str,
    not_evaluated: [&'static str; 9],
    totals: Counts,
    tables: BTreeMap<&'static str, Counts>,
}

impl Coverage {
    pub(super) fn new() -> Self {
        Self {
            format: "recall-paired-preparation-v1",
            scope: "single_row_native_source_version_head_and_byte_preparation_only",
            strict_typed_status: "incomplete",
            status: "incomplete",
            not_evaluated: [
                "batch_bytes_and_duplicate_destinations",
                "whole_input_and_target_collisions",
                "global_and_space_pair_preparation",
                "target_ddl_transactions_and_writes",
                "current_readback_reopen_and_export",
                "cross_row_graph_and_erasure_authority",
                "delta_and_lifecycle_execution",
                "model_profile_search_compatibility",
                "runtime_adoption_and_migration_acceptance",
            ],
            totals: Counts::default(),
            tables: BTreeMap::new(),
        }
    }

    pub(super) fn invalid(&mut self, table: &'static str) {
        self.totals.invalid(table == "entity");
        self.tables
            .entry(table)
            .or_default()
            .invalid(table == "entity");
    }

    pub(super) fn inspect(&mut self, table: &'static str, raw: &str, context: &BoundContext) {
        let result = inspect_paired_preparation(table, raw, &context.borrowed());
        self.totals.observe(&result);
        self.tables.entry(table).or_default().observe(&result);
    }

    pub(super) fn finish(&mut self, strict_status: &'static str, scanned: u64) -> bool {
        self.strict_typed_status = strict_status;
        let valid = self.totals.scanned == scanned
            && self.totals.valid()
            && self.tables.values().all(Counts::valid)
            && self.tables.values().map(|t| t.scanned).sum::<u64>() == scanned;
        self.status = if !valid || strict_status == "incomplete" {
            "incomplete"
        } else if self.totals.has_refusals() {
            "complete_with_refusals"
        } else {
            "complete_without_refusals"
        };
        valid
    }

    pub(super) const fn has_refusals(&self) -> bool {
        self.totals.has_refusals()
    }
}
