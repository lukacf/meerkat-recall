//! Transaction precondition for the private registered-field writer.
//!
//! Call under the writer's existing fences on the complete coalesced write
//! set, with targets obtained independently from the sealed field inventory.
//! A missing receipt must abort the transaction, including head advancement.
//! This helper never authorizes a read, historical exemption or physical purge.

use super::{check_commit, exclusive_commit, verify_delta};
use crate::canonical_commit::{
    CanonicalCommitReceipt, CanonicalEffect, CanonicalRecord, SourceEffectSupport,
};
use crate::historical_adoption::historical_snapshot_links;
use crate::source_publication::conflict;
use crate::StorageResult;
use elephant_types::publication::{OperationReceipt, OperationState, PublicationFence};
use elephant_types::{RecordId, TableName};
use std::collections::{BTreeMap, BTreeSet};

/// Inputs from the current transaction, independent of the token issuer.
pub struct RetirementCoverage<'a> {
    /// Fence of the completed original publication being retired.
    pub predecessor: &'a PublicationFence,
    /// Its verified canonical receipt.
    pub original: &'a CanonicalCommitReceipt,
    /// Actual terminal withdrawal or successor completion from this write.
    pub transition: &'a OperationReceipt,
    /// Registered entity identities from the sealed plan, including reused targets.
    pub targets: &'a BTreeSet<RecordId>,
    /// All original supports per affected row.
    pub prior: &'a BTreeMap<RecordId, Vec<SourceEffectSupport>>,
    /// All affected row IDs retaining any support after the write.
    pub surviving: &'a BTreeSet<RecordId>,
}

impl RetirementCoverage<'_> {
    /// Compare the expected field-dependent tokens to both operation copies.
    /// Supply the private canonical binding function for the exact transition.
    /// It must reject unproved roles, missing lineage and unsupported versions.
    /// Replacement requires a distinct binding to the full successor fence.
    pub fn verify(
        &self,
        effects: &[CanonicalEffect],
        operation_tokens: &BTreeSet<String>,
        replay_tokens: &BTreeSet<String>,
        bind: impl Fn(
            &PublicationFence,
            &OperationReceipt,
            &RecordId,
            &CanonicalRecord,
        ) -> StorageResult<String>,
    ) -> StorageResult<()> {
        self.validate_transition()?;
        let mut expected = BTreeSet::new();
        let mut seen = BTreeSet::new();
        for effect in effects {
            let Some(row) = &effect.after else {
                if effect.before.as_ref().is_some_and(dependent) {
                    return Err(conflict("retirement_physical_effect"));
                }
                continue;
            };
            if row.base().deleted_at.is_none() || !dependent(row) {
                continue;
            }
            let id = &row.base().id;
            let before = effect
                .before
                .as_ref()
                .ok_or_else(|| conflict("retirement_missing_preimage"))?;
            if !seen.insert(id)
                || before.base().id != *id
                || before.base().space_id != self.transition.space_id
                || row.base().space_id != self.transition.space_id
            {
                return Err(conflict("retirement_ambiguous_write"));
            }
            // Check both sides so dropping a registered link cannot suppress coverage.
            let mut links = historical_snapshot_links(before)?;
            links.extend(historical_snapshot_links(row)?);
            if links.is_disjoint(self.targets) {
                continue;
            }
            if self.surviving.contains(id) {
                return Err(conflict("retirement_surviving_owner"));
            }
            let supports = self
                .prior
                .get(id)
                .ok_or_else(|| conflict("retirement_support_missing"))?;
            let commit = exclusive_commit(before, self.predecessor, supports)?;
            check_commit(
                self.original,
                &self.transition.space_id,
                commit,
                self.predecessor,
                id,
            )?;
            for target in links.intersection(self.targets) {
                verify_delta(before.clone(), row, target)?;
                let token = bind(self.predecessor, self.transition, target, row)?;
                if token.is_empty() || !expected.insert(token) {
                    return Err(conflict("retirement_binding_ambiguous"));
                }
            }
        }
        if &expected != operation_tokens || &expected != replay_tokens {
            return Err(conflict("retirement_coverage_incomplete"));
        }
        Ok(())
    }

    fn validate_transition(&self) -> StorageResult<()> {
        let prior = self.predecessor;
        let next = self.transition;
        let revisions_match = match next.state {
            OperationState::Retracted => {
                next.desired_revision.as_ref() == Some(&prior.revision_id)
                    && next.published_revision.is_none()
            }
            OperationState::Completed => {
                next.desired_revision
                    .as_ref()
                    .is_some_and(|r| !r.is_empty())
                    && next.published_revision == next.desired_revision
            }
            _ => false,
        };
        if !revisions_match
            || next.completed_at.is_none()
            || next.error_code.is_some()
            || next.space_id.is_empty()
            || next.space_id != self.original.space_id
            || next.source_id.table() != TableName::Source
            || next.source_id != prior.source_id
            || next.source_generation.is_empty()
            || next.source_generation == prior.generation
            || next.operation_id.is_empty()
            || next.operation_id == prior.operation_id
            || prior.generation.is_empty()
            || prior.operation_id.is_empty()
            || prior.revision_id.is_empty()
            || self.targets.is_empty()
            || self
                .targets
                .iter()
                .any(|id| id.table() != TableName::Entity)
        {
            return Err(conflict("retirement_transition_mismatch"));
        }
        Ok(())
    }
}

const fn dependent(row: &CanonicalRecord) -> bool {
    matches!(
        row,
        CanonicalRecord::Assertion(_)
            | CanonicalRecord::Rel(_)
            | CanonicalRecord::Attribute(_)
            | CanonicalRecord::Event(_)
            | CanonicalRecord::Freshness(_)
    )
}
