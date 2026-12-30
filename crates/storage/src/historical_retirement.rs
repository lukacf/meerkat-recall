//! Offline comparison for historical logical withdrawals without restore inverses.
//!
//! Supply authenticated, quiescent copies immediately bracketing ONE committed
//! withdrawal and a current copy from the same continuous history. Establish
//! frame adjacency, writer identity and absence of intervening rewrites outside
//! this helper. Arbitrary backups cannot establish those facts by comparison.
//! A match describes only one dependent and one typed link. It grants no
//! permission to skip closure, write a certificate, restore or erase anything.

use crate::canonical_commit::{
    check_source_fence, CanonicalCommitReceipt, CanonicalRecord, CanonicalRepository,
    SourceEffectSupport,
};
use crate::historical_adoption::historical_snapshot_links;
use crate::source_publication::{conflict, SourcePublicationRepository};
use crate::source_publication_manifest::{manifest_key, SourcePublicationManifestRepository};
use crate::{StorageClient, StorageResult};
use elephant_types::publication::{OperationReceipt, OperationState, PublicationFence};
use elephant_types::{RecordId, TableName};

/// Stopped copies in original transaction order. No worker should open these.
pub struct RetirementSnapshots<'a> {
    /// Last committed state before the withdrawal.
    pub before: &'a StorageClient,
    /// First committed state after the withdrawal.
    pub after: &'a StorageClient,
    /// Copy on which the planner encountered an unsupported dependent.
    pub current: &'a StorageClient,
}

impl RetirementSnapshots<'_> {
    /// Check a single reached post-inverse row against the two archived states.
    /// Missing, ambiguous or contradictory evidence fails closed.
    /// The private registered-field plan, target role, contact lineage and
    /// later-writer checks must still run on the originating version.
    pub async fn compare_dependent(
        &self,
        space: &str,
        withdrawal: &OperationReceipt,
        reached: &CanonicalRecord,
        target: &RecordId,
    ) -> StorageResult<()> {
        let journal = self.current.erasure_journal()?.identity();
        if self.before.erasure_journal()?.identity() != journal
            || self.after.erasure_journal()?.identity() != journal
        {
            return Err(conflict("retirement_history_mismatch"));
        }
        let id = &reached.base().id;
        if space.trim().is_empty()
            || withdrawal.space_id != space
            || withdrawal.source_id.table() != TableName::Source
            || withdrawal.state != OperationState::Retracted
            || withdrawal.completed_at.is_none()
            || withdrawal.error_code.is_some()
            || withdrawal.published_revision.is_some()
            || withdrawal.operation_id.is_empty()
            || withdrawal.source_generation.is_empty()
        {
            return Err(conflict("retirement_withdrawal_invalid"));
        }
        let after = SourcePublicationRepository::new(self.after.clone());
        let head = after
            .head(space, &withdrawal.source_id)
            .await?
            .ok_or_else(|| conflict("retirement_head_missing"))?;
        if head.operation_id != withdrawal.operation_id
            || head.source_id != withdrawal.source_id
            || head.published_revision.is_some()
        {
            return Err(conflict("retirement_head_mismatch"));
        }
        let publication = after.publication_before_retraction(space, &head).await?;
        drop(after);
        for client in [self.after, self.current] {
            let sources = SourcePublicationRepository::new(client.clone());
            if sources.head(space, &withdrawal.source_id).await?.as_ref() != Some(&head)
                || sources.operation(space, &head.operation_id).await?.as_ref() != Some(withdrawal)
                || sources.publication_before_retraction(space, &head).await? != publication
                || !sources.support_for_record(space, id).await?.is_empty()
            {
                return Err(conflict("retirement_changed_or_supported"));
            }
            drop(sources);
        }

        let original = verify_original(
            self.before,
            space,
            &publication,
            id,
            &withdrawal.operation_id,
        )
        .await?;
        let retired = load(self.after, space, id).await?;
        let current = load(self.current, space, id).await?;
        compare_images(original, &retired, &current, reached, target)
    }
}

async fn verify_original(
    client: &StorageClient,
    space: &str,
    publication: &PublicationFence,
    id: &RecordId,
    withdrawal_id: &str,
) -> StorageResult<CanonicalRecord> {
    let sources = SourcePublicationRepository::new(client.clone());
    let prior = sources
        .head(space, &publication.source_id)
        .await?
        .ok_or_else(|| conflict("retirement_predecessor_missing"))?;
    check_source_fence(&prior, publication)?;
    let accepted = sources
        .operation(space, &publication.operation_id)
        .await?
        .ok_or_else(|| conflict("retirement_acceptance_missing"))?;
    if prior.space_id != space
        || prior.published_revision != prior.desired_revision
        || accepted.space_id != space
        || accepted.source_id != prior.source_id
        || accepted.source_generation != prior.generation
        || accepted.operation_id != prior.operation_id
        || accepted.state != OperationState::Completed
        || accepted.completed_at.is_none()
        || accepted.error_code.is_some()
        || accepted.desired_revision != prior.desired_revision
        || accepted.published_revision != prior.published_revision
        || sources.operation(space, withdrawal_id).await?.is_some()
    {
        return Err(conflict("retirement_predecessor_mismatch"));
    }
    let original = load(client, space, id).await?;
    let supports = sources.support_for_record(space, id).await?;
    drop(sources);
    let commit_id = exclusive_commit(&original, publication, &supports)?;
    let plans = SourcePublicationManifestRepository::new(client.clone());
    let manifest = plans
        .get(space, publication)
        .await?
        .ok_or_else(|| conflict("retirement_manifest_missing"))?;
    let completion = plans
        .completion(space, publication)
        .await?
        .ok_or_else(|| conflict("retirement_completion_missing"))?;
    drop(plans);
    manifest.validate()?;
    if manifest.space_id != space
        || manifest.publication != *publication
        || manifest.historical_adoption.is_some()
        || completion.space_id != space
        || completion.publication != *publication
        || completion.commit_id != commit_id
        || completion.manifest_digest != manifest.digest()?
        || commit_id != format!("source-publication:{}", manifest_key(space, publication))
    {
        return Err(conflict("retirement_completion_mismatch"));
    }
    let receipt = CanonicalRepository::new(client.clone())
        .receipt(space, commit_id)
        .await?
        .ok_or_else(|| conflict("retirement_commit_missing"))?;
    check_commit(&receipt, space, commit_id, publication, id)?;
    Ok(original)
}

async fn load(
    client: &StorageClient,
    space: &str,
    id: &RecordId,
) -> StorageResult<CanonicalRecord> {
    let row = CanonicalRecord::load(client, space, id)
        .await?
        .ok_or_else(|| conflict("retirement_image_missing"))?;
    if row.base().space_id != space || &row.base().id != id {
        return Err(conflict("retirement_identity_mismatch"));
    }
    Ok(row)
}

fn exclusive_commit<'a>(
    row: &CanonicalRecord,
    publication: &PublicationFence,
    supports: &'a [SourceEffectSupport],
) -> StorageResult<&'a str> {
    let [support] = supports else {
        return Err(conflict("retirement_not_exclusive"));
    };
    if row.base().provenance.sources.as_slice() != std::slice::from_ref(&publication.source_id)
        || support.space_id != row.base().space_id
        || support.record_id != row.base().id
        || support.source_id != publication.source_id
        || support.source_revision != publication.revision_id
        || support.independent
        || support.historical_unknown.is_some()
        || support.historical_origin.is_some()
        || support.record_fingerprint != row.fingerprint()?
    {
        return Err(conflict("retirement_support_mismatch"));
    }
    support
        .last_commit_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| conflict("retirement_commit_unknown"))
}

fn check_commit(
    receipt: &CanonicalCommitReceipt,
    space: &str,
    commit_id: &str,
    publication: &PublicationFence,
    id: &RecordId,
) -> StorageResult<()> {
    if receipt.space_id != space
        || receipt.commit_id != commit_id
        || receipt.publication_authority.as_ref() != Some(publication)
        || receipt.source_id.as_ref() != Some(&publication.source_id)
        || receipt.source_revision.as_ref() != Some(&publication.revision_id)
        || receipt.source_ids.as_slice() != std::slice::from_ref(&publication.source_id)
        || !receipt.maintenance_authority.is_empty()
        || receipt.historical_import.is_some()
        || receipt.effect_ids.iter().filter(|r| *r == id).count() != 1
    {
        return Err(conflict("retirement_commit_mismatch"));
    }
    Ok(())
}

fn compare_images(
    before: CanonicalRecord,
    after: &CanonicalRecord,
    current: &CanonicalRecord,
    reached: &CanonicalRecord,
    target: &RecordId,
) -> StorageResult<()> {
    verify_delta(before, after, target)?;
    let archived = image(after)?;
    if image(current)? != archived || image(reached)? != archived {
        return Err(conflict("retirement_image_changed"));
    }
    Ok(())
}

fn image(row: &CanonicalRecord) -> StorageResult<serde_json::Value> {
    serde_json::to_value(row).map_err(|_| conflict("retirement_image_invalid"))
}

fn verify_delta(
    mut before: CanonicalRecord,
    after: &CanonicalRecord,
    target: &RecordId,
) -> StorageResult<()> {
    if !matches!(
        (&before, before.base().id.table()),
        (CanonicalRecord::Assertion(_), TableName::Assertion)
            | (CanonicalRecord::Rel(_), TableName::Rel)
            | (CanonicalRecord::Event(_), TableName::Event)
            | (CanonicalRecord::Attribute(_), TableName::Attribute)
            | (CanonicalRecord::Freshness(_), TableName::Freshness)
    ) || before.base().deleted_at.is_some()
        || after.base().deleted_at.is_none()
        || target == &before.base().id
        || target.table() != TableName::Entity
        || !historical_snapshot_links(&before)?.contains(target)
    {
        return Err(conflict("retirement_link_or_transition_invalid"));
    }
    // Compare every serialized field, including updated_at (omitted by the
    // semantic support fingerprint). Only the original soft delete can change it.
    before.base_mut().deleted_at = after.base().deleted_at;
    before.base_mut().updated_at = after.base().updated_at;
    if image(&before)? != image(after)? {
        return Err(conflict("retirement_image_changed"));
    }
    Ok(())
}

#[path = "retirement_coverage.rs"]
mod coverage;
pub use coverage::RetirementCoverage;

#[cfg(test)]
#[path = "historical_retirement_tests.rs"]
mod tests;
