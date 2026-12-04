//! Exact event participants: live inputs for new links, retained tombstones for history.
//!
//! This module never normalizes, redirects, deduplicates or removes a subject.
//! Tombstones are identity dependencies, not live evidence or entity read results.

use elephant_types::records::{Entity, Event};
use elephant_types::{RecordId, TableName};
use serde::Serialize;

use crate::{EntityRepository, StorageClient, StorageError, StorageResult};

/// A tombstone occurrence from an already-authorized event's subject array.
/// No fields are copied from the entity, including its name or metadata.
#[derive(Debug, Clone, Serialize)]
pub struct HistoricalParticipant {
    /// Original occurrence, retaining order and duplicate references.
    pub subject_index: usize,
    /// Identifier already present in the authorized event.
    pub id: RecordId,
    /// Fixed existence-only presentation.
    pub status: HistoricalParticipantStatus,
}

/// Existence-only state of a participant that is not a live entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalParticipantStatus {
    /// The referenced entity exists in the same space and remains soft-deleted.
    Deleted,
    /// The referenced entity no longer exists in the event's space (retention
    /// purged it); only the id the event already carries remains.
    Missing,
}

/// Event detail projection; never a storage record or an entity projection.
#[derive(Debug, Clone, Serialize)]
pub struct EventDetail {
    /// Original authorized event with the existing current-read projection.
    #[serde(flatten)]
    pub event: Event,
    /// Existence-only tombstones and missing participants in original subject order.
    pub historical_participants: Vec<HistoricalParticipant>,
}

/// Read-only canonical fence captured before the existing current-read check.
/// Its contents are private so callers cannot substitute an authorized event.
pub struct EventHistoryFence {
    event: Event,
    epoch: Option<String>,
}

pub(crate) fn invalid() -> StorageError {
    StorageError::Conflict("Event participant identity or retained history changed".into())
}

/// Resolve exact typed identities for a mutation. The caller must bind
/// `observed` and every returned entity as exact transactional dependencies.
/// A caller-supplied preimage alone is never authority to write a tombstone link.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
pub(crate) async fn resolve(
    client: &StorageClient,
    proposed: &Event,
    observed: Option<&Event>,
) -> StorageResult<Vec<Entity>> {
    if observed.is_some_and(|old| {
        old.base.id != proposed.base.id || old.base.space_id != proposed.base.space_id
    }) {
        return Err(invalid());
    }
    let repository = EntityRepository::new(client.clone());
    let mut remaining = observed
        .map(|old| old.base.subjects.clone())
        .unwrap_or_default();
    let mut resolved = Vec::with_capacity(proposed.base.subjects.len());
    for subject in &proposed.base.subjects {
        if subject.id().table() != TableName::Entity {
            return Err(invalid());
        }
        let mut targets = repository
            .get_many(
                &proposed.base.space_id,
                std::slice::from_ref(subject.id()),
                true,
            )
            .await?;
        if targets.len() != 1 {
            return Err(invalid());
        }
        let target = targets.pop().ok_or_else(invalid)?;
        if target.base.id != *subject.id() || target.base.space_id != proposed.base.space_id {
            return Err(invalid());
        }
        if target.base.deleted_at.is_some() {
            let position = remaining
                .iter()
                .position(|old| old == subject)
                .ok_or_else(invalid)?;
            remaining.remove(position);
        }
        resolved.push(target);
    }
    Ok(resolved)
}

impl crate::EventRepository {
    /// Capture a read-only fence after authorizing the original event and
    /// before running the existing current-lineage read check.
    pub async fn begin_historical_read(
        &self,
        authorized: &Event,
    ) -> StorageResult<EventHistoryFence> {
        let canonical =
            crate::canonical_commit::CanonicalRepository::new(self.storage_client().clone());
        Ok(EventHistoryFence {
            event: authorized.clone(),
            epoch: canonical.observe_epoch(&authorized.base.space_id).await?,
        })
    }

    /// Resolve placeholders only after original event authorization and the
    /// existing current-lineage read check. Never authorize from this output.
    ///
    /// The event preimage and canonical epoch are rechecked; concurrent edits,
    /// non-entity or mismatched targets and changed lineage fail closed. A
    /// participant that no longer exists is reported as missing: the event
    /// itself stays readable (R-B07 purged such tombstones).
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep one entity repository for every subject of the fenced event."
    )]
    pub async fn historical_participants(
        &self,
        fence: EventHistoryFence,
    ) -> StorageResult<Vec<HistoricalParticipant>> {
        let authorized = &fence.event;
        let canonical =
            crate::canonical_commit::CanonicalRepository::new(self.storage_client().clone());
        let current = self
            .get_with_deleted(&authorized.base.space_id, &authorized.base.id)
            .await?
            .ok_or_else(invalid)?;
        if &current != authorized {
            return Err(invalid());
        }
        let repository = EntityRepository::new(self.storage_client().clone());
        let mut result = Vec::new();
        for (index, subject) in authorized.base.subjects.iter().enumerate() {
            if subject.id().table() != TableName::Entity {
                return Err(invalid());
            }
            let targets = repository
                .get_many(
                    &authorized.base.space_id,
                    std::slice::from_ref(subject.id()),
                    true,
                )
                .await?;
            let status = match targets.as_slice() {
                [] => HistoricalParticipantStatus::Missing,
                [target]
                    if target.base.id == *subject.id()
                        && target.base.space_id == authorized.base.space_id =>
                {
                    if target.base.deleted_at.is_none() {
                        continue;
                    }
                    HistoricalParticipantStatus::Deleted
                }
                _ => return Err(invalid()),
            };
            result.push(HistoricalParticipant {
                subject_index: index,
                id: subject.id().clone(),
                status,
            });
        }
        if canonical.observe_epoch(&authorized.base.space_id).await? != fence.epoch {
            return Err(invalid());
        }
        Ok(result)
    }
}
