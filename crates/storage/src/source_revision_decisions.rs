//! Private decisions belong to an accepted occurrence of immutable source content.
//! Both records share the source-owned revision table and its erasure boundary.
use super::source_publication::{
    control_thing, control_value, integrity, stable_key, write_control_tx,
    SourcePublicationRepository, StoredOperation, StoredRevision, OPERATION_TABLE, REVISION_TABLE,
};
use crate::{EmbeddedMutation, StorageResult};
use elephant_types::publication::{PublicationFence, SourceReview, SourceRevision};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};

/// Private decision record for one accepted source generation.
#[derive(Serialize, Deserialize)]
pub struct AcceptedReview {
    pub(crate) publication: PublicationFence,
    pub(crate) decision: Option<SourceReview>,
}

pub fn history_key(space: &str, source: &RecordId, operation: &str) -> String {
    stable_key(&[
        "accepted-source-review-v1",
        space,
        &source.to_string(),
        operation,
    ])
}
pub fn latest_key(space: &str, source: &RecordId, revision: &str) -> String {
    stable_key(&[
        "latest-source-review-v1",
        space,
        &source.to_string(),
        revision,
    ])
}
impl AcceptedReview {
    pub(crate) fn write_tx(&self, tx: &mut EmbeddedMutation<'_>, space: &str) -> StorageResult<()> {
        let p = &self.publication;
        let key = history_key(space, &p.source_id, &p.operation_id);
        if super::source_publication::read_control_payload_tx(tx, REVISION_TABLE, &key, space)?
            .is_some()
        {
            return Err(integrity("review generation already exists"));
        }
        write_control_tx(tx, REVISION_TABLE, &key, space, &p.source_id, self)?;
        write_control_tx(
            tx,
            REVISION_TABLE,
            &latest_key(space, &p.source_id, &p.revision_id),
            space,
            &p.source_id,
            p,
        )
    }
    pub(crate) fn bind(
        &self,
        space: &str,
        bindings: &mut std::collections::BTreeMap<String, surrealdb::sql::Value>,
    ) -> StorageResult<&'static str> {
        let p = &self.publication;
        bindings.extend(crate::bindings! {
            "review_generation" => control_thing(REVISION_TABLE,&history_key(space,&p.source_id,&p.operation_id)),
            "review_generation_record" => control_value(space,&p.source_id,self)?,
            "latest_review" => control_thing(REVISION_TABLE,&latest_key(space,&p.source_id,&p.revision_id)),
            "latest_review_record" => control_value(space,&p.source_id,p)?,
        });
        Ok("CREATE $review_generation CONTENT $review_generation_record; UPSERT $latest_review CONTENT $latest_review_record;")
    }
}
impl SourcePublicationRepository {
    /// Resolve the decision for an exact, previously accepted occurrence of these bytes.
    ///
    /// # Errors
    /// Returns storage errors and rejects inconsistent private operation or revision records.
    pub async fn revision_at_publication(
        &self,
        space: &str,
        p: &PublicationFence,
    ) -> StorageResult<Option<SourceRevision>> {
        let Some(row) = self
            .immutable_revision(space, &p.source_id, &p.revision_id)
            .await?
        else {
            return Ok(None);
        };
        self.decision_at_publication(space, row, p).await
    }
    pub(crate) async fn latest_revision(
        &self,
        space: &str,
        row: StoredRevision,
    ) -> StorageResult<Option<SourceRevision>> {
        let revision = &row.revision;
        let Some(p) = self
            .read_control::<PublicationFence>(
                REVISION_TABLE,
                &latest_key(space, &revision.source_id, &revision.revision_id),
                space,
            )
            .await?
        else {
            return Ok(Some(row.revision));
        };
        self.decision_at_publication(space, row, &p).await
    }
    async fn decision_at_publication(
        &self,
        space: &str,
        row: StoredRevision,
        p: &PublicationFence,
    ) -> StorageResult<Option<SourceRevision>> {
        let mut revision = row.revision;
        let Some(operation) = self
            .read_control::<StoredOperation>(OPERATION_TABLE, &p.operation_id, space)
            .await?
        else {
            return Ok(None);
        };
        if revision.space_id != space
            || revision.source_id != p.source_id
            || revision.source.base.id != p.source_id
            || revision.revision_id != p.revision_id
            || operation.receipt.space_id != space
            || operation.receipt.operation_id != p.operation_id
            || operation.receipt.source_id != p.source_id
            || operation.receipt.source_generation != p.generation
            || operation.receipt.desired_revision.as_deref() != Some(&p.revision_id)
        {
            return Ok(None);
        }
        if operation.has_review_record {
            let accepted = self
                .read_control::<AcceptedReview>(
                    REVISION_TABLE,
                    &history_key(space, &p.source_id, &p.operation_id),
                    space,
                )
                .await?
                .ok_or_else(|| integrity("accepted review generation missing"))?;
            if accepted.publication != *p
                || accepted
                    .decision
                    .as_ref()
                    .is_some_and(|d| d.decision_revision != p.revision_id)
            {
                return Err(integrity("accepted review generation differs"));
            }
            revision.review = accepted.decision;
        }
        Ok(Some(revision))
    }
}
