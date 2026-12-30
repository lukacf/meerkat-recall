//! Short-lived physical reads for a household group. These are raw inputs,
//! never visibility or currentness decisions. Each assertion still owns its
//! source observations. The enclosing Household checks its epoch before
//! publishing even a negative answer.
use super::{
    Arc, BTreeMap, Doc, DocRevision, ReadEligibility, RecordId, SourceEffectSupport,
    SourcePublicationRepository, StorageClient, StorageResult,
};
use crate::doc_repository::{DocDb, DOC_PROJECTION};
use crate::doc_revision_repository::{DocRevisionDb, DOC_REVISION_PROJECTION};
use crate::source_publication::integrity;
use std::collections::BTreeSet;

pub struct HouseholdRows {
    space: String,
    pub(super) revisions: BTreeMap<RecordId, DocRevision>,
    pub(super) docs: BTreeMap<RecordId, Doc>,
    pub(super) supports: BTreeMap<RecordId, Vec<SourceEffectSupport>>,
}

async fn fetch<T: serde::de::DeserializeOwned>(
    client: &StorageClient,
    space: &str,
    ids: &BTreeSet<RecordId>,
    projection: &str,
) -> StorageResult<Vec<T>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let things: Vec<_> = ids
        .iter()
        .map(|id| surrealdb::sql::Value::Thing(crate::surreal::thing_from_record_id(id)))
        .collect();
    client.query_bind_checked(
        &format!("SELECT {projection} FROM $ids WHERE space_id=$space AND deleted_at IS NONE"),
        crate::bindings!{"space"=>space,"ids"=>surrealdb::sql::Value::Array(surrealdb::sql::Array::from(things))},
    ).await?.take(0).map_err(|_|integrity("invalid household evidence row"))
}

impl HouseholdRows {
    pub(crate) async fn load(
        client: &StorageClient,
        space: &str,
        records: &[RecordId],
        revisions: BTreeSet<RecordId>,
    ) -> StorageResult<Arc<Self>> {
        let mut rows = Self {
            space: space.to_owned(),
            revisions: BTreeMap::new(),
            docs: BTreeMap::new(),
            supports: BTreeMap::new(),
        };
        let mut docs = BTreeSet::new();
        for raw in
            fetch::<DocRevisionDb>(client, space, &revisions, DOC_REVISION_PROJECTION).await?
        {
            let revision = DocRevision::try_from(raw)?;
            docs.insert(revision.doc.id().clone());
            rows.revisions.insert(revision.base.id.clone(), revision);
        }
        for raw in fetch::<DocDb>(client, space, &docs, DOC_PROJECTION).await? {
            let doc = Doc::try_from(raw)?;
            rows.docs.insert(doc.base.id.clone(), doc);
        }
        let mut ids = records.to_vec();
        ids.extend(rows.revisions.keys().cloned());
        ids.extend(rows.docs.keys().cloned());
        rows.supports = SourcePublicationRepository::new(client.clone())
            .household_support(space, &ids)
            .await?;
        Ok(Arc::new(rows))
    }
}

impl ReadEligibility {
    pub(crate) fn with_household_rows(mut self, rows: Option<Arc<HouseholdRows>>) -> Self {
        self.household_rows = rows;
        self
    }

    pub(super) fn household_rows(&self, space: &str) -> Option<&HouseholdRows> {
        self.household_rows
            .as_deref()
            .filter(|rows| rows.space == space)
    }

    pub(super) async fn original_support(
        &self,
        space: &str,
        id: &RecordId,
    ) -> StorageResult<Vec<SourceEffectSupport>> {
        if let Some(rows) = self
            .household_rows(space)
            .and_then(|batch| batch.supports.get(id))
        {
            return Ok(rows.clone());
        }
        SourcePublicationRepository::new(self.storage.clone())
            .support_for_record(space, id)
            .await
    }
}
