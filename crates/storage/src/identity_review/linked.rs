//! Currentness reviews involving direct identity decisions are private. No
//! public Freshness record may flatten the two independent policy domains.
use crate::canonical_commit::source_support_fingerprint;
use crate::protected_identity::{Answer, EntityPair, TABLE};
use crate::read_eligibility::ReadAuthorization;
use crate::source_publication::{control_thing, encode_payload, integrity, stable_key};
use crate::{StorageClient, StorageResult};
use elephant_types::records::freshness::{AssertionReview, Freshness};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// Direct pair used to admit one additional claim to a review.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Support {
    /// The two endpoints only.
    pub pair: EntityPair,
    /// Version of the effective Same decision.
    pub version: String,
}

impl Support {
    /// Bind the exact decision and the original evidence, even when uncited.
    pub fn digest(&self, passage: &str) -> StorageResult<String> {
        source_support_fingerprint(&json!({"pair_v1":self,"passage":passage}))
    }
}

/// Private head. The canonical receipt attests the hashes of every input.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LinkedReview {
    /// Claim being reviewed.
    pub target: RecordId,
    /// Original currentness adjudication.
    pub review: AssertionReview,
    /// Admission authority per neighboring claim.
    pub links: BTreeMap<RecordId, Support>,
}

fn key(space: &str, target: &RecordId) -> String {
    stable_key(&["identity-currentness-v1", space, &target.to_string()])
}

impl LinkedReview {
    fn row(&self, space: &str) -> StorageResult<Value> {
        let a = &self.review.assessment;
        let claims: Vec<_> = self.review.inputs.keys().collect();
        let ends: Vec<_> = self
            .links
            .values()
            .flat_map(|s| [&s.pair.left, &s.pair.right])
            .collect();
        Ok(
            json!({"space_id":space,"target":self.target,"endpoints":ends,"claims":claims,
             "payload":encode_payload(self)?,"stamp":{"id":Freshness::for_target_id(space,&self.target),
             "as_of":a.as_of,"state":a.state,"review_by":a.review_by,
             "document_due":a.document.as_ref().map(|d|d.review_by),"inputs":claims}}),
        )
    }

    pub(crate) fn apply(
        &self,
        tx: &mut crate::EmbeddedMutation<'_>,
        space: &str,
    ) -> StorageResult<()> {
        let mut row = self.row(space)?;
        row["id"] = format!("{TABLE}:{}", key(space, &self.target)).into();
        tx.upsert_extension_row(TABLE, row)?;
        Ok(())
    }

    pub(crate) fn append(
        &self,
        sql: &mut String,
        bindings: &mut BTreeMap<String, surrealdb::sql::Value>,
        space: &str,
        index: usize,
    ) -> StorageResult<()> {
        let p = format!("linked_review_{index}");
        bindings.insert(
            format!("{p}_id"),
            control_thing(TABLE, &key(space, &self.target)).into(),
        );
        bindings.insert(
            format!("{p}_row"),
            crate::surreal::json_to_surreal(self.row(space)?)?,
        );
        writeln!(sql, "UPSERT ${p}_id CONTENT ${p}_row;")
            .map_err(|_| integrity("writing identity statement failed"))?;
        Ok(())
    }

    pub(crate) async fn valid_links(
        &self,
        storage: &StorageClient,
        space: &str,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        for support in self.links.values() {
            let Some(current) =
                Box::pin(super::decision(storage, space, &support.pair, authorize)).await?
            else {
                return Ok(false);
            };
            if current.answer != Some(Answer::Same) || current.version != support.version {
                return Ok(false);
            }
        }
        Ok(!self.links.is_empty()
            && self
                .links
                .keys()
                .all(|id| self.review.inputs.contains_key(id)))
    }
}

/// Private maintenance read. Read-facing adapters must use verified_claim_review.
pub async fn latest(
    storage: &StorageClient,
    space: &str,
    target: &RecordId,
    public: Option<&AssertionReview>,
) -> StorageResult<Option<LinkedReview>> {
    let id = key(space, target);
    let payload: Option<String> = if let Some(store) = storage.embedded_store() {
        store
            .extension_row_by_key(TABLE, &format!("{TABLE}:{id}"))
            .await?
            .filter(|row| row["space_id"] == space)
            .and_then(|r| r["payload"].as_str().map(str::to_owned))
    } else {
        let mut response = storage
            .query_bind_checked(
                "SELECT VALUE payload FROM ONLY $id WHERE space_id=$space",
                crate::bindings! {"id"=>control_thing(TABLE,&id),"space"=>space},
            )
            .await?;
        response.take(0).map_err(|e| integrity(&e.to_string()))?
    };
    let Some(text) = payload else { return Ok(None) };
    let row: LinkedReview = serde_json::from_str(&text).map_err(|e| integrity(&e.to_string()))?;
    if &row.target != target
        || public.is_some_and(|r| r.assessment.as_of >= row.review.assessment.as_of)
    {
        return Ok(None);
    }
    Ok(Some(row))
}

/// Compact schedule data without reviewer prose.
pub async fn stamps(storage: &StorageClient, space: &str) -> StorageResult<Vec<Value>> {
    if let Some(store) = storage.embedded_store() {
        return store
            .mutate(|tx| {
                Ok(tx
                    .scan_extension_rows(TABLE)?
                    .into_iter()
                    .filter(|(_, r)| r["space_id"] == space)
                    .filter_map(|(_, mut r)| r.get_mut("stamp").map(Value::take))
                    .collect())
            })
            .await;
    }
    let mut response=storage.query_bind_checked("SELECT VALUE stamp FROM canonical_human_identity_pair WHERE space_id=$space AND stamp IS NOT NONE",crate::bindings!{"space"=>space}).await?;
    response.take(0).map_err(|e| integrity(&e.to_string()))
}
