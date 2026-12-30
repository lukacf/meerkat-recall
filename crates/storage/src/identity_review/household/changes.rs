//! The writer records a bounded stream of opaque changed-key buckets.
//! A collision costs a reproof. A missing interval costs a full proof.
//! This module never uses the stream to infer a positive decision.
use crate::source_publication::{control_thing, integrity};
use crate::{StorageClient, StorageResult};
use elephant_types::RecordId;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use surrealdb::sql::Thing;

pub(super) type Keys = BTreeSet<u32>;
pub(super) type Inputs = BTreeMap<(RecordId, RecordId), Keys>;

tokio::task_local! {
    static INPUTS: RefCell<Keys>;
}

fn bucket(key: &str) -> u32 {
    let digest = Sha256::digest(key.as_bytes());
    u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
}

pub fn physical(id: &Thing) {
    let _ = INPUTS.try_with(|keys| keys.borrow_mut().insert(bucket(&id.to_string())));
}

pub fn record(id: &RecordId) {
    let _ = INPUTS.try_with(|keys| {
        let thing = crate::surreal::thing_from_record_id(id);
        keys.borrow_mut().insert(bucket(&thing.to_string()));
        keys.borrow_mut().insert(bucket(&id.to_string()));
    });
}

pub fn control(table: &str, key: &str) {
    let _ = INPUTS.try_with(|keys| {
        keys.borrow_mut()
            .insert(bucket(&control_thing(table, key).to_string()))
    });
}

pub(super) async fn capture<F: std::future::Future>(future: F) -> (F::Output, Keys) {
    INPUTS
        .scope(RefCell::default(), async {
            let output = future.await;
            (output, INPUTS.with(RefCell::take))
        })
        .await
}

pub(super) fn edge_keys(space: &str, pair: &super::EntityPair) -> Keys {
    let table = crate::protected_identity::TABLE;
    let mut keys = Keys::new();
    for key in [pair.key(space), crate::identity_review::key(space, pair)] {
        keys.insert(bucket(&control_thing(table, &key).to_string()));
    }
    for id in [&pair.left, &pair.right] {
        add_record(&mut keys, id);
    }
    keys
}

pub(super) fn add_record(keys: &mut Keys, id: &RecordId) {
    keys.insert(bucket(
        &crate::surreal::thing_from_record_id(id).to_string(),
    ));
    // A new support has no prior physical key. Its logical owner is
    // stamped on insert, on deletion and on both sides of a move.
    keys.insert(bucket(&id.to_string()));
}

#[derive(Clone, Deserialize, serde::Serialize, PartialEq, Eq)]
pub struct Clock {
    space_id: String,
    generation: String,
    pub(super) seq: u64,
}

#[derive(Deserialize)]
struct Change {
    #[serde(flatten)]
    clock: Clock,
    kind: String,
    bucket: String,
}

#[derive(Default)]
pub(super) struct Delta {
    pub keys: Keys,
    pub pairs: bool,
    pub latest: BTreeMap<u32, u64>,
}

impl Clock {
    pub(crate) async fn read(client: &StorageClient, space: &str) -> StorageResult<Option<Self>> {
        let clock: Option<Self> = client.query_bind_checked(
            "SELECT space_id,generation,seq FROM ONLY type::thing('household_change',[$space,-1])",
            crate::bindings!{"space"=>space},
        ).await?.take(0).map_err(|_|integrity("invalid household clock"))?;
        if clock.is_none() {
            // An upgraded, otherwise idle space has no clock until its
            // first post-migration write. Require the installation marker.
            let installed: Option<bool> = client
                .query_checked("RETURN $recall_household_changes_v1")
                .await?
                .take(0)
                .map_err(|_| integrity("invalid household migration"))?;
            return Ok((installed == Some(true)).then(|| Self {
                space_id: space.to_owned(),
                generation: String::new(),
                seq: 0,
            }));
        }
        Ok(clock.filter(|c| c.space_id == space && !c.generation.is_empty() && c.seq > 0))
    }

    pub(super) fn covers(&self, prior: &Self) -> bool {
        self.space_id == prior.space_id
            && (self.generation == prior.generation
                || (prior.seq == 0 && prior.generation.is_empty()))
            && self.seq >= prior.seq
            && self.seq - prior.seq <= 8192
    }

    pub(super) async fn since(
        &self,
        client: &StorageClient,
        prior: &Self,
    ) -> StorageResult<Option<Delta>> {
        if !self.covers(prior) {
            return Ok(None);
        }
        let mut delta = Delta::default();
        let mut seen = BTreeSet::new();
        let slots: Vec<_> = (prior.seq + 1..=self.seq).map(|seq| seq % 8192).collect();
        for chunk in slots.chunks(512) {
            use surrealdb::sql::{Id, Value};
            let ids: Vec<_> = chunk
                .iter()
                .map(|slot| {
                    let key = Id::Array(
                        vec![Value::from(self.space_id.clone()), Value::from(*slot)].into(),
                    );
                    Value::Thing(Thing::from(("household_change", key)))
                })
                .collect();
            let mut result = client
                .query_bind_checked(
                    "SELECT space_id,generation,seq,kind,bucket FROM $ids",
                    crate::bindings! {"ids"=>Value::Array(ids.into())},
                )
                .await?;
            let rows: Vec<Change> = result
                .take(0)
                .map_err(|_| integrity("invalid household versions"))?;
            for row in rows {
                if row.clock.space_id != self.space_id
                    || row.clock.generation != self.generation
                    || row.clock.seq <= prior.seq
                    || row.clock.seq > self.seq
                    || !seen.insert(row.clock.seq)
                {
                    return Ok(None);
                }
                delta.pairs |= row.kind == crate::protected_identity::TABLE;
                let key = u32::from_str_radix(&row.bucket, 16)
                    .map_err(|_| integrity("invalid household version bucket"))?;
                delta.keys.insert(key);
                let latest = delta.latest.entry(key).or_default();
                *latest = (*latest).max(row.clock.seq);
            }
        }
        Ok((seen.len() == slots.len()).then_some(delta))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity_review::household::Household;
    use elephant_types::records::{BaseFields, Entity, EntityType};
    use elephant_types::TableName;

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn household_change_interval_requires_every_slot_and_tracks_old_owners(
    ) -> StorageResult<()> {
        let client = StorageClient::new_memory().await?;
        client
            .query_checked(include_str!(
                "../../../../migrations/sql/054_household_changes.surql"
            ))
            .await?;
        client
            .query_checked("CREATE source_effect_support:one SET space_id='a',record_id='old';")
            .await?;
        let before = Clock::read(&client, "a")
            .await?
            .ok_or_else(|| integrity("missing initial clock"))?;
        assert!(client.query_checked("BEGIN TRANSACTION; UPDATE source_effect_support:one SET record_id='aborted'; THROW 'rollback fixture'; COMMIT TRANSACTION;").await.is_err());
        assert!(Clock::read(&client, "a").await?.as_ref() == Some(&before));
        client.query_checked("UPDATE source_effect_support:one SET record_id='new'; DELETE source_effect_support:one;").await?;
        let after = Clock::read(&client, "a")
            .await?
            .ok_or_else(|| integrity("missing updated clock"))?;
        let delta = after
            .since(&client, &before)
            .await?
            .ok_or_else(|| integrity("incomplete interval"))?;
        assert_eq!(delta.keys, Keys::from([bucket("old"), bucket("new")]));
        assert_eq!(after.seq - before.seq, 3);
        client
            .query_checked("DELETE type::thing('household_change',['a',2]);")
            .await?;
        assert!(after.since(&client, &before).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn household_exhausted_search_returns_only_verified_preview() -> StorageResult<()> {
        let client = StorageClient::new_memory().await?;
        let mut people = Household::open(None, "a", &|_| true, None).await?;
        people.storage = Some(&client);
        let id = RecordId::new_v4(TableName::Entity);
        let person = Entity::new(
            BaseFields::new(id.clone(), "a".into(), "test".into()),
            EntityType::new("person"),
            "Jordan".into(),
        );
        people.search_budget = std::time::Duration::ZERO;
        people.anchors.insert(id.clone());
        people.neighbors = std::sync::Arc::new(BTreeMap::from([(
            id,
            vec![RecordId::new_v4(TableName::Entity)],
        )]));
        let view = people.resolve_search(person).await?;
        assert_eq!(view.linked_records_partial, Some(true));
        assert!(view.linked_records.is_empty());
        assert_eq!(view.linked_record_count, None);
        assert!(people.groups.is_empty());
        Ok(())
    }
}
