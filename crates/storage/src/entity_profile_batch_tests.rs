//! One guarded transaction per vector batch: the same rows as single stores,
//! all or nothing, and one guarded storage attempt per batch (the counter is
//! taken before the backend answers, so it is not an epoch-rotation count).
//! Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening,
    clippy::cast_precision_loss
)]
use super::tests::config;
use super::*;
use crate::{EntityRepository, Repository, SpaceConfigRepository};
use elephant_embeddings::governed::policy_for_binding;
use elephant_types::provider_binding::ModelOperation;
use elephant_types::records::base::BaseFields;
use elephant_types::records::entity::EntityType;
use elephant_types::TableName;

const SPACE: &str = "profiles-a";

struct Fixture {
    client: StorageClient,
    config: SpaceConfig,
    model: String,
    entities: Vec<Entity>,
}

async fn fixture(embedded: bool, count: usize) -> Fixture {
    let client = if embedded {
        StorageClient::new_embedded().await.unwrap()
    } else {
        let client = StorageClient::new_memory().await.unwrap();
        client
            .query_bind_checked(
                include_str!("../../migrations/sql/033_space_processing.surql"),
                crate::bindings! {},
            )
            .await
            .unwrap();
        client
    };
    let configs = SpaceConfigRepository::new(client.clone());
    configs.create(config(SPACE)).await.unwrap();
    let repo = EntityRepository::new(client.clone());
    let mut entities = Vec::new();
    for n in 0..count {
        entities.push(
            repo.create(Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    SPACE.into(),
                    "test".into(),
                ),
                EntityType::new("person"),
                format!("Synthetic {n}"),
            ))
            .await
            .unwrap(),
        );
    }
    let config = configs.get_by_space_id(SPACE).await.unwrap().unwrap();
    let model = policy_for_binding(
        &configs
            .authorize_model_operation(SPACE, ModelOperation::DocumentEmbedding, None)
            .await
            .unwrap(),
    )
    .unwrap()
    .model;
    Fixture {
        client,
        config,
        model,
        entities,
    }
}

fn vector(n: usize) -> Vec<f32> {
    vec![1.0, n as f32]
}

impl Fixture {
    fn items(&self) -> Vec<(Entity, String, Vec<f32>)> {
        self.entities
            .iter()
            .enumerate()
            .map(|(n, entity)| (entity.clone(), entity_input_hash(entity), vector(n)))
            .collect()
    }

    /// Every physical vector row of the space, current or not.
    async fn raw_rows(&self) -> usize {
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    Ok(tx
                        .scan_extension_rows(ENTITY_PROFILE_EMBEDDING_TABLE)?
                        .into_iter()
                        .filter(|(_, row)| row["space_id"] == SPACE)
                        .count())
                })
                .await
                .unwrap();
        }
        let mut response = self
            .client
            .query_bind_checked(
                "SELECT count() AS n FROM entity_profile_embedding WHERE space_id = $space GROUP ALL",
                crate::bindings! { "space" => SPACE },
            )
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = response.take(0).unwrap();
        rows.first()
            .and_then(|row| row["n"].as_u64())
            .map_or(0, |n| usize::try_from(n).unwrap())
    }

    /// Stored rows: entity id -> (vector, text hash).
    async fn stored(&self) -> std::collections::BTreeMap<String, (Vec<f32>, String)> {
        let repo = EntityProfileEmbeddingRepository::new(self.client.clone());
        let hashes = repo.text_hashes(SPACE, &self.model, 2).await.unwrap();
        repo.load(SPACE, &self.model, 2)
            .await
            .unwrap()
            .into_iter()
            .map(|(id, vector)| {
                let id = id.to_string();
                let hash = hashes[&id].clone();
                (id, (vector, hash))
            })
            .collect()
    }
}

#[tokio::test]
async fn a_batch_stores_what_single_stores_store_in_one_guarded_write() {
    for embedded in [false, true] {
        let batch = fixture(embedded, 5).await;
        let repo = EntityProfileEmbeddingRepository::new(batch.client.clone());
        let before = guarded_writes_on_this_thread();
        repo.store_batch(&batch.config, &batch.model, &batch.items())
            .await
            .unwrap();
        assert_eq!(guarded_writes_on_this_thread() - before, 1, "{embedded}");
        assert_eq!(batch.raw_rows().await, 5, "{embedded}");

        let single = fixture(embedded, 5).await;
        let repo = EntityProfileEmbeddingRepository::new(single.client.clone());
        let before = guarded_writes_on_this_thread();
        for (entity, hash, vector) in single.items() {
            repo.store(&single.config, &entity, &single.model, &hash, vector)
                .await
                .unwrap();
        }
        assert_eq!(guarded_writes_on_this_thread() - before, 5, "{embedded}");

        // Same rows, entity for entity (fixtures differ only in entity ids).
        let rows =
            |fixture: &Fixture, stored: std::collections::BTreeMap<String, (Vec<f32>, String)>| {
                fixture
                    .entities
                    .iter()
                    .map(|entity| stored[&entity.base.id.to_string()].clone())
                    .collect::<Vec<_>>()
            };
        let batched = rows(&batch, batch.stored().await);
        let singled = rows(&single, single.stored().await);
        assert_eq!(batched.len(), 5);
        assert_eq!(batched, singled, "{embedded}");
        for (n, (stored, entity)) in batched.iter().zip(&batch.entities).enumerate() {
            assert_eq!(stored, &(vector(n), entity_input_hash(entity)));
        }
    }
}

#[tokio::test]
async fn a_batch_is_all_or_nothing() {
    for embedded in [false, true] {
        let fixture = fixture(embedded, 3).await;
        let repo = EntityProfileEmbeddingRepository::new(fixture.client.clone());
        // An entity changed after the batch was prepared refuses the batch.
        let items = fixture.items();
        let mut changed = fixture.entities[1].clone();
        changed.summary = Some("changed".into());
        EntityRepository::new(fixture.client.clone())
            .update(SPACE, &changed.base.id.clone(), changed)
            .await
            .unwrap();
        // Entity writes advance the storage-owned content epoch in the
        // configuration; read it again so only the entity check can refuse.
        let current = SpaceConfigRepository::new(fixture.client.clone())
            .get_by_space_id(SPACE)
            .await
            .unwrap()
            .unwrap();
        assert!(repo
            .store_batch(&current, &fixture.model, &items)
            .await
            .is_err());
        assert_eq!(fixture.raw_rows().await, 0, "{embedded}");
        // So does one invalid vector, before any write.
        let mut items = fixture.items()[..1].to_vec();
        items.push((
            fixture.entities[2].clone(),
            entity_input_hash(&fixture.entities[2]),
            vec![f32::NAN, 0.0],
        ));
        let before = guarded_writes_on_this_thread();
        assert!(repo
            .store_batch(&current, &fixture.model, &items)
            .await
            .is_err());
        assert_eq!(guarded_writes_on_this_thread(), before);
        assert_eq!(fixture.raw_rows().await, 0, "{embedded}");
        // And so does an approval that changed after the batch was prepared.
        let configs = SpaceConfigRepository::new(fixture.client.clone());
        let mut changed = configs.get_by_space_id(SPACE).await.unwrap().unwrap();
        let processing = changed.processing.as_mut().unwrap();
        processing.generation += 1;
        processing
            .bindings
            .get_mut(&ModelOperation::ReindexEmbedding)
            .unwrap()
            .revoked = true;
        configs
            .update(SPACE, &changed.base.id.clone(), changed)
            .await
            .unwrap();
        let items: Vec<_> = fixture
            .items()
            .into_iter()
            .filter(|(entity, _, _)| entity.base.id != fixture.entities[1].base.id)
            .collect();
        assert!(repo
            .store_batch(&current, &fixture.model, &items)
            .await
            .is_err());
        assert_eq!(fixture.raw_rows().await, 0, "{embedded}");
    }
}

#[tokio::test]
async fn profile_embeddings_refuse_stale_items_alone_and_fall_back_per_row() {
    for embedded in [false, true] {
        let fixture = fixture(embedded, 4).await;
        let entities = EntityRepository::new(fixture.client.clone());
        let mut items: Vec<_> = fixture
            .items()
            .into_iter()
            .map(|(entity, hash, vector)| (entity.base.id, vector, hash))
            .collect();
        // A text change since embedding is refused alone; the rest is one write.
        items[1].2 = "0".repeat(64);
        let before = guarded_writes_on_this_thread();
        let results = entities
            .set_profile_embeddings(SPACE, &fixture.model, &items)
            .await
            .unwrap();
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, true, true],
            "{embedded}"
        );
        assert_eq!(guarded_writes_on_this_thread() - before, 1, "{embedded}");
        assert_eq!(fixture.stored().await.len(), 3);

        // A row the batch refuses (an invalid vector) is refused alone too:
        // the batch falls back to one write per row.
        let fixture = self::fixture(embedded, 4).await;
        let entities = EntityRepository::new(fixture.client.clone());
        let mut items: Vec<_> = fixture
            .items()
            .into_iter()
            .map(|(entity, hash, vector)| (entity.base.id, vector, hash))
            .collect();
        items[2].1 = vec![f32::INFINITY, 0.0];
        let before = guarded_writes_on_this_thread();
        let results = entities
            .set_profile_embeddings(SPACE, &fixture.model, &items)
            .await
            .unwrap();
        assert_eq!(
            results.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, true, false, true],
            "{embedded}"
        );
        assert_eq!(guarded_writes_on_this_thread() - before, 3, "{embedded}");
        let stored = fixture.stored().await;
        assert_eq!(stored.len(), 3);
        assert!(!stored.contains_key(&fixture.entities[2].base.id.to_string()));
    }
}

#[tokio::test]
async fn nearest_fills_past_an_invalid_batch_in_score_order() {
    for embedded in [false, true] {
        let mut f = fixture(embedded, 54).await;
        let repo = EntityProfileEmbeddingRepository::new(f.client.clone());
        let entities = EntityRepository::new(f.client.clone());
        // All the best scores are hidden inventory rows, including a complete batch.
        for (i, entity) in f.entities.iter_mut().take(49).enumerate() {
            if i < 48 {
                entity.display_name = format!("Email message {i}");
            } else {
                entity.status = elephant_types::records::entity::EntityStatus::Merged;
            }
            *entity = entities
                .update(SPACE, &entity.base.id, entity.clone())
                .await
                .unwrap();
        }
        // Entity writes advance the space's indexing generation.
        f.config = SpaceConfigRepository::new(f.client.clone())
            .get_by_space_id(SPACE)
            .await
            .unwrap()
            .unwrap();
        repo.store_batch(&f.config, &f.model, &f.items())
            .await
            .unwrap();
        entities
            .delete(SPACE, &f.entities[49].base.id)
            .await
            .unwrap();
        let mut changed = f.entities[50].clone();
        changed.summary = Some("different input".into());
        entities
            .update(SPACE, &f.entities[50].base.id, changed)
            .await
            .unwrap();
        let mut newer = f.entities[51].clone();
        newer.base.updated_at += chrono::Duration::seconds(1);
        entities
            .update(SPACE, &f.entities[51].base.id, newer)
            .await
            .unwrap();

        let query = [1.0, 0.0];
        assert!(repo.has_live(SPACE, &f.model, 2).await.unwrap());
        assert!(repo
            .nearest(SPACE, &f.model, 2, &query, 0)
            .await
            .unwrap()
            .is_empty());
        assert!(repo.nearest(SPACE, &f.model, 2, &[1.0], 2).await.is_err());
        let hits = repo.nearest(SPACE, &f.model, 2, &query, 2).await.unwrap();
        assert_eq!(hits.len(), 2);
        for (n, hit) in hits.iter().enumerate() {
            assert_eq!(hit.entity_id, f.entities[52 + n].base.id);
            assert_eq!(
                hit.score.to_bits(),
                crate::embedded::cosine_similarity(&vector(52 + n), &query).to_bits()
            );
        }
        let best = repo.nearest(SPACE, &f.model, 2, &query, 1).await.unwrap();
        assert_eq!(best.len(), 1);
        assert_eq!(best[0].entity_id, hits[0].entity_id);
        for hit in hits {
            entities.delete(SPACE, &hit.entity_id).await.unwrap();
        }
        assert!(!repo.has_live(SPACE, &f.model, 2).await.unwrap());
        assert!(repo
            .nearest(SPACE, &f.model, 2, &query, 2)
            .await
            .unwrap()
            .is_empty());
    }
}
