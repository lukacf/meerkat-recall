//! Exact prospective vector keys, observed without index initialization or DDL.
use crate::{StorageClient, StorageError, StorageResult};
use elephant_embeddings::{level_bucket, PartitionKey};
use elephant_types::records::{DocNode, Entity, NodeEmbedding};
use serde::Serialize;
use surrealdb::sql::Thing;

/// Private key observation. It contains no vector, input text, or fetched row fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PlannedKey {
    /// Storage backend whose actual writer determines this key.
    pub backend: &'static str,
    /// Exact destination table, whether or not it has been initialized.
    pub table: String,
    /// Exact backend-specific destination record key.
    pub key: String,
    /// Whether the destination key existed at this read-only observation.
    pub occupied: bool,
}
async fn native(client: &StorageClient, id: Thing) -> StorageResult<PlannedKey> {
    let mut response = client
        .query_bind_checked(
            "SELECT VALUE id FROM $id;",
            crate::bindings! { "id" => id.clone() },
        )
        .await?;
    let ids: Vec<Thing> = response
        .take(0)
        .map_err(|e| StorageError::QueryError(e.to_string()))?;
    if ids.len() > 1 || ids.first().is_some_and(|found| found != &id) {
        return Err(StorageError::Conflict(
            "vector key observation differs".into(),
        ));
    }
    Ok(PlannedKey {
        backend: "surreal",
        table: id.tb.clone(),
        key: id.to_string(),
        occupied: !ids.is_empty(),
    })
}
/// Observe the same destination selected by actual node-vector writes.
pub async fn node(
    client: &StorageClient,
    node: &DocNode,
    model: &str,
    dims: usize,
) -> StorageResult<PlannedKey> {
    if let Some(store) = client.embedded_store() {
        let id = crate::chunk_embedding_repository::embedding_record_id_for(
            &node.base.id,
            &node.base.space_id,
            &node.base.security,
            model,
        );
        let occupied = store.get_by_id::<NodeEmbedding>(&id, true).await?.is_some();
        return Ok(PlannedKey {
            backend: "embedded",
            table: id.table().as_str().into(),
            key: id.to_string(),
            occupied,
        });
    }
    let partition = PartitionKey::new(
        node.base.security.policy_id.clone(),
        level_bucket(node.base.security.level),
        model.into(),
        dims,
    )
    .map_err(|e| StorageError::QueryError(e.to_string()))?;
    native(
        client,
        crate::chunk_embedding_repository::native_embedding_id(
            partition.table_name(),
            &node.base.id,
        ),
    )
    .await
}
/// Observe the same destination selected by actual derived entity-vector writes.
pub async fn entity(
    client: &StorageClient,
    entity: &Entity,
    model: &str,
) -> StorageResult<PlannedKey> {
    use crate::entity_profile_embedding_repository::{
        profile_vector_uuid, ENTITY_PROFILE_EMBEDDING_TABLE,
    };
    let uuid = profile_vector_uuid(&entity.base.id, model);
    if let Some(store) = client.embedded_store() {
        let key = format!("{ENTITY_PROFILE_EMBEDDING_TABLE}:{uuid}");
        let occupied = store
            .extension_row_by_key(ENTITY_PROFILE_EMBEDDING_TABLE, &key)
            .await?
            .is_some();
        return Ok(PlannedKey {
            backend: "embedded",
            table: ENTITY_PROFILE_EMBEDDING_TABLE.into(),
            key,
            occupied,
        });
    }
    native(
        client,
        Thing::from((
            ENTITY_PROFILE_EMBEDDING_TABLE,
            surrealdb::sql::Id::Uuid(uuid.into()),
        )),
    )
    .await
}
