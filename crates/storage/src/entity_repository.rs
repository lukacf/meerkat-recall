//! Entity repository implementation for `SurrealDB`.

#![allow(clippy::items_after_statements)]

use async_trait::async_trait;
use chrono::Utc;
use num_traits::ToPrimitive;
use serde::Deserialize;
use std::str::FromStr;

use elephant_types::records::entity::EntityStatus;
use elephant_types::records::{Entity, Rel};
use elephant_types::{Link, RecordId};

use crate::backend::{StorageBackend, SurrealStorageBackend};
use crate::client::StorageClient;
use crate::embedded::{cosine_similarity, lexical_score};
use crate::error::{StorageError, StorageResult};
use crate::rel_repository::REL_PROJECTION;
use crate::repository::{PaginatedResult, Repository, SearchCriteria, SearchRepository};

/// Metadata key carrying Angel protectee attribution on entities.
const ANGEL_PROTECTEES_METADATA_KEY: &str = "angel_protectees";

pub(crate) const ENTITY_PROJECTION: &str = r"
    id,
    space_id,
    created_at,
    updated_at,
    created_by,
    deleted_at,
    security,
    IF provenance IS NOT NONE THEN {
        sources: IF provenance.sources IS NOT NONE THEN array::map(provenance.sources, |$s| string::concat(meta::tb($s), ':', meta::id($s))) ELSE [] END,
        extractor: provenance.extractor,
        run_id: provenance.run_id,
        work_run_id: provenance.work_run_id,
        prompt_id: provenance.prompt_id,
        config_id: provenance.config_id,
        chain: provenance.chain
    } ELSE NONE END AS provenance,
    subjects,
    subjects_state,
    type,
    display_name,
    IF aliases IS NOT NONE THEN aliases ELSE [] END AS aliases,
    summary,
    IF handles IS NOT NONE THEN handles ELSE [] END AS handles,
    IF identity_keys IS NOT NONE THEN identity_keys ELSE [] END AS identity_keys,
    risk_level,
    trust_level,
    known_safe,
    first_seen,
    last_seen,
    status,
    redirect_to,
    metadata
";

/// Search hit for entity lookup with a score.
#[derive(Debug, Clone)]
pub struct EntitySearchHit {
    /// Entity ID.
    pub entity_id: RecordId,
    /// Relevance score.
    pub score: f32,
}

/// Compatibility constant: entity vectors are reloaded for every query.
pub const ENTITY_VECTOR_SNAPSHOT_TTL: std::time::Duration = std::time::Duration::ZERO;

/// One current, profile-filtered vector read. Reusing this across restoration or
/// erasure requires both database incarnation and canonical epoch tokens.
struct EntityVectorSnapshot {
    rows: Vec<(RecordId, Vec<f32>)>,
}

/// Compatibility handle for entity-vector search callers. Governed reads fetch
/// current vectors rather than retain payload snapshots across erase/restore.
#[derive(Clone, Default)]
pub struct EntityVectorCache;

impl EntityVectorCache {
    /// Creates an empty cache.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

/// The `limit` entities in `snapshot` closest to `embedding`, best first.
fn rank_entity_vectors(
    snapshot: &EntityVectorSnapshot,
    embedding: &[f32],
    limit: usize,
) -> Vec<EntitySearchHit> {
    let mut hits: Vec<EntitySearchHit> = snapshot
        .rows
        .iter()
        .map(|(entity_id, vector)| EntitySearchHit {
            entity_id: entity_id.clone(),
            score: cosine_similarity(vector, embedding),
        })
        .collect();
    hits.sort_by(|left, right| right.score.total_cmp(&left.score));
    hits.truncate(limit);
    hits
}

/// Lightweight view of an entity for the embedding sweep.
///
/// Carries the text that gets embedded plus the stored model/hash used to
/// skip unchanged entities. No vectors, so listing candidates stays cheap.
#[derive(Debug, Clone)]
pub struct EntityEmbeddingCandidate {
    /// Entity ID.
    pub entity_id: RecordId,
    /// Display name.
    pub display_name: String,
    /// Aliases.
    pub aliases: Vec<String>,
    /// Summary.
    pub summary: Option<String>,
    /// Model that produced the stored embedding, if any.
    pub embedding_model: Option<String>,
    /// Hash of the text the stored embedding was computed from, if any.
    pub embedding_text_hash: Option<String>,
    /// Dimensions of the stored embedding vector, if any. Participates in
    /// the re-embed gate so a dims change re-embeds even under an unchanged
    /// model string.
    pub embedding_dims: Option<usize>,
}

#[derive(Deserialize)]
struct EntityEmbeddingCandidateDb {
    id: surrealdb::sql::Thing,
    display_name: Option<String>,
    aliases: Option<Vec<String>>,
    summary: Option<String>,
    name_embedding_model: Option<String>,
    name_embedding_text_hash: Option<String>,
    embedding_dims: Option<usize>,
}

impl TryFrom<EntityEmbeddingCandidateDb> for EntityEmbeddingCandidate {
    type Error = StorageError;

    fn try_from(db: EntityEmbeddingCandidateDb) -> Result<Self, Self::Error> {
        Ok(Self {
            entity_id: crate::surreal::record_id_from_thing(&db.id)
                .map_err(|e| StorageError::QueryError(e.to_string()))?,
            display_name: db.display_name.unwrap_or_default(),
            aliases: db.aliases.unwrap_or_default(),
            summary: db.summary,
            embedding_model: db.name_embedding_model,
            embedding_text_hash: db.name_embedding_text_hash,
            embedding_dims: db.embedding_dims,
        })
    }
}

#[derive(Deserialize)]
struct EntitySearchHitDb {
    id: surrealdb::sql::Thing,
    score: f64,
}

impl TryFrom<EntitySearchHitDb> for EntitySearchHit {
    type Error = StorageError;

    fn try_from(db: EntitySearchHitDb) -> Result<Self, Self::Error> {
        Ok(Self {
            entity_id: crate::surreal::record_id_from_thing(&db.id)
                .map_err(|e| StorageError::QueryError(e.to_string()))?,
            score: db.score.to_f32().ok_or_else(|| {
                StorageError::QueryError(format!("Invalid entity search score: {}", db.score))
            })?,
        })
    }
}

/// Database-only proxy for Entity to avoid flatten/native enum issues.
#[derive(Deserialize)]
pub(crate) struct EntityDb {
    pub(crate) id: surrealdb::sql::Thing,
    space_id: String,
    created_at: chrono::DateTime<Utc>,
    updated_at: chrono::DateTime<Utc>,
    created_by: String,
    deleted_at: Option<chrono::DateTime<Utc>>,
    provenance: elephant_types::records::base::Provenance,
    security: elephant_types::records::base::Security,
    subjects: Vec<surrealdb::sql::Thing>,
    subjects_state: elephant_types::records::base::SubjectsState,
    #[serde(rename = "type")]
    entity_type: elephant_types::records::entity::EntityType,
    display_name: String,
    aliases: Vec<String>,
    summary: Option<String>,
    handles: Vec<elephant_types::records::entity::Handle>,
    identity_keys: Vec<String>,
    risk_level: Option<f64>,
    trust_level: Option<f64>,
    known_safe: bool,
    first_seen: Option<chrono::DateTime<Utc>>,
    last_seen: Option<chrono::DateTime<Utc>>,
    status: elephant_types::records::entity::EntityStatus,
    redirect_to: Option<surrealdb::sql::Thing>,
    #[serde(default = "default_metadata")]
    metadata: serde_json::Value,
}

impl TryFrom<EntityDb> for Entity {
    type Error = StorageError;

    fn try_from(db: EntityDb) -> Result<Self, Self::Error> {
        Ok(Self {
            base: elephant_types::records::base::BaseFields {
                id: crate::surreal::record_id_from_thing(&db.id)
                    .map_err(|e| StorageError::QueryError(e.to_string()))?,
                space_id: db.space_id,
                created_at: db.created_at,
                updated_at: db.updated_at,
                created_by: db.created_by,
                deleted_at: db.deleted_at,
                provenance: db.provenance,
                security: db.security,
                subjects: db
                    .subjects
                    .into_iter()
                    .map(|t| crate::surreal::record_id_from_thing(&t))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| StorageError::QueryError(e.to_string()))?
                    .into_iter()
                    .map(Link::new)
                    .collect(),
                subjects_state: db.subjects_state,
            },
            entity_type: db.entity_type,
            display_name: db.display_name,
            aliases: db.aliases,
            summary: db.summary,
            handles: db.handles,
            identity_keys: db.identity_keys,
            risk_level: db.risk_level,
            trust_level: db.trust_level,
            known_safe: db.known_safe,
            first_seen: db.first_seen,
            last_seen: db.last_seen,
            status: db.status,
            redirect_to: db
                .redirect_to
                .map(|t| crate::surreal::record_id_from_thing(&t).map(Link::new))
                .transpose()
                .map_err(|e| StorageError::QueryError(e.to_string()))?,
            metadata: db.metadata,
        })
    }
}

fn default_metadata() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

/// Entity repository for `SurrealDB`.
#[derive(Clone, Debug)]
pub struct EntityRepository<B = SurrealStorageBackend> {
    backend: B,
}

impl EntityRepository {
    /// Access the owning storage client when preparing a cross-repository bundle.
    #[must_use]
    pub const fn storage_client(&self) -> &StorageClient {
        self.backend.client()
    }

    /// Restores a entity only if it is unchanged since `authorized`, the row
    /// the caller's authorization was decided on.
    ///
    /// See [`crate::lifecycle_guard`]: the stored security, subjects, subjects
    /// state and exact lifecycle must still equal `authorized` in the same
    /// mutation that restores.
    ///
    /// # Errors
    ///
    /// Returns a conflict if the row is missing or changed, or an error if
    /// storage access fails.
    pub async fn restore_guarded(
        &self,
        space_id: &str,
        id: &RecordId,
        authorized: &Entity,
    ) -> StorageResult<Entity> {
        if let Some(store) = self.backend.embedded_store() {
            return store
                .mutate(|mutation| {
                    let Some(mut current) = mutation.get::<Entity>(space_id, id, true)? else {
                        return Err(crate::lifecycle_guard::guard_conflict("Entity", id));
                    };
                    if !crate::lifecycle_guard::base_envelope_unchanged(
                        &current.base,
                        &authorized.base,
                    ) {
                        return Err(crate::lifecycle_guard::guard_conflict("Entity", id));
                    }
                    current.base.deleted_at = None;
                    current.base.updated_at = chrono::Utc::now();
                    Ok(mutation.replace(current)?)
                })
                .await;
        }

        let (condition, mut bindings) =
            crate::lifecycle_guard::base_envelope_condition(&authorized.base)?;
        bindings.insert(
            "id".to_string(),
            surrealdb::sql::Value::from(crate::surreal::thing_from_record_id(id)),
        );
        bindings.insert(
            "space_id".to_string(),
            surrealdb::sql::Value::from(space_id),
        );
        let mut response = self
            .backend
            .query_bind_checked(
                &format!(
                    "UPDATE $id SET deleted_at = NONE, updated_at = time::now() \
                     WHERE space_id = $space_id AND {condition} RETURN {ENTITY_PROJECTION}"
                ),
                bindings,
            )
            .await?;
        let rows: Vec<EntityDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse guarded entity restore: {e}"))
        })?;
        Entity::try_from(
            rows.into_iter()
                .next()
                .ok_or_else(|| crate::lifecycle_guard::guard_conflict("Entity", id))?,
        )
    }

    /// Creates a new entity repository.
    #[must_use]
    pub const fn new(client: StorageClient) -> Self {
        Self {
            backend: SurrealStorageBackend::new(client),
        }
    }
}

impl<B> EntityRepository<B> {
    /// Creates a repository from an arbitrary backend.
    #[must_use]
    pub const fn new_with_backend(backend: B) -> Self {
        Self { backend }
    }
}

impl<B> EntityRepository<B>
where
    B: StorageBackend,
{
    /// Updates an active entity without changing its current security labels.
    ///
    /// Use this at ordinary entity mutation boundaries after authorizing the
    /// existing and proposed records. The security comparison and replacement
    /// are atomic, so an earlier authorization read cannot overwrite a newer
    /// classification. Trusted maintenance may use [`Repository::update`]
    /// when it intentionally manages security labels.
    ///
    /// # Errors
    ///
    /// Returns a conflict if the current row is missing, deleted, or has
    /// different security labels, or an error if storage access fails.
    pub async fn update_preserving_security(
        &self,
        space_id: &str,
        id: &RecordId,
        record: Entity,
    ) -> StorageResult<Entity> {
        self.replace_preserving_security(space_id, id, record, false, None)
            .await
    }

    /// Restores and updates an entity without changing its current security labels.
    ///
    /// Restoration and the security-checked replacement share one atomic
    /// mutation. A failed security check cannot resurrect a deleted entity.
    ///
    /// # Errors
    ///
    /// Returns a conflict if the current row is missing or has different
    /// security labels, or an error if storage access fails.
    pub async fn restore_and_update_preserving_security(
        &self,
        space_id: &str,
        id: &RecordId,
        record: Entity,
    ) -> StorageResult<Entity> {
        self.replace_preserving_security(space_id, id, record, true, None)
            .await
    }

    /// Replaces an entity only while its authorized pre-state is still current.
    ///
    /// Ordinary mutation callers authorize both versions and preserve the subject
    /// envelope before calling. The commit also preserves current security and
    /// compares the observed timestamp, lifecycle and complete authorization
    /// envelope. Restoration and replacement are one atomic mutation.
    ///
    /// # Errors
    ///
    /// Returns a conflict for changed identity, security or observed pre-state.
    pub async fn replace_authorized(
        &self,
        observed: &Entity,
        mut proposed: Entity,
        restore: bool,
    ) -> StorageResult<Entity> {
        if proposed.base.id != observed.base.id || proposed.base.space_id != observed.base.space_id
        {
            return Err(StorageError::Conflict(
                "entity replacement identity changed".into(),
            ));
        }
        if !restore && observed.base.deleted_at.is_some() {
            return Err(StorageError::Conflict(
                "active replacement cannot restore a deleted entity".into(),
            ));
        }
        proposed.base.deleted_at = if restore {
            None
        } else {
            observed.base.deleted_at
        };
        self.replace_preserving_security(
            &observed.base.space_id,
            &observed.base.id,
            proposed,
            restore,
            Some(observed),
        )
        .await
    }

    async fn replace_preserving_security(
        &self,
        space_id: &str,
        id: &RecordId,
        mut record: Entity,
        restore_deleted: bool,
        observed: Option<&Entity>,
    ) -> StorageResult<Entity> {
        record.base.space_id = space_id.to_string();
        record.base.id.clone_from(id);
        record.base.updated_at = Utc::now();
        if restore_deleted {
            record.base.deleted_at = None;
        }

        let conflict = || {
            StorageError::Conflict(format!(
                "Entity is missing, deleted, or its security has changed: {id}"
            ))
        };
        if let Some(store) = self.backend.embedded_store() {
            return store
                .mutate(|mutation| {
                    let Some(existing) = mutation.get::<Entity>(space_id, id, restore_deleted)?
                    else {
                        return Err(conflict());
                    };
                    if existing.base.security != record.base.security
                        || observed.is_some_and(|expected| {
                            existing.base.updated_at != expected.base.updated_at
                                || existing.base.deleted_at != expected.base.deleted_at
                                || existing.base.security != expected.base.security
                                || existing.base.subjects != expected.base.subjects
                                || existing.base.subjects_state != expected.base.subjects_state
                        })
                    {
                        return Err(conflict());
                    }
                    Ok(mutation.replace(record)?)
                })
                .await;
        }

        // Keep the comparison in the UPDATE predicate, rather than performing
        // a separate read whose result can become stale before the write. Only
        // the observed public variant selects these additional exact predicates.
        let observed_predicate = if observed.is_some() {
            " AND updated_at = $observed.updated_at \
              AND deleted_at = $observed.deleted_at \
              AND security = $observed.security \
              AND subjects = $observed.subjects \
              AND subjects_state = $observed.subjects_state"
        } else {
            ""
        };
        let mut response = self
            .backend
            .query_bind_checked(
                &format!(
                    "UPDATE $id MERGE $record WHERE space_id = $space_id \
                     AND ($restore_deleted OR deleted_at IS NONE) \
                     AND security = $security{observed_predicate} RETURN {ENTITY_PROJECTION}"
                ),
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(id),
                    "space_id" => space_id,
                    "record" => crate::surreal::entity_to_value(&record)?,
                    "security" => crate::surreal::security_to_value(&record.base.security),
                    "restore_deleted" => restore_deleted,
                    "observed" => crate::surreal::entity_to_value(observed.unwrap_or(&record))?,
                },
            )
            .await?;
        let entities: Vec<EntityDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse updated entity: {e}"))
        })?;
        Entity::try_from(entities.into_iter().next().ok_or_else(conflict)?)
    }

    /// Gets multiple entities by ID while preserving requested order.
    ///
    /// # Errors
    ///
    /// Returns an error if retrieval or deserialization fails.
    pub async fn get_many(
        &self,
        space_id: &str,
        ids: &[RecordId],
        include_deleted: bool,
    ) -> StorageResult<Vec<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            return store
                .get_many::<Entity>(space_id, ids, include_deleted)
                .await;
        }

        if ids.is_empty() {
            return Ok(Vec::new());
        }
        // One query for the whole id list rather than one per id.
        let deleted_filter = if include_deleted {
            ""
        } else {
            " AND deleted_at IS NONE"
        };
        let things: Vec<surrealdb::sql::Value> = ids
            .iter()
            .map(|id| surrealdb::sql::Value::Thing(crate::surreal::thing_from_record_id(id)))
            .collect();
        let mut response = self
            .backend
            .query_bind(
                &format!(
                    "SELECT {ENTITY_PROJECTION} FROM $ids WHERE space_id = $space_id{deleted_filter}"
                ),
                crate::bindings! {
                    "ids" => surrealdb::sql::Value::Array(surrealdb::sql::Array::from(things)),
                    "space_id" => space_id,
                },
            )
            .await?;
        let rows: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entities: {e}")))?;
        let by_id: std::collections::HashMap<String, Entity> = rows
            .into_iter()
            .map(|row| Entity::try_from(row).map(|entity| (entity.base.id.to_string(), entity)))
            .collect::<StorageResult<_>>()?;
        Ok(ids
            .iter()
            .filter_map(|id| by_id.get(&id.to_string()).cloned())
            .collect())
    }
}

#[async_trait]
impl<B> Repository<Entity> for EntityRepository<B>
where
    B: StorageBackend,
{
    async fn create(&self, record: Entity) -> StorageResult<Entity> {
        if let Some(store) = self.backend.embedded_store() {
            return store.create(record).await;
        }

        // Checked single round-trip: a duplicate id now surfaces as
        // StorageError::Conflict instead of silently returning the
        // pre-existing row.
        let mut response = self
            .backend
            .query_bind_checked(
                &format!("CREATE $id CONTENT $record RETURN {ENTITY_PROJECTION}"),
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(&record.base.id),
                    "record" => crate::surreal::entity_to_value(&record)?,
                },
            )
            .await?;

        let entities: Vec<EntityDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse created entity: {e}"))
        })?;

        let entity_db = entities.into_iter().next().ok_or_else(|| {
            StorageError::QueryError("Create succeeded but entity not found".to_string())
        })?;

        Entity::try_from(entity_db)
    }

    async fn get(&self, space_id: &str, id: &RecordId) -> StorageResult<Option<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            return store.get::<Entity>(space_id, id, false).await;
        }

        // Record access: `FROM entity WHERE id = $id` iterated the whole
        // table on every lookup (issue #34).
        let mut response = self
            .backend
            .query_bind(
                &format!(
                    "SELECT {ENTITY_PROJECTION} FROM $id WHERE space_id = $space_id AND deleted_at IS NONE AND meta::tb(id) = 'entity'"
                ),
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        let entities: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entity: {e}")))?;

        entities
            .into_iter()
            .map(Entity::try_from)
            .find_map(|result| match result {
                Ok(entity) if !is_source_inventory_entity(&entity) => Some(Ok(entity)),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            })
            .transpose()
    }

    async fn update(&self, space_id: &str, id: &RecordId, record: Entity) -> StorageResult<Entity> {
        if let Some(store) = self.backend.embedded_store() {
            let mut updated = record;
            updated.base.updated_at = Utc::now();
            return store.update_existing(space_id, id, updated).await;
        }

        // Normalize the caller-scoped identity fields so a stale id/space_id
        // inside the payload cannot re-target or re-scope the record.
        let mut normalized = record;
        normalized.base.space_id = space_id.to_string();
        normalized.base.id.clone_from(id);

        let mut response = self
            .backend
            .query_bind_checked(
                &format!(
                    "UPDATE $id MERGE $record WHERE space_id = $space_id AND deleted_at IS NONE RETURN {ENTITY_PROJECTION}"
                ),
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(id),
                    "space_id" => space_id,
                    "record" => crate::surreal::entity_to_value(&normalized)?,
                },
            )
            .await?;

        let entities: Vec<EntityDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse updated entity: {e}"))
        })?;

        let entity_db = entities
            .into_iter()
            .next()
            .ok_or_else(|| StorageError::NotFound(format!("Entity not found in space: {id}")))?;

        Entity::try_from(entity_db)
    }

    async fn delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()> {
        if let Some(store) = self.backend.embedded_store() {
            return store.soft_delete::<Entity>(space_id, id).await;
        }

        self.backend
            .query_bind_checked(
                "UPDATE $id SET deleted_at = time::now(), updated_at = time::now() WHERE space_id = $space_id",
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        Ok(())
    }

    async fn list(
        &self,
        space_id: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> StorageResult<Vec<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut entities = store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| entity.base.space_id == space_id)
                .filter(|entity| entity.base.deleted_at.is_none())
                .filter(|entity| entity.status != EntityStatus::Merged)
                .filter(|entity| !is_source_inventory_entity(entity))
                .collect::<Vec<_>>();
            entities.sort_by(|left, right| left.base.id.cmp(&right.base.id));
            if let Some(cursor) = cursor {
                entities.retain(|entity| &entity.base.id > cursor);
            }
            entities.truncate(limit);
            return Ok(entities);
        }

        if limit == 0 {
            return Ok(Vec::new());
        }
        let scan_limit = limit.max(500);
        let mut scan_cursor = cursor.cloned();
        let mut visible = Vec::new();
        loop {
            let query = if scan_cursor.is_some() {
                format!(
                    "SELECT {ENTITY_PROJECTION} FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND status != 'merged' AND id > $cursor ORDER BY id LIMIT {scan_limit}"
                )
            } else {
                format!(
                    "SELECT {ENTITY_PROJECTION} FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND status != 'merged' ORDER BY id LIMIT {scan_limit}"
                )
            };
            let mut response = self
                .backend
                .query_bind(&query, crate::bindings! {
                    "cursor" => scan_cursor.as_ref().map_or(surrealdb::sql::Value::None, |record_id| surrealdb::sql::Value::from(crate::surreal::thing_from_record_id(record_id))),
                    "space_id" => space_id
                })
                .await?;
            let entities: Vec<EntityDb> = response.take(0).map_err(|error| {
                StorageError::QueryError(format!("Failed to parse entities: {error}"))
            })?;
            let raw_count = entities.len();
            let entities = entities
                .into_iter()
                .map(Entity::try_from)
                .collect::<StorageResult<Vec<_>>>()?;
            scan_cursor = entities.last().map(|entity| entity.base.id.clone());
            visible.extend(
                entities
                    .into_iter()
                    .filter(|entity| !is_source_inventory_entity(entity)),
            );
            if visible.len() >= limit || raw_count < scan_limit {
                break;
            }
        }
        visible.truncate(limit);
        Ok(visible)
    }
}

impl<B> EntityRepository<B>
where
    B: StorageBackend,
{
    /// Sets or clears `metadata.angel_protectees` on an entity.
    ///
    /// `Some(ids)` replaces the stored list exactly; `None` removes the key
    /// entirely, returning the entity to family-wide semantics (entities
    /// without the key match every `attributed_to` filter, while an explicit
    /// empty array would match none).
    ///
    /// # Errors
    ///
    /// Returns an error if the entity does not exist or the update fails.
    pub async fn set_angel_protectees(
        &self,
        space_id: &str,
        id: &RecordId,
        protectees: Option<&[String]>,
    ) -> StorageResult<()> {
        if let Some(store) = self.backend.embedded_store() {
            let target_space_id = space_id.to_string();
            let target_id = id.clone();
            let values = protectees.map(<[String]>::to_vec);
            return store
                .mutate(|mutation| {
                    let Some(mut existing) =
                        mutation.get::<Entity>(&target_space_id, &target_id, false)?
                    else {
                        return Err(StorageError::NotFound(target_id.to_string()));
                    };
                    match &values {
                        Some(ids) => {
                            if !existing.metadata.is_object() {
                                existing.metadata =
                                    serde_json::Value::Object(serde_json::Map::new());
                            }
                            if let Some(map) = existing.metadata.as_object_mut() {
                                map.insert(
                                    ANGEL_PROTECTEES_METADATA_KEY.to_string(),
                                    serde_json::Value::Array(
                                        ids.iter()
                                            .cloned()
                                            .map(serde_json::Value::String)
                                            .collect(),
                                    ),
                                );
                            }
                        }
                        None => {
                            if let Some(map) = existing.metadata.as_object_mut() {
                                map.remove(ANGEL_PROTECTEES_METADATA_KEY);
                            }
                        }
                    }
                    existing.base.updated_at = Utc::now();
                    Ok(mutation.replace(existing)?)
                })
                .await
                .map(|_: Entity| ());
        }

        // Setting a SurrealDB field to NONE removes it, which is exactly the
        // family-wide semantics we need for the `None` case (the plain
        // Repository::update path uses MERGE and cannot drop a nested key).
        let values = protectees.map_or(surrealdb::sql::Value::None, |ids| {
            surrealdb::sql::Value::from(ids.to_vec())
        });
        self.backend
            .query_bind_checked(
                &format!(
                    "UPDATE $id SET metadata.{ANGEL_PROTECTEES_METADATA_KEY} = $values, updated_at = time::now() \
                     WHERE space_id = $space_id AND deleted_at IS NONE"
                ),
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(id),
                    "space_id" => space_id,
                    "values" => values,
                },
            )
            .await?;

        Ok(())
    }

    /// Find the first active entity in a space that has a matching identity key.
    pub async fn find_by_identity_key(
        &self,
        space_id: &str,
        identity_key: &str,
    ) -> StorageResult<Option<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            let entities = store.scan::<Entity>().await?;
            return Ok(entities.into_iter().find(|entity| {
                entity.base.space_id == space_id
                    && entity.base.deleted_at.is_none()
                    && entity.status != EntityStatus::Merged
                    && !is_source_inventory_entity(entity)
                    && entity.identity_keys.iter().any(|key| key == identity_key)
            }));
        }

        let query = format!(
            "SELECT {ENTITY_PROJECTION} FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND status != 'merged' AND identity_keys CONTAINS $key LIMIT 1"
        );

        let mut response = self
            .backend
            .query_bind(
                &query,
                crate::bindings! {
                    "space_id" => space_id,
                    "key" => identity_key
                },
            )
            .await?;

        let entities: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entities: {e}")))?;

        entities
            .into_iter()
            .next()
            .map(Entity::try_from)
            .transpose()
    }

    /// Find all active entities in a space that have a matching identity key.
    pub async fn find_by_identity_key_all(
        &self,
        space_id: &str,
        identity_key: &str,
    ) -> StorageResult<Vec<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut entities: Vec<_> = store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| {
                    entity.base.space_id == space_id
                        && entity.base.deleted_at.is_none()
                        && entity.status != EntityStatus::Merged
                        && !is_source_inventory_entity(entity)
                        && entity.identity_keys.iter().any(|key| key == identity_key)
                })
                .collect();
            entities.sort_by_key(|entity| entity.base.id.to_string());
            return Ok(entities);
        }

        let query = format!(
            "SELECT {ENTITY_PROJECTION} FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND status != 'merged' AND identity_keys CONTAINS $key ORDER BY id"
        );

        let mut response = self
            .backend
            .query_bind(
                &query,
                crate::bindings! {
                    "space_id" => space_id,
                    "key" => identity_key
                },
            )
            .await?;

        let entities: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entities: {e}")))?;

        entities
            .into_iter()
            .map(Entity::try_from)
            .filter_map(|result| match result {
                Ok(entity) if !is_source_inventory_entity(&entity) => Some(Ok(entity)),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            })
            .collect()
    }
}

#[async_trait]
#[allow(clippy::too_many_lines)]
impl<B> SearchRepository<Entity> for EntityRepository<B>
where
    B: StorageBackend,
{
    async fn search(&self, criteria: &SearchCriteria) -> StorageResult<PaginatedResult<Entity>> {
        self.search_counted(criteria, true).await
    }
}

impl<B> EntityRepository<B>
where
    B: StorageBackend,
{
    /// [`SearchRepository::search`] without the total count, for callers that
    /// never report a total: the same filters and id order, `total` 0 on the
    /// native backend (no count query), and on the native backend `has_more`
    /// and the cursor follow the rows read before the source inventory
    /// filter, so a page may hold fewer than `limit` entities while more
    /// follow (`search` reports `has_more` false when that filter shortened
    /// the probe row, ending pagination early).
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn search_page(
        &self,
        criteria: &SearchCriteria,
    ) -> StorageResult<PaginatedResult<Entity>> {
        self.search_counted(criteria, false).await
    }

    #[allow(clippy::too_many_lines)]
    async fn search_counted(
        &self,
        criteria: &SearchCriteria,
        count_total: bool,
    ) -> StorageResult<PaginatedResult<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut rows = store.scan::<Entity>().await?;
            if let Some(space_id) = &criteria.space_id {
                rows.retain(|entity| &entity.base.space_id == space_id);
            }
            if !criteria.include_deleted {
                rows.retain(|entity| entity.base.deleted_at.is_none());
                rows.retain(|entity| entity.status != EntityStatus::Merged);
                rows.retain(|entity| !is_source_inventory_entity(entity));
            }
            if let Some(entity_type) = &criteria.entity_type {
                rows.retain(|entity| &entity.entity_type == entity_type);
            }
            if let Some(attributed_to) = &criteria.attributed_to {
                rows.retain(|entity| entity_is_attributed_to(entity, attributed_to));
            }
            if let Some(query) = &criteria.query {
                rows.retain(|entity| entity_matches_search_query(entity, query));
                rows.sort_by(|left, right| embedded_search_order(left, right, query));
            } else {
                rows.sort_by_key(|entity| entity.base.id.to_string());
            }

            let total = rows.len();
            if let Some(cursor) = &criteria.cursor {
                let cursor_id = if cursor.contains(':') {
                    cursor.clone()
                } else {
                    format!("entity:{cursor}")
                };
                if let Some(index) = rows
                    .iter()
                    .position(|entity| entity.base.id.to_string() == cursor_id)
                {
                    rows.drain(..=index);
                } else {
                    rows.retain(|entity| entity.base.id.to_string() > cursor_id);
                }
            }

            if criteria.limit == 0 {
                return Ok(PaginatedResult::new(Vec::new(), None, false, total));
            }
            let has_more = rows.len() > criteria.limit;
            if has_more {
                rows.truncate(criteria.limit + 1);
            }
            let next_cursor = if rows.len() > criteria.limit {
                let _ = rows.pop();
                rows.last().map(|entity| {
                    let id_str = entity.base.id.to_string();
                    id_str
                        .split(':')
                        .nth(1)
                        .map_or_else(|| id_str.clone(), str::to_string)
                })
            } else {
                None
            };
            return Ok(PaginatedResult::new(rows, next_cursor, has_more, total));
        }

        #[derive(Deserialize)]
        struct CountResult {
            total: usize,
        }

        let mut conditions = Vec::new();
        let mut bindings = std::collections::BTreeMap::new();

        if !criteria.include_deleted {
            conditions.push("deleted_at IS NONE".to_string());
            conditions.push("status != 'merged'".to_string());
        }

        if let Some(ref space_id) = criteria.space_id {
            conditions.push("space_id = $space_id".to_string());
            bindings.insert(
                "space_id".to_string(),
                surrealdb::sql::Value::from(space_id.clone()),
            );
        }

        if let Some(ref entity_type) = criteria.entity_type {
            conditions.push("type = $entity_type".to_string());
            bindings.insert(
                "entity_type".to_string(),
                surrealdb::sql::Value::from(entity_type.as_str().to_string()),
            );
        }

        if let Some(ref attributed_to) = criteria.attributed_to {
            conditions.push(
                "(metadata.angel_protectees IS NONE OR $attributed_to IN metadata.angel_protectees)"
                    .to_string(),
            );
            bindings.insert(
                "attributed_to".to_string(),
                surrealdb::sql::Value::from(attributed_to.clone()),
            );
        }

        if let Some(ref query) = criteria.query {
            conditions.push("(string::lowercase(display_name) CONTAINS $query_lower OR aliases CONTAINS $query OR identity_keys CONTAINS $query_lower)".to_string());
            bindings.insert(
                "query".to_string(),
                surrealdb::sql::Value::from(query.clone()),
            );
            bindings.insert(
                "query_lower".to_string(),
                surrealdb::sql::Value::from(query.to_ascii_lowercase()),
            );
        }

        if let Some(ref cursor) = criteria.cursor {
            let rid = if cursor.contains(':') {
                RecordId::from_str(cursor).map_err(|e| StorageError::QueryError(e.to_string()))?
            } else {
                RecordId::from_str(&format!("entity:{cursor}"))
                    .map_err(|e| StorageError::QueryError(e.to_string()))?
            };
            conditions.push("id > $cursor".to_string());
            bindings.insert(
                "cursor".to_string(),
                surrealdb::sql::Value::from(crate::surreal::thing_from_record_id(&rid)),
            );
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };

        let query = format!(
            "SELECT {ENTITY_PROJECTION} FROM entity {where_clause} ORDER BY id LIMIT {}",
            criteria.limit + 1
        );

        let mut response = self.backend.query_bind(&query, bindings.clone()).await?;

        let entities_db: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entities: {e}")))?;

        if !count_total {
            // Page over the rows read, before the source inventory filter: the
            // page may hold fewer than `limit` entities while more follow, and
            // `has_more` and the cursor never stop at a filtered row.
            let mut rows = entities_db
                .into_iter()
                .map(Entity::try_from)
                .collect::<Result<Vec<_>, _>>()?;
            let has_more = criteria.limit > 0 && rows.len() > criteria.limit;
            rows.truncate(criteria.limit);
            let next_cursor = if has_more {
                rows.last().map(|e| {
                    let id_str = e.base.id.to_string();
                    id_str.split(':').nth(1).unwrap_or(&id_str).to_string()
                })
            } else {
                None
            };
            rows.retain(|entity| criteria.include_deleted || !is_source_inventory_entity(entity));
            return Ok(PaginatedResult::new(rows, next_cursor, has_more, 0));
        }

        let mut entities: Vec<Entity> = entities_db
            .into_iter()
            .map(Entity::try_from)
            .filter_map(|result| match result {
                Ok(entity) if criteria.include_deleted || !is_source_inventory_entity(&entity) => {
                    Some(Ok(entity))
                }
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            })
            .collect::<Result<Vec<_>, _>>()?;

        let has_more = criteria.limit > 0 && entities.len() > criteria.limit;
        if has_more {
            entities.pop();
        } else if criteria.limit == 0 {
            entities.clear();
        }

        let next_cursor = if has_more {
            entities.last().map(|e| {
                let id_str = e.base.id.to_string();
                id_str.split(':').nth(1).unwrap_or(&id_str).to_string()
            })
        } else {
            None
        };

        let count_query = format!("SELECT count() as total FROM entity {where_clause} GROUP ALL");

        let mut count_response = self.backend.query_bind(&count_query, bindings).await?;

        let counts: Vec<CountResult> = count_response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entity count: {e}")))?;
        let total = counts.first().map_or(0, |c| c.total);

        Ok(PaginatedResult::new(entities, next_cursor, has_more, total))
    }
}

/// Additional entity-specific operations.
impl EntityRepository {
    /// Performs BM25 search over display_name, aliases, and summary.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn bm25_search_entities(
        &self,
        space_id: &str,
        query: &str,
        limit: usize,
    ) -> StorageResult<Vec<EntitySearchHit>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut hits: Vec<_> = store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| {
                    entity.base.space_id == space_id
                        && entity.base.deleted_at.is_none()
                        && entity.status != EntityStatus::Merged
                        && !is_source_inventory_entity(entity)
                })
                .filter_map(|entity| {
                    let alias_text = entity.aliases.join(" ");
                    let summary = entity.summary.clone().unwrap_or_default();
                    let score = lexical_score(
                        query,
                        &[
                            (entity.display_name.as_str(), 1.0),
                            (alias_text.as_str(), 0.9),
                            (summary.as_str(), 0.6),
                        ],
                    );
                    (score > 0.0).then_some(EntitySearchHit {
                        entity_id: entity.base.id,
                        score,
                    })
                })
                .collect();

            hits.sort_by(|left, right| {
                right
                    .score
                    .partial_cmp(&left.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if hits.len() > limit {
                hits.truncate(limit);
            }
            return Ok(hits);
        }

        let name_hits = self
            .bm25_search_field(space_id, "display_name", query, limit)
            .await?;
        let alias_hits = self
            .bm25_search_field(space_id, "aliases", query, limit)
            .await?;
        let summary_hits = self
            .bm25_search_field(space_id, "summary", query, limit)
            .await?;

        let mut merged: std::collections::HashMap<RecordId, f32> = std::collections::HashMap::new();
        for hit in name_hits {
            let score = normalize_bm25_score(hit.score) * 1.0;
            merged
                .entry(hit.entity_id)
                .and_modify(|s| {
                    if score > *s {
                        *s = score;
                    }
                })
                .or_insert(score);
        }
        for hit in alias_hits {
            let score = normalize_bm25_score(hit.score) * 0.9;
            merged
                .entry(hit.entity_id)
                .and_modify(|s| {
                    if score > *s {
                        *s = score;
                    }
                })
                .or_insert(score);
        }
        for hit in summary_hits {
            let score = normalize_bm25_score(hit.score) * 0.6;
            merged
                .entry(hit.entity_id)
                .and_modify(|s| {
                    if score > *s {
                        *s = score;
                    }
                })
                .or_insert(score);
        }

        let mut hits: Vec<EntitySearchHit> = merged
            .into_iter()
            .map(|(entity_id, score)| EntitySearchHit { entity_id, score })
            .collect();

        hits.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        if hits.len() > limit {
            hits.truncate(limit);
        }

        Ok(hits)
    }

    /// Finds an entity by exact display name.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn find_by_display_name(
        &self,
        space_id: &str,
        display_name: &str,
    ) -> StorageResult<Option<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            return Ok(store.scan::<Entity>().await?.into_iter().find(|entity| {
                entity.base.space_id == space_id
                    && entity.base.deleted_at.is_none()
                    && !is_source_inventory_entity(entity)
                    && entity.display_name == display_name
            }));
        }

        let mut response = self
            .backend
            .query_bind(
                &format!(
                    "SELECT {ENTITY_PROJECTION} FROM entity WHERE space_id = $space_id AND display_name = $display_name AND deleted_at IS NONE LIMIT 1"
                ),
                crate::bindings! { "space_id" => space_id, "display_name" => display_name },
            )
            .await?;

        let entities: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entity: {e}")))?;

        entities
            .into_iter()
            .map(Entity::try_from)
            .find_map(|result| match result {
                Ok(entity) if !is_source_inventory_entity(&entity) => Some(Ok(entity)),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            })
            .transpose()
    }

    /// Performs vector similarity search over entity name embeddings.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn vector_search_entities(
        &self,
        space_id: &str,
        embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<EntitySearchHit>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut hits: Vec<_> = store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| {
                    entity.base.space_id == space_id
                        && entity.base.deleted_at.is_none()
                        && !is_source_inventory_entity(entity)
                })
                .filter_map(|entity| {
                    let candidate = entity_name_embedding(&entity, embedding.len())?;
                    let score = cosine_similarity(&candidate, embedding);
                    (score > 0.0).then_some(EntitySearchHit {
                        entity_id: entity.base.id,
                        score,
                    })
                })
                .collect();

            hits.sort_by(|left, right| {
                right
                    .score
                    .partial_cmp(&left.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if hits.len() > limit {
                hits.truncate(limit);
            }
            return Ok(hits);
        }

        // The array::len guard keeps mixed-dimension rows (e.g. right after
        // an embedding-model change, before the sweep re-embeds) from
        // erroring the whole cosine query.
        let query = format!(
            "SELECT id, vector::similarity::cosine(name_embedding, $vector) AS score \
             FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND name_embedding IS NOT NONE \
             AND array::len(name_embedding) = {} \
             ORDER BY score DESC LIMIT {limit}",
            embedding.len()
        );

        let mut response = self
            .backend
            .query_bind(
                &query,
                crate::bindings! {
                    "space_id" => space_id,
                    "vector" => surrealdb::sql::Value::Array(surrealdb::sql::Array::from(embedding.to_vec()))
                },
            )
            .await?;

        let hits: Vec<EntitySearchHitDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse entity vector hits: {e}"))
        })?;

        hits.into_iter().map(EntitySearchHit::try_from).collect()
    }

    /// Compatibility search entry point. Each invocation loads current rows;
    /// the former TTL snapshot could outlive physical erasure or restoration.
    /// Governed callers use `vector_search_entities_for_policy`.
    ///
    /// # Errors
    /// Returns an error if loading current storage fails.
    pub async fn vector_search_entities_cached(
        &self,
        _cache: &EntityVectorCache,
        space_id: &str,
        embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<EntitySearchHit>> {
        let snapshot = EntityVectorSnapshot {
            rows: self
                .load_entity_vectors(space_id, embedding.len(), None)
                .await?,
        };
        Ok(rank_entity_vectors(&snapshot, embedding, limit))
    }

    /// Profile-exact semantic retrieval.
    ///
    /// The full approved partition identity is
    /// compared even when old/new models share dimensions. Every call enters
    /// storage, so restore and physical erasure cannot leave cached vector hits.
    pub async fn vector_search_entities_for_policy(
        &self,
        _cache: &EntityVectorCache,
        space_id: &str,
        policy: &elephant_embeddings::EmbeddingPolicy,
        embedding: &[f32],
        limit: usize,
    ) -> StorageResult<Vec<EntitySearchHit>> {
        if embedding.len() != policy.dims {
            return Err(StorageError::DataIntegrityError(
                "query vector does not match approved dimensions".into(),
            ));
        }
        if let Some(encoded) = policy.model.strip_prefix("recall:") {
            let identity: elephant_types::provider_binding::VectorPartition =
                serde_json::from_str(encoded).map_err(|_| {
                    StorageError::DataIntegrityError("invalid governed vector identity".into())
                })?;
            if identity.space_id != space_id
                || identity.dimensions != policy.dims
                || identity.provider != policy.provider
            {
                return Err(StorageError::DataIntegrityError(
                    "query profile belongs to another space".into(),
                ));
            }
        } else {
            return Err(StorageError::DataIntegrityError(
                "governed entity query requires approved profile identity".into(),
            ));
        }
        let vectors = crate::entity_profile_embedding_repository::EntityProfileEmbeddingRepository::new_with_backend(self.backend.clone());
        vectors
            .nearest(space_id, &policy.model, policy.dims, embedding, limit)
            .await
    }

    /// Live entity vectors of one dimension in a space, for the snapshot.
    async fn load_entity_vectors(
        &self,
        space_id: &str,
        dimensions: usize,
        model: Option<&str>,
    ) -> StorageResult<Vec<(RecordId, Vec<f32>)>> {
        if let Some(store) = self.backend.embedded_store() {
            return Ok(store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| {
                    entity.base.space_id == space_id
                        && entity.base.deleted_at.is_none()
                        && entity.status != EntityStatus::Merged
                        && !is_source_inventory_entity(entity)
                        && model.is_none_or(|model| {
                            entity
                                .metadata
                                .get("name_embedding_model")
                                .and_then(serde_json::Value::as_str)
                                == Some(model)
                        })
                })
                .filter_map(|entity| {
                    entity_name_embedding(&entity, dimensions)
                        .map(|vector| (entity.base.id, vector))
                })
                .collect());
        }
        #[derive(Deserialize)]
        struct EntityVectorDb {
            id: surrealdb::sql::Thing,
            name_embedding: Vec<f32>,
        }
        let query = format!(
            "SELECT id, name_embedding FROM entity \
             WHERE space_id = $space_id AND deleted_at IS NONE AND name_embedding IS NOT NONE \
             AND array::len(name_embedding) = {dimensions} AND ($model IS NONE OR name_embedding_model = $model)"
        );
        let mut response = self
            .backend
            .query_bind(&query, crate::bindings! { "space_id" => space_id, "model" => model.map_or(surrealdb::sql::Value::None, |model| surrealdb::sql::Value::from(model.to_string())) })
            .await?;
        let rows: Vec<EntityVectorDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse entity vectors: {e}"))
        })?;
        rows.into_iter()
            .map(|row| {
                let id = crate::surreal::record_id_from_thing(&row.id)
                    .map_err(|e| StorageError::QueryError(e.to_string()))?;
                Ok((id, row.name_embedding))
            })
            .collect()
    }

    /// Stores the semantic-search embedding for an entity, together with the
    /// producing model and a hash of the embedded text (used by the
    /// maintenance sweep to skip unchanged entities).
    ///
    /// On the `SurrealDB` backend the vector lives in the dedicated
    /// `name_embedding` field (outside `ENTITY_PROJECTION`, so ordinary reads
    /// never carry it); on the embedded backend it lives under
    /// `metadata.name_embedding`, which is where that backend's
    /// `vector_search_entities` path reads it from.
    ///
    /// # Errors
    ///
    /// Returns an error if the update fails.
    pub async fn set_name_embedding(
        &self,
        space_id: &str,
        id: &RecordId,
        embedding: &[f32],
        model: &str,
        text_hash: &str,
    ) -> StorageResult<()> {
        if model.starts_with("recall:") {
            let entity = self
                .get(space_id, id)
                .await?
                .ok_or_else(|| StorageError::NotFound(id.to_string()))?;
            let expected_hash =
                crate::entity_profile_embedding_repository::entity_input_hash(&entity);
            if expected_hash != text_hash {
                return Err(StorageError::Conflict(
                    "entity embedding text changed before publication".into(),
                ));
            }
            let profiles = crate::entity_profile_embedding_repository::EntityProfileEmbeddingRepository::new_with_backend(self.backend.clone());
            let config = profiles.current_config(space_id).await?;
            let result = profiles
                .store(&config, &entity, model, text_hash, embedding.to_vec())
                .await;
            drop(profiles);
            return result;
        }
        if let Some(store) = self.backend.embedded_store() {
            let target_space_id = space_id.to_string();
            let target_id = id.clone();
            let embedding = embedding.to_vec();
            let model = model.to_string();
            let text_hash = text_hash.to_string();
            return store
                .mutate(move |mutation| {
                    let Some(mut entity) =
                        mutation.get::<Entity>(&target_space_id, &target_id, false)?
                    else {
                        return Ok(());
                    };
                    if !entity.metadata.is_object() {
                        entity.metadata = serde_json::Value::Object(serde_json::Map::new());
                    }
                    if let Some(map) = entity.metadata.as_object_mut() {
                        map.insert("name_embedding".to_string(), serde_json::json!(embedding));
                        map.insert(
                            "name_embedding_model".to_string(),
                            serde_json::Value::String(model.clone()),
                        );
                        map.insert(
                            "name_embedding_text_hash".to_string(),
                            serde_json::Value::String(text_hash),
                        );
                    }
                    mutation.replace(entity)?;
                    Ok(())
                })
                .await;
        }

        self.backend
            .query_bind_checked(
                "UPDATE $id SET name_embedding = $vector, name_embedding_model = $model, \
                 name_embedding_text_hash = $text_hash \
                 WHERE space_id = $space_id AND deleted_at IS NONE",
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(id),
                    "space_id" => space_id,
                    "vector" => surrealdb::sql::Value::Array(surrealdb::sql::Array::from(embedding.to_vec())),
                    "model" => model,
                    "text_hash" => text_hash,
                },
            )
            .await?;

        Ok(())
    }

    /// [`Self::set_name_embedding`] for several entities of one governed
    /// (`recall:`) profile, written in one guarded transaction. Returns one
    /// result per item, in order: an entity whose text changed since it was
    /// embedded is refused alone; if the batch transaction is refused (a
    /// concurrent change), each remaining item is stored on its own.
    ///
    /// # Errors
    /// Fails as a whole only when the current space configuration cannot be read.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "One profile repository serves the batch and its per-row fallback."
    )]
    pub async fn set_profile_embeddings(
        &self,
        space_id: &str,
        model: &str,
        items: &[(RecordId, Vec<f32>, String)],
    ) -> StorageResult<Vec<StorageResult<()>>> {
        let profiles = crate::entity_profile_embedding_repository::EntityProfileEmbeddingRepository::new_with_backend(self.backend.clone());
        let mut results = Vec::with_capacity(items.len());
        let mut batch = Vec::new();
        for (id, vector, text_hash) in items {
            let checked = match self.get(space_id, id).await {
                Ok(Some(entity))
                    if crate::entity_profile_embedding_repository::entity_input_hash(&entity)
                        == *text_hash =>
                {
                    batch.push((entity, text_hash.clone(), vector.clone()));
                    Ok(())
                }
                Ok(Some(_)) => Err(StorageError::Conflict(
                    "entity embedding text changed before publication".into(),
                )),
                Ok(None) => Err(StorageError::NotFound(id.to_string())),
                Err(error) => Err(error),
            };
            results.push(checked);
        }
        let config = profiles.current_config(space_id).await?;
        if profiles.store_batch(&config, model, &batch).await.is_err() {
            let mut rows = batch.iter();
            for result in results.iter_mut().filter(|result| result.is_ok()) {
                if let Some((entity, text_hash, vector)) = rows.next() {
                    *result = profiles
                        .store(&config, entity, model, text_hash, vector.clone())
                        .await;
                }
            }
        }
        Ok(results)
    }

    /// Walks all pages until `limit` stale entries are found. A covered prefix
    /// cannot starve entities beyond the first maintenance candidate window.
    pub async fn list_embedding_candidates_for_policy(
        &self,
        space: &str,
        model: &str,
        dims: usize,
        limit: usize,
    ) -> StorageResult<Vec<EntityEmbeddingCandidate>> {
        use crate::entity_profile_embedding_repository::{
            entity_input_hash, EntityProfileEmbeddingRepository,
        };
        let profiles = EntityProfileEmbeddingRepository::new_with_backend(self.backend.clone());
        let hashes = profiles.text_hashes(space, model, dims).await?;
        drop(profiles);
        let mut cursor = None;
        let mut candidates = Vec::new();
        while candidates.len() < limit {
            let page = self.list(space, 256, cursor.as_ref()).await?;
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|entity| entity.base.id.clone());
            for entity in page {
                if entity.status == EntityStatus::Merged
                    || is_source_inventory_entity(&entity)
                    || hashes
                        .get(&entity.base.id.to_string())
                        .is_some_and(|hash| hash == &entity_input_hash(&entity))
                {
                    continue;
                }
                candidates.push(EntityEmbeddingCandidate {
                    entity_id: entity.base.id,
                    display_name: entity.display_name,
                    aliases: entity.aliases,
                    summary: entity.summary,
                    embedding_model: None,
                    embedding_text_hash: None,
                    embedding_dims: None,
                });
                if candidates.len() == limit {
                    break;
                }
            }
        }
        Ok(candidates)
    }

    /// Lists active entities as embedding-sweep candidates: the text to
    /// embed plus stored model/hash, no vectors. Merged entities and source
    /// inventory rows are excluded — they are never search results.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or result parsing fails.
    pub async fn list_embedding_candidates(
        &self,
        space_id: &str,
        limit: usize,
    ) -> StorageResult<Vec<EntityEmbeddingCandidate>> {
        if let Some(store) = self.backend.embedded_store() {
            let mut candidates: Vec<_> = store
                .scan::<Entity>()
                .await?
                .into_iter()
                .filter(|entity| {
                    entity.base.space_id == space_id
                        && entity.base.deleted_at.is_none()
                        && entity.status != EntityStatus::Merged
                        && !is_source_inventory_entity(entity)
                })
                .map(|entity| EntityEmbeddingCandidate {
                    entity_id: entity.base.id.clone(),
                    display_name: entity.display_name.clone(),
                    aliases: entity.aliases.clone(),
                    summary: entity.summary.clone(),
                    embedding_model: entity
                        .metadata
                        .get("name_embedding_model")
                        .and_then(serde_json::Value::as_str)
                        .map(ToString::to_string),
                    embedding_text_hash: entity
                        .metadata
                        .get("name_embedding_text_hash")
                        .and_then(serde_json::Value::as_str)
                        .map(ToString::to_string),
                    embedding_dims: entity
                        .metadata
                        .get("name_embedding")
                        .and_then(serde_json::Value::as_array)
                        .map(Vec::len),
                })
                .collect();
            candidates.sort_by(|left, right| {
                left.entity_id.to_string().cmp(&right.entity_id.to_string())
            });
            candidates.truncate(limit);
            return Ok(candidates);
        }

        // Entities with no embedding come first: the window is a fixed
        // ORDER BY id prefix, so without this an entity past the first
        // `limit` ids whose embedding was cleared would never be refilled.
        let query = format!(
            "SELECT id, display_name, \
             IF aliases IS NOT NONE THEN aliases ELSE [] END AS aliases, \
             summary, name_embedding_model, name_embedding_text_hash, \
             IF name_embedding IS NOT NONE THEN array::len(name_embedding) ELSE NONE END AS embedding_dims, \
             IF name_embedding IS NONE THEN 0 ELSE 1 END AS embedded \
             FROM entity WHERE space_id = $space_id AND deleted_at IS NONE AND status != 'merged' \
             ORDER BY embedded ASC, id ASC LIMIT {limit}"
        );

        let mut response = self
            .backend
            .query_bind(&query, crate::bindings! { "space_id" => space_id })
            .await?;

        let rows: Vec<EntityEmbeddingCandidateDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse embedding candidates: {e}"))
        })?;

        Ok(rows
            .into_iter()
            .map(EntityEmbeddingCandidate::try_from)
            .collect::<StorageResult<Vec<_>>>()?
            .into_iter()
            .filter(|candidate| !is_source_inventory_label(&candidate.display_name))
            .collect())
    }

    async fn bm25_search_field(
        &self,
        space_id: &str,
        field: &str,
        query: &str,
        limit: usize,
    ) -> StorageResult<Vec<EntitySearchHit>> {
        let query_value = surrealdb::sql::Value::from(query);
        let statement = format!(
            "SELECT id, search::score(0) AS score FROM entity \
             WHERE space_id = $space_id AND deleted_at IS NONE AND {field} @0@ {query_value} \
             ORDER BY score DESC LIMIT {limit}"
        );

        let mut response = self
            .backend
            .query_bind(
                &statement,
                crate::bindings! {
                    "space_id" => space_id,
                },
            )
            .await?;

        let hits: Vec<EntitySearchHitDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse entity BM25 hits: {e}"))
        })?;

        hits.into_iter().map(EntitySearchHit::try_from).collect()
    }
    /// Gets an entity including soft-deleted ones.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn get_with_deleted(
        &self,
        space_id: &str,
        id: &RecordId,
    ) -> StorageResult<Option<Entity>> {
        if let Some(store) = self.backend.embedded_store() {
            return store.get::<Entity>(space_id, id, true).await;
        }

        // Record access: `FROM entity WHERE id = $id` has no id-equality fast
        // path and scans the table on every lookup (issue #34).
        let mut response = self
            .backend
            .query_bind(
                &format!("SELECT {ENTITY_PROJECTION} FROM $id WHERE space_id = $space_id AND meta::tb(id) = 'entity'"),
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        let entities: Vec<EntityDb> = response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse entity: {e}")))?;

        entities
            .into_iter()
            .next()
            .map(Entity::try_from)
            .transpose()
    }

    /// Restores a soft-deleted entity.
    ///
    /// # Errors
    ///
    /// Returns an error if the update fails or the entity is not found.
    pub async fn restore(&self, space_id: &str, id: &RecordId) -> StorageResult<Entity> {
        if let Some(store) = self.backend.embedded_store() {
            return store.restore::<Entity>(space_id, id).await;
        }

        // Checked single round-trip: the restore only returns rows it actually
        // updated, so a foreign-space id (or a swallowed statement error) can
        // no longer surface as a "successful" restore of a still-deleted or
        // cross-space entity.
        let mut response = self
            .backend
            .query_bind_checked(
                &format!(
                    "UPDATE $id SET deleted_at = NONE, updated_at = time::now() WHERE space_id = $space_id RETURN {ENTITY_PROJECTION}"
                ),
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        let entities: Vec<EntityDb> = response.take(0).map_err(|e| {
            StorageError::QueryError(format!("Failed to parse restored entity: {e}"))
        })?;

        let entity_db = entities
            .into_iter()
            .next()
            .ok_or_else(|| StorageError::NotFound(format!("Entity not found: {id}")))?;

        Entity::try_from(entity_db)
    }

    /// Hard deletes an entity (permanent).
    ///
    /// # Errors
    ///
    /// Returns an error if the delete query fails.
    pub async fn hard_delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()> {
        if let Some(store) = self.backend.embedded_store() {
            return store.hard_delete::<Entity>(space_id, id).await;
        }

        self.backend
            .query_bind_checked(
                "DELETE FROM $id WHERE space_id = $space_id",
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        Ok(())
    }

    /// Upserts an entity based on its ID.
    ///
    /// # Errors
    ///
    /// Returns an error if retrieval, restore, or update fails.
    pub async fn upsert(&self, record: Entity) -> StorageResult<Entity> {
        let space_id = record.base.space_id.clone();
        let id = record.base.id.clone();

        match self.get_with_deleted(&space_id, &id).await? {
            Some(existing) => {
                if existing.base.deleted_at.is_some() {
                    let _ = self.restore(&space_id, &id).await?;
                }
                self.update(&space_id, &id, record).await
            }
            None => self.create(record).await,
        }
    }

    /// Gets entity with all relationships.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or deserialization fails.
    pub async fn get_with_relations(
        &self,
        space_id: &str,
        id: &RecordId,
    ) -> StorageResult<Option<EntityWithRelations>> {
        if let Some(store) = self.backend.embedded_store() {
            let Some(entity) = store.get::<Entity>(space_id, id, false).await? else {
                return Ok(None);
            };

            let relations = store.entity_relations(space_id, id).await?;
            let outgoing_target_ids = relations
                .outgoing
                .iter()
                .map(|rel| rel.object.id().clone())
                .collect::<Vec<_>>();
            let incoming_source_ids = relations
                .incoming
                .iter()
                .map(|rel| rel.subject.id().clone())
                .collect::<Vec<_>>();
            let outgoing_targets = store
                .get_many::<Entity>(space_id, &outgoing_target_ids, false)
                .await?
                .into_iter()
                .map(|entity| entity.base.id)
                .collect::<std::collections::HashSet<_>>();
            let incoming_sources = store
                .get_many::<Entity>(space_id, &incoming_source_ids, false)
                .await?
                .into_iter()
                .map(|entity| entity.base.id)
                .collect::<std::collections::HashSet<_>>();
            let outgoing_relations = relations
                .outgoing
                .into_iter()
                .filter(|rel| outgoing_targets.contains(rel.object.id()))
                .collect();
            let incoming_relations = relations
                .incoming
                .into_iter()
                .filter(|rel| incoming_sources.contains(rel.subject.id()))
                .collect();

            return Ok(Some(EntityWithRelations {
                entity,
                outgoing_relations,
                incoming_relations,
            }));
        }

        let entity = self.get(space_id, id).await?;

        let Some(entity) = entity else {
            return Ok(None);
        };

        // Get outgoing relationships
        let mut out_response = self
            .backend
            .query_bind(
                &format!(
                    "SELECT {REL_PROJECTION} FROM rel WHERE `in` = $id AND space_id = $space_id AND deleted_at IS NONE AND `out`.deleted_at IS NONE"
                ),
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        let outgoing_db: Vec<crate::rel_repository::RelDb> = out_response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse outgoing rels: {e}")))?;

        let outgoing: Vec<Rel> = outgoing_db
            .into_iter()
            .map(Rel::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        // Get incoming relationships
        let mut in_response = self
            .backend
            .query_bind(
                &format!(
                    "SELECT {REL_PROJECTION} FROM rel WHERE `out` = $id AND space_id = $space_id AND deleted_at IS NONE AND `in`.deleted_at IS NONE"
                ),
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space_id },
            )
            .await?;

        let incoming_db: Vec<crate::rel_repository::RelDb> = in_response
            .take(0)
            .map_err(|e| StorageError::QueryError(format!("Failed to parse incoming rels: {e}")))?;

        let incoming: Vec<Rel> = incoming_db
            .into_iter()
            .map(Rel::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Some(EntityWithRelations {
            entity,
            outgoing_relations: outgoing,
            incoming_relations: incoming,
        }))
    }

    /// Relationships with either end among these entities, each once. Both
    /// ends are live. A joined record has one entity per document.
    pub async fn relations_touching(
        &self,
        space_id: &str,
        ids: &[RecordId],
    ) -> StorageResult<Vec<Rel>> {
        let mut found = std::collections::BTreeMap::new();
        if self.backend.embedded_store().is_some() {
            for id in ids {
                if let Some(row) = self.get_with_relations(space_id, id).await? {
                    for rel in row
                        .outgoing_relations
                        .into_iter()
                        .chain(row.incoming_relations)
                    {
                        found.insert(rel.base.id.to_string(), rel);
                    }
                }
            }
            return Ok(found.into_values().collect());
        }
        for chunk in ids.chunks(256) {
            let things: Vec<_> = chunk
                .iter()
                .map(|id| surrealdb::sql::Value::Thing(crate::surreal::thing_from_record_id(id)))
                .collect();
            let mut response = self
                .backend
                .query_bind(
                    &format!(
                        "SELECT {REL_PROJECTION} FROM rel WHERE space_id = $space_id AND (`in` IN $ids OR `out` IN $ids) AND deleted_at IS NONE AND `in`.deleted_at IS NONE AND `out`.deleted_at IS NONE"
                    ),
                    crate::bindings! {
                        "ids" => surrealdb::sql::Value::Array(surrealdb::sql::Array::from(things)),
                        "space_id" => space_id
                    },
                )
                .await?;
            let rows: Vec<crate::rel_repository::RelDb> = response
                .take(0)
                .map_err(|e| StorageError::QueryError(format!("Failed to parse rels: {e}")))?;
            for row in rows {
                let rel = Rel::try_from(row)?;
                found.insert(rel.base.id.to_string(), rel);
            }
        }
        Ok(found.into_values().collect())
    }
}

fn normalize_inventory_entity_label(value: &str) -> String {
    value
        .trim()
        .trim_matches(|ch: char| ch.is_ascii_punctuation() || ch.is_whitespace())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

/// Whether an entity is a source-inventory artifact (per-message/per-file
/// bookkeeping rows) that must be hidden from entity reads and search.
#[must_use]
pub fn is_source_inventory_entity(entity: &Entity) -> bool {
    is_source_inventory_label(&entity.display_name)
}

pub(crate) fn is_source_inventory_label(display_name: &str) -> bool {
    let normalized = normalize_inventory_entity_label(display_name);
    [
        "email message ",
        "mail message ",
        "calendar event ",
        "source document ",
        "source excerpt ",
        "source file ",
    ]
    .iter()
    .any(|prefix| normalized.starts_with(prefix))
}

fn normalize_bm25_score(score: f32) -> f32 {
    let score = score.abs();
    if score == 0.0 {
        0.0
    } else {
        score / (score + 1.0)
    }
}

fn embedded_search_order(left: &Entity, right: &Entity, query: &str) -> std::cmp::Ordering {
    entity_search_rank(right, query)
        .cmp(&entity_search_rank(left, query))
        .then_with(|| left.display_name.cmp(&right.display_name))
        .then_with(|| left.base.id.to_string().cmp(&right.base.id.to_string()))
}

/// Which visible physical hit owns the logical person's position in this
/// backend's lexical stream? The cursor itself stays a physical record ID.
pub(crate) fn first_person_hit<'a>(
    rows: impl Iterator<Item = &'a Entity>,
    criteria: &SearchCriteria,
    embedded: bool,
) -> Option<&'a Entity> {
    rows.filter(|row| {
        criteria.query.as_deref().is_none_or(|query| {
            if embedded {
                entity_matches_search_query(row, query)
            } else {
                let lower = query.to_ascii_lowercase();
                row.display_name.to_lowercase().contains(&lower)
                    || row.aliases.iter().any(|alias| alias == query)
                    || row.identity_keys.contains(&lower)
            }
        })
    })
    .min_by(|left, right| {
        if embedded {
            if let Some(query) = criteria.query.as_deref() {
                return embedded_search_order(left, right, query);
            }
        }
        left.base.id.cmp(&right.base.id)
    })
}

pub(crate) fn entity_is_attributed_to(entity: &Entity, attributed_to: &str) -> bool {
    entity
        .metadata
        .get("angel_protectees")
        .and_then(serde_json::Value::as_array)
        .is_none_or(|protectees| {
            protectees
                .iter()
                .any(|value| value.as_str() == Some(attributed_to))
        })
}

fn entity_matches_search_query(entity: &Entity, query: &str) -> bool {
    let tokens: Vec<_> = query
        .split_whitespace()
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();
    if tokens.is_empty() {
        return true;
    }

    let mut haystack = String::new();
    haystack.push_str(&entity.display_name);
    haystack.push(' ');
    haystack.push_str(&entity.aliases.join(" "));
    haystack.push(' ');
    haystack.push_str(&entity.identity_keys.join(" "));
    if let Some(summary) = &entity.summary {
        haystack.push(' ');
        haystack.push_str(summary);
    }
    let haystack = haystack.to_ascii_lowercase();

    tokens.iter().all(|token| haystack.contains(token))
}

pub(crate) fn entity_search_rank(entity: &Entity, query: &str) -> i32 {
    let query = query.trim().to_ascii_lowercase();
    if query.is_empty() {
        return 0;
    }
    let display = entity.display_name.to_ascii_lowercase();
    let aliases: Vec<String> = entity
        .aliases
        .iter()
        .map(|alias| alias.to_ascii_lowercase())
        .collect();
    let identity_keys: Vec<String> = entity
        .identity_keys
        .iter()
        .map(|key| key.to_ascii_lowercase())
        .collect();

    let mut score = 0;
    if identity_keys.iter().any(|key| key == &query) {
        score += 130;
    }
    if aliases.iter().any(|alias| alias == &query) {
        score += 120;
    }
    if display == query {
        score += 100;
    }
    if identity_keys.iter().any(|key| key.contains(&query)) {
        score += 70;
    }
    if aliases.iter().any(|alias| alias.contains(&query)) {
        score += 60;
    }
    if display.contains(&query) {
        score += 50;
    }
    if entity
        .summary
        .as_ref()
        .is_some_and(|summary| summary.to_ascii_lowercase().contains(&query))
    {
        score += 10;
    }
    score += i32::try_from(entity.aliases.len().min(20)).unwrap_or(0);
    score += i32::try_from(entity.identity_keys.len().min(20)).unwrap_or(0);
    score
}

fn entity_name_embedding(entity: &Entity, dims: usize) -> Option<Vec<f32>> {
    entity
        .metadata
        .get("name_embedding")
        .and_then(serde_json::Value::as_array)
        .and_then(|values| {
            let parsed = values
                .iter()
                .map(|value| value.as_f64().and_then(|value| value.to_f32()))
                .collect::<Option<Vec<_>>>()?;
            (parsed.len() == dims).then_some(parsed)
        })
}

/// Entity with its relationships.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EntityWithRelations {
    /// The entity.
    pub entity: Entity,
    /// Outgoing relationships (where this entity is the source).
    pub outgoing_relations: Vec<Rel>,
    /// Incoming relationships (where this entity is the target).
    pub incoming_relations: Vec<Rel>,
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::mixed_attributes_style,
        clippy::similar_names,
        clippy::type_complexity,
        clippy::float_cmp,
        clippy::const_is_empty,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    use super::*;
    use crate::{StorageBackendKind, StorageConfig};

    use elephant_types::ids::TableName;
    use elephant_types::records::base::{BaseFields, Provenance, Security, SubjectsState};
    use elephant_types::records::entity::EntityType;

    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(10000);

    const ENTITY_SCHEMA: &str = r"
        DEFINE TABLE entity SCHEMALESS;
        DEFINE TABLE rel SCHEMALESS;
    ";

    /// `get` reads the record (issue #34): the same row as the replaced
    /// table query for live, soft-deleted, other-space, absent and
    /// other-table ids, without iterating the table.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture clients and guards alive through assertions and scope teardown."
    )]
    async fn get_by_record_access_matches_the_table_query() {
        let repo = setup_test_repo().await;
        let mut ids = Vec::new();
        for (space, deleted) in [("s", false), ("s", true), ("other", false)] {
            let mut item = create_test_entity("Point lookup");
            item.base.space_id = space.to_string();
            let created = repo.create(item).await.unwrap();
            if deleted {
                repo.delete(space, &created.base.id).await.unwrap();
            }
            ids.push(created.base.id);
        }
        ids.push(RecordId::new_v4(TableName::Entity));
        ids.push(RecordId::new_v4(TableName::Source));
        let repo = &repo;
        crate::point_lookup_check::check(
            repo.storage_client(),
            "entity",
            &ids,
            |id, space| async move { repo.get(space, &id).await.unwrap().map(|item| item.base.id) },
        )
        .await;
    }

    async fn setup_test_repo() -> EntityRepository {
        let db_id = TEST_DB_COUNTER.fetch_add(1, Ordering::SeqCst);
        let config = StorageConfig {
            database: format!("entity_repo_test_{db_id}"),
            ..StorageConfig::default()
        };
        let client = StorageClient::new(config).await.unwrap();

        client.query(ENTITY_SCHEMA).await.unwrap();

        EntityRepository::new(client)
    }

    async fn setup_embedded_test_repo() -> EntityRepository {
        let client = StorageClient::new(StorageConfig {
            backend: StorageBackendKind::ElephantDb,
            ..StorageConfig::default()
        })
        .await
        .unwrap();

        EntityRepository::new(client)
    }

    fn create_test_entity(display_name: &str) -> Entity {
        let id = RecordId::new_v4(TableName::Entity);
        let mut base = BaseFields::new(id, "test_space".to_string(), "test_agent".to_string());
        base.security = Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: vec![],
            handling: vec![],
        };
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;

        Entity::new(base, EntityType::new("person"), display_name.to_string())
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep client, repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_fake_embedding_purge_clears_ramp_name_embeddings_only() {
        use elephant_embeddings::{EmbeddingProvider, FakeEmbeddingProvider};

        let db_id = TEST_DB_COUNTER.fetch_add(1, Ordering::SeqCst);
        let client = StorageClient::new(StorageConfig {
            database: format!("entity_repo_test_{db_id}"),
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        client.query(ENTITY_SCHEMA).await.unwrap();
        let repo = EntityRepository::new(client.clone());
        let ramp = FakeEmbeddingProvider::new("text-embedding-3-large", 1200)
            .embed(&["Ada".to_string()])
            .await
            .unwrap()
            .remove(0);
        let real: Vec<f32> = (0..1200_u16)
            .map(|i| (f32::from(i) * 0.37).sin() * 0.03)
            .collect();
        let fake_entity = repo.create(create_test_entity("Ada")).await.unwrap();
        let real_entity = repo.create(create_test_entity("August")).await.unwrap();
        repo.set_name_embedding(
            "test_space",
            &fake_entity.base.id,
            &ramp,
            "text-embedding-3-large",
            "h1",
        )
        .await
        .unwrap();
        repo.set_name_embedding(
            "test_space",
            &real_entity.base.id,
            &real,
            "text-embedding-3-large",
            "h2",
        )
        .await
        .unwrap();

        let report = crate::fake_embedding_repair::purge_fake_embeddings(&client)
            .await
            .unwrap();
        assert_eq!(report.entity_names_cleared, 1, "{report:?}");

        let mut response = client
            .query("SELECT display_name, name_embedding_model FROM entity ORDER BY display_name")
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = response.take(0).unwrap();
        assert_eq!(rows[0]["display_name"], "Ada");
        assert!(rows[0]
            .get("name_embedding_model")
            .is_none_or(serde_json::Value::is_null));
        assert_eq!(rows[1]["name_embedding_model"], "text-embedding-3-large");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_embedding_candidates_put_unembedded_entities_first() {
        let repo = setup_test_repo().await;
        let mut ids = Vec::new();
        for name in ["A", "B", "C", "D"] {
            ids.push(repo.create(create_test_entity(name)).await.unwrap().base.id);
        }
        // Embed every entity but one; whichever it is, a window of one must
        // pick it, or a cleared embedding past the window is never refilled.
        let missing = ids.pop().unwrap();
        for id in &ids {
            repo.set_name_embedding("test_space", id, &[0.1, 0.2], "m", "h")
                .await
                .unwrap();
        }
        let candidates = repo
            .list_embedding_candidates("test_space", 1)
            .await
            .unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].entity_id, missing);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_create_entity() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("John Doe");

        let created = repo.create(entity.clone()).await.unwrap();

        assert_eq!(created.display_name, "John Doe");
        assert_eq!(created.entity_type, EntityType::new("person"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_get_entity() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("Jane Doe");
        let id = entity.base.id.clone();

        repo.create(entity).await.unwrap();

        let retrieved = repo.get("test_space", &id).await.unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().display_name, "Jane Doe");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_get_nonexistent_entity() {
        let repo = setup_test_repo().await;
        let id = RecordId::new_v4(TableName::Entity);

        let result = repo.get("test_space", &id).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_update_entity() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("Original Name");
        let id = entity.base.id.clone();

        let created = repo.create(entity).await.unwrap();

        let mut updated_entity = created.clone();
        updated_entity.display_name = "Updated Name".to_string();

        let updated = repo
            .update("test_space", &id, updated_entity)
            .await
            .unwrap();
        assert_eq!(updated.display_name, "Updated Name");

        let retrieved = repo.get("test_space", &id).await.unwrap().unwrap();
        assert_eq!(retrieved.display_name, "Updated Name");
    }

    async fn assert_authorized_replacement_checks_each_observed_field(repo: EntityRepository) {
        for field in ["subjects", "subjects_state", "updated_at", "deleted_at"] {
            let mut entity = create_test_entity("Authorized snapshot");
            entity.base.subjects = vec![Link::new(RecordId::new_v4(TableName::Entity))];
            entity.base.subjects_state = SubjectsState::Complete;
            entity.base.updated_at -= chrono::Duration::minutes(1);
            let mut observed = repo.create(entity).await.unwrap();
            let id = observed.base.id.clone();
            if field == "deleted_at" {
                repo.delete("test_space", &id).await.unwrap();
            } else {
                let mut concurrent = observed.clone();
                concurrent.display_name = "Concurrent authorized change".to_string();
                concurrent.base.updated_at += chrono::Duration::seconds(1);
                match field {
                    "subjects" => concurrent
                        .base
                        .subjects
                        .push(Link::new(RecordId::new_v4(TableName::Entity))),
                    "subjects_state" => concurrent.base.subjects_state = SubjectsState::Partial,
                    "updated_at" => {}
                    _ => unreachable!(),
                }
                repo.update("test_space", &id, concurrent).await.unwrap();
            }
            let current = repo
                .get_with_deleted("test_space", &id)
                .await
                .unwrap()
                .unwrap();
            if field == "updated_at" {
                assert_ne!(current.base.updated_at, observed.base.updated_at);
            } else {
                // Isolate each predicate: an incidental timestamp difference
                // must not make a missing subject/lifecycle comparison pass.
                observed.base.updated_at = current.base.updated_at;
            }
            assert_eq!(current.base.security, observed.base.security);
            let mut stale = observed.clone();
            stale.display_name = "Must not overwrite the concurrent change".to_string();
            // Restore is intentionally true so the tombstone test cannot pass
            // merely because an active-only helper excludes deleted rows.
            assert!(
                matches!(
                    repo.replace_authorized(&observed, stale, true).await,
                    Err(StorageError::Conflict(_))
                ),
                "missing observed {field} comparison"
            );
            let after = repo
                .get_with_deleted("test_space", &id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::to_value(&after).unwrap(),
                serde_json::to_value(&current).unwrap(),
                "{field}"
            );
            let mut fresh = current.clone();
            fresh.display_name = "Freshly authorized content".to_string();
            let accepted = repo
                .replace_authorized(&current, fresh, true)
                .await
                .unwrap();
            assert_eq!(accepted.display_name, "Freshly authorized content");
            assert!(accepted.base.deleted_at.is_none());
            assert_eq!(accepted.base.subjects, current.base.subjects);
            assert_eq!(accepted.base.subjects_state, current.base.subjects_state);
        }
    }

    #[tokio::test]
    async fn authorized_replacement_cas_fields_surreal() {
        assert_authorized_replacement_checks_each_observed_field(setup_test_repo().await).await;
    }

    #[tokio::test]
    async fn authorized_replacement_cas_fields_embedded() {
        assert_authorized_replacement_checks_each_observed_field(setup_embedded_test_repo().await)
            .await;
    }

    async fn assert_update_preserves_current_security(repo: EntityRepository) {
        let mut entity = create_test_entity("Protected entity");
        entity.base.security = Security {
            policy_id: "restricted".to_string(),
            level: 2,
            labels: vec!["private".to_string()],
            handling: vec!["no_export".to_string()],
        };
        let created = repo.create(entity).await.unwrap();
        let id = created.base.id.clone();

        let mut unchanged = created.clone();
        unchanged.summary = Some("An ordinary content edit".to_string());
        // The target still owns identity even when a payload supplies another ID.
        unchanged.base.id = RecordId::new_v4(TableName::Entity);
        unchanged.base.space_id = "other_space".to_string();
        let updated = repo
            .update_preserving_security("test_space", &id, unchanged)
            .await
            .unwrap();
        assert_eq!(updated.base.id, id);
        assert_eq!(updated.base.space_id, "test_space");
        assert_eq!(updated.base.security, created.base.security);
        assert_eq!(updated.summary.as_deref(), Some("An ordinary content edit"));

        for field in ["policy", "level_down", "level_up", "labels", "handling"] {
            let mut attempted = updated.clone();
            attempted.summary = Some("Must not be stored".to_string());
            match field {
                "policy" => attempted.base.security.policy_id = "default".to_string(),
                "level_down" => attempted.base.security.level = 0,
                "level_up" => attempted.base.security.level = 3,
                "labels" => attempted.base.security.labels.clear(),
                "handling" => attempted.base.security.handling.clear(),
                _ => unreachable!(),
            }
            assert!(matches!(
                repo.update_preserving_security("test_space", &id, attempted)
                    .await,
                Err(StorageError::Conflict(_))
            ));
            let stored = repo.get("test_space", &id).await.unwrap().unwrap();
            assert_eq!(stored.base.security, updated.base.security);
            assert_eq!(stored.summary, updated.summary);
        }

        // An authorized reader may hold a stale snapshot while trusted
        // maintenance raises the classification. The write must compare with
        // storage at commit time, not with that earlier snapshot.
        let mut reclassified = updated.clone();
        reclassified.base.security.level = 4;
        repo.update("test_space", &id, reclassified.clone())
            .await
            .unwrap();
        assert!(matches!(
            repo.update_preserving_security("test_space", &id, updated)
                .await,
            Err(StorageError::Conflict(_))
        ));
        let stored = repo.get("test_space", &id).await.unwrap().unwrap();
        assert_eq!(stored.base.security, reclassified.base.security);
    }

    #[tokio::test]
    async fn test_update_preserving_security_surreal() {
        assert_update_preserves_current_security(setup_test_repo().await).await;
    }

    #[tokio::test]
    async fn test_update_preserving_security_embedded() {
        assert_update_preserves_current_security(setup_embedded_test_repo().await).await;
    }

    async fn assert_restore_preserves_current_security(repo: EntityRepository) {
        let created = repo
            .create(create_test_entity("Protected deleted entity"))
            .await
            .unwrap();
        let id = created.base.id.clone();
        let mut reclassified = created.clone();
        reclassified.base.security.level = 2;
        repo.update("test_space", &id, reclassified.clone())
            .await
            .unwrap();
        repo.delete("test_space", &id).await.unwrap();

        assert!(matches!(
            repo.restore_and_update_preserving_security("test_space", &id, created)
                .await,
            Err(StorageError::Conflict(_))
        ));
        let deleted = repo
            .get_with_deleted("test_space", &id)
            .await
            .unwrap()
            .unwrap();
        assert!(deleted.base.deleted_at.is_some());
        assert_eq!(deleted.base.security, reclassified.base.security);
        assert_eq!(deleted.display_name, "Protected deleted entity");

        // The active-only API cannot implicitly restore a deleted row.
        assert!(matches!(
            repo.update_preserving_security("test_space", &id, reclassified.clone())
                .await,
            Err(StorageError::Conflict(_))
        ));
        reclassified.display_name = "Restored content".to_string();
        let restored = repo
            .restore_and_update_preserving_security("test_space", &id, reclassified.clone())
            .await
            .unwrap();
        assert!(restored.base.deleted_at.is_none());
        assert_eq!(restored.base.security, reclassified.base.security);
        assert_eq!(restored.display_name, "Restored content");
        assert!(repo.get("test_space", &id).await.unwrap().is_some());

        let absent_id = RecordId::new_v4(TableName::Entity);
        assert!(matches!(
            repo.restore_and_update_preserving_security("test_space", &absent_id, restored)
                .await,
            Err(StorageError::Conflict(_))
        ));
        assert!(repo.get("test_space", &absent_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_restore_and_update_preserving_security_surreal() {
        assert_restore_preserves_current_security(setup_test_repo().await).await;
    }

    #[tokio::test]
    async fn test_restore_and_update_preserving_security_embedded() {
        assert_restore_preserves_current_security(setup_embedded_test_repo().await).await;
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_soft_delete_entity() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("To Delete");
        let id = entity.base.id.clone();

        repo.create(entity).await.unwrap();
        repo.delete("test_space", &id).await.unwrap();

        let result = repo.get("test_space", &id).await.unwrap();
        assert!(result.is_none());

        let deleted = repo.get_with_deleted("test_space", &id).await.unwrap();
        assert!(deleted.is_some());
        assert!(deleted.unwrap().base.deleted_at.is_some());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_restore_entity() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("To Restore");
        let id = entity.base.id.clone();

        repo.create(entity).await.unwrap();
        repo.delete("test_space", &id).await.unwrap();

        assert!(repo.get("test_space", &id).await.unwrap().is_none());

        let restored = repo.restore("test_space", &id).await.unwrap();
        assert!(restored.base.deleted_at.is_none());

        let retrieved = repo.get("test_space", &id).await.unwrap();
        assert!(retrieved.is_some());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_list_entities() {
        let repo = setup_test_repo().await;

        for i in 0..5 {
            let entity = create_test_entity(&format!("Entity {i}"));
            repo.create(entity).await.unwrap();
        }

        let entities = repo.list("test_space", 10, None).await.unwrap();
        assert_eq!(entities.len(), 5);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_search_by_space_id() {
        let repo = setup_test_repo().await;

        let mut entity1 = create_test_entity("Entity 1");
        entity1.base.space_id = "space_a".to_string();
        repo.create(entity1).await.unwrap();

        let mut entity2 = create_test_entity("Entity 2");
        entity2.base.space_id = "space_b".to_string();
        repo.create(entity2).await.unwrap();

        let criteria = SearchCriteria::new().with_space_id("space_a");
        let result = repo.search(&criteria).await.unwrap();

        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].base.space_id, "space_a");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_search_by_query() {
        let repo = setup_test_repo().await;

        repo.create(create_test_entity("Alice Smith"))
            .await
            .unwrap();
        repo.create(create_test_entity("Bob Jones")).await.unwrap();
        repo.create(create_test_entity("Alice Johnson"))
            .await
            .unwrap();

        let criteria = SearchCriteria::new()
            .with_space_id("test_space")
            .with_query("Alice");
        let result = repo.search(&criteria).await.unwrap();

        assert_eq!(result.results.len(), 2);
        assert!(result
            .results
            .iter()
            .all(|e| e.display_name.contains("Alice")));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_source_inventory_wrapper_entities_are_hidden_by_default() {
        let repo = setup_test_repo().await;

        repo.create(create_test_entity("Source document Ada Example"))
            .await
            .unwrap();
        repo.create(create_test_entity("Ada Example"))
            .await
            .unwrap();

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("Ada Example"),
            )
            .await
            .unwrap();

        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].display_name, "Ada Example");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_list_paginates_past_source_inventory_rows() {
        let repo = setup_test_repo().await;
        for index in 0..501_u128 {
            let mut entity = create_test_entity(&format!("Source document {index:03}"));
            entity.base.id = RecordId::new(TableName::Entity, uuid::Uuid::from_u128(index + 1));
            repo.create(entity).await.expect("source inventory entity");
        }
        for index in 0..2_u128 {
            let mut entity = create_test_entity(&format!("Household topic {index}"));
            entity.base.id =
                RecordId::new(TableName::Entity, uuid::Uuid::from_u128(u128::MAX - index));
            repo.create(entity).await.expect("semantic entity");
        }

        let listed = repo.list("test_space", 2, None).await.expect("list");
        assert_eq!(listed.len(), 2);
        assert!(listed
            .iter()
            .all(|entity| entity.display_name.starts_with("Household topic")));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_search_by_alias_and_identity_keys() {
        let repo = setup_test_repo().await;

        let mut entity = create_test_entity("alex@example.test");
        entity.aliases = vec!["Alex Example".to_string()];
        entity.identity_keys = vec![
            "alex".to_string(),
            "alex example".to_string(),
            "alex@example.test".to_string(),
        ];
        repo.create(entity).await.unwrap();
        repo.create(create_test_entity("Riley Example"))
            .await
            .unwrap();

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("Alex Example"),
            )
            .await
            .unwrap();

        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].display_name, "alex@example.test");

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("alex@example.test"),
            )
            .await
            .unwrap();

        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].display_name, "alex@example.test");
    }

    async fn seed_attribution_entities(repo: &EntityRepository) {
        let mut entity_a = create_test_entity("Protectee A Contact");
        entity_a.metadata = serde_json::json!({ "angel_protectees": ["a"] });
        repo.create(entity_a).await.unwrap();

        let mut entity_b = create_test_entity("Protectee B Contact");
        entity_b.metadata = serde_json::json!({ "angel_protectees": ["b"] });
        repo.create(entity_b).await.unwrap();

        repo.create(create_test_entity("Family Contact"))
            .await
            .unwrap();
    }

    async fn assert_attributed_search(repo: &EntityRepository) {
        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_attributed_to("a"),
            )
            .await
            .unwrap();

        assert_eq!(result.results.len(), 2);
        assert_eq!(result.total, 2);
        let names: Vec<&str> = result
            .results
            .iter()
            .map(|entity| entity.display_name.as_str())
            .collect();
        assert!(names.contains(&"Protectee A Contact"));
        assert!(names.contains(&"Family Contact"));

        // Count/total stay consistent when paginating through the filter.
        let first_page = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_attributed_to("a")
                    .with_limit(1),
            )
            .await
            .unwrap();
        assert_eq!(first_page.results.len(), 1);
        assert_eq!(first_page.total, 2);
        assert!(first_page.has_more);

        let second_page = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_attributed_to("a")
                    .with_limit(1)
                    .with_cursor(first_page.cursor.unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(second_page.results.len(), 1);
        assert!(!second_page.has_more);

        let mut paged_names = vec![
            first_page.results[0].display_name.clone(),
            second_page.results[0].display_name.clone(),
        ];
        paged_names.sort();
        assert_eq!(
            paged_names,
            vec![
                "Family Contact".to_string(),
                "Protectee A Contact".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn test_search_attributed_to_includes_unattributed() {
        let repo = setup_test_repo().await;
        seed_attribution_entities(&repo).await;
        assert_attributed_search(&repo).await;
    }

    #[tokio::test]
    async fn test_embedded_search_attributed_to_includes_unattributed() {
        let repo = setup_embedded_test_repo().await;
        seed_attribution_entities(&repo).await;
        assert_attributed_search(&repo).await;
    }

    async fn assert_set_angel_protectees_replaces_and_clears(repo: &EntityRepository) {
        let mut entity = create_test_entity("Attributed Contact");
        entity.metadata =
            serde_json::json!({ "angel_protectees": ["child-a", "child-b"], "note": "keep" });
        let entity_id = entity.base.id.clone();
        repo.create(entity).await.unwrap();

        // Replace, not union: child-b must be gone afterwards.
        repo.set_angel_protectees("test_space", &entity_id, Some(&["child-a".to_string()]))
            .await
            .unwrap();
        let updated = repo
            .get("test_space", &entity_id)
            .await
            .unwrap()
            .expect("entity exists");
        assert_eq!(
            updated.metadata["angel_protectees"],
            serde_json::json!(["child-a"])
        );
        assert_eq!(updated.metadata["note"], serde_json::json!("keep"));

        // `None` removes the key entirely (family-wide semantics): the entity
        // must be visible again through any attributed_to filter.
        repo.set_angel_protectees("test_space", &entity_id, None)
            .await
            .unwrap();
        let cleared = repo
            .get("test_space", &entity_id)
            .await
            .unwrap()
            .expect("entity exists");
        assert!(
            cleared.metadata.get("angel_protectees").is_none(),
            "angel_protectees key should be removed, got: {}",
            cleared.metadata
        );
        assert_eq!(cleared.metadata["note"], serde_json::json!("keep"));

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_attributed_to("child-b"),
            )
            .await
            .unwrap();
        assert!(result
            .results
            .iter()
            .any(|entity| entity.display_name == "Attributed Contact"));
    }

    #[tokio::test]
    async fn test_set_angel_protectees_replaces_and_clears() {
        let repo = setup_test_repo().await;
        assert_set_angel_protectees_replaces_and_clears(&repo).await;
    }

    #[tokio::test]
    async fn test_embedded_set_angel_protectees_replaces_and_clears() {
        let repo = setup_embedded_test_repo().await;
        assert_set_angel_protectees_replaces_and_clears(&repo).await;
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_find_by_identity_key_all_returns_all_matches() {
        let repo = setup_test_repo().await;

        let mut first = create_test_entity("Acme");
        first.identity_keys = vec!["acme".to_string()];
        let first_id = first.base.id.clone();
        repo.create(first).await.unwrap();

        let mut second = create_test_entity("Acme Corp");
        second.identity_keys = vec!["acme".to_string(), "acme corp".to_string()];
        let second_id = second.base.id.clone();
        repo.create(second).await.unwrap();

        let mut unrelated = create_test_entity("Globex");
        unrelated.identity_keys = vec!["globex".to_string()];
        repo.create(unrelated).await.unwrap();

        let mut deleted = create_test_entity("Acme Old");
        deleted.identity_keys = vec!["acme".to_string()];
        let deleted_id = deleted.base.id.clone();
        repo.create(deleted).await.unwrap();
        repo.delete("test_space", &deleted_id).await.unwrap();

        let mut other_space = create_test_entity("Acme Elsewhere");
        other_space.base.space_id = "other_space".to_string();
        other_space.identity_keys = vec!["acme".to_string()];
        repo.create(other_space).await.unwrap();

        let matches = repo
            .find_by_identity_key_all("test_space", "acme")
            .await
            .unwrap();

        assert_eq!(matches.len(), 2);
        let mut ids: Vec<_> = matches
            .iter()
            .map(|entity| entity.base.id.to_string())
            .collect();
        ids.sort();
        let mut expected = vec![first_id.to_string(), second_id.to_string()];
        expected.sort();
        assert_eq!(ids, expected);

        let single = repo
            .find_by_identity_key("test_space", "acme")
            .await
            .unwrap();
        assert!(single.is_some());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_embedded_find_by_identity_key_all_returns_all_matches() {
        let repo = setup_embedded_test_repo().await;

        let mut first = create_test_entity("Acme");
        first.identity_keys = vec!["acme".to_string()];
        repo.create(first).await.unwrap();

        let mut second = create_test_entity("Acme Corp");
        second.identity_keys = vec!["acme".to_string()];
        repo.create(second).await.unwrap();

        let mut merged = create_test_entity("Acme Merged");
        merged.identity_keys = vec!["acme".to_string()];
        merged.status = EntityStatus::Merged;
        repo.create(merged).await.unwrap();

        let matches = repo
            .find_by_identity_key_all("test_space", "acme")
            .await
            .unwrap();
        assert_eq!(matches.len(), 2);
        assert!(matches
            .iter()
            .all(|entity| entity.status != EntityStatus::Merged));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_embedded_search_ranks_alias_and_identity_keys_before_shell_names() {
        let repo = setup_embedded_test_repo().await;

        let mut canonical = create_test_entity("alex@example.test");
        canonical.aliases = vec![
            "Alex".to_string(),
            "Alex Example".to_string(),
            "alexex".to_string(),
        ];
        canonical.identity_keys = vec![
            "email:alex@example.test".to_string(),
            "person:alex-example".to_string(),
        ];
        repo.create(canonical).await.unwrap();

        repo.create(create_test_entity("Alex")).await.unwrap();

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("Alex"),
            )
            .await
            .unwrap();

        assert_eq!(result.results.len(), 2);
        assert_eq!(result.results[0].display_name, "alex@example.test");
        assert_eq!(result.results[1].display_name, "Alex");

        let full_name_result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("Alex Example"),
            )
            .await
            .unwrap();

        assert_eq!(full_name_result.results.len(), 1);
        assert_eq!(
            full_name_result.results[0].display_name,
            "alex@example.test"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_search_zero_limit_has_no_cursor() {
        let repo = setup_test_repo().await;

        repo.create(create_test_entity("Alice Smith"))
            .await
            .unwrap();
        repo.create(create_test_entity("Alice Johnson"))
            .await
            .unwrap();

        let result = repo
            .search(
                &SearchCriteria::new()
                    .with_space_id("test_space")
                    .with_query("Alice")
                    .with_limit(0),
            )
            .await
            .unwrap();

        assert!(result.results.is_empty());
        assert!(!result.has_more);
        assert!(result.cursor.is_none());
        assert_eq!(result.total, 2);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_hard_delete() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("To Hard Delete");
        let id = entity.base.id.clone();

        repo.create(entity).await.unwrap();
        repo.hard_delete("test_space", &id).await.unwrap();

        let result = repo.get_with_deleted("test_space", &id).await.unwrap();
        assert!(result.is_none());
    }

    /// Record access keeps the table scan's answers: the space filter, the
    /// table check, missing rows and soft-deleted rows behave as before.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture clients and guards alive through assertions and scope teardown."
    )]
    async fn get_with_deleted_by_record_access_keeps_space_table_and_missing_checks() {
        let repo = setup_test_repo().await;
        let entity = create_test_entity("Record Access");
        let id = entity.base.id.clone();
        repo.create(entity).await.unwrap();

        assert!(repo
            .get_with_deleted("test_space", &id)
            .await
            .unwrap()
            .is_some());
        assert!(repo
            .get_with_deleted("other_space", &id)
            .await
            .unwrap()
            .is_none());
        let missing = RecordId::new_v4(TableName::Entity);
        assert!(repo
            .get_with_deleted("test_space", &missing)
            .await
            .unwrap()
            .is_none());

        // The same key in another table is not an entity.
        let foreign = RecordId::new(TableName::Rel, id.id());
        repo.backend
            .query_bind(
                "CREATE $id SET space_id = 'test_space'",
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(&foreign) },
            )
            .await
            .unwrap();
        assert!(repo
            .get_with_deleted("test_space", &foreign)
            .await
            .unwrap()
            .is_none());

        repo.delete("test_space", &id).await.unwrap();
        let tombstone = repo
            .get_with_deleted("test_space", &id)
            .await
            .unwrap()
            .unwrap();
        assert!(tombstone.base.deleted_at.is_some());
        assert!(repo
            .get_with_deleted("other_space", &id)
            .await
            .unwrap()
            .is_none());
    }

    async fn assert_name_embedding_roundtrip(repo: &EntityRepository) {
        let entity = create_test_entity("Riley Kim");
        let id = entity.base.id.clone();
        repo.create(entity).await.unwrap();

        repo.set_name_embedding("test_space", &id, &[1.0, 0.0, 0.0], "test-model", "hash-1")
            .await
            .unwrap();

        // A same-direction query vector ranks the entity first.
        let hits = repo
            .vector_search_entities("test_space", &[1.0, 0.0, 0.0], 5)
            .await
            .unwrap();
        assert_eq!(
            hits.first().map(|hit| hit.entity_id.clone()),
            Some(id.clone())
        );
        assert!(
            hits[0].score > 0.99,
            "cosine of identical vectors: {hits:?}"
        );

        // Candidates surface stored model + hash for staleness checks.
        let candidates = repo
            .list_embedding_candidates("test_space", 10)
            .await
            .unwrap();
        let candidate = candidates
            .iter()
            .find(|candidate| candidate.entity_id == id)
            .expect("embedding candidate");
        assert_eq!(candidate.embedding_model.as_deref(), Some("test-model"));
        assert_eq!(candidate.embedding_text_hash.as_deref(), Some("hash-1"));
        assert_eq!(candidate.embedding_dims, Some(3));

        // Mismatched query dimensions must not error the search — rows are
        // guarded out instead (mixed dims occur right after a model change).
        let hits = repo
            .vector_search_entities("test_space", &[1.0, 0.0, 0.0, 0.0], 5)
            .await
            .unwrap();
        assert!(hits.is_empty(), "mismatched dims are filtered: {hits:?}");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_get_many_batches_in_requested_order() {
        let repo = setup_test_repo().await;
        let mut ids = Vec::new();
        for name in ["First", "Second", "Third"] {
            let entity = create_test_entity(name);
            ids.push(entity.base.id.clone());
            repo.create(entity).await.unwrap();
        }
        repo.delete("test_space", &ids[1]).await.unwrap();
        let missing = RecordId::new_v4(TableName::Entity);

        let requested = vec![
            ids[2].clone(),
            missing,
            ids[1].clone(),
            ids[0].clone(),
            ids[2].clone(),
        ];
        let live: Vec<RecordId> = repo
            .get_many("test_space", &requested, false)
            .await
            .unwrap()
            .into_iter()
            .map(|entity| entity.base.id)
            .collect();
        assert_eq!(live, vec![ids[2].clone(), ids[0].clone(), ids[2].clone()]);

        let all: Vec<RecordId> = repo
            .get_many("test_space", &requested, true)
            .await
            .unwrap()
            .into_iter()
            .map(|entity| entity.base.id)
            .collect();
        assert_eq!(
            all,
            vec![
                ids[2].clone(),
                ids[1].clone(),
                ids[0].clone(),
                ids[2].clone()
            ]
        );
        assert!(repo
            .get_many("other_space", &ids, true)
            .await
            .unwrap()
            .is_empty());
        assert!(repo
            .get_many("test_space", &[], false)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_cached_vector_search_matches_exact_ranking() {
        let repo = setup_test_repo().await;
        let vectors: [(&str, [f32; 3]); 4] = [
            ("Near", [1.0, 0.1, 0.0]),
            ("Middle", [0.6, 0.6, 0.1]),
            ("Far", [0.0, 0.2, 1.0]),
            ("Opposite", [-1.0, 0.0, 0.0]),
        ];
        for (name, vector) in vectors {
            let entity = create_test_entity(name);
            let id = entity.base.id.clone();
            repo.create(entity).await.unwrap();
            repo.set_name_embedding("test_space", &id, &vector, "m", name)
                .await
                .unwrap();
        }
        let deleted = create_test_entity("Deleted");
        let deleted_id = deleted.base.id.clone();
        repo.create(deleted).await.unwrap();
        repo.set_name_embedding("test_space", &deleted_id, &[1.0, 0.0, 0.0], "m", "d")
            .await
            .unwrap();
        repo.delete("test_space", &deleted_id).await.unwrap();

        let query = [1.0, 0.0, 0.0];
        let exact = repo
            .vector_search_entities("test_space", &query, 3)
            .await
            .unwrap();
        let cache = EntityVectorCache::new();
        let cached = repo
            .vector_search_entities_cached(&cache, "test_space", &query, 3)
            .await
            .unwrap();

        let ids = |hits: &[EntitySearchHit]| {
            hits.iter()
                .map(|hit| hit.entity_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&cached), ids(&exact));
        assert!(!ids(&cached).contains(&deleted_id));
        for (cached_hit, exact_hit) in cached.iter().zip(&exact) {
            assert!((cached_hit.score - exact_hit.score).abs() < 1e-4);
        }

        // Other dimensions are filtered out, as on the exact path.
        let other_dims = repo
            .vector_search_entities_cached(&cache, "test_space", &[1.0, 0.0, 0.0, 0.0], 3)
            .await
            .unwrap();
        assert!(other_dims.is_empty());
    }

    #[tokio::test]
    async fn test_name_embedding_roundtrip() {
        let repo = setup_test_repo().await;
        assert_name_embedding_roundtrip(&repo).await;
    }

    #[tokio::test]
    async fn test_embedded_name_embedding_roundtrip() {
        let repo = setup_embedded_test_repo().await;
        assert_name_embedding_roundtrip(&repo).await;
    }

    /// Guarded restore acts only on the snapshot the caller was authorized on.
    async fn assert_restore_guarded_lifecycle(
        repo: &EntityRepository,
        space: &str,
        record: Entity,
    ) {
        let id = record.base.id.clone();
        repo.create(record).await.unwrap();

        // A fresh tombstone snapshot restores.
        repo.delete(space, &id).await.unwrap();
        let tombstone = repo.get_with_deleted(space, &id).await.unwrap().unwrap();
        let restored = repo.restore_guarded(space, &id, &tombstone).await.unwrap();
        assert!(restored.base.deleted_at.is_none());

        // Tombstone ABA: snapshot D1, restored and deleted again as D2; the
        // stale restore from D1 conflicts and the row stays deleted.
        repo.delete(space, &id).await.unwrap();
        let tombstone_d1 = repo.get_with_deleted(space, &id).await.unwrap().unwrap();
        repo.restore(space, &id).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        repo.delete(space, &id).await.unwrap();
        let result = repo.restore_guarded(space, &id, &tombstone_d1).await;
        assert!(
            matches!(result, Err(StorageError::Conflict(_))),
            "{result:?}"
        );
        assert!(repo.get(space, &id).await.unwrap().is_none());

        // Another space never matches.
        let tombstone_d2 = repo.get_with_deleted(space, &id).await.unwrap().unwrap();
        let result = repo
            .restore_guarded("other_space", &id, &tombstone_d2)
            .await;
        assert!(
            matches!(result, Err(StorageError::Conflict(_))),
            "{result:?}"
        );

        // Reclassified after an active snapshot: the guarded restore conflicts
        // and the stricter row is untouched.
        repo.restore(space, &id).await.unwrap();
        let snapshot = repo.get_with_deleted(space, &id).await.unwrap().unwrap();
        let mut stricter = snapshot.clone();
        stricter.base.security.level = 5;
        repo.update(space, &id, stricter).await.unwrap();
        let result = repo.restore_guarded(space, &id, &snapshot).await;
        assert!(
            matches!(result, Err(StorageError::Conflict(_))),
            "{result:?}"
        );
        let current = repo.get(space, &id).await.unwrap().expect("active");
        assert_eq!(current.base.security.level, 5);
    }

    #[tokio::test]
    async fn test_restore_guarded_lifecycle_surreal() {
        let repo = setup_test_repo().await;
        assert_restore_guarded_lifecycle(&repo, "test_space", create_test_entity("Guarded")).await;
    }

    #[tokio::test]
    async fn test_restore_guarded_lifecycle_embedded() {
        let repo = setup_embedded_test_repo().await;
        assert_restore_guarded_lifecycle(&repo, "test_space", create_test_entity("Guarded")).await;
    }
}
