//! R-B07 (review, RED by design): retention must not hard-delete a tombstoned
//! entity that an imported snapshot event still names as a participant. The
//! snapshot read admits the tombstone; a purged participant hides the event.
//! Synthetic rows only.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use super::*;
use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::historical_adoption::{
    snapshot_graph_row, HistoricalAdoptionInput, HistoricalAdoptionRepository,
    HistoricalSnapshotGraphGroup,
};
use elephant_storage::read_eligibility::ReadEligibility;
use elephant_storage::{EntityRepository, EventRepository, Repository, SourceRepository};
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::base::BaseFields;
use elephant_types::records::entity::EntityType;
use elephant_types::records::{Event, Source, SourceType, SpaceConfig};
use elephant_types::{Link, RecordId, TableName};
use std::collections::BTreeMap;

const SPACE: &str = "retention-review";

fn config() -> SpaceConfig {
    config_for(SPACE)
}

/// A space configuration with a (never called) embedding provider.
pub(super) fn config_for(space: &str) -> SpaceConfig {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::SpaceConfig),
        space.into(),
        "fixture".into(),
    );
    base.security.policy_id = "default".into();
    SpaceConfig {
        base,
        embedding_provider: "openai".into(),
        embedding_model: "fixture".into(),
        embedding_dims: 3,
        purpose: None,
        skill: None,
        processing: Some(SpaceProcessingConfig {
            generation: 1,
            index_generation: 0,
            policy_id: "default".into(),
            connections: BTreeMap::from([(
                "fixture".into(),
                ProviderConnection {
                    id: "fixture".into(),
                    provider: "openai".into(),
                    account_id: "unused".into(),
                    endpoint: "https://example.test/v1".into(),
                    credential_ref: Some("UNUSED".into()),
                    credential_generation: 1,
                    revoked: false,
                },
            )]),
            profiles: BTreeMap::from([(
                "embedding".into(),
                ModelProfile {
                    id: "embedding".into(),
                    connection_id: "fixture".into(),
                    model: "fixture".into(),
                    model_version: "fixture-v1".into(),
                    dimensions: Some(3),
                    preprocessing: "text-full-v2".into(),
                    summary: None,
                },
            )]),
            bindings: [
                ModelOperation::DocumentEmbedding,
                ModelOperation::QueryEmbedding,
                ModelOperation::ReindexEmbedding,
            ]
            .into_iter()
            .map(|op| {
                (
                    op,
                    OperationBinding {
                        id: format!("{op:?}"),
                        profile_id: "embedding".into(),
                        revoked: false,
                    },
                )
            })
            .collect(),
            active_embedding_profile_id: Some("embedding".into()),
            pending_reindex: None,
            completed_embedding_reindex: None,
        }),
    }
}

/// An imported snapshot event naming a live entity and an entity tombstoned
/// `tombstoned_days` ago (as hygiene label retirement or a retraction leaves it),
/// an equally old tombstone that no event names, and a live relationship
/// whose endpoint is an equally old tombstone.
async fn tombstoned_participant(
    embedded: bool,
    tombstoned_days: i64,
) -> (StorageClient, Event, RecordId, RecordId, Rel, RecordId) {
    let journal = std::env::temp_dir().join(format!("retention-review-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&journal).unwrap();
    let storage = StorageClient::new_with_durability(
        elephant_storage::StorageConfig {
            backend: if embedded {
                elephant_storage::StorageBackendKind::ElephantDb
            } else {
                elephant_storage::StorageBackendKind::SurrealDb
            },
            url: "mem://".into(),
            ..Default::default()
        },
        None,
        Some(journal.join("journal")),
    )
    .await
    .expect("storage");
    let snapshot = "b".repeat(64);
    let (event, participant, unnamed, rel, endpoint) = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                elephant_migrations::apply_schema(&exclusive)
                    .await
                    .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, config())
                .await?;
            let base =
                |table| BaseFields::new(RecordId::new_v4(table), SPACE.into(), "original".into());
            let entities = EntityRepository::new(exclusive.clone());
            let live = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Live peer".into(),
                ))
                .await?;
            let mut tomb = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Retired participant".into(),
                ))
                .await?;
            let mut unnamed = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Retired, named by nothing".into(),
                ))
                .await?;
            unnamed.base.deleted_at = Some(Utc::now() - chrono::Duration::days(tombstoned_days));
            let unnamed = entities
                .update(SPACE, &unnamed.base.id.clone(), unnamed)
                .await?;
            let mut endpoint = entities
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Retired relationship endpoint".into(),
                ))
                .await?;
            let rel = elephant_storage::RelRepository::new(exclusive.clone())
                .create(Rel {
                    base: base(TableName::Rel),
                    subject: Link::new(endpoint.base.id.clone()),
                    object: Link::new(live.base.id.clone()),
                    rel_type: "knows".into(),
                    status: elephant_types::records::rel::ClaimStatus::default(),
                    confidence: 0.5,
                    validity_window: None,
                    evidence: vec![],
                    temporal_audit: None,
                })
                .await?;
            endpoint.base.deleted_at = Some(Utc::now() - chrono::Duration::days(tombstoned_days));
            let endpoint = entities
                .update(SPACE, &endpoint.base.id.clone(), endpoint)
                .await?;
            let source = Repository::create(
                &SourceRepository::new(exclusive.clone()),
                Source::new(
                    base(TableName::Source),
                    SourceType::Manual,
                    "original".into(),
                ),
            )
            .await?;
            let mut event = Event::new(
                base(TableName::Event),
                "Imported event",
                vec![],
                vec![Link::new(source.base.id.clone())],
            )
            .unwrap();
            event.base.subjects = vec![
                Link::new(tomb.base.id.clone()),
                Link::new(live.base.id.clone()),
            ];
            let event = EventRepository::new(exclusive.clone())
                .create(event)
                .await?;
            tomb.base.deleted_at = Some(Utc::now() - chrono::Duration::days(tombstoned_days));
            let tomb = entities.update(SPACE, &tomb.base.id.clone(), tomb).await?;
            let row =
                snapshot_graph_row(CanonicalRecord::Event(Box::new(event.clone())), "default")?;
            let group = HistoricalSnapshotGraphGroup::from_rows(BTreeMap::from([(
                event.base.id.clone(),
                row.original_row_sha256.clone(),
            )]))?;
            let empty = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(b""));
            let authority = HistoricalAdoptionRepository::new(exclusive.clone())
                .prepare_authority(HistoricalAdoptionInput {
                    source_space_id: "default".into(),
                    space_id: SPACE.into(),
                    snapshot_sha256: snapshot,
                    idmap_sha256: "c".repeat(64),
                    documents_sha256: empty.clone(),
                    groups_sha256: empty,
                    plan_id: "d".repeat(64),
                    groups: vec![],
                    snapshot_groups: vec![group],
                    quote_conversion: None,
                })?;
            Box::pin(authority.adopt_snapshot_graph(vec![row])).await?;
            Ok((event, tomb.base.id, unnamed.base.id, rel, endpoint.base.id))
        })
        .await
        .expect("snapshot import");
    (storage, event, participant, unnamed, rel, endpoint)
}

/// Whether the row (live or tombstoned) still exists.
async fn stored(storage: &StorageClient, id: &RecordId) -> bool {
    !EntityRepository::new(storage.clone())
        .get_many(SPACE, std::slice::from_ref(id), true)
        .await
        .expect("entity read")
        .is_empty()
}

async fn readable(storage: &StorageClient, event: &Event) -> bool {
    Box::pin(ReadEligibility::new(storage.clone()).project(event.clone(), &|_| true))
        .await
        .expect("project")
        .is_some()
}

#[tokio::test]
async fn review_b07_retention_keeps_a_tombstoned_snapshot_participant() {
    // Both backends run before the verdict, so the report names each one.
    let mut failures = Vec::new();
    for embedded in [true, false] {
        let (storage, event, participant, unnamed, rel, endpoint) =
            tombstoned_participant(embedded, 40).await;
        assert!(
            stored(&storage, &participant).await
                && stored(&storage, &unnamed).await
                && stored(&storage, &endpoint).await
        );
        let rels = elephant_storage::RelRepository::new(storage.clone());
        assert!(rels.get(SPACE, &rel.base.id).await.unwrap().is_some());
        assert!(
            readable(&storage, &event).await,
            "R-B07 (embedded={embedded}) precondition: the snapshot event reads with its tombstoned participant"
        );
        let worker = RetentionWorker::new(storage.clone(), Duration::from_secs(30 * 24 * 3600));
        let result = worker.process_cleanup().await.expect("retention pass");
        if !readable(&storage, &event).await {
            failures.push(format!(
                "embedded={embedded}: a retention pass ({} rows deleted) made an imported snapshot event unreadable by purging its tombstoned participant",
                result.total_deleted
            ));
        }
        // The participant itself is kept (the read side would also degrade
        // to "missing", so readability alone does not prove retention kept it).
        if !stored(&storage, &participant).await {
            failures.push(format!(
                "embedded={embedded}: retention purged a tombstoned participant a live event names"
            ));
        }
        // A live relationship keeps its tombstoned endpoint (on SurrealDB a
        // purged node takes its relationship edges with it).
        if !stored(&storage, &endpoint).await
            || rels.get(SPACE, &rel.base.id).await.unwrap().is_none()
        {
            failures.push(format!(
                "embedded={embedded}: retention purged a live relationship's tombstoned endpoint; endpoint_stored={} rel_stored={}",
                stored(&storage, &endpoint).await,
                rels.get(SPACE, &rel.base.id).await.unwrap().is_some()
            ));
        }
        // Retention still purges what nothing live references, and counts it.
        if stored(&storage, &unnamed).await || result.total_deleted != 1 {
            failures.push(format!(
                "embedded={embedded}: the unnamed tombstone must be purged and counted alone; stored={} participant_stored={} total_deleted={}",
                stored(&storage, &unnamed).await,
                stored(&storage, &participant).await,
                result.total_deleted
            ));
        }
    }
    assert!(failures.is_empty(), "R-B07: {failures:#?}");
}
