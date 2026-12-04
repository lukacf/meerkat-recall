//! Focused successor controls; fixture helpers are reused, closed tests are not invoked.
use super::*;
use crate::historical_adoption::{HistoricalSnapshotGraphGroup, HistoricalSnapshotGraphRow};
use crate::read_eligibility::ReadEligibility;
use elephant_types::records::{Event, Source, SourceType};

fn participant_rows() -> (Entity, Entity, Event, Source) {
    let base = |table| {
        BaseFields::new(
            RecordId::new_v4(table),
            "history-test".into(),
            "original".into(),
        )
    };
    let live = Entity::new(
        base(TableName::Entity),
        EntityType::new("person"),
        "Live peer".into(),
    );
    let mut tomb = Entity::new(
        base(TableName::Entity),
        EntityType::new("person"),
        "DO_NOT_EXPOSE_NAME".into(),
    );
    tomb.metadata = serde_json::json!({"private":"DO_NOT_EXPOSE_METADATA","name_embedding":[-0.0,0.5],"name_embedding_model":"original","name_embedding_text_hash":"original"});
    let source = Source::new(
        base(TableName::Source),
        SourceType::Manual,
        "original".into(),
    );
    let mut event = Event::new(
        base(TableName::Event),
        "Original",
        vec![],
        vec![Link::new(source.base.id.clone())],
    )
    .unwrap();
    event.base.subjects = vec![
        Link::new(tomb.base.id.clone()),
        Link::new(live.base.id.clone()),
        Link::new(tomb.base.id.clone()),
    ];
    (live, tomb, event, source)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn tombstone_fixture(embedded: bool) -> (Fixture, Entity, Event) {
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            database: format!("tombstone_{}", uuid::Uuid::new_v4().simple()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    let (receipt, live, tomb, event) = storage
        .with_transfer_barrier(&"b".repeat(64), move |exclusive| async move {
            if !embedded {
                for sql in [
                    include_str!("../../migrations/sql/031_source_publication.surql"),
                    include_str!("../../migrations/sql/033_space_processing.surql"),
                    include_str!("../../migrations/sql/034_storage_durability.surql"),
                    include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
                    include_str!(
                        "../../migrations/sql/037_source_publication_manifest_history.surql"
                    ),
                    include_str!("../../migrations/sql/038_source_index_visibility.surql"),
                    include_str!("../../migrations/sql/039_private_reference_fence.surql"),
                    include_str!("../../migrations/sql/043_native_read_fence.surql"),
                    include_str!("../../migrations/sql/044_source_head_semantic_epoch.surql"),
                    include_str!("../../migrations/sql/045_canonical_read_semantic_epoch.surql"),
                    include_str!("../../migrations/sql/046_source_support_index_fence.surql"),
                    include_str!("../../migrations/sql/047_historical_node_revision_lookup.surql"),
                    include_str!("../../migrations/sql/048_historical_coverage_visibility.surql"),
                ] {
                    exclusive.query_checked(sql).await?;
                }
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&"b".repeat(64), config())
                .await?;
            let (live, mut tomb, event, source) = participant_rows();
            let entities = crate::EntityRepository::new(exclusive.clone());
            entities.create(live.clone()).await?;
            entities.create(tomb.clone()).await?;
            crate::SourceRepository::new(exclusive.clone())
                .create(source)
                .await?;
            crate::EventRepository::new(exclusive.clone())
                .create(event.clone())
                .await?;
            tomb.base.deleted_at = Some(Utc::now());
            tomb = entities
                .update("history-test", &tomb.base.id.clone(), tomb)
                .await?;
            let raw = serde_json::to_value(&event).unwrap();
            let row = HistoricalSnapshotGraphRow {
                record: CanonicalRecord::Event(Box::new(event.clone())),
                original_row_sha256: canonical_hash(&raw),
                original_row: raw,
            };
            let group = HistoricalSnapshotGraphGroup::from_rows(BTreeMap::from([(
                event.base.id.clone(),
                row.original_row_sha256.clone(),
            )]))?;
            let input = HistoricalAdoptionInput {
                source_space_id: "history-test".into(),
                space_id: "history-test".into(),
                snapshot_sha256: "b".repeat(64),
                idmap_sha256: "c".repeat(64),
                plan_id: "d".repeat(64),
                documents_sha256: digest(b""),
                groups_sha256: digest(b""),
                groups: vec![],
                snapshot_groups: vec![group],
                quote_conversion: None,
            };
            let authority =
                HistoricalAdoptionRepository::new(exclusive.clone()).prepare_authority(input)?;
            let committed = Box::pin(authority.adopt_snapshot_graph(vec![row])).await?;
            assert!(SourcePublicationRepository::new(exclusive.clone())
                .support_for_record("history-test", &tomb.base.id)
                .await?
                .is_empty());
            Ok((committed.receipt, live, tomb, event))
        })
        .await
        .unwrap();
    let publication = PublicationFence {
        source_id: receipt.source_id.clone(),
        generation: receipt.operation.source_generation.clone(),
        revision_id: receipt.accepted_revision.clone(),
        operation_id: receipt.operation.operation_id.clone(),
    };
    (
        Fixture {
            storage,
            _directory: directory,
            receipt,
            publication,
            nodes: vec![],
            entity: live,
            referenced: None,
            shared_snapshot: None,
            second_receipt: None,
        },
        tomb,
        event,
    )
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn retained_tombstone_snapshot_read_coverage_and_exact_dependency_cas() {
    for embedded in [true, false] {
        let (f, tomb, event) = tombstone_fixture(embedded).await;
        let manifest = SourcePublicationManifestRepository::new(f.storage.clone())
            .get("history-test", &f.publication)
            .await
            .unwrap()
            .unwrap();
        let proof = manifest.historical_adoption.as_ref().unwrap();
        assert!(!proof.graph_fingerprints.contains_key(&tomb.base.id));
        let snapshot = proof.snapshot_graph.as_ref().unwrap();
        assert!(!snapshot.original_rows_sha256.contains_key(&tomb.base.id));
        assert_eq!(
            snapshot.reference_fingerprints[&tomb.base.id],
            CanonicalRecord::Entity(Box::new(tomb.clone()))
                .fingerprint()
                .unwrap()
        );
        assert!(snapshot.typed_references[&tomb.base.id].is_empty());
        let read = ReadEligibility::new(f.storage.clone());
        assert_eq!(
            Box::pin(read.project(event.clone(), &|_| true))
                .await
                .unwrap(),
            Some(event.clone())
        );
        for denied in [&event.base.id, &tomb.base.id, &f.entity.base.id] {
            assert!(Box::pin(
                ReadEligibility::new(f.storage.clone())
                    .project(event.clone(), &|base| &base.id != denied)
            )
            .await
            .unwrap()
            .is_none());
        }
        assert!(
            Box::pin(ReadEligibility::new(f.storage.clone()).project(tomb.clone(), &|_| true))
                .await
                .unwrap()
                .is_none()
        );
        let events = crate::EventRepository::new(f.storage.clone());
        let fence = events.begin_historical_read(&event).await.unwrap();
        let placeholders = events.historical_participants(fence).await.unwrap();
        assert_eq!(
            placeholders
                .iter()
                .map(|p| p.subject_index)
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert!(!serde_json::to_string(&placeholders)
            .unwrap()
            .contains("DO_NOT_EXPOSE"));
        let mut added = event.clone();
        added.base.id = RecordId::new_v4(TableName::Event);
        assert!(events.create(added).await.is_err());
        let repo = HistoricalEmbeddingCoverageRepository::new(f.storage.clone());
        stage_vectors(&f, 0, false).await;
        assert!(
            Box::pin(repo.certify("history-test", &f.publication))
                .await
                .is_err(),
            "a live peer still requires its actual vector"
        );
        stage_vectors(&f, 0, true).await;
        assert_eq!(
            Box::pin(repo.certify("history-test", &f.publication))
                .await
                .unwrap()
                .state,
            OperationState::Completed
        );
        let completion = SourcePublicationManifestRepository::new(f.storage.clone())
            .completion("history-test", &f.publication)
            .await
            .unwrap()
            .unwrap();
        let coverage = completion.historical_embedding_coverage.unwrap();
        assert_eq!(coverage.entity_inputs.len(), 1);
        assert!(coverage.entity_inputs.contains_key(&f.entity.base.id));
        assert!(!coverage.entity_inputs.contains_key(&tomb.base.id));
        let mut contradictory = proof.clone();
        contradictory
            .snapshot_graph
            .as_mut()
            .unwrap()
            .typed_references
            .get_mut(&tomb.base.id)
            .unwrap()
            .insert(f.entity.base.id.clone());
        let mut negative = Box::pin(PreparedCoverage::prepare(
            &f.storage,
            "history-test",
            &f.publication,
        ))
        .await
        .unwrap();
        assert!(negative
            .capture_graph_coverage(&f.storage, &contradictory, &mut CoverageInputs::default())
            .await
            .is_err());
        let prepared = Box::pin(PreparedCoverage::prepare(
            &f.storage,
            "history-test",
            &f.publication,
        ))
        .await
        .unwrap();
        assert!(prepared
            .canonical
            .iter()
            .any(|r| r.base().id == tomb.base.id && r.base().deleted_at.is_some()));
        let epoch = CanonicalRepository::new(f.storage.clone())
            .observe_epoch("history-test")
            .await
            .unwrap();
        // A normal entity write advances the canonical epoch on both backends.
        // This synthetic corruption fixture restores the exact observed epoch
        // in the same transaction, without changing timestamp or deletion, so
        // the actual coverage commit must check its typed/native dependency.
        let original_epoch = epoch.clone().expect("fixture epoch exists");
        let mut changed = tomb.clone();
        changed.display_name.push_str(" changed");
        if let Some(store) = f.storage.embedded_store() {
            store
                .mutate(|tx| {
                    CanonicalRecord::Entity(Box::new(changed.clone())).put(tx, false)?;
                    tx.upsert_extension_row(
                        "canonical_epoch",
                        serde_json::json!({
                            "id": "canonical_epoch:history-test",
                            "space_id": "history-test",
                            "epoch": original_epoch.clone()
                        }),
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            f.storage
                .query_bind_checked(
                    "BEGIN TRANSACTION; UPDATE ONLY $id SET display_name=$name; UPDATE ONLY $epoch_id SET epoch=$epoch; COMMIT TRANSACTION;",
                    crate::bindings! {
                        "id" => crate::surreal::thing_from_record_id(&tomb.base.id),
                        "name" => changed.display_name.clone(),
                        "epoch_id" => control_thing("canonical_epoch", "history-test"),
                        "epoch" => original_epoch
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(
            CanonicalRepository::new(f.storage.clone())
                .observe_epoch("history-test")
                .await
                .unwrap(),
            epoch
        );
        let observed = CanonicalRecord::load(&f.storage, "history-test", &tomb.base.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.base().updated_at, tomb.base.updated_at);
        assert_eq!(observed.base().deleted_at, tomb.base.deleted_at);
        assert!(prepared.commit(&f.storage).await.is_err());
        assert!(
            Box::pin(ReadEligibility::new(f.storage.clone()).project(event, &|_| true))
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// R-B07 read side: retention (before its fix) purged retained tombstones.
/// An event whose reference-only participant no longer exists still reads,
/// its details report the participant as missing, and every other reference
/// keeps its authorization and existence checks.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture store and event repository through every outcome assertion."
)]
async fn review_b07_a_purged_participant_degrades_to_missing() {
    for embedded in [true, false] {
        let (f, tomb, event) = tombstone_fixture(embedded).await;
        let purge = |id: RecordId| {
            let storage = f.storage.clone();
            async move {
                if let Some(store) = storage.embedded_store() {
                    store
                        .mutate(|tx| {
                            tx.hard_delete::<Entity>("history-test", &id)?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                } else {
                    storage
                        .query_bind_checked(
                            "DELETE $id",
                            crate::bindings! {"id"=>crate::surreal::thing_from_record_id(&id)},
                        )
                        .await
                        .unwrap();
                }
            }
        };
        purge(tomb.base.id.clone()).await;
        assert!(crate::EntityRepository::new(f.storage.clone())
            .get_many("history-test", std::slice::from_ref(&tomb.base.id), true)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            Box::pin(ReadEligibility::new(f.storage.clone()).project(event.clone(), &|_| true))
                .await
                .unwrap(),
            Some(event.clone()),
            "embedded={embedded}: the event reads with its purged participant"
        );
        for denied in [&event.base.id, &f.entity.base.id] {
            assert!(
                Box::pin(
                    ReadEligibility::new(f.storage.clone())
                        .project(event.clone(), &|base| &base.id != denied)
                )
                .await
                .unwrap()
                .is_none(),
                "embedded={embedded}: authorization of the event and its live participant still applies"
            );
        }
        let events = crate::EventRepository::new(f.storage.clone());
        let fence = events.begin_historical_read(&event).await.unwrap();
        let placeholders = events.historical_participants(fence).await.unwrap();
        assert_eq!(
            serde_json::to_value(&placeholders).unwrap(),
            serde_json::json!([
                {"subject_index":0,"id":tomb.base.id,"status":"missing"},
                {"subject_index":2,"id":tomb.base.id,"status":"missing"}
            ]),
            "embedded={embedded}"
        );
        // Only a participant degrades: a missing source reference still hides the event.
        let source = event.source_refs[0].id().clone();
        if let Some(store) = f.storage.embedded_store() {
            store
                .mutate(|tx| {
                    tx.hard_delete::<Source>("history-test", &source)?;
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            f.storage
                .query_bind_checked(
                    "DELETE $id",
                    crate::bindings! {"id"=>crate::surreal::thing_from_record_id(&source)},
                )
                .await
                .unwrap();
        }
        assert!(
            Box::pin(ReadEligibility::new(f.storage.clone()).project(event.clone(), &|_| true))
                .await
                .unwrap()
                .is_none(),
            "embedded={embedded}: a missing non-participant reference still hides the event"
        );
    }
}

/// Hard-deletes `id`, as retention did to retained tombstones before R-B07.
async fn purge_entity(storage: &StorageClient, id: &RecordId) {
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| {
                tx.hard_delete::<Entity>("history-test", id)?;
                Ok(())
            })
            .await
            .unwrap();
    } else {
        storage
            .query_bind_checked(
                "DELETE $id",
                crate::bindings! {"id"=>crate::surreal::thing_from_record_id(id)},
            )
            .await
            .unwrap();
    }
}

/// One fenced read of `event`; `recreate`, if any, is written back after the
/// event was projected and before the read's final fence.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn fenced_event_read(
    storage: &StorageClient,
    event: &Event,
    recreate: Option<&Entity>,
) -> Result<Option<Event>, String> {
    Box::pin(crate::read_eligibility::with_read_fence(
        storage.clone(),
        async {
            let reader = ReadEligibility::new(storage.clone());
            let visible = Box::pin(reader.project(event.clone(), &|_| true)).await?;
            if let Some(row) = recreate {
                crate::EntityRepository::new(storage.clone())
                    .create(row.clone())
                    .await
                    .unwrap();
            }
            reader.verify_current().await?;
            StorageResult::Ok(visible)
        },
    ))
    .await
    .and_then(|read| read)
    .map_err(|error| error.to_string())
}

/// R-B07 with the B3 fence: the purged participant's absence is observed
/// before the walk continues past it, so re-creating it during a read
/// refuses that read, and a later read walks it afresh.
#[tokio::test]
async fn a_purged_participant_recreated_during_a_read_refuses_it() {
    for embedded in [true, false] {
        let (f, tomb, event) = tombstone_fixture(embedded).await;
        purge_entity(&f.storage, &tomb.base.id).await;
        assert_eq!(
            Box::pin(fenced_event_read(&f.storage, &event, None)).await,
            Ok(Some(event.clone())),
            "embedded={embedded}: untouched, the event reads with its purged participant"
        );
        let refused = Box::pin(fenced_event_read(&f.storage, &event, Some(&tomb)))
            .await
            .expect_err("a participant re-created during the read must refuse it");
        assert!(
            refused.contains("changed during read"),
            "embedded={embedded}: {refused}"
        );
        assert_eq!(
            Box::pin(fenced_event_read(&f.storage, &event, None)).await,
            Ok(Some(event.clone())),
            "embedded={embedded}: re-created before the read, a fresh walk reads it"
        );
    }
}
