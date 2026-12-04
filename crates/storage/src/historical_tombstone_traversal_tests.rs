//! Actual discovery/read traversal for mixed incoming tombstone roles.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::canonical_commit::CanonicalRecord;
use crate::historical_adoption::{
    historical_snapshot_links, retained_event_subject, retained_tombstones,
    HistoricalAdoptionInput, HistoricalAdoptionRepository, HistoricalSnapshotGraphGroup,
    HistoricalSnapshotGraphProof, HistoricalSnapshotGraphRow,
};
use crate::{Repository, StorageClient, StorageConfig};
use chrono::Utc;
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::entity::{EntityType, Handle};
use elephant_types::records::{Entity, Event, Source, SourceType, SpaceConfig};
use elephant_types::{Link, RecordId, TableName};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn canonical_hash(value: &impl serde::Serialize) -> String {
    digest(
        &serde_json::to_vec(&crate::canonical_commit::canonical_json(
            serde_json::to_value(value).unwrap(),
        ))
        .unwrap(),
    )
}
fn config() -> SpaceConfig {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::SpaceConfig),
        "history-test".into(),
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

fn helper_role_checks() {
    let (_, mut tomb, event, source) = participant_rows();
    tomb.base.deleted_at = Some(Utc::now());
    let target = CanonicalRecord::Entity(Box::new(tomb.clone()));
    let allowed = CanonicalRecord::Event(Box::new(event.clone()));
    assert_eq!(
        retained_tombstones(&[target.clone(), allowed.clone()]).unwrap(),
        std::collections::BTreeSet::from([tomb.base.id.clone()])
    );
    // The exact same target may not become a live role after a permitted edge.
    let mut bad = event.clone();
    bad.base.id = RecordId::new_v4(TableName::Event);
    bad.assertion_refs.push(Link::new(tomb.base.id.clone()));
    let forbidden = CanonicalRecord::Event(Box::new(bad));
    for records in [
        vec![allowed.clone(), forbidden.clone(), target.clone()],
        vec![forbidden, allowed.clone(), target.clone()],
    ] {
        assert!(retained_tombstones(&records).is_err());
    }
    let mut non_event = tomb.clone();
    non_event.base.id = RecordId::new_v4(TableName::Entity);
    non_event.base.deleted_at = None;
    non_event.base.subjects = vec![Link::new(tomb.base.id.clone())];
    assert!(retained_tombstones(&[
        allowed.clone(),
        CanonicalRecord::Entity(Box::new(non_event)),
        target.clone()
    ])
    .is_err());
    assert!(retained_tombstones(std::slice::from_ref(&target)).is_err());
    let mut missing = event.clone();
    missing.base.subjects.clear();
    assert!(
        retained_tombstones(&[CanonicalRecord::Event(Box::new(missing)), target.clone()]).is_err()
    );
    let mut invalid = event;
    invalid
        .base
        .subjects
        .push(Link::new(source.base.id.clone()));
    assert!(historical_snapshot_links(&CanonicalRecord::Event(Box::new(invalid))).is_err());
    let mut deleted_source = source;
    deleted_source.base.deleted_at = Some(Utc::now());
    assert!(retained_tombstones(&[
        allowed.clone(),
        CanonicalRecord::Source(Box::new(deleted_source))
    ])
    .is_err());
    assert!(retained_event_subject(&allowed, &tomb.base.id));
    assert!(!retained_event_subject(&target, &tomb.base.id));
}

fn fixed_entity(n: u8) -> Entity {
    let id: RecordId = format!("entity:00000000-0000-4000-8000-{n:012}")
        .parse()
        .unwrap();
    Entity::new(
        BaseFields::new(id, "history-test".into(), "original".into()),
        EntityType::new("person"),
        format!("Synthetic-{n}"),
    )
}
fn closure_proof(root: &Entity, records: &[CanonicalRecord]) -> HistoricalSnapshotGraphProof {
    HistoricalSnapshotGraphProof {
        version: 1,
        original_rows_sha256: BTreeMap::from([(root.base.id.clone(), canonical_hash(root))]),
        reference_fingerprints: records
            .iter()
            .map(|r| (r.base().id.clone(), r.fingerprint().unwrap()))
            .collect(),
        typed_references: records
            .iter()
            .map(|r| {
                (
                    r.base().id.clone(),
                    if r.base().deleted_at.is_some() {
                        BTreeSet::new()
                    } else {
                        historical_snapshot_links(r).unwrap()
                    },
                )
            })
            .collect(),
        unresolved_references: BTreeSet::new(),
    }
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
async fn retained_tombstone_edges_never_serve_live_roles_in_either_order() {
    helper_role_checks();
    for embedded in [true, false] {
        for permitted_first in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let storage = StorageClient::new_with_durability(
                StorageConfig {
                    backend: if embedded {
                        crate::client::StorageBackendKind::ElephantDb
                    } else {
                        crate::client::StorageBackendKind::SurrealDb
                    },
                    database: format!("edge_roles_{}", uuid::Uuid::new_v4().simple()),
                    ..StorageConfig::default()
                },
                None,
                Some(directory.path().join("journal")),
            )
            .await
            .unwrap();
            storage.with_transfer_barrier(&"b".repeat(64), move |exclusive| async move {
                if !embedded {
                    for sql in [
                        include_str!("../../migrations/sql/031_source_publication.surql"),
                        include_str!("../../migrations/sql/033_space_processing.surql"),
                        include_str!("../../migrations/sql/034_storage_durability.surql"),
                        include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
                        include_str!("../../migrations/sql/037_source_publication_manifest_history.surql"),
                        include_str!("../../migrations/sql/038_source_index_visibility.surql"),
                        include_str!("../../migrations/sql/039_private_reference_fence.surql"),
                        include_str!("../../migrations/sql/043_native_read_fence.surql"),
                        include_str!("../../migrations/sql/044_source_head_semantic_epoch.surql"),
                        include_str!("../../migrations/sql/045_canonical_read_semantic_epoch.surql"),
                        include_str!("../../migrations/sql/046_source_support_index_fence.surql"),
                        include_str!("../../migrations/sql/047_historical_node_revision_lookup.surql"),
                        include_str!("../../migrations/sql/048_historical_coverage_visibility.surql"),
                    ] { exclusive.query_checked(sql).await?; }
                }
                exclusive.initialize_journal_identity().await?;
                HistoricalAdoptionRepository::new(exclusive.clone())
                    .bootstrap_configuration(&"b".repeat(64), config()).await?;
                let mut root = fixed_entity(10);
                let mut allowed_branch = fixed_entity(if permitted_first { 1 } else { 2 });
                let mut forbidden_branch = fixed_entity(if permitted_first { 2 } else { 1 });
                let mut live = fixed_entity(11);
                let mut tomb = fixed_entity(12);
                let source = Source::new(BaseFields::new(
                    "source:00000000-0000-4000-8000-000000000013".parse().unwrap(),
                    "history-test".into(), "original".into()), SourceType::Manual, "original".into());
                let mut event = Event::new(BaseFields::new(
                    "event:00000000-0000-4000-8000-000000000014".parse().unwrap(),
                    "history-test".into(), "original".into()), "Original", vec![],
                    vec![Link::new(source.base.id.clone())]).unwrap();
                event.base.subjects = vec![Link::new(tomb.base.id.clone()), Link::new(tomb.base.id.clone())];
                // Both incoming roles are at depth three. Same-table branch IDs
                // set a deterministic BFS order; all subject links are Entity typed.
                root.base.subjects = vec![Link::new(allowed_branch.base.id.clone()), Link::new(forbidden_branch.base.id.clone())];
                allowed_branch.handles.push(Handle { platform: "synthetic".into(), username: "synthetic".into(),
                    confidence: None, verified: false, first_seen: None, last_seen: None,
                    evidence: vec![event.base.id.clone()] });
                forbidden_branch.base.subjects = vec![Link::new(live.base.id.clone())];
                assert_eq!(allowed_branch.base.id < forbidden_branch.base.id, permitted_first);
                let entities = crate::EntityRepository::new(exclusive.clone());
                for row in [&root, &allowed_branch, &forbidden_branch, &live, &tomb] {
                    entities.create(row.clone()).await?;
                }
                crate::SourceRepository::new(exclusive.clone()).create(source.clone()).await?;
                crate::EventRepository::new(exclusive.clone()).create(event.clone()).await?;
                tomb.base.deleted_at = Some(Utc::now());
                tomb = entities.update("history-test", &tomb.base.id.clone(), tomb).await?;
                let records = |live: &Entity| vec![
                    CanonicalRecord::Entity(Box::new(root.clone())),
                    CanonicalRecord::Entity(Box::new(allowed_branch.clone())),
                    CanonicalRecord::Entity(Box::new(forbidden_branch.clone())),
                    CanonicalRecord::Entity(Box::new(live.clone())),
                    CanonicalRecord::Entity(Box::new(tomb.clone())),
                    CanonicalRecord::Event(Box::new(event.clone())),
                    CanonicalRecord::Source(Box::new(source.clone())),
                ];
                let positive = closure_proof(&root, &records(&live));
                assert!(ReadEligibility::new(exclusive.clone()).snapshot_reference_closure(
                    &root.base, &positive, None, &|_| true).await?);
                // Add a well-typed forbidden Entity.subject edge and rebind its
                // actual image in the proof; failure cannot be a stale hash.
                live.base.subjects = vec![Link::new(tomb.base.id.clone())];
                live = entities.update("history-test", &live.base.id.clone(), live).await?;
                let mixed_records = records(&live);
                let mixed = closure_proof(&root, &mixed_records);
                assert_eq!(mixed.reference_fingerprints[&live.base.id],
                    CanonicalRecord::load(&exclusive, "history-test", &live.base.id).await?.unwrap().fingerprint()?);
                let visits = Mutex::new(Vec::new());
                let authorize = |base: &BaseFields| { visits.lock().unwrap().push(base.id.clone()); true };
                assert!(!ReadEligibility::new(exclusive.clone()).snapshot_reference_closure(
                    &root.base, &mixed, None, &authorize).await?);
                // Allowed-first must actually visit T twice with different roles;
                // an id-only visited set would skip the second guard and pass.
                assert_eq!(visits.lock().unwrap().iter().filter(|id| **id == tomb.base.id).count(),
                    if permitted_first { 2 } else { 1 });
                assert!(retained_tombstones(&mixed_records).is_err());
                let row = HistoricalSnapshotGraphRow { record: CanonicalRecord::Entity(Box::new(root.clone())),
                    original_row: serde_json::to_value(&root).unwrap(), original_row_sha256: canonical_hash(&root) };
                let group = HistoricalSnapshotGraphGroup::from_rows(BTreeMap::from([
                    (root.base.id.clone(), row.original_row_sha256.clone())]))?;
                let authority = HistoricalAdoptionRepository::new(exclusive.clone()).prepare_authority(
                    HistoricalAdoptionInput { source_space_id: "history-test".into(), space_id: "history-test".into(),
                        snapshot_sha256: "b".repeat(64), idmap_sha256: "c".repeat(64), plan_id: "d".repeat(64),
                        documents_sha256: digest(b""), groups_sha256: digest(b""), groups: vec![], snapshot_groups: vec![group] , quote_conversion: None })?;
                // The live-evidence edge to the tombstone is recorded as
                // unresolved, never followed: the tombstone gets no support and
                // reads of the mixed closure stay closed.
                let committed = Box::pin(authority.adopt_snapshot_graph(vec![row])).await?;
                assert_eq!(committed.receipt.space_id, "history-test");
                assert!(crate::SourcePublicationRepository::new(exclusive.clone())
                    .support_for_record("history-test", &tomb.base.id).await?.is_empty());
                assert!(!ReadEligibility::new(exclusive.clone()).snapshot_reference_closure(
                    &root.base, &mixed, None, &|_| true).await?);
                for record in &mixed_records {
                    assert_eq!(serde_json::to_value(CanonicalRecord::load(&exclusive, "history-test", &record.base().id).await?.unwrap()).unwrap(), serde_json::to_value(record).unwrap());
                }
                Ok(())
            }).await.unwrap();
        }
    }
}
