//! R-B07 documents and sources: retention keeps a tombstoned document or
//! source while a live row cites it, one test per citing kind, and still
//! purges an uncited one. Both backends; synthetic rows only.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]

use super::*;
use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::historical_adoption::{
    snapshot_graph_row, HistoricalAdoptionInput, HistoricalAdoptionRepository,
    HistoricalSnapshotGraphGroup,
};
use elephant_storage::{
    AssertionRepository, DocRepository, DocRevisionRepository, EntityRepository, EventRepository,
    Repository, SourceRepository,
};
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_revision::{DocRevision, RendererMetadata, RevisionStatus};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{Doc, Source, SourceType};
use elephant_types::{Link, RecordId, TableName};

const SPACE: &str = "retention-citations";
const DAYS: i64 = 40;

#[derive(Clone, Copy, Debug)]
enum Kind {
    /// A publication support names the source.
    Support,
    /// A live row's provenance names the source.
    Provenance,
    /// A live event's source references name the source.
    SourceRef,
    /// A live document's source is the source.
    DocSource,
    /// A live revision belongs to the document.
    Revision,
    /// A live assertion's evidence span cites a (tombstoned) revision of the document.
    EvidenceSpan,
}

fn base(table: TableName) -> BaseFields {
    BaseFields::new(RecordId::new_v4(table), SPACE.into(), "fixture".into())
}

fn old() -> Option<chrono::DateTime<Utc>> {
    Some(Utc::now() - chrono::Duration::days(DAYS))
}

async fn storage(embedded: bool) -> StorageClient {
    let journal =
        std::env::temp_dir().join(format!("retention-citations-{}", uuid::Uuid::new_v4()));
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
    storage
}

async fn source(storage: &StorageClient) -> Source {
    Repository::create(
        &SourceRepository::new(storage.clone()),
        Source::new(
            base(TableName::Source),
            SourceType::Manual,
            "fixture".into(),
        ),
    )
    .await
    .unwrap()
}

async fn doc(storage: &StorageClient, source: Option<&Source>) -> Doc {
    DocRepository::new(storage.clone())
        .create(Doc {
            base: base(TableName::Doc),
            title: "Synthetic".into(),
            text: "Synthetic text".into(),
            sidecar_text: None,
            source: source.map(|s| Link::new(s.base.id.clone())),
            media_attachments: vec![],
            rendition_key: uuid::Uuid::new_v4().to_string(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap()
}

async fn revision(storage: &StorageClient, doc: &Doc) -> DocRevision {
    DocRevisionRepository::new(storage.clone())
        .create(DocRevision {
            base: base(TableName::DocRevision),
            doc: Link::new(doc.base.id.clone()),
            text: doc.text.clone(),
            text_hash: hex::encode(<sha2::Sha256 as sha2::Digest>::digest(doc.text.as_bytes())),
            renderer: RendererMetadata {
                name: "fixture".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: Utc::now(),
        })
        .await
        .unwrap()
}

async fn tombstone_source(storage: &StorageClient, mut row: Source) {
    row.base.deleted_at = old();
    SourceRepository::new(storage.clone())
        .update(SPACE, &row.base.id.clone(), row)
        .await
        .unwrap();
}

/// Native document and revision updates re-read only live rows, so a
/// tombstone is written directly there.
async fn tombstone_native(storage: &StorageClient, id: &RecordId) {
    storage
        .query_bind_checked(
            "UPDATE $id SET deleted_at = <datetime> $at",
            elephant_storage::bindings! {
                "id" => elephant_storage::surreal::thing_from_record_id(id),
                "at" => old().unwrap().to_rfc3339()
            },
        )
        .await
        .unwrap();
}

async fn tombstone_doc(storage: &StorageClient, mut row: Doc) {
    if storage.embedded_store().is_none() {
        return tombstone_native(storage, &row.base.id).await;
    }
    row.base.deleted_at = old();
    DocRepository::new(storage.clone())
        .update(SPACE, &row.base.id.clone(), row)
        .await
        .unwrap();
}

/// Whether the row (live or tombstoned) is still stored.
async fn stored(storage: &StorageClient, table: TableName, id: &RecordId) -> bool {
    if let Some(store) = storage.embedded_store() {
        return store
            .mutate(|tx| Ok(tx.raw_row_by_id(table, id).is_some()))
            .await
            .unwrap();
    }
    let mut response = storage
        .query_bind_checked(
            "SELECT VALUE id FROM $id",
            elephant_storage::bindings! {"id" => elephant_storage::surreal::thing_from_record_id(id)},
        )
        .await
        .unwrap();
    let rows: Vec<serde::de::IgnoredAny> = response.take(0).unwrap();
    !rows.is_empty()
}

/// An anchor source whose snapshot adoption gave it a publication support.
async fn supported_source(storage: &StorageClient) -> RecordId {
    let snapshot = "b".repeat(64);
    storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if exclusive.embedded_store().is_none() {
                elephant_migrations::apply_schema(&exclusive)
                    .await
                    .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, super::review_tests::config_for(SPACE))
                .await?;
            let entity = EntityRepository::new(exclusive.clone())
                .create(Entity::new(
                    base(TableName::Entity),
                    EntityType::new("person"),
                    "Imported".into(),
                ))
                .await?;
            let row =
                snapshot_graph_row(CanonicalRecord::Entity(Box::new(entity.clone())), "default")?;
            let group = HistoricalSnapshotGraphGroup::from_rows(std::collections::BTreeMap::from(
                [(entity.base.id.clone(), row.original_row_sha256.clone())],
            ))?;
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
            Ok(Box::pin(authority.adopt_snapshot_graph(vec![row]))
                .await?
                .receipt
                .source_id)
        })
        .await
        .expect("snapshot import")
}

/// Build the cited tombstone for `kind` plus an uncited tombstoned document
/// and source, run one retention pass, and report what went wrong.
async fn case(embedded: bool, kind: Kind) -> Vec<String> {
    let storage = storage(embedded).await;
    // Every case gets the same prepared store: schema, journal and the anchor
    // source with its publication support (cited only in the Support case).
    let anchor = supported_source(&storage).await;
    let (table, cited) = match kind {
        Kind::Support => {
            let id = anchor;
            let row = SourceRepository::new(storage.clone())
                .get(SPACE, &id)
                .await
                .unwrap()
                .expect("anchor source row");
            tombstone_source(&storage, row).await;
            (TableName::Source, id)
        }
        Kind::Provenance => {
            let cited = source(&storage).await;
            let mut entity_base = base(TableName::Entity);
            entity_base.provenance.sources.push(cited.base.id.clone());
            EntityRepository::new(storage.clone())
                .create(Entity::new(
                    entity_base,
                    EntityType::new("person"),
                    "Cites".into(),
                ))
                .await
                .unwrap();
            let id = cited.base.id.clone();
            tombstone_source(&storage, cited).await;
            (TableName::Source, id)
        }
        Kind::SourceRef => {
            let cited = source(&storage).await;
            let event = Event::new(
                base(TableName::Event),
                "Cites",
                vec![],
                vec![Link::new(cited.base.id.clone())],
            )
            .unwrap();
            EventRepository::new(storage.clone())
                .create(event)
                .await
                .unwrap();
            let id = cited.base.id.clone();
            tombstone_source(&storage, cited).await;
            (TableName::Source, id)
        }
        Kind::DocSource => {
            let cited = source(&storage).await;
            doc(&storage, Some(&cited)).await;
            let id = cited.base.id.clone();
            tombstone_source(&storage, cited).await;
            (TableName::Source, id)
        }
        Kind::Revision => {
            let cited = doc(&storage, None).await;
            revision(&storage, &cited).await;
            let id = cited.base.id.clone();
            tombstone_doc(&storage, cited).await;
            (TableName::Doc, id)
        }
        Kind::EvidenceSpan => {
            let cited = doc(&storage, None).await;
            let mut rev = revision(&storage, &cited).await;
            let mut assertion_base = base(TableName::Assertion);
            assertion_base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
            let mut json = serde_json::to_value(&assertion_base).unwrap();
            json.as_object_mut().unwrap().extend(
                serde_json::json!({
                    "subject_text": "Synthetic", "predicate_raw": "fixture_cites",
                    "object_text": "text",
                    "evidence": {"revision": rev.base.id, "start": 0, "end": 0, "quote_hash": ""},
                    "asserted_at": Utc::now(), "observed_at": Utc::now(),
                    "assertion_key": "retention-citation"
                })
                .as_object()
                .unwrap()
                .clone(),
            );
            let assertion: elephant_types::records::Assertion =
                serde_json::from_value(json).unwrap();
            AssertionRepository::new(storage.clone())
                .create(assertion)
                .await
                .unwrap();
            // Only the evidence path cites the document: its revision is tombstoned too.
            if storage.embedded_store().is_none() {
                tombstone_native(&storage, &rev.base.id).await;
            } else {
                rev.base.deleted_at = old();
                DocRevisionRepository::new(storage.clone())
                    .update(SPACE, &rev.base.id.clone(), rev)
                    .await
                    .unwrap();
            }
            let id = cited.base.id.clone();
            tombstone_doc(&storage, cited).await;
            (TableName::Doc, id)
        }
    };
    let uncited_source = source(&storage).await;
    let uncited_doc = doc(&storage, None).await;
    let (uncited_source_id, uncited_doc_id) =
        (uncited_source.base.id.clone(), uncited_doc.base.id.clone());
    tombstone_source(&storage, uncited_source).await;
    tombstone_doc(&storage, uncited_doc).await;
    assert!(stored(&storage, table, &cited).await);

    let result = RetentionWorker::new(storage.clone(), Duration::from_secs(30 * 24 * 3600))
        .process_cleanup()
        .await;
    let mut failures = Vec::new();
    let Ok(result) = result else {
        return vec![format!(
            "embedded={embedded} {kind:?}: retention pass failed: {:?}",
            result.err()
        )];
    };
    if !stored(&storage, table, &cited).await {
        failures.push(format!(
            "embedded={embedded} {kind:?}: retention purged a tombstoned {table:?} a live row cites"
        ));
    }
    if stored(&storage, TableName::Source, &uncited_source_id).await
        || stored(&storage, TableName::Doc, &uncited_doc_id).await
        || result.total_deleted != 2
    {
        failures.push(format!(
            "embedded={embedded} {kind:?}: the uncited document and source must be purged and counted; total_deleted={}",
            result.total_deleted
        ));
    }
    failures
}

async fn check(kind: Kind) {
    let mut failures = Vec::new();
    for embedded in [true, false] {
        failures.extend(case(embedded, kind).await);
    }
    assert!(failures.is_empty(), "R-B07 {kind:?}: {failures:#?}");
}

#[tokio::test]
async fn review_b07_retention_keeps_a_source_a_support_names() {
    check(Kind::Support).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_a_source_in_live_provenance() {
    check(Kind::Provenance).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_a_source_a_live_event_references() {
    check(Kind::SourceRef).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_the_source_of_a_live_document() {
    check(Kind::DocSource).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_a_document_with_a_live_revision() {
    check(Kind::Revision).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_a_document_live_evidence_cites() {
    check(Kind::EvidenceSpan).await;
}

#[derive(Clone, Copy, Debug)]
enum EntityKind {
    AssertionSubject,
    AssertionObject,
    AttributeSubject,
    TruthSlotSubject,
}

fn entity(name: &str) -> Entity {
    Entity::new(
        base(TableName::Entity),
        EntityType::new("person"),
        name.into(),
    )
}

async fn tombstone_entity(storage: &StorageClient, mut row: Entity) {
    row.base.deleted_at = old();
    EntityRepository::new(storage.clone())
        .update(SPACE, &row.base.id.clone(), row)
        .await
        .unwrap();
}

/// A tombstoned entity a live `kind` row references, plus an equally old
/// tombstone nothing references; one retention pass.
async fn entity_case(embedded: bool, kind: EntityKind) -> Vec<String> {
    let storage = storage(embedded).await;
    supported_source(&storage).await;
    let entities = EntityRepository::new(storage.clone());
    let cited = entities.create(entity("Cited")).await.unwrap();
    let other = entities.create(entity("Other")).await.unwrap();
    let id = cited.base.id.clone();
    match kind {
        EntityKind::AssertionSubject | EntityKind::AssertionObject => {
            let source_doc = doc(&storage, None).await;
            let rev = revision(&storage, &source_doc).await;
            let (subject, object) = if matches!(kind, EntityKind::AssertionSubject) {
                (&id, &other.base.id)
            } else {
                (&other.base.id, &id)
            };
            let mut assertion_base = base(TableName::Assertion);
            assertion_base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
            let mut json = serde_json::to_value(&assertion_base).unwrap();
            json.as_object_mut().unwrap().extend(
                serde_json::json!({
                    "subject_text": "Cited", "predicate_raw": "fixture_knows",
                    "object_text": "Other",
                    "evidence": {"revision": rev.base.id, "start": 0, "end": 0, "quote_hash": ""},
                    "subject_entity": subject, "object_entity": object,
                    "asserted_at": Utc::now(), "observed_at": Utc::now(),
                    "assertion_key": "retention-entity-citation"
                })
                .as_object()
                .unwrap()
                .clone(),
            );
            let assertion: elephant_types::records::Assertion =
                serde_json::from_value(json).unwrap();
            AssertionRepository::new(storage.clone())
                .create(assertion)
                .await
                .unwrap();
        }
        EntityKind::AttributeSubject => {
            elephant_storage::AttributeRepository::new(storage.clone())
                .create(elephant_types::records::Attribute {
                    base: base(TableName::Attribute),
                    subject: Link::new(id.clone()),
                    attr_type: "fixture".into(),
                    value: elephant_types::records::attribute::Literal::String("value".into()),
                    status: elephant_types::records::rel::ClaimStatus::default(),
                    confidence: 0.5,
                    validity_window: None,
                    evidence: vec![],
                    temporal_audit: None,
                })
                .await
                .unwrap();
        }
        EntityKind::TruthSlotSubject => {
            let mut json = serde_json::to_value(base(TableName::TruthSlot)).unwrap();
            json.as_object_mut().unwrap().extend(
                serde_json::json!({
                    "slot_key": "retention-entity-citation", "slot_type": "event",
                    "subject_entity": id.to_string(), "predicate_id": "fixture",
                    "current_values": [], "computed_at": Utc::now(), "security_hash": "fixture"
                })
                .as_object()
                .unwrap()
                .clone(),
            );
            let slot: elephant_types::records::TruthSlot = serde_json::from_value(json).unwrap();
            elephant_storage::TruthSlotRepository::new(storage.clone())
                .create(slot)
                .await
                .unwrap();
        }
    }
    let unreferenced = entities.create(entity("Unreferenced")).await.unwrap();
    let unreferenced_id = unreferenced.base.id.clone();
    tombstone_entity(&storage, cited).await;
    tombstone_entity(&storage, unreferenced).await;

    let result = RetentionWorker::new(storage.clone(), Duration::from_secs(30 * 24 * 3600))
        .process_cleanup()
        .await;
    let Ok(result) = result else {
        return vec![format!(
            "embedded={embedded} {kind:?}: retention pass failed: {:?}",
            result.err()
        )];
    };
    let mut failures = Vec::new();
    if !stored(&storage, TableName::Entity, &id).await {
        failures.push(format!(
            "embedded={embedded} {kind:?}: retention purged a tombstoned entity a live row references"
        ));
    }
    if stored(&storage, TableName::Entity, &unreferenced_id).await || result.total_deleted != 1 {
        failures.push(format!(
            "embedded={embedded} {kind:?}: the unreferenced tombstone must be purged and counted alone; total_deleted={}",
            result.total_deleted
        ));
    }
    failures
}

async fn check_entity(kind: EntityKind) {
    let mut failures = Vec::new();
    for embedded in [true, false] {
        failures.extend(entity_case(embedded, kind).await);
    }
    assert!(failures.is_empty(), "R-B07 {kind:?}: {failures:#?}");
}

#[tokio::test]
async fn review_b07_retention_keeps_an_entity_a_live_assertion_has_as_subject() {
    check_entity(EntityKind::AssertionSubject).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_an_entity_a_live_assertion_has_as_object() {
    check_entity(EntityKind::AssertionObject).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_an_entity_a_live_attribute_describes() {
    check_entity(EntityKind::AttributeSubject).await;
}

#[tokio::test]
async fn review_b07_retention_keeps_an_entity_a_live_truth_slot_describes() {
    check_entity(EntityKind::TruthSlotSubject).await;
}
