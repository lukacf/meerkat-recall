//! A historical schedule and a cancellation from a separate historical source.
//! Only the two model responses are scripted. Both sources go through adoption.
#![allow(clippy::unwrap_used)]

use super::*;
use elephant_storage::assertion_review::verified_claim_review;
use elephant_storage::canonical_commit::{
    CanonicalRecord, CanonicalRepository, SourceEffectSupport,
};
use elephant_storage::historical_adoption::{
    document_mapping_sha256, original_document_content_sha256, HistoricalAdoptionInput,
    HistoricalAdoptionRepository, HistoricalDocumentInput, HistoricalGroupRows,
    HistoricalOriginalDocument, HistoricalSourceGroup,
};
use elephant_storage::historical_quote_conversion::legacy_quote_hash;
use elephant_storage::read_eligibility::{
    CurrentRead, ReadAuthorization, ReadEligibility, ReadView,
};
use elephant_storage::record_status::{assertion_status, event_status};
use elephant_storage::{
    DocRepository, DocRevisionRepository, EventRepository, SourcePublicationRepository,
    StorageResult,
};
use elephant_types::provider_binding::SpaceProcessingConfig;
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{Doc, DocRevision, Event, EventStatus, SpaceConfig, TimePrecision};
use elephant_types::{Link, TableName};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};

const SPACE: &str = "imported-workshop";
const SNAPSHOT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SLOT: &str = "2025-05-06T15:00:00Z";
const SCHEDULED: &str = "2025-04-15T10:00:00Z";
const CANCELLED: &str = "2025-05-01T10:00:00Z";

fn base(table: TableName) -> BaseFields {
    BaseFields::new(RecordId::new_v4(table), SPACE.into(), "original".into())
}

fn config() -> SpaceConfig {
    SpaceConfig {
        base: base(TableName::SpaceConfig),
        embedding_provider: "unconfigured".into(),
        embedding_model: "unconfigured".into(),
        embedding_dims: 1,
        processing: Some(SpaceProcessingConfig {
            generation: 1,
            index_generation: 0,
            policy_id: "default".into(),
            connections: BTreeMap::new(),
            profiles: BTreeMap::new(),
            bindings: BTreeMap::new(),
            active_embedding_profile_id: None,
            pending_reindex: None,
            completed_embedding_reindex: None,
        }),
        purpose: None,
        skill: None,
    }
}

fn sha(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

fn canonical(mut value: Value) -> String {
    value.sort_all_objects();
    value.to_string()
}

fn jsonl_hash(rows: impl IntoIterator<Item = Value>) -> String {
    let mut hash = Sha256::new();
    for row in rows {
        hash.update(canonical(row));
        hash.update(b"\n");
    }
    hex::encode(hash.finalize())
}

fn declaration(document: &Doc) -> StorageResult<HistoricalSourceGroup> {
    let external_source_id = document.title.clone();
    let input = HistoricalDocumentInput {
        legacy_doc_id: document.base.id.clone(),
        external_source_id: external_source_id.clone(),
        original_row_sha256: sha(&canonical(json!(document))),
        doc_content_sha256: original_document_content_sha256(document)?,
        original_text_sha256: sha(&document.text),
        original_text_utf8_bytes: document.text.len(),
        title_sha256: sha(&document.title),
        security_sha256: sha(&canonical(json!(document.base.security))),
        provenance_sha256: sha(&canonical(json!(document.base.provenance))),
        accepted_request_fingerprint: None,
        accepted_revision: None,
    };
    Ok(HistoricalSourceGroup {
        external_source_id,
        document_mapping_sha256: document_mapping_sha256([(
            &input.legacy_doc_id,
            input.original_row_sha256.as_str(),
        )])?,
        documents: vec![input],
    })
}

async fn original(
    storage: &StorageClient,
    title: &str,
    authored: &str,
    predicate: &str,
    text: &str,
) -> StorageResult<(HistoricalSourceGroup, HistoricalGroupRows, Assertion, Event)> {
    let document = DocRepository::new(storage.clone())
        .create(Doc {
            base: base(TableName::Doc),
            title: title.into(),
            text: text.into(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![],
            rendition_key: title.into(),
            metadata: json!({"timestamp":authored, "timestamp_basis":"authored", "extraction_domain":"email"}),
        })
        .await?;
    let revision = DocRevisionRepository::new(storage.clone())
        .create(DocRevision {
            base: base(TableName::DocRevision),
            doc: Link::new(document.base.id.clone()),
            text: text.into(),
            text_hash: sha(text),
            renderer: RendererMetadata {
                name: "text".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: Utc::now(),
        })
        .await?;
    // No temporal_scope, shared entity IDs, or invented extraction run.
    let mut value = json!(base(TableName::Assertion));
    value.as_object_mut().unwrap().extend(
        json!({
            "subject_text": title, "predicate_raw": predicate, "object_text": text,
            "evidence": {"revision": revision.base.id, "start": 0, "end": text.len(),
                         "quote_hash": legacy_quote_hash(text)},
            "source_event_time": SLOT, "observed_at": Utc::now(), "asserted_at": Utc::now(),
            "assertion_key": title, "confidence": 0.9
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    let assertion = AssertionRepository::new(storage.clone())
        .create(serde_json::from_value(value).unwrap())
        .await?;
    // Both original events have the same ordinary title and start. Only the
    // assertion each one cites distinguishes the notice from the listing.
    let mut event = Event::new(
        base(TableName::Event),
        "Marlowe library workshop",
        vec![Link::new(assertion.base.id.clone())],
        vec![],
    )?;
    event.status = EventStatus::Approved;
    event.time_start = assertion.source_event_time;
    event.time_precision = TimePrecision::Exact;
    let event = EventRepository::new(storage.clone()).create(event).await?;
    let group = declaration(&document)?;
    let rows = HistoricalGroupRows {
        documents: vec![HistoricalOriginalDocument {
            original_document: json!(document),
            document,
            revision,
            nodes: vec![],
            selection: None,
            retained: vec![],
        }],
        original_sources: vec![],
        graph: vec![
            CanonicalRecord::Assertion(Box::new(assertion.clone())),
            CanonicalRecord::Event(Box::new(event.clone())),
        ],
    };
    Ok((group, rows, assertion, event))
}

struct Imported {
    target: Assertion,
    notice: Assertion,
    target_source: RecordId,
    notice_source: RecordId,
    event: Event,
    notice_event: Event,
    support: Vec<SourceEffectSupport>,
}

async fn support_for(
    storage: &StorageClient,
    records: [&RecordId; 4],
) -> StorageResult<Vec<SourceEffectSupport>> {
    let publications = SourcePublicationRepository::new(storage.clone());
    let mut result = Vec::new();
    for id in records {
        let mut support = publications.support_for_record(SPACE, id).await?;
        assert_eq!(support.len(), 1);
        assert!(support[0].historical_unknown.is_some());
        result.append(&mut support);
    }
    Ok(result)
}

// Await both writes sequentially in the selected order, keeping their roles
// fixed for the assertions. Neither insertion nor adoption supplies authorship.
async fn in_order<T: Send>(
    schedule: impl std::future::Future<Output = StorageResult<T>> + Send,
    change: impl std::future::Future<Output = StorageResult<T>> + Send,
    notice_first: bool,
) -> StorageResult<(T, T)> {
    if notice_first {
        let notice = change.await?;
        Ok((schedule.await?, notice))
    } else {
        Ok((schedule.await?, change.await?))
    }
}

async fn adopt(storage: StorageClient, notice_first: bool) -> StorageResult<Imported> {
    if storage.is_embedded() {
        storage.initialize_journal_identity().await?;
    } else {
        Box::pin(elephant_migrations::apply_schema(&storage))
            .await
            .unwrap();
    }
    let repo = HistoricalAdoptionRepository::new(storage.clone());
    repo.bootstrap_configuration(SNAPSHOT, config()).await?;
    let cancellation = original(
        &storage,
        "Library desk",
        CANCELLED,
        "changed_to",
        "The Marlowe library workshop on 6 May 2025 at 15:00 UTC is cancelled.",
    );
    let listing = original(
        &storage,
        "Workshop club",
        SCHEDULED,
        "scheduled_for",
        "The Marlowe library workshop is scheduled for 6 May 2025 at 15:00 UTC.",
    );
    let ((schedule, schedule_rows, target, event), (change, change_rows, notice, notice_event)) =
        Box::pin(in_order(listing, cancellation, notice_first)).await?;
    let groups = vec![change, schedule];
    let authority = repo.prepare_authority(HistoricalAdoptionInput {
        source_space_id: SPACE.into(),
        space_id: SPACE.into(),
        snapshot_sha256: SNAPSHOT.into(),
        idmap_sha256: "c".repeat(64),
        plan_id: "d".repeat(64),
        documents_sha256: jsonl_hash(groups.iter().map(|g| json!(g.documents[0]))),
        groups_sha256: jsonl_hash(groups.iter().map(|g| {
            json!({
                "external_source_id": g.external_source_id, "documents": g.documents.len(),
                "document_mapping_sha256": g.document_mapping_sha256
            })
        })),
        groups,
        snapshot_groups: vec![],
        quote_conversion: None,
    })?;
    let (scheduled, changed) = Box::pin(in_order(
        Box::pin(authority.adopt_group("Workshop club", schedule_rows.clone())),
        Box::pin(authority.adopt_group("Library desk", change_rows.clone())),
        notice_first,
    ))
    .await?;
    assert_ne!(changed.source_id, scheduled.source_id);
    let records = [
        &target.base.id,
        &event.base.id,
        &notice.base.id,
        &notice_event.base.id,
    ];
    let support = support_for(&storage, records).await?;
    assert_eq!(support[0].source_id, scheduled.source_id);
    assert_eq!(support[1].source_id, scheduled.source_id);
    assert_eq!(support[2].source_id, changed.source_id);
    assert_eq!(support[3].source_id, changed.source_id);

    // Exact adoption retries are legal only within the original transfer.
    // Retry both groups after the complete pair is already present.
    let canonical = CanonicalRepository::new(storage.clone());
    let epoch = canonical.current_epoch(SPACE).await?;
    assert_eq!(
        Box::pin(authority.adopt_group("Workshop club", schedule_rows)).await?,
        scheduled
    );
    assert_eq!(
        Box::pin(authority.adopt_group("Library desk", change_rows)).await?,
        changed
    );
    assert_eq!(canonical.current_epoch(SPACE).await?, epoch);
    assert_eq!(support_for(&storage, records).await?, support);
    Ok(Imported {
        target,
        notice,
        target_source: scheduled.source_id,
        notice_source: changed.source_id,
        event,
        notice_event,
        support,
    })
}

async fn review(
    storage: &StorageClient,
    target: &Assertion,
    notice: &Assertion,
) -> AssertionReview {
    let calls = AtomicUsize::new(0);
    let reviewer = |input: Value| {
        calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(input["target"], json!(target.base.id));
        for (claim, authored) in [(target, SCHEDULED), (notice, CANCELLED)] {
            let fact = input["claims"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == json!(claim.base.id))
                .unwrap();
            assert_eq!(fact["quote"], json!(claim.object_text));
            assert_eq!(fact["document_time"], authored);
            assert_eq!(fact["document_time_basis"], "authored");
            assert_eq!(fact["source_event_time"], SLOT);
            assert!(fact["temporal_scope"].is_null());
        }
        let answer = Decision {
            state: Currentness::LikelyLapsed,
            basis: ReviewBasis::Cancellation,
            statement_class: StatementClass::DatedOccurrence,
            unconfirmed: false,
            review_by: None,
            rationale: "The later library notice cancels the May 6 workshop.".into(),
            uncertainty: String::new(),
            evidence: vec![target.base.id.clone(), notice.base.id.clone()],
        };
        async move { Ok((answer, "recall:maintenance:reviewer".into())) }
    };
    let versions = Box::pin(review_with_fixture(storage, SPACE, reviewer))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(versions.len(), 1);
    let committed = verified_claim_review(storage, target, &|_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.assessment.version, versions[&target.base.id]);

    let retry = Box::pin(review_with_fixture(storage, SPACE, reviewer))
        .await
        .unwrap();
    assert!(retry.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let current = verified_claim_review(storage, target, &|_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current, committed);
    current
}

async fn project<T: CurrentRead>(
    storage: &StorageClient,
    target: &T,
    authorize: &ReadAuthorization<'_>,
    purpose: impl Into<ReadView>,
) -> Option<T> {
    let reader = ReadEligibility::new(storage.clone());
    let mut view = reader
        .project(target.clone(), authorize)
        .await
        .unwrap()
        .unwrap();
    let visible = view
        .project_for_read(&reader, authorize, purpose.into())
        .await
        .unwrap();
    reader.verify_current().await.unwrap();
    visible.then_some(view)
}

async fn assert_notice_role(
    storage: &StorageClient,
    event: &Event,
    authorize: &ReadAuthorization<'_>,
    expected: Option<&str>,
) {
    let visible = project(storage, event, authorize, ReadView::Current)
        .await
        .unwrap();
    let upcoming = project(storage, event, authorize, ReadView::Upcoming).await;
    assert_eq!(upcoming.is_some(), expected.is_none());
    assert_eq!(
        visible.metadata.get("recall_occurrence_role"),
        expected.map(Value::from).as_ref()
    );
}

#[tokio::test]
async fn imported_dated_occurrence_cancellation_preserves_authorized_history() {
    for embedded in [true, false] {
        for notice_first in [false, true] {
            Box::pin(check_import(embedded, notice_first)).await;
        }
    }
}

async fn check_import(embedded: bool, notice_first: bool) {
    let storage = if embedded {
        StorageClient::new_embedded().await.unwrap()
    } else {
        StorageClient::new_memory().await.unwrap()
    };
    let Imported {
        target,
        notice,
        target_source,
        notice_source,
        event,
        notice_event,
        support,
    } = Box::pin(
        storage.with_transfer_barrier(SNAPSHOT, move |client| adopt(client, notice_first)),
    )
    .await
    .unwrap();
    let allowed = |_: &BaseFields| true;
    assert!(project(&storage, &target, &allowed, false).await.is_some());
    assert!(project(&storage, &event, &allowed, false).await.is_some());
    assert_notice_role(&storage, &notice_event, &allowed, None).await;
    let review = Box::pin(review(&storage, &target, &notice)).await;
    assert!(review.submitted.is_none());
    assert_eq!(review.inputs.len(), 2);
    for pass in review.passes.unwrap() {
        assert_eq!(pass.basis, ReviewBasis::Cancellation);
        assert_eq!(pass.state, Currentness::LikelyLapsed);
        assert_eq!(
            pass.evidence,
            [target.base.id.clone(), notice.base.id.clone()]
        );
    }
    assert!(project(&storage, &target, &allowed, false).await.is_none());
    assert!(project(&storage, &event, &allowed, false).await.is_none());
    assert!(project(&storage, &notice, &allowed, false).await.is_some());
    assert_notice_role(
        &storage,
        &notice_event,
        &allowed,
        Some("cancellation_evidence"),
    )
    .await;
    let deny_original = |base: &BaseFields| base.id != target_source;
    assert!(verified_claim_review(&storage, &target, &deny_original)
        .await
        .unwrap()
        .is_none());
    assert_notice_role(&storage, &notice_event, &deny_original, None).await;
    let history = project(&storage, &target, &allowed, true).await.unwrap();
    assert!(history.likely_lapsed());
    assert!(history.currentness.unwrap().rationale.is_empty());
    assert!(project(&storage, &event, &allowed, true).await.is_some());
    let deny_notice = |base: &BaseFields| base.id != notice_source;
    assert!(verified_claim_review(&storage, &target, &deny_notice)
        .await
        .unwrap()
        .is_none());
    let restricted = project(&storage, &target, &deny_notice, false)
        .await
        .unwrap();
    assert!(restricted.currentness.is_none());
    assert!(project(&storage, &event, &deny_notice, false)
        .await
        .is_some());

    // Currentness is a reader-specific projection. Historical evidence and
    // record status must still match the original imported assertions.
    for original in [&event, &notice_event] {
        let stored = EventRepository::new(storage.clone())
            .get(SPACE, &original.base.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event_status(&stored).unwrap(),
            event_status(original).unwrap()
        );
        assert_eq!(stored.status, EventStatus::Approved);
        assert!(stored.metadata.get("recall_occurrence_role").is_none());
    }
    let records = [
        &target.base.id,
        &event.base.id,
        &notice.base.id,
        &notice_event.base.id,
    ];
    assert_eq!(support_for(&storage, records).await.unwrap(), support);
    let repo = AssertionRepository::new(storage.clone());
    for original in [target, notice] {
        let stored = repo.get(SPACE, &original.base.id).await.unwrap().unwrap();
        assert_eq!(
            assertion_status(&stored).unwrap(),
            assertion_status(&original).unwrap()
        );
        assert_eq!(stored.evidence, original.evidence);
        assert_eq!(stored.resolution_status, original.resolution_status);
        assert!(stored.currentness.is_none());
    }
}
