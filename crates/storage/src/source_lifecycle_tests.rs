//! Real repository regressions for source lifecycle; both backend variants use
//! identical operations and assertions. No private journal writes stand in for erase.
#![allow(
    clippy::panic,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "source_lifecycle_sequence_tests.rs"]
mod sequence_tests;

#[cfg(feature = "rocksdb")]
#[path = "source_lifecycle_rocksdb_tests.rs"]
mod persistent_rocksdb;

#[path = "source_lifecycle_batch_tests.rs"]
mod batch_tests;

#[path = "source_lifecycle_targets_tests.rs"]
mod indexed_closure;

/// This thread's shadow-closure outcomes (tests run current-thread).
pub mod shadow_tally {
    use std::cell::Cell;

    thread_local! {
        static TALLY: Cell<(u64, u64, u64)> = const { Cell::new((0, 0, 0)) };
    }

    pub fn record(mismatch: bool) {
        TALLY.with(|tally| {
            let (comparisons, mismatches, failures) = tally.get();
            tally.set((comparisons + 1, mismatches + u64::from(mismatch), failures));
        });
    }

    pub fn failure() {
        TALLY.with(|tally| {
            let (comparisons, mismatches, failures) = tally.get();
            tally.set((comparisons, mismatches, failures + 1));
        });
    }

    pub fn take() -> (u64, u64, u64) {
        TALLY.with(|tally| tally.replace((0, 0, 0)))
    }

    thread_local! {
        static FALLBACKS: Cell<u64> = const { Cell::new(0) };
    }

    pub fn fallback() {
        FALLBACKS.with(|count| count.set(count.get() + 1));
    }

    pub fn take_fallbacks() -> u64 {
        FALLBACKS.with(|count| count.replace(0))
    }
}

use super::*;
use crate::source_publication::AcceptSourceRevision;
use crate::{
    EntityRepository, Repository, SourceRepository, SpaceConfigRepository, StorageClient,
    StorageConfig,
};
use elephant_types::publication::SourcePrecondition;
use elephant_types::records::{entity::EntityType, Entity, SourceType, SpaceConfig};

#[test]
fn retraction_diagnostics_expose_only_fixed_reasons() {
    for reason in [
        "conflict_generation",
        "canonical_epoch_changed",
        "source_erasure_unresolved_shared_support",
        "decision_inverse_ambiguous_array",
        "source_support_fingerprint_changed",
    ] {
        assert_eq!(retraction_reason(&conflict(reason)), reason);
    }
    for private in [
        "canonical_epoch_changed:private detail",
        "source_erasure_private",
        "private canonical_epoch_changed",
    ] {
        assert_eq!(retraction_reason(&conflict(private)), "other_conflict");
    }
    assert_eq!(
        retraction_reason(&crate::StorageError::SourceHasDependents(vec![
            "private".into()
        ])),
        "source_has_dependents"
    );
    assert_eq!(retraction_reason(&integrity("private")), "data_integrity");
}

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new(StorageConfig::default()).await
    }
    .expect("backend");
    if !embedded {
        client
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .expect("schema");
        crate::reference_fence::install_native_reference_guards(
            &client,
            &["consumer_note".into(), "consumer_extension".into()],
        )
        .await
        .expect("private reference schema");
    }
    for space in ["erase-a", "erase-b"] {
        let config: SpaceConfig = serde_json::from_value(serde_json::json!({
            "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":space,
            "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test",
            "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
            "provenance":{},"subjects":[],"subjects_state":"complete",
            "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
        }))
        .expect("space");
        SpaceConfigRepository::new(client.clone())
            .create(config)
            .await
            .expect("space create");
    }
    client
}

fn request(space: &str, external: &str) -> AcceptSourceRevision {
    let mut source = Source::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Source),
            space.into(),
            "test".into(),
        ),
        SourceType::Manual,
        "sha-source-payload".into(),
    );
    source.external_id = Some(external.into());
    source.metadata = serde_json::json!({"_manual_doc":{"text":"private source payload ERASE-ME"}});
    AcceptSourceRevision {
        source,
        revision_id: "r1".into(),
        expected: SourcePrecondition::Absent,
        idempotency_key: format!("accept-{external}"),
        request_fingerprint: format!("input-{external}"),
        reactivate: false,
        recreate_after_erasure: false,
        authorized: None,
        authorized_document: None,
    }
}

async fn mutation(
    repository: &SourcePublicationRepository,
    receipt: &OperationReceipt,
    key: &str,
) -> SourceMutation {
    SourceMutation {
        space_id: receipt.space_id.clone(),
        source_id: receipt.source_id.clone(),
        expected: SourcePrecondition::Generation(receipt.source_generation.clone()),
        idempotency_key: key.into(),
        request_fingerprint: format!("mutation-{key}"),
        actor: "test".into(),
        authorized_document: None,
        authorized: repository
            .authorization_snapshot(&receipt.space_id, &receipt.source_id)
            .await
            .expect("snapshot")
            .expect("source"),
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "The worker borrows the client gate and the erasure future borrows the repository through checkpoint completion."
)]
async fn history_checkpoint_drains_native_background_before_erasing() {
    let storage = client(false).await;
    let repository = SourcePublicationRepository::new(storage.clone());
    let source = repository
        .accept(request("erase-a", "background-worker"))
        .await
        .expect("accept source");
    let erase = mutation(&repository, &source, "worker-erase").await;
    let gate = storage.native_background_gate_for_test();
    let worker = gate.read().await;
    let mut operation = Box::pin(repository.erase_live(erase));
    // Hold the same lease as an SDK writer. Once the checkpoint queues,
    // later ticks must wait too, so they cannot change the inventory.
    let queued = tokio::select! {
        _ = &mut operation => false,
        () = async {
            while gate.try_read().is_ok() {
                tokio::task::yield_now().await;
            }
        } => true,
    };
    drop(worker);
    assert!(queued, "erasure passed a live background writer");
    let receipt = operation.await.expect("erase after drain");
    assert_eq!(receipt.state, OperationState::Erased);
    assert!(gate.try_read().is_ok());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn stale_and_cross_space_refuse_without_intent(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "cas-source"))
        .await
        .expect("accept");
    let mut stale = mutation(&repository, &accepted, "stale").await;
    stale.expected = SourcePrecondition::Generation("stale-generation".into());
    assert!(repository.erase_live(stale).await.is_err());
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    let mut wrong_space = mutation(&repository, &accepted, "wrong-space").await;
    wrong_space.space_id = "erase-b".into();
    assert!(repository.erase_live(wrong_space).await.is_err());
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    let authorized = mutation(&repository, &accepted, "late-reclassification").await;
    let sources = SourceRepository::new(client.clone());
    let mut source = sources
        .get("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .unwrap();
    source.base.security.level = 3;
    sources
        .update("erase-a", &accepted.source_id, source)
        .await
        .expect("trusted reclassification");
    assert!(repository.erase_live(authorized).await.is_err());
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    assert!(sources
        .get("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_some());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn erasure_closure_and_fresh_incarnation(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let original = request("erase-a", "same-upstream");
    let accepted = repository.accept(original.clone()).await.unwrap();
    let other = repository
        .accept(request("erase-b", "same-upstream"))
        .await
        .unwrap();
    let entity = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "independent baseline".into(),
    );
    EntityRepository::new(client.clone())
        .create(entity.clone())
        .await
        .unwrap();
    let mut derived = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "ERASE-ME".into(),
    );
    derived
        .base
        .provenance
        .sources
        .push(accepted.source_id.clone());
    EntityRepository::new(client.clone())
        .create(derived.clone())
        .await
        .unwrap();
    let request = mutation(&repository, &accepted, "erase-source").await;
    let receipt = repository
        .erase_live(request.clone())
        .await
        .expect("complete erase");
    assert_eq!(receipt.state, OperationState::Erased);
    assert!(SourceRepository::new(client.clone())
        .get_with_deleted("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    assert!(repository
        .revision("erase-a", &accepted.source_id, "r1")
        .await
        .unwrap()
        .is_none());
    assert!(EntityRepository::new(client.clone())
        .get_with_deleted("erase-a", &derived.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(EntityRepository::new(client.clone())
        .get("erase-a", &entity.base.id)
        .await
        .unwrap()
        .is_some());
    assert!(SourceRepository::new(client.clone())
        .get("erase-b", &other.source_id)
        .await
        .unwrap()
        .is_some());
    assert!(
        EntityRepository::new(client.clone())
            .create(derived)
            .await
            .is_err(),
        "permanent source reference fence rejects late write"
    );
    assert_eq!(repository.erase_live(request).await.unwrap(), receipt);
    let old_head = repository
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .unwrap();
    let mut recreated = original;
    recreated.source.base.id = RecordId::new_v4(TableName::Source);
    recreated.revision_id = "r2".into();
    recreated.idempotency_key = "fresh-incarnation".into();
    recreated.request_fingerprint = "fresh-content".into();
    recreated.expected = SourcePrecondition::Generation(old_head.generation);
    recreated.recreate_after_erasure = true;
    recreated.authorized = repository
        .authorization_snapshot("erase-a", &accepted.source_id)
        .await
        .unwrap();
    let fresh = repository
        .accept(recreated)
        .await
        .expect("explicit fresh incarnation");
    assert_ne!(fresh.source_id, accepted.source_id);
    let intent = client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .into_iter()
        .find(|intent| intent.source_id == accepted.source_id)
        .unwrap();
    repository
        .replay_erasure("erase-a", &accepted.source_id, &intent.intent_id)
        .await
        .unwrap();
    assert!(SourceRepository::new(client.clone())
        .get("erase-a", &fresh.source_id)
        .await
        .unwrap()
        .is_some());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn fault_boundaries_recover(embedded: bool) {
    for fault in [
        ErasureFault::AfterReservation,
        ErasureFault::AfterJournal,
        ErasureFault::AfterAdmissionReservation,
        ErasureFault::AfterReferenceMembership,
        ErasureFault::DuringPurge,
        ErasureFault::AfterPurge,
        ErasureFault::AfterPersistence,
    ] {
        let client = client(embedded).await;
        let repository = SourcePublicationRepository::new(client.clone());
        let accepted = repository
            .accept(request("erase-a", &format!("fault-{fault:?}")))
            .await
            .unwrap();
        let mutation = mutation(&repository, &accepted, &format!("erase-{fault:?}")).await;
        let operation_id = operation_key("erase-a", &mutation.idempotency_key);
        assert!(repository
            .erase_live_with_fault(mutation, fault)
            .await
            .is_err());
        assert!(!client.recovery_status().ready);
        repository
            .recover_pending_erasures()
            .await
            .expect("recover through real exclusive barrier");
        assert!(client.recovery_status().ready);
        assert!(SourceRepository::new(client.clone())
            .get_with_deleted("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            repository
                .operation("erase-a", &operation_id)
                .await
                .unwrap()
                .unwrap()
                .state,
            OperationState::Erased
        );
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn retraction_is_reversible_and_keeps_payload(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let original = request("erase-a", "reversible");
    let accepted = repository.accept(original.clone()).await.unwrap();
    let mutation = mutation(&repository, &accepted, "retract").await;
    let retracted = repository.retract(mutation.clone()).await.unwrap();
    assert_eq!(retracted.state, OperationState::Retracted);
    assert_eq!(repository.retract(mutation).await.unwrap(), retracted);
    assert!(repository
        .revision("erase-a", &accepted.source_id, "r1")
        .await
        .unwrap()
        .is_some());
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    let mut revived = original;
    revived.revision_id = "r2".into();
    revived.expected = SourcePrecondition::Generation(retracted.source_generation);
    revived.idempotency_key = "explicit-revival".into();
    revived.request_fingerprint = "revival-content".into();
    revived.source.base.deleted_at = None;
    revived.authorized = repository
        .authorization_snapshot("erase-a", &accepted.source_id)
        .await
        .unwrap();
    revived.reactivate = true;
    let revived = repository
        .accept(revived)
        .await
        .expect("guarded explicit restore");
    assert_eq!(revived.source_id, accepted.source_id);
    assert_eq!(
        repository
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Active
    );
}

/// A second live source naming the first one's record (the manual-doc
/// linkage) blocks retracting the first: a typed refusal naming it, with no
/// intent left behind, while the dependent itself still retracts.
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn dependent_source_refuses_with_its_id(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let first = Box::pin(repository.accept(request("erase-a", "first")))
        .await
        .unwrap();
    let mut second = request("erase-a", "second");
    second.source.metadata =
        serde_json::json!({"_manual_doc": {"doc_id": first.source_id.to_string()}});
    let second = Box::pin(repository.accept(second)).await.unwrap();
    let refused = repository
        .retract(mutation(&repository, &first, "retract-first").await)
        .await;
    match refused {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![second.source_id.to_string()]);
        }
        other => panic!("expected a typed dependents refusal, got {other:?}"),
    }
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    let retracted = repository
        .retract(mutation(&repository, &second, "retract-second").await)
        .await
        .expect("the dependent retracts on its own");
    assert_eq!(retracted.state, OperationState::Retracted);
}

/// The prod shape: the first source owns the document, a second manual source
/// names that document. Pins today's gap: retracting the second keeps its row
/// and its reference, so the first stays refused and the document stays.
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn two_step_retraction_still_refused(embedded: bool) {
    use elephant_types::records::Doc;
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let first = Box::pin(repository.accept(request("erase-a", "two-step-first")))
        .await
        .unwrap();
    let documents = crate::DocRepository::new(client.clone());
    let document = Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            "erase-a".into(),
            "renderer".into(),
        ),
        title: "Two-step document".into(),
        text: "document owned by the first source".into(),
        sidecar_text: None,
        source: Some(elephant_types::Link::new(first.source_id.clone())),
        media_attachments: vec![],
        rendition_key: "two-step-r1".into(),
        metadata: serde_json::json!({}),
    };
    documents.create(document.clone()).await.unwrap();
    let mut second = request("erase-a", &document.base.id.to_string());
    second.source.metadata =
        serde_json::json!({"_manual_doc": {"doc_id": document.base.id.to_string()}});
    let second = Box::pin(repository.accept(second)).await.unwrap();
    let mut blocked = mutation(&repository, &first, "two-step-first-blocked").await;
    blocked.authorized_document = Some(document.clone());
    match repository.retract(blocked).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![second.source_id.to_string()]);
        }
        other => panic!("expected a typed dependents refusal, got {other:?}"),
    }
    let retracted = repository
        .retract(mutation(&repository, &second, "two-step-second").await)
        .await
        .expect("the dependent retracts first");
    assert_eq!(retracted.state, OperationState::Retracted);
    assert!(
        documents
            .get("erase-a", &document.base.id)
            .await
            .unwrap()
            .is_some(),
        "retracting the second alone keeps the first's document"
    );
    let mut root = mutation(&repository, &first, "two-step-first").await;
    root.authorized_document = documents.get("erase-a", &document.base.id).await.unwrap();
    match repository.retract(root).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![second.source_id.to_string()]);
        }
        other => panic!("a retracted dependent still blocks today, got {other:?}"),
    }
    assert!(documents
        .get("erase-a", &document.base.id)
        .await
        .unwrap()
        .is_some());
}

/// A document owned by `owner`, as the adoption leaves it (doc.source = owner).
async fn owned_document(
    client: &StorageClient,
    owner: &RecordId,
    key: &str,
) -> elephant_types::records::Doc {
    let document = elephant_types::records::Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            "erase-a".into(),
            "renderer".into(),
        ),
        title: format!("Document {key}"),
        text: format!("document {key} owned by its publishing source"),
        sidecar_text: None,
        source: Some(elephant_types::Link::new(owner.clone())),
        media_attachments: vec![],
        rendition_key: format!("{key}-r1"),
        metadata: serde_json::json!({}),
    };
    crate::DocRepository::new(client.clone())
        .create(document.clone())
        .await
        .unwrap();
    document
}

/// A headless historical original: a source row with no head, identity,
/// revision or operation (the pre-adoption doc-keyed manual intake).
async fn headless_original(
    client: &StorageClient,
    external_id: String,
    metadata: serde_json::Value,
) -> RecordId {
    let mut source = Source::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Source),
            "erase-a".into(),
            "mcp_tool".into(),
        ),
        SourceType::Manual,
        "sha-historical-original".into(),
    );
    source.external_id = Some(external_id);
    source.metadata = metadata;
    SourceRepository::new(client.clone())
        .create(source)
        .await
        .unwrap()
        .base
        .id
}

fn original_of(document: &elephant_types::records::Doc) -> (String, serde_json::Value) {
    let id = document.base.id.to_string();
    (
        id.clone(),
        serde_json::json!({"_manual_doc": {"doc_id": id, "text": document.text, "title": document.title}}),
    )
}

/// The prod shape after the adoption: the owner publishes D, a headless
/// original names D. Retraction is no longer refused and leaves the original
/// untouched; restoring the owner works and the original is still there.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn headless_original_follows_its_document_on_retraction(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "adopted-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "adopted").await;
    let (external, metadata) = original_of(&document);
    let original = headless_original(&client, external, metadata.clone()).await;
    let mut retract = mutation(&repository, &owner, "retract-adopted").await;
    retract.authorized_document = Some(document.clone());
    let retracted = repository
        .retract(retract)
        .await
        .expect("no longer refused");
    assert_eq!(retracted.state, OperationState::Retracted);
    let sources = SourceRepository::new(client.clone());
    let kept = sources
        .get_with_deleted("erase-a", &original)
        .await
        .unwrap()
        .expect("retraction keeps the original row");
    assert!(kept.base.deleted_at.is_none());
    assert_eq!(kept.metadata, metadata);
    let mut revived = request("erase-a", "adopted-owner");
    revived.revision_id = "r2".into();
    revived.expected = SourcePrecondition::Generation(retracted.source_generation);
    revived.idempotency_key = "restore-adopted".into();
    revived.request_fingerprint = "restore-adopted-content".into();
    revived.authorized = repository
        .authorization_snapshot("erase-a", &owner.source_id)
        .await
        .unwrap();
    revived.reactivate = true;
    Box::pin(repository.accept(revived))
        .await
        .expect("the owner restores");
    assert_eq!(
        repository
            .head("erase-a", &owner.source_id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Active
    );
    assert!(sources
        .get_with_deleted("erase-a", &original)
        .await
        .unwrap()
        .is_some());
}

/// Erasure removes the headless original with its document: its copy of the
/// document's content goes too.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn headless_original_is_erased_with_its_document(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "erased-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "erased").await;
    let (external, metadata) = original_of(&document);
    let original = headless_original(&client, external, metadata).await;
    let mut erase = mutation(&repository, &owner, "erase-adopted").await;
    erase.authorized_document = Some(document.clone());
    assert_eq!(
        repository.erase_live(erase).await.expect("erased").state,
        OperationState::Erased
    );
    assert!(crate::DocRepository::new(client.clone())
        .get("erase-a", &document.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(SourceRepository::new(client.clone())
        .get_with_deleted("erase-a", &original)
        .await
        .unwrap()
        .is_none());
}

/// A headless row that only mentions the document (not as its own original)
/// does not block retraction and is left alone. (Erasure refuses naming it:
/// a surviving reference to an erased id fails the history authority. That
/// refusal comes from the purge, after the erasure reservation.)
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn headless_mention_is_skipped(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "mentioned-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "mentioned").await;
    let mention = headless_original(
        &client,
        "doc-keyed-elsewhere".into(),
        serde_json::json!({"supersedes_doc": document.base.id.to_string()}),
    )
    .await;
    let mut retract = mutation(&repository, &owner, "retract-mentioned").await;
    retract.authorized_document = Some(document.clone());
    assert_eq!(
        repository
            .retract(retract)
            .await
            .expect("not refused")
            .state,
        OperationState::Retracted
    );
    assert!(SourceRepository::new(client.clone())
        .get_with_deleted("erase-a", &mention)
        .await
        .unwrap()
        .is_some());
}

/// Headless original plus a source with its own head: refused, naming only
/// the headed one.
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn mixed_dependents_name_only_headed(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "mixed-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "mixed").await;
    let (external, metadata) = original_of(&document);
    headless_original(&client, external, metadata).await;
    let mut live = request("erase-a", "mixed-live");
    live.source.metadata =
        serde_json::json!({"_manual_doc": {"doc_id": document.base.id.to_string()}});
    let live = Box::pin(repository.accept(live)).await.unwrap();
    let mut retract = mutation(&repository, &owner, "retract-mixed").await;
    retract.authorized_document = Some(document.clone());
    match repository.retract(retract).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![live.source_id.to_string()]);
        }
        other => panic!("expected only the headed dependent, got {other:?}"),
    }
}

/// A headless original that another source's publication manifest names is
/// not this plan's to remove: refused, naming that source.
#[tokio::test]
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn surreal_headless_original_of_another_publication_refuses() {
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "shared-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "shared").await;
    let (external, metadata) = original_of(&document);
    let original = headless_original(&client, external, metadata).await;
    let other = RecordId::new_v4(TableName::Source);
    let payload = serde_json::json!({
        "publication": {"source_id": other.to_string()},
        "historical_adoption": {"documents": {"doc:other": {"original_source_id": original.to_string()}}}
    })
    .to_string();
    client
        .query_bind_checked(
            "CREATE source_publication_manifest:shared_original CONTENT { space_id: 'erase-a', payload: $payload };",
            crate::bindings! { "payload" => payload },
        )
        .await
        .unwrap();
    let mut retract = mutation(&repository, &owner, "retract-shared").await;
    retract.authorized_document = Some(document.clone());
    match repository.retract(retract).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![other.to_string()]);
        }
        other => panic!("expected the other publication as dependent, got {other:?}"),
    }
}

/// A refused erasure leaves no durable state: no intent, the space is not
/// stuck in recovery, and recovery has nothing to do. Covers a headed
/// dependent and a headless mention (refused only by the physical closure).
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn refused_erasure_leaves_no_reservation(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let owner = Box::pin(repository.accept(request("erase-a", "preflight-owner")))
        .await
        .unwrap();
    let document = owned_document(&client, &owner.source_id, "preflight").await;
    let mention = headless_original(
        &client,
        "doc-keyed-elsewhere".into(),
        serde_json::json!({"supersedes_doc": document.base.id.to_string()}),
    )
    .await;
    let mut erase = mutation(&repository, &owner, "erase-preflight").await;
    erase.authorized_document = Some(document.clone());
    match repository.erase_live(erase).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert_eq!(ids, vec![mention.to_string()]);
        }
        other => panic!("expected a clean typed refusal, got {other:?}"),
    }
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    repository
        .recover_pending_erasures()
        .await
        .expect("nothing to recover");
    // The space is usable: a fresh authorization snapshot and a live dependent's
    // refusal behave as before.
    let mut live = request("erase-a", "preflight-live");
    live.source.metadata =
        serde_json::json!({"_manual_doc": {"doc_id": owner.source_id.to_string()}});
    let live = Box::pin(repository.accept(live)).await.unwrap();
    let mut erase = mutation(&repository, &owner, "erase-preflight-live").await;
    erase.authorized_document = Some(document.clone());
    match repository.erase_live(erase).await {
        Err(crate::StorageError::SourceHasDependents(ids)) => {
            assert!(ids.contains(&live.source_id.to_string()));
        }
        other => panic!("expected a clean typed refusal, got {other:?}"),
    }
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    assert_eq!(
        repository
            .head("erase-a", &owner.source_id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Active
    );
}

macro_rules! both_backends {
    ($embedded:ident,$surreal:ident,$scenario:ident) => {
        #[tokio::test]
        async fn $embedded() {
            $scenario(true).await;
        }
        #[tokio::test]
        async fn $surreal() {
            $scenario(false).await;
        }
    };
}
both_backends!(
    embedded_refused_erasure_leaves_no_reservation,
    surreal_refused_erasure_leaves_no_reservation,
    refused_erasure_leaves_no_reservation
);
both_backends!(
    embedded_headless_original_follows_its_document_on_retraction,
    surreal_headless_original_follows_its_document_on_retraction,
    headless_original_follows_its_document_on_retraction
);
both_backends!(
    embedded_headless_original_is_erased_with_its_document,
    surreal_headless_original_is_erased_with_its_document,
    headless_original_is_erased_with_its_document
);
both_backends!(
    embedded_headless_mention_is_skipped,
    surreal_headless_mention_is_skipped,
    headless_mention_is_skipped
);
both_backends!(
    embedded_mixed_dependents_name_only_headed,
    surreal_mixed_dependents_name_only_headed,
    mixed_dependents_name_only_headed
);
both_backends!(
    embedded_two_step_retraction_still_refused,
    surreal_two_step_retraction_still_refused,
    two_step_retraction_still_refused
);
both_backends!(
    embedded_dependent_source_refuses_with_its_id,
    surreal_dependent_source_refuses_with_its_id,
    dependent_source_refuses_with_its_id
);
both_backends!(
    embedded_stale_authorization_and_cas,
    surreal_stale_authorization_and_cas,
    stale_and_cross_space_refuse_without_intent
);
both_backends!(
    embedded_full_erasure_and_new_incarnation,
    surreal_full_erasure_and_new_incarnation,
    erasure_closure_and_fresh_incarnation
);
both_backends!(
    embedded_durable_fault_boundaries,
    surreal_durable_fault_boundaries,
    fault_boundaries_recover
);
both_backends!(
    embedded_guarded_retraction_restore,
    surreal_guarded_retraction_restore,
    retraction_is_reversible_and_keeps_payload
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn shared_support_scrub_keeps_baseline(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "shared-source"))
        .await
        .unwrap();
    let mut baseline = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "authoritative".into(),
        ),
        EntityType::new("project"),
        "Independent original name".into(),
    );
    baseline.aliases = vec!["Independent alias".into()];
    baseline
        .base
        .provenance
        .sources
        .push(accepted.source_id.clone());
    EntityRepository::new(client.clone())
        .create(baseline.clone())
        .await
        .unwrap();
    // Explicitly seed an A-format certified support fixture. The erasure request,
    // reservation, journal, purge and completion still execute through public APIs.
    let support = SourceEffectSupport {
        last_commit_id: None,
        space_id: "erase-a".into(),
        source_id: accepted.source_id.clone(),
        source_revision: "r1".into(),
        record_id: baseline.base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent: true,
        record_fingerprint: crate::canonical_commit::source_support_fingerprint(&baseline).unwrap(),
    };
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, &support))
            .await
            .unwrap();
    } else {
        let mut bindings = crate::bindings! {};
        let mut sql = String::new();
        crate::canonical_commit::append_existing_support_sql(
            &mut sql,
            &mut bindings,
            "shared_fixture",
            &support,
        )
        .unwrap();
        client.query_bind_checked(&sql, bindings).await.unwrap();
    }
    let mutate = mutation(&repository, &accepted, "erase-shared").await;
    repository.erase_live(mutate).await.unwrap();
    let after = EntityRepository::new(client.clone())
        .get("erase-a", &baseline.base.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.display_name, baseline.display_name);
    assert_eq!(after.aliases, baseline.aliases);
    assert!(after.base.provenance.sources.is_empty());
    assert!(
        repository
            .support_for_record("erase-a", &baseline.base.id)
            .await
            .unwrap()
            .is_empty(),
        "the erased source loses its support even when the independent fact survives"
    );
}
/// A shared row that still names the erased source outside the scrubbable
/// lineage fields refuses the erasure before any reservation: no intent, no
/// recovery work, the space stays usable and the source stays active.
#[expect(
    clippy::panic,
    reason = "Unexpected refusals are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn shared_semantic_refusal_leaves_no_reservation(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = Box::pin(repository.accept(request("erase-a", "semantic-source")))
        .await
        .unwrap();
    let mut shared = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "authoritative".into(),
        ),
        EntityType::new("project"),
        "Independent name".into(),
    );
    shared
        .base
        .provenance
        .sources
        .push(accepted.source_id.clone());
    shared.summary = Some(accepted.source_id.to_string());
    EntityRepository::new(client.clone())
        .create(shared.clone())
        .await
        .unwrap();
    let support = SourceEffectSupport {
        last_commit_id: None,
        space_id: "erase-a".into(),
        source_id: accepted.source_id.clone(),
        source_revision: "r1".into(),
        record_id: shared.base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent: true,
        record_fingerprint: crate::canonical_commit::source_support_fingerprint(&shared).unwrap(),
    };
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, &support))
            .await
            .unwrap();
    } else {
        let mut bindings = crate::bindings! {};
        let mut sql = String::new();
        crate::canonical_commit::append_existing_support_sql(
            &mut sql,
            &mut bindings,
            "semantic_fixture",
            &support,
        )
        .unwrap();
        client.query_bind_checked(&sql, bindings).await.unwrap();
    }
    let erase = mutation(&repository, &accepted, "erase-semantic").await;
    match repository.erase_live(erase).await {
        Err(crate::StorageError::Conflict(code)) => {
            assert_eq!(code, "source_erasure_shared_semantic_reference");
        }
        other => panic!("expected a clean shared-reference refusal, got {other:?}"),
    }
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    repository
        .recover_pending_erasures()
        .await
        .expect("nothing to recover");
    let _usable = mutation(&repository, &accepted, "after-semantic-refusal").await;
    assert_eq!(
        repository
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Active
    );
}
both_backends!(
    embedded_shared_semantic_refusal_leaves_no_reservation,
    surreal_shared_semantic_refusal_leaves_no_reservation,
    shared_semantic_refusal_leaves_no_reservation
);

/// The early return covers exactly the deterministic and stale refusals.
#[test]
fn erasure_refusal_classification() {
    assert!(refuses_before_reservation(
        &crate::StorageError::SourceHasDependents(vec![])
    ));
    for code in CLEAN_ERASURE_REFUSALS {
        assert!(refuses_before_reservation(&crate::StorageError::Conflict(
            (*code).into()
        )));
    }
    for code in [
        "contact_survival_support_writer_changed",
        "source_erasure_membership_names_surviving_record",
    ] {
        assert!(!refuses_before_reservation(&crate::StorageError::Conflict(
            code.into()
        )));
    }
    assert!(!refuses_before_reservation(
        &crate::StorageError::DataIntegrityError("x".into())
    ));
}

both_backends!(
    embedded_shared_support_keeps_baseline,
    surreal_shared_support_keeps_baseline,
    shared_support_scrub_keeps_baseline
);

// Isolate ledger ownership from factual survival. The composition oracle also
// exercises these rows through the real public IndependentMutation writer.
async fn seed_two_source_audit_support(
    client: &StorageClient,
    first: &RecordId,
    second: &RecordId,
) -> RecordId {
    use elephant_types::records::{AuditAction, AuditLog};
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::AuditLog),
        "erase-a".into(),
        "independent-owner".into(),
    );
    base.provenance.sources = vec![first.clone(), second.clone()];
    let audit = AuditLog {
        base,
        action: AuditAction::Update,
        actor: "independent-owner".into(),
        record: first.clone(),
        before: Some(serde_json::json!({"source_id": first})),
        after: Some(serde_json::json!({"source_id": second})),
        timestamp: Utc::now(),
        reason: None,
    };
    crate::AuditLogRepository::new(client.clone())
        .create(audit.clone())
        .await
        .unwrap();
    for (index, source) in [first, second].into_iter().enumerate() {
        let support = SourceEffectSupport {
            space_id: "erase-a".into(),
            source_id: source.clone(),
            source_revision: "r1".into(),
            record_id: audit.base.id.clone(),
            // An independent flag cannot keep a ledger whose actual row is gone.
            historical_origin: None,
            historical_unknown: None,
            independent: true,
            record_fingerprint: crate::canonical_commit::source_support_fingerprint(&audit)
                .unwrap(),
            last_commit_id: None,
        };
        if let Some(store) = client.embedded_store() {
            store
                .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, &support))
                .await
                .unwrap();
        } else {
            let mut bindings = crate::bindings! {};
            let mut sql = String::new();
            crate::canonical_commit::append_existing_support_sql(
                &mut sql,
                &mut bindings,
                &format!("audit_support_fixture_{index}"),
                &support,
            )
            .unwrap();
            client.query_bind_checked(&sql, bindings).await.unwrap();
        }
    }
    audit.base.id
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn physical_audit_deletion_removes_every_source_support(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let first = repository
        .accept(request("erase-a", "audit-first"))
        .await
        .unwrap();
    let second = repository
        .accept(request("erase-a", "audit-second"))
        .await
        .unwrap();
    let audit = seed_two_source_audit_support(&client, &first.source_id, &second.source_id).await;
    assert_eq!(
        repository
            .support_for_record("erase-a", &audit)
            .await
            .unwrap()
            .len(),
        2
    );
    let survivor_head = repository.head("erase-a", &first.source_id).await.unwrap();
    // Read-only retraction planning must not remove A's support while retaining
    // the audit payload. The physical erase below has a different obligation.
    let retraction = repository
        .prepare_lifecycle_plan("erase-a", &second.source_id, false)
        .await
        .unwrap();
    assert!(retraction.support_deletes.iter().all(|row| {
        row.value
            .get("source_id")
            .and_then(serde_json::Value::as_str)
            != Some(first.source_id.to_string().as_str())
    }));
    repository
        .erase_live(mutation(&repository, &second, "erase-shared-audit").await)
        .await
        .unwrap();
    assert_eq!(
        repository.head("erase-a", &first.source_id).await.unwrap(),
        survivor_head
    );
    assert!(repository
        .support_for_record("erase-a", &audit)
        .await
        .unwrap()
        .is_empty());
    let inventory = repository.inventory("erase-a", true).await.unwrap();
    assert!(!inventory
        .iter()
        .any(|row| row.record_id.as_ref() == Some(&audit)));
    assert!(!inventory
        .iter()
        .any(|row| row.table == "source_effect_support"
            && row
                .value
                .get("record_id")
                .and_then(serde_json::Value::as_str)
                == Some(audit.to_string().as_str())));
    assert!(client.recovery_status().ready);
}
both_backends!(
    embedded_physical_audit_deletion_removes_every_source_support,
    surreal_physical_audit_deletion_removes_every_source_support,
    physical_audit_deletion_removes_every_source_support
);

// Reproduce the original committed-purge omission using the real reserved
// transaction and journal writer. Only the obsolete support selection differs;
// no membership, history proof, readiness state, or native row is fabricated.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn commit_original_orphan_audit_transaction(
    exclusive: &StorageClient,
    intent: &ErasureIntent,
    surviving: &RecordId,
    audit: &RecordId,
) -> StorageResult<()> {
    let repository = SourcePublicationRepository::new(exclusive.clone());
    crate::reference_fence::reserve_reference_guard(exclusive, "erase-a", intent).await?;
    let observed = crate::reference_fence::reference_guard_revision(exclusive, "erase-a").await?;
    let head = repository.head("erase-a", &intent.source_id).await?;
    let mut plan = repository
        .prepare_lifecycle_plan("erase-a", &intent.source_id, true)
        .await?;
    repository
        .prepare_lifecycle_support_continuations(
            "erase-a",
            &intent.source_id,
            &intent.intent_id,
            &mut plan,
            true,
        )
        .await?;
    let count = plan.support_deletes.len();
    plan.support_deletes.retain(|row| {
        !(row
            .value
            .get("source_id")
            .and_then(serde_json::Value::as_str)
            == Some(surviving.to_string().as_str())
            && row
                .value
                .get("record_id")
                .and_then(serde_json::Value::as_str)
                == Some(audit.to_string().as_str()))
    });
    assert_eq!(plan.support_deletes.len() + 1, count);
    assert!(plan
        .deletes
        .iter()
        .any(|row| row.record_id.as_ref() == Some(audit)));
    let memberships = repository.persist_plan_reference_membership(intent, &plan)?;
    let audit_token = crate::reference_fence::reference_identity_token(
        exclusive.erasure_journal()?.identity(),
        "erase-a",
        exclusive.erasure_journal()?.reference_key_bytes(),
        &crate::surreal::thing_from_record_id(audit),
    )?;
    assert!(memberships.contains(&audit_token));
    repository
        .commit_physical_purge(
            "erase-a",
            &intent.source_id,
            &intent.intent_id,
            &plan,
            head.as_ref(),
            &memberships,
            &observed,
            ErasureFault::None,
        )
        .await?;
    let inventory = repository.inventory("erase-a", true).await?;
    assert!(!inventory
        .iter()
        .any(|row| row.record_id.as_ref() == Some(audit)));
    assert!(inventory
        .iter()
        .any(|row| row.table == "source_effect_support"
            && row
                .value
                .get("source_id")
                .and_then(serde_json::Value::as_str)
                == Some(surviving.to_string().as_str())
            && row
                .value
                .get("record_id")
                .and_then(serde_json::Value::as_str)
                == Some(audit.to_string().as_str())));
    Err(injected_fault())
}

#[expect(
    clippy::large_futures,
    reason = "Preserve the original future construction and polling shape exercised by this regression."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn commit_original_orphan_audit_purge(
    client: &StorageClient,
    erased: &OperationReceipt,
    surviving: &RecordId,
    audit: &RecordId,
) {
    let repository = SourcePublicationRepository::new(client.clone());
    repository
        .erase_live_with_fault(
            mutation(&repository, erased, "interrupt-orphan-audit").await,
            ErasureFault::AfterJournal,
        )
        .await
        .unwrap_err();
    let intent = client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .into_iter()
        .find(|intent| intent.source_id == erased.source_id)
        .unwrap();
    let surviving = surviving.clone();
    let audit = audit.clone();
    let failed: StorageResult<()> = client
        .with_erasure_barrier(move |exclusive| async move {
            exclusive
                .with_erasure_reservation(&intent, async {
                    commit_original_orphan_audit_transaction(
                        &exclusive, &intent, &surviving, &audit,
                    )
                    .await
                })
                .await
        })
        .await;
    assert!(failed.is_err());
    assert!(!client.recovery_status().ready);
}

#[expect(
    clippy::large_futures,
    reason = "Preserve the original future construction and polling shape exercised by this regression."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn original_purge_orphan_support_recovers_from_journal(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let first = repository
        .accept(request("erase-a", "orphan-first"))
        .await
        .unwrap();
    let second = repository
        .accept(request("erase-a", "orphan-second"))
        .await
        .unwrap();
    let audit = seed_two_source_audit_support(&client, &first.source_id, &second.source_id).await;
    let survivor_head = repository.head("erase-a", &first.source_id).await.unwrap();
    commit_original_orphan_audit_purge(&client, &second, &first.source_id, &audit).await;
    repository.recover_pending_erasures().await.unwrap();
    assert!(client.recovery_status().ready);
    assert_eq!(
        repository.head("erase-a", &first.source_id).await.unwrap(),
        survivor_head
    );
    let inventory = repository.inventory("erase-a", true).await.unwrap();
    assert!(!inventory
        .iter()
        .any(|row| row.record_id.as_ref() == Some(&audit)));
    assert!(!inventory
        .iter()
        .any(|row| row.table == "source_effect_support"
            && row
                .value
                .get("record_id")
                .and_then(serde_json::Value::as_str)
                == Some(audit.to_string().as_str())));
    assert!(repository
        .support_for_record("erase-a", &audit)
        .await
        .unwrap()
        .is_empty());
    // Once recovered, an unchanged replay must preserve the survivor and stay ready.
    repository.recover_pending_erasures().await.unwrap();
    assert!(client.recovery_status().ready);
    assert_eq!(
        repository.head("erase-a", &first.source_id).await.unwrap(),
        survivor_head
    );
}
both_backends!(
    embedded_original_purge_orphan_support_recovers_from_journal,
    surreal_original_purge_orphan_support_recovers_from_journal,
    original_purge_orphan_support_recovers_from_journal
);

#[test]
fn source_scrub_preserves_semantics_and_refuses_unattributed_payload() {
    let source = RecordId::new_v4(TableName::Source);
    let mut entity = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "independent name".into(),
    );
    entity.base.provenance.sources.push(source.clone());
    entity.aliases.push("independent alias".into());
    let mut row = CanonicalRecord::Entity(Box::new(entity.clone()));
    assert!(scrub_source_lineage(&mut row, &BTreeSet::from([source.id()])).unwrap());
    let CanonicalRecord::Entity(after) = row else {
        unreachable!()
    };
    assert_eq!(after.aliases, entity.aliases);
    assert_eq!(after.display_name, entity.display_name);
    entity.summary = Some(source.to_string());
    let mut row = CanonicalRecord::Entity(Box::new(entity.clone()));
    assert!(scrub_source_lineage(&mut row, &BTreeSet::from([source.id()])).is_err());
    // Mere prose containing an ID is not the supported complete-reference form.
    // Keep independent semantic content while removing its explicit provenance.
    entity.summary = Some(format!("independent prose mentioning {source}"));
    let expected_summary = entity.summary.clone();
    let mut row = CanonicalRecord::Entity(Box::new(entity));
    assert!(scrub_source_lineage(&mut row, &BTreeSet::from([source.id()])).unwrap());
    let CanonicalRecord::Entity(after) = row else {
        unreachable!();
    };
    assert_eq!(after.summary, expected_summary);
    assert!(after.base.provenance.sources.is_empty());
}

#[test]
fn source_scrub_takes_only_the_removed_evidence_out_of_a_truth_slot() {
    let (revision, node, kept_revision, kept_node) = (
        RecordId::new_v4(TableName::DocRevision),
        RecordId::new_v4(TableName::DocNode),
        RecordId::new_v4(TableName::DocRevision),
        RecordId::new_v4(TableName::DocNode),
    );
    let evidence = |revision: &RecordId, node: &RecordId| {
        serde_json::json!({"assertion": RecordId::new_v4(TableName::Assertion),
            "span": {"revision": revision, "node": node, "start": 0, "end": 4,
                "quote_hash": "0000"},
            "time_basis": "observed_at", "time_value": Utc::now()})
    };
    let claim = || RecordId::new_v4(TableName::Rel).to_string();
    let (shared, own, retired) = (claim(), claim(), RecordId::new_v4(TableName::Rel));
    let mut slot = serde_json::to_value(BaseFields::new(
        RecordId::new_v4(TableName::TruthSlot),
        "erase-a".into(),
        "test".into(),
    ))
    .unwrap();
    slot.as_object_mut().unwrap().extend(
        serde_json::json!({
            "slot_key": "k", "slot_type": "rel", "subject_entity": "entity:x",
            "predicate_id": "p", "computed_at": Utc::now(), "security_hash": "h",
            "current_values": [
                {"claim_id": shared, "confidence": 0.9, "status": "approved",
                 "evidence": [evidence(&revision, &node), evidence(&kept_revision, &kept_node)]},
                {"claim_id": own, "confidence": 0.8, "status": "approved",
                 "evidence": [evidence(&revision, &node)]},
                {"claim_id": retired.to_string(), "confidence": 0.7, "status": "approved",
                 "evidence": [evidence(&kept_revision, &kept_node)]},
            ],
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    let slot: elephant_types::records::TruthSlot = serde_json::from_value(slot).unwrap();
    let mut row = CanonicalRecord::TruthSlot(Box::new(slot.clone()));
    let removed = BTreeSet::from([revision.id(), node.id(), retired.id()]);
    assert!(scrub_source_lineage(&mut row, &removed).unwrap());
    let CanonicalRecord::TruthSlot(after) = row else {
        unreachable!()
    };
    assert!(after.stale && after.stale_reason.is_some());
    assert_eq!(after.current_values.len(), 1);
    assert_eq!(after.current_values[0].claim_id, shared);
    assert_eq!(after.current_values[0].evidence.len(), 1);
    // A slot that does not name what is removed keeps its state.
    let mut row = CanonicalRecord::TruthSlot(Box::new(slot));
    let other = BTreeSet::from([RecordId::new_v4(TableName::DocNode).id()]);
    assert!(!scrub_source_lineage(&mut row, &other).unwrap());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn erasure_removes_archived_work_and_staged_artifacts(embedded: bool) {
    use elephant_types::records::{
        ArtifactStatus, WorkArtifact, WorkItem, WorkItemStatus, WorkRun, WorkRunMetrics,
    };
    use elephant_types::Link;
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "work-source"))
        .await
        .unwrap();
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::WorkItem),
        "erase-a".into(),
        "test".into(),
    );
    base.updated_at = Utc::now() - chrono::Duration::days(10);
    let item = WorkItem {
        base,
        kind: "extract_assertions".into(),
        payload: serde_json::json!({"source_id":accepted.source_id,"text":"ERASE-ME-work-payload"}),
        status: WorkItemStatus::Done,
        priority: 0,
        idempotency_key: "work-erasure".into(),
        attempts: 1,
        lease_expires_at: None,
        leased_by: None,
        run_after: None,
        last_error: None,
    };
    crate::WorkItemRepository::new(client.clone())
        .create(item.clone())
        .await
        .unwrap();
    let run = WorkRun {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkRun),
            "erase-a".into(),
            "test".into(),
        ),
        work_item: Link::new(item.base.id.clone()),
        attempt: 1,
        started_at: Utc::now() - chrono::Duration::days(10),
        completed_at: Some(Utc::now() - chrono::Duration::days(10)),
        success: true,
        error: Some("ERASE-ME-run".into()),
        metrics: WorkRunMetrics::default(),
        worker_id: "test".into(),
        worker_version: "1".into(),
        model_version: None,
        prompt_id: None,
        config_hash: None,
    };
    crate::WorkRunRepository::new(client.clone())
        .create(run.clone())
        .await
        .unwrap();
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "test".into(),
        ),
        work_run: Link::new(run.base.id.clone()),
        artifact_type: "knowledge_candidates".into(),
        data: serde_json::json!({"text":"ERASE-ME-candidate"}),
        status: ArtifactStatus::Committed,
        validation_errors: None,
        validated_at: None,
        committed_at: Some(Utc::now()),
    };
    crate::WorkArtifactRepository::new(client.clone())
        .create(artifact.clone())
        .await
        .unwrap();
    crate::work_retention::archive_terminal_work(
        &client,
        Utc::now() - chrono::Duration::days(1),
        100,
    )
    .await
    .unwrap();
    let before = repository.inventory("erase-a", true).await.unwrap();
    assert!(
        before.iter().any(|row| row.table == "work_item_archive"),
        "fixture reached actual cold retention"
    );
    repository
        .erase_live(mutation(&repository, &accepted, "erase-work").await)
        .await
        .unwrap();
    let after = repository.inventory("erase-a", true).await.unwrap();
    for table in [
        "work_item",
        "work_item_archive",
        "work_run",
        "work_run_archive",
        "work_artifact",
        "work_deadletter",
    ] {
        assert!(
            !after.iter().any(|row| row.table == table
                && row.contains(&BTreeSet::from([
                    item.base.id.id(),
                    run.base.id.id(),
                    artifact.base.id.id()
                ]))),
            "private payload survives in {table}"
        );
    }
    assert!(
        crate::WorkArtifactRepository::new(client.clone())
            .create(artifact)
            .await
            .is_err(),
        "late unannotated artifact still refers to permanently erased run"
    );
}
both_backends!(
    embedded_archived_payload_erasure,
    surreal_archived_payload_erasure,
    erasure_removes_archived_work_and_staged_artifacts
);

async fn erasing_decision_input_restores_independent_baseline(embedded: bool) {
    decision_inverse_with_prior_erasure(embedded, false).await;
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn decision_inverse_with_prior_erasure(embedded: bool, restore_reserved: bool) {
    use crate::canonical_commit::{
        CanonicalCommit, CanonicalEffect, CanonicalMaintenanceContext, CanonicalPlan,
        PublishedSourceFence,
    };
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let prior_membership = if restore_reserved {
        let first = publication
            .accept(request("erase-a", "previously-erased-before-reservation"))
            .await
            .unwrap();
        publication
            .erase_live(mutation(&publication, &first, "erase-prior-to-reservation").await)
            .await
            .unwrap();
        let journal = client.erasure_journal().unwrap();
        let intent = journal
            .intents()
            .unwrap()
            .into_iter()
            .find(|intent| intent.source_id == first.source_id)
            .unwrap();
        journal.reference_membership(&intent).unwrap()
    } else {
        BTreeSet::new()
    };
    let original = request("erase-a", "decision-input");
    // Retained maintenance supports sources that predate explicit source heads.
    // Exercise its actual canonical decision boundary before accepting the source.
    let legacy = SourceRepository::new(client.clone())
        .create(original.source.clone())
        .await
        .unwrap();
    let baseline = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "authoritative".into(),
        ),
        EntityType::new("project"),
        "independently supported baseline".into(),
    );
    EntityRepository::new(client.clone())
        .create(baseline.clone())
        .await
        .unwrap();
    let mut hidden = baseline.clone();
    hidden.base.deleted_at = Some(Utc::now());
    let canonical = CanonicalRepository::new(client.clone());
    canonical
        .commit(CanonicalCommit {
            space_id: "erase-a".into(),
            commit_id: "decision-from-b".into(),
            input_fingerprint: "b-supersedes-a".into(),
            replay_output: Some(serde_json::json!({"text":"ERASE-ME-decision-payload"})),
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: crate::canonical_commit::CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources: vec![PublishedSourceFence::Legacy {
                    source: Box::new(legacy),
                }],
            }),
            plan: CanonicalPlan {
                observed_epoch: canonical.epoch("erase-a").await.unwrap(),
                dependencies: vec![CanonicalRecord::Source(Box::new(original.source.clone()))],
                effects: vec![CanonicalEffect {
                    before: Some(CanonicalRecord::Entity(Box::new(baseline.clone()))),
                    after: Some(CanonicalRecord::Entity(Box::new(hidden))),
                }],
                outbox: vec![],
                extension_effects: vec![],
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
    assert!(EntityRepository::new(client.clone())
        .get("erase-a", &baseline.base.id)
        .await
        .unwrap()
        .is_none());
    let mut accepted_request = original;
    accepted_request.authorized = publication
        .authorization_snapshot("erase-a", &accepted_request.source.base.id)
        .await
        .unwrap();
    let accepted = publication.accept(accepted_request).await.unwrap();
    let erase = mutation(&publication, &accepted, "erase-decision-input").await;
    if restore_reserved {
        publication
            .erase_live_with_fault(erase, ErasureFault::AfterAdmissionReservation)
            .await
            .unwrap_err();
        assert!(!client.recovery_status().ready);
        let guard = client
            .begin_maintenance(
                crate::recovery_barrier::RecoveryPhase::Replaying,
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap();
        let privileged = client.maintenance_client_with_guard(&guard);
        let staging = tempfile::tempdir().unwrap();
        // Actual ordinary snapshot selection retains A's anchor count and B's
        // reservation, while excluding every private membership projection.
        let snapshot = privileged
            .snapshot_bytes(&staging.path().join("reserved-backup"))
            .await
            .unwrap();
        assert!(!prior_membership.is_empty());
        for token in &prior_membership {
            assert!(!snapshot
                .windows(token.len())
                .any(|window| window == token.as_bytes()));
        }
        privileged.replace_snapshot_bytes(&snapshot).await.unwrap();
        let replay = SourcePublicationRepository::new(privileged.clone());
        replay.recover_pending_erasures().await.unwrap();
        assert!(crate::reference_fence::reference_reservations(&privileged)
            .await
            .unwrap()
            .is_empty());
        privileged.persist_restored_state().await.unwrap();
        drop(replay);
        drop(privileged);
        guard.finish();
        assert!(client.recovery_status().ready);
    } else {
        publication.erase_live(erase).await.unwrap();
    }
    let restored = EntityRepository::new(client.clone())
        .get("erase-a", &baseline.base.id)
        .await
        .unwrap()
        .expect("baseline restored by real erase transaction");
    assert_eq!(restored.display_name, baseline.display_name);
    assert_eq!(restored.base.deleted_at, None);
    let inventory = publication.inventory("erase-a", true).await.unwrap();
    assert!(!inventory
        .iter()
        .any(|row| row.table == "source_decision_receipt" || row.table == "source_commit_receipt"));
}
both_backends!(
    embedded_erase_reopens_independent_baseline,
    surreal_erase_reopens_independent_baseline,
    erasing_decision_input_restores_independent_baseline
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn old_named_snapshot_replays_real_erasure_before_ready(embedded: bool) {
    let client = client(embedded).await;
    let directory = tempfile::tempdir().unwrap();
    let backup = directory.path().join("before-erasure");
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "snapshot-source"))
        .await
        .unwrap();
    let baseline = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "authoritative".into(),
        ),
        EntityType::new("project"),
        "snapshot independent baseline".into(),
    );
    EntityRepository::new(client.clone())
        .create(baseline.clone())
        .await
        .unwrap();
    crate::snapshot::export_named(
        &client,
        &backup,
        "before-source-erasure",
        &crate::snapshot::SnapshotRetention::default(),
    )
    .await
    .unwrap();
    let erased = publication
        .erase_live(mutation(&publication, &accepted, "erase-before-restore").await)
        .await
        .unwrap();
    assert_eq!(
        publication
            .operation("erase-a", &erased.operation_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Erased
    );
    crate::snapshot::restore_named(&client, &backup, client.erasure_journal().unwrap())
        .await
        .expect("journal-aware old snapshot restore");
    assert!(client.recovery_status().ready);
    // An older backup may lose later ordinary operation history. Journal replay
    // preserves physical erasure without inventing a replacement API receipt or
    // exposing the restored acceptance as current/recoverable publication work.
    assert!(publication
        .operation("erase-a", &erased.operation_id)
        .await
        .unwrap()
        .is_none());
    let old_acceptance = publication
        .operation("erase-a", &accepted.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_acceptance.state, OperationState::Superseded);
    assert!(old_acceptance.desired_revision.is_none());
    assert!(old_acceptance.published_revision.is_none());
    assert!(!publication
        .recoverable_operations(100)
        .await
        .unwrap()
        .iter()
        .any(|operation| operation.source_id == accepted.source_id));
    assert!(SourceRepository::new(client.clone())
        .get_with_deleted("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    assert!(publication
        .revision("erase-a", &accepted.source_id, "r1")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        publication
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Erased
    );
    assert!(EntityRepository::new(client.clone())
        .get("erase-a", &baseline.base.id)
        .await
        .unwrap()
        .is_some());
}
both_backends!(
    embedded_old_snapshot_replays_real_erasure,
    surreal_old_snapshot_replays_real_erasure,
    old_named_snapshot_replays_real_erasure_before_ready
);

#[expect(
    clippy::panic,
    reason = "Unexpected native values are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn source_scoped_managed_files_and_vectors_are_physically_removed(embedded: bool) {
    use elephant_types::records::{DocMediaKind, MediaAsset};
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let mut original = request("erase-a", "asset-source");
    let asset_id = RecordId::new_v4(TableName::MediaAsset);
    let asset = MediaAsset {
        base: BaseFields::new(asset_id.clone(), "erase-a".into(), "test".into()),
        kind: DocMediaKind::Image,
        media_type: "image/png".into(),
        storage_path: elephant_types::records::media_asset::managed_asset_relative_path(&asset_id),
        size_bytes: 12,
        sha256: "opaque-hash".into(),
        payload_base64: Some("RVJBU0UtTUU=".into()),
        duration_ms: None,
        label: Some("private-media".into()),
    };
    original.source.metadata["_manual_doc"]["_intake_assets"] = serde_json::json!([asset.clone()]);
    let accepted = publication.accept(original).await.unwrap();
    crate::MediaAssetRepository::new(client.clone())
        .create(asset.clone())
        .await
        .unwrap();
    let path = elephant_types::records::media_asset::managed_asset_path(&asset_id);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"ERASE-ME-file").unwrap();
    let vector_id = Uuid::new_v4();
    let profile_id = Uuid::new_v4();
    let vector = serde_json::json!({"id":format!("emb__erasure_fixture:{vector_id}"),"space_id":"erase-a","node":accepted.source_id.to_string(),"vector":[0.1,0.2],"private":"ERASE-ME-vector"});
    let profile = serde_json::json!({"id":format!("entity_profile_embedding:{profile_id}"),"space_id":"erase-a","entity_id":RecordId::new_v4(TableName::Entity).to_string(),"source_refs":[accepted.source_id.to_string()],"vector":[0.1,0.2]});
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row("emb__erasure_fixture", vector.clone())?;
                tx.upsert_extension_row("entity_profile_embedding", profile.clone())?;
                Ok(())
            })
            .await
            .unwrap();
    } else {
        let mut native_vector = crate::surreal::json_to_surreal(vector).unwrap();
        let mut native_profile = crate::surreal::json_to_surreal(profile).unwrap();
        for row in [&mut native_vector, &mut native_profile] {
            let Value::Object(object) = row else {
                panic!("vector fixture must be a native object")
            };
            object.remove("id");
        }
        client
            .query_bind_checked(
                "CREATE $vector_id CONTENT $vector; CREATE $profile_id CONTENT $profile;",
                crate::bindings! {
                    "vector_id" => control_thing("emb__erasure_fixture", &vector_id.to_string()),
                    "vector" => native_vector,
                    "profile_id" => control_thing("entity_profile_embedding", &profile_id.to_string()),
                    "profile" => native_profile,
                },
            )
            .await
            .unwrap();
    }
    publication
        .erase_live(mutation(&publication, &accepted, "erase-files-vectors").await)
        .await
        .unwrap();
    assert!(
        !path.exists(),
        "managed payload must be physically removed before completion"
    );
    assert!(crate::MediaAssetRepository::new(client.clone())
        .get("erase-a", &asset_id)
        .await
        .unwrap()
        .is_none());
    let rows = publication.inventory("erase-a", true).await.unwrap();
    assert!(!rows.iter().any(|row| row.table == "emb__erasure_fixture"
        || row.table == "entity_profile_embedding"
        || row.table == "source_erasure_files"));
}
both_backends!(
    embedded_managed_files_and_vectors_erased,
    surreal_managed_files_and_vectors_erased,
    source_scoped_managed_files_and_vectors_are_physically_removed
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn replacement_plan_reuse_is_single_use_and_epoch_bound(embedded: bool) {
    use std::sync::atomic::Ordering;
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "reuse"))
        .await
        .unwrap();
    let head = repository
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .unwrap();
    let fence = PublicationFence {
        source_id: accepted.source_id.clone(),
        generation: head.generation.clone(),
        revision_id: head.desired_revision.clone().unwrap(),
        operation_id: head.operation_id.clone(),
    };
    // Other tests run in parallel; only this test's source counts, so compare
    // epochs and the global counter only as a lower bound.
    let reuse_baseline = REPLACEMENT_REUSES.load(Ordering::SeqCst);
    with_replacement_reuse(async {
        let first = repository
            .prepare_source_replacement("erase-a", &fence)
            .await
            .unwrap();
        let reused = repository
            .prepare_source_replacement("erase-a", &fence)
            .await
            .unwrap();
        assert!(REPLACEMENT_REUSES.load(Ordering::SeqCst) > reuse_baseline);
        assert_eq!(first.plan.observed_epoch, reused.plan.observed_epoch);
        // A write that advances the epoch makes a cached plan unusable.
        repository
            .prepare_source_replacement("erase-a", &fence)
            .await
            .unwrap();
        repository
            .accept(request("erase-a", "epoch-mover"))
            .await
            .unwrap();
        let fresh = repository
            .prepare_source_replacement("erase-a", &fence)
            .await
            .unwrap();
        assert_ne!(fresh.plan.observed_epoch, first.plan.observed_epoch);
    })
    .await;
}
both_backends!(
    embedded_replacement_plan_reuse,
    surreal_replacement_plan_reuse,
    replacement_plan_reuse_is_single_use_and_epoch_bound
);

tokio::task_local! {
    pub(super) static MOVE_REFERENCE: std::cell::Cell<usize>;
    pub(super) static DURING_CLOSURE: std::cell::RefCell<Option<AcceptSourceRevision>>;
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn replacement_rechecks_unrelated_and_new_reverse_edges(embedded: bool) {
    let _mode = (!embedded).then(|| {
        crate::reference_targets::tests::with_mode(crate::reference_targets::ClosureMode::Indexed)
    });
    for dependent in [false, true] {
        let client = client(embedded).await;
        let repository = SourcePublicationRepository::new(client.clone());
        let accepted = repository
            .accept(request("erase-a", "target"))
            .await
            .unwrap();
        let head = repository
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .unwrap();
        let fence = PublicationFence {
            source_id: accepted.source_id.clone(),
            generation: head.generation.clone(),
            revision_id: head.desired_revision.clone().unwrap(),
            operation_id: head.operation_id.clone(),
        };
        let canonical = CanonicalRepository::new(client);
        let old = canonical.epoch("erase-a").await.unwrap();
        let mut other = request("erase-a", "arrived-during-scan");
        if dependent {
            other.source.metadata =
                serde_json::json!({"_manual_doc": {"doc_id": accepted.source_id.to_string()}});
        }
        let result = Box::pin(DURING_CLOSURE.scope(
            std::cell::RefCell::new(Some(other)),
            with_replacement_reuse(async {
                repository
                    .prepare_source_replacement("erase-a", &fence)
                    .await
            }),
        ))
        .await;
        let current = canonical.epoch("erase-a").await.unwrap();
        assert_ne!(current, old);
        if dependent {
            assert!(matches!(
                result,
                Err(crate::StorageError::SourceHasDependents(_))
            ));
        } else {
            assert_eq!(result.unwrap().plan.observed_epoch, current);
        }
    }
}
both_backends!(
    embedded_replacement_rechecks_changes,
    surreal_replacement_rechecks_changes,
    replacement_rechecks_unrelated_and_new_reverse_edges
);

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn surreal_publication_batches_match_scalar_rows() {
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let entities = EntityRepository::new(client.clone());
    let mut ids = BTreeSet::new();
    for i in 0..65 {
        let id = RecordId::new_v4(TableName::Entity);
        let entity = Entity::new(
            BaseFields::new(id.clone(), "erase-a".into(), "test".into()),
            EntityType::new("project"),
            format!("project {i}"),
        );
        entities.create(entity).await.unwrap();
        ids.insert(id);
    }
    ids.insert(RecordId::new_v4(TableName::Entity));
    let rows = repository
        .publication_rows("erase-a", ids.clone())
        .await
        .unwrap();
    assert_eq!(rows.len(), 65);
    assert!(repository
        .publication_rows("erase-b", ids)
        .await
        .unwrap()
        .is_empty());
    for (id, row) in rows {
        let expected = CanonicalRecord::load(&client, "erase-a", &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.base(), expected.base());
    }
}

#[tokio::test]
async fn replacement_plans_are_not_cached_outside_the_scope() {
    // Without the scope the task-local is absent: nothing is stored or reused.
    assert!(REPLACEMENT_REUSE.try_with(|_| ()).is_err());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn lifecycle_inventory_is_one_snapshot_at_the_current_epoch(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    repository
        .accept(request("erase-a", "snapshot"))
        .await
        .unwrap();
    let epoch = CanonicalRepository::new(client.clone())
        .epoch("erase-a")
        .await
        .unwrap();
    let (rows, snapshot_epoch) = repository.inventory_at("erase-a", false).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(snapshot_epoch.as_deref(), Some(epoch.as_str()));
}
both_backends!(
    embedded_inventory_snapshot_epoch,
    surreal_inventory_snapshot_epoch,
    lifecycle_inventory_is_one_snapshot_at_the_current_epoch
);

/// Raw stored rows of `table`, vectors included (no inventory projection).
async fn raw_extension_rows(client: &StorageClient, table: &str) -> Vec<serde_json::Value> {
    let mut rows = if let Some(store) = client.embedded_store() {
        let table = table.to_owned();
        store
            .mutate(move |tx| {
                Ok(tx
                    .scan_extension_rows(&table)?
                    .into_iter()
                    .map(|(_, row)| row)
                    .collect::<Vec<_>>())
            })
            .await
            .unwrap()
    } else {
        let mut response = client
            .query_bind_checked(
                &format!("SELECT * FROM {table}"),
                std::collections::BTreeMap::<String, Value>::new(),
            )
            .await
            .unwrap();
        let value: surrealdb::Value = response.take(0).unwrap();
        let Value::Array(values) = value.into_inner() else {
            panic!("rows are an array")
        };
        values
            .0
            .into_iter()
            .map(|row| serde_json::Value::String(row.to_string()))
            .collect()
    };
    rows.sort_by_key(ToString::to_string);
    rows
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn non_physical_lifecycle_keeps_vector_rows_identical(embedded: bool) {
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "vector-retract"))
        .await
        .unwrap();
    let partition = elephant_embeddings::PartitionKey::new(
        "household-v1".into(),
        "L1".into(),
        "text-v1".into(),
        16,
    )
    .unwrap()
    .table_name();
    let vector = (0..16)
        .map(|i| f64::from(i) / 7.0 + 0.125)
        .collect::<Vec<_>>();
    let mut fixtures = Vec::new();
    for table in ["emb__erasure_fixture", partition.as_str()] {
        let id = Uuid::new_v4();
        let row = serde_json::json!({
            "space_id": "erase-a",
            "node": accepted.source_id.to_string(),
            "vector": vector,
        });
        if let Some(store) = client.embedded_store() {
            let mut row = row.clone();
            row["id"] = serde_json::json!(format!("{table}:{id}"));
            let table = table.to_owned();
            store
                .mutate(move |tx| {
                    tx.upsert_extension_row(&table, row)
                        .map(|_| ())
                        .map_err(Into::into)
                })
                .await
                .unwrap();
        } else {
            client
                .query_bind_checked(
                    "CREATE $id CONTENT $row;",
                    crate::bindings! {
                        "id" => control_thing(table, &id.to_string()),
                        "row" => crate::surreal::json_to_surreal(row).unwrap(),
                    },
                )
                .await
                .unwrap();
        }
        fixtures.push(table.to_owned());
    }
    let mut before = Vec::new();
    for table in &fixtures {
        before.push(raw_extension_rows(&client, table).await);
    }
    assert!(before.iter().all(|rows| rows.len() == 1));
    // Retraction runs the same non-physical lifecycle plan as replacement.
    publication
        .retract(mutation(&publication, &accepted, "retract-keeps-vectors").await)
        .await
        .unwrap();
    let mut after = Vec::new();
    for table in &fixtures {
        after.push(raw_extension_rows(&client, table).await);
    }
    assert_eq!(
        before, after,
        "a vector row changed under a non-physical lifecycle"
    );
}
both_backends!(
    embedded_non_physical_lifecycle_keeps_vectors,
    surreal_non_physical_lifecycle_keeps_vectors,
    non_physical_lifecycle_keeps_vector_rows_identical
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn concurrent_identical_retraction_has_one_receipt(embedded: bool) {
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "same-retract"))
        .await
        .unwrap();
    let request = mutation(&publication, &accepted, "identical-retract").await;
    let (left, right) = tokio::join!(
        publication.retract(request.clone()),
        publication.retract(request)
    );
    assert_eq!(left.unwrap(), right.unwrap());
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
}
both_backends!(
    embedded_concurrent_retract_replays,
    surreal_concurrent_retract_replays,
    concurrent_identical_retraction_has_one_receipt
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn replacement_prefix_retires_support_without_publishing(embedded: bool) {
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "replacement-prefix"))
        .await
        .unwrap();
    let mut derived = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "extractor".into(),
        ),
        EntityType::new("project"),
        "only supported by the old source".into(),
    );
    derived
        .base
        .provenance
        .sources
        .push(accepted.source_id.clone());
    EntityRepository::new(client.clone())
        .create(derived.clone())
        .await
        .unwrap();
    let support = SourceEffectSupport {
        last_commit_id: None,
        space_id: "erase-a".into(),
        source_id: accepted.source_id.clone(),
        source_revision: "r0".into(),
        record_id: derived.base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent: false,
        record_fingerprint: crate::canonical_commit::source_support_fingerprint(&derived).unwrap(),
    };
    // Finalization updates an already-existing validated artifact. Its support
    // therefore has an independent baseline, while its immutable publication
    // fence remains source-owned operational data, not a shared semantic fact.
    let mut artifact_base = BaseFields::new(
        RecordId::new_v4(TableName::WorkArtifact),
        "erase-a".into(),
        "extractor".into(),
    );
    artifact_base
        .provenance
        .sources
        .push(accepted.source_id.clone());
    let artifact = WorkArtifact {
        base: artifact_base,
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "source_metadata".into(),
        data: serde_json::json!({
            "publication": {"source_id": accepted.source_id, "revision_id": "r0"},
            "text": "ERASE-ME-old-source-metadata"
        }),
        status: ArtifactStatus::Committed,
        validation_errors: None,
        validated_at: Some(Utc::now()),
        committed_at: Some(Utc::now()),
    };
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    artifacts.create(artifact.clone()).await.unwrap();
    let artifact_support = SourceEffectSupport {
        space_id: "erase-a".into(),
        source_id: accepted.source_id.clone(),
        source_revision: "r0".into(),
        record_id: artifact.base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent: true,
        last_commit_id: None,
        record_fingerprint: crate::canonical_commit::source_support_fingerprint(&artifact).unwrap(),
    };
    for (index, support) in [support, artifact_support].iter().enumerate() {
        if let Some(store) = client.embedded_store() {
            store
                .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, support))
                .await
                .unwrap();
        } else {
            let mut bindings = crate::bindings! {};
            let mut sql = String::new();
            crate::canonical_commit::append_existing_support_sql(
                &mut sql,
                &mut bindings,
                &format!("prefix_fixture_{index}"),
                support,
            )
            .unwrap();
            client.query_bind_checked(&sql, bindings).await.unwrap();
        }
    }
    let head = repository
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .unwrap();
    let fence = PublicationFence {
        source_id: accepted.source_id.clone(),
        generation: head.generation.clone(),
        revision_id: head.desired_revision.clone().unwrap(),
        operation_id: head.operation_id.clone(),
    };
    let prepared = repository
        .prepare_source_replacement("erase-a", &fence)
        .await
        .unwrap();
    let retirement = prepared
        .plan
        .effects
        .iter()
        .find(|effect| {
            effect
                .before
                .as_ref()
                .is_some_and(|row| row.base().id == derived.base.id)
        })
        .unwrap();
    assert!(retirement
        .after
        .as_ref()
        .unwrap()
        .base()
        .deleted_at
        .is_some());
    assert_eq!(prepared.control_deletes.len(), 2);
    assert!(prepared.control_deletes.iter().all(|(table, key)| {
        table == "source_effect_support" && key.starts_with("source_effect_support:")
    }));
    assert!(!prepared.plan.effects.iter().any(|effect| {
        effect
            .after
            .as_ref()
            .or(effect.before.as_ref())
            .is_some_and(|row| row.base().id == artifact.base.id)
    }));
    assert_eq!(
        artifacts
            .get_including_deleted("erase-a", &artifact.base.id)
            .await
            .unwrap(),
        Some(artifact.clone()),
        "replacement planning leaves the original artifact and its source fence intact"
    );
    assert!(prepared.plan.outbox.is_empty());
    assert!(!prepared.plan.effects.iter().any(|effect| {
        effect
            .after
            .as_ref()
            .or(effect.before.as_ref())
            .is_some_and(|row| row.base().id == accepted.source_id)
    }));
    assert_eq!(
        repository
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap()
            .unwrap(),
        head
    );
    assert!(EntityRepository::new(client.clone())
        .get("erase-a", &derived.base.id)
        .await
        .unwrap()
        .is_some());
    assert!(SourceRepository::new(client.clone())
        .get("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_some());
    let mut stale = fence;
    stale.generation = "stale-generation".into();
    assert!(repository
        .prepare_source_replacement("erase-a", &stale)
        .await
        .is_err());
    repository
        .erase_live(mutation(&repository, &accepted, "erase-operational-support").await)
        .await
        .unwrap();
    assert!(
        artifacts
            .get_including_deleted("erase-a", &artifact.base.id)
            .await
            .unwrap()
            .is_none(),
        "physical erasure purges source-owned operational payload despite independent support"
    );
}
both_backends!(
    embedded_source_replacement_prefix_is_read_only,
    surreal_source_replacement_prefix_is_read_only,
    replacement_prefix_retires_support_without_publishing
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn document_intent_checks_original_renderer_snapshot(embedded: bool) {
    use elephant_types::records::Doc;
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "doc-origin"))
        .await
        .unwrap();
    let documents = crate::DocRepository::new(client.clone());
    let original = Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            "erase-a".into(),
            "renderer".into(),
        ),
        title: "Original renderer output".into(),
        text: "authorized exact document".into(),
        sidecar_text: None,
        source: Some(elephant_types::Link::new(accepted.source_id.clone())),
        media_attachments: vec![],
        rendition_key: "doc-origin-r1".into(),
        metadata: serde_json::json!({}),
    };
    documents.create(original.clone()).await.unwrap();
    let mut erase = mutation(&repository, &accepted, "erase-doc-origin").await;
    erase.authorized_document = Some(original.clone());
    let mut retract = mutation(&repository, &accepted, "retract-doc-origin").await;
    retract.authorized_document = Some(original.clone());
    let mut replaced = original.clone();
    replaced.text = "concurrent renderer output".into();
    documents
        .update("erase-a", &original.base.id, replaced)
        .await
        .unwrap();
    let before = repository
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap();
    assert!(repository.erase_live(erase).await.is_err());
    assert!(repository.retract(retract).await.is_err());
    assert_eq!(
        repository
            .head("erase-a", &accepted.source_id)
            .await
            .unwrap(),
        before
    );
    assert!(client
        .erasure_journal()
        .unwrap()
        .intents()
        .unwrap()
        .is_empty());
    let mut valid = mutation(&repository, &accepted, "erase-current-doc-origin").await;
    valid.authorized_document = documents.get("erase-a", &original.base.id).await.unwrap();
    assert_eq!(
        repository.erase_live(valid).await.unwrap().state,
        OperationState::Erased
    );
    assert!(documents
        .get("erase-a", &original.base.id)
        .await
        .unwrap()
        .is_none());
}
both_backends!(
    embedded_document_origin_cannot_erase_changed_renderer,
    surreal_document_origin_cannot_erase_changed_renderer,
    document_intent_checks_original_renderer_snapshot
);

#[expect(
    clippy::panic,
    reason = "Unexpected native values are explicit failures of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn erase_reverses_declared_extension_decision(embedded: bool) {
    use crate::canonical_commit::{
        CanonicalCommit, CanonicalMaintenanceContext, CanonicalMaintenanceOrigin, CanonicalPlan,
        PublishedSourceFence,
    };
    use crate::canonical_extension::{load_extension_record, CanonicalExtensionEffect};
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let original = request("erase-a", "extension-decision-input");
    let legacy = SourceRepository::new(client.clone())
        .create(original.source.clone())
        .await
        .unwrap();
    let extension_id = Thing::from(("consumer_extension".to_string(), Uuid::new_v4().to_string()));
    let row = serde_json::json!({"id":extension_id.to_string(),"space_id":"erase-a",
        "nested":{"label":"independent-original","preserve":"baseline"}});
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row("consumer_extension", row.clone())
                    .map_err(Into::into)
            })
            .await
            .unwrap();
    } else {
        let mut native = crate::surreal::json_to_surreal(row).unwrap();
        if let Value::Object(object) = &mut native {
            object.insert("id".into(), Value::Thing(extension_id.clone()));
        }
        client
            .query_bind_checked(
                "CREATE $id CONTENT $row",
                crate::bindings! {
                    "id" => extension_id.clone(), "row" => native,
                },
            )
            .await
            .unwrap();
    }
    let before = load_extension_record(&client, "erase-a", &extension_id)
        .await
        .unwrap()
        .unwrap();
    let mut after = before.clone();
    let Value::Object(object) = &mut after else {
        panic!("extension object")
    };
    let Some(Value::Object(nested)) = object.get_mut("nested") else {
        panic!("nested object")
    };
    nested.insert("label".into(), Value::from("ERASE-ME-derived-choice"));
    let canonical = CanonicalRepository::new(client.clone());
    canonical
        .commit(CanonicalCommit {
            space_id: "erase-a".into(),
            commit_id: "extension-derived-decision".into(),
            input_fingerprint: "extension-input".into(),
            replay_output: None,
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources: vec![PublishedSourceFence::Legacy {
                    source: Box::new(legacy),
                }],
            }),
            plan: CanonicalPlan {
                observed_epoch: canonical.epoch("erase-a").await.unwrap(),
                dependencies: vec![CanonicalRecord::Source(Box::new(original.source.clone()))],
                effects: vec![],
                outbox: vec![],
                extension_effects: vec![CanonicalExtensionEffect {
                    id: extension_id.clone(),
                    before: Some(before.clone()),
                    after: Some(after),
                }],
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
    let mut acceptance = original;
    acceptance.authorized = publication
        .authorization_snapshot("erase-a", &acceptance.source.base.id)
        .await
        .unwrap();
    let accepted = publication.accept(acceptance).await.unwrap();
    publication
        .erase_live(mutation(&publication, &accepted, "erase-extension-source").await)
        .await
        .unwrap();
    assert_eq!(
        load_extension_record(&client, "erase-a", &extension_id)
            .await
            .unwrap(),
        Some(before)
    );
    assert!(publication
        .inventory("erase-a", true)
        .await
        .unwrap()
        .iter()
        .all(|row| !row.value.to_string().contains("ERASE-ME-derived-choice")));
}
both_backends!(
    embedded_erasure_reverses_native_extension_decision,
    surreal_erasure_reverses_native_extension_decision,
    erase_reverses_declared_extension_decision
);

#[test]
fn native_inventory_is_only_a_lossless_key_and_reference_search_projection() {
    let source = RecordId::new_v4(TableName::Source);
    let mut fields = BTreeMap::<String, Value>::new();
    fields.insert("type".into(), Value::from("custom-extension-kind"));
    fields.insert(
        "nullable_object".into(),
        Value::Object(surrealdb::sql::Object::from(
            BTreeMap::<String, Value>::from([("source_hint".into(), Value::None)]),
        )),
    );
    fields.insert(
        "lineage".into(),
        Value::Array(Array::from(vec![Value::Thing(
            crate::surreal::thing_from_record_id(&source),
        )])),
    );
    let projected = inventory_json(Value::Object(surrealdb::sql::Object::from(fields)));
    assert_eq!(projected["type"], "custom-extension-kind");
    assert!(projected["nullable_object"].is_object());
    assert!(contains_reference(
        &projected,
        &BTreeSet::from([source.id()])
    ));
}

#[test]
fn memoized_references_answer_like_the_reference_search() {
    let entity = RecordId::new_v4(TableName::Entity);
    let doc = RecordId::new_v4(TableName::Doc);
    let bare = Uuid::new_v4();
    let quoted = Uuid::new_v4();
    let composite = Uuid::new_v4();
    let unrelated = Uuid::new_v4();
    let values = [
        serde_json::json!({"subject": entity.to_string()}),
        serde_json::json!({"legacy": bare.to_string()}),
        serde_json::json!({"legacy": format!("u'{quoted}'")}),
        serde_json::json!({"key": format!("work_item:[u'{composite}', 'x']")}),
        serde_json::json!({"payload": serde_json::json!({"doc": doc.to_string()}).to_string()}),
        serde_json::json!({"tb": "custom_ext", "id": bare.to_string()}),
        serde_json::json!({"prose": format!("see {bare} and {entity}")}),
        serde_json::json!({"key": "source_head:abc", "nested": ["source_receipt:def"]}),
        serde_json::json!([{"source_commit_receipt:xyz": 1}]),
        serde_json::json!({
            "at": "d'2026-10-30T12:00:00Z'",
            "url": "https://example.org/a:b",
            "escaped": format!("`select`:u'{bare}'"),
            "angle": format!("⟨odd table⟩:u'{quoted}'"),
            "record": format!("entity:⟨{}⟩", entity.id()),
        }),
    ];
    let candidates = [entity.id(), doc.id(), bare, quoted, composite, unrelated];
    let key_candidates = [
        "source_head:abc",
        "source_receipt:def",
        "source_commit_receipt:xyz",
        "abc",
    ];
    let possible = key_candidates
        .iter()
        .map(|key| (*key).to_owned())
        .collect::<PossibleKeys>();
    for value in &values {
        let mut ids = BTreeSet::new();
        collect_reference_ids(value, &mut ids);
        for id in candidates {
            let removed = BTreeSet::from([id]);
            assert_eq!(
                contains_reference(value, &removed),
                ids.contains(&id),
                "{value} {id}"
            );
        }
        let mut keys = BTreeSet::new();
        collect_reference_keys(value, &possible, &mut keys);
        for key in key_candidates {
            let removed = BTreeSet::from([key.to_owned()]);
            assert_eq!(
                contains_key_reference(value, &removed),
                keys.contains(key),
                "{value} {key}"
            );
        }
    }
}

#[test]
fn indexed_keys_follow_the_growing_frontier_without_reparsing() {
    let directory = tempfile::tempdir().unwrap();
    let journal = crate::erasure_journal::ErasureJournal::open(directory.path()).unwrap();
    let claim = RecordId::new_v4(TableName::Assertion);
    let nested = serde_json::json!({
        "source_head:later": [
            {"tb":"consumer_note","id":42},
            crate::surreal::thing_from_record_id(&claim).to_string(),
            "source_operation:later",
        ],
    });
    let row = native_inventory_row(
        "consumer_note",
        Value::Object(
            BTreeMap::from([
                (
                    "id".to_owned(),
                    Value::Thing(Thing::from(("consumer_note", "original"))),
                ),
                ("payload".to_owned(), Value::from(nested.to_string())),
            ])
            .into(),
        ),
    )
    .unwrap();
    let mut cache = PublicationReferences::default();
    let mut positions = std::collections::HashMap::new();
    let mut plan = LifecyclePlan::default();
    // First pass misses. Each later removal must be detected even when
    // neither a bare UUID nor an identity token has been removed.
    for key in [
        "source_head:unrelated".to_owned(),
        "source_head:later".to_owned(),
        "source_operation:later".to_owned(),
        "consumer_note:42".to_owned(),
        claim.to_string(),
    ] {
        plan.removed_keys = BTreeSet::from([key.clone()]);
        let expected = contains_key_reference(&row.value, &plan.removed_keys);
        assert_eq!(expected, key != "source_head:unrelated", "{key}");
        assert_eq!(
            cache
                .references_removed(&mut positions, 0, &row, &journal, "home", &plan)
                .unwrap(),
            expected,
            "{key}",
        );
    }
    assert_eq!(cache.rows.len(), 1);
}

#[test]
fn memo_extracts_native_tokens_only_when_the_closure_checks_membership() {
    let directory = tempfile::tempdir().unwrap();
    let journal = crate::erasure_journal::ErasureJournal::open(directory.path()).unwrap();
    let identity = Thing::from(("consumer_note", "memo-row"));
    let row = native_inventory_row(
        "consumer_note",
        Value::Object(
            BTreeMap::from([
                ("id".to_owned(), Value::Thing(identity)),
                (
                    "payload".to_owned(),
                    Value::from(r#"{"tb":"consumer_note","id":42}"#),
                ),
            ])
            .into(),
        ),
    )
    .unwrap();
    let memo = RowReferenceMemo::prepared(
        std::slice::from_ref(&row),
        std::iter::once(row.reference_key()).collect(),
    );
    let cached = &memo.rows[0].tokens;
    let mut plan = LifecyclePlan::default();
    assert!(cached.get().is_none());
    assert!(!memo
        .references_removed(0, &row, &journal, "home", &plan)
        .unwrap());
    assert!(cached.get().is_none());

    let referenced = Thing::from(("consumer_note", surrealdb::sql::Id::Number(42)));
    plan.removed_identity_tokens.insert(
        crate::reference_fence::reference_identity_token(
            journal.identity(),
            "home",
            journal.reference_key_bytes(),
            &referenced,
        )
        .unwrap(),
    );
    plan.removed_keys.insert(row.reference_key());
    assert!(memo
        .references_removed(0, &row, &journal, "home", &plan)
        .unwrap());
    assert!(cached.get().is_none());

    plan.removed_keys.clear();
    assert!(row
        .intersects_membership(&journal, "home", &plan.removed_identity_tokens)
        .unwrap());
    assert!(memo
        .references_removed(0, &row, &journal, "home", &plan)
        .unwrap());
    assert!(cached.get().is_some());

    // The indexed finalizer can reuse the same typed payload at a different
    // position. An update under the same row ID must get a fresh projection.
    let mut indexed = PublicationReferences::default();
    for index in [0, 7] {
        assert!(indexed
            .references_removed(
                &mut std::collections::HashMap::new(),
                index,
                &row,
                &journal,
                "home",
                &plan,
            )
            .unwrap());
    }
    assert_eq!(indexed.reused, 1);
    let mut changed = row.native_value.clone().unwrap();
    let Value::Object(ref mut fields) = changed else {
        panic!("expected object")
    };
    fields.insert("payload".into(), Value::from("updated"));
    let updated = native_inventory_row("consumer_note", changed).unwrap();
    assert!(!indexed
        .references_removed(
            &mut std::collections::HashMap::new(),
            7,
            &updated,
            &journal,
            "home",
            &plan,
        )
        .unwrap());
    assert_eq!(indexed.reused, 1);
    plan.removed_keys.insert(updated.reference_key());
    assert!(indexed
        .references_removed(
            &mut std::collections::HashMap::new(),
            7,
            &updated,
            &journal,
            "home",
            &plan,
        )
        .unwrap());
}

#[test]
fn inventory_search_projection_drops_vectors_and_keeps_references() {
    let source = RecordId::new_v4(TableName::Source);
    let floats = |n: usize| {
        Value::Array(Array::from(
            (0..n)
                .map(|i| Value::from(f64::from(u32::try_from(i).unwrap()) + 0.5))
                .collect::<Vec<_>>(),
        ))
    };
    let mut fields = BTreeMap::<String, Value>::new();
    fields.insert("embedding".into(), floats(384));
    fields.insert("score_pair".into(), floats(2));
    fields.insert(
        "ids".into(),
        Value::Array(Array::from(
            (0..16).map(|i: i64| Value::from(i)).collect::<Vec<_>>(),
        )),
    );
    fields.insert(
        "nested".into(),
        Value::Object(surrealdb::sql::Object::from(
            BTreeMap::<String, Value>::from([
                ("vector".into(), floats(SEARCH_VECTOR_MIN_LEN)),
                (
                    "source".into(),
                    Value::Thing(crate::surreal::thing_from_record_id(&source)),
                ),
            ]),
        )),
    );
    let mut native = Value::Object(surrealdb::sql::Object::from(fields));
    drop_search_vectors(&mut native);
    let projected = inventory_json(native);
    assert_eq!(projected["embedding"], serde_json::json!([]));
    assert_eq!(projected["nested"]["vector"], serde_json::json!([]));
    assert_eq!(projected["score_pair"].as_array().map(Vec::len), Some(2));
    assert_eq!(projected["ids"].as_array().map(Vec::len), Some(16));
    assert!(contains_reference(
        &projected,
        &BTreeSet::from([source.id()])
    ));
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn inverse_deleted_output_seeds_erasure_closure(embedded: bool) {
    use crate::canonical_commit::{
        CanonicalCommit, CanonicalMaintenanceContext, CanonicalMaintenanceOrigin, CanonicalPlan,
        PublishedSourceFence,
    };
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let original = request("erase-a", "inverse-only-link");
    let legacy = SourceRepository::new(client.clone())
        .create(original.source.clone())
        .await
        .unwrap();
    let output = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "decision".into(),
        ),
        EntityType::new("project"),
        "ERASE-ME-exclusive-derived-output".into(),
    );
    let canonical = CanonicalRepository::new(client.clone());
    canonical
        .commit(CanonicalCommit {
            space_id: "erase-a".into(),
            commit_id: "derived-output-only".into(),
            input_fingerprint: "derived-output".into(),
            replay_output: None,
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources: vec![PublishedSourceFence::Legacy {
                    source: Box::new(legacy),
                }],
            }),
            plan: CanonicalPlan {
                observed_epoch: canonical.epoch("erase-a").await.unwrap(),
                dependencies: vec![CanonicalRecord::Source(Box::new(original.source.clone()))],
                effects: vec![CanonicalEffect {
                    before: None,
                    after: Some(CanonicalRecord::Entity(Box::new(output.clone()))),
                }],
                extension_effects: vec![],
                outbox: vec![],
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
    // This raw artifact only names the derived output. It has no source or
    // supporting revision reference that could independently seed cleanup.
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "test".into(),
        ),
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "derived_choice".into(),
        data: serde_json::json!({"output":output.base.id,"text":"ERASE-ME-dependent-artifact"}),
        status: ArtifactStatus::Committed,
        validation_errors: None,
        validated_at: None,
        committed_at: Some(Utc::now()),
    };
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    artifacts.create(artifact.clone()).await.unwrap();
    let mut acceptance = original;
    acceptance.authorized = publication
        .authorization_snapshot("erase-a", &acceptance.source.base.id)
        .await
        .unwrap();
    let accepted = publication.accept(acceptance).await.unwrap();
    publication
        .erase_live(mutation(&publication, &accepted, "erase-inverse-output").await)
        .await
        .unwrap();
    assert!(EntityRepository::new(client.clone())
        .get("erase-a", &output.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(artifacts
        .get_including_deleted("erase-a", &artifact.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(
        artifacts.create(artifact).await.is_err(),
        "inverse output has a permanent late-writer fence"
    );
}
both_backends!(
    embedded_inverse_deleted_output_has_physical_closure,
    surreal_inverse_deleted_output_has_physical_closure,
    inverse_deleted_output_seeds_erasure_closure
);

async fn nonuuid_extension_references_join_physical_closure(embedded: bool) {
    for key in ["named-row", "Luka's Ω \"quoted"] {
        erase_named_extension_reference(embedded, key).await;
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn erase_named_extension_reference(embedded: bool, key: &str) {
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "string-extension-link"))
        .await
        .unwrap();
    let id = Thing::from(("consumer_note", key));
    let row = serde_json::json!({"id":id.to_string(),"space_id":"erase-a",
        "source_id":accepted.source_id,"text":"ERASE-ME-extension"});
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row("consumer_note", row.clone())
                    .map_err(Into::into)
            })
            .await
            .unwrap();
    } else {
        let mut value = crate::surreal::json_to_surreal(row).unwrap();
        if let Value::Object(object) = &mut value {
            object.insert("id".into(), Value::Thing(id.clone()));
        }
        client
            .query_bind_checked(
                "CREATE $id CONTENT $row",
                crate::bindings! {"id"=>id.clone(),"row"=>value},
            )
            .await
            .unwrap();
    }
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "test".into(),
        ),
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "extension_decision".into(),
        data: serde_json::json!({"input":id.to_string(),"text":"ERASE-ME-named-ref"}),
        status: ArtifactStatus::Committed,
        validation_errors: None,
        validated_at: None,
        committed_at: Some(Utc::now()),
    };
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    artifacts.create(artifact.clone()).await.unwrap();
    let mut related_ids = Vec::new();
    for data in [
        serde_json::json!({"nested":serde_json::to_string(&serde_json::json!({"ref":id.to_string()})).unwrap()}),
        serde_json::json!({"lookup":{id.to_string():"ERASE-ME-reference-key"}}),
    ] {
        let mut related = artifact.clone();
        related.base.id = RecordId::new_v4(TableName::WorkArtifact);
        related.data = data;
        artifacts.create(related.clone()).await.unwrap();
        related_ids.push(related.base.id);
    }
    let mut independent_ids = Vec::new();
    for data in [
        serde_json::json!({"input":format!("{}-extra", id)}),
        serde_json::json!({"text":format!("prose mentions {id} inline")}),
    ] {
        let mut independent = artifact.clone();
        independent.base.id = RecordId::new_v4(TableName::WorkArtifact);
        independent.data = data;
        artifacts.create(independent.clone()).await.unwrap();
        independent_ids.push(independent.base.id);
    }
    publication
        .erase_live(mutation(&publication, &accepted, "erase-string-extension").await)
        .await
        .unwrap();
    assert!(artifacts
        .get_including_deleted("erase-a", &artifact.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(publication
        .inventory("erase-a", true)
        .await
        .unwrap()
        .iter()
        .all(|row| row.key != id.to_string()));
    for id in related_ids {
        assert!(artifacts
            .get_including_deleted("erase-a", &id)
            .await
            .unwrap()
            .is_none());
    }
    for id in independent_ids {
        assert!(artifacts
            .get_including_deleted("erase-a", &id)
            .await
            .unwrap()
            .is_some());
    }
}
both_backends!(
    embedded_nonuuid_extension_dependency_erasure,
    surreal_nonuuid_extension_dependency_erasure,
    nonuuid_extension_references_join_physical_closure
);

#[test]
fn erasure_dependency_keys_are_references_too() {
    let source = RecordId::new_v4(TableName::Source);
    let value = serde_json::json!({"lookup":{source.to_string(): "derived payload"}});
    assert!(contains_reference(&value, &BTreeSet::from([source.id()])));
    let value = serde_json::json!({"lookup":{"consumer_note:named-row":"derived payload"}});
    assert!(contains_key_reference(
        &value,
        &BTreeSet::from(["consumer_note:named-row".into()])
    ));
}

#[test]
fn native_key_dependencies_match_exact_serialized_references() {
    let keys = BTreeSet::from(["consumer_note:named-row".to_string()]);
    for value in [
        serde_json::json!("consumer_note:named-row"),
        serde_json::json!({"reference": "consumer_note:named-row"}),
        serde_json::json!(r#" {"reference":"consumer_note:named-row"}"#),
        serde_json::json!(r#""consumer_note:named-row""#),
    ] {
        assert!(contains_key_reference(&value, &keys), "{value}");
    }
    for value in [
        serde_json::json!("consumer_note:named-row-extra"),
        serde_json::json!("prefix-consumer_note:named-row"),
        serde_json::json!("prose mentions consumer_note:named-row inline"),
        serde_json::json!({"consumer_note:named-row-extra": "unrelated"}),
    ] {
        assert!(!contains_key_reference(&value, &keys), "{value}");
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn native_typed_extension_closure_preserves_independent_identity(embedded: bool) {
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    use surrealdb::sql::Id;
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "typed-extension-reference"))
        .await
        .unwrap();
    let string_id = Thing::from(("consumer_note", "42"));
    let number_id = Thing::from(("consumer_note".to_string(), Id::Number(42)));
    assert_ne!(string_id, number_id);
    assert_ne!(string_id.to_string(), number_id.to_string());
    for (id, source_owned) in [(&string_id, false), (&number_id, true)] {
        let mut row =
            serde_json::json!({"id":id.to_string(),"space_id":"erase-a","text":"native-identity"});
        if source_owned {
            row["source_id"] = serde_json::json!(accepted.source_id);
        }
        if let Some(store) = client.embedded_store() {
            store
                .mutate(|tx| {
                    tx.upsert_extension_row("consumer_note", row.clone())
                        .map_err(Into::into)
                })
                .await
                .unwrap();
        } else {
            let mut value = crate::surreal::json_to_surreal(row).unwrap();
            if let Value::Object(object) = &mut value {
                object.remove("id");
            }
            client
                .query_bind_checked(
                    "CREATE $id CONTENT $row",
                    crate::bindings! {"id"=>id.clone(),"row"=>value},
                )
                .await
                .unwrap();
        }
    }
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "test".into(),
        ),
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "typed_extension_reference".into(),
        data: serde_json::json!({"reference":{"tb":"consumer_note","id":42}}),
        status: ArtifactStatus::Committed,
        validation_errors: None,
        validated_at: None,
        committed_at: Some(Utc::now()),
    };
    artifacts.create(artifact.clone()).await.unwrap();
    let mut independent = artifact.clone();
    independent.base.id = RecordId::new_v4(TableName::WorkArtifact);
    independent.data = serde_json::json!({"reference":{"tb":"consumer_note","id":"42"}});
    artifacts.create(independent.clone()).await.unwrap();
    publication
        .erase_live(mutation(&publication, &accepted, "erase-numeric-extension").await)
        .await
        .unwrap();
    assert!(artifacts
        .get_including_deleted("erase-a", &artifact.base.id)
        .await
        .unwrap()
        .is_none());
    assert!(artifacts
        .get_including_deleted("erase-a", &independent.base.id)
        .await
        .unwrap()
        .is_some());
    let inventory = publication.inventory("erase-a", true).await.unwrap();
    assert!(inventory
        .iter()
        .all(|row| row.reference_key() != number_id.to_string()));
    assert!(inventory
        .iter()
        .any(|row| row.reference_key() == string_id.to_string()));
}
both_backends!(
    embedded_erasure_keeps_native_string_number_distinct,
    surreal_erasure_keeps_native_string_number_distinct,
    native_typed_extension_closure_preserves_independent_identity
);

#[test]
fn embedded_extension_physical_key_and_reference_identity_are_separate() {
    for id in [
        serde_json::json!("Luka's Ω \"quoted"),
        serde_json::json!({"tb":"consumer_note","id":42}),
        serde_json::json!({"table":"consumer_note","id":"42"}),
    ] {
        let value = serde_json::json!({"id":id,"space_id":"erase-a"});
        let native =
            crate::canonical_extension::embedded_extension_identity("consumer_note", &value)
                .unwrap();
        let row = InventoryRow {
            table: "consumer_note".into(),
            key: "original-physical-key".into(),
            native_id: Some(native.clone()),
            record_id: None,
            value,
            native_value: None,
        };
        assert_eq!(row.key, "original-physical-key");
        assert_eq!(row.reference_key(), native.to_string());
        assert!(contains_key_reference(
            &serde_json::json!({"ref":native.to_string()}),
            &BTreeSet::from([row.reference_key()])
        ));
    }
}

#[test]
fn opaque_uuid_keys_keep_native_type_and_table() {
    use surrealdb::sql::Id;
    let uuid = Uuid::new_v4();
    let string_id = Thing::from(("consumer_note".to_string(), Id::String(uuid.to_string())));
    let native_id = Thing::from(("consumer_note".to_string(), Id::Uuid(uuid.into())));
    let other_table = Thing::from(("independent_note".to_string(), Id::String(uuid.to_string())));
    let removed = BTreeSet::from([normalized_native_key(&string_id)]);
    assert!(contains_key_reference(
        &serde_json::json!(string_id.to_string()),
        &removed
    ));
    assert!(!contains_key_reference(
        &serde_json::json!(native_id.to_string()),
        &removed
    ));
    assert!(!contains_key_reference(
        &serde_json::json!(other_table.to_string()),
        &removed
    ));
}

#[test]
fn private_uuid_keys_use_typed_identity_without_changing_extension_keys() {
    use surrealdb::sql::Id;
    let uuid = Uuid::parse_str("962f31d9-5b53-5351-b4c6-9342a70ff14d").unwrap();
    for table in ["source_effect_support", "source_commit_receipt", "entity"] {
        let string = Thing::from((table.to_owned(), Id::String(uuid.to_string())));
        let native = Thing::from((table.to_owned(), Id::Uuid(uuid.into())));
        assert_eq!(normalized_native_key(&string), format!("{table}:{uuid}"));
        assert_eq!(normalized_native_key(&native), format!("{table}:{uuid}"));
    }
    let private = control_thing("source_effect_support", &uuid.to_string());
    assert!(
        private.to_string().contains('`'),
        "exercise the original native String UUID display quoting"
    );
    for identity in [
        Thing::from(("consumer_note", Id::String(uuid.to_string()))),
        Thing::from(("consumer_note", Id::Uuid(uuid.into()))),
        Thing::from(("consumer_note", Id::Number(42))),
        control_thing("source_effect_support", "not-a-uuid"),
        control_thing("source_effect_support", &format!("`{uuid}`")),
        Thing::from(("source_effect_support", Id::Number(42))),
    ] {
        assert_eq!(normalized_native_key(&identity), identity.to_string());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn native_private_string_uuid_inventory_key_deletes_only_original_control() {
    // This is a physical key/deletion seam, not publication authority. Actual
    // source replacement coverage uses the original completed contact fixtures.
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let uuid = "962f31d9-5b53-5351-b4c6-9342a70ff14d";
    let original = control_thing("source_effect_support", uuid);
    let literal_quotes = control_thing("source_effect_support", &format!("`{uuid}`"));
    assert_ne!(original, literal_quotes);
    client
        .query_bind_checked(
            "CREATE $original SET space_id=$space, identity_fixture='original'; CREATE $quoted SET space_id=$space, identity_fixture='literal quoted key';",
            crate::bindings! {
                "space" => "erase-a",
                "original" => original.clone(),
                "quoted" => literal_quotes.clone(),
            },
        )
        .await
        .unwrap();
    let inventory = repository.inventory("erase-a", true).await.unwrap();
    let original_row = inventory
        .iter()
        .find(|row| row.native_id.as_ref() == Some(&original))
        .unwrap();
    assert_eq!(original_row.key, format!("source_effect_support:{uuid}"));
    let bare_key = original_row
        .key
        .strip_prefix("source_effect_support:")
        .unwrap();
    // Exact native reconstruction used by canonical replacement retirement.
    let deletion = control_thing("source_effect_support", bare_key);
    assert_eq!(deletion, original);
    client
        .query_bind_checked(
            "DELETE $retired_control;",
            crate::bindings! { "retired_control" => deletion },
        )
        .await
        .unwrap();
    let after = repository.inventory("erase-a", true).await.unwrap();
    assert!(!after
        .iter()
        .any(|row| row.native_id.as_ref() == Some(&original)));
    let quoted_row = after
        .iter()
        .find(|row| row.native_id.as_ref() == Some(&literal_quotes))
        .unwrap();
    let before_quoted = inventory
        .iter()
        .find(|row| row.native_id.as_ref() == Some(&literal_quotes))
        .unwrap();
    assert_eq!(quoted_row.native_value, before_quoted.native_value);
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn lifecycle_events_keep_source_authorization_envelope(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let sentinel = SystemEvent {
        base: BaseFields::new(
            RecordId::new_v4(TableName::SystemEvent),
            "erase-a".into(),
            "independent".into(),
        ),
        seq: 0,
        event_type: "independent.zero".into(),
        payload: serde_json::json!({"retained":true}),
    };
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| tx.create(sentinel.clone()).map_err(Into::into))
            .await
            .unwrap();
    } else {
        client
            .query_bind_checked(
                "CREATE $id CONTENT $row",
                crate::bindings! {
                    "id"=>crate::surreal::thing_from_record_id(&sentinel.base.id),
                    "row"=>crate::SystemEventRepository::system_event_to_value(&sentinel).unwrap(),
                },
            )
            .await
            .unwrap();
    }
    for erase in [false, true] {
        let mut original = request(
            "erase-a",
            if erase {
                "classified-erase"
            } else {
                "classified-retract"
            },
        );
        original.source.base.security.policy_id = "private-domain".into();
        original.source.base.security.level = 4;
        original.source.base.security.labels = vec!["restricted".into()];
        original.source.base.security.handling = vec!["no_external".into()];
        original.source.base.subjects = vec![elephant_types::Link::new(RecordId::new_v4(
            TableName::Entity,
        ))];
        original.source.base.subjects_state = elephant_types::records::SubjectsState::Partial;
        let expected = SourceAuthorizationEnvelope::from(&original.source);
        let accepted = repository.accept(original).await.unwrap();
        let request = mutation(
            &repository,
            &accepted,
            if erase {
                "erase-classified"
            } else {
                "retract-classified"
            },
        )
        .await;
        let event_type = if erase {
            repository.erase_live(request).await.unwrap();
            "source.erased"
        } else {
            repository.retract(request).await.unwrap();
            "source.retracted"
        };
        let events = crate::SystemEventRepository::new(client.clone())
            .find_recent_by_type_since(event_type, Utc::now() - chrono::Duration::minutes(1), 10)
            .await
            .unwrap();
        let event = events
            .iter()
            .find(|event| event.payload["source_id"] == serde_json::json!(accepted.source_id))
            .unwrap();
        assert_eq!(event.base.security, expected.security);
        assert_eq!(event.base.subjects, expected.subjects);
        assert_eq!(event.base.subjects_state, expected.subjects_state);
        assert!(!event.payload.to_string().contains("ERASE-ME"));
    }
}
both_backends!(
    embedded_source_lifecycle_event_authorization,
    surreal_source_lifecycle_event_authorization,
    lifecycle_events_keep_source_authorization_envelope
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn snapshot_predating_source_keeps_journal_incarnation_fence(embedded: bool) {
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    let client = client(embedded).await;
    let directory = tempfile::tempdir().unwrap();
    let backup = directory.path().join("before-source-existed");
    crate::snapshot::export_named(
        &client,
        &backup,
        "before-source-existed",
        &crate::snapshot::SnapshotRetention::default(),
    )
    .await
    .unwrap();
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "future-erased-source"))
        .await
        .unwrap();
    publication
        .erase_live(mutation(&publication, &accepted, "erase-future-source").await)
        .await
        .unwrap();
    crate::snapshot::restore_named(&client, &backup, client.erasure_journal().unwrap())
        .await
        .unwrap();
    assert!(client.recovery_status().ready);
    assert!(publication
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    assert!(SourceRepository::new(client.clone())
        .get_with_deleted("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "late-producer".into(),
        ),
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "delayed_original_source".into(),
        data: serde_json::json!({"source_id":accepted.source_id,"text":"ERASE-ME-after-old-restore"}),
        status: ArtifactStatus::Draft,
        validation_errors: None,
        validated_at: None,
        committed_at: None,
    };
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    assert!(
        artifacts.create(artifact.clone()).await.is_err(),
        "journal-derived fence survives backup before source creation"
    );
    assert!(artifacts
        .get_including_deleted("erase-a", &artifact.base.id)
        .await
        .unwrap()
        .is_none());
}
both_backends!(
    embedded_pre_source_backup_preserves_erasure_fence,
    surreal_pre_source_backup_preserves_erasure_fence,
    snapshot_predating_source_keeps_journal_incarnation_fence
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn erasure_retains_the_current_authorized_envelope(embedded: bool) {
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "reclassified-before-erasure"))
        .await
        .unwrap();
    let sources = SourceRepository::new(client.clone());
    let mut changed = sources
        .get("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .unwrap();
    changed.base.security.policy_id = "reclassified-private".into();
    changed.base.security.level = 5;
    changed.base.security.handling = vec!["no_external".into()];
    changed.base.subjects = vec![elephant_types::Link::new(RecordId::new_v4(
        TableName::Entity,
    ))];
    changed.base.subjects_state = elephant_types::records::SubjectsState::Partial;
    let changed = sources
        .update("erase-a", &accepted.source_id, changed)
        .await
        .unwrap();
    let expected = SourceAuthorizationEnvelope::from(&changed);
    publication
        .erase_live(mutation(&publication, &accepted, "erase-reclassified-source").await)
        .await
        .unwrap();
    assert_eq!(
        publication
            .authorization("erase-a", &accepted.source_id)
            .await
            .unwrap(),
        Some(expected.clone())
    );
    let events = crate::SystemEventRepository::new(client.clone())
        .find_recent_by_type_since(
            "source.erased",
            Utc::now() - chrono::Duration::minutes(1),
            10,
        )
        .await
        .unwrap();
    let event = events
        .iter()
        .find(|event| event.payload["source_id"] == serde_json::json!(accepted.source_id))
        .unwrap();
    assert_eq!(event.base.security, expected.security);
    assert_eq!(event.base.subjects, expected.subjects);
    assert_eq!(event.base.subjects_state, expected.subjects_state);
}
both_backends!(
    embedded_erasure_keeps_reclassified_authority,
    surreal_erasure_keeps_reclassified_authority,
    erasure_retains_the_current_authorized_envelope
);

#[test]
fn native_inventory_preserves_numeric_reference_object_identity() {
    let number_id = Thing::from(("consumer_note".to_string(), surrealdb::sql::Id::Number(42)));
    let string_id = Thing::from(("consumer_note", "42"));
    let native = crate::surreal::json_to_surreal(serde_json::json!({
        "reference": {"tb":"consumer_note", "id":42}
    }))
    .unwrap();
    let projected = inventory_json(native);
    assert_eq!(projected["reference"]["id"], serde_json::json!(42));
    assert!(contains_key_reference(
        &projected,
        &BTreeSet::from([number_id.to_string()])
    ));
    assert!(!contains_key_reference(
        &projected,
        &BTreeSet::from([string_id.to_string()])
    ));
}

#[test]
fn managed_asset_inventory_accepts_domain_and_native_uuid_references() {
    let asset = RecordId::new_v4(TableName::MediaAsset);
    let native = crate::surreal::thing_from_record_id(&asset);
    for reference in [asset.to_string(), native.to_string()] {
        assert_eq!(
            managed_asset_references(&serde_json::json!({"id":reference})).unwrap(),
            BTreeSet::from([asset.clone()])
        );
        assert_eq!(
            managed_asset_references(&serde_json::json!({"asset_id":reference})).unwrap(),
            BTreeSet::from([asset.clone()])
        );
    }
    assert!(managed_asset_references(&serde_json::json!({
        "asset_id":RecordId::new_v4(TableName::Entity).to_string()
    }))
    .is_err());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn pre_source_backup_restores_private_native_membership(embedded: bool) {
    use elephant_types::records::{ArtifactStatus, WorkArtifact};
    use surrealdb::sql::Id;
    let client = client(embedded).await;
    let directory = tempfile::tempdir().unwrap();
    let backup = directory.path().join("before-native-membership");
    crate::snapshot::export_named(
        &client,
        &backup,
        "before-native-membership",
        &crate::snapshot::SnapshotRetention::default(),
    )
    .await
    .unwrap();
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "private-native-membership"))
        .await
        .unwrap();
    let number_id = Thing::from(("consumer_note", Id::Number(42)));
    let row = serde_json::json!({"id":{"tb":"consumer_note","id":42},"space_id":"erase-a","source_id":accepted.source_id,"text":"private-payload"});
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row("consumer_note", row.clone())
                    .map_err(Into::into)
            })
            .await
            .unwrap();
    } else {
        let mut row = crate::surreal::json_to_surreal(row).unwrap();
        if let Value::Object(fields) = &mut row {
            fields.remove("id");
        }
        client
            .query_bind_checked(
                "CREATE $id CONTENT $row;",
                crate::bindings! {"id"=>number_id.clone(),"row"=>row},
            )
            .await
            .unwrap();
    }
    publication
        .erase_live(mutation(&publication, &accepted, "erase-private-native").await)
        .await
        .unwrap();
    let journal = client.erasure_journal().unwrap();
    let intent = journal
        .intents()
        .unwrap()
        .into_iter()
        .find(|intent| intent.source_id == accepted.source_id)
        .unwrap();
    let token = crate::reference_fence::reference_identity_token(
        journal.identity(),
        "erase-a",
        journal.reference_key_bytes(),
        &number_id,
    )
    .unwrap();
    assert!(journal
        .reference_membership(&intent)
        .unwrap()
        .contains(&token));
    crate::snapshot::restore_named(&client, &backup, journal)
        .await
        .unwrap();
    assert!(client.recovery_status().ready);
    assert!(publication
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    let artifact = WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            "erase-a".into(),
            "late-only-native-ref".into(),
        ),
        work_run: elephant_types::Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: "only_native_identity".into(),
        data: serde_json::json!({"nested":serde_json::to_string(&serde_json::json!({"reference":{"tb":"consumer_note","id":42}})).unwrap()}),
        status: ArtifactStatus::Draft,
        validation_errors: None,
        validated_at: None,
        committed_at: None,
    };
    let artifacts = crate::WorkArtifactRepository::new(client.clone());
    assert!(artifacts.create(artifact.clone()).await.is_err());
    assert!(artifacts
        .get_including_deleted("erase-a", &artifact.base.id)
        .await
        .unwrap()
        .is_none());
    let mut independent = artifact;
    independent.base.id = RecordId::new_v4(TableName::WorkArtifact);
    independent.data = serde_json::json!({"reference":{"tb":"consumer_note","id":"42"}});
    artifacts.create(independent.clone()).await.unwrap();
    assert!(artifacts
        .get_including_deleted("erase-a", &independent.base.id)
        .await
        .unwrap()
        .is_some());
}

both_backends!(
    embedded_pre_source_backup_restores_native_membership,
    surreal_pre_source_backup_restores_native_membership,
    pre_source_backup_restores_private_native_membership
);

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn surreal_reserved_inventory_refuses_independent_task_payload_and_owner_changes() {
    use surrealdb::sql::Id;
    let client = client(false).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "reserved-native-race"))
        .await
        .unwrap();
    let owned = Thing::from(("consumer_note", Id::Number(42)));
    client.query_bind_checked("CREATE $id SET space_id='erase-a',source_id=$source,text='owned';", crate::bindings! {"id"=>owned.clone(),"source"=>crate::surreal::thing_from_record_id(&accepted.source_id)}).await.unwrap();
    // The same owner-change SQL is valid before the shared reservation.
    client
        .query_bind_checked(
            "UPDATE $id UNSET source_id;",
            crate::bindings! {"id"=>owned.clone()},
        )
        .await
        .unwrap();
    client.query_bind_checked("UPDATE $id SET source_id=$source;", crate::bindings! {"id"=>owned.clone(),"source"=>crate::surreal::thing_from_record_id(&accepted.source_id)}).await.unwrap();
    // This write has committed before admission and must enter the inventory.
    let early = Thing::from(("work_artifact", Id::Uuid(Uuid::new_v4().into())));
    client
        .query_bind_checked(
            "CREATE $id SET space_id='erase-a',reference=$owned,text='early';",
            crate::bindings! {"id"=>early.clone(),"owned"=>owned.clone()},
        )
        .await
        .unwrap();
    publication
        .erase_live_with_fault(
            mutation(&publication, &accepted, "erase-reserved-native-race").await,
            ErasureFault::AfterJournal,
        )
        .await
        .unwrap_err();
    let journal = client.erasure_journal().unwrap();
    let intent = journal
        .intents()
        .unwrap()
        .into_iter()
        .find(|intent| intent.source_id == accepted.source_id)
        .unwrap();
    let key = journal.reference_key_bytes().to_vec();
    let identity = journal.identity().to_owned();
    let database = client.db().unwrap().clone();
    let late = Thing::from(("work_artifact", Id::Uuid(Uuid::new_v4().into())));
    let late_check = late.clone();
    let owned_check = owned.clone();
    let early_check = early.clone();
    client
        .with_erasure_barrier(move |exclusive| async move {
            let repository = SourcePublicationRepository::new(exclusive.clone());
            exclusive
                .with_erasure_reservation(&intent, async {
                    crate::reference_fence::reserve_reference_guard(&exclusive, "erase-a", &intent)
                        .await?;
                    let observed =
                        crate::reference_fence::reference_guard_revision(&exclusive, "erase-a")
                            .await?;
                    let head = repository.head("erase-a", &intent.source_id).await?;
                    let plan = repository
                        .prepare_lifecycle_plan("erase-a", &intent.source_id, true)
                        .await?;
                    assert!(plan
                        .deletes
                        .iter()
                        .any(|row| row.native_id.as_ref() == Some(&early)));
                    // The raw SDK clone bypasses this StorageClient's in-memory barrier,
                    // like a distinct remote client. Tokio spawn does not inherit the
                    // admitted owner's task-local capability.
                    let changes = tokio::spawn(async move {
                        let mut before = database.query("SELECT * FROM ONLY $id;").bind(("id",owned.clone())).await.unwrap().check().unwrap();
                        let before: surrealdb::Value = before.take(0).unwrap();
                        let late_write = database
                            .query(
                                "CREATE $id SET space_id='erase-a',reference=$owned,text='late';",
                            )
                            .bind(("id", late.clone()))
                            .bind(("owned", owned.clone()))
                            .bind(("__recall_reference_key", Value::Bytes(key.clone().into())))
                            .bind(("__recall_journal_identity", identity.clone()))
                            .bind(("__recall_erasure_reservation", Value::None))
                            .await
                            .unwrap()
                            .check();
                        assert!(matches!(late_write, Err(surrealdb::Error::Db(surrealdb::error::Db::Thrown(ref message))) if message == "publication:erasure_space_reserved"));
                        let owner_change = database
                            .query("UPDATE $id UNSET source_id;")
                            .bind(("id", owned.clone()))
                            .bind(("__recall_reference_key", Value::Bytes(key.into())))
                            .bind(("__recall_journal_identity", identity))
                            .bind(("__recall_erasure_reservation", Value::None))
                            .await
                            .unwrap()
                            .check();
                        assert!(matches!(owner_change, Err(surrealdb::Error::Db(surrealdb::error::Db::Thrown(ref message))) if message == "publication:erasure_space_reserved"));
                        let mut after = database.query("SELECT * FROM ONLY $id;").bind(("id",owned)).await.unwrap().check().unwrap();
                        let after: surrealdb::Value = after.take(0).unwrap();
                        assert_eq!(before.into_inner(), after.into_inner(), "refused ownership change must leave the complete row unchanged");
                        let mut absent = database.query("SELECT * FROM ONLY $id;").bind(("id",late)).await.unwrap().check().unwrap();
                        let absent: surrealdb::Value = absent.take(0).unwrap();
                        assert!(matches!(absent.into_inner(), Value::None), "refused late write must not create any row");
                    });
                    changes.await.unwrap();
                    let memberships =
                        repository.persist_plan_reference_membership(&intent, &plan)?;
                    repository
                        .commit_physical_purge(
                            "erase-a",
                            &intent.source_id,
                            &intent.intent_id,
                            &plan,
                            head.as_ref(),
                            &memberships,
                            &observed,
                            ErasureFault::None,
                        )
                        .await?;
                    repository
                        .remove_managed_erasure_files("erase-a", &intent.source_id)
                        .await?;
                    exclusive.persist_restored_state().await?;
                    repository
                        .complete_erasure("erase-a", &intent.source_id, &plan.event_records)
                        .await?;
                    Ok(())
                })
                .await
        })
        .await
        .unwrap();
    assert!(client.recovery_status().ready);
    let rows = publication.inventory("erase-a", true).await.unwrap();
    assert!(rows
        .iter()
        .all(|row| row.native_id.as_ref().is_none_or(|id| ![
            &early_check,
            &late_check,
            &owned_check
        ]
        .contains(&id))));
    assert!(crate::reference_fence::reference_reservations(&client)
        .await
        .unwrap()
        .is_empty());
}

#[test]
fn physical_uuid_reference_matching_preserves_prose_and_extension_identity() {
    let source = RecordId::new_v4(TableName::Source);
    let removed = BTreeSet::from([source.id()]);
    for value in [
        serde_json::json!(source.to_string()),
        serde_json::json!(crate::surreal::thing_from_record_id(&source).to_string()),
        serde_json::json!(source.id().to_string()),
        serde_json::json!(source.id().simple().to_string()),
        serde_json::json!(serde_json::to_string(&serde_json::json!({"source":source})).unwrap()),
        serde_json::json!({"lookup":{source.to_string():true}}),
    ] {
        assert!(
            contains_reference(&value, &removed),
            "exact reference was missed"
        );
    }
    for value in [
        serde_json::json!(format!("a sentence mentions {source} as ordinary text")),
        serde_json::json!(format!("prefix-{}-suffix", source.id())),
        serde_json::json!(format!("{source} /* trailing prose */")),
        serde_json::json!({"note":format!("https://example.invalid/{}",source.id())}),
        serde_json::json!({"tb":"consumer_note","id":source.id().to_string()}),
        serde_json::json!(
            Thing::from(("consumer_note", source.id().to_string().as_str())).to_string()
        ),
    ] {
        assert!(
            !contains_reference(&value, &removed),
            "prose or unrelated extension identity became ownership"
        );
    }
}

async fn reserved_backup_replays_prior_membership_before_independent_inverse(embedded: bool) {
    decision_inverse_with_prior_erasure(embedded, true).await;
}

both_backends!(
    embedded_reserved_backup_replays_prior_membership_before_inverse,
    surreal_reserved_backup_replays_prior_membership_before_inverse,
    reserved_backup_replays_prior_membership_before_independent_inverse
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn ordinary_erasure_event_labels_do_not_authorize_payload_retention(embedded: bool) {
    let client = client(embedded).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let accepted = publication
        .accept(request("erase-a", "ordinary-erased-event-label"))
        .await
        .unwrap();
    let events = crate::SystemEventRepository::new(client.clone());
    let forged = SystemEvent {
        base: BaseFields::new(
            RecordId::new_v4(TableName::SystemEvent),
            "erase-a".into(),
            "ordinary-producer".into(),
        ),
        seq: events.get_latest_seq("erase-a").await.unwrap() + 1,
        event_type: "source.erased".into(),
        payload: serde_json::json!({
            "source_id": accepted.source_id,
            "text": "ERASE-ME-ordinary-event-payload",
        }),
    };
    // The normal repository grammar succeeds before erase. The label alone
    // cannot promote this content-bearing row to retained lifecycle control.
    events.create(forged.clone()).await.unwrap();
    assert!(events.get_by_id(&forged.base.id).await.unwrap().is_some());
    publication
        .erase_live(mutation(&publication, &accepted, "erase-ordinary-event-label").await)
        .await
        .unwrap();
    assert!(client.recovery_status().ready);
    assert!(events.get_by_id(&forged.base.id).await.unwrap().is_none());
    let inventory = publication.inventory("erase-a", true).await.unwrap();
    let completion = inventory
        .iter()
        .find(|row| {
            row.table == "system_event"
                && row
                    .value
                    .get("event_type")
                    .and_then(serde_json::Value::as_str)
                    == Some("source.erased")
        })
        .expect("actual payload-free completion remains");
    assert!(retained_erasure_completions("erase-a", &inventory)
        .unwrap()
        .contains(&completion.physical_key()));
    // Persisted old events also need exact content validation. Even the true
    // event's ID and operation receipt cannot authorize an added payload field.
    let mut tampered_inventory = inventory.clone();
    tampered_inventory
        .iter_mut()
        .find(|row| row.physical_key() == completion.physical_key())
        .unwrap()
        .value["payload"]["text"] = "ERASE-ME-forged-completion".into();
    assert!(
        !retained_erasure_completions("erase-a", &tampered_inventory)
            .unwrap()
            .contains(&completion.physical_key())
    );
    assert!(!inventory.iter().any(|row| {
        row.value
            .to_string()
            .contains("ERASE-ME-ordinary-event-payload")
    }));

    let mut late = forged;
    late.base.id = RecordId::new_v4(TableName::SystemEvent);
    late.seq = events.get_latest_seq("erase-a").await.unwrap() + 1;
    let error = events.create(late.clone()).await.unwrap_err();
    assert!(error.to_string().contains("source_erased"), "{error}");
    assert!(events.get_by_id(&late.base.id).await.unwrap().is_none());
}

both_backends!(
    embedded_erasure_event_labels_do_not_retain_payload,
    surreal_erasure_event_labels_do_not_retain_payload,
    ordinary_erasure_event_labels_do_not_authorize_payload_retention
);

#[test]
fn native_inventory_preserves_composite_component_types_in_reference_comparisons() {
    use surrealdb::sql::{Id, Object};
    let directory = tempfile::tempdir().unwrap();
    let journal = crate::erasure_journal::ErasureJournal::open(directory.path()).unwrap();
    let composite = Value::Array(vec![Value::from(1.25_f64), Value::from(42_i64)].into());
    let Value::Array(component_values) = composite.clone() else {
        unreachable!();
    };
    let erased = Thing::from(("consumer_extension", Id::Array(component_values)));
    let carrier = Thing::from(("consumer_note", "carrier"));
    let native = Value::Object(Object::from(BTreeMap::<String, Value>::from([
        ("id".into(), Value::Thing(carrier.clone())),
        ("space_id".into(), Value::from("erase-a")),
        (
            "reference".into(),
            Value::Object(Object::from(BTreeMap::<String, Value>::from([
                ("tb".into(), Value::from("consumer_extension")),
                ("id".into(), composite),
            ]))),
        ),
    ])));
    let token = crate::reference_fence::reference_identity_token(
        journal.identity(),
        "erase-a",
        journal.reference_key_bytes(),
        &erased,
    )
    .unwrap();
    let membership = BTreeSet::from([token]);
    let mut row = InventoryRow {
        table: "consumer_note".into(),
        key: carrier.to_string(),
        native_id: Some(carrier),
        record_id: None,
        value: inventory_json(native.clone()),
        native_value: None,
    };
    assert!(
        !row.intersects_membership(&journal, "erase-a", &membership)
            .unwrap(),
        "the conservative JSON projection intentionally loses native Float identity type"
    );
    row.native_value = Some(native);
    assert!(row
        .intersects_membership(&journal, "erase-a", &membership)
        .unwrap());
    // Production closure mixes exact extension IDs with normalized core and
    // control UUID keys. Never reparse these display keys as native SQL IDs.
    let identities = [
        erased,
        crate::surreal::thing_from_record_id(&RecordId::new_v4(TableName::Source)),
        Thing::from((
            "source_decision_receipt",
            Id::String(Uuid::new_v4().to_string()),
        )),
    ];
    let keys = identities.iter().map(normalized_native_key).collect();
    let tokens = identities
        .iter()
        .map(|identity| {
            crate::reference_fence::reference_identity_token(
                journal.identity(),
                "erase-a",
                journal.reference_key_bytes(),
                identity,
            )
            .unwrap()
        })
        .collect();
    assert!(row
        .contains_key_reference(&journal, "erase-a", &keys, &tokens)
        .unwrap());
    let Value::Object(mut independent) = row.native_value.clone().unwrap() else {
        unreachable!();
    };
    independent
        .0
        .insert("reference".into(), Value::from("independent content"));
    row.native_value = Some(Value::Object(independent));
    row.value = inventory_json(row.native_value.clone().unwrap());
    assert!(
        !row.contains_key_reference(&journal, "erase-a", &keys, &tokens)
            .unwrap(),
        "unrelated rows survive a closure containing normalized UUID keys"
    );
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn surreal_restore_purges_historical_declared_native_composite_reference() {
    use surrealdb::sql::{Id, Object};
    let client = client(false).await;
    let publication = SourcePublicationRepository::new(client.clone());
    let erased = Thing::from((
        "consumer_extension",
        Id::Array(vec![Value::from(1.25_f64), Value::from(42_i64)].into()),
    ));
    let carrier = Thing::from(("consumer_note", "historical-composite-reference"));
    let independent = Thing::from(("consumer_note", "independent-string-composite"));
    for (id, component) in [
        (carrier.clone(), Value::from(1.25_f64)),
        (independent.clone(), Value::from("1.25f")),
    ] {
        let reference = Value::Object(Object::from(BTreeMap::<String, Value>::from([
            ("tb".into(), Value::from("consumer_extension")),
            (
                "id".into(),
                Value::Array(vec![component, Value::from(42_i64)].into()),
            ),
        ])));
        client
            .query_bind_checked(
                "CREATE $id SET space_id='erase-a',reference=$reference;",
                crate::bindings! {"id"=>id,"reference"=>reference},
            )
            .await
            .unwrap();
    }
    let directory = tempfile::tempdir().unwrap();
    let backup = directory.path().join("before-native-composite-source");
    crate::snapshot::export_named(
        &client,
        &backup,
        "before-native-composite-source",
        &crate::snapshot::SnapshotRetention::default(),
    )
    .await
    .unwrap();
    let accepted = publication
        .accept(request("erase-a", "native-composite-source"))
        .await
        .unwrap();
    client.query_bind_checked(
        "CREATE $id SET space_id='erase-a',source_id=$source,text='ERASE-ME-composite';",
        crate::bindings! {"id"=>erased.clone(),"source"=>crate::surreal::thing_from_record_id(&accepted.source_id)},
    ).await.unwrap();
    publication
        .erase_live(mutation(&publication, &accepted, "erase-native-composite").await)
        .await
        .unwrap();
    let journal = client.erasure_journal().unwrap();
    let intent = journal
        .intents()
        .unwrap()
        .into_iter()
        .find(|intent| intent.source_id == accepted.source_id)
        .unwrap();
    let membership = journal.reference_membership(&intent).unwrap();
    assert!(membership.contains(
        &crate::reference_fence::reference_identity_token(
            journal.identity(),
            "erase-a",
            journal.reference_key_bytes(),
            &carrier
        )
        .unwrap()
    ));
    assert!(!membership.contains(
        &crate::reference_fence::reference_identity_token(
            journal.identity(),
            "erase-a",
            journal.reference_key_bytes(),
            &independent
        )
        .unwrap()
    ));
    crate::snapshot::restore_named(&client, &backup, journal)
        .await
        .unwrap();
    assert!(client.recovery_status().ready);
    assert!(publication
        .head("erase-a", &accepted.source_id)
        .await
        .unwrap()
        .is_none());
    let rows = publication.inventory("erase-a", true).await.unwrap();
    assert!(!rows
        .iter()
        .any(|row| row.native_id.as_ref() == Some(&carrier)));
    assert!(rows
        .iter()
        .any(|row| row.native_id.as_ref() == Some(&independent)));
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn retraction_checks_all_original_document_observations(embedded: bool) {
    use crate::source_document_guards::PreparedDocGuards;
    use elephant_types::records::Doc;
    use elephant_types::Link;

    let storage = client(embedded).await;
    let publication = SourcePublicationRepository::new(storage.clone());
    let receipt = publication
        .accept(request("erase-a", "guarded-retraction"))
        .await
        .unwrap();
    let docs = crate::DocRepository::new(storage.clone());
    let document = |title: &str| Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            "erase-a".into(),
            "test".into(),
        ),
        title: title.into(),
        text: format!("original {title}"),
        sidecar_text: None,
        source: Some(Link::new(receipt.source_id.clone())),
        media_attachments: vec![],
        rendition_key: title.into(),
        metadata: serde_json::json!({}),
    };
    let caller = docs.create(document("caller")).await.unwrap();
    let current = docs.create(document("current")).await.unwrap();
    let head = publication
        .head("erase-a", &receipt.source_id)
        .await
        .unwrap()
        .unwrap();
    let guards = PreparedDocGuards::from_authorized_documents(
        "erase-a",
        &receipt.source_id,
        Some(&head),
        &[caller.clone(), current.clone()],
    )
    .unwrap();
    let mut mutation = mutation(&publication, &receipt, "retract-all-documents").await;
    mutation.authorized_document = Some(caller.clone());
    let mut changed = current.clone();
    changed.text = "changed after authorization".into();
    let changed = docs
        .update("erase-a", &current.base.id, changed)
        .await
        .unwrap();
    assert!(publication
        .retract_with_document_guards(mutation.clone(), &guards)
        .await
        .is_err());
    assert_eq!(
        publication
            .head("erase-a", &receipt.source_id)
            .await
            .unwrap(),
        Some(head.clone())
    );
    assert!(publication
        .operation_by_idempotency_key("erase-a", &mutation.idempotency_key)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        docs.get("erase-a", &caller.base.id).await.unwrap(),
        Some(caller.clone())
    );
    assert_eq!(
        docs.get("erase-a", &changed.base.id).await.unwrap(),
        Some(changed.clone())
    );

    let pending = document("not-yet-staged");
    let fresh = PreparedDocGuards::from_authorized_documents(
        "erase-a",
        &receipt.source_id,
        Some(&head),
        &[caller.clone(), changed.clone()],
    )
    .unwrap()
    .with_absent_documents(std::slice::from_ref(&pending.base.id))
    .unwrap();
    let appeared = docs.create(pending).await.unwrap();
    assert!(publication
        .retract_with_document_guards(mutation.clone(), &fresh)
        .await
        .is_err());
    assert_eq!(
        publication
            .head("erase-a", &receipt.source_id)
            .await
            .unwrap(),
        Some(head.clone())
    );
    assert!(publication
        .operation_by_idempotency_key("erase-a", &mutation.idempotency_key)
        .await
        .unwrap()
        .is_none());
    let authorized = PreparedDocGuards::from_authorized_documents(
        "erase-a",
        &receipt.source_id,
        Some(&head),
        &[caller, changed, appeared],
    )
    .unwrap();
    let retracted = publication
        .retract_with_document_guards(mutation.clone(), &authorized)
        .await
        .unwrap();
    assert_eq!(retracted.state, OperationState::Retracted);
    assert_eq!(
        publication
            .retract_with_document_guards(mutation, &guards)
            .await
            .unwrap(),
        retracted,
        "original receipt replay is read-only before stale head/document guards"
    );
}

both_backends!(
    embedded_retraction_checks_all_original_documents,
    surreal_retraction_checks_all_original_documents,
    retraction_checks_all_original_document_observations
);

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn retraction_preserves_original_aba_acceptance_and_guards_prior_operation(embedded: bool) {
    let storage = client(embedded).await;
    let publication = SourcePublicationRepository::new(storage.clone());
    let original = request("erase-a", "retraction-original-aba");
    let first = publication.accept(original.clone()).await.unwrap();
    let mut second_request = original.clone();
    second_request.revision_id = "r2".into();
    second_request.source.hash = "second-content".into();
    second_request.idempotency_key = "accept-aba-b".into();
    second_request.request_fingerprint = "accept-aba-b".into();
    second_request.expected = SourcePrecondition::Generation(first.source_generation.clone());
    second_request.authorized = publication
        .authorization_snapshot("erase-a", &first.source_id)
        .await
        .unwrap();
    let second = publication.accept(second_request).await.unwrap();
    let mut third_request = original;
    third_request.idempotency_key = "accept-aba-a-again".into();
    third_request.request_fingerprint = "accept-aba-a-again".into();
    third_request.expected = SourcePrecondition::Generation(second.source_generation);
    third_request.authorized = publication
        .authorization_snapshot("erase-a", &first.source_id)
        .await
        .unwrap();
    let third = publication.accept(third_request).await.unwrap();
    assert_ne!(third.operation_id, first.operation_id);
    assert_ne!(third.source_generation, first.source_generation);
    assert_eq!(third.desired_revision, first.desired_revision);
    assert_eq!(
        third.state,
        OperationState::Accepted,
        "pending acceptance is valid original lineage"
    );
    let expected = PublicationFence {
        source_id: third.source_id.clone(),
        generation: third.source_generation.clone(),
        revision_id: "r1".into(),
        operation_id: third.operation_id.clone(),
    };
    let request = mutation(&publication, &third, "aba-first-retraction").await;
    let reservation = publication
        .prepare_lifecycle(&request, MutationKind::Retract)
        .await
        .unwrap();
    assert_eq!(
        reservation.operation.predecessor_publication.as_ref(),
        Some(&expected)
    );
    let plan = publication
        .prepare_lifecycle_plan("erase-a", &third.source_id, false)
        .await
        .unwrap();
    let (mut changed, _) = publication
        .lifecycle_operation_snapshot("erase-a", &third.operation_id)
        .await
        .unwrap();
    changed
        .request_fingerprint
        .push_str("-concurrently-changed");
    write_lifecycle_operation_fixture(
        &storage,
        "erase-a",
        &third.source_id,
        &third.operation_id,
        &changed,
    )
    .await;
    let before = publication.head("erase-a", &third.source_id).await.unwrap();
    let error = publication
        .commit_lifecycle_reservation(&request, &reservation, Some(&plan), None)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("lifecycle_original_operation_changed"),
        "{error}"
    );
    assert_eq!(
        publication.head("erase-a", &third.source_id).await.unwrap(),
        before
    );
    assert!(publication
        .operation_by_idempotency_key("erase-a", &request.idempotency_key)
        .await
        .unwrap()
        .is_none());
    let original_operation: StoredOperation =
        decode_payload(&reservation.observed_operations[0].1).unwrap();
    write_lifecycle_operation_fixture(
        &storage,
        "erase-a",
        &third.source_id,
        &third.operation_id,
        &original_operation,
    )
    .await;
    let retracted = publication.retract(request.clone()).await.unwrap();
    let retracted_head = publication
        .head("erase-a", &third.source_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        publication
            .publication_before_retraction("erase-a", &retracted_head)
            .await
            .unwrap(),
        expected
    );

    let again_request = mutation(&publication, &retracted, "aba-repeated-retraction").await;
    let repeated = publication.retract(again_request).await.unwrap();
    let repeated_head = publication
        .head("erase-a", &third.source_id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(repeated.operation_id, retracted.operation_id);
    assert_eq!(
        publication
            .publication_before_retraction("erase-a", &repeated_head)
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        publication.retract(request).await.unwrap(),
        retracted,
        "historical exact retry remains read-only"
    );
    assert!(publication
        .publication_before_retraction("erase-b", &repeated_head)
        .await
        .is_err());
    assert!(publication
        .publication_before_retraction("erase-a", &retracted_head)
        .await
        .is_err());

    // Historical rows which lack original lineage are unknown, never repaired
    // from the first acceptance stored alongside a reusable immutable revision.
    let (mut unknown, _) = publication
        .lifecycle_operation_snapshot("erase-a", &repeated.operation_id)
        .await
        .unwrap();
    unknown.predecessor_publication = None;
    write_lifecycle_operation_fixture(
        &storage,
        "erase-a",
        &third.source_id,
        &repeated.operation_id,
        &unknown,
    )
    .await;
    assert!(publication
        .publication_before_retraction("erase-a", &repeated_head)
        .await
        .is_err());
    let unknown_request = mutation(&publication, &repeated, "unknown-repeated-retraction").await;
    assert!(publication.retract(unknown_request.clone()).await.is_err());
    assert_eq!(
        publication.head("erase-a", &third.source_id).await.unwrap(),
        Some(repeated_head)
    );
    assert!(publication
        .operation_by_idempotency_key("erase-a", &unknown_request.idempotency_key)
        .await
        .unwrap()
        .is_none());
}

async fn write_lifecycle_operation_fixture(
    storage: &StorageClient,
    space: &str,
    source: &RecordId,
    key: &str,
    operation: &StoredOperation,
) {
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| write_control_tx(tx, OPERATION_TABLE, key, space, source, operation))
            .await
            .unwrap();
    } else {
        storage.query_bind_checked(
            "UPDATE $id CONTENT $record;",
            crate::bindings! { "id" => control_thing(OPERATION_TABLE, key), "record" => control_value(space, source, operation).unwrap() },
        ).await.unwrap();
    }
}

both_backends!(
    embedded_retraction_keeps_original_aba_acceptance,
    surreal_retraction_keeps_original_aba_acceptance,
    retraction_preserves_original_aba_acceptance_and_guards_prior_operation
);

#[test]
fn new_continuation_rows_obey_current_and_historical_erasure_closure() {
    use surrealdb::sql::{Id, Object};

    let directory = tempfile::tempdir().unwrap();
    let journal = crate::erasure_journal::ErasureJournal::open(directory.path()).unwrap();
    let source = RecordId::new_v4(TableName::Source);
    let survivor = RecordId::new_v4(TableName::Source);
    let erased_receipt = control_thing("source_commit_receipt", &Uuid::new_v4().to_string());
    let composite = Thing::from((
        "consumer_extension",
        Id::Array(vec![Value::from(1.25_f64), Value::from(42_i64)].into()),
    ));
    let token = |id: &Thing| {
        crate::reference_fence::reference_identity_token(
            journal.identity(),
            "erase-a",
            journal.reference_key_bytes(),
            id,
        )
        .unwrap()
    };
    let plan = LifecyclePlan {
        removed: BTreeSet::from([source.id()]),
        removed_keys: BTreeSet::from([normalized_native_key(&erased_receipt)]),
        removed_identity_tokens: BTreeSet::from([token(&erased_receipt)]),
        ..LifecyclePlan::default()
    };
    let historical = BTreeSet::from([token(&composite)]);
    let make_row = |payload: serde_json::Value, reference: Option<Value>| {
        let id = control_thing("source_commit_receipt", &Uuid::new_v4().to_string());
        let Value::Object(mut fields) = control_value("erase-a", &survivor, &payload).unwrap()
        else {
            unreachable!();
        };
        if let Some(reference) = reference {
            fields.insert("reference".into(), reference);
        }
        let native = Value::Object(fields);
        InventoryRow {
            table: id.tb.clone(),
            key: normalized_native_key(&id),
            native_id: Some(id),
            record_id: None,
            value: inventory_json(native.clone()),
            native_value: Some(native),
        }
    };
    let valid = make_row(
        serde_json::json!({"source": survivor, "fact": "independent survivor"}),
        None,
    );
    assert!(!valid
        .references_erased_identity(&journal, "erase-a", &plan, &historical)
        .unwrap());
    for forbidden in [
        make_row(serde_json::json!({"before": {"source": source}}), None),
        make_row(serde_json::json!({}), Some(Value::Thing(erased_receipt))),
        make_row(
            serde_json::json!({}),
            Some(Value::Object(Object::from(
                BTreeMap::<String, Value>::from([
                    ("tb".into(), Value::from("consumer_extension")),
                    (
                        "id".into(),
                        Value::Array(vec![Value::from(1.25_f64), Value::from(42_i64)].into()),
                    ),
                ]),
            ))),
        ),
    ] {
        assert!(forbidden
            .references_erased_identity(&journal, "erase-a", &plan, &historical)
            .unwrap());
    }
    let independent_text = make_row(
        serde_json::json!({"text": format!("independent prose mentioning {source}")}),
        Some(Value::Object(Object::from(
            BTreeMap::<String, Value>::from([
                ("tb".into(), Value::from("consumer_extension")),
                (
                    "id".into(),
                    Value::Array(vec![Value::from("1.25f"), Value::from(42_i64)].into()),
                ),
            ]),
        ))),
    );
    assert!(!independent_text
        .references_erased_identity(&journal, "erase-a", &plan, &historical)
        .unwrap());
}

#[path = "source_lifecycle_standing_watch_tests.rs"]
mod standing_watch_tests;

/// The operator cap on extraction threads: 1 runs extraction on one worker, an
/// unset, unparsable, zero or oversized value keeps the default (parallelism, at
/// most 8).
#[test]
fn extraction_threads_cap_is_read_from_the_operator_setting() {
    assert_eq!(extraction_workers(None, 12), 8);
    assert_eq!(extraction_workers(None, 4), 4);
    assert_eq!(extraction_workers(None, 0), 1);
    assert_eq!(extraction_workers(Some("1"), 12), 1);
    assert_eq!(extraction_workers(Some(" 3 "), 12), 3);
    assert_eq!(extraction_workers(Some("16"), 4), 16);
    assert_eq!(extraction_workers(Some("0"), 12), 8);
    assert_eq!(extraction_workers(Some("65"), 12), 8);
    assert_eq!(extraction_workers(Some("eight"), 12), 8);
    assert_eq!(
        EXTRACTION_THREADS_ENV,
        "PIPELINE_FINALIZE_EXTRACTION_THREADS"
    );
}

/// The refusal log names only fields (array positions collapsed) and counts.
#[test]
fn residual_reference_paths_name_fields_only() {
    let removed = Uuid::new_v4();
    let value = serde_json::json!({
        "record": {
            "summary": format!("source:{removed}"),
            "metadata": {"derived_from": [removed.to_string(), "kept"]},
            "name": "independent"
        }
    });
    let mut fields = BTreeMap::new();
    reference_field_paths(&value, &BTreeSet::from([removed]), "", &mut fields);
    assert_eq!(
        fields,
        BTreeMap::from([
            ("record.metadata.derived_from[]".to_owned(), 1),
            ("record.summary".to_owned(), 1),
        ])
    );
}

/// A replacement or retraction inventory leaves out the tables only physical
/// erasure changes and never loads an embedding vector; a physical inventory
/// keeps the whole table list.
#[test]
fn non_physical_inventory_skips_vector_tables_and_fields() {
    let partition = elephant_embeddings::PartitionKey::new(
        "policy-a".into(),
        "public".into(),
        "synthetic-model".into(),
        8,
    )
    .unwrap()
    .table_name();
    assert!(physical_only_table("chunk_embedding"));
    assert!(physical_only_table(&partition));
    for table in [
        "entity",
        "doc_chunk",
        "doc",
        "source",
        "source_effect_support",
    ] {
        assert!(!physical_only_table(table), "{table}");
    }
    assert_eq!(inventory_vector_fields("chunk_embedding"), ["vector"]);
    assert_eq!(inventory_vector_fields(&partition), ["vector"]);
    assert_eq!(inventory_vector_fields("entity"), ["name_embedding"]);
    assert_eq!(inventory_vector_fields("doc_chunk"), ["embedding"]);
    assert!(inventory_vector_fields("doc").is_empty());
}

/// The per-plan reference memo is off unless the operator opts in.
#[test]
fn reference_memo_is_an_operator_opt_in() {
    assert_eq!(REFERENCE_MEMO_ENV, "RECALL_LIFECYCLE_REFERENCE_MEMO");
    for off in [
        None,
        Some(""),
        Some("0"),
        Some("false"),
        Some("on"),
        Some("yes"),
    ] {
        assert!(!parse_reference_memo(off), "{off:?}");
    }
    for on in [Some("1"), Some("true"), Some(" true ")] {
        assert!(parse_reference_memo(on), "{on:?}");
    }
}

#[path = "source_lifecycle_restore_tests.rs"]
mod restore_tests;
