//! The worker recovery sweep reuses a settled historical publication only while
//! its space is unchanged, never marks it complete, and still recovers a newly
//! accepted publication.
use super::*;
use elephant_storage::historical_adoption::*;
use elephant_storage::source_intake::{IntakeControl, PreparedSourceIntake};
use elephant_storage::source_publication::SourcePublicationRepository;
use elephant_storage::source_publication_manifest::SourcePublicationManifestRepository;
use elephant_storage::StorageConfig;
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::{Doc, SpaceConfig, SubjectsState};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const SPACE: &str = "quiet-recovery-memo";
const ACTOR: &str = "recovery-memo-oracle";
const EXTERNAL: &str = "recovery-memo-original-documents";

struct JournalDirectory(std::path::PathBuf);
impl Drop for JournalDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn canonical(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => serde_json::Value::Object(
            map.into_iter()
                .map(|(k, v)| (k, canonical(v)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(canonical).collect())
        }
        value => value,
    }
}
fn digest<T: serde::Serialize>(value: &T) -> String {
    sha(&serde_json::to_vec(&canonical(serde_json::to_value(value).unwrap())).unwrap())
}
fn jsonl<T: serde::Serialize>(values: impl IntoIterator<Item = T>) -> String {
    let mut hash = Sha256::new();
    for value in values {
        hash.update(serde_json::to_vec(&canonical(serde_json::to_value(value).unwrap())).unwrap());
        hash.update(b"\n");
    }
    hex::encode(hash.finalize())
}
fn config() -> SpaceConfig {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::SpaceConfig),
        SPACE.into(),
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
            completed_embedding_reindex: None,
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
        }),
    }
}

/// A custody-created historical group, as the import writes it.
async fn historical() -> (JournalDirectory, StorageClient, HistoricalAdoptionReceipt) {
    let root = std::env::temp_dir().join(format!("recall-recovery-memo-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let directory = JournalDirectory(root);
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: elephant_storage::client::StorageBackendKind::ElephantDb,
            url: "mem://".into(),
            ..StorageConfig::default()
        },
        None,
        Some(directory.0.join("journal")),
    )
    .await
    .unwrap();
    let snapshot = "b".repeat(64);
    let bootstrap_snapshot = snapshot.clone();
    let receipt=storage.with_transfer_barrier(&snapshot,move |exclusive| async move {
        exclusive.initialize_journal_identity().await?;
        HistoricalAdoptionRepository::new(exclusive.clone()).bootstrap_configuration(&bootstrap_snapshot,config()).await?;
        let mut rows=vec![];
        let mut declarations=vec![];
        for ordinal in 0..2 {
            let mut base=BaseFields::new(RecordId::new_v4(TableName::Doc),SPACE.into(),"original-author".into());
            base.subjects_state=SubjectsState::Complete;
            let doc=Doc {base,title:format!("Original {ordinal}"),text:format!("Original text {ordinal}\n"),sidecar_text:None,source:None,media_attachments:vec![],rendition_key:format!("original-{ordinal}"),metadata:serde_json::json!({})};
            let raw=serde_json::to_value(&doc).unwrap();
            declarations.push(HistoricalDocumentInput {legacy_doc_id:doc.base.id.clone(),external_source_id:EXTERNAL.into(),original_row_sha256:digest(&raw),doc_content_sha256:original_document_content_sha256(&doc)?,original_text_sha256:sha(doc.text.as_bytes()),original_text_utf8_bytes:doc.text.len(),title_sha256:sha(doc.title.as_bytes()),security_sha256:digest(&raw["security"]),provenance_sha256:digest(&raw["provenance"]),accepted_request_fingerprint:None,accepted_revision:None});
            let revision=DocRevision {base:BaseFields::new(RecordId::new_v4(TableName::DocRevision),SPACE.into(),"original-renderer".into()),doc:Link::new(doc.base.id.clone()),text:doc.text.clone(),text_hash:sha(doc.text.as_bytes()),renderer:RendererMetadata{name:"original".into(),version:"retained".into(),config_hash:None},manifest:None,supersedes:None,status:RevisionStatus::Active,rendered_at:Utc::now()};
            DocRepository::new(exclusive.clone()).create(doc.clone()).await?;
            DocRevisionRepository::new(exclusive.clone()).create(revision.clone()).await?;
            rows.push(HistoricalOriginalDocument {document:doc,original_document:raw,revision,nodes:vec![],selection:None,retained:vec![]});
        }
        declarations.sort_by_key(|doc|doc.legacy_doc_id.to_string());
        let group=HistoricalSourceGroup {external_source_id:EXTERNAL.into(),document_mapping_sha256:document_mapping_sha256(declarations.iter().map(|doc|(&doc.legacy_doc_id,doc.original_row_sha256.as_str())))?,documents:declarations};
        let input=HistoricalAdoptionInput {source_space_id:SPACE.into(),space_id:SPACE.into(),snapshot_sha256:bootstrap_snapshot,idmap_sha256:"c".repeat(64),plan_id:"d".repeat(64),documents_sha256:jsonl(&group.documents),groups_sha256:jsonl([serde_json::json!({"external_source_id":group.external_source_id,"documents":group.documents.len(),"document_mapping_sha256":group.document_mapping_sha256})]),groups:vec![group],snapshot_groups:vec![], quote_conversion: None };
        HistoricalAdoptionRepository::new(exclusive).prepare_authority(input)?.adopt_group(EXTERNAL,HistoricalGroupRows {documents:rows,original_sources:vec![],graph:vec![]}).await
    }).await.unwrap();
    (directory, storage, receipt)
}

fn new_source() -> Source {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Source),
        SPACE.into(),
        ACTOR.into(),
    );
    base.subjects_state = SubjectsState::Complete;
    let mut source = Source::new(base, SourceType::Web, "new-input".into());
    source.uri = Some("https://example.invalid/recovery-memo".into());
    source.external_id = Some("recovery-memo-new".into());
    source.set_requested_ingest_mode(IngestMode::Metadata);
    source
        .set_manual_doc_template(&ManualDocTemplate {
            doc_id: RecordId::new_v4(TableName::Doc).to_string(),
            title: "Gate hours".into(),
            text: "The gate closes at six.".into(),
            sidecar_text: None,
            media_attachments: vec![],
            rendition_key: "recovery-memo".into(),
            metadata: serde_json::json!({"content_type":"text/plain"}),
        })
        .expect("immutable input");
    source
}

async fn epoch(storage: &StorageClient) -> String {
    elephant_storage::canonical_commit::CanonicalRepository::new(storage.clone())
        .observe_epoch(SPACE)
        .await
        .expect("epoch")
        .expect("present")
}

/// A live publication that recovery has already enqueued: its operation stays
/// listed and every later sweep replays it (its work exists), so it is a
/// settled unit the memo can remember and reuse. The imported history no longer
/// gives one (R-O11).
async fn settled_live_unit(storage: &StorageClient) {
    accept(storage, 0).await;
    Box::pin(source_runtime::recover_sources_with(
        storage,
        &mut source_runtime::RecoveryMemo::default(),
    ))
    .await
    .expect("enqueueing sweep");
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn remembered_recovery_skips_only_unchanged_settled_history() {
    let (_directory, storage, receipt) = historical().await;
    settled_live_unit(&storage).await;
    let publications = SourcePublicationRepository::new(storage.clone());
    let manifests = SourcePublicationManifestRepository::new(storage.clone());
    let items = WorkItemRepository::new(storage.clone());
    let pending = |label: &'static str| {
        let publications = publications.clone();
        let manifests = manifests.clone();
        async move {
            let operations = publications
                .recoverable_operations(usize::MAX)
                .await
                .expect(label);
            let manifests = manifests.pending_all().await.expect(label);
            (operations, manifests)
        }
    };
    // Coverage-pending history is not complete, but recovery can never owe it
    // work, so the recovery listing leaves its operation out (R-O11). The
    // live publication's operation is listed: it is the settled unit below.
    let (history_ops, history_manifests) = pending("history").await;
    assert!(
        !history_ops
            .iter()
            .any(|op| op.operation_id == receipt.operation.operation_id),
        "{history_ops:?}"
    );
    assert_eq!(history_ops.len(), 1, "{history_ops:?}");
    // Every manifest without a completion is checked once (pending or not)
    // and settled; a completed manifest is skipped by its key alone.
    let all_manifests = manifests.all_manifests().await.expect("manifests").len();
    assert!(all_manifests >= 1);
    let uncompleted = manifests
        .uncompleted_manifests()
        .await
        .expect("uncompleted")
        .manifests
        .len();
    // The history's manifest carries a completion, so the live operation is
    // the only unit.
    let units = history_ops.len() + uncompleted;
    assert_eq!(units, 1);
    let queued = items.list(SPACE, 1000, None).await.expect("queue");
    let mut memo = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("first sweep");
    let first_epoch = epoch(&storage).await;
    assert_eq!(memo.checked, units);
    assert_eq!(memo.settled.len(), units, "{memo:?}");
    assert!(memo.settled.values().all(|epoch| epoch == &first_epoch));
    assert_eq!(
        items.list(SPACE, 1000, None).await.expect("queue").len(),
        queued.len(),
        "a settled unit enqueues nothing"
    );

    // Unchanged space: the settled history is reused, not checked again, and
    // stays recoverable exactly as it was.
    let before = memo.settled.clone();
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("second sweep");
    assert_eq!(memo.checked, 0);
    assert_eq!(memo.settled, before);
    assert_eq!(
        pending("unchanged").await,
        (history_ops.clone(), history_manifests.clone())
    );

    // A genuinely new publication in the same space advances the epoch: it is
    // recovered (enqueued) and every remembered unit is checked again.
    let accepted = Box::pin(PreparedSourceIntake::prepare(
        &storage,
        new_source(),
        IntakeControl::default(),
    ))
    .await
    .expect("prepare new")
    .accept(&storage)
    .await
    .expect("accept new");
    let second_epoch = epoch(&storage).await;
    assert_ne!(second_epoch, first_epoch);
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("third sweep");
    assert_eq!(memo.checked, units + 1);
    let recovered: Vec<_> = items
        .find_by_status(SPACE, WorkItemStatus::Runnable)
        .await
        .expect("recovered queue")
        .into_iter()
        .filter(|item| !queued.iter().any(|old| old.base.id == item.base.id))
        .collect();
    assert!(!recovered.is_empty());
    for item in &recovered {
        assert_eq!(
            elephant_pipeline::source_queue::publication_from_work(item).expect("fence"),
            Some(accepted.publication.clone())
        );
    }
    assert_eq!(
        memo.settled.len(),
        units,
        "the new publication is never remembered"
    );
    assert!(memo.settled.values().all(|epoch| epoch == &second_epoch));
    let (operations, manifests_now) = pending("after new").await;
    assert!(history_ops.iter().all(|op| operations.contains(op)));
    assert_eq!(manifests_now, history_manifests);

    // A restarted worker remembers nothing and checks every unit.
    let mut restarted = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(
        &storage,
        &mut restarted,
    ))
    .await
    .expect("restart sweep");
    assert_eq!(
        restarted.checked,
        operations.len()
            + manifests
                .uncompleted_manifests()
                .await
                .expect("uncompleted")
                .manifests
                .len()
    );
}

/// The memo relies on the space epoch advancing with every write that can
/// change a settled outcome: the head, the receipt and the pending manifests.
/// Checked through a real publication on the native and embedded backends.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn every_recovery_input_change_advances_the_space_epoch() {
    for embedded in [false, true] {
        let storage = if embedded {
            Box::pin(StorageClient::new_embedded())
                .await
                .expect("embedded")
        } else {
            Box::pin(StorageClient::new_memory()).await.expect("native")
        };
        Box::pin(initialize_fixture_schema(&storage)).await;
        Box::pin(ensure_fixture_space(&storage, SPACE, ACTOR)).await;
        let publications = SourcePublicationRepository::new(storage.clone());
        let manifests = SourcePublicationManifestRepository::new(storage.clone());
        let items = WorkItemRepository::new(storage.clone());
        let before = epoch(&storage).await;
        let accepted = Box::pin(PreparedSourceIntake::prepare(
            &storage,
            new_source(),
            IntakeControl::default(),
        ))
        .await
        .expect("prepare")
        .accept(&storage)
        .await
        .expect("accept");
        assert_ne!(
            epoch(&storage).await,
            before,
            "acceptance, embedded={embedded}"
        );
        let inputs = || {
            let publications = publications.clone();
            let manifests = manifests.clone();
            let accepted = accepted.clone();
            async move {
                (
                    serde_json::to_value(
                        publications
                            .head(SPACE, &accepted.publication.source_id)
                            .await
                            .expect("head"),
                    )
                    .expect("head json"),
                    serde_json::to_value(
                        publications
                            .operation(SPACE, &accepted.operation.operation_id)
                            .await
                            .expect("receipt"),
                    )
                    .expect("receipt json"),
                    serde_json::to_value(manifests.pending_all().await.expect("manifests"))
                        .expect("manifest json"),
                )
            }
        };
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep");
        let mut changes = 0;
        for _ in 0..30 {
            let Some(item) = items
                .find_by_status(SPACE, WorkItemStatus::Runnable)
                .await
                .expect("ready")
                .into_iter()
                .next()
            else {
                break;
            };
            let (seen, observed) = (inputs().await, epoch(&storage).await);
            Box::pin(dispatch_fixture_with_extractor(
                &item,
                &RecordId::new_v4(TableName::WorkRun),
                storage.clone(),
                &WorkQueueWorkerConfig::default(),
                &TmContext::none(),
                None,
            ))
            .await
            .expect("dispatch");
            if inputs().await != seen {
                changes += 1;
                assert_ne!(
                    epoch(&storage).await,
                    observed,
                    "{} changed recovery inputs, embedded={embedded}",
                    item.kind
                );
            }
        }
        assert!(changes >= 2, "embedded={embedded}: {changes}");
    }
}

/// A worker whose last sweep settled every operation and manifest skips them
/// entirely while no space's epoch has moved, with the same outcomes: nothing
/// enqueued, the settled memo kept. A moved epoch (any space), an expired
/// quiet mark or a sweep that performed work runs the full sweep again.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn quiet_sweeps_skip_operations_and_manifests_until_an_epoch_moves() {
    let (_directory, storage, receipt) = historical().await;
    settled_live_unit(&storage).await;
    let items = WorkItemRepository::new(storage.clone());
    let queued = items.list(SPACE, 1000, None).await.expect("queue").len();
    // The imported operation is not listed (R-O11).
    assert!(!SourcePublicationRepository::new(storage.clone())
        .recoverable_operations(usize::MAX)
        .await
        .expect("listing")
        .iter()
        .any(|op| op.operation_id == receipt.operation.operation_id));
    let mut memo = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("first sweep");
    let units = memo.checked;
    // The live operation is the one unit: the historical operation is not
    // listed (R-O11), and its manifest carries a completion certificate and is
    // not even read.
    assert_eq!(units, 1, "{memo:?}");
    assert!(
        memo.manifests_total >= 1 && memo.manifests_read == 0,
        "{memo:?}"
    );
    assert!(memo.quiet.is_some(), "every unit settled: {memo:?}");
    let settled = memo.settled.clone();

    // Unchanged epochs: skipped, same remembered outcomes, nothing enqueued.
    for round in 1..=3 {
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("quiet sweep");
        assert_eq!((memo.checked, memo.skipped), (0, round), "{memo:?}");
        assert_eq!(memo.settled, settled);
    }
    assert_eq!(
        items.list(SPACE, 1000, None).await.expect("queue").len(),
        queued,
        "nothing enqueued"
    );

    // Another space's epoch moves: a full sweep, its units reused per unit.
    storage
        .embedded_store()
        .expect("embedded fixture")
        .mutate(|tx| {
            tx.advance_canonical_epoch("other_quiet_space")?;
            Ok(())
        })
        .await
        .expect("other space epoch");
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("sweep after another space moved");
    assert_eq!((memo.checked, memo.skipped), (0, 0), "{memo:?}");
    assert_eq!(memo.settled, settled);
    assert!(memo.quiet.is_some());

    // An expired quiet mark runs a full sweep even with unchanged epochs.
    if let Some((_, at)) = memo.quiet.as_mut() {
        *at = std::time::Instant::now()
            .checked_sub(source_runtime::QUIET_RECHECK + std::time::Duration::from_secs(1))
            .expect("instant");
    }
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("expired sweep");
    assert_eq!(memo.skipped, 0, "{memo:?}");
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("quiet again");
    assert_eq!(memo.skipped, 1, "{memo:?}");

    // A new publication moves its space's epoch: recovered (work enqueued),
    // and a sweep that performed work keeps no quiet mark.
    let accepted = Box::pin(PreparedSourceIntake::prepare(
        &storage,
        new_source(),
        IntakeControl::default(),
    ))
    .await
    .expect("prepare new")
    .accept(&storage)
    .await
    .expect("accept new");
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("sweep after new");
    assert_eq!(memo.skipped, 0);
    assert!(memo.quiet.is_none(), "{memo:?}");
    let recovered = items
        .find_by_status(SPACE, WorkItemStatus::Runnable)
        .await
        .expect("recovered queue");
    assert!(recovered.iter().any(|item| {
        elephant_pipeline::source_queue::publication_from_work(item).expect("fence")
            == Some(accepted.publication.clone())
    }));
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("no quiet skip after work");
    assert_eq!(memo.skipped, 0, "{memo:?}");
}

/// Usage recovery runs at worker start, then not again on every sweep: only
/// once its interval has passed since the last completed pass. A sweep without
/// a memo (restart) always runs it.
#[tokio::test]
async fn usage_recovery_runs_at_start_then_at_most_every_interval() {
    let (_directory, storage, _receipt) = historical().await;
    let mut memo = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("first sweep");
    let spaces = memo.usage_spaces;
    assert!(spaces >= 1, "usage recovered at start: {memo:?}");
    let first = memo.usage_recovered_at.expect("first pass recorded");

    // Within the interval: no usage recovery, the last pass kept.
    for _ in 0..3 {
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep within the interval");
        assert_eq!(memo.usage_spaces, 0, "{memo:?}");
        assert_eq!(memo.usage_recovered_at, Some(first));
    }

    // The interval has passed: every space again, and a new pass recorded.
    memo.usage_recovered_at =
        std::time::Instant::now().checked_sub(std::time::Duration::from_secs(15 * 60 + 1));
    let expired = memo.usage_recovered_at;
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("sweep after the interval");
    assert_eq!(memo.usage_spaces, spaces, "{memo:?}");
    assert!(memo.usage_recovered_at > expired);

    // A restarted worker (no memo) recovers usage on its first sweep.
    let mut restarted = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(
        &storage,
        &mut restarted,
    ))
    .await
    .expect("restart sweep");
    assert_eq!(restarted.usage_spaces, spaces);
}

fn numbered_source(index: usize) -> Source {
    let mut source = new_source();
    source.uri = Some(format!("https://example.invalid/recovery-memo/{index}"));
    source.external_id = Some(format!("recovery-memo-new-{index}"));
    source
        .set_manual_doc_template(&ManualDocTemplate {
            doc_id: RecordId::new_v4(TableName::Doc).to_string(),
            title: format!("Gate hours {index}"),
            text: format!("The gate closes at {index}."),
            sidecar_text: None,
            media_attachments: vec![],
            rendition_key: format!("recovery-memo-{index}"),
            metadata: serde_json::json!({"content_type":"text/plain"}),
        })
        .expect("immutable input");
    source
}

async fn fixture_store(embedded: bool) -> StorageClient {
    let storage = if embedded {
        Box::pin(StorageClient::new_embedded())
            .await
            .expect("embedded")
    } else {
        Box::pin(StorageClient::new_memory()).await.expect("native")
    };
    Box::pin(initialize_fixture_schema(&storage)).await;
    Box::pin(ensure_fixture_space(&storage, SPACE, ACTOR)).await;
    storage
}

/// Recover (enqueue) and dispatch until nothing is runnable.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn run_to_completion(storage: &StorageClient) {
    let items = WorkItemRepository::new(storage.clone());
    Box::pin(source_runtime::recover_sources_with(
        storage,
        &mut source_runtime::RecoveryMemo::default(),
    ))
    .await
    .expect("enqueueing sweep");
    for _ in 0..60 {
        let Some(item) = items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .expect("ready")
            .into_iter()
            .next()
        else {
            return;
        };
        Box::pin(dispatch_fixture_with_extractor(
            &item,
            &RecordId::new_v4(TableName::WorkRun),
            storage.clone(),
            &WorkQueueWorkerConfig::default(),
            &TmContext::none(),
            None,
        ))
        .await
        .expect("dispatch");
    }
}

async fn accept(
    storage: &StorageClient,
    index: usize,
) -> elephant_storage::source_intake::AcceptedSourceIntake {
    Box::pin(PreparedSourceIntake::prepare(
        storage,
        numbered_source(index),
        IntakeControl::default(),
    ))
    .await
    .expect("prepare")
    .accept(storage)
    .await
    .expect("accept")
}

/// Recoverable operations come from one read of the store, in operation
/// order, and only recoverable ones: on the native backend from the query, on
/// the embedded one from the stored state before any payload is decoded.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn recoverable_operations_read_once_in_order_and_skip_settled_rows() {
    for embedded in [false, true] {
        let storage = fixture_store(embedded).await;
        let publications = SourcePublicationRepository::new(storage.clone());
        let mut accepted = Vec::new();
        for index in 0..3 {
            accepted.push(accept(&storage, index).await.operation.operation_id);
        }
        accepted.sort();
        let all = publications
            .recoverable_operation_receipts()
            .await
            .expect("recoverable");
        assert_eq!(all.read, 3, "embedded={embedded}");
        assert_eq!(
            all.receipts
                .iter()
                .map(|r| r.operation_id.clone())
                .collect::<Vec<_>>(),
            accepted,
            "embedded={embedded}"
        );
        assert_eq!(
            publications
                .recoverable_operations_after(1, Some(&accepted[0]))
                .await
                .expect("after")
                .into_iter()
                .map(|r| r.operation_id)
                .collect::<Vec<_>>(),
            vec![accepted[1].clone()],
            "embedded={embedded}"
        );
    }
}

/// A publication between its plan and its completion has a manifest without a
/// completion that its head still names: the sweep must read that manifest and
/// check it (re-enqueue the rest of the publication, idempotently), on both
/// backends. All of its work already exists, so nothing was written: the
/// operation and the manifest settle and the sweep can go quiet.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn a_pending_manifest_whose_work_exists_is_read_and_settles() {
    for embedded in [false, true] {
        let storage = fixture_store(embedded).await;
        let manifests = SourcePublicationManifestRepository::new(storage.clone());
        let items = WorkItemRepository::new(storage.clone());
        accept(&storage, 0).await;
        Box::pin(source_runtime::recover_sources_with(
            &storage,
            &mut source_runtime::RecoveryMemo::default(),
        ))
        .await
        .expect("enqueueing sweep");
        // Dispatch until the plan has written its manifest, and stop there.
        // (Stop on the manifest table itself, not on the read under test.)
        for _ in 0..20 {
            if !manifests
                .all_manifests()
                .await
                .expect("manifests")
                .is_empty()
            {
                break;
            }
            let item = items
                .find_by_status(SPACE, WorkItemStatus::Runnable)
                .await
                .expect("ready")
                .into_iter()
                .next()
                .expect("work before the manifest");
            Box::pin(dispatch_fixture_with_extractor(
                &item,
                &RecordId::new_v4(TableName::WorkRun),
                storage.clone(),
                &WorkQueueWorkerConfig::default(),
                &TmContext::none(),
                None,
            ))
            .await
            .expect("dispatch");
        }
        let finalizers = || {
            let items = items.clone();
            async move {
                items
                    .list(SPACE, 1000, None)
                    .await
                    .expect("queue")
                    .into_iter()
                    .filter(|item| {
                        item.kind
                            == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
                    })
                    .count()
            }
        };
        assert_eq!(finalizers().await, 1, "embedded={embedded}: planned");
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("recovering sweep");
        assert_eq!(memo.manifests_read, 1, "embedded={embedded}: {memo:?}");
        // Re-enqueued idempotently: nothing created, nothing duplicated.
        assert_eq!(memo.recovered, 0, "embedded={embedded}: {memo:?}");
        assert_eq!(
            finalizers().await,
            1,
            "embedded={embedded}: re-enqueued idempotently, not duplicated"
        );
        assert_eq!(
            memo.settled.len(),
            memo.checked,
            "embedded={embedded}: {memo:?}"
        );
        assert!(memo.quiet.is_some(), "nothing was written: {memo:?}");
    }
}

/// A sweep on a settled store reads only rows that may still owe work: no
/// completed operation and no completed manifest. Once every unit settled,
/// sweeps read nothing at all while no epoch moves (the idle CPU proxy: rows
/// read per sweep on a static store is zero), on both backends.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn a_settled_store_reads_only_pending_rows_and_then_nothing() {
    for embedded in [false, true] {
        let storage = fixture_store(embedded).await;
        let publications = SourcePublicationRepository::new(storage.clone());
        let manifests = SourcePublicationManifestRepository::new(storage.clone());
        let items = WorkItemRepository::new(storage.clone());
        let done = accept(&storage, 0).await;
        run_to_completion(&storage).await;
        let receipt = publications
            .operation(SPACE, &done.operation.operation_id)
            .await
            .expect("receipt")
            .expect("present");
        assert_eq!(
            receipt.state,
            elephant_types::publication::OperationState::Completed,
            "embedded={embedded}"
        );
        let all_manifests = manifests.all_manifests().await.expect("manifests").len();
        assert!(all_manifests >= 1, "embedded={embedded}");
        // One more accepted operation, never enqueued: recovery owes it work.
        let pending = accept(&storage, 1).await;

        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("first sweep");
        // The completed operation and its completed manifest were not read.
        assert_eq!(memo.operations_read, 1, "embedded={embedded}: {memo:?}");
        assert_eq!(memo.manifests_total, all_manifests, "embedded={embedded}");
        assert_eq!(memo.manifests_read, 0, "embedded={embedded}: {memo:?}");
        assert_eq!(
            memo.recovered, 1,
            "the pending operation was recovered: {memo:?}"
        );
        assert!(items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .expect("ready")
            .iter()
            .any(
                |item| elephant_pipeline::source_queue::publication_from_work(item).expect("fence")
                    == Some(pending.publication.clone())
            ));

        // A store where every publication completed: nothing pending at all.
        let quiet_store = fixture_store(embedded).await;
        accept(&quiet_store, 0).await;
        run_to_completion(&quiet_store).await;
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(
            &quiet_store,
            &mut memo,
        ))
        .await
        .expect("settled sweep");
        assert_eq!(
            (memo.operations_read, memo.manifests_read, memo.checked),
            (0, 0, 0),
            "embedded={embedded}: {memo:?}"
        );
        assert!(memo.quiet.is_some(), "embedded={embedded}: {memo:?}");
        // An hour of sweeps at the 5-minute interval: nothing read at all.
        let mut rows = 0;
        for _ in 0..12 {
            Box::pin(source_runtime::recover_sources_with(
                &quiet_store,
                &mut memo,
            ))
            .await
            .expect("quiet sweep");
            rows += memo.operations_read + memo.manifests_read + memo.checked;
        }
        assert_eq!(rows, 0, "embedded={embedded}: {memo:?}");
        assert_eq!(memo.skipped, 12);
    }
}

/// A space without an epoch row is remembered too, under a value its first
/// fenced write replaces: its units do not keep every sweep from being quiet.
#[tokio::test]
async fn units_of_a_space_without_an_epoch_settle() {
    // A publication whose work exists replays and settles; the history no
    // longer gives a listed unit (R-O11).
    let (storage, _items) = replaying_store(true).await;
    let mut memo = source_runtime::RecoveryMemo::default();
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("first sweep");
    let units = memo.checked;
    assert!(units >= 1);
    // Forget the epoch the way a space that never had a fenced write looks.
    let remembered: Vec<_> = memo.settled.keys().cloned().collect();
    for key in remembered {
        memo.settled.insert(key, "\u{0}no-epoch".into());
    }
    memo.quiet = None;
    // With the real epoch present, the remembered "no epoch" outcomes are not
    // reused: every unit is checked again.
    Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
        .await
        .expect("second sweep");
    assert_eq!(memo.checked, units, "{memo:?}");
    assert!(memo.quiet.is_some());
}

/// Work recovery creates leaves its unit unsettled for one sweep; the next
/// sweep finds the work in place, writes nothing and settles: a configuration
/// change re-plans a pending publication once, then the sweeps go quiet.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn created_work_is_rechecked_once_then_settles() {
    for embedded in [false, true] {
        let storage = fixture_store(embedded).await;
        let manifests = SourcePublicationManifestRepository::new(storage.clone());
        let items = WorkItemRepository::new(storage.clone());
        accept(&storage, 0).await;
        Box::pin(source_runtime::recover_sources_with(
            &storage,
            &mut source_runtime::RecoveryMemo::default(),
        ))
        .await
        .expect("enqueueing sweep");
        for _ in 0..20 {
            if !manifests
                .all_manifests()
                .await
                .expect("manifests")
                .is_empty()
            {
                break;
            }
            let item = items
                .find_by_status(SPACE, WorkItemStatus::Runnable)
                .await
                .expect("ready")
                .into_iter()
                .next()
                .expect("work before the manifest");
            Box::pin(dispatch_fixture_with_extractor(
                &item,
                &RecordId::new_v4(TableName::WorkRun),
                storage.clone(),
                &WorkQueueWorkerConfig::default(),
                &TmContext::none(),
                None,
            ))
            .await
            .expect("dispatch");
        }
        let spaces = SpaceConfigRepository::new(storage.clone());
        let mut configuration = spaces
            .get_by_space_id(SPACE)
            .await
            .expect("configuration")
            .expect("present");
        configuration
            .processing
            .as_mut()
            .expect("processing")
            .generation += 1;
        spaces
            .update(SPACE, &configuration.base.id.clone(), configuration)
            .await
            .expect("new generation");

        // The manifest's own recovery: it creates the new plan once, then finds
        // it in place and settles.
        let manifest = manifests
            .all_manifests()
            .await
            .expect("manifests")
            .into_iter()
            .next()
            .expect("manifest");
        let publications = SourcePublicationRepository::new(storage.clone());
        for (round, expected) in [
            source_runtime::Recovery::Worked,
            source_runtime::Recovery::Replayed { failed: false },
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                Box::pin(source_runtime::recover_manifest(
                    &storage,
                    &publications,
                    manifest.clone()
                ))
                .await
                .expect("manifest recovery"),
                expected,
                "round {round}, embedded={embedded}"
            );
        }
        // A newer generation again, so the sweep below has a plan to create.
        let mut configuration = spaces
            .get_by_space_id(SPACE)
            .await
            .expect("configuration")
            .expect("present");
        configuration
            .processing
            .as_mut()
            .expect("processing")
            .generation += 1;
        spaces
            .update(SPACE, &configuration.base.id.clone(), configuration)
            .await
            .expect("newer generation");

        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("re-planning sweep");
        assert_eq!(
            memo.recovered, 1,
            "one new plan: embedded={embedded}: {memo:?}"
        );
        assert!(memo.quiet.is_none(), "{memo:?}");
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("settling sweep");
        assert_eq!(memo.recovered, 0, "embedded={embedded}: {memo:?}");
        assert!(memo.quiet.is_some(), "embedded={embedded}: {memo:?}");
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("quiet sweep");
        assert_eq!(
            (memo.skipped, memo.operations_read, memo.manifests_read),
            (1, 0, 0),
            "embedded={embedded}: {memo:?}"
        );
    }
}

/// Recovery that re-creates missing work reports it: a publication whose
/// finalizer was never enqueued (a crash between the plan and its finalizer,
/// made here by removing the row physically) is Worked once, and the
/// finalizer is back; the next recovery finds it and settles. Embedded store
/// only: it is the one with a physical delete.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn a_manifest_missing_its_finalizer_is_recovered_once_then_settles() {
    let storage = fixture_store(true).await;
    let manifests = SourcePublicationManifestRepository::new(storage.clone());
    let items = WorkItemRepository::new(storage.clone());
    accept(&storage, 0).await;
    Box::pin(source_runtime::recover_sources_with(
        &storage,
        &mut source_runtime::RecoveryMemo::default(),
    ))
    .await
    .expect("enqueueing sweep");
    for _ in 0..20 {
        if !manifests
            .all_manifests()
            .await
            .expect("manifests")
            .is_empty()
        {
            break;
        }
        let item = items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .expect("ready")
            .into_iter()
            .next()
            .expect("work before the manifest");
        Box::pin(dispatch_fixture_with_extractor(
            &item,
            &RecordId::new_v4(TableName::WorkRun),
            storage.clone(),
            &WorkQueueWorkerConfig::default(),
            &TmContext::none(),
            None,
        ))
        .await
        .expect("dispatch");
    }
    let finalizers = || {
        let items = items.clone();
        async move {
            items
                .list(SPACE, 1000, None)
                .await
                .expect("queue")
                .into_iter()
                .filter(|item| {
                    item.kind
                        == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
                })
                .collect::<Vec<_>>()
        }
    };
    let [finalizer] = finalizers().await.try_into().expect("one finalizer");
    storage
        .embedded_store()
        .expect("embedded")
        .mutate(|tx| {
            tx.hard_delete::<WorkItem>(SPACE, &finalizer.base.id)
                .map_err(|error| {
                    elephant_storage::StorageError::DataIntegrityError(error.to_string())
                })
        })
        .await
        .expect("the crash: the finalizer was never written");
    assert!(finalizers().await.is_empty());
    let manifest = manifests
        .all_manifests()
        .await
        .expect("manifests")
        .into_iter()
        .next()
        .expect("manifest");
    let publications = SourcePublicationRepository::new(storage.clone());
    for (round, expected) in [
        source_runtime::Recovery::Worked,
        source_runtime::Recovery::Replayed { failed: false },
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            Box::pin(source_runtime::recover_manifest(
                &storage,
                &publications,
                manifest.clone()
            ))
            .await
            .expect("manifest recovery"),
            expected,
            "round {round}"
        );
        assert_eq!(finalizers().await.len(), 1, "round {round}");
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn replaying_store(embedded: bool) -> (StorageClient, WorkItemRepository) {
    let storage = fixture_store(embedded).await;
    let manifests = SourcePublicationManifestRepository::new(storage.clone());
    let items = WorkItemRepository::new(storage.clone());
    accept(&storage, 0).await;
    Box::pin(source_runtime::recover_sources_with(
        &storage,
        &mut source_runtime::RecoveryMemo::default(),
    ))
    .await
    .expect("enqueueing sweep");
    for _ in 0..20 {
        if !manifests
            .all_manifests()
            .await
            .expect("manifests")
            .is_empty()
        {
            break;
        }
        let item = items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .expect("ready")
            .into_iter()
            .next()
            .expect("work before the manifest");
        Box::pin(dispatch_fixture_with_extractor(
            &item,
            &RecordId::new_v4(TableName::WorkRun),
            storage.clone(),
            &WorkQueueWorkerConfig::default(),
            &TmContext::none(),
            None,
        ))
        .await
        .expect("dispatch");
    }
    (storage, items)
}

fn age_past_report(memo: &mut source_runtime::RecoveryMemo) {
    for since in memo.idle_since.values_mut() {
        *since = std::time::Instant::now()
            .checked_sub(source_runtime::IDLE_REPORT_AFTER + std::time::Duration::from_secs(1))
            .expect("instant");
    }
}

/// A publication that recovery only replays is reported once (its operation
/// and its manifest are one publication) in `idle_over_1h` after an hour of
/// replays. The age is kept when its units are reused from the memo (MI) and
/// when they are checked again (MR2: under live ingest every replayed unit is
/// rechecked, so resetting there would disable the report), and on the quiet
/// path. Both backends.
#[tokio::test]
async fn a_replayed_publication_ages_once_across_reuse_rechecks_and_quiet_sweeps() {
    for embedded in [false, true] {
        let (storage, _) = replaying_store(embedded).await;
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("replaying sweep");
        assert_eq!(
            memo.idle_since.len(),
            1,
            "one publication: embedded={embedded}: {memo:?}"
        );
        assert_eq!(
            (memo.idle_over_1h, memo.failed_publications),
            (0, 0),
            "{memo:?}"
        );

        // Reused from the memo (a full sweep, nothing moved): the age stays.
        age_past_report(&mut memo);
        memo.quiet = None;
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("reusing sweep");
        assert!(
            memo.reused >= 1 && memo.checked == 0,
            "embedded={embedded}: {memo:?}"
        );
        assert_eq!(
            memo.idle_over_1h, 1,
            "age kept on reuse: embedded={embedded}: {memo:?}"
        );

        // Checked again (nothing remembered): the age stays.
        age_past_report(&mut memo);
        memo.quiet = None;
        memo.settled.clear();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("rechecking sweep");
        assert!(
            memo.checked >= 1 && memo.reused == 0,
            "embedded={embedded}: {memo:?}"
        );
        assert_eq!(
            memo.idle_over_1h, 1,
            "age kept on recheck: embedded={embedded}: {memo:?}"
        );

        // Quiet: skipped, still reported.
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("quiet sweep");
        assert_eq!(
            (memo.skipped, memo.idle_over_1h),
            (1, 1),
            "embedded={embedded}: {memo:?}"
        );
    }
}

/// Failed work is reported at once, re-read on every sweep (never reused, no
/// quiet skip), and the mark clears when the work is requeued. Both backends.
#[tokio::test]
async fn failed_work_is_reported_and_cleared_by_a_requeue() {
    for embedded in [false, true] {
        let (storage, items) = replaying_store(embedded).await;
        let finalizer = items
            .list(SPACE, 1000, None)
            .await
            .expect("queue")
            .into_iter()
            .find(|item| {
                item.kind == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
            })
            .expect("finalizer");
        let set_status = |status: WorkItemStatus| {
            let items = items.clone();
            let finalizer = finalizer.clone();
            async move {
                let mut current = items
                    .get(SPACE, &finalizer.base.id)
                    .await
                    .expect("read")
                    .expect("finalizer");
                current.status = status;
                items
                    .update(SPACE, &finalizer.base.id.clone(), current)
                    .await
                    .expect("status");
            }
        };
        set_status(WorkItemStatus::Failed).await;
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep with failed work");
        assert_eq!(memo.failed_publications, 1, "embedded={embedded}: {memo:?}");
        // The summary names the failed publication by its ids, nothing else.
        let operation = finalizer.payload["_publication"]["operation_id"]
            .as_str()
            .expect("finalizer publication");
        assert_eq!(
            memo.failed_operations,
            format!("{SPACE}:{operation}"),
            "embedded={embedded}"
        );
        assert!(memo.quiet.is_none(), "failed work is re-read: {memo:?}");
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep again");
        assert!(
            memo.reused == 0 && memo.checked >= 1,
            "never reused: {memo:?}"
        );
        assert_eq!(memo.failed_publications, 1, "embedded={embedded}: {memo:?}");

        // Requeued: the next sweep reads it again and the mark is gone.
        set_status(WorkItemStatus::Runnable).await;
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep after requeue");
        assert_eq!(memo.failed_publications, 0, "embedded={embedded}: {memo:?}");
        assert_eq!(memo.failed_operations, "", "embedded={embedded}");
        assert!(memo.quiet.is_some(), "embedded={embedded}: {memo:?}");
    }
}

/// A head-current publication whose operation failed terminally can never be
/// requeued (`begin_operation` refuses a terminal operation), so its failed work
/// must not pin every sweep to a full read: the manifest path settles it and
/// the sweeps go quiet (R-C17). The operation itself stays `failed_terminal`.
#[tokio::test]
async fn a_dead_publication_does_not_pin_sweeps_full() {
    for embedded in [false, true] {
        let (storage, items) = replaying_store(embedded).await;
        let finalizer = items
            .list(SPACE, 1000, None)
            .await
            .expect("queue")
            .into_iter()
            .find(|item| {
                item.kind == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
            })
            .expect("finalizer");
        // The operation fails terminally under the finalizer's own attempt,
        // and the finalizer itself ends failed.
        let mut runnable = finalizer.clone();
        runnable.status = WorkItemStatus::Runnable;
        items
            .update(SPACE, &finalizer.base.id, runnable)
            .await
            .expect("runnable");
        let claim = items
            .claim_with_lease(
                SPACE,
                &finalizer.base.id,
                "dead-publication",
                Utc::now() + chrono::Duration::seconds(60),
            )
            .await
            .expect("claim")
            .expect("owned");
        source_runtime::record_operation_failure(
            &storage,
            &claim,
            FailureClass::Terminal,
            RetryAction::Fail,
        )
        .await
        .expect("terminal receipt");
        // Finished as failed by its own attempt, as the worker would.
        items
            .update_running_for_worker(
                SPACE,
                &finalizer.base.id,
                claim.leased_by.as_deref().expect("token"),
                WorkItemStatus::Failed,
                Some("terminal_failure".into()),
            )
            .await
            .expect("failed")
            .expect("own attempt");
        let operation = finalizer.payload["_publication"]["operation_id"]
            .as_str()
            .expect("finalizer publication");
        let receipt = SourcePublicationRepository::new(storage.clone())
            .operation(SPACE, operation)
            .await
            .expect("receipt")
            .expect("operation");
        assert_eq!(
            receipt.state,
            elephant_types::publication::OperationState::FailedTerminal,
            "embedded={embedded}"
        );

        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep over a dead publication");
        assert_eq!(memo.failed_publications, 0, "embedded={embedded}: {memo:?}");
        assert!(memo.quiet.is_some(), "embedded={embedded}: {memo:?}");
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("quiet sweep");
        assert_eq!(memo.skipped, 1, "embedded={embedded}: {memo:?}");
    }
}

/// A settled dead publication must stay visible to monitoring: every full
/// sweep counts operations per state, and the `FailedTerminal` ones whose source
/// head still names them (R-C16, so R-C17 does not hide them).
#[tokio::test]
async fn the_sweep_counts_failed_terminal_operations_it_settles() {
    for embedded in [false, true] {
        let (storage, items) = replaying_store(embedded).await;
        let finalizer = items
            .list(SPACE, 1000, None)
            .await
            .expect("queue")
            .into_iter()
            .find(|item| {
                item.kind == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
            })
            .expect("finalizer");
        let mut runnable = finalizer.clone();
        runnable.status = WorkItemStatus::Runnable;
        items
            .update(SPACE, &finalizer.base.id, runnable)
            .await
            .expect("runnable");
        let claim = items
            .claim_with_lease(
                SPACE,
                &finalizer.base.id,
                "dead-publication",
                Utc::now() + chrono::Duration::seconds(60),
            )
            .await
            .expect("claim")
            .expect("owned");
        source_runtime::record_operation_failure(
            &storage,
            &claim,
            FailureClass::Terminal,
            RetryAction::Fail,
        )
        .await
        .expect("terminal receipt");
        // A second publication, accepted and never failed.
        accept(&storage, 1).await;

        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("sweep");
        assert_eq!(memo.operations_total, 2, "embedded={embedded}: {memo:?}");
        assert_eq!(memo.failed_terminal, 1, "embedded={embedded}: {memo:?}");
        assert_eq!(
            memo.failed_terminal_head_current, 1,
            "embedded={embedded}: {memo:?}"
        );
        assert!(
            memo.operation_states.contains("failed_terminal=1"),
            "embedded={embedded}: {memo:?}"
        );
    }
}

/// At most 20 failed publications are named, sorted, as `space:operation`.
#[test]
fn failed_publication_names_are_sorted_ids_capped_at_twenty() {
    let failed: std::collections::HashSet<String> = (0..25)
        .map(|index| format!("space-{}\u{1f}operation-{index:02}", index % 2))
        .collect();
    let names = source_runtime::failed_publication_names(&failed);
    let listed: Vec<&str> = names.split(',').collect();
    assert_eq!(listed.len(), source_runtime::FAILED_PUBLICATIONS_NAMED);
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    assert_eq!(listed, sorted);
    assert!(listed.iter().all(|name| name.starts_with("space-")
        && name.contains(":operation-")
        && !name.contains('\u{1f}')));
    assert_eq!(
        source_runtime::failed_publication_names(&std::collections::HashSet::new()),
        ""
    );
}

/// Created work restarts a publication's idle age, even when its other unit
/// only replayed: a configuration change re-plans the publication.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture repositories and guards alive through the complete recovery and currentness assertions."
)]
async fn created_work_restarts_the_idle_age() {
    for embedded in [false, true] {
        let (storage, _) = replaying_store(embedded).await;
        let mut memo = source_runtime::RecoveryMemo::default();
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("replaying sweep");
        assert_eq!(memo.idle_since.len(), 1, "embedded={embedded}: {memo:?}");
        age_past_report(&mut memo);

        let spaces = SpaceConfigRepository::new(storage.clone());
        let mut configuration = spaces
            .get_by_space_id(SPACE)
            .await
            .expect("configuration")
            .expect("present");
        configuration
            .processing
            .as_mut()
            .expect("processing")
            .generation += 1;
        spaces
            .update(SPACE, &configuration.base.id.clone(), configuration)
            .await
            .expect("new generation");
        memo.quiet = None;
        Box::pin(source_runtime::recover_sources_with(&storage, &mut memo))
            .await
            .expect("re-planning sweep");
        assert!(memo.recovered >= 1, "embedded={embedded}: {memo:?}");
        assert!(memo.idle_since.is_empty(), "embedded={embedded}: {memo:?}");
        assert_eq!(memo.idle_over_1h, 0, "embedded={embedded}: {memo:?}");
    }
}
