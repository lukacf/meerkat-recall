//! A historical original whose stored `text_hash` label differs from its bytes
//! (`HistoricalRevisionSelection::stored_hash_differs`) reads through the
//! exact adoption proof, and only through it.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::significant_drop_tightening
)]

use super::*;
use crate::historical_adoption::{backend_tests, tests};
use crate::read_eligibility::ReadEligibility;
use crate::{Repository, StorageClient, StorageResult};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{BaseFields, DocNode, DocRevision};
use elephant_types::{Link, RecordId, TableName};

const SNAPSHOT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const NO_NODES: &[DocNode] = &[];
const WRONG_LABEL: &str = "0000000000000000000000000000000000000000000000000000000000000000";

async fn initialize(client: &StorageClient) -> StorageResult<()> {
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
    ] {
        client.query_checked(sql).await?;
    }
    client.initialize_journal_identity().await?;
    HistoricalAdoptionRepository::new(client.clone())
        .bootstrap_configuration(SNAPSHOT, backend_tests::config())
        .await?;
    Ok(())
}

struct Adopted {
    client: StorageClient,
    doc: RecordId,
    revision: RecordId,
    selection: Option<HistoricalRevisionSelection>,
}

/// Adopts one original document whose only revision carries `label` (the
/// exact digest when `None`), with the shared rule's selection unless
/// `drop_selection` withholds it.
async fn adopt(label: Option<&'static str>, drop_selection: bool) -> StorageResult<Adopted> {
    let client = StorageClient::new_memory().await?;
    let (doc, revision, selection) = Box::pin(client.with_transfer_barrier(
        SNAPSHOT,
        move |exclusive| async move {
            initialize(&exclusive).await?;
            let document = tests::document();
            let original_document = serde_json::to_value(&document).unwrap();
            let revision = DocRevision {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::DocRevision),
                    "history-test".into(),
                    "original".into(),
                ),
                doc: Link::new(document.base.id.clone()),
                text: document.text.clone(),
                text_hash: label.map_or_else(|| sha256(document.text.as_bytes()), str::to_owned),
                renderer: RendererMetadata {
                    name: "original".into(),
                    version: "1".into(),
                    config_hash: None,
                },
                manifest: None,
                supersedes: None,
                status: RevisionStatus::Active,
                rendered_at: chrono::Utc::now(),
            };
            let HistoricalRevisionChoice::Original { selection, .. } = choose_historical_revision(
                &document,
                std::slice::from_ref(&revision),
                &[NO_NODES],
            )?
            else {
                panic!("one exact active original is selected");
            };
            let selection = if drop_selection { None } else { selection };
            crate::DocRepository::new(exclusive.clone())
                .create(document.clone())
                .await?;
            crate::DocRevisionRepository::new(exclusive.clone())
                .create(revision.clone())
                .await?;
            let authority = HistoricalAdoptionRepository::new(exclusive.clone())
                .prepare_authority(tests::plan(vec![tests::declaration(&document)]))?;
            Box::pin(authority.adopt_group(
                "hc-legacy-original",
                HistoricalGroupRows {
                    documents: vec![HistoricalOriginalDocument {
                        document: document.clone(),
                        original_document,
                        revision: revision.clone(),
                        nodes: vec![],
                        selection: selection.clone(),
                        retained: vec![],
                    }],
                    original_sources: vec![],
                    graph: vec![],
                },
            ))
            .await?;
            Ok((document.base.id, revision.base.id, selection))
        },
    ))
    .await?;
    Ok(Adopted {
        client,
        doc,
        revision,
        selection,
    })
}

/// (revision(), document(), projected revision, projected document).
async fn reads(adopted: &Adopted) -> (bool, bool, bool, bool) {
    let client = &adopted.client;
    let doc = crate::DocRepository::new(client.clone())
        .get("history-test", &adopted.doc)
        .await
        .unwrap()
        .unwrap();
    let revision = crate::DocRevisionRepository::new(client.clone())
        .get("history-test", &adopted.revision)
        .await
        .unwrap()
        .unwrap();
    let direct = ReadEligibility::new(client.clone());
    (
        direct
            .revision(&revision, &|_| true)
            .await
            .unwrap()
            .is_some(),
        direct.document(&doc, &|_| true).await.unwrap(),
        ReadEligibility::new(client.clone())
            .project(revision, &|_| true)
            .await
            .unwrap()
            .is_some(),
        ReadEligibility::new(client.clone())
            .project(doc, &|_| true)
            .await
            .unwrap()
            .is_some(),
    )
}

#[tokio::test]
async fn a_recorded_stored_label_difference_reads_through_its_proof() {
    // Control: an exact label needs no exception.
    let exact = adopt(None, false).await.unwrap();
    assert!(exact.selection.is_none());
    assert_eq!(reads(&exact).await, (true, true, true, true));
    let labelled = adopt(Some(WRONG_LABEL), false).await.unwrap();
    assert!(labelled
        .selection
        .as_ref()
        .is_some_and(|selection| selection.stored_hash_differs));
    assert_eq!(reads(&labelled).await, (true, true, true, true));
}

#[tokio::test]
async fn the_exception_needs_the_recorded_decision_and_the_certified_bytes() {
    // Without the recorded decision the importer refuses the revision outright,
    // so no adopted publication carries a differing label without the flag.
    assert!(adopt(Some(WRONG_LABEL), true).await.is_err());
    // Changed bytes under the recorded decision stay refused.
    let labelled = adopt(Some(WRONG_LABEL), false).await.unwrap();
    let mut changed = crate::DocRevisionRepository::new(labelled.client.clone())
        .get("history-test", &labelled.revision)
        .await
        .unwrap()
        .unwrap();
    changed.text = "Changed bytes\n".into();
    crate::DocRevisionRepository::new(labelled.client.clone())
        .update("history-test", &labelled.revision, changed)
        .await
        .unwrap();
    assert_eq!(reads(&labelled).await, (false, false, false, false));
}
