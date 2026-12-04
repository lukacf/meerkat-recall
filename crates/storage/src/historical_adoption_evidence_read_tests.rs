//! Imported assertions keep the legacy evidence forms their writer produced:
//! a node link that names the extraction anchor rather than the containing
//! node, empty spans at a non-zero offset, the legacy quote hash and
//! character offsets. Each reads only on a historical publication and only
//! when it still binds the exact revision bytes.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::significant_drop_tightening,
    clippy::too_many_lines
)]

use super::*;
use crate::canonical_commit::CanonicalRecord;
use crate::historical_adoption::{backend_tests, tests};
use crate::read_eligibility::ReadEligibility;
use crate::{Repository, StorageClient, StorageResult};
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{Assertion, BaseFields, Doc, DocNode, DocRevision};
use elephant_types::{Link, RecordId, TableName};

const SNAPSHOT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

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

fn sha(text: &str) -> String {
    crate::digest::sha256_hex(text.as_bytes())
}

fn node(revision: &RecordId, start: u32, end: u32, key: &str) -> DocNode {
    DocNode {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocNode),
            "history-test".into(),
            "original".into(),
        ),
        revision: Link::new(revision.clone()),
        role: NodeRole::Paragraph,
        span: TextSpan::new(start, end),
        node_key: key.into(),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    }
}

fn assertion(revision: &RecordId, node: &RecordId, start: u32, end: u32, hash: &str) -> Assertion {
    serde_json::from_value(serde_json::json!({
        "id": RecordId::new_v4(TableName::Assertion), "space_id": "history-test",
        "created_at": chrono::Utc::now(), "updated_at": chrono::Utc::now(), "created_by": "original-agent",
        "provenance": {}, "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
        "subject_text": "Original entity", "predicate_raw": "attended", "object_text": "Original event",
        "evidence": {"revision": revision, "node": node, "start": start, "end": end, "quote_hash": hash},
        "observed_at": chrono::Utc::now(), "asserted_at": chrono::Utc::now(),
        "assertion_key": format!("legacy-{}", uuid::Uuid::new_v4()), "confidence": 0.8
    }))
    .unwrap()
}

/// The fixture text is `"Original αβ evidence\n"`: bytes 0..9 `"Original "`,
/// 9..11 `α`, 11..13 `β`, 13 a space, 14..22 `"evidence"`. Live nodes cover
/// 0..9 (first) and 9..14 (second); 14..23 is in no node.
struct Imported {
    client: StorageClient,
    rows: Vec<(&'static str, Assertion)>,
}

async fn adopt() -> Imported {
    let client = StorageClient::new_memory().await.unwrap();
    let rows = Box::pin(
        client.with_transfer_barrier(SNAPSHOT, move |exclusive| async move {
            initialize(&exclusive).await?;
            let document = tests::document();
            assert_eq!(document.text, "Original αβ evidence\n");
            let original_document = serde_json::to_value(&document).unwrap();
            let revision = DocRevision {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::DocRevision),
                    "history-test".into(),
                    "original".into(),
                ),
                doc: Link::new(document.base.id.clone()),
                text: document.text.clone(),
                text_hash: sha(&document.text),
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
            let rev = revision.base.id.clone();
            let first = node(&rev, 0, 9, "first");
            let second = node(&rev, 9, 14, "second");
            let (n1, n2) = (first.base.id.clone(), second.base.id.clone());
            let legacy = crate::historical_quote_conversion::legacy_quote_hash;
            let rows: Vec<(&'static str, Assertion)> = vec![
                // Controls: exact modern evidence inside the cited node.
                ("exact", assertion(&rev, &n1, 0, 8, &sha("Original"))),
                // A: the quote lies in the second node; the link names the first.
                ("anchor_link", assertion(&rev, &n1, 9, 13, &sha("αβ"))),
                // B2: an empty span at a non-zero offset.
                ("empty_nonzero", assertion(&rev, &n1, 5, 5, "")),
                // C: the legacy writer's quote hash over these bytes.
                (
                    "legacy_hash",
                    assertion(&rev, &n1, 0, 8, &legacy("Original")),
                ),
                // Character offsets 10..11 name "β" (bytes 11..13).
                ("char_offsets", assertion(&rev, &n2, 10, 11, &sha("β"))),
                // Negative controls.
                (
                    "outside_every_node",
                    assertion(&rev, &n1, 14, 22, &sha("evidence")),
                ),
                ("wrong_hash", assertion(&rev, &n1, 0, 8, &sha("Origin"))),
                (
                    "wrong_legacy_hash",
                    assertion(&rev, &n1, 0, 8, &legacy("Origin")),
                ),
                (
                    "char_offsets_wrong_hash",
                    assertion(&rev, &n2, 10, 11, &sha("α")),
                ),
            ];
            let HistoricalRevisionChoice::Original { selection, .. } = choose_historical_revision(
                &document,
                std::slice::from_ref(&revision),
                &[&[first.clone(), second.clone()][..]],
            )?
            else {
                panic!("one exact active original is selected");
            };
            crate::DocRepository::new(exclusive.clone())
                .create(document.clone())
                .await?;
            crate::DocRevisionRepository::new(exclusive.clone())
                .create(revision.clone())
                .await?;
            for row in [&first, &second] {
                crate::DocNodeRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            for (_, row) in &rows {
                crate::AssertionRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            let authority = HistoricalAdoptionRepository::new(exclusive.clone())
                .prepare_authority(tests::plan(vec![tests::declaration(&document)]))?;
            Box::pin(
                authority.adopt_group(
                    "hc-legacy-original",
                    HistoricalGroupRows {
                        documents: vec![HistoricalOriginalDocument {
                            document,
                            original_document,
                            revision,
                            nodes: vec![first, second],
                            selection,
                            retained: vec![],
                        }],
                        original_sources: vec![],
                        graph: rows
                            .iter()
                            .map(|(_, row)| CanonicalRecord::Assertion(Box::new(row.clone())))
                            .collect(),
                    },
                ),
            )
            .await?;
            Ok(rows)
        }),
    )
    .await
    .unwrap();
    Imported { client, rows }
}

async fn visible(imported: &Imported, name: &str) -> bool {
    let (_, row) = imported
        .rows
        .iter()
        .find(|(label, _)| *label == name)
        .unwrap();
    let stored = crate::AssertionRepository::new(imported.client.clone())
        .get("history-test", &row.base.id)
        .await
        .unwrap()
        .unwrap();
    ReadEligibility::new(imported.client.clone())
        .project(stored, &|_| true)
        .await
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn imported_legacy_evidence_forms_read_against_the_exact_revision_bytes() {
    let imported = adopt().await;
    assert!(visible(&imported, "exact").await, "control");
    assert!(
        visible(&imported, "anchor_link").await,
        "A: legacy anchor link"
    );
    assert!(
        visible(&imported, "empty_nonzero").await,
        "B2: empty non-zero span"
    );
    assert!(
        visible(&imported, "legacy_hash").await,
        "C: legacy quote hash"
    );
    assert!(
        visible(&imported, "char_offsets").await,
        "C: character offsets"
    );
}

#[tokio::test]
async fn imported_evidence_that_binds_no_exact_bytes_stays_refused() {
    let imported = adopt().await;
    assert!(
        !visible(&imported, "outside_every_node").await,
        "A: no live node holds the span"
    );
    assert!(!visible(&imported, "wrong_hash").await);
    assert!(
        !visible(&imported, "wrong_legacy_hash").await,
        "C: wrong legacy hash"
    );
    assert!(!visible(&imported, "char_offsets_wrong_hash").await);
    // B2 negative: an empty non-zero span on a row that no historical
    // adoption published stays refused.
    let client = &imported.client;
    let doc = crate::DocRepository::new(client.clone())
        .create(Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "history-test".into(),
                "manual".into(),
            ),
            title: "Manual".into(),
            text: "Manual body text\n".into(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![],
            rendition_key: uuid::Uuid::new_v4().to_string(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
    let revision = crate::DocRevisionRepository::new(client.clone())
        .create(DocRevision {
            base: BaseFields::new(
                RecordId::new_v4(TableName::DocRevision),
                "history-test".into(),
                "manual".into(),
            ),
            doc: Link::new(doc.base.id.clone()),
            text: doc.text.clone(),
            text_hash: sha(&doc.text),
            renderer: RendererMetadata {
                name: "manual".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: chrono::Utc::now(),
        })
        .await
        .unwrap();
    let manual_node = crate::DocNodeRepository::new(client.clone())
        .create(node(&revision.base.id, 0, 6, "manual"))
        .await
        .unwrap();
    let empty = crate::AssertionRepository::new(client.clone())
        .create(assertion(&revision.base.id, &manual_node.base.id, 3, 3, ""))
        .await
        .unwrap();
    assert!(
        ReadEligibility::new(client.clone())
            .project(empty, &|_| true)
            .await
            .unwrap()
            .is_none(),
        "B2: not imported"
    );
}
