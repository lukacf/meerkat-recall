//! The historical stored-label exception: the pure proof decision, and the
//! source-less and head-less revision paths, which never take it.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]

use super::*;
use crate::historical_adoption::{
    HistoricalDocumentProof, HistoricalRevisionDisposition, HistoricalRevisionSelection,
};
use chrono::Utc;
use elephant_types::records::doc_revision::RendererMetadata;
use elephant_types::records::SourceType;
use elephant_types::{Link, RecordId};

const SPACE: &str = "label-proof";
const TEXT: &str = "Original bytes\n";

fn digest(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

fn wrong_label() -> String {
    "0".repeat(64)
}

fn base(table: TableName) -> BaseFields {
    BaseFields::new(RecordId::new_v4(table), SPACE.into(), "label-oracle".into())
}

fn revision(doc: &RecordId, text: &str, label: &str) -> DocRevision {
    DocRevision {
        base: base(TableName::DocRevision),
        doc: Link::new(doc.clone()),
        text: text.into(),
        text_hash: label.into(),
        renderer: RendererMetadata {
            name: "original".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    }
}

/// `stored_hash_differs`: `None` records no selection at all.
fn proof(stored_hash_differs: Option<bool>, certified_text: &str) -> HistoricalDocumentProof {
    HistoricalDocumentProof {
        original_row_sha256: "a".repeat(64),
        original_source_id: None,
        document_fingerprint: "document".into(),
        revision_fingerprint: "revision".into(),
        original_text_sha256: digest(certified_text),
        doc_content_sha256: "c".repeat(64),
        node_fingerprints: BTreeMap::new(),
        revision_selection: stored_hash_differs.map(|flag| HistoricalRevisionSelection {
            version: 1,
            disposition: HistoricalRevisionDisposition::ActiveOriginal,
            tied_candidates: vec![],
            stored_hash_differs: flag,
            retained_revisions: BTreeMap::new(),
            derived_superseded: vec![],
            unaddressable_nodes: vec![],
        }),
    }
}

#[test]
fn only_a_recorded_label_difference_over_the_certified_bytes_excuses_a_label() {
    let doc = RecordId::new_v4(TableName::Doc);
    let labelled = revision(&doc, TEXT, &wrong_label());
    assert!(label_excused_by_proof(
        Some(&proof(Some(true), TEXT)),
        &labelled
    ));
    // No proof, no selection, or a selection that records no difference.
    assert!(!label_excused_by_proof(None, &labelled));
    assert!(!label_excused_by_proof(Some(&proof(None, TEXT)), &labelled));
    assert!(!label_excused_by_proof(
        Some(&proof(Some(false), TEXT)),
        &labelled
    ));
    // Changed bytes are not the certified bytes, whatever the flag says.
    let changed = revision(&doc, "Changed bytes\n", &wrong_label());
    assert!(!label_excused_by_proof(
        Some(&proof(Some(true), TEXT)),
        &changed
    ));
}

async fn document_with_revision(
    client: &StorageClient,
    source: Option<&Source>,
    label: &str,
) -> DocRevision {
    let doc = DocRepository::new(client.clone())
        .create(Doc {
            base: base(TableName::Doc),
            title: "Label oracle".into(),
            text: TEXT.into(),
            sidecar_text: None,
            source: source.map(|source| Link::new(source.base.id.clone())),
            media_attachments: vec![],
            rendition_key: uuid::Uuid::new_v4().to_string(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
    DocRevisionRepository::new(client.clone())
        .create(revision(&doc.base.id, TEXT, label))
        .await
        .unwrap()
}

#[tokio::test]
async fn source_less_and_head_less_revisions_never_excuse_a_label() {
    let client = StorageClient::new_embedded().await.unwrap();
    let source = SourceRepository::new(client.clone())
        .create(Source::new(
            base(TableName::Source),
            SourceType::Manual,
            "observed".into(),
        ))
        .await
        .unwrap();
    // A retained source-less document, then a source-first document whose
    // live Source has no publication head. Each reads with an exact label.
    for source in [None, Some(&source)] {
        let exact = document_with_revision(&client, source, &digest(TEXT)).await;
        let reader = ReadEligibility::new(client.clone());
        assert!(reader.revision(&exact, &|_| true).await.unwrap().is_some());
        let labelled = document_with_revision(&client, source, &wrong_label()).await;
        let reader = ReadEligibility::new(client.clone());
        assert!(reader
            .revision(&labelled, &|_| true)
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn review_uses_the_single_authorized_quotation_from_projection() {
    let client = StorageClient::new_embedded().await.unwrap();
    let revision = document_with_revision(&client, None, &digest(TEXT)).await;
    let mut claim = super::tests::assertion();
    claim.base = base(TableName::Assertion);
    claim.evidence.revision = Link::new(revision.base.id.clone());
    claim.evidence.end = u32::try_from(TEXT.len()).unwrap();
    claim.evidence.quote_hash = digest(TEXT);
    let visits = std::sync::atomic::AtomicUsize::new(0);
    let allow = |base: &BaseFields| {
        if base.id == revision.base.id {
            visits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        true
    };
    let evidence = crate::assertion_review::review_evidence(&client, &claim, &allow)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evidence.quote, TEXT);
    assert_eq!(visits.load(std::sync::atomic::Ordering::Relaxed), 1);
    for denied in [&claim.base.id, revision.doc.id(), &revision.base.id] {
        assert!(
            crate::assertion_review::review_evidence(&client, &claim, &|base| &base.id != denied)
                .await
                .unwrap()
                .is_none()
        );
    }
    claim.evidence.quote_hash = wrong_label();
    assert!(
        crate::assertion_review::review_evidence(&client, &claim, &allow)
            .await
            .unwrap()
            .is_none()
    );
}
