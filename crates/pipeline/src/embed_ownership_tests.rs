//! No external provider calls: recording fake vectors cross the real worker and storage seam.
#![allow(clippy::expect_used, clippy::unwrap_used)]
use super::*;
use elephant_embeddings::{FakeEmbeddingProvider, PartitionManager};
use elephant_storage::source_publication::AcceptSourceRevision;
use elephant_storage::{
    DocRepository, Repository, SourcePublicationRepository, SpaceConfigRepository, StorageClient,
};
use elephant_types::publication::SourcePrecondition;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{DocRevision, RendererMetadata, RevisionStatus};
use elephant_types::records::{Doc, Source, SourceType, SpaceConfig};
use elephant_types::{RecordId, TableName};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const SPACE: &str = "quiet-named-space";
const MODEL: &str = "ownership-test";

async fn accept(client: &StorageClient, source: &RecordId) {
    let mut record = Source::new(
        BaseFields::new(source.clone(), SPACE.into(), "test".into()),
        SourceType::Manual,
        "hash-r1".into(),
    );
    record.metadata = serde_json::json!({"_manual_doc":{"text":"hello"}});
    SourcePublicationRepository::new(client.clone())
        .accept(AcceptSourceRevision {
            source: record,
            revision_id: "r1".into(),
            expected: SourcePrecondition::Absent,
            idempotency_key: "ownership-r1".into(),
            request_fingerprint: "ownership-r1".into(),
            reactivate: false,
            recreate_after_erasure: false,
            authorized: None,
            authorized_document: None,
        })
        .await
        .expect("real source acceptance");
}

async fn fixture() -> (StorageClient, RecordId, DocNode) {
    let client = StorageClient::new_embedded().await.expect("backend");
    let config: SpaceConfig = serde_json::from_value(serde_json::json!({
        "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,
        "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test","deleted_at":null,
        "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
        "provenance":{},"subjects":[],"subjects_state":"complete",
        "embedding_provider":"fake","embedding_model":MODEL,"embedding_dims":3
    }))
    .unwrap();
    SpaceConfigRepository::new(client.clone())
        .create(config)
        .await
        .unwrap();
    let source = RecordId::new_v4(TableName::Source);
    let doc = Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            SPACE.into(),
            "test".into(),
        ),
        title: "test".into(),
        text: "hello".into(),
        sidecar_text: None,
        source: Some(Link::new(source.clone())),
        media_attachments: vec![],
        rendition_key: "test".into(),
        metadata: serde_json::json!({}),
    };
    let revision = DocRevision {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocRevision),
            SPACE.into(),
            "test".into(),
        ),
        doc: Link::new(doc.base.id.clone()),
        text: "hello".into(),
        text_hash: "hash".into(),
        renderer: RendererMetadata {
            name: "test".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    let node = DocNode {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocNode),
            SPACE.into(),
            "test".into(),
        ),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Chunk,
        span: TextSpan::new(0, 5),
        node_key: "test".into(),
        text: Some("hello".into()),
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    };
    DocRepository::new(client.clone())
        .create(doc)
        .await
        .unwrap();
    DocRevisionRepository::new(client.clone())
        .create(revision)
        .await
        .unwrap();
    DocNodeRepository::new(client.clone())
        .create(node.clone())
        .await
        .unwrap();
    (client, source, node)
}

struct RecordingProvider {
    calls: Arc<AtomicUsize>,
    acquire_source: Option<(StorageClient, RecordId)>,
    fail_next: std::sync::atomic::AtomicBool,
    refuse: std::sync::Mutex<Option<String>>,
    too_large: std::sync::Mutex<Option<String>>,
    refuse_once: std::sync::Mutex<Option<String>>,
}
#[async_trait::async_trait]
impl EmbeddingProvider for RecordingProvider {
    fn model(&self) -> &str {
        MODEL
    }
    fn dimensions(&self) -> usize {
        3
    }
    async fn embed(
        &self,
        texts: &[String],
    ) -> elephant_embeddings::EmbeddingResult<Vec<EmbeddingVector>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let large = self.too_large.lock().unwrap().clone();
        if large.is_some_and(|large| texts.contains(&large)) {
            return Err(elephant_embeddings::EmbeddingError::InputTooLarge {
                preprocessing: "test",
            });
        }
        {
            let mut once = self.refuse_once.lock().unwrap();
            if once.as_ref().is_some_and(|text| texts.contains(text)) {
                *once = None;
                return Err(elephant_embeddings::EmbeddingError::ProviderError(
                    "429 rate limited".into(),
                ));
            }
        }
        let refused = self.refuse.lock().unwrap().clone();
        if refused.is_some_and(|refused| texts.contains(&refused)) {
            return Err(elephant_embeddings::EmbeddingError::ProviderError(
                "refused".into(),
            ));
        }
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(elephant_embeddings::EmbeddingError::ProviderError(
                "transient".into(),
            ));
        }
        if let Some((client, source)) = &self.acquire_source {
            accept(client, source).await;
        }
        FakeEmbeddingProvider::new(MODEL, 3).embed(texts).await
    }
}
fn worker(
    client: &StorageClient,
    calls: &Arc<AtomicUsize>,
    acquire_source: Option<RecordId>,
) -> EmbedWorker<RecordingProvider> {
    EmbedWorker::new(
        DocNodeRepository::new(client.clone()),
        DocRevisionRepository::new(client.clone()),
        NodeEmbeddingRepository::new(client.clone(), PartitionManager::new()),
        RecordingProvider {
            calls: calls.clone(),
            acquire_source: acquire_source.map(|source| (client.clone(), source)),
            fail_next: std::sync::atomic::AtomicBool::new(false),
            refuse: std::sync::Mutex::new(None),
            too_large: std::sync::Mutex::new(None),
            refuse_once: std::sync::Mutex::new(None),
        },
    )
}

#[tokio::test]
#[expect(
    clippy::cloned_ref_to_slice_refs,
    reason = "Retain both original owned request slices and zero-dispatch coverage assertions for managed nodes."
)]
async fn managed_nodes_never_dispatch_through_generic_embedding_entrypoints() {
    let (client, source, node) = fixture().await;
    accept(&client, &source).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    assert_eq!(
        worker
            .process_pending(SPACE, 1)
            .await
            .unwrap()
            .chunks_processed,
        0
    );
    assert!(worker
        .embed_chunks(SPACE, &[node.base.id.clone()])
        .await
        .is_err());
    assert!(worker
        .embed_exact_nodes(SPACE, &[node.base.id.clone()])
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        DocNodeRepository::new(client)
            .get(SPACE, &node.base.id)
            .await
            .unwrap()
            .unwrap()
            .embedding_model,
        None
    );
}

#[tokio::test]
async fn source_acceptance_during_provider_call_refuses_generic_vector_and_marker() {
    let (client, source, node) = fixture().await;
    let calls = Arc::new(AtomicUsize::new(0));
    assert!(worker(&client, &calls, Some(source))
        .process_pending(SPACE, 1)
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        DocNodeRepository::new(client.clone())
            .get(SPACE, &node.base.id)
            .await
            .unwrap()
            .unwrap()
            .embedding_model,
        None
    );
    assert!(client
        .embedded_store()
        .unwrap()
        .scan::<NodeEmbedding>()
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn unmanaged_document_still_embeds_and_leaves_the_pending_queue() {
    let (client, _, node) = fixture().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    assert_eq!(
        worker
            .process_pending(SPACE, 1)
            .await
            .unwrap()
            .chunks_processed,
        1
    );
    assert_eq!(
        worker
            .process_pending(SPACE, 1)
            .await
            .unwrap()
            .chunks_processed,
        0
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        DocNodeRepository::new(client.clone())
            .get(SPACE, &node.base.id)
            .await
            .unwrap()
            .unwrap()
            .embedding_model
            .as_deref(),
        Some(MODEL)
    );
    assert_eq!(
        client
            .embedded_store()
            .unwrap()
            .scan::<NodeEmbedding>()
            .await
            .unwrap()
            .len(),
        1
    );
}

/// A second standalone document whose node is created at `created_at`.
async fn standalone_at(
    client: &StorageClient,
    first: &DocNode,
    created_at: chrono::DateTime<Utc>,
) -> DocNode {
    standalone_with(client, first, created_at, "hello").await
}

/// [`standalone_at`] with its own `text`.
async fn standalone_with(
    client: &StorageClient,
    first: &DocNode,
    created_at: chrono::DateTime<Utc>,
    text: &str,
) -> DocNode {
    let base = |table| BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into());
    let doc = Doc {
        base: base(TableName::Doc),
        title: "second".into(),
        text: text.into(),
        sidecar_text: None,
        source: None,
        media_attachments: vec![],
        rendition_key: format!("second-{text}"),
        metadata: serde_json::json!({}),
    };
    let revision = DocRevision {
        base: base(TableName::DocRevision),
        doc: Link::new(doc.base.id.clone()),
        text: text.into(),
        text_hash: "hash".into(),
        renderer: RendererMetadata {
            name: "test".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    let mut node = first.clone();
    node.span = TextSpan::new(0, u32::try_from(text.len()).unwrap());
    node.text = Some(text.into());
    node.base = base(TableName::DocNode);
    node.base.created_at = created_at;
    node.revision = Link::new(revision.base.id.clone());
    node.node_key = format!("second-{text}");
    DocRepository::new(client.clone())
        .create(doc)
        .await
        .unwrap();
    DocRevisionRepository::new(client.clone())
        .create(revision)
        .await
        .unwrap();
    DocNodeRepository::new(client.clone())
        .create(node.clone())
        .await
        .unwrap();
    node
}

async fn embedded_model(client: &StorageClient, node: &DocNode) -> Option<String> {
    DocNodeRepository::new(client.clone())
        .get(SPACE, &node.base.id)
        .await
        .unwrap()
        .unwrap()
        .embedding_model
}

/// R-O02 wiring: a background pass examines one page and steps past a
/// managed node; the unmanaged node behind it embeds on the next walk pass
/// (the pass between is the fresh cursor's). The full walk would embed it on
/// the first pass.
#[tokio::test]
async fn background_pass_reads_one_page_past_a_managed_node() {
    let (client, source, managed) = fixture().await;
    accept(&client, &source).await;
    // Stamped just after the managed node and before the walk begins, so the
    // walk (not the fresh cursor) reaches it.
    let standalone = standalone_at(
        &client,
        &managed,
        managed.base.created_at + chrono::Duration::microseconds(1),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    let mut walks = BackgroundEmbedWalks::default();
    let mut embedded = Vec::new();
    for _ in 0..3 {
        embedded.push(walks.pass(&worker, SPACE, 1).await.unwrap().chunk_ids);
    }
    assert_eq!(
        embedded,
        vec![vec![], vec![], vec![standalone.base.id.clone()]],
        "walk (managed page), fresh (nothing new), walk (the standalone node)"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(embedded_model(&client, &managed).await, None);
    assert_eq!(
        embedded_model(&client, &standalone).await.as_deref(),
        Some(MODEL)
    );
}

/// R-O02: a page whose embedding failed is read again on the next pass
/// instead of waiting for the walk to come round.
#[tokio::test]
async fn a_failed_page_is_read_again_next_pass() {
    let (client, _, first) = fixture().await;
    let second = standalone_at(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(1),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    worker.provider.fail_next.store(true, Ordering::SeqCst);
    let mut walk = PendingEmbeddingWalk::starting_now();
    let before = walk.clone();
    assert!(worker
        .process_pending_page(SPACE, 1, &mut walk)
        .await
        .is_err());
    assert_eq!(walk, before, "a failed page keeps the walk where it was");
    let retried = worker
        .process_pending_page(SPACE, 1, &mut walk)
        .await
        .unwrap();
    assert_eq!(retried.chunk_ids, vec![first.base.id.clone()]);
    assert_eq!(embedded_model(&client, &second).await, None);
}

/// R-O02 bound: with 20,000 source-managed nodes pending, a node created
/// after the walk began (in `created_at` order) embeds within two passes. The walk alone would reach
/// it after ceil(pending / batch) passes: 200 here, 1000 s at the 5 s poll.
/// The 60 s bound would hold without the fresh cursor only while a space has
/// at most 12 x 100 = 1200 pending nodes (12 passes of 5 s); check the
/// production pending count against that before dropping it.
#[tokio::test]
async fn a_new_node_embeds_within_two_passes_behind_a_large_managed_backlog() {
    let (client, source, managed) = fixture().await;
    accept(&client, &source).await;
    // One store transaction: a mutation per node would sync the WAL 20,000 times.
    let backlog: Vec<DocNode> = (1..20_000)
        .map(|position| {
            let mut node = managed.clone();
            node.base.id = RecordId::new_v4(TableName::DocNode);
            node.node_key = format!("managed-{position}");
            node
        })
        .collect();
    client
        .embedded_store()
        .unwrap()
        .mutate(move |tx| {
            for node in backlog {
                tx.create(node)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    let mut walks = BackgroundEmbedWalks::default();
    assert!(walks
        .pass(&worker, SPACE, 100)
        .await
        .unwrap()
        .chunk_ids
        .is_empty());
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let new = standalone_at(&client, &managed, Utc::now()).await;
    let mut embedded = Vec::new();
    for _ in 0..2 {
        embedded.extend(walks.pass(&worker, SPACE, 100).await.unwrap().chunk_ids);
    }
    assert_eq!(embedded, vec![new.base.id.clone()]);
    assert_eq!(embedded_model(&client, &new).await.as_deref(), Some(MODEL));
}

/// R-O02: an input the provider always refuses holds its page for three
/// passes; then the page is isolated, its other node embeds, the refused one
/// stays pending (the refusal may be transient), and the space moves on.
#[tokio::test]
async fn an_always_refused_input_stays_pending_and_the_space_moves_on() {
    let (client, _, first) = fixture().await;
    let refused = standalone_with(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(1),
        "refused text",
    )
    .await;
    let later = standalone_with(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(2),
        "later text",
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.refuse.lock().unwrap() = Some("refused text".into());
    let mut walks = BackgroundEmbedWalks::default();
    for pass in 0..2 {
        assert!(walks.pass(&worker, SPACE, 2).await.is_err(), "pass {pass}");
    }
    let mut embedded = walks.pass(&worker, SPACE, 2).await.unwrap().chunk_ids;
    // The refused node is still pending, so the fresh cursor's page (it and
    // `later`) fails in turn and is isolated the same way.
    for _ in 0..5 {
        if let Ok(result) = walks.pass(&worker, SPACE, 2).await {
            embedded.extend(result.chunk_ids);
        }
    }
    assert_eq!(embedded, vec![first.base.id.clone(), later.base.id.clone()]);
    assert_eq!(embedded_model(&client, &refused).await, None);
    let nodes = DocNodeRepository::new(client.clone());
    let counts = nodes.count_embedding_progress(SPACE).await.unwrap();
    assert_eq!((counts.pending, counts.unembeddable), (1, 0));
    assert_eq!(
        walks.refused_pending(&nodes, SPACE).await.unwrap(),
        1,
        "the refused node is counted, not hidden"
    );
    nodes.delete(SPACE, &refused.base.id).await.unwrap();
    assert_eq!(
        walks.refused_pending(&nodes, SPACE).await.unwrap(),
        0,
        "a deleted node is no longer counted"
    );
}

/// R-O02: a node whose input fails only while its page is being isolated
/// (one rate limit among successes) is not marked; it embeds on the next lap.
#[tokio::test]
async fn a_transient_failure_during_isolation_marks_nothing() {
    let (client, _, first) = fixture().await;
    let flaky = standalone_with(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(1),
        "flaky text",
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.refuse.lock().unwrap() = Some("flaky text".into());
    let mut walks = BackgroundEmbedWalks::default();
    for _ in 0..2 {
        assert!(walks.pass(&worker, SPACE, 2).await.is_err());
    }
    // The third failure isolates the page: `first` embeds, `flaky` fails.
    assert_eq!(
        walks.pass(&worker, SPACE, 2).await.unwrap().chunk_ids,
        vec![first.base.id.clone()]
    );
    assert_eq!(embedded_model(&client, &flaky).await, None);
    let nodes = DocNodeRepository::new(client.clone());
    assert_eq!(walks.refused_pending(&nodes, SPACE).await.unwrap(), 1);
    *worker.provider.refuse.lock().unwrap() = None;
    let mut embedded = Vec::new();
    for _ in 0..4 {
        embedded.extend(walks.pass(&worker, SPACE, 2).await.unwrap().chunk_ids);
    }
    assert_eq!(embedded, vec![flaky.base.id.clone()]);
    assert_eq!(
        walks.refused_pending(&nodes, SPACE).await.unwrap(),
        0,
        "an embedded node is no longer counted"
    );
}

/// R-O02: an input the provider refuses as too large is marked
/// `unembeddable:input_too_large` when its page is isolated, and counts as
/// unembeddable; no retry could fix it.
#[tokio::test]
async fn an_input_too_large_is_marked_unembeddable() {
    let (client, _, first) = fixture().await;
    let large = standalone_with(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(1),
        "large text",
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.too_large.lock().unwrap() = Some("large text".into());
    let mut walks = BackgroundEmbedWalks::default();
    for _ in 0..2 {
        assert!(walks.pass(&worker, SPACE, 2).await.is_err());
    }
    assert_eq!(
        walks.pass(&worker, SPACE, 2).await.unwrap().chunk_ids,
        vec![first.base.id.clone()]
    );
    assert_eq!(
        embedded_model(&client, &large).await.as_deref(),
        Some("unembeddable:input_too_large")
    );
    let counts = DocNodeRepository::new(client.clone())
        .count_embedding_progress(SPACE)
        .await
        .unwrap();
    assert_eq!((counts.pending, counts.unembeddable), (0, 1));
}

/// R-O02: when every input of a repeatedly failing page fails on its own
/// too (a provider outage looks like this), nothing is marked; the walk
/// moves on and the nodes stay pending for the next lap.
#[tokio::test]
async fn an_outage_marks_nothing_and_the_walk_moves_on() {
    let (client, _, first) = fixture().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.refuse.lock().unwrap() = Some("hello".into());
    let mut walks = BackgroundEmbedWalks::default();
    for _ in 0..3 {
        assert!(walks.pass(&worker, SPACE, 2).await.is_err());
    }
    assert_eq!(embedded_model(&client, &first).await, None);
    *worker.provider.refuse.lock().unwrap() = None;
    let mut embedded = Vec::new();
    for _ in 0..3 {
        embedded.extend(walks.pass(&worker, SPACE, 2).await.unwrap().chunk_ids);
    }
    assert_eq!(embedded, vec![first.base.id.clone()]);
}

/// R-O02 mixed page: one input always too large, one failing once (a rate
/// limit) while the page is isolated, one good. Isolation embeds the good
/// one, marks only the too-large one, leaves the rate-limited one pending,
/// and it embeds on the next lap.
#[tokio::test]
async fn isolation_marks_only_deterministic_failures_in_a_mixed_page() {
    let (client, _, good) = fixture().await;
    let at = |seconds| good.base.created_at + chrono::Duration::seconds(seconds);
    let large = standalone_with(&client, &good, at(1), "large text").await;
    let flaky = standalone_with(&client, &good, at(2), "flaky text").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.too_large.lock().unwrap() = Some("large text".into());
    *worker.provider.refuse_once.lock().unwrap() = Some("flaky text".into());
    let mut walks = BackgroundEmbedWalks::default();
    for _ in 0..2 {
        assert!(walks.pass(&worker, SPACE, 3).await.is_err());
    }
    assert_eq!(
        walks.pass(&worker, SPACE, 3).await.unwrap().chunk_ids,
        vec![good.base.id.clone()]
    );
    assert_eq!(
        embedded_model(&client, &large).await.as_deref(),
        Some("unembeddable:input_too_large")
    );
    assert_eq!(
        embedded_model(&client, &flaky).await,
        None,
        "a transient failure stays pending"
    );
    assert_eq!(
        walks
            .refused_pending(&DocNodeRepository::new(client.clone()), SPACE)
            .await
            .unwrap(),
        1,
        "only the transient one is counted"
    );
    let mut embedded = Vec::new();
    for _ in 0..4 {
        embedded.extend(walks.pass(&worker, SPACE, 3).await.unwrap().chunk_ids);
    }
    assert_eq!(embedded, vec![flaky.base.id.clone()]);
}

/// R-O02 gauge: a refused node that embeds by another path (a repair, its
/// own job) drops out of refused_pending at the next progress report.
#[tokio::test]
async fn a_refused_node_embedded_elsewhere_leaves_the_count() {
    let (client, _, first) = fixture().await;
    let refused = standalone_with(
        &client,
        &first,
        first.base.created_at + chrono::Duration::seconds(1),
        "refused text",
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = worker(&client, &calls, None);
    *worker.provider.refuse.lock().unwrap() = Some("refused text".into());
    let mut walks = BackgroundEmbedWalks::default();
    for _ in 0..2 {
        assert!(walks.pass(&worker, SPACE, 2).await.is_err());
    }
    assert!(walks.pass(&worker, SPACE, 2).await.is_ok());
    let nodes = DocNodeRepository::new(client.clone());
    assert_eq!(walks.refused_pending(&nodes, SPACE).await.unwrap(), 1);
    let vector = NodeEmbedding {
        base: refused.base.clone(),
        node: Link::new(refused.base.id.clone()),
        model: MODEL.into(),
        dims: 3,
        vector: vec![1.0, 0.0, 0.0],
    };
    NodeEmbeddingRepository::new(client.clone(), PartitionManager::new())
        .store_embeddings_and_mark_nodes(
            SPACE,
            std::slice::from_ref(&refused.base.id),
            MODEL,
            Utc::now(),
            vec![vector],
        )
        .await
        .unwrap();
    assert_eq!(
        embedded_model(&client, &refused).await.as_deref(),
        Some(MODEL)
    );
    assert_eq!(walks.refused_pending(&nodes, SPACE).await.unwrap(), 0);
}
