//! Production-scale probe of semantic `search_docs`, run by hand only:
//!
//! ```text
//! SEMANTIC_PROBE_STORE=/abs/dir cargo test -p elephant-mcp --features elephant-storage/rocksdb \
//!     --lib -- --ignored --nocapture semantic_scale_build
//! SEMANTIC_PROBE_STORE=/abs/dir cargo test -p elephant-mcp --features elephant-storage/rocksdb \
//!     --lib -- --ignored --nocapture semantic_scale_probe
//! ```
//!
//! The store has the shape of the production vector data with synthetic
//! content: about 9,000 documents and 198,000 chunk vectors of 384
//! dimensions in four partitions of about 94k, 7k, 74k and 23k vectors. One
//! collection is small (300 documents), one large (3,000). A "low" caller
//! sees one document in twenty. The probe times the previous loop (the
//! collection inside the nearest-neighbour walk, no cap) against
//! [`collect_semantic_candidates`].
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_precision_loss,
    clippy::significant_drop_tightening
)]

use super::*;
use crate::handlers::AuthzService;
use elephant_embeddings::{level_bucket, PartitionKey};
use elephant_policy::Principal;
use elephant_storage::{DocNodeRepository, DocRevisionRepository};
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{DocNode, DocRevision, NodeEmbedding};
use sha2::{Digest, Sha256};

const SPACE: &str = "probe_space";
const MODEL: &str = "probe-minilm";
const DIMS: usize = 384;
const DOCS: u64 = 9_000;
const NODES_PER_DOC: u64 = 22;
/// Document ranges per partition, in document order, sized like production.
const PARTITIONS: [(u64, &str, i32); 4] = [
    (4_270, "default", 0),
    (4_590, "default", 3),
    (7_940, "household-v1", 0),
    (9_000, "household-v1", 3),
];

fn store_dir() -> String {
    std::env::var("SEMANTIC_PROBE_STORE").expect("SEMANTIC_PROBE_STORE=<absolute dir>")
}

async fn open_store() -> StorageClient {
    let config = elephant_storage::StorageConfig {
        url: format!("rocksdb://{}", store_dir()),
        database: "probe".into(),
        ..elephant_storage::StorageConfig::default()
    };
    StorageClient::new(config).await.expect("rocksdb store")
}

/// Deterministic xorshift, so every build has the same vectors.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit_vector(&mut self) -> Vec<f32> {
        let raw: Vec<f32> = (0..DIMS)
            .map(|_| (self.next() % 20_001) as f32 / 10_000.0 - 1.0)
            .collect();
        let norm = raw.iter().map(|value| value * value).sum::<f32>().sqrt();
        raw.into_iter().map(|value| value / norm).collect()
    }
}

/// Parallel builders collide on shared optimistic transactions; retry those.
async fn retried<T, F, Fut>(what: &str, attempt: F) -> T
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = elephant_storage::StorageResult<T>>,
{
    for tries in 0.. {
        match attempt().await {
            Ok(value) => return value,
            Err(error) if tries < 100_000 && error.to_string().contains("can be retried") => {
                tokio::time::sleep(std::time::Duration::from_millis(5 + (tries % 20) * 3)).await;
            }
            Err(error) => panic!("{what}: {error}"),
        }
    }
    unreachable!()
}

fn partition_of(doc: u64) -> (&'static str, i32) {
    let (_, policy, level) = PARTITIONS
        .iter()
        .find(|(end, _, _)| doc < *end)
        .expect("document in a partition");
    (policy, *level)
}

fn collection_of(doc: u64) -> &'static str {
    if doc.is_multiple_of(30) {
        "small"
    } else if doc % 3 == 1 {
        "large"
    } else {
        "other"
    }
}

fn base(table: TableName, doc: u64) -> BaseFields {
    let (policy, level) = partition_of(doc);
    let mut base = BaseFieldsBuilder::new(SPACE)
        .for_table(table)
        .created_by("probe")
        .build();
    base.security.policy_id = policy.into();
    base.security.level = level;
    // The "low" caller holds no label and sees one document in twenty.
    if !doc.is_multiple_of(20) {
        base.security.labels = vec!["adult".into()];
    }
    base
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "builds a production-scale store at SEMANTIC_PROBE_STORE; run by hand"]
async fn semantic_scale_build() {
    let storage = open_store().await;
    Box::pin(elephant_migrations::apply_schema(&storage))
        .await
        .expect("schema");
    assert_eq!(PARTITIONS[PARTITIONS.len() - 1].0, DOCS);
    let started = std::time::Instant::now();
    let mut tasks = Vec::new();
    // One builder per partition: writers of the same HNSW index conflict.
    for (worker, (end, _, _)) in PARTITIONS.iter().enumerate() {
        let first = if worker == 0 {
            0
        } else {
            PARTITIONS[worker - 1].0
        };
        let end = *end;
        let storage = storage.clone();
        tasks.push(tokio::spawn(async move {
            let docs = DocRepository::new(storage.clone());
            let revisions = DocRevisionRepository::new(storage.clone());
            let nodes = DocNodeRepository::new(storage.clone());
            let embeddings = NodeEmbeddingRepository::new(
                storage.clone(),
                elephant_embeddings::PartitionManager::new(),
            );
            let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (worker as u64 + 1));
            for doc_index in first..end {
                let text = format!("probe document {doc_index} ").repeat(40);
                let doc_record = Doc {
                    base: base(TableName::Doc, doc_index),
                    title: format!("probe {doc_index}"),
                    text: text.clone(),
                    sidecar_text: None,
                    source: None,
                    media_attachments: Vec::new(),
                    rendition_key: format!("probe-{doc_index}"),
                    metadata: json!({"collection": collection_of(doc_index)}),
                };
                let doc = retried("doc", || docs.create(doc_record.clone())).await;
                let revision_record = DocRevision {
                    base: base(TableName::DocRevision, doc_index),
                    doc: Link::new(doc.base.id.clone()),
                    text: text.clone(),
                    text_hash: hex::encode(Sha256::digest(text.as_bytes())),
                    renderer: RendererMetadata {
                        name: "probe".into(),
                        version: "1".into(),
                        config_hash: None,
                    },
                    manifest: None,
                    supersedes: None,
                    status: RevisionStatus::Active,
                    rendered_at: chrono::Utc::now(),
                };
                let revision =
                    retried("revision", || revisions.create(revision_record.clone())).await;
                let mut batch = Vec::new();
                for position in 0..NODES_PER_DOC {
                    let node_record = DocNode {
                        base: base(TableName::DocNode, doc_index),
                        revision: Link::new(revision.base.id.clone()),
                        role: NodeRole::Chunk,
                        span: TextSpan { start: 0, end: 10 },
                        node_key: format!("chunk-{position}"),
                        text: None,
                        parent: None,
                        position: i32::try_from(position).expect("position"),
                        depth: 1,
                        embedding_model: Some(MODEL.into()),
                        collection: Some(collection_of(doc_index).into()),
                    };
                    let node = retried("node", || nodes.create(node_record.clone())).await;
                    batch.push(NodeEmbedding {
                        base: base(TableName::ChunkEmbedding, doc_index),
                        node: Link::new(node.base.id),
                        model: MODEL.into(),
                        dims: i32::try_from(DIMS).expect("dims"),
                        vector: rng.unit_vector(),
                    });
                }
                retried("embeddings", || {
                    embeddings.store_embeddings_bulk(batch.clone())
                })
                .await;
                if doc_index % 100 == 0 {
                    eprintln!(
                        "probe build: document {doc_index} at {} s",
                        started.elapsed().as_secs()
                    );
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("build worker");
    }
    eprintln!("probe build complete in {} s", started.elapsed().as_secs());
}

fn principal(low: bool) -> Principal {
    let labels = if low {
        HashSet::new()
    } else {
        HashSet::from(["adult".to_string()])
    };
    Principal {
        space_id: SPACE.into(),
        scopes: HashSet::from(["read:doc:metadata".to_string()]),
        clearances: ["default", "household-v1"]
            .into_iter()
            .map(|policy_id| elephant_policy::Clearance {
                policy_id: policy_id.into(),
                max_level: 5,
                labels: labels.clone(),
                handling_allow: HashSet::new(),
            })
            .collect(),
        subject_allowlist: None,
        purpose: HashSet::new(),
    }
}

fn keys() -> Vec<PartitionKey> {
    PARTITIONS
        .iter()
        .map(|(_, policy, level)| {
            PartitionKey::new((*policy).into(), level_bucket(*level), MODEL.into(), DIMS)
                .expect("partition key")
        })
        .collect()
}

/// The loop before this change: the collection inside the nearest-neighbour
/// condition and no cap. Stops after 12 passes or 120 s so a probe ends.
async fn previous_loop(
    doc_repo: &DocRepository,
    embeddings: &NodeEmbeddingRepository,
    ctx: &ToolContext,
    vector: &[f32],
    k: usize,
    collection: Option<&str>,
) -> (usize, usize, bool, Vec<RecordId>) {
    let keys = keys();
    let started = std::time::Instant::now();
    let mut limit = semantic_candidate_limit(k);
    let mut passes = 0;
    loop {
        passes += 1;
        let mut best: HashMap<RecordId, f64> = HashMap::new();
        let mut more = false;
        let mut floor = None;
        for key in &keys {
            let window = embeddings
                .search_partition_window(key, SPACE, vector, limit, collection, false)
                .await
                .expect("window");
            if window.full {
                more = true;
                floor = window.raise_floor(floor);
            }
            for hit in window.hits {
                let score = best.entry(hit.doc_id).or_insert(hit.score);
                *score = score.max(hit.score);
            }
        }
        let mut ranked: Vec<_> = best.into_iter().collect();
        ranked.sort_by(|left, right| right.1.total_cmp(&left.1));
        let ids: Vec<RecordId> = ranked.iter().map(|(id, _)| id.clone()).collect();
        let scores: HashMap<RecordId, f64> = ranked.into_iter().collect();
        let mut docs = doc_repo.get_by_ids(SPACE, &ids, false).await.expect("docs");
        docs.sort_by(|left, right| scores[&right.base.id].total_cmp(&scores[&left.base.id]));
        let docs = crate::current_read::filter(ctx, docs, "read:doc:metadata")
            .await
            .expect("projection");
        let kth = k
            .checked_sub(1)
            .and_then(|index| docs.get(index))
            .and_then(|doc| scores.get(&doc.base.id).copied());
        let settled = !more || elephant_storage::semantic_window_settled(docs.len(), k, kth, floor);
        if settled || passes >= 12 || started.elapsed().as_secs() > 120 {
            let top = docs.iter().take(k).map(|doc| doc.base.id.clone()).collect();
            return (docs.len(), passes, settled, top);
        }
        limit = limit.saturating_mul(2);
    }
}

#[derive(serde::Deserialize)]
struct ExactRow {
    doc: surrealdb::sql::Thing,
    vector: Vec<f32>,
}

/// The exact answer: every vector of the collection scored by brute force,
/// documents by their best chunk, then the caller's visible top `k`.
async fn exact_top(
    storage: &StorageClient,
    doc_repo: &DocRepository,
    ctx: &ToolContext,
    vector: &[f32],
    k: usize,
    collection: Option<&str>,
) -> Vec<RecordId> {
    let mut best: HashMap<RecordId, f64> = HashMap::new();
    for key in keys() {
        let condition = if collection.is_some() {
            "WHERE node.collection = $collection"
        } else {
            ""
        };
        let mut response = storage
            .query_bind(
                &format!(
                    "SELECT node.revision.doc AS doc, vector FROM {} {condition}",
                    key.table_name()
                ),
                elephant_storage::bindings! {
                    "collection" => collection.map_or(surrealdb::sql::Value::None, |value| surrealdb::sql::Value::from(value.to_string()))
                },
            )
            .await
            .expect("exact scan");
        let rows: Vec<ExactRow> = response.take(0).expect("exact rows");
        for row in rows {
            let doc = elephant_storage::surreal::record_id_from_thing(&row.doc).expect("doc id");
            let score = f64::from(
                row.vector
                    .iter()
                    .zip(vector)
                    .map(|(left, right)| left * right)
                    .sum::<f32>(),
            );
            let entry = best.entry(doc).or_insert(score);
            *entry = entry.max(score);
        }
    }
    let mut ranked: Vec<_> = best.into_iter().collect();
    ranked.sort_by(|left, right| right.1.total_cmp(&left.1));
    let mut top = Vec::new();
    for chunk in ranked.chunks(200) {
        let ids: Vec<RecordId> = chunk.iter().map(|(id, _)| id.clone()).collect();
        let mut docs = doc_repo.get_by_ids(SPACE, &ids, false).await.expect("docs");
        let order: HashMap<RecordId, usize> = ids
            .iter()
            .enumerate()
            .map(|(index, id)| (id.clone(), index))
            .collect();
        docs.sort_by_key(|doc| order[&doc.base.id]);
        for doc in crate::current_read::filter(ctx, docs, "read:doc:metadata")
            .await
            .expect("projection")
        {
            top.push(doc.base.id);
            if top.len() == k {
                return top;
            }
        }
    }
    top
}

fn overlap(left: &[RecordId], right: &[RecordId]) -> usize {
    left.iter().filter(|id| right.contains(id)).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "probes the store at SEMANTIC_PROBE_STORE; run by hand"]
async fn semantic_scale_probe() {
    let storage = open_store().await;
    let doc_repo = DocRepository::new(storage.clone());
    let embeddings = NodeEmbeddingRepository::new(
        storage.clone(),
        elephant_embeddings::PartitionManager::new(),
    );
    let mut rng = Rng(0x00c0_ffee);
    let k = 5;
    eprintln!("probe | caller | collection | loop | ms | visible | passes | settled/capped");
    for round in 0..2 {
        let vector = rng.unit_vector();
        for low in [false, true] {
            let ctx = ToolContext::with_authz(
                storage.clone(),
                Arc::new(AuthzService::new()),
                principal(low),
            );
            for collection in [None, Some("small"), Some("large")] {
                let started = std::time::Instant::now();
                let (visible, passes, settled, previous_top) =
                    previous_loop(&doc_repo, &embeddings, &ctx, &vector, k, collection).await;
                let previous_ms = started.elapsed().as_millis();
                let keys = keys();
                let knn_ms = std::sync::Mutex::new(Vec::new());
                let started = std::time::Instant::now();
                let outcome =
                    collect_semantic_candidates(&doc_repo, &ctx, SPACE, k, false, |limit| {
                        let (keys, embeddings, vector) = (&keys, &embeddings, &vector);
                        let knn_ms = &knn_ms;
                        async move {
                            let knn_started = std::time::Instant::now();
                            let mut windows = Vec::new();
                            for key in keys {
                                windows.push((
                                    key.table_name(),
                                    embeddings
                                        .search_partition_window(
                                            key, SPACE, vector, limit, collection, false,
                                        )
                                        .await,
                                ));
                            }
                            knn_ms
                                .lock()
                                .expect("knn timings")
                                .push(knn_started.elapsed().as_millis());
                            windows
                        }
                    })
                    .await
                    .expect("bounded search");
                let bounded_ms = started.elapsed().as_millis();
                let (bounded_visible, bounded_passes, capped, detail, bounded_top) = match outcome {
                    SemanticCandidates::Ranked {
                        docs,
                        passes,
                        capped,
                    } => (
                        docs.len(),
                        passes.len(),
                        capped,
                        format!("{passes:?}"),
                        docs.iter()
                            .take(k)
                            .map(|doc| doc.base.id.clone())
                            .collect::<Vec<_>>(),
                    ),
                    SemanticCandidates::Empty { .. } => (0, 0, false, String::new(), Vec::new()),
                };
                let exact = exact_top(&storage, &doc_repo, &ctx, &vector, k, collection).await;
                let caller = if low { "low" } else { "full" };
                let collection = collection.unwrap_or("none");
                eprintln!(
                    "round {round} | {caller} | {collection} | previous | {previous_ms} | {visible} | {passes} | settled={settled} | exact_overlap={}/{k}",
                    overlap(&previous_top, &exact)
                );
                eprintln!(
                    "round {round} | {caller} | {collection} | bounded | {bounded_ms} | {bounded_visible} | {bounded_passes} | capped={capped} | exact_overlap={}/{k} | knn_ms={:?} | passes={detail}",
                    overlap(&bounded_top, &exact),
                    knn_ms.lock().expect("knn timings")
                );
            }
        }
    }
}
