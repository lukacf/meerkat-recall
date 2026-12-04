//! Zero-provider adoption of preserved historical chunk vectors.
//!
//! A historical import keeps every original chunk vector unchanged in a legacy
//! partition keyed by the plain provider model name, which governed search
//! never reads. When the space's active document and query profile embeds the
//! exact node text (`text-v1`) with the same provider model and dimensions, a
//! preserved vector whose node input is byte-for-byte what that profile would
//! send is the vector the profile itself produces. Such a vector is copied,
//! bit for bit, into the profile's partition as a separately identified
//! derived serving row (provenance step [`PROVENANCE_STEP`] naming the legacy
//! row); the legacy row stays unchanged. Every other vector stays preserved
//! and counted. No provider is called, and no reindex, activation or coverage
//! certificate is claimed.
//!
//! Adoption is opt-in: it requires a [`RecipeAttestation`] bound to the exact
//! corpus (source, plan and inventory digests) that states how the preserved
//! vectors were produced and matches the selected target recipe. Without one,
//! or with any mismatch, nothing is adopted.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use elephant_embeddings::{discover_accessible_partition_keys, level_bucket, PartitionKey};
use elephant_types::provider_binding::{
    ModelOperation, ResolvedSpaceConfig, SpaceConfigToken, VectorPartition,
};
use elephant_types::records::base::ProvenanceStep;
use elephant_types::records::doc_node::NodeRole;
use elephant_types::records::{DocNode, DocRevision, NodeEmbedding};
use elephant_types::{Link, RecordId};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use surrealdb::sql::{Id, IdRange, Thing, Value};

use crate::{StorageClient, StorageError, StorageResult};

/// Report and ledger format of one adoption.
pub const FORMAT: &str = "recall-historical-vector-adoption-v1";
/// Provenance step naming the legacy row a serving row was copied from.
pub const PROVENANCE_STEP: &str = "historical_vector_adoption";
/// Provenance step binding the input digest and the node's revision.
pub const INPUT_STEP: &str = "historical_vector_adoption_input";
/// Provenance step binding the recipe attestation digest and the adoption.
pub const RECIPE_STEP: &str = "historical_vector_adoption_recipe";
/// Provenance step retaining the corpus the adoption was admitted for: input
/// `sha256:<source>`, output `<plan id> <inventory sha256>`.
///
/// With the attestation digest and the serving model it reproduces the adoption id.
pub const CORPUS_STEP: &str = "historical_vector_adoption_corpus";
/// Attestation format.
pub const ATTESTATION_FORMAT: &str = "recall-vector-adoption-attestation-v1";
/// The only producer input rule adoption understands: the node's `text` when
/// present, otherwise its revision text span.
pub const PRODUCER_INPUT_RULE: &str = "node_text_else_revision_span";
/// The only preprocessing whose input is the exact node text.
pub const EXACT_PREPROCESSING: &str = "text-v1";
/// Largest adopted input.
///
/// Every provider token covers at least one byte, so such an input cannot exceed the
/// 8192-token limit whose rejection made the original producer shorten an input; it was
/// sent whole.
pub const MAX_ADOPTED_INPUT_BYTES: usize = 8192;
/// Characters the original producer kept before sending an input.
pub const ORIGINAL_INPUT_CHAR_CAP: usize = 24_000;
const PAGE_ROWS: usize = 512;
const WRITE_ROWS: usize = 128;
const WRITES_IN_FLIGHT: usize = 8;
const COVERAGE_ROWS: usize = 2048;
const PROBES_PER_PARTITION: usize = 8;

fn integrity(message: impl Into<String>) -> StorageError {
    StorageError::DataIntegrityError(format!("vector adoption: {}", message.into()))
}

/// The active governed partition preserved vectors may be adopted into.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdoptionTarget {
    /// Named space whose configuration was read.
    pub space_id: String,
    /// Space configuration record read from the store.
    pub config_id: String,
    /// Processing configuration generation at resolution.
    pub processing_generation: u64,
    /// Content index generation at resolution.
    pub index_generation: u64,
    /// Active embedding profile.
    pub active_embedding_profile_id: String,
    /// Embedding operations and their bound profiles, as stored.
    pub embedding_bindings: BTreeMap<String, String>,
    /// Whether a reindex is pending or completed in the stored configuration.
    pub pending_reindex: bool,
    /// Whether a completed reindex activation is recorded.
    pub completed_embedding_reindex: bool,
    /// Partition both document and query embedding authorize.
    pub partition: VectorPartition,
    /// Governed partition model, from the shared policy constructor.
    pub model: String,
    /// Deterministic identity of this adoption.
    pub adoption_id: String,
    /// Corpus the adoption is bound to.
    pub corpus: CorpusBinding,
    /// Digest of the recipe attestation that admitted the adoption.
    pub attestation_sha256: String,
    /// Largest adopted input: the attested unshortened bound, at most
    /// [`MAX_ADOPTED_INPUT_BYTES`].
    pub max_input_bytes: usize,
}

/// The exact corpus an attestation speaks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorpusBinding {
    /// Snapshot digest of the source.
    pub source_sha256: String,
    /// Preservation plan identity.
    pub plan_id: String,
    /// Planner inventory digest.
    pub inventory_sha256: String,
}

/// How the preserved vectors were produced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerRecipe {
    /// Producing system.
    pub name: String,
    /// Producing versions covered by this statement.
    pub versions: Vec<String>,
    /// Input rule; must be [`PRODUCER_INPUT_RULE`].
    pub input: String,
    /// Provider the producer called.
    pub provider: String,
    /// Endpoint the producer called.
    pub endpoint: String,
    /// Provider model the producer requested.
    pub model: String,
    /// Dimensions the producer requested.
    pub dimensions: usize,
    /// Inputs up to this many bytes were sent whole (never shortened).
    pub max_unshortened_input_bytes: usize,
}

/// The target recipe the attestation was made for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttestedTarget {
    /// Provider of the target profile.
    pub provider: String,
    /// Endpoint of the target connection.
    pub endpoint: String,
    /// Model of the target profile.
    pub model: String,
    /// Model version pin of the target profile.
    pub model_version: String,
    /// Dimensions of the target profile.
    pub dimensions: usize,
    /// Preprocessing of the target profile; must be [`EXACT_PREPROCESSING`].
    pub preprocessing: String,
}

/// An explicit statement that the preserved vectors of one corpus were produced by a
/// recipe equal to the selected target recipe for the inputs adoption admits.
///
/// Required for any adoption; checked field by field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecipeAttestation {
    /// Must be [`ATTESTATION_FORMAT`].
    pub format: String,
    /// Corpus this statement covers.
    pub corpus: CorpusBinding,
    /// How the preserved vectors were produced.
    pub producer: ProducerRecipe,
    /// Target recipe the statement was made for.
    pub target: AttestedTarget,
    /// The basis of the statement (for example a corpus-scoped inference
    /// from the producer's source history and a sample check).
    pub basis: String,
}

impl RecipeAttestation {
    /// SHA-256 of the attestation's canonical JSON.
    ///
    /// # Errors
    /// Fails when the attestation cannot be serialized.
    pub fn sha256(&self) -> StorageResult<String> {
        Ok(hex_sha256(
            &serde_json::to_vec(self).map_err(|e| integrity(e.to_string()))?,
        ))
    }

    /// Why this attestation does not admit adoption into `partition` for
    /// `corpus`, if it does not.
    #[must_use]
    pub fn refusal(&self, corpus: &CorpusBinding, partition: &VectorPartition) -> Option<String> {
        let target = AttestedTarget {
            provider: partition.provider.clone(),
            endpoint: partition.endpoint.clone(),
            model: partition.model.clone(),
            model_version: partition.model_version.clone(),
            dimensions: partition.dimensions,
            preprocessing: partition.preprocessing.clone(),
        };
        let producer = &self.producer;
        if self.format != ATTESTATION_FORMAT {
            Some("unknown attestation format".into())
        } else if &self.corpus != corpus {
            Some("attestation is bound to another corpus or source plan".into())
        } else if self.target != target {
            Some("attestation was made for another target recipe or model version".into())
        } else if target.preprocessing != EXACT_PREPROCESSING {
            Some("target preprocessing does not embed the exact node text".into())
        } else if producer.input != PRODUCER_INPUT_RULE {
            Some("unknown producer input rule".into())
        } else if producer.provider != target.provider
            || producer.endpoint != target.endpoint
            || producer.model != target.model
            || producer.dimensions != target.dimensions
        {
            Some("producer request differs from the target recipe".into())
        } else if producer.max_unshortened_input_bytes == 0 || producer.versions.is_empty() {
            Some("producer shortening premise or versions missing".into())
        } else {
            None
        }
    }
}

/// Outcome of reading the stored configuration.
#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "One owned decision per adoption; preserve the public ownership shape."
)]
pub enum Resolution {
    /// Preserved vectors can be adopted into this partition.
    Adopt(AdoptionTarget),
    /// The stored configuration rules adoption out; nothing is written.
    NotAdopted(String),
}

/// Read the stored space configuration and decide whether preserved vectors can be
/// adopted.
///
/// `corpus` is the import's actual source binding; adoption requires an `attestation`
/// for exactly that corpus and the selected target recipe. The adoption identity is
/// deterministic in the corpus, the attestation and the target.
///
/// # Errors
/// Fails when the configuration cannot be read.
#[expect(
    clippy::too_many_lines,
    reason = "Keep corpus, attestation and target admission checks together."
)]
pub async fn resolve(
    client: &StorageClient,
    space: &str,
    corpus: &CorpusBinding,
    attestation: Option<&RecipeAttestation>,
) -> StorageResult<Resolution> {
    let Some(attestation) = attestation else {
        return Ok(Resolution::NotAdopted(
            "no producer recipe attestation was supplied; adoption is opt-in".into(),
        ));
    };
    let config = crate::SpaceConfigRepository::new(client.clone())
        .get_by_space_id(space)
        .await?
        .ok_or_else(|| integrity("space configuration missing"))?;
    let Some(processing) = config.processing.clone() else {
        return Ok(Resolution::NotAdopted(
            "space has no processing configuration".into(),
        ));
    };
    if processing.pending_reindex.is_some() {
        return Ok(Resolution::NotAdopted(
            "an embedding reindex is pending".into(),
        ));
    }
    let resolved = ResolvedSpaceConfig {
        token: SpaceConfigToken {
            space_id: space.into(),
            config_id: config.base.id.to_string(),
            generation: processing.generation,
            policy_id: processing.policy_id.clone(),
        },
        processing: processing.clone(),
        purpose: config.purpose.clone(),
        skill: config.skill.clone(),
    };
    let partition = |operation| {
        resolved
            .authorize(space, operation, None)
            .and_then(|binding| binding.vector_partition())
    };
    let (Ok(document), Ok(query)) = (
        partition(ModelOperation::DocumentEmbedding),
        partition(ModelOperation::QueryEmbedding),
    ) else {
        return Ok(Resolution::NotAdopted(
            "document and query embedding are not both authorized".into(),
        ));
    };
    if document != query {
        return Ok(Resolution::NotAdopted(
            "document and query embedding use different partitions".into(),
        ));
    }
    if document.preprocessing != EXACT_PREPROCESSING {
        return Ok(Resolution::NotAdopted(format!(
            "active profile preprocessing {} does not embed the exact node text",
            document.preprocessing
        )));
    }
    if let Some(refusal) = attestation.refusal(corpus, &document) {
        return Ok(Resolution::NotAdopted(refusal));
    }
    let attestation_sha256 = attestation.sha256()?;
    let model = elephant_embeddings::governed::policy_for_partition(&document)
        .map_err(|e| integrity(e.to_string()))?
        .model;
    let embedding_bindings = processing
        .bindings
        .iter()
        .filter(|(operation, _)| operation.is_embedding())
        .map(|(operation, binding)| {
            Ok((
                serde_json::to_value(operation)
                    .map_err(|e| integrity(e.to_string()))?
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                binding.profile_id.clone(),
            ))
        })
        .collect::<StorageResult<_>>()?;
    let adoption_id = adoption_identity(corpus, &attestation_sha256, &model);
    Ok(Resolution::Adopt(AdoptionTarget {
        space_id: space.into(),
        config_id: config.base.id.to_string(),
        processing_generation: processing.generation,
        index_generation: processing.index_generation,
        active_embedding_profile_id: processing
            .active_embedding_profile_id
            .clone()
            .unwrap_or_default(),
        embedding_bindings,
        pending_reindex: processing.pending_reindex.is_some(),
        completed_embedding_reindex: processing.completed_embedding_reindex.is_some(),
        partition: document,
        model,
        adoption_id,
        corpus: corpus.clone(),
        attestation_sha256,
        max_input_bytes: attestation
            .producer
            .max_unshortened_input_bytes
            .min(MAX_ADOPTED_INPUT_BYTES),
    }))
}

/// Read every row of `table` in key order as concurrent UUID key ranges.
async fn scan<R, T>(
    client: &StorageClient,
    table: &str,
    select: &str,
    convert: fn(R) -> StorageResult<T>,
    key: fn(&T) -> uuid::Uuid,
) -> StorageResult<Vec<T>>
where
    R: DeserializeOwned + Send + 'static,
    T: Send + 'static,
{
    let mut bounds: Vec<Option<Id>> = vec![None];
    bounds.extend((1_u8..16).map(|high| {
        let mut bytes = [0_u8; 16];
        bytes[0] = high << 4;
        Some(Id::Uuid(uuid::Uuid::from_bytes(bytes).into()))
    }));
    bounds.push(None);
    let mut reads = tokio::task::JoinSet::new();
    for (position, range) in bounds.windows(2).enumerate() {
        let (client, table, sql) = (
            client.clone(),
            table.to_owned(),
            format!("SELECT {select} FROM $range LIMIT {PAGE_ROWS}"),
        );
        let (lower, upper) = (range[0].clone(), range[1].clone());
        reads.spawn(async move {
            use std::ops::Bound;
            let mut rows = Vec::new();
            let mut beg = lower.map_or(Bound::Unbounded, Bound::Included);
            loop {
                let range = Thing::from((
                    table.clone(),
                    Id::Range(Box::new(IdRange {
                        beg: beg.clone(),
                        end: upper.clone().map_or(Bound::Unbounded, Bound::Excluded),
                    })),
                ));
                let mut response = client
                    .query_bind_checked(
                        &sql,
                        BTreeMap::from([("range".to_owned(), Value::from(range))]),
                    )
                    .await?;
                let page: Vec<R> = response.take(0).map_err(|e| integrity(e.to_string()))?;
                let full = page.len() == PAGE_ROWS;
                let mut last = None;
                for raw in page {
                    let row = convert(raw)?;
                    let next = key(&row);
                    if last.is_some_and(|prior| next <= prior) {
                        return Err(integrity(format!("{table} scan did not advance")));
                    }
                    last = Some(next);
                    rows.push(row);
                }
                match last {
                    Some(last) if full => {
                        beg = Bound::Excluded(Id::Uuid(last.into()));
                    }
                    _ => break,
                }
            }
            Ok::<_, StorageError>((position, rows))
        });
    }
    let mut ranges = BTreeMap::new();
    while let Some(read) = reads.join_next().await {
        match read
            .map_err(|e| integrity(e.to_string()))
            .and_then(|read| read)
        {
            Ok((position, rows)) => {
                ranges.insert(position, rows);
            }
            Err(error) => {
                // Cancel and await the other range reads before failing.
                reads.shutdown().await;
                return Err(error);
            }
        }
    }
    Ok(ranges.into_values().flatten().collect())
}

const EMBEDDING_SELECT: &str = "id,space_id,created_at,updated_at,created_by,deleted_at,security,provenance,subjects,subjects_state,node,model,dims,vector";
/// The same row without its vector; vectors are compared in the store.
const EMBEDDING_FIELDS_SELECT: &str = "id,space_id,created_at,updated_at,created_by,deleted_at,security,provenance,subjects,subjects_state,node,model,dims,[] AS vector";

async fn read_nodes(client: &StorageClient) -> StorageResult<Vec<DocNode>> {
    scan::<crate::doc_node_repository::DocNodeDb, _>(
        client,
        "doc_node",
        crate::doc_node_repository::DOC_NODE_PROJECTION,
        DocNode::try_from,
        |node: &DocNode| node.base.id.id(),
    )
    .await
}

async fn read_revisions(client: &StorageClient) -> StorageResult<Vec<DocRevision>> {
    scan::<crate::doc_revision_repository::DocRevisionDb, _>(
        client,
        "doc_revision",
        crate::doc_revision_repository::DOC_REVISION_PROJECTION,
        DocRevision::try_from,
        |revision: &DocRevision| revision.base.id.id(),
    )
    .await
}

async fn read_vectors(client: &StorageClient, table: &str) -> StorageResult<Vec<NodeEmbedding>> {
    read_embeddings(client, table, EMBEDDING_SELECT).await
}

async fn read_embeddings(
    client: &StorageClient,
    table: &str,
    select: &str,
) -> StorageResult<Vec<NodeEmbedding>> {
    scan::<crate::chunk_embedding_repository::NodeEmbeddingDb, _>(
        client,
        table,
        select,
        NodeEmbedding::try_from,
        |row: &NodeEmbedding| row.node.id().id(),
    )
    .await
}

/// Published revision of every imported document, from the stored manifests.
async fn published_revisions(
    client: &StorageClient,
    space: &str,
) -> StorageResult<BTreeSet<RecordId>> {
    #[derive(Deserialize)]
    struct Wrapper {
        payload: String,
    }
    #[derive(Deserialize)]
    struct Mapping {
        doc_revision_id: RecordId,
    }
    #[derive(Deserialize)]
    struct Manifest {
        space_id: String,
        documents: Vec<Mapping>,
    }
    let mut response = client
        .query_bind_checked(
            &format!(
                "SELECT payload FROM {} WHERE space_id = $space",
                crate::source_publication_manifest::MANIFEST_TABLE
            ),
            crate::bindings! {"space" => space},
        )
        .await?;
    let rows: Vec<Wrapper> = response.take(0).map_err(|e| integrity(e.to_string()))?;
    let mut published = BTreeSet::new();
    for row in rows {
        let manifest: Manifest =
            serde_json::from_str(&row.payload).map_err(|e| integrity(e.to_string()))?;
        if manifest.space_id != space {
            return Err(integrity("manifest space differs"));
        }
        published.extend(manifest.documents.into_iter().map(|m| m.doc_revision_id));
    }
    Ok(published)
}

/// Why a preserved vector was or was not adopted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Copied into the serving partition.
    Adopted,
    /// The vector's node is absent, deleted or in another space.
    NodeAbsent,
    /// The node role is never embedded.
    RoleNotEmbedded,
    /// The node's revision is absent or deleted.
    RevisionAbsent,
    /// The preserved vector row itself is tombstoned; it is never served.
    VectorTombstoned,
    /// The vector's model or dimensions differ from the active profile.
    ModelDiffers,
    /// The vector has a non-finite component or is all zero.
    VectorInvalid,
    /// The span is not an exact UTF-8 range of the revision text.
    SpanNotExact,
    /// The node carries its own text that differs from its span; the producer
    /// embedded that text, the profile would embed the span.
    InputOverrideDiffers,
    /// The input is longer than the attested unshortened bound.
    InputOverBound,
}

/// One cell of the reconciliation cross-tab. Counts only.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct CrossTabKey {
    /// `current` (published revision), `superseded` or `absent`.
    pub revision: &'static str,
    /// `exact`, `out_of_range`, `not_utf8_boundary`, `summary_text` or `unknown`.
    pub span: &'static str,
    /// Input size bucket in bytes.
    pub size: &'static str,
    /// Over the original producer's character cap (its input was truncated).
    pub truncated: bool,
    /// Creation month of the preserved vector.
    pub era: String,
    /// Adoption outcome.
    pub outcome: Outcome,
}

/// One preserved vector's classification at adoption time.
#[derive(Debug, Clone)]
pub struct Classified {
    /// Node the vector belongs to.
    pub node: RecordId,
    /// The node's revision, when node and revision are live.
    pub revision: Option<RecordId>,
    /// Span class of the node input.
    pub span: &'static str,
    /// Input size bucket.
    pub size: &'static str,
    /// Over the original producer's character cap.
    pub truncated: bool,
    /// Creation month of the preserved vector.
    pub era: String,
    /// Adoption outcome.
    pub outcome: Outcome,
}

/// One adopted vector. Identities and digests only.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct LedgerEntry {
    /// Node the vector belongs to.
    pub node: String,
    /// Preserved legacy row.
    pub legacy: String,
    /// Derived serving row.
    pub serving: String,
    /// SHA-256 of the vector's little-endian f32 bytes (equal in both rows).
    pub vector_sha256: String,
    /// SHA-256 of the exact input text.
    pub input_sha256: String,
    /// Input length in bytes.
    pub input_bytes: usize,
}

/// Nodes the active profile embeds that have no adopted vector, and entities.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Remainder {
    /// Live embeddable nodes whose exact input the profile can embed.
    pub embeddable_nodes: u64,
    /// Of those, nodes on a published revision.
    pub embeddable_current_nodes: u64,
    /// Embeddable nodes without an adopted vector, by reason.
    pub nodes_to_embed: BTreeMap<String, u64>,
    /// Of those, nodes on a published revision.
    pub current_nodes_to_embed: u64,
    /// Live embeddable-role nodes whose span is not exact text (never embedded
    /// by the profile; a reindex refuses them).
    pub inexact_nodes: u64,
    /// Entities the profile's entity embedding covers (not adopted).
    pub entities_to_embed: u64,
}

/// Written serving rows and the complete accounting.
#[derive(Debug, Clone, Serialize)]
pub struct AdoptionWrite {
    /// Configuration and partition the rows were adopted into.
    pub target: AdoptionTarget,
    /// Time recorded as the serving rows' `updated_at`.
    pub adopted_at: DateTime<Utc>,
    /// Preserved vectors read per legacy partition.
    pub legacy_partitions: BTreeMap<String, u64>,
    /// Serving rows written per governed partition.
    pub serving_partitions: BTreeMap<String, u64>,
    /// Every preserved vector's classification, in read order.
    #[serde(skip)]
    pub classified: Vec<Classified>,
    /// Adopted vectors in node order.
    #[serde(skip)]
    pub ledger: Vec<LedgerEntry>,
    /// Seconds spent reading, classifying and writing.
    pub seconds: f64,
}

const fn size_bucket(bytes: usize) -> &'static str {
    match bytes {
        0..=512 => "<=512",
        513..=1024 => "513-1024",
        1025..=2048 => "1025-2048",
        2049..=8192 => "2049-8192",
        _ => ">8192",
    }
}

fn corpus_step(corpus: &CorpusBinding) -> ProvenanceStep {
    ProvenanceStep {
        step: CORPUS_STEP.into(),
        input: format!("sha256:{}", corpus.source_sha256),
        output: format!("{} {}", corpus.plan_id, corpus.inventory_sha256),
    }
}

/// The deterministic adoption id of a corpus, attestation digest and serving
/// model.
#[must_use]
pub fn adoption_identity(corpus: &CorpusBinding, attestation_sha256: &str, model: &str) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        format!(
            "{FORMAT}\n{}\n{}\n{}\n{attestation_sha256}\n{model}",
            corpus.source_sha256, corpus.plan_id, corpus.inventory_sha256
        )
        .as_bytes(),
    )
    .to_string()
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The adoption a serving row's provenance binds, when its retained corpus,
/// exact attestation digest and `model` reproduce that adoption id and the
/// recipe step names the same id; `None` for a missing, duplicated,
/// malformed or mismatched binding.
fn bound_adoption(chain: &[ProvenanceStep], run_id: Option<&str>, model: &str) -> Option<String> {
    let adoption = run_id?.strip_prefix(&format!("{PROVENANCE_STEP}:"))?;
    let single = |name: &str| {
        let mut steps = chain.iter().filter(|step| step.step == name);
        let step = steps.next()?;
        steps.next().is_none().then_some(step)
    };
    let (recipe, corpus) = (single(RECIPE_STEP)?, single(CORPUS_STEP)?);
    let digest = recipe
        .input
        .strip_prefix("sha256:")
        .filter(|d| is_sha256_hex(d))?;
    let source = corpus
        .input
        .strip_prefix("sha256:")
        .filter(|d| is_sha256_hex(d))?;
    let (plan, inventory) = corpus.output.rsplit_once(' ')?;
    if plan.is_empty() || !is_sha256_hex(inventory) || recipe.output != adoption {
        return None;
    }
    let corpus = CorpusBinding {
        source_sha256: source.to_owned(),
        plan_id: plan.to_owned(),
        inventory_sha256: inventory.to_owned(),
    };
    (adoption_identity(&corpus, digest, model) == adoption).then(|| adoption.to_owned())
}

fn hex_sha256(bytes: &[u8]) -> String {
    crate::digest::sha256_hex(bytes)
}

fn vector_sha256(vector: &[f32]) -> String {
    let mut stream = crate::digest::Sha256Stream::default();
    for value in vector {
        stream.update(value.to_le_bytes());
    }
    stream.hex()
}

/// The exact input the profile embeds for a node, as `(span class, input)`.
fn exact_input<'a>(
    node: &'a DocNode,
    revision: &'a DocRevision,
) -> (&'static str, Option<&'a str>) {
    if node.role == NodeRole::Summary {
        let text = node.text.as_deref().filter(|text| !text.trim().is_empty());
        return ("summary_text", text);
    }
    let (Ok(start), Ok(end)) = (
        usize::try_from(node.span.start),
        usize::try_from(node.span.end),
    ) else {
        return ("out_of_range", None);
    };
    if start >= end || end > revision.text.len() {
        return ("out_of_range", None);
    }
    revision
        .text
        .get(start..end)
        .map_or(("not_utf8_boundary", None), |text| ("exact", Some(text)))
}

const fn embeddable(role: NodeRole) -> bool {
    matches!(
        role,
        NodeRole::Chunk | NodeRole::Paragraph | NodeRole::Summary
    )
}

/// Classify every preserved vector of `legacy_tables` and write the adopted serving rows
/// into partitions without an HNSW index (see [`build_partition_index`]).
///
/// Requires the transfer custody of `source_sha256`.
///
/// # Errors
/// Fails on any read, classification or create-only write error.
#[expect(
    clippy::too_many_lines,
    reason = "Keep complete vector classification, custody checks and ordered writes together."
)]
pub async fn adopt(
    client: &StorageClient,
    source_sha256: &str,
    target: &AdoptionTarget,
    legacy_tables: &[String],
) -> StorageResult<AdoptionWrite> {
    let started = std::time::Instant::now();
    client.require_transfer_custody()?;
    let space = target.space_id.as_str();
    let (nodes, revisions) = tokio::try_join!(read_nodes(client), read_revisions(client))?;
    let revisions: BTreeMap<RecordId, DocRevision> = revisions
        .into_iter()
        .filter(|r| r.base.space_id == space && r.base.deleted_at.is_none())
        .map(|r| (r.base.id.clone(), r))
        .collect();
    let nodes: BTreeMap<RecordId, DocNode> = nodes
        .into_iter()
        .filter(|n| n.base.space_id == space && n.base.deleted_at.is_none())
        .map(|n| (n.base.id.clone(), n))
        .collect();
    let adopted_at = Utc::now();
    let manager = elephant_embeddings::PartitionManager::new();
    let mut legacy_partitions = BTreeMap::new();
    let mut serving_partitions = BTreeMap::<String, u64>::new();
    let mut classified = Vec::new();
    let mut ledger = Vec::new();
    let mut vectored = BTreeSet::<RecordId>::new();
    let mut writes = tokio::task::JoinSet::new();
    let write = |writes: &mut tokio::task::JoinSet<StorageResult<Vec<String>>>,
                 rows: Vec<NodeEmbedding>| {
        let (client, source, manager) = (client.clone(), source_sha256.to_owned(), manager.clone());
        writes.spawn(async move {
            crate::transfer_batch::import_derived_embedding_batch(&client, &source, &manager, &rows)
                .await
        });
    };
    let written = async {
        for table in legacy_tables {
            let legacy_key =
                PartitionKey::from_table_name(table).map_err(|e| integrity(e.to_string()))?;
            if legacy_key.model.starts_with("recall:") {
                return Err(integrity("legacy partition is already governed"));
            }
            let rows = read_vectors(client, table).await?;
            legacy_partitions.insert(table.clone(), rows.len() as u64);
            let mut batch = Vec::new();
            for row in rows {
                let node = nodes.get(row.node.id());
                let revision = node.and_then(|node| revisions.get(node.revision.id()));
                let (span, input) = match (node, revision) {
                    (Some(node), Some(revision)) => exact_input(node, revision),
                    _ => ("unknown", None),
                };
                let size = input.map_or(0, str::len);
                let outcome = match (node, revision, input) {
                    (None, _, _) => Outcome::NodeAbsent,
                    (Some(node), _, _) if !embeddable(node.role) => Outcome::RoleNotEmbedded,
                    (_, None, _) => Outcome::RevisionAbsent,
                    _ if row.base.deleted_at.is_some() => Outcome::VectorTombstoned,
                    _ if row.model != target.partition.model
                        || usize::try_from(row.dims).ok() != Some(target.partition.dimensions)
                        || row.vector.len() != target.partition.dimensions =>
                    {
                        Outcome::ModelDiffers
                    }
                    _ if !row.vector.iter().all(|v| v.is_finite())
                        || row.vector.iter().all(|v| *v == 0.0) =>
                    {
                        Outcome::VectorInvalid
                    }
                    (_, _, None) => Outcome::SpanNotExact,
                    (Some(node), _, Some(input))
                        if node.role != NodeRole::Summary
                            && node.text.as_deref().is_some_and(|text| text != input) =>
                    {
                        Outcome::InputOverrideDiffers
                    }
                    _ if size > target.max_input_bytes => Outcome::InputOverBound,
                    _ => Outcome::Adopted,
                };
                classified.push(Classified {
                    node: row.node.id().clone(),
                    revision: revision.map(|r| r.base.id.clone()),
                    span,
                    size: if input.is_some() {
                        size_bucket(size)
                    } else {
                        "unknown"
                    },
                    truncated: input
                        .is_some_and(|text| text.chars().count() > ORIGINAL_INPUT_CHAR_CAP),
                    era: row.base.created_at.format("%Y-%m").to_string(),
                    outcome,
                });
                if !vectored.insert(row.node.id().clone()) {
                    return Err(integrity("node has two preserved vectors"));
                }
                let (Some(node), Some(input), Outcome::Adopted) = (node, input, outcome) else {
                    continue;
                };
                let mut base = node.base.clone();
                base.updated_at = adopted_at;
                base.provenance.config_id = Some(target.config_id.clone());
                base.provenance.run_id = Some(format!("{PROVENANCE_STEP}:{}", target.adoption_id));
                let serving_key = PartitionKey::new(
                    base.security.policy_id.clone(),
                    level_bucket(base.security.level),
                    target.model.clone(),
                    target.partition.dimensions,
                )
                .map_err(|e| integrity(e.to_string()))?;
                let serving = crate::chunk_embedding_repository::native_embedding_id(
                    serving_key.table_name(),
                    &node.base.id,
                )
                .to_string();
                let legacy = crate::chunk_embedding_repository::native_embedding_id(
                    table.clone(),
                    &node.base.id,
                )
                .to_string();
                base.provenance.chain.push(ProvenanceStep {
                    step: PROVENANCE_STEP.into(),
                    input: legacy.clone(),
                    output: serving.clone(),
                });
                base.provenance.chain.push(ProvenanceStep {
                    step: INPUT_STEP.into(),
                    input: format!("sha256:{}", hex_sha256(input.as_bytes())),
                    output: node.revision.id().to_string(),
                });
                base.provenance.chain.push(ProvenanceStep {
                    step: RECIPE_STEP.into(),
                    input: format!("sha256:{}", target.attestation_sha256),
                    output: target.adoption_id.clone(),
                });
                base.provenance.chain.push(corpus_step(&target.corpus));
                ledger.push(LedgerEntry {
                    node: node.base.id.to_string(),
                    legacy,
                    serving,
                    vector_sha256: vector_sha256(&row.vector),
                    input_sha256: hex_sha256(input.as_bytes()),
                    input_bytes: input.len(),
                });
                let written = serving_partitions
                    .entry(serving_key.table_name())
                    .or_default();
                if *written == 0 {
                    // Create each partition once, before concurrent batches use it.
                    manager
                        .ensure_partition(&serving_key, |_| {
                            let client = client.clone();
                            let ddl =
                                elephant_embeddings::PartitionManager::create_partition_table_ddl(
                                    &serving_key,
                                );
                            async move {
                                client
                                    .query_checked(&ddl)
                                    .await
                                    .map(|_| ())
                                    .map_err(|e| e.to_string())
                            }
                        })
                        .await
                        .map_err(|e| integrity(e.to_string()))?;
                }
                *written += 1;
                batch.push(NodeEmbedding {
                    base,
                    node: Link::new(node.base.id.clone()),
                    model: target.model.clone(),
                    dims: row.dims,
                    vector: row.vector,
                });
                if batch.len() == WRITE_ROWS {
                    while writes.len() >= WRITES_IN_FLIGHT {
                        if let Some(done) = writes.join_next().await {
                            done.map_err(|e| integrity(e.to_string()))??;
                        }
                    }
                    write(&mut writes, std::mem::take(&mut batch));
                }
            }
            if !batch.is_empty() {
                write(&mut writes, batch);
            }
        }
        while let Some(done) = writes.join_next().await {
            done.map_err(|e| integrity(e.to_string()))??;
        }
        Ok::<(), StorageError>(())
    }
    .await;
    if written.is_err() {
        // Cancel and await every write batch still in flight before failing.
        writes.shutdown().await;
    }
    written?;
    ledger.sort();
    Ok(AdoptionWrite {
        target: target.clone(),
        adopted_at,
        legacy_partitions,
        serving_partitions,
        classified,
        ledger,
        seconds: started.elapsed().as_secs_f64(),
    })
}

/// Entities the profile's entity embedding covers: live, not merged and not a
/// source inventory entity, as the reindex selects them.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
async fn embeddable_entities(client: &StorageClient, space: &str) -> StorageResult<u64> {
    let repository = crate::EntityRepository::new(client.clone());
    let mut cursor = None;
    let mut count = 0_u64;
    loop {
        let page = crate::Repository::list(&repository, space, 256, cursor.as_ref()).await?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = Some(last.base.id.clone());
        count += page
            .iter()
            .filter(|entity| {
                entity.status != elephant_types::records::entity::EntityStatus::Merged
                    && !crate::entity_repository::is_source_inventory_entity(entity)
            })
            .count() as u64;
    }
    Ok(count)
}

/// The stored definition of a partition's `<table>_hnsw` index, if any.
///
/// # Errors
/// Fails when the table information cannot be read.
pub async fn partition_index_definition(
    client: &StorageClient,
    table: &str,
) -> StorageResult<Option<String>> {
    PartitionKey::from_table_name(table).map_err(|e| integrity(e.to_string()))?;
    let mut response = client
        .query_checked(&format!("INFO FOR TABLE {table}"))
        .await?;
    let info: crate::canonical_extension::NativeQueryValue =
        response.take(0).map_err(|e| integrity(e.to_string()))?;
    let Value::Object(info) = info.into_inner() else {
        return Err(integrity("table info is not an object"));
    };
    let Some(Value::Object(indexes)) = info.get("indexes") else {
        return Err(integrity("table info has no indexes"));
    };
    match indexes.get(&format!("{table}_hnsw")) {
        None => Ok(None),
        Some(Value::Strand(definition)) => Ok(Some(definition.0.clone())),
        Some(_) => Err(integrity("index definition is not a string")),
    }
}

/// The complete live partition index definition for `key`.
///
/// Includes the field, HNSW dimension, F32, COSINE and every effective parameter,
/// rendered by this SurrealDB build from the same statement on a scratch
/// in-memory datastore (no Recall store, journal or custody is opened).
///
/// # Errors
/// Fails when the scratch datastore cannot be created or read.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
pub async fn expected_partition_index_definition(key: &PartitionKey) -> StorageResult<String> {
    use surrealdb::dbs::Session;
    use surrealdb::kvs::Datastore;
    let scratch = Datastore::new("memory")
        .await
        .map_err(|e| integrity(e.to_string()))?;
    let session = Session::owner().with_ns("recall").with_db("partition");
    let table = key.table_name();
    let sql = format!(
        "{} INFO FOR TABLE {table};",
        elephant_embeddings::PartitionManager::create_partition_ddl(key)
    );
    let mut responses = scratch
        .execute(&sql, &session, None)
        .await
        .map_err(|e| integrity(e.to_string()))?;
    let info = responses
        .pop()
        .ok_or_else(|| integrity("scratch partition info missing"))?
        .result
        .map_err(|e| integrity(e.to_string()))?;
    for response in responses {
        response.result.map_err(|e| integrity(e.to_string()))?;
    }
    let Value::Object(info) = info else {
        return Err(integrity("scratch table info is not an object"));
    };
    match info.get("indexes") {
        Some(Value::Object(indexes)) => match indexes.get(&format!("{table}_hnsw")) {
            Some(Value::Strand(definition)) => Ok(definition.0.clone()),
            _ => Err(integrity("scratch partition index missing")),
        },
        _ => Err(integrity("scratch table info has no indexes")),
    }
}

/// Build `key`'s HNSW index from the stored vectors unless it exists.
///
/// An existing definition must equal the expected complete definition; a different one
/// is refused and left in place. Returns whether the index was already present, the
/// stored definition and the seconds taken.
///
/// # Errors
/// Fails on a mismatching existing or built definition, or a failed build.
pub async fn ensure_partition_index(
    client: &StorageClient,
    key: &PartitionKey,
) -> StorageResult<(bool, String, f64)> {
    let started = std::time::Instant::now();
    let table = key.table_name();
    let expected = expected_partition_index_definition(key).await?;
    let present = match partition_index_definition(client, &table).await? {
        Some(existing) if existing == expected => true,
        Some(_) => {
            return Err(integrity(format!(
                "{table} has a different HNSW index definition; it is left unchanged"
            )))
        }
        None => {
            client
                .query_checked(
                    &elephant_embeddings::PartitionManager::create_partition_index_ddl(key),
                )
                .await?;
            false
        }
    };
    let stored = partition_index_definition(client, &table)
        .await?
        .ok_or_else(|| integrity(format!("{table} HNSW index missing after build")))?;
    if stored != expected {
        return Err(integrity(format!(
            "{table} HNSW index definition differs after build"
        )));
    }
    Ok((present, stored, started.elapsed().as_secs_f64()))
}

/// Build one serving partition's HNSW index from its stored vectors; returns
/// the seconds the definition took.
///
/// # Errors
/// Fails when the table is not a governed partition or the build fails.
pub async fn build_partition_index(client: &StorageClient, table: &str) -> StorageResult<f64> {
    let key = PartitionKey::from_table_name(table).map_err(|e| integrity(e.to_string()))?;
    if !key.model.starts_with("recall:") {
        return Err(integrity("index build target is not a governed partition"));
    }
    let (present, _, seconds) = ensure_partition_index(client, &key).await?;
    if present {
        return Err(integrity(format!(
            "{table} serving index existed before its build"
        )));
    }
    Ok(seconds)
}

/// Independent checks of the actual stored serving rows.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Verification {
    /// Stored configuration re-read after the indexes were built.
    pub target: AdoptionTarget,
    /// Serving rows counted per partition.
    pub rows: BTreeMap<String, u64>,
    /// Rows whose node, model, security and subjects match the live node.
    pub fields_verified: u64,
    /// Rows whose vector equals the legacy row and whose HNSW element holds it.
    pub index_verified: u64,
    /// Partitions governed search discovers for the query profile.
    pub discovered_partitions: Vec<String>,
    /// Governed search probes run (adopted vectors that occur once).
    pub probes: u64,
    /// Rank of the adopted node in its own probe's hits (0 = first).
    pub probe_ranks: [u64; 5],
    /// Lowest self-similarity score among the probes.
    pub probe_min_score: f64,
    /// Counts per reconciliation cell, with revision currency after import.
    #[serde(skip)]
    pub cross_tab: Vec<(CrossTabKey, u64)>,
    /// Remaining provider work for complete coverage, after import.
    pub remainder: Remainder,
}

/// Verify the stored serving rows: count, fields against the live node,
/// vector bytes against the legacy row, physical HNSW membership, governed
/// partition discovery and governed search probes.
///
/// # Errors
/// Fails on any difference.
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete adopted-vector verification and governed probes together."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
pub async fn verify(
    client: &StorageClient,
    write: &AdoptionWrite,
    attestation: &RecipeAttestation,
) -> StorageResult<Verification> {
    let target = &write.target;
    let space = target.space_id.as_str();
    let Resolution::Adopt(current) =
        resolve(client, space, &target.corpus, Some(attestation)).await?
    else {
        return Err(integrity("adoption configuration or attestation changed"));
    };
    if current.partition != target.partition
        || current.model != target.model
        || current.config_id != target.config_id
        || current.active_embedding_profile_id != target.active_embedding_profile_id
        || current.adoption_id != target.adoption_id
        || current.attestation_sha256 != target.attestation_sha256
    {
        return Err(integrity("adoption configuration or attestation changed"));
    }
    let (nodes, revisions, published) = tokio::try_join!(
        read_nodes(client),
        read_revisions(client),
        published_revisions(client, space)
    )?;
    let revisions: BTreeMap<RecordId, DocRevision> = revisions
        .into_iter()
        .filter(|r| r.base.space_id == space && r.base.deleted_at.is_none())
        .map(|r| (r.base.id.clone(), r))
        .collect();
    let (cross_tab, remainder) = account(client, write, &nodes, &revisions, &published).await?;
    let nodes: BTreeMap<String, DocNode> = nodes
        .into_iter()
        .map(|node| (node.base.id.to_string(), node))
        .collect();
    let by_serving: BTreeMap<&str, &LedgerEntry> = write
        .ledger
        .iter()
        .map(|e| (e.serving.as_str(), e))
        .collect();
    let mut rows = BTreeMap::new();
    let mut fields_verified = 0_u64;
    for (table, expected) in &write.serving_partitions {
        let stored = read_embeddings(client, table, EMBEDDING_FIELDS_SELECT).await?;
        if stored.len() as u64 != *expected {
            return Err(integrity("serving row count differs"));
        }
        rows.insert(table.clone(), stored.len() as u64);
        for row in &stored {
            let id = crate::chunk_embedding_repository::native_embedding_id(
                table.clone(),
                row.node.id(),
            )
            .to_string();
            let entry = by_serving
                .get(id.as_str())
                .ok_or_else(|| integrity("unexpected serving row"))?;
            let node = nodes
                .get(&entry.node)
                .ok_or_else(|| integrity("serving node absent"))?;
            if row.model != target.model
                || row.node.id() != &node.base.id
                || row.base.space_id != node.base.space_id
                || row.base.security != node.base.security
                || row.base.subjects != node.base.subjects
                || row.base.subjects_state != node.base.subjects_state
                || row.base.deleted_at.is_some()
                || !row.base.provenance.chain.iter().any(|step| {
                    step.step == PROVENANCE_STEP && step.input == entry.legacy && step.output == id
                })
                || !row.base.provenance.chain.iter().any(|step| {
                    step.step == INPUT_STEP
                        && step.input == format!("sha256:{}", entry.input_sha256)
                        && step.output == node.revision.id().to_string()
                })
                || !row.base.provenance.chain.iter().any(|step| {
                    step.step == RECIPE_STEP
                        && step.input == format!("sha256:{}", target.attestation_sha256)
                        && step.output == target.adoption_id
                })
                || !row
                    .base
                    .provenance
                    .chain
                    .contains(&corpus_step(&target.corpus))
                || bound_adoption(
                    &row.base.provenance.chain,
                    row.base.provenance.run_id.as_deref(),
                    &target.model,
                )
                .as_deref()
                    != Some(target.adoption_id.as_str())
            {
                return Err(integrity(
                    "serving row differs from its node or legacy vector",
                ));
            }
            fields_verified += 1;
        }
    }
    let mut index_verified = 0_u64;
    for table in write.serving_partitions.keys() {
        let entries: Vec<&LedgerEntry> = write
            .ledger
            .iter()
            .filter(|e| e.serving.starts_with(&format!("{table}:")))
            .collect();
        for chunk in entries.chunks(COVERAGE_ROWS) {
            let thing = |text: &str| {
                crate::canonical_extension::parse_record_identity(text)
                    .map(Value::from)
                    .ok_or_else(|| integrity("ledger identity"))
            };
            let legacy = chunk
                .iter()
                .map(|e| thing(&e.legacy))
                .collect::<StorageResult<Vec<_>>>()?;
            let serving = chunk
                .iter()
                .map(|e| thing(&e.serving))
                .collect::<StorageResult<Vec<_>>>()?;
            let mut response = client
                .query_bind_checked(
                    "LET $legacy_vectors = (SELECT VALUE vector FROM $legacy);
                     LET $serving_vectors = (SELECT VALUE vector FROM $serving);
                     LET $rows = (SELECT VALUE { id: id, vector: vector } FROM $serving);
                     RETURN [array::len($legacy_vectors) = array::len($serving) AND array::len($serving_vectors) = array::len($serving), $legacy_vectors = $serving_vectors, recall::hnsw_coverage($table, $index, $rows)];",
                    BTreeMap::from([
                        ("legacy".to_owned(), Value::from(legacy)),
                        ("serving".to_owned(), Value::from(serving)),
                        ("table".to_owned(), Value::from(table.clone())),
                        ("index".to_owned(), Value::from(format!("{table}_hnsw"))),
                    ]),
                )
                .await?;
            let checks: Vec<bool> = response.take(3).map_err(|e| integrity(e.to_string()))?;
            match checks.as_slice() {
                [true, true, true] => {}
                [false, ..] => return Err(integrity(format!("{table} serving rows missing"))),
                [_, false, _] => {
                    return Err(integrity(format!(
                        "{table} serving vectors differ from legacy"
                    )))
                }
                _ => {
                    return Err(integrity(format!(
                        "{table} HNSW index does not hold every vector"
                    )))
                }
            }
            index_verified += chunk.len() as u64;
        }
    }
    let policy = elephant_embeddings::governed::policy_for_partition(&target.partition)
        .map_err(|e| integrity(e.to_string()))?;
    let keys: Vec<PartitionKey> = write
        .serving_partitions
        .keys()
        .map(|table| PartitionKey::from_table_name(table).map_err(|e| integrity(e.to_string())))
        .collect::<StorageResult<_>>()?;
    let mut clearances = BTreeMap::<String, i32>::new();
    for key in &keys {
        let level = key
            .level_bucket
            .trim_start_matches('L')
            .parse::<i32>()
            .map_err(|e| integrity(e.to_string()))?;
        let entry = clearances.entry(key.policy_id.clone()).or_insert(level);
        *entry = (*entry).max(level);
    }
    let clearances: Vec<(String, i32)> = clearances.into_iter().collect();
    let mut discovered: Vec<String> = discover_accessible_partition_keys(
        &client.list_tables().await?,
        &policy,
        &clearances,
        "default",
        -1,
    )
    .into_iter()
    .map(|key| key.table_name())
    .collect();
    discovered.sort();
    if discovered != write.serving_partitions.keys().cloned().collect::<Vec<_>>() {
        return Err(integrity(
            "governed search does not discover exactly the serving partitions",
        ));
    }
    let search = crate::NodeEmbeddingRepository::new(
        client.clone(),
        elephant_embeddings::PartitionManager::new(),
    );
    let mut probes = 0_u64;
    let mut probe_min_score = f64::INFINITY;
    let mut probe_ranks = [0_u64; 5];
    // Byte-identical vectors (repeated chunk text) tie at score 1; probe only
    // vectors that occur once, so the adopted node itself must be returned.
    let mut occurrences = BTreeMap::<&str, u64>::new();
    for entry in &write.ledger {
        *occurrences.entry(entry.vector_sha256.as_str()).or_default() += 1;
    }
    for key in &keys {
        let table = key.table_name();
        let entries: Vec<&LedgerEntry> = write
            .ledger
            .iter()
            .filter(|e| e.serving.starts_with(&format!("{table}:")))
            .filter(|e| occurrences.get(e.vector_sha256.as_str()) == Some(&1))
            .collect();
        let stride = (entries.len() / PROBES_PER_PARTITION).max(1);
        for entry in entries.iter().step_by(stride).take(PROBES_PER_PARTITION) {
            let id = crate::canonical_extension::parse_record_identity(&entry.serving)
                .ok_or_else(|| integrity("ledger identity"))?;
            let mut response = client
                .query_bind_checked(
                    "SELECT VALUE vector FROM ONLY $id",
                    BTreeMap::from([("id".to_owned(), Value::from(id))]),
                )
                .await?;
            let vector: Vec<f32> = response.take(0).map_err(|e| integrity(e.to_string()))?;
            if vector.len() != target.partition.dimensions {
                return Err(integrity("probe vector missing"));
            }
            let hits = search
                .search_partition(key, space, &vector, 5, None, false)
                .await?;
            let Some((rank, hit)) = hits
                .iter()
                .enumerate()
                .find(|(_, hit)| hit.node_id.to_string() == entry.node)
            else {
                return Err(integrity(format!(
                    "governed search did not return adopted {}: {:?}",
                    entry.node,
                    hits.iter()
                        .map(|hit| (hit.node_id.to_string(), hit.score))
                        .collect::<Vec<_>>()
                )));
            };
            if hit.score < 0.9999 {
                return Err(integrity(format!(
                    "adopted {} scored {} against its own vector",
                    entry.node, hit.score
                )));
            }
            probes += 1;
            probe_ranks[rank.min(probe_ranks.len() - 1)] += 1;
            probe_min_score = probe_min_score.min(hit.score);
        }
    }
    Ok(Verification {
        target: current,
        rows,
        fields_verified,
        index_verified,
        discovered_partitions: discovered,
        probes,
        probe_ranks,
        probe_min_score,
        cross_tab,
        remainder,
    })
}

/// Cross-tab of every preserved vector and the remaining provider work, with
/// revision currency from the stored manifests after the import.
async fn account(
    client: &StorageClient,
    write: &AdoptionWrite,
    nodes: &[DocNode],
    revisions: &BTreeMap<RecordId, DocRevision>,
    published: &BTreeSet<RecordId>,
) -> StorageResult<(Vec<(CrossTabKey, u64)>, Remainder)> {
    let space = write.target.space_id.as_str();
    let mut cross_tab = BTreeMap::<CrossTabKey, u64>::new();
    let mut outcomes = BTreeMap::<&RecordId, Outcome>::new();
    for row in &write.classified {
        *cross_tab
            .entry(CrossTabKey {
                revision: match &row.revision {
                    Some(revision) if published.contains(revision) => "current",
                    Some(_) => "superseded",
                    None => "absent",
                },
                span: row.span,
                size: row.size,
                truncated: row.truncated,
                era: row.era.clone(),
                outcome: row.outcome,
            })
            .or_default() += 1;
        outcomes.insert(&row.node, row.outcome);
    }
    let mut remainder = Remainder::default();
    for node in nodes {
        if node.base.space_id != space || node.base.deleted_at.is_some() || !embeddable(node.role) {
            continue;
        }
        let Some(revision) = revisions.get(node.revision.id()) else {
            continue;
        };
        let current = published.contains(&revision.base.id);
        if exact_input(node, revision).1.is_none() {
            remainder.inexact_nodes += 1;
            continue;
        }
        remainder.embeddable_nodes += 1;
        remainder.embeddable_current_nodes += u64::from(current);
        let reason = match outcomes.get(&node.base.id) {
            Some(Outcome::Adopted) => continue,
            Some(outcome) => serde_json::to_value(outcome)
                .map_err(|e| integrity(e.to_string()))?
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            None => "no_preserved_vector".to_owned(),
        };
        *remainder.nodes_to_embed.entry(reason).or_default() += 1;
        remainder.current_nodes_to_embed += u64::from(current);
    }
    remainder.entities_to_embed = embeddable_entities(client, space).await?;
    Ok((cross_tab.into_iter().collect(), remainder))
}

/// Nodes of a reindex page whose current serving row in `model`'s partition is a
/// verified adoption row, with the adoption identity.
///
/// Verified means: the partition embeds the exact node text (`text-v1`), the node's
/// input is at most [`MAX_ADOPTED_INPUT_BYTES`], the row is the node's live row with the
/// node's security and subjects, its provenance binds this exact input and revision, its
/// retained corpus and exact attestation digest reproduce the adoption id with `model`
/// (the id the row's run and recipe step name), it names a live legacy row of the same
/// node in a plain-model partition of the same provider model and dimensions, and both
/// rows hold the same vector. The reindex keeps such a row instead of re-embedding the
/// node; any other node is embedded.
///
/// # Errors
/// Fails when rows cannot be read.
#[expect(
    clippy::too_many_lines,
    reason = "Keep all retained vector provenance checks in one selection path."
)]
pub async fn kept_adopted_vectors(
    client: &StorageClient,
    model: &str,
    inputs: &[(DocNode, String)],
) -> StorageResult<BTreeMap<RecordId, String>> {
    let mut kept = BTreeMap::new();
    if client.embedded_store().is_some() || inputs.is_empty() {
        return Ok(kept);
    }
    let Some(partition) = model
        .strip_prefix("recall:")
        .and_then(|json| serde_json::from_str::<VectorPartition>(json).ok())
    else {
        return Ok(kept);
    };
    if partition.preprocessing != EXACT_PREPROCESSING {
        return Ok(kept);
    }
    let mut serving_ids = Vec::new();
    for (node, text) in inputs {
        if text.len() > MAX_ADOPTED_INPUT_BYTES {
            continue;
        }
        let table = PartitionKey::new(
            node.base.security.policy_id.clone(),
            level_bucket(node.base.security.level),
            model.to_owned(),
            partition.dimensions,
        )
        .map_err(|e| integrity(e.to_string()))?
        .table_name();
        serving_ids.push((
            node,
            text,
            crate::chunk_embedding_repository::native_embedding_id(table, &node.base.id),
        ));
    }
    if serving_ids.is_empty() {
        return Ok(kept);
    }
    // Each id list holds at most one row per node, so rows are keyed by node.
    let rows = |ids: Vec<Thing>| async move {
        let mut response = client
            .query_bind_checked(
                &format!("SELECT {EMBEDDING_SELECT} FROM $ids"),
                BTreeMap::from([(
                    "ids".to_owned(),
                    Value::from(ids.into_iter().map(Value::from).collect::<Vec<_>>()),
                )]),
            )
            .await?;
        let rows: Vec<crate::chunk_embedding_repository::NodeEmbeddingDb> =
            response.take(0).map_err(|e| integrity(e.to_string()))?;
        rows.into_iter()
            .map(|row| {
                let row = NodeEmbedding::try_from(row)?;
                Ok((row.node.id().clone(), row))
            })
            .collect::<StorageResult<BTreeMap<_, _>>>()
    };
    let serving = rows(serving_ids.iter().map(|(_, _, id)| id.clone()).collect()).await?;
    let mut candidates = Vec::new();
    for (node, text, id) in &serving_ids {
        let id = id.to_string();
        let Some(row) = serving.get(&node.base.id) else {
            continue;
        };
        let Some(step) = row
            .base
            .provenance
            .chain
            .iter()
            .find(|step| step.step == PROVENANCE_STEP && step.output == id)
        else {
            continue;
        };
        // The adoption id is rejoined: the row's retained corpus, its exact
        // attestation digest and this model must reproduce it.
        let Some(adoption) = bound_adoption(
            &row.base.provenance.chain,
            row.base.provenance.run_id.as_deref(),
            model,
        ) else {
            continue;
        };
        let Some(legacy) = crate::canonical_extension::parse_record_identity(&step.input) else {
            continue;
        };
        // The row was adopted for exactly this input of this revision under an
        // attested recipe, and the node's own text (which the producer would
        // have embedded) does not differ from that input.
        let chain = &row.base.provenance.chain;
        let input_bound = chain.iter().any(|step| {
            step.step == INPUT_STEP
                && step.input == format!("sha256:{}", hex_sha256(text.as_bytes()))
                && step.output == node.revision.id().to_string()
        });
        let override_differs = node.role != NodeRole::Summary
            && node.text.as_deref().is_some_and(|own| own != text.as_str());
        let legacy_key = PartitionKey::from_table_name(&legacy.tb).ok();
        if !input_bound
            || override_differs
            || row.model != model
            || row.node.id() != &node.base.id
            || row.base.space_id != node.base.space_id
            || row.base.security != node.base.security
            || row.base.subjects != node.base.subjects
            || row.base.subjects_state != node.base.subjects_state
            || row.base.deleted_at.is_some()
            || legacy_key.is_none_or(|key| {
                (&key.model, key.dims) != (&partition.model, partition.dimensions)
            })
            || legacy.id != Id::Uuid(node.base.id.id().into())
        {
            continue;
        }
        candidates.push((node.base.id.clone(), legacy, adoption));
    }
    let legacy_rows = rows(
        candidates
            .iter()
            .map(|(_, legacy, _)| legacy.clone())
            .collect(),
    )
    .await?;
    for (node, _, adoption) in candidates {
        let (Some(legacy_row), Some(row)) = (legacy_rows.get(&node), serving.get(&node)) else {
            continue;
        };
        if legacy_row.model == partition.model
            && legacy_row.base.deleted_at.is_none()
            && legacy_row.vector.len() == partition.dimensions
            && legacy_row
                .vector
                .iter()
                .map(|v| v.to_bits())
                .eq(row.vector.iter().map(|v| v.to_bits()))
        {
            kept.insert(node, adoption);
        }
    }
    Ok(kept)
}

/// Ledger lines (JSON, node order) and their SHA-256.
///
/// # Errors
/// Fails when an entry cannot be serialized.
pub fn ledger_bytes(write: &AdoptionWrite) -> StorageResult<(Vec<u8>, String)> {
    let mut bytes = Vec::new();
    for entry in &write.ledger {
        serde_json::to_writer(&mut bytes, entry).map_err(|e| integrity(e.to_string()))?;
        bytes.push(b'\n');
    }
    let sha = hex_sha256(&bytes);
    Ok((bytes, sha))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use surrealdb::dbs::Session;
    use surrealdb::kvs::Datastore;
    use surrealdb::sql::Value;

    async fn run(ds: &Datastore, session: &Session, sql: &str) -> Value {
        let mut responses = ds.execute(sql, session, None).await.unwrap();
        let last = responses.pop().unwrap().result.unwrap();
        for response in responses {
            response.result.unwrap();
        }
        last
    }

    /// Serving partitions define their HNSW index after the rows are stored;
    /// physical coverage must hold for an index built that way.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    async fn an_index_built_over_stored_vectors_passes_physical_coverage() {
        let ds = Datastore::new("memory").await.unwrap();
        let session = Session::owner().with_ns("adoption").with_db("index");
        let mut sql = String::from("DEFINE TABLE points SCHEMALESS;");
        for n in 0..12 {
            let _ = std::fmt::Write::write_fmt(
                &mut sql,
                format_args!("CREATE points:{n} SET vector=[1,{n},-0.0f];"),
            );
        }
        run(&ds, &session, &sql).await;
        run(
            &ds,
            &session,
            "DEFINE INDEX knn ON points FIELDS vector HNSW DIMENSION 3 TYPE F32 DIST COSINE;",
        )
        .await;
        let inputs = (0..12)
            .map(|n| format!("{{id:points:{n},vector:[1,{n},-0.0f]}}"))
            .collect::<Vec<_>>()
            .join(",");
        let status = run(&ds, &session, "INFO FOR INDEX knn ON points;").await;
        assert_eq!(
            run(
                &ds,
                &session,
                &format!("RETURN recall::hnsw_coverage('points','knn',[{inputs}]);")
            )
            .await,
            Value::Bool(true),
            "{status}"
        );
    }
}
