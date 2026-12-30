//! Entity search vectors are written by maintenance even when its semantic
//! transaction fails, through the governed provider and guarded profile store,
//! and the first sweep over a store without vectors covers every candidate.
//! Local loopback provider only; synthetic rows.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines
)]

use super::*;
use elephant_embeddings::governed::CredentialResolver;
use elephant_storage::entity_profile_embedding_repository::{
    entity_input_hash, entity_input_text, EntityProfileEmbeddingRepository,
};
use elephant_storage::{
    DocRepository, DocRevisionRepository, SpaceConfigRepository, StorageClient,
};
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::base::{BaseFields, SubjectsState};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{Doc, DocRevision, SpaceConfig};
use elephant_types::Link;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SPACE: &str = "entity_vectors_first";
const DIMS: usize = 3;

#[derive(Debug)]
struct LoopbackCredentials;

impl CredentialResolver for LoopbackCredentials {
    fn resolve(&self, reference: &str) -> elephant_embeddings::EmbeddingResult<String> {
        assert_eq!(reference, "ENTITY_VECTORS_TEST_ONLY");
        Ok("loopback-only-fixture".into())
    }
}

/// Every input text the loopback provider received, in order.
type Received = Arc<Mutex<Vec<String>>>;

/// A local OpenAI-shaped embeddings endpoint: any input, a fixed small vector.
async fn loopback_provider() -> (String, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let received: Received = Arc::default();
    let seen = received.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                let mut buffer = [0_u8; 4096];
                let read = socket.read(&mut buffer).await.unwrap();
                assert!(read > 0, "complete request headers");
                bytes.extend_from_slice(&buffer[..read]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break end + 4;
                }
            };
            let headers = String::from_utf8_lossy(&bytes[..header_end]).to_lowercase();
            assert!(headers.starts_with("post /v1/embeddings "));
            assert!(headers.contains("authorization: bearer loopback-only-fixture"));
            let length: usize = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map(|value| value.trim().parse().unwrap())
                .unwrap();
            while bytes.len() < header_end + length {
                let mut buffer = [0_u8; 4096];
                let read = socket.read(&mut buffer).await.unwrap();
                assert!(read > 0);
                bytes.extend_from_slice(&buffer[..read]);
            }
            let request: serde_json::Value =
                serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
            let inputs: Vec<String> = request["input"]
                .as_array()
                .unwrap()
                .iter()
                .map(|text| text.as_str().unwrap().to_owned())
                .collect();
            let data: Vec<_> = inputs
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    serde_json::json!({"object": "embedding", "index": index, "embedding": [1.0, 0.0, 0.0]})
                })
                .collect();
            seen.lock().unwrap().extend(inputs);
            let body =
                serde_json::json!({"object": "list", "model": "entity-fixture", "data": data,
                "usage": {"prompt_tokens": 1, "total_tokens": 1}})
                .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (endpoint, received)
}

fn processing(endpoint: &str) -> SpaceProcessingConfig {
    SpaceProcessingConfig {
        generation: 1,
        index_generation: 0,
        policy_id: "fixture-policy".into(),
        connections: BTreeMap::from([(
            "connection".into(),
            ProviderConnection {
                id: "connection".into(),
                provider: "openai".into(),
                account_id: "fixture-account".into(),
                endpoint: endpoint.into(),
                credential_ref: Some("ENTITY_VECTORS_TEST_ONLY".into()),
                credential_generation: 1,
                revoked: false,
            },
        )]),
        profiles: BTreeMap::from([(
            "profile".into(),
            ModelProfile {
                id: "profile".into(),
                connection_id: "connection".into(),
                model: "entity-fixture".into(),
                model_version: "1".into(),
                dimensions: Some(DIMS),
                preprocessing: "text-v1".into(),
                summary: None,
            },
        )]),
        bindings: BTreeMap::from([
            (
                ModelOperation::DocumentEmbedding,
                OperationBinding {
                    id: "document".into(),
                    profile_id: "profile".into(),
                    revoked: false,
                },
            ),
            // Vector reads (the assertions below) go through query approval.
            (
                ModelOperation::QueryEmbedding,
                OperationBinding {
                    id: "query".into(),
                    profile_id: "profile".into(),
                    revoked: false,
                },
            ),
        ]),
        active_embedding_profile_id: Some("profile".into()),
        pending_reindex: None,
        completed_embedding_reindex: None,
    }
}

struct Fixture {
    storage: StorageClient,
    provider: Arc<dyn EmbeddingProvider>,
    model: String,
    received: Received,
    entities: Vec<Entity>,
}

impl Fixture {
    /// Active profile approved for document embedding; `count` entities, none
    /// with a vector yet.
    async fn new(embedded: bool, count: usize) -> Self {
        let storage = if embedded {
            StorageClient::new_embedded().await.expect("storage")
        } else {
            let client = StorageClient::new_memory().await.expect("storage");
            elephant_migrations::apply_schema(&client)
                .await
                .expect("schema");
            client
        };
        let (endpoint, received) = loopback_provider().await;
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::SpaceConfig),
            SPACE.into(),
            "test".into(),
        );
        base.subjects_state = SubjectsState::Complete;
        SpaceConfigRepository::new(storage.clone())
            .create(SpaceConfig {
                base,
                embedding_provider: "openai".into(),
                embedding_model: "entity-fixture".into(),
                embedding_dims: 3,
                purpose: None,
                skill: None,
                processing: Some(processing(&endpoint)),
            })
            .await
            .expect("space config");
        // The maintenance worker's own dispatch path (active profile binding,
        // provider authorization, per-call reauthorization).
        let (policy, provider, _) = crate::provider_dispatch::ProviderDispatchContext::new(
            SpaceConfigRepository::new(storage.clone()),
            SPACE,
        )
        .with_credentials(Arc::new(LoopbackCredentials))
        .embedding(ModelOperation::DocumentEmbedding)
        .await
        .expect("approved document embedding");
        assert!(policy.model.starts_with("recall:"), "governed identity");
        let repo = EntityRepository::new(storage.clone());
        let mut entities = Vec::with_capacity(count);
        for n in 0..count {
            let mut base = BaseFields::new(
                RecordId::new_v4(TableName::Entity),
                SPACE.into(),
                "maintenance_test".into(),
            );
            base.subjects_state = SubjectsState::Complete;
            let mut entity = Entity::new(base, EntityType::new("person"), format!("Synthetic {n}"));
            entity.summary = Some(format!("fixture summary {n}"));
            entities.push(repo.create(entity).await.expect("entity"));
        }
        Self {
            storage,
            provider,
            model: policy.model,
            received,
            entities,
        }
    }

    /// Stored vectors under the active profile: entity id -> input hash.
    async fn vectors(&self) -> BTreeMap<String, String> {
        let repository = EntityProfileEmbeddingRepository::new(self.storage.clone());
        let rows = repository
            .load(SPACE, &self.model, DIMS)
            .await
            .expect("vector rows");
        let hashes = repository
            .text_hashes(SPACE, &self.model, DIMS)
            .await
            .expect("vector hashes");
        assert_eq!(
            rows.len(),
            hashes.len(),
            "one row per entity, no duplicates"
        );
        hashes.into_iter().collect()
    }

    /// Entity texts the provider received so far.
    fn entity_texts_sent(&self) -> usize {
        let texts: std::collections::BTreeSet<String> =
            self.entities.iter().map(entity_input_text).collect();
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter(|text| texts.contains(*text))
            .count()
    }

    /// An imported assertion whose evidence document envelope is not contained
    /// in its own (complete vs unknown subjects): every semantic maintenance
    /// transaction that depends on it fails, as on the imported household store.
    async fn uncontained_assertion(&self) -> Assertion {
        self.uncontained_assertion_for("fixture_attends").await
    }

    async fn uncontained_assertion_for(&self, predicate: &str) -> Assertion {
        let doc = DocRepository::new(self.storage.clone())
            .create(Doc {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::Doc),
                    SPACE.into(),
                    "import".into(),
                ),
                title: "imported".into(),
                text: "Synthetic 0 attends the fixture club".into(),
                sidecar_text: None,
                source: None,
                media_attachments: vec![],
                rendition_key: uuid::Uuid::new_v4().to_string(),
                metadata: serde_json::json!({}),
            })
            .await
            .expect("doc");
        assert_eq!(doc.base.subjects_state, SubjectsState::Unknown);
        let revision = DocRevisionRepository::new(self.storage.clone())
            .create(DocRevision {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::DocRevision),
                    SPACE.into(),
                    "import".into(),
                ),
                doc: Link::new(doc.base.id.clone()),
                text: doc.text.clone(),
                text_hash: crate::extraction::AssertionValidator::hash_quote(&doc.text),
                renderer: RendererMetadata {
                    name: "import".into(),
                    version: "1".into(),
                    config_hash: None,
                },
                manifest: None,
                supersedes: None,
                status: RevisionStatus::Active,
                rendered_at: chrono::Utc::now(),
            })
            .await
            .expect("revision");
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Assertion),
            SPACE.into(),
            "import".into(),
        );
        base.subjects_state = SubjectsState::Complete;
        let mut json = serde_json::to_value(&base).unwrap();
        json.as_object_mut().unwrap().extend(
            serde_json::json!({
                "subject_text": "Synthetic 0", "predicate_raw": predicate,
                "object_text": "fixture club",
                "evidence": {"revision": revision.base.id, "start": 0, "end": 0, "quote_hash": ""},
                "subject_entity": self.entities[0].base.id,
                "asserted_at": chrono::Utc::now(), "observed_at": chrono::Utc::now(),
                "assertion_key": "imported-uncontained"
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        let assertion: Assertion = serde_json::from_value(json).unwrap();
        AssertionRepository::new(self.storage.clone())
            .create(assertion)
            .await
            .expect("assertion")
    }

    async fn maintenance(&self) -> Result<MaintenanceSweepResult, crate::PipelineError> {
        let config = MaintenanceConfig {
            max_candidates_per_sweep: 0,
            ..Default::default()
        };
        run_maintenance_sweep(&self.storage, SPACE, &config, self.provider.as_ref()).await
    }
}

#[tokio::test]
async fn a_failing_semantic_transaction_still_writes_every_entity_vector() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 3).await;
        fixture.uncontained_assertion().await;
        let error = fixture
            .maintenance()
            .await
            .expect_err("the semantic transaction refuses the imported assertion");
        assert!(
            error
                .to_string()
                .contains("maintenance evidence authorization changed"),
            "{embedded}: {error}"
        );
        let vectors = fixture.vectors().await;
        assert_eq!(vectors.len(), 3, "{embedded}");
        for entity in &fixture.entities {
            assert_eq!(
                vectors.get(&entity.base.id.to_string()),
                Some(&entity_input_hash(entity)),
                "{embedded}"
            );
        }
        assert_eq!(fixture.entity_texts_sent(), 3, "{embedded}");

        // Every later sweep fails the same way and sends nothing again.
        assert!(fixture.maintenance().await.is_err());
        assert_eq!(fixture.vectors().await, vectors, "{embedded}");
        assert_eq!(fixture.entity_texts_sent(), 3, "{embedded}");
    }
}

#[tokio::test]
async fn reruns_are_idempotent_and_refresh_only_a_changed_entity() {
    for embedded in [false, true] {
        let mut fixture = Fixture::new(embedded, 4).await;
        let first = run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
            .await
            .expect("first");
        assert_eq!(
            (first.embedded, first.failed),
            (4, 0),
            "{embedded}: {first:?}"
        );
        let before = fixture.vectors().await;
        assert_eq!(before.len(), 4);

        let again = run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
            .await
            .expect("again");
        assert_eq!(
            (again.scanned, again.embedded),
            (0, 0),
            "{embedded}: {again:?}"
        );
        assert_eq!(fixture.vectors().await, before);
        assert_eq!(fixture.entity_texts_sent(), 4);

        let repo = EntityRepository::new(fixture.storage.clone());
        let mut changed = fixture.entities[1].clone();
        changed.summary = Some("changed fixture summary".into());
        let changed = repo
            .update(SPACE, &changed.base.id.clone(), changed)
            .await
            .expect("change entity text");
        fixture.entities[1] = changed.clone();
        let refreshed =
            run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
                .await
                .expect("refresh");
        assert_eq!(
            (refreshed.scanned, refreshed.embedded),
            (1, 1),
            "{embedded}: {refreshed:?}"
        );
        let after = fixture.vectors().await;
        assert_eq!(after.len(), 4, "replaced, not duplicated");
        assert_eq!(
            after.get(&changed.base.id.to_string()),
            Some(&entity_input_hash(&changed))
        );
        for entity in fixture
            .entities
            .iter()
            .filter(|e| e.base.id != changed.base.id)
        {
            let id = entity.base.id.to_string();
            assert_eq!(after.get(&id), before.get(&id));
        }
    }
}

#[tokio::test]
async fn the_first_sweep_covers_more_than_the_old_per_tick_cap() {
    // 300 entities exceed the former 256-per-sweep cap; one sweep embeds all
    // of them, in provider calls of at most EMBED_BATCH_SIZE inputs.
    let fixture = Fixture::new(false, 300).await;
    let result = run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
        .await
        .expect("sweep");
    assert_eq!(
        (
            result.scanned,
            result.embedded,
            result.deferred,
            result.failed
        ),
        (300, 300, 0, 0),
        "{result:?}"
    );
    assert_eq!(fixture.vectors().await.len(), 300);
    assert_eq!(fixture.entity_texts_sent(), 300);
}

#[tokio::test]
async fn a_revoked_document_embedding_approval_writes_nothing() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 2).await;
        // Revoke after the worker resolved its provider: every transport call
        // and every vector write reauthorizes against the current approval.
        let configs = SpaceConfigRepository::new(fixture.storage.clone());
        let mut config = configs
            .get_by_space_id(SPACE)
            .await
            .expect("config")
            .expect("config exists");
        let approval = config.processing.as_mut().expect("processing");
        approval.generation += 1;
        approval
            .bindings
            .get_mut(&ModelOperation::DocumentEmbedding)
            .expect("document binding")
            .revoked = true;
        configs
            .update(SPACE, &config.base.id.clone(), config)
            .await
            .expect("revoke");
        let result = run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
            .await
            .expect("sweep completes and counts its failures");
        assert_eq!(
            (result.embedded, result.failed),
            (0, 2),
            "{embedded}: {result:?}"
        );
        assert!(fixture.vectors().await.is_empty(), "{embedded}");
        assert_eq!(
            fixture.entity_texts_sent(),
            0,
            "{embedded}: no provider call"
        );
    }
}

#[tokio::test]
async fn a_bulk_sweep_writes_one_guarded_transaction_per_provider_batch() {
    // The counter counts guarded storage ATTEMPTS, before any backend
    // outcome: 70 vectors in batches of 64 + 6 make 2 attempts when both
    // batches commit without the per-row fallback.
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 70).await;
        let before =
            elephant_storage::entity_profile_embedding_repository::guarded_writes_on_this_thread();
        let result = run_entity_embedding_sweep(&fixture.storage, SPACE, fixture.provider.as_ref())
            .await
            .expect("sweep");
        assert_eq!(
            (result.embedded, result.failed),
            (70, 0),
            "{embedded}: {result:?}"
        );
        assert_eq!(
            elephant_storage::entity_profile_embedding_repository::guarded_writes_on_this_thread()
                - before,
            2,
            "{embedded}"
        );
        assert_eq!(fixture.vectors().await.len(), 70);
    }
}

// --- Worker control: stop checkpoints and the evidence-refusal idle ---------

use super::control::{EvidenceBlockMemo, MaintenanceCancel, MaintenanceControl};

impl Fixture {
    async fn controlled(
        &self,
        provider: &dyn EmbeddingProvider,
        control: &MaintenanceControl,
    ) -> Result<MaintenanceSweepResult, crate::PipelineError> {
        let config = MaintenanceConfig {
            max_candidates_per_sweep: 0,
            ..Default::default()
        };
        run_maintenance_sweep_controlled(
            &self.storage,
            SPACE,
            &config,
            provider,
            None,
            None,
            control,
        )
        .await
    }

    async fn epoch(&self) -> Option<String> {
        elephant_storage::canonical_commit::CanonicalRepository::new(self.storage.clone())
            .observe_epoch(SPACE)
            .await
            .expect("epoch")
    }
}

/// Delegates to the governed provider and raises a stop on its first call:
/// the stop arrives while the entity phase runs, as a shutdown would.
struct StopOnEmbed {
    inner: Arc<dyn EmbeddingProvider>,
    cancel: MaintenanceCancel,
}

#[async_trait::async_trait]
impl EmbeddingProvider for StopOnEmbed {
    fn model(&self) -> &str {
        self.inner.model()
    }

    fn dimensions(&self) -> usize {
        self.inner.dimensions()
    }

    async fn embed(
        &self,
        texts: &[String],
    ) -> elephant_embeddings::EmbeddingResult<Vec<elephant_embeddings::EmbeddingVector>> {
        self.cancel.cancel();
        self.inner.embed(texts).await
    }
}

fn is_evidence_refusal(result: &Result<MaintenanceSweepResult, crate::PipelineError>) -> bool {
    matches!(result, Err(error) if super::control::is_evidence_authorization_failure(error))
}

#[tokio::test]
async fn periodic_maintenance_yields_before_provider_work_for_ready_publications() {
    use elephant_types::records::work::{WorkItem, WorkItemStatus};
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 2).await;
        crate::scheduler::WorkQueue::with_defaults(fixture.storage.clone())
            .enqueue(WorkItem {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::WorkItem),
                    SPACE.into(),
                    "test".into(),
                ),
                kind: crate::source_finalization::FINALIZE_SOURCE_REVISION_KIND.into(),
                payload: serde_json::json!({}),
                status: WorkItemStatus::Runnable,
                priority: 50,
                idempotency_key: "ready-finalizer".into(),
                attempts: 0,
                lease_expires_at: None,
                leased_by: None,
                run_after: None,
                last_error: None,
            })
            .await
            .unwrap();
        let control = MaintenanceControl {
            yield_to_publications: true,
            ..Default::default()
        };
        let before = fixture.epoch().await;
        let result = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await
            .unwrap();
        assert!(!result.semantic_idled);
        assert!(fixture.vectors().await.is_empty());
        assert_eq!(fixture.epoch().await, before);
    }
}

#[tokio::test]
async fn an_evidence_refusal_idles_the_semantic_phases_until_the_epoch_moves() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 2).await;
        let imported = fixture.uncontained_assertion().await;
        let memo = EvidenceBlockMemo::new();
        let control = MaintenanceControl {
            cancel: MaintenanceCancel::new(),
            evidence_memo: Some(memo.clone()),
            ..MaintenanceControl::default()
        };

        let first = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await;
        assert!(is_evidence_refusal(&first), "{embedded}: {first:?}");
        let blocked = memo.blocked_at(SPACE).expect("refusal remembered");
        assert_eq!(Some(blocked.clone()), fixture.epoch().await, "{embedded}");

        // Same canonical state: the semantic phases do not run at all.
        for _ in 0..2 {
            let idle = fixture
                .controlled(fixture.provider.as_ref(), &control)
                .await
                .expect("idles instead of refusing");
            assert!(idle.semantic_idled, "{embedded}");
            assert_eq!(
                idle.entity_hygiene.scanned, 0,
                "{embedded}: no planning ran"
            );
            assert_eq!(fixture.epoch().await, Some(blocked.clone()), "{embedded}");
        }

        // The space's canonical state moved: one fresh attempt, refused again,
        // remembered at the new epoch, then idle again.
        rotate_epochs(&fixture.storage).await;
        let moved = fixture.epoch().await.expect("epoch");
        assert_ne!(moved, blocked, "{embedded}");
        let again = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await;
        assert!(
            is_evidence_refusal(&again),
            "{embedded}: re-ran after the move"
        );
        assert_eq!(memo.blocked_at(SPACE), Some(moved), "{embedded}");
        let idle = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await
            .expect("idle again");
        assert!(idle.semantic_idled, "{embedded}");

        // Without a memo (queued and operator sweeps) nothing idles.
        let unmemoized = fixture
            .controlled(fixture.provider.as_ref(), &MaintenanceControl::default())
            .await;
        assert!(is_evidence_refusal(&unmemoized), "{embedded}");

        // Once the refused row is gone the epoch moves, the phases run again
        // and succeed, and the space is no longer remembered as refused.
        AssertionRepository::new(fixture.storage.clone())
            .delete(SPACE, &imported.base.id)
            .await
            .expect("remove the imported assertion");
        rotate_epochs(&fixture.storage).await;
        let repaired = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await
            .expect("the semantic phases run and commit");
        assert!(!repaired.semantic_idled, "{embedded}");
        assert_eq!(memo.blocked_at(SPACE), None, "{embedded}");
    }
}

/// Moves every space's canonical epoch, as a restore or publication would.
async fn rotate_epochs(storage: &StorageClient) {
    elephant_storage::SourcePublicationRepository::new(storage.clone())
        .rotate_canonical_epochs()
        .await
        .expect("rotate epochs");
}

#[tokio::test]
async fn a_stop_before_the_sweep_does_nothing() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 2).await;
        let cancel = MaintenanceCancel::new();
        cancel.cancel();
        let control = MaintenanceControl {
            cancel,
            evidence_memo: None,
            ..MaintenanceControl::default()
        };
        let result = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await;
        assert!(
            matches!(
                result,
                Err(crate::PipelineError::Cancelled(
                    "maintenance.entity_embeddings"
                ))
            ),
            "{embedded}: {result:?}"
        );
        assert!(fixture.vectors().await.is_empty(), "{embedded}");
        assert_eq!(fixture.entity_texts_sent(), 0, "{embedded}");
    }
}

#[tokio::test]
async fn a_stop_during_the_entity_phase_ends_the_sweep_before_planning() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 2).await;
        let cancel = MaintenanceCancel::new();
        let provider = StopOnEmbed {
            inner: fixture.provider.clone(),
            cancel: cancel.clone(),
        };
        let control = MaintenanceControl {
            cancel,
            evidence_memo: None,
            ..MaintenanceControl::default()
        };
        let result = fixture.controlled(&provider, &control).await;
        assert!(
            matches!(
                result,
                Err(crate::PipelineError::Cancelled("maintenance.semantic"))
            ),
            "{embedded}: {result:?}"
        );
        // The entity phase it was in completes (each batch is its own guarded
        // write); the semantic transaction never started.
        assert_eq!(fixture.vectors().await.len(), 2, "{embedded}");
    }
}

#[tokio::test]
async fn a_cancelled_plan_never_reaches_the_canonical_commit() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 1).await;
        let cancel = MaintenanceCancel::new();
        let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
            fixture.storage.clone(),
            SPACE,
            None,
        )
        .await
        .expect("planning")
        .with_cancel(cancel.clone());
        // One observed row: the commit's evidence validation has a record to
        // check, so the stop is seen there, before the canonical commit.
        crate::truth_maintenance::TruthMaintenanceStorage::get_entity(
            &planning,
            SPACE,
            &fixture.entities[0].base.id,
        )
        .await
        .expect("observe an entity");
        let fenced = fixture.epoch().await;
        cancel.cancel();
        let result = planning
            .commit(
                "cancel_probe",
                SPACE,
                &serde_json::json!({}),
                &serde_json::json!({}),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(crate::PipelineError::Cancelled("maintenance.evidence"))
            ),
            "{embedded}: {result:?}"
        );
        assert!(!cancel.commit_in_flight(), "{embedded}");
        assert_eq!(
            fixture.epoch().await,
            fenced,
            "{embedded}: nothing committed"
        );
    }
}

#[tokio::test]
async fn a_cancelled_empty_plan_is_refused_at_the_commit_guard() {
    for embedded in [false, true] {
        let fixture = Fixture::new(embedded, 1).await;
        let cancel = MaintenanceCancel::new();
        let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
            fixture.storage.clone(),
            SPACE,
            None,
        )
        .await
        .expect("planning")
        .with_cancel(cancel.clone());
        let fenced = fixture.epoch().await;
        cancel.cancel();
        let result = planning
            .commit(
                "cancel_probe",
                SPACE,
                &serde_json::json!({}),
                &serde_json::json!({}),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(crate::PipelineError::Cancelled(
                    "maintenance.commit.canonical"
                ))
            ),
            "{embedded}: {result:?}"
        );
        assert_eq!(
            fixture.epoch().await,
            fenced,
            "{embedded}: nothing committed"
        );
    }
}

/// A space whose graph was imported historically (snapshot adoption): `count`
/// entities plus one assertion whose evidence revision and document are not
/// contained in its envelope (complete vs unknown subjects), exactly as on the
/// imported household store.
async fn imported_fixture(embedded: bool, count: usize) -> (Fixture, Assertion) {
    let (fixture, mut assertions, _) = imported_graph(embedded, count, 1, false).await;
    (fixture, assertions.remove(0))
}

/// An imported space: `duplicates` assertions in one slot citing the same
/// zero span in a document whose envelope they do not contain, optionally an
/// imported claim citing the first one without containing its subjects.
async fn imported_graph(
    embedded: bool,
    count: usize,
    duplicates: usize,
    with_claim: bool,
) -> (Fixture, Vec<Assertion>, Vec<Rel>) {
    imported_graph_with(embedded, count, duplicates, with_claim, &[]).await
}

/// As [`imported_graph`]; the facts at `unreadable` carry an evidence span past
/// the end of their revision text, a legacy form read eligibility refuses (as
/// it still refuses ~1% of the household's imported assertions).
async fn imported_graph_with(
    embedded: bool,
    count: usize,
    duplicates: usize,
    with_claim: bool,
    unreadable: &[usize],
) -> (Fixture, Vec<Assertion>, Vec<Rel>) {
    let unreadable = unreadable.to_vec();
    use elephant_storage::canonical_commit::CanonicalRecord;
    use elephant_storage::historical_adoption::{
        snapshot_graph_row, HistoricalAdoptionInput, HistoricalAdoptionRepository,
        HistoricalSnapshotGraphGroup,
    };
    let journal = std::env::temp_dir().join(format!("imported-sweep-{}", uuid::Uuid::new_v4()));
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
    let (endpoint, received) = loopback_provider().await;
    let snapshot = "b".repeat(64);
    let (entities, assertions, claims) = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                elephant_migrations::apply_schema(&exclusive)
                    .await
                    .map_err(|error| {
                        elephant_storage::StorageError::DataIntegrityError(error.to_string())
                    })?;
            }
            exclusive.initialize_journal_identity().await?;
            let mut base = BaseFields::new(
                RecordId::new_v4(TableName::SpaceConfig),
                SPACE.into(),
                "test".into(),
            );
            base.subjects_state = SubjectsState::Complete;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(
                    &snapshot,
                    SpaceConfig {
                        base,
                        embedding_provider: "openai".into(),
                        embedding_model: "entity-fixture".into(),
                        embedding_dims: 3,
                        purpose: None,
                        skill: None,
                        processing: Some(processing(&endpoint)),
                    },
                )
                .await?;
            let repo = EntityRepository::new(exclusive.clone());
            let mut entities = Vec::with_capacity(count);
            for n in 0..count {
                let mut base = BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    SPACE.into(),
                    "import".into(),
                );
                base.subjects_state = SubjectsState::Complete;
                let mut entity =
                    Entity::new(base, EntityType::new("person"), format!("Synthetic {n}"));
                entity.summary = Some(format!("fixture summary {n}"));
                entities.push(repo.create(entity).await?);
            }
            let text = "Synthetic 0 attends the fixture club";
            let doc = DocRepository::new(exclusive.clone())
                .create(Doc {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::Doc),
                        SPACE.into(),
                        "import".into(),
                    ),
                    title: "imported".into(),
                    text: text.into(),
                    sidecar_text: None,
                    source: None,
                    media_attachments: vec![],
                    rendition_key: uuid::Uuid::new_v4().to_string(),
                    metadata: serde_json::json!({}),
                })
                .await?;
            let revision = DocRevisionRepository::new(exclusive.clone())
                .create(DocRevision {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::DocRevision),
                        SPACE.into(),
                        "import".into(),
                    ),
                    doc: Link::new(doc.base.id.clone()),
                    text: text.into(),
                    text_hash: crate::extraction::AssertionValidator::hash_quote(text),
                    renderer: RendererMetadata {
                        name: "import".into(),
                        version: "1".into(),
                        config_hash: None,
                    },
                    manifest: None,
                    supersedes: None,
                    status: RevisionStatus::Active,
                    rendered_at: chrono::Utc::now(),
                })
                .await?;
            let mut assertions = Vec::with_capacity(duplicates);
            for n in 0..duplicates {
                let mut base = BaseFields::new(
                    RecordId::new_v4(TableName::Assertion),
                    SPACE.into(),
                    "import".into(),
                );
                base.subjects_state = SubjectsState::Complete;
                if with_claim {
                    base.subjects.push(Link::new(entities[0].base.id.clone()));
                }
                base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
                let mut json = serde_json::to_value(&base).unwrap();
                json.as_object_mut().unwrap().extend(
                    serde_json::json!({
                        "subject_text": "Synthetic 0", "predicate_raw": "fixture_attends",
                        "object_text": "fixture club",
                        "evidence": {
                            "revision": revision.base.id, "start": 0,
                            "end": if unreadable.contains(&n) { 4096 } else { 0 },
                            "quote_hash": ""
                        },
                        "subject_entity": entities[0].base.id,
                        "asserted_at": chrono::Utc::now(), "observed_at": chrono::Utc::now(),
                        "assertion_key": format!("imported-uncontained-{n}"),
                        "resolution_status": ResolutionStatus::Resolved
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                );
                let assertion: Assertion = serde_json::from_value(json).unwrap();
                assertions.push(
                    AssertionRepository::new(exclusive.clone())
                        .create(assertion)
                        .await?,
                );
            }
            let mut claims = Vec::new();
            if with_claim {
                let mut base = BaseFields::new(
                    RecordId::new_v4(TableName::Rel),
                    SPACE.into(),
                    "import".into(),
                );
                base.subjects_state = SubjectsState::Complete;
                claims.push(
                    RelRepository::new(exclusive.clone())
                        .create(Rel {
                            base,
                            subject: Link::new(entities[0].base.id.clone()),
                            object: Link::new(entities[1].base.id.clone()),
                            rel_type: "fixture_knows".into(),
                            status: ClaimStatus::default(),
                            confidence: 0.9,
                            validity_window: None,
                            evidence: vec![EvidenceRef {
                                assertion: Link::new(assertions[0].base.id.clone()),
                                span: assertions[0].evidence.clone(),
                                time_basis: elephant_types::records::rel::TimeBasis::default(),
                                time_value: chrono::Utc::now(),
                            }],
                            temporal_audit: None,
                        })
                        .await?,
                );
            }
            let rows = entities
                .iter()
                .map(|entity| CanonicalRecord::Entity(Box::new(entity.clone())))
                .chain(
                    assertions
                        .iter()
                        .map(|row| CanonicalRecord::Assertion(Box::new(row.clone()))),
                )
                .chain(
                    claims
                        .iter()
                        .map(|row| CanonicalRecord::Rel(Box::new(row.clone()))),
                )
                .map(|record| snapshot_graph_row(record, "default"))
                .collect::<elephant_storage::StorageResult<Vec<_>>>()?;
            // One snapshot group per envelope, as the importer groups them.
            let mut partitions: BTreeMap<String, Vec<_>> = BTreeMap::new();
            for row in rows {
                let base = row.record.base();
                let key =
                    serde_json::to_string(&(&base.security, &base.subjects, base.subjects_state))
                        .unwrap();
                partitions.entry(key).or_default().push(row);
            }
            let groups = partitions
                .values()
                .map(|rows| {
                    HistoricalSnapshotGraphGroup::from_rows(
                        rows.iter()
                            .map(|row| {
                                (
                                    row.record.base().id.clone(),
                                    row.original_row_sha256.clone(),
                                )
                            })
                            .collect(),
                    )
                })
                .collect::<elephant_storage::StorageResult<Vec<_>>>()?;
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
                    snapshot_groups: groups,
                    quote_conversion: None,
                })?;
            for rows in partitions.into_values() {
                Box::pin(authority.adopt_snapshot_graph(rows)).await?;
            }
            Ok((entities, assertions, claims))
        })
        .await
        .expect("historical import");
    let (policy, provider, _) = crate::provider_dispatch::ProviderDispatchContext::new(
        SpaceConfigRepository::new(storage.clone()),
        SPACE,
    )
    .with_credentials(Arc::new(LoopbackCredentials))
    .embedding(ModelOperation::DocumentEmbedding)
    .await
    .expect("approved document embedding");
    (
        Fixture {
            storage,
            provider,
            model: policy.model,
            received,
            entities,
        },
        assertions,
        claims,
    )
}

#[tokio::test]
async fn the_sweep_commits_on_an_imported_space_whose_evidence_is_not_contained() {
    for embedded in [false, true] {
        let (fixture, assertion) = imported_fixture(embedded, 3).await;
        let supports = elephant_storage::source_publication::SourcePublicationRepository::new(
            fixture.storage.clone(),
        )
        .support_for_record(SPACE, &assertion.base.id)
        .await
        .unwrap();
        assert!(
            supports.iter().any(|s| s.historical_unknown.is_some()),
            "{embedded}"
        );
        let result = fixture.maintenance().await;
        assert!(result.is_ok(), "{embedded}: {:?}", result.err());
        assert!(!result.unwrap().semantic_idled, "{embedded}");
        // The imported fact is still there and unchanged.
        assert_eq!(
            AssertionRepository::new(fixture.storage.clone())
                .get(SPACE, &assertion.base.id)
                .await
                .unwrap(),
            Some(assertion.clone())
        );
    }
}

#[tokio::test]
async fn the_sweep_supersedes_an_imported_duplicate_and_keeps_the_imported_claim() {
    for embedded in [false, true] {
        let (fixture, assertions, claims) = imported_graph(embedded, 3, 2, true).await;
        let result = fixture.maintenance().await;
        assert!(result.is_ok(), "{embedded}: {:?}", result.err());
        let result = result.unwrap();
        assert!(!result.semantic_idled, "{embedded}");
        assert_eq!(result.assertions.superseded, 1, "{embedded}");
        let repository = AssertionRepository::new(fixture.storage.clone());
        let mut statuses = Vec::new();
        for assertion in &assertions {
            let stored = repository
                .get(SPACE, &assertion.base.id)
                .await
                .unwrap()
                .expect("an imported fact is never deleted");
            assert_eq!(stored.evidence, assertion.evidence, "{embedded}");
            statuses.push(stored.resolution_status);
        }
        statuses.sort_by_key(|status| format!("{status:?}"));
        assert_eq!(
            statuses,
            vec![ResolutionStatus::Resolved, ResolutionStatus::Superseded],
            "{embedded}"
        );
        // The claim citing an imported fact whose envelope it does not contain
        // is neither retired nor rewritten by any planner.
        assert_eq!(
            RelRepository::new(fixture.storage.clone())
                .get(SPACE, &claims[0].base.id)
                .await
                .unwrap(),
            Some(claims[0].clone()),
            "{embedded}"
        );
        // The superseded row's support was retired by the native write and its
        // evidence stays certified through the import lineage, so the next
        // sweep still commits.
        let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
            fixture.storage.clone(),
            SPACE,
            None,
        )
        .await
        .unwrap();
        for assertion in &assertions {
            let stored = repository
                .get(SPACE, &assertion.base.id)
                .await
                .unwrap()
                .unwrap();
            assert!(
                planning.certified_import(&stored).await.unwrap(),
                "{embedded}"
            );
        }
        let again = fixture.maintenance().await;
        assert!(again.is_ok(), "{embedded}: {:?}", again.err());
        assert_eq!(again.unwrap().assertions.superseded, 0, "{embedded}");
    }
}

#[tokio::test]
async fn an_imported_fact_with_changed_evidence_or_a_widened_envelope_is_not_certified() {
    for embedded in [false, true] {
        let (fixture, assertions, _) = imported_graph(embedded, 2, 1, true).await;
        let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
            fixture.storage.clone(),
            SPACE,
            None,
        )
        .await
        .unwrap();
        let imported = assertions[0].clone();
        assert!(
            planning.certified_import(&imported).await.unwrap(),
            "{embedded}"
        );
        let mut moved = imported.clone();
        moved.evidence.end = 5;
        assert!(
            !planning.certified_import(&moved).await.unwrap(),
            "{embedded}"
        );
        let mut widened = imported.clone();
        widened.base.subjects.clear();
        assert!(
            !planning.certified_import(&widened).await.unwrap(),
            "{embedded}"
        );
        let mut narrowed = imported.clone();
        narrowed
            .base
            .subjects
            .push(Link::new(fixture.entities[1].base.id.clone()));
        assert!(
            planning.certified_import(&narrowed).await.unwrap(),
            "{embedded}"
        );
    }
}

#[tokio::test]
async fn a_wrongly_enveloped_native_fact_in_an_imported_space_still_fails_the_sweep() {
    for embedded in [false, true] {
        let (fixture, _) = imported_fixture(embedded, 2).await;
        // Its own predicate: the registry planner uses it as the contributor.
        fixture.uncontained_assertion_for("fixture_native").await;
        let result = fixture.maintenance().await;
        assert!(is_evidence_refusal(&result), "{embedded}: {result:?}");
    }
}

async fn assert_unreadable(fixture: &Fixture, assertion: &Assertion) {
    let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
        fixture.storage.clone(),
        SPACE,
        None,
    )
    .await
    .unwrap();
    assert!(planning.unreadable_import(assertion).await.unwrap());
}

#[tokio::test]
async fn an_unreadable_imported_fact_is_an_input_the_sweep_does_not_fail_on() {
    for embedded in [false, true] {
        let (fixture, assertions, _) = imported_graph_with(embedded, 3, 1, false, &[0]).await;
        assert_unreadable(&fixture, &assertions[0]).await;
        let result = fixture.maintenance().await;
        assert!(result.is_ok(), "{embedded}: {:?}", result.err());
        assert!(!result.unwrap().semantic_idled, "{embedded}");
        assert_eq!(
            AssertionRepository::new(fixture.storage.clone())
                .get(SPACE, &assertions[0].base.id)
                .await
                .unwrap(),
            Some(assertions[0].clone()),
            "{embedded}: left exactly as imported"
        );
    }
}

#[tokio::test]
async fn an_unreadable_imported_duplicate_is_neither_superseded_nor_the_survivor() {
    for embedded in [false, true] {
        // Both groups share a revision. The two out-of-bounds copies must
        // reach the duplicate check just as the two readable copies do.
        let (fixture, assertions, _) = imported_graph_with(embedded, 3, 4, false, &[0, 1]).await;
        let (unreadable, readable) = assertions.split_at(2);
        assert_eq!(unreadable[0].evidence, unreadable[1].evidence);
        assert_eq!(readable[0].evidence, readable[1].evidence);
        for assertion in unreadable {
            assert_unreadable(&fixture, assertion).await;
        }
        let result = fixture.maintenance().await;
        assert!(result.is_ok(), "{embedded}: {:?}", result.err());
        assert_eq!(result.unwrap().assertions.superseded, 1, "{embedded}");
        let repository = AssertionRepository::new(fixture.storage.clone());
        for assertion in unreadable {
            assert_eq!(
                repository.get(SPACE, &assertion.base.id).await.unwrap(),
                Some(assertion.clone()),
                "{embedded}: both unreadable duplicates are untouched"
            );
        }
        let mut statuses = Vec::new();
        for assertion in readable {
            statuses.push(
                repository
                    .get(SPACE, &assertion.base.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .resolution_status,
            );
        }
        statuses.sort_by_key(|status| format!("{status:?}"));
        assert_eq!(
            statuses,
            vec![ResolutionStatus::Resolved, ResolutionStatus::Superseded],
            "{embedded}: the readable duplicates dedupe among themselves"
        );
    }
}

#[tokio::test]
async fn a_rewrite_of_an_unreadable_imported_fact_is_not_certified() {
    for embedded in [false, true] {
        let (fixture, assertions, _) = imported_graph_with(embedded, 2, 1, false, &[0]).await;
        assert_unreadable(&fixture, &assertions[0]).await;
        let planning = crate::maintenance_commit::PlanningTruthMaintenanceStorage::new(
            fixture.storage.clone(),
            SPACE,
            None,
        )
        .await
        .unwrap();
        assert!(
            planning.certified_import(&assertions[0]).await.unwrap(),
            "{embedded}"
        );
        let mut superseded = assertions[0].clone();
        superseded.resolution_status = ResolutionStatus::Superseded;
        assert_eq!(
            planning.import_certification(&superseded).await.unwrap(),
            crate::maintenance_commit::ImportCertification::StoredRowUnreadable,
            "{embedded}"
        );
        assert!(
            !planning.certified_import(&superseded).await.unwrap(),
            "{embedded}"
        );
    }
}

/// A concurrent commit landing between a phase's planning and its commit
/// (live ingest moves the space's canonical epoch every few minutes) makes
/// that phase re-plan and commit, not the whole sweep fail for the cycle.
#[tokio::test]
async fn a_phase_that_loses_its_commit_to_a_concurrent_one_is_replanned_and_commits() {
    for embedded in [false, true] {
        let (fixture, assertions, _) = imported_graph(embedded, 3, 2, false).await;
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
        let storage = fixture.storage.clone();
        let seen = calls.clone();
        let hook = super::control::PhaseCommitHook(std::sync::Arc::new(move |phase| {
            let storage = storage.clone();
            let seen = seen.clone();
            Box::pin(async move {
                let first = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(phase);
                    seen.iter().filter(|name| **name == phase).count() == 1
                };
                // The first attempt of every committing phase loses to a
                // concurrent commit in the space.
                if first {
                    rotate_epochs(&storage).await;
                }
            })
        }));
        let control = MaintenanceControl {
            before_phase_commit: Some(hook),
            ..MaintenanceControl::default()
        };
        let result = fixture
            .controlled(fixture.provider.as_ref(), &control)
            .await
            .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        assert_eq!(result.assertions.superseded, 1, "{embedded}");
        let calls = calls.lock().unwrap().clone();
        assert_eq!(
            calls.iter().filter(|name| **name == "assertions").count(),
            2,
            "{embedded}: {calls:?}"
        );
        let mut statuses = Vec::new();
        for assertion in &assertions {
            statuses.push(
                AssertionRepository::new(fixture.storage.clone())
                    .get(SPACE, &assertion.base.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .resolution_status,
            );
        }
        statuses.sort_by_key(|status| format!("{status:?}"));
        assert_eq!(
            statuses,
            vec![ResolutionStatus::Resolved, ResolutionStatus::Superseded],
            "{embedded}"
        );
    }
}

#[test]
fn only_a_lost_commit_race_is_replanned() {
    use super::lost_to_concurrent_commit;
    use elephant_storage::StorageError;
    let storage = |error| crate::PipelineError::StorageError(error);
    assert!(lost_to_concurrent_commit(&storage(StorageError::Conflict(
        "canonical_inputs_changed".into()
    ))));
    assert!(lost_to_concurrent_commit(&storage(StorageError::QueryError(
        "The query was not executed due to a failed transaction. Failed to commit transaction due to a read or write conflict. This transaction can be retried".into()
    ))));
    for refused in [
        StorageError::Conflict("canonical_support_content_changed".into()),
        StorageError::Conflict("maintenance_source_changed".into()),
        StorageError::QueryError(
            "The query was not executed because it exceeded the timeout".into(),
        ),
    ] {
        assert!(!lost_to_concurrent_commit(&storage(refused)));
    }
    assert!(!lost_to_concurrent_commit(
        &crate::PipelineError::InvalidState(super::control::EVIDENCE_AUTHORIZATION_CHANGED.into())
    ));
}
