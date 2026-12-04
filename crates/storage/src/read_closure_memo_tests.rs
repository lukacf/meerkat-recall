//! Closure-memo controls over a real snapshot adoption: many event roots share
//! one typed closure. The memoized read must return exactly what the
//! unmemoized read returns (items, truncation, errors and observations), verify
//! each shared node once per request and caller scope, retain failures, and
//! never carry a verdict into another request. Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::large_futures,
    clippy::significant_drop_tightening
)]
use super::*;
use crate::canonical_commit::CanonicalRecord;
use crate::historical_adoption::{
    HistoricalAdoptionInput, HistoricalAdoptionRepository, HistoricalSnapshotGraphGroup,
    HistoricalSnapshotGraphRow,
};
use crate::read_closure_memo::Stats;
use crate::{StorageConfig, StorageResult};
use chrono::Utc;
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{SourceType, SpaceConfig};
use elephant_types::{Link, RecordId};
use std::future::Future;
use std::pin::Pin;

pub(super) const SPACE: &str = "history-test";
pub(super) const ROOTS: usize = 6;

pub(super) fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub(super) fn canonical_hash(value: &serde_json::Value) -> String {
    digest(&serde_json::to_vec(&crate::canonical_commit::canonical_json(value.clone())).unwrap())
}

/// The SurrealDB schema the historical fixtures need.
pub(super) async fn apply_fixture_schema(exclusive: &StorageClient) -> crate::StorageResult<()> {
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
        include_str!("../../migrations/sql/047_historical_node_revision_lookup.surql"),
        include_str!("../../migrations/sql/048_historical_coverage_visibility.surql"),
    ] {
        exclusive.query_checked(sql).await?;
    }
    Ok(())
}

pub(super) fn config() -> SpaceConfig {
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
                ModelOperation::ReindexEmbedding,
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
            completed_embedding_reindex: None,
        }),
    }
}

pub(super) fn assertion(
    subject: &Entity,
    object: &Entity,
    key: &str,
    revision: &RecordId,
) -> Assertion {
    let base = BaseFields::new(
        RecordId::new_v4(TableName::Assertion),
        SPACE.into(),
        "original-agent".into(),
    );
    let mut json = serde_json::to_value(&base).unwrap();
    json.as_object_mut().unwrap().extend(
        serde_json::json!({
            "subject_text": "Shared subject", "predicate_raw": "remembered",
            "object_text": "Shared statement",
            "evidence": {"revision": revision, "start": 0, "end": 0, "quote_hash": ""},
            "subject_entity": subject.base.id, "object_entity": object.base.id,
            "asserted_at": Utc::now(), "observed_at": Utc::now(), "assertion_key": key
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    serde_json::from_value(json).unwrap()
}

pub(super) fn entity(name: &str) -> Entity {
    Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            SPACE.into(),
            "original-agent".into(),
        ),
        EntityType::new("person"),
        name.into(),
    )
}

fn event(title: &str, assertion: &Assertion) -> Event {
    Event::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Event),
            SPACE.into(),
            "agent".into(),
        ),
        title,
        vec![Link::new(assertion.base.id.clone())],
        vec![],
    )
    .unwrap()
}

/// `shared` events reach one shared assertion and its entities. `dependent`
/// events reach a second assertion whose subject cites a plain manual source:
/// that subject verifies only while the source is authorized, and the source
/// is consulted inside the node's own verification.
pub(super) struct Fixture {
    pub(super) storage: StorageClient,
    _directory: tempfile::TempDir,
    pub(super) shared: Vec<Event>,
    pub(super) dependent: Vec<Event>,
    pub(super) manual: Source,
    pub(super) subject: Entity,
}

pub(super) async fn fixture(embedded: bool) -> Fixture {
    fixture_with(embedded, false).await
}

/// [`fixture`] whose imported assertions are extracted (a work run), so their
/// empty spans are admitted only through the snapshot proof, not as manual.
pub(super) async fn fixture_with(embedded: bool, derived: bool) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            database: format!("closure_memo_{}", uuid::Uuid::new_v4().simple()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    let snapshot = "b".repeat(64);
    let (shared, dependent, manual, subject) = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                apply_fixture_schema(&exclusive).await?;
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, config())
                .await?;
            let subject = entity("Shared subject");
            let object = entity("Shared object");
            let manual = Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    SPACE.into(),
                    "original".into(),
                ),
                SourceType::Manual,
                "original".into(),
            );
            let mut cited = entity("Cited subject");
            cited.base.provenance.sources = vec![manual.base.id.clone()];
            // Empty spans cite a readable, current revision; an absent one refuses.
            let text = "Shared statement";
            let doc = crate::DocRepository::new(exclusive.clone())
                .create(elephant_types::records::Doc {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::Doc),
                        SPACE.into(),
                        "original".into(),
                    ),
                    title: "Shared".into(),
                    text: text.into(),
                    sidecar_text: None,
                    source: None,
                    media_attachments: vec![],
                    rendition_key: "shared".into(),
                    metadata: serde_json::json!({}),
                })
                .await?;
            let revision = crate::DocRevisionRepository::new(exclusive.clone())
                .create(elephant_types::records::doc_revision::DocRevision {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::DocRevision),
                        SPACE.into(),
                        "original".into(),
                    ),
                    doc: Link::new(doc.base.id.clone()),
                    text: text.into(),
                    text_hash: digest(text.as_bytes()),
                    renderer: elephant_types::records::doc_revision::RendererMetadata {
                        name: "original".into(),
                        version: "1".into(),
                        config_hash: None,
                    },
                    manifest: None,
                    supersedes: None,
                    status: elephant_types::records::doc_revision::RevisionStatus::Active,
                    rendered_at: Utc::now(),
                })
                .await?;
            let mut shared_assertion = assertion(&subject, &object, "shared", &revision.base.id);
            let mut cited_assertion = assertion(&cited, &object, "cited", &revision.base.id);
            if derived {
                for row in [&mut shared_assertion, &mut cited_assertion] {
                    row.base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
                }
            }
            let shared: Vec<_> = (0..ROOTS)
                .map(|n| event(&format!("Shared {n}"), &shared_assertion))
                .collect();
            let dependent: Vec<_> = (0..ROOTS)
                .map(|n| event(&format!("Dependent {n}"), &cited_assertion))
                .collect();
            let entities = crate::EntityRepository::new(exclusive.clone());
            for row in [&subject, &object, &cited] {
                entities.create(row.clone()).await?;
            }
            SourceRepository::new(exclusive.clone())
                .create(manual.clone())
                .await?;
            for row in [&shared_assertion, &cited_assertion] {
                AssertionRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            for row in shared.iter().chain(&dependent) {
                crate::EventRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            // Snapshot rows are source-less; the cited subject is a reference only.
            let records: Vec<CanonicalRecord> = [subject.clone(), object.clone()]
                .into_iter()
                .map(|row| CanonicalRecord::Entity(Box::new(row)))
                .chain(
                    [shared_assertion.clone(), cited_assertion.clone()]
                        .into_iter()
                        .map(|row| CanonicalRecord::Assertion(Box::new(row))),
                )
                .chain(
                    shared
                        .iter()
                        .chain(&dependent)
                        .map(|row| CanonicalRecord::Event(Box::new(row.clone()))),
                )
                .collect();
            let rows: Vec<_> = records
                .iter()
                .map(|record| {
                    let mut original = serde_json::to_value(record).unwrap()["record"].clone();
                    original["space_id"] = "default".into();
                    HistoricalSnapshotGraphRow {
                        record: record.clone(),
                        original_row_sha256: canonical_hash(&original),
                        original_row: original,
                    }
                })
                .collect();
            let group = HistoricalSnapshotGraphGroup::from_rows(
                rows.iter()
                    .map(|row| {
                        (
                            row.record.base().id.clone(),
                            row.original_row_sha256.clone(),
                        )
                    })
                    .collect(),
            )?;
            let authority = HistoricalAdoptionRepository::new(exclusive.clone())
                .prepare_authority(HistoricalAdoptionInput {
                    source_space_id: "default".into(),
                    space_id: SPACE.into(),
                    snapshot_sha256: snapshot,
                    idmap_sha256: "c".repeat(64),
                    documents_sha256: digest(b""),
                    groups_sha256: digest(b""),
                    plan_id: "d".repeat(64),
                    groups: vec![],
                    snapshot_groups: vec![group],
                    quote_conversion: None,
                })?;
            Box::pin(authority.adopt_snapshot_graph(rows)).await?;
            Ok((shared, dependent, manual, subject))
        })
        .await
        .unwrap();
    Fixture {
        storage,
        _directory: directory,
        shared,
        dependent,
        manual,
        subject,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Memo {
    /// No caller scope: the pre-memo read path.
    Unscoped,
    /// A caller scope over a memo that retains nothing (counts verifications).
    Counting,
    /// A caller scope over the request memo.
    Scoped,
}

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    items: Vec<String>,
    truncated: bool,
    observed: String,
}

#[derive(Debug)]
struct Run {
    outcome: Result<Outcome, String>,
    stats: Stats,
    /// Roots projected before the read stopped.
    projected: u64,
}

type Edit<'a> = Option<&'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Sync)>;

pub(super) fn observed(reader: &ReadEligibility) -> String {
    format!(
        "{:?}|{:?}|{:?}|{:?}",
        reader.observed_snapshot_epochs.lock().unwrap(),
        reader.observed_heads.lock().unwrap(),
        reader.observed_sources.lock().unwrap(),
        reader.observed_source_rows.lock().unwrap(),
    )
}

/// One fenced read shaped like `filter_first`: project roots in order until
/// `wanted + 1` are visible, then check the batch; `edit` runs after the
/// first root.
async fn run(
    storage: &StorageClient,
    roots: &[Event],
    authorize: &ReadAuthorization<'_>,
    memo: Memo,
    wanted: usize,
    edit: Edit<'_>,
) -> Run {
    let stats = Arc::new(Mutex::new((Stats::default(), 0)));
    let captured = stats.clone();
    let fenced = with_read_fence(storage.clone(), async move {
        let reader = match memo {
            Memo::Counting => ReadEligibility::without_closure_memo(storage.clone()),
            Memo::Unscoped | Memo::Scoped => ReadEligibility::new(storage.clone()),
        };
        let reader = if memo == Memo::Unscoped {
            reader
        } else {
            reader.with_closure_scope("fixture-scope")
        };
        let read = async {
            let mut items = Vec::new();
            for (index, root) in roots.iter().enumerate() {
                if items.len() > wanted {
                    break;
                }
                captured.lock().unwrap().1 += 1;
                if let Some(visible) = reader.project_in_batch(root.clone(), authorize).await? {
                    items.push(visible.base.id.to_string());
                }
                if index == 0 {
                    if let Some(edit) = edit {
                        edit().await;
                    }
                }
            }
            reader.verify_current().await?;
            let truncated = items.len() > wanted;
            items.truncate(wanted);
            StorageResult::Ok(Outcome {
                items,
                truncated,
                observed: observed(&reader),
            })
        }
        .await;
        captured.lock().unwrap().0 = reader.closure_memo_stats();
        read
    })
    .await;
    let (stats, projected) = *stats.lock().unwrap();
    Run {
        outcome: fenced
            .and_then(|read| read)
            .map_err(|error| error.to_string()),
        stats,
        projected,
    }
}

pub(super) fn allow_all(_: &BaseFields) -> bool {
    true
}

/// Verifications of one root alone, in its own request.
async fn single_root(
    storage: &StorageClient,
    root: &Event,
    authorize: &ReadAuthorization<'_>,
    memo: Memo,
) -> u64 {
    run(
        storage,
        std::slice::from_ref(root),
        authorize,
        memo,
        usize::MAX - 1,
        None,
    )
    .await
    .stats
    .verified
}

#[tokio::test]
async fn memoized_reads_equal_unmemoized_reads_and_verify_shared_nodes_once() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let manual = f.manual.base.id.clone();
        let subject = f.subject.base.id.clone();
        let deny_manual = move |base: &BaseFields| base.id != manual;
        let deny_subject = move |base: &BaseFields| base.id != subject;
        let mixed: Vec<Event> = f
            .shared
            .iter()
            .zip(&f.dependent)
            .flat_map(|(a, b)| [a.clone(), b.clone()])
            .collect();
        let authorizations: [(&str, &ReadAuthorization<'_>); 3] = [
            ("allow", &allow_all),
            ("deny-manual", &deny_manual),
            ("deny-subject", &deny_subject),
        ];
        for (label, authorize) in authorizations {
            for (roots, name) in [
                (&f.shared, "shared"),
                (&f.dependent, "dependent"),
                (&mixed, "mixed"),
            ] {
                for wanted in [usize::MAX - 1, 3, 1] {
                    let plain =
                        run(&f.storage, roots, authorize, Memo::Unscoped, wanted, None).await;
                    let counting =
                        run(&f.storage, roots, authorize, Memo::Counting, wanted, None).await;
                    let memo = run(&f.storage, roots, authorize, Memo::Scoped, wanted, None).await;
                    let case = format!("{embedded} {label} {name} {wanted}");
                    assert!(plain.outcome.is_ok(), "{case}: {plain:?}");
                    assert_eq!(memo.outcome, plain.outcome, "{case}");
                    assert_eq!(counting.outcome, plain.outcome, "{case}");
                    assert_eq!(
                        plain.stats,
                        Stats::default(),
                        "{case}: unscoped never consults"
                    );
                    assert_eq!(counting.stats.reused, 0, "{case}");
                    // Every root verifies its own node; everything else it
                    // reaches was verified (or failed) once before.
                    let projected = memo.projected;
                    assert_eq!(projected, plain.projected, "{case}");
                    if name != "mixed" && projected > 1 {
                        let first =
                            single_root(&f.storage, &roots[0], authorize, Memo::Scoped).await;
                        let unshared =
                            single_root(&f.storage, &roots[0], authorize, Memo::Counting).await;
                        assert_eq!(memo.stats.verified, first + projected - 1, "{case}");
                        assert_eq!(counting.stats.verified, unshared * projected, "{case}");
                        assert!(memo.stats.reused >= (first - 1) * (projected - 1), "{case}");
                    }
                    assert!(memo.stats.verified <= counting.stats.verified, "{case}");
                }
            }
            // Visibility of the fixture itself, so equivalence is not vacuous.
            let expected = |roots: &[Event], visible: bool| {
                let items: Vec<_> = if visible {
                    roots.iter().map(|row| row.base.id.to_string()).collect()
                } else {
                    vec![]
                };
                items
            };
            let shared = run(&f.storage, &f.shared, authorize, Memo::Scoped, ROOTS, None).await;
            let dependent = run(
                &f.storage,
                &f.dependent,
                authorize,
                Memo::Scoped,
                ROOTS,
                None,
            )
            .await;
            assert_eq!(
                shared.outcome.unwrap().items,
                expected(&f.shared, label != "deny-subject"),
                "{embedded} {label}"
            );
            assert_eq!(
                dependent.outcome.unwrap().items,
                expected(&f.dependent, label != "deny-manual"),
                "{embedded} {label}"
            );
        }
    }
}

#[tokio::test]
async fn memoized_reads_keep_every_observation_for_the_final_fence() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        // The manual source is observed only inside the cited subject's node
        // verification, which later roots reuse. Changing it after the first
        // root must still fail the response fence, exactly as without a memo.
        let edit = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {
                let mut changed = SourceRepository::new(f.storage.clone())
                    .get(SPACE, &f.manual.base.id)
                    .await
                    .unwrap()
                    .unwrap();
                changed.base.updated_at = Utc::now();
                SourceRepository::new(f.storage.clone())
                    .update(SPACE, &f.manual.base.id.clone(), changed)
                    .await
                    .unwrap();
            })
        };
        let plain = run(
            &f.storage,
            &f.dependent,
            &allow_all,
            Memo::Unscoped,
            ROOTS,
            Some(&edit),
        )
        .await;
        let memo = run(
            &f.storage,
            &f.dependent,
            &allow_all,
            Memo::Scoped,
            ROOTS,
            Some(&edit),
        )
        .await;
        assert!(plain.outcome.is_err(), "{embedded}: {plain:?}");
        assert_eq!(memo.outcome, plain.outcome, "{embedded}");
    }
}

#[tokio::test]
async fn failed_nodes_are_retained_as_failures() {
    let f = fixture(true).await;
    let manual = f.manual.base.id.clone();
    let deny_manual = move |base: &BaseFields| base.id != manual;
    let first = single_root(&f.storage, &f.dependent[0], &deny_manual, Memo::Scoped).await;
    let all = run(
        &f.storage,
        &f.dependent,
        &deny_manual,
        Memo::Scoped,
        ROOTS,
        None,
    )
    .await;
    assert_eq!(all.outcome.unwrap().items, Vec::<String>::new());
    // The cited subject fails once; every later root reuses the failure and
    // stops there, verifying only its own node.
    assert_eq!(all.stats.verified, first + ROOTS as u64 - 1);
}

#[tokio::test]
async fn verdicts_stay_within_one_caller_scope_and_one_authorization() {
    let f = fixture(true).await;
    let first = single_root(&f.storage, &f.shared[0], &allow_all, Memo::Scoped).await;
    let once = first + ROOTS as u64 - 1;
    let stats = with_read_fence(f.storage.clone(), async {
        let reader = ReadEligibility::new(f.storage.clone());
        for scope in ["scope-a", "scope-b"] {
            let scoped = reader.with_closure_scope(scope);
            for root in &f.shared {
                assert!(scoped
                    .project_in_batch(root.clone(), &allow_all)
                    .await
                    .unwrap()
                    .is_some());
            }
        }
        reader.verify_current().await.unwrap();
        reader.closure_memo_stats()
    })
    .await
    .unwrap();
    // The second scope verifies everything again: no verdict crosses scopes.
    assert_eq!(stats.verified, 2 * once);

    // Same scope, an authorization that decides a consulted dependency the
    // other way: the verdict is not reused, and the read stays closed.
    let manual = f.manual.base.id.clone();
    let deny_manual = move |base: &BaseFields| base.id != manual;
    let stats = with_read_fence(f.storage.clone(), async {
        let reader = ReadEligibility::new(f.storage.clone()).with_closure_scope("scope-a");
        assert!(reader
            .project_in_batch(f.dependent[0].clone(), &allow_all)
            .await
            .unwrap()
            .is_some());
        assert!(reader
            .project_in_batch(f.dependent[1].clone(), &deny_manual)
            .await
            .unwrap()
            .is_none());
        reader.verify_current().await.unwrap();
        reader.closure_memo_stats()
    })
    .await
    .unwrap();
    assert!(stats.replay_misses >= 1, "{stats:?}");
}

#[tokio::test]
async fn verdicts_never_cross_requests() {
    let f = fixture(true).await;
    let first = run(&f.storage, &f.shared, &allow_all, Memo::Scoped, ROOTS, None).await;
    let second = run(&f.storage, &f.shared, &allow_all, Memo::Scoped, ROOTS, None).await;
    assert_eq!(first.outcome, second.outcome);
    // The second request starts from nothing and verifies the same nodes.
    assert_eq!(second.stats, first.stats);
    assert!(first.stats.verified > 0 && first.stats.reused > 0);
    // Readers outside a request scope never share a memo either.
    let a = ReadEligibility::new(f.storage.clone()).with_closure_scope("scope-a");
    let b = ReadEligibility::new(f.storage.clone()).with_closure_scope("scope-a");
    assert!(!Arc::ptr_eq(&a.closure_memo, &b.closure_memo));
    assert!(a
        .project_in_batch(f.shared[0].clone(), &allow_all)
        .await
        .unwrap()
        .is_some());
    assert!(b
        .project_in_batch(f.shared[0].clone(), &allow_all)
        .await
        .unwrap()
        .is_some());
    assert_eq!(a.closure_memo_stats(), b.closure_memo_stats());
}
