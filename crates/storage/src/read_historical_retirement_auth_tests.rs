//! An imported snapshot-graph record is read through its snapshot closure,
//! which authorizes every dependency it reaches (endpoints, subjects,
//! transitively) and registers the canonical epoch the final fence rechecks.
//! A native rewrite that retires the historical support (a fact correction,
//! an automatic duplicate merge) must not widen who can read the record or
//! escape that fence. Each control runs once per backend.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::large_futures,
    clippy::significant_drop_tightening
)]
use super::closure_memo_tests::{allow_all, fixture, SPACE};
use super::*;
use crate::canonical_commit::{
    CanonicalCommit, CanonicalEffect, CanonicalPlan, CanonicalRecord, CanonicalRepository,
};
use crate::historical_adoption::{
    HistoricalAdoptionInput, HistoricalAdoptionRepository, HistoricalSnapshotGraphGroup,
    HistoricalSnapshotGraphRow,
};
use crate::source_publication::SourcePublicationRepository;
use crate::StorageConfig;
use chrono::Utc;
use elephant_types::records::entity::EntityType;
use elephant_types::records::rel::{ClaimStatus, EvidenceRef, TimeBasis};
use elephant_types::{Link, RecordId};

async fn supports_of(storage: &StorageClient, id: &RecordId) -> Vec<SourceEffectSupport> {
    let all: Vec<SourceEffectSupport> = SourcePublicationRepository::new(storage.clone())
        .list_controls("source_effect_support", Some(SPACE))
        .await
        .unwrap();
    all.into_iter().filter(|s| &s.record_id == id).collect()
}

async fn commit(
    storage: &StorageClient,
    effects: Vec<(CanonicalRecord, CanonicalRecord)>,
    key: &str,
) {
    let repository = CanonicalRepository::new(storage.clone());
    repository
        .commit(CanonicalCommit {
            space_id: SPACE.into(),
            commit_id: key.into(),
            input_fingerprint: key.into(),
            replay_output: None,
            publication: None,
            maintenance: None,
            finalization: None,
            plan: CanonicalPlan {
                observed_epoch: repository.epoch(SPACE).await.unwrap(),
                dependencies: vec![],
                extension_effects: vec![],
                outbox: vec![],
                effects: effects
                    .into_iter()
                    .map(|(before, after)| CanonicalEffect {
                        before: Some(before),
                        after: Some(after),
                    })
                    .collect(),
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
}

async fn readable<T: CurrentRead + Clone>(
    storage: &StorageClient,
    row: &T,
    authorize: &ReadAuthorization<'_>,
) -> Option<T> {
    with_read_fence(
        storage.clone(),
        Box::pin(async {
            ReadEligibility::new(storage.clone())
                .project_in_batch(row.clone(), authorize)
                .await
                .unwrap()
        }),
    )
    .await
    .unwrap()
}

/// A caller whose policy admits nothing above `level`.
fn below(level: i32) -> impl Fn(&BaseFields) -> bool + Send + Sync {
    move |base: &BaseFields| base.security.level < level
}

async fn corrected_fact_keeps_its_entity_authorization(embedded: bool) {
    {
        let f = fixture(embedded).await;
        let id = f.shared[0].assertion_refs[0].id().clone();
        let fact = crate::AssertionRepository::new(f.storage.clone())
            .get(SPACE, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fact.subject_entity.as_ref().map(Link::id),
            Some(&f.subject.base.id)
        );
        let subject = f.subject.base.id.clone();
        let denied = move |base: &BaseFields| base.id != subject;
        assert_eq!(
            readable(&f.storage, &fact, &allow_all).await,
            Some(fact.clone())
        );
        assert_eq!(
            readable(&f.storage, &fact, &denied).await,
            None,
            "{embedded}"
        );
        let mut corrected = fact.clone();
        corrected.object_text = Some("Corrected statement".into());
        commit(
            &f.storage,
            vec![(
                CanonicalRecord::Assertion(Box::new(fact.clone())),
                CanonicalRecord::Assertion(Box::new(corrected.clone())),
            )],
            "correct-imported-fact",
        )
        .await;
        let after = supports_of(&f.storage, &id).await;
        assert!(!after.is_empty());
        assert!(after
            .iter()
            .all(|s| s.historical_unknown.is_none() && s.historical_origin.is_some()));
        // Retired: the authorized caller reads the correction, the caller denied
        // the subject Entity still does not.
        assert_eq!(
            readable(&f.storage, &corrected, &allow_all).await,
            Some(corrected.clone())
        );
        assert_eq!(
            readable(&f.storage, &corrected, &denied).await,
            None,
            "{embedded}"
        );
        // A later tightening of the subject applies to the retired record.
        assert_eq!(
            readable(&f.storage, &corrected, &below(7)).await,
            Some(corrected.clone())
        );
        let mut tightened = f.subject.clone();
        tightened.base.security.level = 7;
        commit(
            &f.storage,
            vec![(
                CanonicalRecord::Entity(Box::new(f.subject.clone())),
                CanonicalRecord::Entity(Box::new(tightened)),
            )],
            "tighten-subject",
        )
        .await;
        assert_eq!(
            readable(&f.storage, &corrected, &below(7)).await,
            None,
            "{embedded}"
        );
        assert_eq!(
            readable(&f.storage, &corrected, &allow_all).await,
            Some(corrected.clone())
        );
    }
}

fn entity(name: &str) -> Entity {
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

fn quoted(revision: &RecordId, text: &str, start: u32, end: u32, key: &str) -> Assertion {
    let base = BaseFields::new(
        RecordId::new_v4(TableName::Assertion),
        SPACE.into(),
        "original-agent".into(),
    );
    let mut json = serde_json::to_value(&base).unwrap();
    json.as_object_mut().unwrap().extend(
        serde_json::json!({
            "subject_text": "Alpha", "predicate_raw": "related_to", "object_text": "Beta",
            "evidence": {"revision": revision, "start": start, "end": end,
                "quote_hash": hex::encode(Sha256::digest(&text.as_bytes()[start as usize..end as usize]))},
            "asserted_at": Utc::now(), "observed_at": Utc::now(), "assertion_key": key
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    serde_json::from_value(json).unwrap()
}

fn relationship(subject: &Entity, object: &Entity, evidence: &Assertion) -> Rel {
    Rel {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Rel),
            SPACE.into(),
            "original-agent".into(),
        ),
        subject: Link::new(subject.base.id.clone()),
        object: Link::new(object.base.id.clone()),
        rel_type: "related_to".into(),
        status: ClaimStatus::Approved,
        confidence: 0.9,
        validity_window: None,
        evidence: vec![EvidenceRef {
            assertion: Link::new(evidence.base.id.clone()),
            span: evidence.evidence.clone(),
            time_basis: TimeBasis::ObservedAt,
            time_value: evidence.observed_at,
        }],
        temporal_audit: None,
    }
}

struct Duplicates {
    storage: StorageClient,
    _directory: tempfile::TempDir,
    subject: Entity,
    object: Entity,
    winner: Rel,
    loser: Rel,
    /// A reference-only Entity the subject endpoint lists in its subjects.
    transitive: Option<Entity>,
    revision: RecordId,
}

const TEXT: &str = "Alpha relates to Beta";

/// A snapshot adoption of two duplicate relationships (same endpoints, type
/// and window) whose evidence assertions are readable and do not reference
/// either endpoint.
async fn duplicates(embedded: bool, transitive: bool) -> Duplicates {
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            database: format!("retirement_auth_{}", uuid::Uuid::new_v4().simple()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    let snapshot = "b".repeat(64);
    let (subject, object, winner, loser, dependency, revision) = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                for sql in [
                    include_str!("../../migrations/sql/031_source_publication.surql"),
                    include_str!("../../migrations/sql/033_space_processing.surql"),
                    include_str!("../../migrations/sql/034_storage_durability.surql"),
                    include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
                    include_str!(
                        "../../migrations/sql/037_source_publication_manifest_history.surql"
                    ),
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
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, super::closure_memo_tests::config())
                .await?;
            let mut subject = entity("Endpoint subject");
            let object = entity("Endpoint object");
            let dependency = transitive.then(|| entity("Transitive subject"));
            if let Some(dependency) = &dependency {
                subject.base.subjects = vec![Link::new(dependency.base.id.clone())];
            }
            let text = TEXT;
            let doc = crate::DocRepository::new(exclusive.clone())
                .create(elephant_types::records::Doc {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::Doc),
                        SPACE.into(),
                        "original".into(),
                    ),
                    title: "Relations".into(),
                    text: text.into(),
                    sidecar_text: None,
                    source: None,
                    media_attachments: vec![],
                    rendition_key: "relations".into(),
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
                    text_hash: hex::encode(Sha256::digest(text.as_bytes())),
                    renderer: elephant_types::records::doc_revision::RendererMetadata {
                        name: "original".into(),
                        version: "1".into(),
                        config_hash: None,
                    },
                    manifest: None,
                    supersedes: None,
                    status: RevisionStatus::Active,
                    rendered_at: Utc::now(),
                })
                .await?;
            let first = quoted(&revision.base.id, text, 0, 5, "first");
            let second = quoted(&revision.base.id, text, 17, 21, "second");
            let winner = relationship(&subject, &object, &first);
            let loser = relationship(&subject, &object, &second);
            let entities = crate::EntityRepository::new(exclusive.clone());
            for row in [&subject, &object].into_iter().chain(dependency.as_ref()) {
                entities.create(row.clone()).await?;
            }
            for row in [&first, &second] {
                AssertionRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            for row in [&winner, &loser] {
                crate::RelRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            // With a transitive dependency the subject endpoint (and the Entity
            // it lists) are reference-only dependencies, not snapshot rows.
            let records: Vec<CanonicalRecord> = (!transitive)
                .then(|| CanonicalRecord::Entity(Box::new(subject.clone())))
                .into_iter()
                .chain([
                    CanonicalRecord::Entity(Box::new(object.clone())),
                    CanonicalRecord::Assertion(Box::new(first.clone())),
                    CanonicalRecord::Assertion(Box::new(second.clone())),
                    CanonicalRecord::Rel(Box::new(winner.clone())),
                    CanonicalRecord::Rel(Box::new(loser.clone())),
                ])
                .collect();
            let rows: Vec<_> = records
                .iter()
                .map(|record| {
                    let mut original = serde_json::to_value(record).unwrap()["record"].clone();
                    original["space_id"] = "default".into();
                    HistoricalSnapshotGraphRow {
                        record: record.clone(),
                        original_row_sha256: hex::encode(Sha256::digest(
                            serde_json::to_vec(&crate::canonical_commit::canonical_json(
                                original.clone(),
                            ))
                            .unwrap(),
                        )),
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
            let digest = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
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
            Ok((subject, object, winner, loser, dependency, revision.base.id))
        })
        .await
        .unwrap();
    Duplicates {
        storage,
        _directory: directory,
        subject,
        object,
        winner,
        loser,
        transitive: dependency,
        revision,
    }
}

async fn merged_relationship_keeps_its_endpoint_authorization(embedded: bool) {
    {
        let d = duplicates(embedded, false).await;
        let subject = d.subject.base.id.clone();
        let denied = move |base: &BaseFields| base.id != subject;
        // Before: the snapshot closure authorizes both endpoints.
        assert_eq!(
            readable(&d.storage, &d.winner, &allow_all).await,
            Some(d.winner.clone()),
            "{embedded}"
        );
        assert_eq!(
            readable(&d.storage, &d.winner, &denied).await,
            None,
            "{embedded}"
        );
        // The duplicate merge: the winner takes both evidence entries (a real
        // content change), the duplicate is tombstoned, and the commit retires
        // their historical supports.
        let merged = merge(&d, None).await;
        // The fully authorized caller reads the merged relationship; the caller
        // denied an endpoint still does not.
        assert_eq!(
            readable(&d.storage, &merged, &allow_all).await,
            Some(merged.clone()),
            "{embedded}"
        );
        assert_eq!(
            readable(&d.storage, &merged, &denied).await,
            None,
            "{embedded}"
        );
        // Tightening the other endpoint after the merge applies too.
        assert_eq!(
            readable(&d.storage, &merged, &below(7)).await,
            Some(merged.clone())
        );
        let mut tightened = d.object.clone();
        tightened.base.security.level = 7;
        commit(
            &d.storage,
            vec![(
                CanonicalRecord::Entity(Box::new(d.object.clone())),
                CanonicalRecord::Entity(Box::new(tightened)),
            )],
            "tighten-object",
        )
        .await;
        assert_eq!(
            readable(&d.storage, &merged, &below(7)).await,
            None,
            "{embedded}"
        );
    }
}

fn evidence_ref(assertion: &Assertion) -> EvidenceRef {
    EvidenceRef {
        assertion: Link::new(assertion.base.id.clone()),
        span: assertion.evidence.clone(),
        time_basis: TimeBasis::ObservedAt,
        time_value: assertion.observed_at,
    }
}

/// The duplicate merge: the winner takes both evidence entries (or exactly
/// `evidence` when given: a real content change either way), the duplicate is
/// tombstoned, and the commit retires both rows' historical supports.
async fn merge(d: &Duplicates, evidence: Option<Vec<EvidenceRef>>) -> Rel {
    let mut merged = d.winner.clone();
    match evidence {
        Some(evidence) => merged.evidence = evidence,
        None => merged.evidence.extend(d.loser.evidence.iter().cloned()),
    }
    let mut tombstone = d.loser.clone();
    tombstone.base.deleted_at = Some(Utc::now());
    commit(
        &d.storage,
        vec![
            (
                CanonicalRecord::Rel(Box::new(d.winner.clone())),
                CanonicalRecord::Rel(Box::new(merged.clone())),
            ),
            (
                CanonicalRecord::Rel(Box::new(d.loser.clone())),
                CanonicalRecord::Rel(Box::new(tombstone)),
            ),
        ],
        "merge-duplicate-relationships",
    )
    .await;
    for id in [&merged.base.id, &d.loser.base.id] {
        let supports = supports_of(&d.storage, id).await;
        assert!(!supports.is_empty());
        assert!(supports
            .iter()
            .all(|s| s.historical_unknown.is_none() && s.historical_origin.is_some()));
    }
    merged
}

async fn transitive_dependency_keeps_its_authorization(embedded: bool) {
    let d = duplicates(embedded, true).await;
    let dependency = d.transitive.as_ref().unwrap().base.id.clone();
    let denied = move |base: &BaseFields| base.id != dependency;
    // The endpoint is allowed; the Entity it lists in its subjects is not.
    assert_eq!(
        readable(&d.storage, &d.winner, &allow_all).await,
        Some(d.winner.clone()),
        "{embedded}"
    );
    assert_eq!(
        readable(&d.storage, &d.winner, &denied).await,
        None,
        "{embedded}"
    );
    let merged = merge(&d, None).await;
    assert_eq!(
        readable(&d.storage, &merged, &allow_all).await,
        Some(merged.clone()),
        "{embedded}"
    );
    assert_eq!(
        readable(&d.storage, &merged, &denied).await,
        None,
        "{embedded}"
    );
}

/// A standalone `project` (its own full final fence, no request reader) of a
/// merged relationship whose only evidence is native: the subject endpoint is
/// tightened right after the read authorized it. The read must refuse or
/// conflict, never serve; without the tightening it serves.
async fn standalone_read_with_in_read_tightening(
    embedded: bool,
    tighten: bool,
) -> StorageResult<Option<Rel>> {
    let d = duplicates(embedded, false).await;
    let native = AssertionRepository::new(d.storage.clone())
        .create(quoted(&d.revision, TEXT, 6, 13, "native"))
        .await
        .unwrap();
    assert!(supports_of(&d.storage, &native.base.id).await.is_empty());
    let merged = merge(&d, Some(vec![evidence_ref(&native)])).await;
    let subject = d.subject.clone();
    let storage = d.storage.clone();
    let fired = std::sync::atomic::AtomicBool::new(false);
    let authorize = move |base: &BaseFields| {
        if tighten
            && base.id == subject.base.id
            && !fired.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let mut tightened = subject.clone();
            tightened.base.security.level = 7;
            let before = CanonicalRecord::Entity(Box::new(subject.clone()));
            let after = CanonicalRecord::Entity(Box::new(tightened));
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(commit(
                    &storage,
                    vec![(before, after)],
                    "tighten-during-read",
                ));
            });
            return true;
        }
        base.security.level < 7
    };
    ReadEligibility::new(d.storage.clone())
        .project(merged, &authorize)
        .await
}

macro_rules! per_backend {
    ($($name:ident => $body:expr;)*) => {$(
        mod $name {
            use super::*;
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn embedded() {
                let run = $body;
                run(true).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn surreal() {
                let run = $body;
                run(false).await;
            }
        }
    )*};
}

per_backend! {
    a_corrected_imported_fact_keeps_its_entity_authorization =>
        corrected_fact_keeps_its_entity_authorization;
    a_merged_imported_relationship_keeps_its_endpoint_authorization =>
        merged_relationship_keeps_its_endpoint_authorization;
    a_merged_relationship_keeps_a_transitive_dependency_authorization =>
        transitive_dependency_keeps_its_authorization;
    a_standalone_read_never_serves_after_an_in_read_endpoint_tightening =>
        |embedded: bool| async move {
            let served = standalone_read_with_in_read_tightening(embedded, true).await;
            assert!(!matches!(served, Ok(Some(_))), "{embedded}: {served:?}");
        };
    a_standalone_read_serves_the_stable_merged_relationship =>
        |embedded: bool| async move {
            let served = standalone_read_with_in_read_tightening(embedded, false).await;
            assert!(matches!(served, Ok(Some(_))), "{embedded}: {served:?}");
        };
}
