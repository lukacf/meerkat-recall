//! Native writes on imported (historical) records: the commit retires the
//! historical support instead of refusing, the rewritten record stays
//! readable, and imported records the write did not touch read unchanged.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]
use super::closure_memo_tests::{allow_all, fixture, fixture_with, SPACE};
use super::*;
use crate::canonical_commit::{
    CanonicalCommit, CanonicalEffect, CanonicalPlan, CanonicalRecord, CanonicalRepository,
};
use crate::source_publication::SourcePublicationRepository;
use elephant_types::RecordId;

async fn supports_of(storage: &StorageClient, id: &RecordId) -> Vec<SourceEffectSupport> {
    let all: Vec<SourceEffectSupport> = SourcePublicationRepository::new(storage.clone())
        .list_controls("source_effect_support", Some(SPACE))
        .await
        .unwrap();
    all.into_iter().filter(|s| &s.record_id == id).collect()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn rewrite(
    storage: &StorageClient,
    before: CanonicalRecord,
    after: CanonicalRecord,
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
                effects: vec![CanonicalEffect {
                    before: Some(before),
                    after: Some(after),
                }],
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
}

async fn readable<T: CurrentRead + Clone>(storage: &StorageClient, row: &T) -> Option<T> {
    with_read_fence(
        storage.clone(),
        Box::pin(async {
            ReadEligibility::new(storage.clone())
                .project_in_batch(row.clone(), &allow_all)
                .await
                .unwrap()
        }),
    )
    .await
    .unwrap()
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_native_rewrite_of_an_imported_event_retires_its_historical_support() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let untouched = f.shared[1].clone();
        let before = supports_of(&f.storage, &event.base.id).await;
        assert!(!before.is_empty() && before.iter().all(|s| s.historical_unknown.is_some()));
        assert_eq!(readable(&f.storage, &event).await, Some(event.clone()));
        let mut corrected = event.clone();
        corrected.title = "Corrected title".into();
        rewrite(
            &f.storage,
            CanonicalRecord::Event(Box::new(event.clone())),
            CanonicalRecord::Event(Box::new(corrected.clone())),
            "correct-imported-event",
        )
        .await;
        let after = supports_of(&f.storage, &event.base.id).await;
        assert_eq!(after.len(), before.len());
        for support in &after {
            assert!(support.historical_unknown.is_none());
            assert_eq!(support.historical_origin, before[0].historical_unknown);
            assert!(!support.independent);
            assert_eq!(
                support.last_commit_id.as_deref(),
                Some("correct-imported-event")
            );
        }
        assert_eq!(
            readable(&f.storage, &corrected).await,
            Some(corrected.clone())
        );
        // An imported record the write did not touch keeps its proof and reads.
        assert!(supports_of(&f.storage, &untouched.base.id)
            .await
            .iter()
            .all(|s| s.historical_unknown.is_some()));
        assert_eq!(
            readable(&f.storage, &untouched).await,
            Some(untouched.clone())
        );
    }
}

#[tokio::test]
async fn rewriting_an_imported_entity_keeps_every_imported_record_that_references_it_readable() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let mut renamed = f.subject.clone();
        renamed.display_name = "Renamed subject".into();
        rewrite(
            &f.storage,
            CanonicalRecord::Entity(Box::new(f.subject.clone())),
            CanonicalRecord::Entity(Box::new(renamed.clone())),
            "rename-imported-entity",
        )
        .await;
        assert_eq!(readable(&f.storage, &renamed).await, Some(renamed.clone()));
        for event in f.shared.iter().chain(&f.dependent) {
            assert_eq!(
                readable(&f.storage, event).await,
                Some(event.clone()),
                "{embedded}"
            );
        }
    }
}

#[tokio::test]
async fn a_corrected_imported_empty_span_fact_stays_visible_with_its_new_value() {
    for embedded in [true, false] {
        let f = fixture_with(embedded, true).await;
        let id = f.shared[0].assertion_refs[0].id().clone();
        let fact = crate::AssertionRepository::new(f.storage.clone())
            .get(SPACE, &id)
            .await
            .unwrap()
            .unwrap();
        assert!(fact.evidence.start == 0 && fact.evidence.end == 0);
        assert!(fact.base.provenance.work_run_id.is_some());
        assert_eq!(readable(&f.storage, &fact).await, Some(fact.clone()));
        let mut corrected = fact.clone();
        corrected.object_text = Some("Corrected statement".into());
        rewrite(
            &f.storage,
            CanonicalRecord::Assertion(Box::new(fact.clone())),
            CanonicalRecord::Assertion(Box::new(corrected.clone())),
            "correct-imported-fact",
        )
        .await;
        assert_eq!(
            readable(&f.storage, &corrected).await,
            Some(corrected.clone()),
            "{embedded}"
        );
        // The events citing it keep reading through their own proofs.
        for event in &f.shared {
            assert_eq!(
                readable(&f.storage, event).await,
                Some(event.clone()),
                "{embedded}"
            );
        }
    }
}

/// A retracted historical import comes back from its recorded inverse: the
/// same publication, its imported supports and the records they carry, which
/// re-accepting a source row with no content could not bring back. Without a
/// recorded inverse the restore is refused rather than re-accepting.
#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening,
    reason = "Test oracle: an unexpected storage error fails the test."
)]
async fn retracted_imported_source_restores_its_publication_and_supports() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let support = supports_of(&f.storage, &event.base.id).await.remove(0);
        assert!(support.historical_unknown.is_some());
        let source = support.source_id.clone();
        let mut before = Vec::new();
        for row in &f.shared {
            before.push(supports_of(&f.storage, &row.base.id).await);
        }
        let repository = SourcePublicationRepository::new(f.storage.clone());
        let active = repository.head(SPACE, &source).await.unwrap().unwrap();
        let mutation =
            |key: &str, generation: String, authorized| crate::source_publication::SourceMutation {
                space_id: SPACE.into(),
                source_id: source.clone(),
                expected: elephant_types::publication::SourcePrecondition::Generation(generation),
                idempotency_key: key.into(),
                request_fingerprint: key.into(),
                actor: "test".into(),
                authorized_document: None,
                authorized,
            };
        let authorized = || async {
            repository
                .authorization_snapshot(SPACE, &source)
                .await
                .unwrap()
                .unwrap()
        };
        repository
            .retract(mutation(
                "retract-imported",
                active.generation.clone(),
                authorized().await,
            ))
            .await
            .unwrap();
        assert_eq!(readable(&f.storage, &event).await, None, "{embedded}");
        let retracted = repository.head(SPACE, &source).await.unwrap().unwrap();
        let restored = repository
            .restore_retracted(&mutation(
                "restore-imported",
                retracted.generation.clone(),
                authorized().await,
            ))
            .await
            .unwrap()
            .expect("recorded inverse");
        assert_eq!(
            restored.state,
            elephant_types::publication::OperationState::Completed
        );
        let head = repository.head(SPACE, &source).await.unwrap().unwrap();
        assert_eq!(head.generation, active.generation, "{embedded}");
        assert_eq!(head.operation_id, active.operation_id);
        assert_eq!(head.published_revision, active.published_revision);
        for (row, supports) in f.shared.iter().zip(&before) {
            assert_eq!(
                &supports_of(&f.storage, &row.base.id).await,
                supports,
                "{embedded}"
            );
            assert_eq!(
                readable(&f.storage, row).await,
                Some(row.clone()),
                "{embedded}"
            );
        }
        // A historical import whose inverse is gone is refused, not re-accepted.
        repository
            .retract(mutation(
                "retract-again",
                head.generation.clone(),
                authorized().await,
            ))
            .await
            .unwrap();
        crate::source_retraction_inverse::purge_expired(
            &f.storage,
            chrono::Utc::now() + chrono::Duration::days(1),
        )
        .await
        .unwrap();
        let retracted = repository.head(SPACE, &source).await.unwrap().unwrap();
        let refused = repository
            .restore_retracted(&mutation(
                "restore-without-inverse",
                retracted.generation,
                authorized().await,
            ))
            .await;
        assert!(
            matches!(refused, Err(crate::StorageError::RetractionNotReversible)),
            "{embedded}: {refused:?}"
        );
    }
}

/// R-A15: a retraction while a newer revision is pending or failed_final
/// restores the head exactly as it was. The published revision stays the
/// published one (the pending or failed revision is never marked published),
/// the newer revision keeps its own state, and records read exactly as they
/// did before the retraction.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep both backends and both newer-revision states in one ordered scenario."
)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening,
    reason = "Test oracle: an unexpected storage error fails the test."
)]
async fn restore_keeps_a_pending_or_failed_newer_revision_unpublished() {
    use elephant_types::publication::{OperationState, SourcePrecondition, SourceVisibility};
    for embedded in [true, false] {
        for failed in [false, true] {
            let f = fixture(embedded).await;
            let event = f.shared[0].clone();
            let source = supports_of(&f.storage, &event.base.id)
                .await
                .remove(0)
                .source_id;
            let repository = SourcePublicationRepository::new(f.storage.clone());
            let published = repository.head(SPACE, &source).await.unwrap().unwrap();
            let row = crate::SourceRepository::new(f.storage.clone())
                .get(SPACE, &source)
                .await
                .unwrap()
                .unwrap();
            let pending = Box::pin(
                repository.accept(crate::source_publication::AcceptSourceRevision {
                    source: row,
                    revision_id: "newer".into(),
                    expected: SourcePrecondition::Generation(published.generation.clone()),
                    idempotency_key: "newer".into(),
                    request_fingerprint: "newer".into(),
                    reactivate: false,
                    recreate_after_erasure: false,
                    authorized: repository
                        .authorization_snapshot(SPACE, &source)
                        .await
                        .unwrap(),
                    authorized_document: None,
                }),
            )
            .await
            .unwrap();
            if failed {
                // The worker's terminal failure of the newer revision (failed_final).
                let mut operation = repository
                    .read_control::<crate::source_publication::StoredOperation>(
                        crate::source_publication::OPERATION_TABLE,
                        &pending.operation_id,
                        SPACE,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                operation.receipt.state = OperationState::FailedTerminal;
                operation.receipt.error_code = Some("extraction_failed".into());
                operation.receipt.completed_at = Some(chrono::Utc::now());
                let record =
                    crate::source_publication::control_value(SPACE, &source, &operation).unwrap();
                if let Some(store) = f.storage.embedded_store() {
                    store
                        .mutate(|tx| {
                            crate::source_publication::write_control_tx(
                                tx,
                                crate::source_publication::OPERATION_TABLE,
                                &pending.operation_id,
                                SPACE,
                                &source,
                                &operation,
                            )
                        })
                        .await
                        .unwrap();
                } else {
                    f.storage
                        .query_bind_checked(
                            "UPDATE $id CONTENT $record;",
                            crate::bindings! {
                                "id" => crate::source_publication::control_thing(
                                    crate::source_publication::OPERATION_TABLE,
                                    &pending.operation_id,
                                ),
                                "record" => record,
                            },
                        )
                        .await
                        .unwrap();
                }
            }
            let before = repository.head(SPACE, &source).await.unwrap().unwrap();
            // Reads while the newer revision is outstanding, whatever they are,
            // are what the restore must give back.
            let readable_before = readable(&f.storage, &event).await;
            eprintln!(
                "R-A15 embedded={embedded} failed={failed} readable_before={}",
                readable_before.is_some()
            );
            assert_eq!(before.desired_revision.as_deref(), Some("newer"));
            assert_eq!(before.published_revision, published.published_revision);
            let state_before = repository
                .operation(SPACE, &pending.operation_id)
                .await
                .unwrap()
                .unwrap()
                .state;
            let mutation = |key: &str, generation: String, authorized| {
                crate::source_publication::SourceMutation {
                    space_id: SPACE.into(),
                    source_id: source.clone(),
                    expected: SourcePrecondition::Generation(generation),
                    idempotency_key: key.into(),
                    request_fingerprint: key.into(),
                    actor: "test".into(),
                    authorized_document: None,
                    authorized,
                }
            };
            repository
                .retract(mutation(
                    "retract-with-newer",
                    before.generation.clone(),
                    repository
                        .authorization_snapshot(SPACE, &source)
                        .await
                        .unwrap()
                        .unwrap(),
                ))
                .await
                .unwrap();
            assert_eq!(readable(&f.storage, &event).await, None);
            let retracted = repository.head(SPACE, &source).await.unwrap().unwrap();
            repository
                .restore_retracted(&mutation(
                    "restore-with-newer",
                    retracted.generation,
                    repository
                        .authorization_snapshot(SPACE, &source)
                        .await
                        .unwrap()
                        .unwrap(),
                ))
                .await
                .unwrap()
                .expect("recorded inverse");
            let head = repository.head(SPACE, &source).await.unwrap().unwrap();
            assert_eq!(head.lifecycle, SourceVisibility::Active);
            assert_eq!(
                head.published_revision, published.published_revision,
                "{embedded}/{failed}: the published revision stays the published one"
            );
            assert_eq!(head.desired_revision.as_deref(), Some("newer"));
            assert_eq!(head.generation, before.generation);
            assert_eq!(head.operation_id, before.operation_id);
            assert_eq!(
                repository
                    .operation(SPACE, &pending.operation_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                state_before,
                "{embedded}/{failed}: the newer revision keeps its own state"
            );
            assert_eq!(
                readable(&f.storage, &event).await,
                readable_before,
                "{embedded}/{failed}: records read exactly as before the retraction"
            );
        }
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn only_one_support_carrying_both_content_and_publication_witnesses_a_record() {
    use crate::canonical_commit::historical_witness;
    let f = fixture(true).await;
    let current = supports_of(&f.storage, &f.shared[0].base.id)
        .await
        .remove(0);
    assert!(current.historical_unknown.is_some());
    let fingerprint = current.record_fingerprint.clone();
    let mut stale = current.clone();
    stale.record_fingerprint = "earlier-group".into();
    let mut native_stale = stale.clone();
    native_stale.historical_unknown = None;
    let mut native_current = current.clone();
    native_current.historical_unknown = None;
    // Published and exact: witnesses itself and excuses stale lineage.
    assert!(historical_witness(&fingerprint, &[]));
    assert!(historical_witness(&fingerprint, &[(&current, true)]));
    assert!(historical_witness(
        &fingerprint,
        &[(&stale, false), (&current, true)]
    ));
    assert!(historical_witness(
        &fingerprint,
        &[(&stale, true), (&current, true)]
    ));
    assert!(historical_witness(
        &fingerprint,
        &[(&stale, false), (&native_current, true)]
    ));
    // Nothing carries the current content: an unverified write.
    assert!(!historical_witness(&fingerprint, &[(&stale, true)]));
    // A native support never goes stale.
    assert!(!historical_witness(
        &fingerprint,
        &[(&native_stale, true), (&current, true)]
    ));
    // V4_HISTORICAL_SUPPORT_SPLIT_WITNESS1: H1 carries the content but its
    // source is retracted; H2 is published but carries older content. No
    // single support witnesses the record, so it is refused.
    let h1 = current;
    let mut h2 = stale;
    h2.source_id = RecordId::new_v4(h2.source_id.table());
    assert!(!historical_witness(
        &fingerprint,
        &[(&h1, false), (&h2, true)]
    ));
    // H2 matching and published: allowed.
    let mut h2_exact = h2;
    h2_exact.record_fingerprint.clone_from(&fingerprint);
    assert!(historical_witness(
        &fingerprint,
        &[(&h1, false), (&h2_exact, true)]
    ));
}

async fn put_support(storage: &StorageClient, support: &SourceEffectSupport) {
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, support))
            .await
            .unwrap();
    } else {
        let mut bindings = crate::bindings! {};
        let mut sql = String::new();
        crate::canonical_commit::append_existing_support_sql(
            &mut sql,
            &mut bindings,
            "witness_fixture",
            support,
        )
        .unwrap();
        storage.query_bind_checked(&sql, bindings).await.unwrap();
    }
}

async fn try_rewrite(
    storage: &StorageClient,
    before: CanonicalRecord,
    after: CanonicalRecord,
    key: &str,
) -> crate::StorageResult<()> {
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
                effects: vec![CanonicalEffect {
                    before: Some(before),
                    after: Some(after),
                }],
                ..CanonicalPlan::default()
            },
        })
        .await
        .map(|_| ())
}

/// V4_HISTORICAL_SUPPORT_SPLIT_WITNESS1 on a real rewrite: H1 carries the
/// record's exact content but not its source's publication (a retracted or
/// superseded revision); H2 is published but carries older content. Content
/// must not be taken from H1 under H2's authority.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_rewrite_needs_one_support_with_both_the_content_and_the_publication() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let published = supports_of(&f.storage, &event.base.id).await.remove(0);
        assert!(published.historical_unknown.is_some());
        let mut h2 = published.clone();
        h2.record_fingerprint = "earlier-group".into();
        put_support(&f.storage, &h2).await;
        let mut h1 = published.clone();
        h1.source_revision = format!("{}-retracted", published.source_revision);
        put_support(&f.storage, &h1).await;
        let before = supports_of(&f.storage, &event.base.id).await;
        assert_eq!(before.len(), 2, "{embedded}");

        let mut corrected = event.clone();
        corrected.title = "Corrected title".into();
        let refused = try_rewrite(
            &f.storage,
            CanonicalRecord::Event(Box::new(event.clone())),
            CanonicalRecord::Event(Box::new(corrected.clone())),
            "split-witness",
        )
        .await;
        assert!(
            matches!(&refused, Err(crate::StorageError::Conflict(_))),
            "{embedded}: {refused:?}"
        );
        // Refused atomically: the row and both supports are retained as they were.
        assert_eq!(
            crate::EventRepository::new(f.storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap(),
            Some(event.clone()),
            "{embedded}"
        );
        let mut after_refusal = supports_of(&f.storage, &event.base.id).await;
        let mut expected = before.clone();
        after_refusal.sort_by(|a, b| a.source_revision.cmp(&b.source_revision));
        expected.sort_by(|a, b| a.source_revision.cmp(&b.source_revision));
        assert_eq!(after_refusal, expected, "{embedded}");

        // H2 exact and published: the rewrite goes through, H2 carries it on
        // as ordinary support and H1 is retired.
        put_support(&f.storage, &published).await;
        try_rewrite(
            &f.storage,
            CanonicalRecord::Event(Box::new(event.clone())),
            CanonicalRecord::Event(Box::new(corrected.clone())),
            "single-witness",
        )
        .await
        .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        let after = supports_of(&f.storage, &event.base.id).await;
        assert_eq!(after.len(), 1, "{embedded}: {after:?}");
        assert_eq!(
            after[0].source_revision, published.source_revision,
            "{embedded}"
        );
        assert!(after[0].historical_unknown.is_none(), "{embedded}");
        assert_eq!(
            after[0].historical_origin, published.historical_unknown,
            "{embedded}"
        );
    }
}

async fn put_head(storage: &StorageClient, head: &elephant_types::publication::SourceHead) {
    use crate::source_publication::{
        control_thing, control_value, head_key, write_control_tx, HEAD_TABLE,
    };
    let key = head_key(&head.space_id, &head.source_id);
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| {
                write_control_tx(tx, HEAD_TABLE, &key, &head.space_id, &head.source_id, head)
            })
            .await
            .unwrap();
    } else {
        storage
            .query_bind_checked(
                "UPSERT $id CONTENT $value;",
                crate::bindings! {
                    "id" => control_thing(HEAD_TABLE, &key),
                    "value" => control_value(&head.space_id, &head.source_id, head).unwrap(),
                },
            )
            .await
            .unwrap();
    }
}

/// V4_RETIRED_SUPPORT_RECREATE_DELETE1 on a real Derived maintenance rewrite:
/// H1 (source A, current revision, stale content) is retired while the same
/// commit writes A's fresh maintenance support at the identical key; H2
/// (source B, current, exact) witnesses the record. The fresh A support must
/// survive the retirement.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_maintenance_rewrite_keeps_the_fresh_support_at_a_retired_key() {
    use crate::canonical_commit::{CanonicalMaintenanceContext, CanonicalMaintenanceOrigin};
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let published = supports_of(&f.storage, &event.base.id).await.remove(0);
        let publication = SourcePublicationRepository::new(f.storage.clone());
        let head_a = publication
            .head(SPACE, &published.source_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            head_a.published_revision.as_deref(),
            Some(published.source_revision.as_str())
        );
        // Source B: another active source published at the same revision id.
        let mut source_b = crate::SourceRepository::new(f.storage.clone())
            .get(SPACE, &published.source_id)
            .await
            .unwrap()
            .unwrap();
        source_b.base.id = RecordId::new_v4(source_b.base.id.table());
        let source_b = crate::SourceRepository::new(f.storage.clone())
            .create(source_b)
            .await
            .unwrap();
        let mut head_b = head_a.clone();
        head_b.source_id = source_b.base.id.clone();
        put_head(&f.storage, &head_b).await;
        let mut h2 = published.clone();
        h2.source_id = source_b.base.id.clone();
        put_support(&f.storage, &h2).await;
        let mut h1 = published.clone();
        h1.record_fingerprint = "earlier-group".into();
        put_support(&f.storage, &h1).await;

        let mut corrected = event.clone();
        corrected.title = "Corrected title".into();
        corrected.base.provenance.sources =
            vec![published.source_id.clone(), source_b.base.id.clone()];
        let canonical = CanonicalRepository::new(f.storage.clone());
        let sources = Box::pin(canonical.capture_maintenance_support(
            SPACE,
            &[CanonicalRecord::Event(Box::new(event.clone()))],
        ))
        .await
        .unwrap();
        Box::pin(canonical.commit(CanonicalCommit {
            space_id: SPACE.into(),
            commit_id: "derived-recreate".into(),
            input_fingerprint: "derived-recreate".into(),
            replay_output: None,
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources,
            }),
            plan: CanonicalPlan {
                observed_epoch: canonical.epoch(SPACE).await.unwrap(),
                dependencies: vec![],
                extension_effects: vec![],
                outbox: vec![],
                effects: vec![CanonicalEffect {
                    before: Some(CanonicalRecord::Event(Box::new(event.clone()))),
                    after: Some(CanonicalRecord::Event(Box::new(corrected.clone()))),
                }],
                ..CanonicalPlan::default()
            },
        }))
        .await
        .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        let fingerprint = CanonicalRecord::Event(Box::new(corrected.clone()))
            .fingerprint()
            .unwrap();
        let after = supports_of(&f.storage, &event.base.id).await;
        let fresh_a = after
            .iter()
            .find(|support| support.source_id == published.source_id)
            .unwrap_or_else(|| panic!("{embedded}: the fresh A support was deleted: {after:?}"));
        assert_eq!(
            fresh_a.source_revision, published.source_revision,
            "{embedded}"
        );
        assert!(fresh_a.historical_unknown.is_none(), "{embedded}");
        assert_eq!(fresh_a.record_fingerprint, fingerprint, "{embedded}");
        let b = after
            .iter()
            .find(|support| support.source_id == source_b.base.id)
            .expect("B carries the record on");
        assert!(b.historical_unknown.is_none(), "{embedded}");
        assert_eq!(b.record_fingerprint, fingerprint, "{embedded}");
        assert_eq!(after.len(), 2, "{embedded}: {after:?}");
    }
}

/// An imported space with two duplicate relationships (one slot, one envelope)
/// citing one imported assertion, all adopted as one snapshot graph group.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn rel_fixture(
    embedded: bool,
) -> (
    StorageClient,
    tempfile::TempDir,
    Vec<elephant_types::records::rel::Rel>,
) {
    use super::closure_memo_tests::{assertion, canonical_hash, config, digest, entity};
    use crate::historical_adoption::{
        HistoricalAdoptionInput, HistoricalAdoptionRepository, HistoricalSnapshotGraphGroup,
        HistoricalSnapshotGraphRow,
    };
    use elephant_types::records::rel::{ClaimStatus, EvidenceRef, Rel, TimeBasis};
    use elephant_types::Link;
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        crate::StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            database: format!("rel_merge_{}", uuid::Uuid::new_v4().simple()),
            ..crate::StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    let snapshot = "b".repeat(64);
    let rels = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                super::closure_memo_tests::apply_fixture_schema(&exclusive).await?;
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, config())
                .await?;
            let subject = entity("Merge subject");
            let object = entity("Merge object");
            let text = "Merge statement";
            let doc = crate::DocRepository::new(exclusive.clone())
                .create(elephant_types::records::Doc {
                    base: BaseFields::new(
                        RecordId::new_v4(TableName::Doc),
                        SPACE.into(),
                        "original".into(),
                    ),
                    title: "Merge".into(),
                    text: text.into(),
                    sidecar_text: None,
                    source: None,
                    media_attachments: vec![],
                    rendition_key: "merge".into(),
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
                    rendered_at: chrono::Utc::now(),
                })
                .await?;
            let evidence = assertion(&subject, &object, "merge", &revision.base.id);
            let rel = |confidence: f32| Rel {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::Rel),
                    SPACE.into(),
                    "original-agent".into(),
                ),
                subject: Link::new(subject.base.id.clone()),
                object: Link::new(object.base.id.clone()),
                rel_type: "knows".into(),
                status: ClaimStatus::default(),
                confidence,
                validity_window: None,
                evidence: vec![EvidenceRef {
                    assertion: Link::new(evidence.base.id.clone()),
                    span: evidence.evidence.clone(),
                    time_basis: TimeBasis::default(),
                    time_value: chrono::Utc::now(),
                }],
                temporal_audit: None,
            };
            let rels = vec![rel(0.9), rel(0.6)];
            for row in [&subject, &object] {
                crate::EntityRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            AssertionRepository::new(exclusive.clone())
                .create(evidence.clone())
                .await?;
            for row in &rels {
                crate::RelRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            let records: Vec<CanonicalRecord> = [subject.clone(), object.clone()]
                .into_iter()
                .map(|row| CanonicalRecord::Entity(Box::new(row)))
                .chain(std::iter::once(CanonicalRecord::Assertion(Box::new(
                    evidence.clone(),
                ))))
                .chain(
                    rels.iter()
                        .map(|row| CanonicalRecord::Rel(Box::new(row.clone()))),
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
            Ok(rels)
        })
        .await
        .unwrap();
    (storage, directory, rels)
}

async fn derived_commit(
    storage: &StorageClient,
    key: &str,
    sources: Vec<crate::canonical_commit::PublishedSourceFence>,
    effects: Vec<CanonicalEffect>,
) -> crate::StorageResult<()> {
    use crate::canonical_commit::{CanonicalMaintenanceContext, CanonicalMaintenanceOrigin};
    let canonical = CanonicalRepository::new(storage.clone());
    Box::pin(canonical.commit(CanonicalCommit {
        space_id: SPACE.into(),
        commit_id: key.into(),
        input_fingerprint: key.into(),
        replay_output: None,
        publication: None,
        finalization: None,
        maintenance: Some(CanonicalMaintenanceContext {
            origin: CanonicalMaintenanceOrigin::Derived,
            attempt: None,
            sources,
        }),
        plan: CanonicalPlan {
            observed_epoch: canonical.epoch(SPACE).await.unwrap(),
            dependencies: vec![],
            extension_effects: vec![],
            outbox: vec![],
            effects,
            ..CanonicalPlan::default()
        },
    }))
    .await
    .map(|_| ())
}

/// V4_HISTORICAL_SUPPORT_SPLIT_WITNESS1 through a real duplicate-Rel merge in a
/// Derived maintenance transaction: the winner's H1 (source B, RETRACTED)
/// carries its exact content and H2 (source A, published) carries older
/// content. The merge is refused atomically; with H2 exact it goes through.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn a_rel_merge_needs_one_support_with_both_the_content_and_the_publication() {
    for embedded in [true, false] {
        let (storage, _directory, rels) = rel_fixture(embedded).await;
        let (winner, duplicate) = (rels[0].clone(), rels[1].clone());
        let published = supports_of(&storage, &winner.base.id).await.remove(0);
        assert!(published.historical_unknown.is_some(), "{embedded}");
        let publication = SourcePublicationRepository::new(storage.clone());
        let head_a = publication
            .head(SPACE, &published.source_id)
            .await
            .unwrap()
            .unwrap();
        let mut source_b = crate::SourceRepository::new(storage.clone())
            .get(SPACE, &published.source_id)
            .await
            .unwrap()
            .unwrap();
        source_b.base.id = RecordId::new_v4(source_b.base.id.table());
        let source_b = crate::SourceRepository::new(storage.clone())
            .create(source_b)
            .await
            .unwrap();
        let mut head_b = head_a.clone();
        head_b.source_id = source_b.base.id.clone();
        head_b.lifecycle = elephant_types::publication::SourceVisibility::Retracted;
        put_head(&storage, &head_b).await;

        // The merge the relationship planner prepares: a changed winner, the
        // duplicate retired.
        let mut winner_after = winner.clone();
        winner_after.confidence = winner.confidence.max(duplicate.confidence) + 0.05;
        winner_after.base.updated_at = chrono::Utc::now();
        let mut duplicate_after = duplicate.clone();
        duplicate_after.base.deleted_at = Some(chrono::Utc::now());
        duplicate_after.base.updated_at = chrono::Utc::now();
        let inputs = [
            CanonicalRecord::Rel(Box::new(winner.clone())),
            CanonicalRecord::Rel(Box::new(duplicate.clone())),
        ];
        let effects = || {
            vec![
                CanonicalEffect {
                    before: Some(CanonicalRecord::Rel(Box::new(winner.clone()))),
                    after: Some(CanonicalRecord::Rel(Box::new(winner_after.clone()))),
                },
                CanonicalEffect {
                    before: Some(CanonicalRecord::Rel(Box::new(duplicate.clone()))),
                    after: Some(CanonicalRecord::Rel(Box::new(duplicate_after.clone()))),
                },
            ]
        };
        let canonical = CanonicalRepository::new(storage.clone());
        // Captured while A still witnesses the winner; the split appears before
        // the commit, so the commit's final guard must refuse it.
        let sources = Box::pin(canonical.capture_maintenance_support(SPACE, &inputs))
            .await
            .unwrap();
        let mut h1 = published.clone();
        h1.source_id = source_b.base.id.clone();
        put_support(&storage, &h1).await;
        let mut h2 = published.clone();
        h2.record_fingerprint = "earlier-content".into();
        put_support(&storage, &h2).await;
        let mut before_supports = supports_of(&storage, &winner.base.id).await;
        assert_eq!(before_supports.len(), 2, "{embedded}");
        let refused = derived_commit(&storage, "split-merge", sources, effects()).await;
        assert!(
            matches!(&refused, Err(crate::StorageError::Conflict(_))),
            "{embedded}: {refused:?}"
        );
        // A fresh capture refuses it too.
        assert!(matches!(
            Box::pin(canonical.capture_maintenance_support(SPACE, &inputs)).await,
            Err(crate::StorageError::Conflict(_))
        ));
        // Refused atomically: both rows and the winner's supports are retained.
        let rel_repository = crate::RelRepository::new(storage.clone());
        assert_eq!(
            rel_repository.get(SPACE, &winner.base.id).await.unwrap(),
            Some(winner.clone()),
            "{embedded}"
        );
        assert_eq!(
            rel_repository.get(SPACE, &duplicate.base.id).await.unwrap(),
            Some(duplicate.clone()),
            "{embedded}"
        );
        let mut after_refusal = supports_of(&storage, &winner.base.id).await;
        before_supports.sort_by_key(|a| a.source_id.to_string());
        after_refusal.sort_by_key(|a| a.source_id.to_string());
        assert_eq!(after_refusal, before_supports, "{embedded}");

        // Allowed counterpart: H2 carries the exact content and A's publication.
        put_support(&storage, &published).await;
        let sources = Box::pin(canonical.capture_maintenance_support(SPACE, &inputs))
            .await
            .unwrap();
        derived_commit(&storage, "witnessed-merge", sources, effects())
            .await
            .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        assert_eq!(
            rel_repository
                .get(SPACE, &winner.base.id)
                .await
                .unwrap()
                .map(|row| row.confidence),
            Some(winner_after.confidence),
            "{embedded}"
        );
        assert_eq!(
            rel_repository.get(SPACE, &duplicate.base.id).await.unwrap(),
            None,
            "{embedded}"
        );
        let carried = supports_of(&storage, &winner.base.id).await;
        assert_eq!(carried.len(), 1, "{embedded}: {carried:?}");
        assert_eq!(carried[0].source_id, published.source_id, "{embedded}");
        assert!(carried[0].historical_unknown.is_none(), "{embedded}");
        assert_eq!(
            carried[0].historical_origin, published.historical_unknown,
            "{embedded}"
        );
    }
}

/// The status-only change on an imported event. A support carrying both the
/// row's exact content and its source's publication witnesses it, so the
/// change converts that support and the row stays readable with its new
/// status. With no such support the change is refused as unresolved imported
/// lineage, and the row and its supports stay exactly as they were.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn a_status_only_change_on_an_imported_event_converts_a_witness_or_refuses() {
    use crate::public_mutation::PublicMutation;
    use crate::record_status::{change_event_status, StatusChangeError};
    use elephant_types::records::EventStatus;
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let before = supports_of(&f.storage, &event.base.id).await;
        assert!(!before.is_empty() && before.iter().all(|s| s.historical_unknown.is_some()));
        let mutation = PublicMutation::begin(f.storage.clone(), SPACE)
            .await
            .unwrap();
        let change = change_event_status(
            mutation,
            &event,
            EventStatus::Superseded,
            None,
            "replaced by a later confirmation",
            "owner",
        )
        .await
        .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        assert!(change.changed, "{embedded}");
        // Every imported support is settled, and the audit row says how many.
        assert!(
            change.historical_supports_converted >= 1,
            "{embedded}: {change:?}"
        );
        assert_eq!(
            change.historical_supports_converted + change.historical_supports_retired,
            before.len(),
            "{embedded}: {change:?}"
        );
        let audits = crate::AuditLogRepository::new(f.storage.clone())
            .find_by_record(&event.base.id)
            .await
            .unwrap();
        assert!(
            audits.iter().any(
                |log| log
                    .reason
                    .as_deref()
                    .is_some_and(|reason| reason.ends_with(&format!(
                        "[imported row: {} historical supports converted or retired]",
                        before.len()
                    )))
            ),
            "{embedded}: {audits:?}"
        );
        let after = crate::EventRepository::new(f.storage.clone())
            .get(SPACE, &event.base.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.status, EventStatus::Superseded, "{embedded}");
        assert_eq!(after.base.security, event.base.security, "{embedded}");
        assert_eq!(after.base.subjects, event.base.subjects, "{embedded}");
        for support in supports_of(&f.storage, &event.base.id).await {
            assert!(support.historical_unknown.is_none(), "{embedded}");
            assert_eq!(
                support.historical_origin, before[0].historical_unknown,
                "{embedded}"
            );
        }
        assert_eq!(
            readable(&f.storage, &after).await,
            Some(after),
            "{embedded}"
        );

        // No single support carries both the content and the publication.
        let f = fixture(embedded).await;
        let event = f.shared[0].clone();
        let published = supports_of(&f.storage, &event.base.id).await.remove(0);
        let mut h2 = published.clone();
        // A well-formed fingerprint of other content: the per-record support
        // lookup validates its shape.
        h2.record_fingerprint =
            uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, b"earlier-group").to_string();
        put_support(&f.storage, &h2).await;
        let mut h1 = published.clone();
        h1.source_revision = format!("{}-retracted", published.source_revision);
        put_support(&f.storage, &h1).await;
        let held = supports_of(&f.storage, &event.base.id).await;
        let mutation = PublicMutation::begin(f.storage.clone(), SPACE)
            .await
            .unwrap();
        let refused = change_event_status(
            mutation,
            &event,
            EventStatus::Superseded,
            None,
            "replaced by a later confirmation",
            "owner",
        )
        .await;
        assert!(
            matches!(refused, Err(StatusChangeError::HistoricalLineageUnresolved)),
            "{embedded}: {refused:?}"
        );
        assert_eq!(
            crate::EventRepository::new(f.storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap(),
            Some(event.clone()),
            "{embedded}"
        );
        let mut after_refusal = supports_of(&f.storage, &event.base.id).await;
        let mut expected = held;
        after_refusal.sort_by(|a, b| a.source_revision.cmp(&b.source_revision));
        expected.sort_by(|a, b| a.source_revision.cmp(&b.source_revision));
        assert_eq!(after_refusal, expected, "{embedded}");
    }
}
