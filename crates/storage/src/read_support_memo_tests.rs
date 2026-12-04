//! Current-support memo controls over the snapshot-adoption fixture of the
//! closure memo: memoized reads equal unmemoized reads (items, truncation,
//! errors, observations), each record's support is computed once per request,
//! errors are never retained, and nothing is shared between requests or
//! retained outside one. Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::large_futures,
    clippy::significant_drop_tightening
)]
use super::closure_memo_tests::{allow_all, fixture, observed, Fixture, ROOTS, SPACE};
use super::*;
use crate::read_support_memo::{Stats, SupportMemo};
use elephant_types::records::Event;
use std::future::Future;
use std::pin::Pin;

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    items: Vec<String>,
    truncated: bool,
    observed: String,
}

type Edit<'a> = Option<&'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Sync)>;

/// One fenced read shaped like `filter_first` (no closure scope, so only the
/// support memo differs between `memo` and not).
async fn run(
    storage: &StorageClient,
    roots: &[Event],
    authorize: &ReadAuthorization<'_>,
    memo: bool,
    wanted: usize,
    edit: Edit<'_>,
) -> (Result<Outcome, String>, Stats) {
    let stats = Arc::new(Mutex::new(Stats::default()));
    let captured = stats.clone();
    let fenced = with_read_fence(storage.clone(), async move {
        let reader = if memo {
            ReadEligibility::new(storage.clone())
        } else {
            ReadEligibility::without_support_memo(storage.clone())
        };
        let read = async {
            let mut items = Vec::new();
            for (index, root) in roots.iter().enumerate() {
                if items.len() > wanted {
                    break;
                }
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
        *captured.lock().unwrap() = reader.support_memo_stats();
        read
    })
    .await;
    let stats = *stats.lock().unwrap();
    (
        fenced
            .and_then(|read| read)
            .map_err(|error| error.to_string()),
        stats,
    )
}

#[tokio::test]
async fn memoized_support_reads_equal_unmemoized_reads_and_compute_once_per_record() {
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
                    let (plain, all_calls) =
                        run(&f.storage, roots, authorize, false, wanted, None).await;
                    let (memo, stats) = run(&f.storage, roots, authorize, true, wanted, None).await;
                    let case = format!("{embedded} {label} {name} {wanted}");
                    assert!(plain.is_ok(), "{case}: {plain:?}");
                    assert_eq!(memo, plain, "{case}");
                    // Every call is either computed or reused, and repeated
                    // asks for the same record are answered from the memo.
                    assert_eq!(all_calls.reused, 0, "{case}");
                    assert_eq!(stats.computed + stats.reused, all_calls.computed, "{case}");
                    assert!(
                        stats.reused > 0 && stats.computed < all_calls.computed,
                        "{case}: {stats:?} {all_calls:?}"
                    );
                }
            }
        }
        // The fixture's visibility, so equivalence is not vacuous.
        let ids = |roots: &[Event]| {
            roots
                .iter()
                .map(|row| row.base.id.to_string())
                .collect::<Vec<_>>()
        };
        let (shared, stats) = run(&f.storage, &f.shared, &allow_all, true, ROOTS, None).await;
        assert_eq!(shared.unwrap().items, ids(&f.shared));
        // Exactly one computation per record the read touched: each further
        // event root adds only itself, while unmemoized every root repeats
        // every ask of the first.
        let (_, one) = run(&f.storage, &f.shared[..1], &allow_all, true, ROOTS, None).await;
        assert_eq!(
            stats.computed,
            one.computed + ROOTS as u64 - 1,
            "{embedded}: {stats:?} {one:?}"
        );
        let (_, plain) = run(&f.storage, &f.shared, &allow_all, false, ROOTS, None).await;
        let (_, plain_one) = run(&f.storage, &f.shared[..1], &allow_all, false, ROOTS, None).await;
        assert_eq!(
            plain.computed,
            ROOTS as u64 * plain_one.computed,
            "{embedded}: {plain:?}"
        );
        assert!(
            plain_one.computed > 2 * one.computed,
            "{embedded}: {plain_one:?} {one:?}"
        );
        let (dependent, _) = run(&f.storage, &f.dependent, &deny_manual, true, ROOTS, None).await;
        assert!(dependent.unwrap().items.is_empty());
    }
}

#[tokio::test]
async fn memoized_support_keeps_every_observation_for_the_final_fence() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let edit = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {
                let mut changed = SourceRepository::new(f.storage.clone())
                    .get(SPACE, &f.manual.base.id)
                    .await
                    .unwrap()
                    .unwrap();
                changed.base.updated_at = chrono::Utc::now();
                SourceRepository::new(f.storage.clone())
                    .update(SPACE, &f.manual.base.id.clone(), changed)
                    .await
                    .unwrap();
            })
        };
        let (plain, _) = run(
            &f.storage,
            &f.dependent,
            &allow_all,
            false,
            ROOTS,
            Some(&edit),
        )
        .await;
        let (memo, _) = run(
            &f.storage,
            &f.dependent,
            &allow_all,
            true,
            ROOTS,
            Some(&edit),
        )
        .await;
        assert!(plain.is_err(), "{embedded}: {plain:?}");
        assert_eq!(memo, plain, "{embedded}");
    }
}

#[tokio::test]
async fn answers_never_cross_requests_and_are_not_retained_outside_one() {
    let f: Fixture = fixture(true).await;
    let (first, a) = run(&f.storage, &f.shared, &allow_all, true, ROOTS, None).await;
    let (second, b) = run(&f.storage, &f.shared, &allow_all, true, ROOTS, None).await;
    assert_eq!(first, second);
    // The second request starts from nothing and computes the same answers.
    assert_eq!(a, b);
    assert!(a.computed > 0 && a.reused > 0);
    // A reader outside a fenced request computes every answer afresh.
    let reader = ReadEligibility::new(f.storage.clone());
    for root in f.shared.iter().take(2) {
        assert!(reader
            .project_in_batch(root.clone(), &allow_all)
            .await
            .unwrap()
            .is_some());
    }
    let outside = reader.support_memo_stats();
    assert!(outside.computed > 0);
    assert_eq!(outside.reused, 0);
}

#[tokio::test]
async fn errors_are_returned_and_never_retained() {
    let memo = SupportMemo::request();
    let epoch = || Some("epoch-1".to_owned());
    let record: elephant_types::RecordId = "entity:00000000-0000-4000-8000-000000000001"
        .parse()
        .unwrap();
    let failing = async { Err(crate::StorageError::DataIntegrityError("fixture".into())) };
    assert!(memo
        .current(1, SPACE, &record, epoch(), failing)
        .await
        .is_err());
    let computed = async { Ok(Vec::new()) };
    assert!(memo
        .current(1, SPACE, &record, epoch(), computed)
        .await
        .unwrap()
        .is_empty());
    // The empty answer is retained under its epoch; the error was not.
    let unexpected = async { Err(crate::StorageError::DataIntegrityError("not called".into())) };
    assert!(memo
        .current(1, SPACE, &record, epoch(), unexpected)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        memo.stats(),
        Stats {
            computed: 1,
            reused: 1
        }
    );
    // Other spaces and incarnations are other keys.
    let other = async { Err(crate::StorageError::DataIntegrityError("computed".into())) };
    assert!(memo
        .current(1, "other-space", &record, epoch(), other)
        .await
        .is_err());
    let other = async { Err(crate::StorageError::DataIntegrityError("computed".into())) };
    assert!(memo
        .current(2, SPACE, &record, epoch(), other)
        .await
        .is_err());
    // A moved epoch is a fresh computation, and the fresh answer replaces it.
    let moved = async { Err(crate::StorageError::DataIntegrityError("computed".into())) };
    assert!(memo
        .current(1, SPACE, &record, Some("epoch-2".into()), moved)
        .await
        .is_err());
    // An answer computed without a readable epoch is never retained.
    let unbound = async { Ok(Vec::new()) };
    let other_record: elephant_types::RecordId = "entity:00000000-0000-4000-8000-000000000002"
        .parse()
        .unwrap();
    assert!(memo
        .current(1, SPACE, &other_record, None, unbound)
        .await
        .unwrap()
        .is_empty());
    let recomputed = async { Err(crate::StorageError::DataIntegrityError("computed".into())) };
    assert!(memo
        .current(1, SPACE, &other_record, None, recomputed)
        .await
        .is_err());
}

// ---- Population fence (INT10_SUPPORT_MEMO_POPULATION_FENCE1) ----------------

use super::historical_support_tests::put;
use super::pure_memo_tests::{fixture as support_fixture, put_head, Fixture as SupportFixture};
use crate::canonical_commit::{support_key, SourceEffectSupport};

/// An ordinary (non-historical) support row of `record` by `source`.
fn ordinary(
    f: &SupportFixture,
    source: &elephant_types::RecordId,
    record: &elephant_types::RecordId,
    fingerprint: &str,
) -> SourceEffectSupport {
    SourceEffectSupport {
        space_id: "s".into(),
        source_id: source.clone(),
        source_revision: f.supports[1].source_revision.clone(),
        record_id: record.clone(),
        independent: true,
        record_fingerprint: crate::source_publication::stable_key(&[fingerprint]),
        last_commit_id: None,
        historical_origin: None,
        historical_unknown: None,
    }
}

fn key_of(support: &SourceEffectSupport) -> String {
    support_key(
        "s",
        &support.source_id,
        &support.source_revision,
        &support.record_id,
    )
}

async fn put_support(f: &SupportFixture, support: &SourceEffectSupport) {
    put(
        &f.client,
        "source_effect_support",
        &key_of(support),
        support,
        &support.source_id,
    )
    .await;
}

async fn delete_support(f: &SupportFixture, support: &SourceEffectSupport) {
    let key = key_of(support);
    if let Some(store) = f.client.embedded_store() {
        store
            .mutate(|tx| {
                let row = format!("source_effect_support:{key}");
                if tx
                    .extension_row_by_key("source_effect_support", &row)?
                    .is_some()
                {
                    tx.hard_delete_extension_row("source_effect_support", &row, "s")?;
                }
                Ok(())
            })
            .await
            .unwrap();
    } else {
        f.client
            .query_bind_checked(
                "DELETE $id;",
                crate::bindings! { "id" => crate::source_publication::control_thing("source_effect_support", &key) },
            )
            .await
            .unwrap();
    }
}

/// One fenced request: look up `record`, apply `change` (old heads untouched),
/// look up again. Returns both answers and the request's final disposition.
async fn population_change<'a>(
    f: &'a SupportFixture,
    record: &'a elephant_types::RecordId,
    memo: bool,
    change: &'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Sync),
) -> (Vec<String>, Result<(), String>) {
    let answers = Arc::new(Mutex::new(Vec::new()));
    let captured = answers.clone();
    let fenced = with_read_fence(f.client.clone(), async move {
        let reader = if memo {
            ReadEligibility::new(f.client.clone())
        } else {
            ReadEligibility::without_support_memo(f.client.clone())
        };
        let look = || async {
            let answer = reader
                .current_support("s", record)
                .await
                .map(|support| {
                    // Fingerprints only: fixtures differ in their random ids.
                    let mut keys: Vec<_> = support
                        .iter()
                        .map(|row| row.record_fingerprint.clone())
                        .collect();
                    keys.sort();
                    keys
                })
                .map_err(|error| error.to_string());
            captured.lock().unwrap().push(format!("{answer:?}"));
        };
        look().await;
        change().await;
        look().await;
        reader.verify_current().await
    })
    .await;
    let answers = answers.lock().unwrap().clone();
    (
        answers,
        fenced
            .and_then(|read| read)
            .map_err(|error| error.to_string()),
    )
}

/// RED on 39ada41 (absence cached across an insertion), GREEN with the
/// epoch-bound memo: within ONE fenced request, a cached absence followed by an
/// ordinary support for that record observes the new support.
#[tokio::test]
async fn cached_absence_then_added_ordinary_support_is_observed() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let record = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
        let added = ordinary(&f, &f.source, &record, "added");
        let change = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(put_support(&f, &added))
        };
        let (memo, memo_fence) = population_change(&f, &record, true, &change).await;
        delete_support(&f, &added).await;
        let (fresh, fresh_fence) = population_change(&f, &record, false, &change).await;
        assert_eq!(
            memo[0], "Ok([])",
            "{embedded}: the first lookup is an absence"
        );
        assert_ne!(
            memo[1], memo[0],
            "{embedded}: the added support is observed"
        );
        assert_eq!(memo, fresh, "{embedded}");
        assert_eq!(memo_fence, fresh_fence, "{embedded}");
    }
}

/// Addition, removal and replacement of a populated record's support with every
/// previously observed head unchanged: the memoized request answers and ends
/// exactly as the fresh one.
#[tokio::test]
async fn population_additions_removals_and_replacements_are_observed() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let record = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
        let base = ordinary(&f, &f.source, &record, "base");
        let other_source = elephant_types::RecordId::new_v4(elephant_types::TableName::Source);
        let second = ordinary(&f, &other_source, &record, "second");
        let mut replaced = base.clone();
        replaced.record_fingerprint = crate::source_publication::stable_key(&["replaced"]);
        for case in ["add", "remove", "replace"] {
            let mut memoized = None;
            for memo in [true, false] {
                // Same starting population for every run.
                delete_support(&f, &second).await;
                put_support(&f, &base).await;
                if case == "remove" {
                    put_support(&f, &second).await;
                }
                let change = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                    Box::pin(async {
                        match case {
                            "add" => put_support(&f, &second).await,
                            "remove" => delete_support(&f, &second).await,
                            _ => put_support(&f, &replaced).await,
                        }
                    })
                };
                let run = population_change(&f, &record, memo, &change).await;
                let label = format!("{embedded} {case} memo={memo}");
                assert_ne!(
                    run.0[0], run.0[1],
                    "{label}: the change is observed: {:?}",
                    run.0
                );
                if memo {
                    memoized = Some(run);
                } else {
                    assert_eq!(memoized.take(), Some(run), "{label}");
                }
            }
        }
    }
}

/// A source publication (the head advances to another generation) between two
/// lookups of a historical support: the memoized request answers and ends as
/// the fresh one; the head write is the epoch-rotating guard.
#[tokio::test]
async fn a_head_publication_between_lookups_is_observed() {
    for embedded in [false, true] {
        let mut runs = Vec::new();
        for memo in [true, false] {
            let f = support_fixture(embedded).await;
            let change = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                Box::pin(put_head(&f, "newer", "operation-newer"))
            };
            runs.push(population_change(&f, &f.record, memo, &change).await);
        }
        assert_eq!(runs[0], runs[1], "{embedded}");
    }
}

// ---- Final population fence (INT10_SUPPORT_MEMO_POPULATION_FENCE1, narrowed) --

/// One fenced request: look up `record` once, then apply `change`, if any, after
/// that last lookup. Returns the answer and the request's final disposition.
async fn last_lookup_then_change<'a>(
    f: &'a SupportFixture,
    record: &'a elephant_types::RecordId,
    memo: bool,
    change: Option<&'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Sync)>,
) -> (Vec<String>, Result<(), String>) {
    let answers = Arc::new(Mutex::new(Vec::new()));
    let captured = answers.clone();
    let fenced = with_read_fence(f.client.clone(), async move {
        let reader = if memo {
            ReadEligibility::new(f.client.clone())
        } else {
            ReadEligibility::without_support_memo(f.client.clone())
        };
        let answer = reader
            .current_support("s", record)
            .await
            .map(|support| {
                let mut keys: Vec<_> = support
                    .iter()
                    .map(|row| row.record_fingerprint.clone())
                    .collect();
                keys.sort();
                keys
            })
            .map_err(|error| error.to_string());
        captured.lock().unwrap().push(format!("{answer:?}"));
        if let Some(change) = change {
            change().await;
        }
        reader.verify_current().await
    })
    .await;
    let answers = answers.lock().unwrap().clone();
    (
        answers,
        fenced
            .and_then(|read| read)
            .map_err(|error| error.to_string()),
    )
}

/// RED on cf60185, GREEN here: a support-population write after the request's
/// last lookup, with every observed head unchanged, makes the final fence
/// refuse the response, for a cached absence and for a populated record alike,
/// memoized and fresh. Without the write both publish.
#[tokio::test]
async fn a_write_after_the_last_lookup_fails_the_final_fence() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let other_source = elephant_types::RecordId::new_v4(elephant_types::TableName::Source);
        for case in ["absence", "populated"] {
            let record = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
            if case == "populated" {
                put_support(&f, &ordinary(&f, &f.source, &record, "base")).await;
            }
            let added = ordinary(&f, &other_source, &record, "added");
            let change = || -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                Box::pin(put_support(&f, &added))
            };
            let mut runs = Vec::new();
            for memo in [true, false] {
                let label = format!("{embedded} {case} memo={memo}");
                let quiet = last_lookup_then_change(&f, &record, memo, None).await;
                assert!(quiet.1.is_ok(), "{label}: no write publishes: {quiet:?}");
                let written = last_lookup_then_change(&f, &record, memo, Some(&change)).await;
                assert_eq!(written.0, quiet.0, "{label}: answered before the write");
                let refused = written.1.clone().unwrap_err();
                assert!(
                    refused.contains("changed during read"),
                    "{label}: {refused}"
                );
                delete_support(&f, &added).await;
                runs.push(written);
            }
            assert_eq!(runs[0], runs[1], "{embedded} {case}: memoized equals fresh");
        }
    }
}

/// RED on cf60185 (with this hook): a support write between a lookup's epoch
/// read and its computation. The answer already contains the new support but is
/// bound to the older epoch, so the next lookup does not reuse it. Since R-A18
/// B3 the final fence rechecks the answers this read used instead of refusing
/// on the moved epoch alone: both answers already include the write and the
/// recheck finds the same answer, so the read is accepted, memoized and fresh.
/// It is the read a moment later; a read is a point-in-time view either way.
#[tokio::test]
async fn a_write_between_the_epoch_read_and_the_computation_is_rechecked_at_the_final_fence() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let record = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
        let other_source = elephant_types::RecordId::new_v4(elephant_types::TableName::Source);
        let added = ordinary(&f, &other_source, &record, "added");
        let (f, record) = (&f, &record);
        let mut runs = Vec::new();
        for memo in [true, false] {
            let label = format!("{embedded} memo={memo}");
            let (client, row) = (f.client.clone(), added.clone());
            let hook: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                put(
                    &client,
                    "source_effect_support",
                    &key_of(&row),
                    &row,
                    &row.source_id,
                )
                .await;
            });
            let stats = Arc::new(Mutex::new(Stats::default()));
            let captured = stats.clone();
            let run = SUPPORT_EPOCH_TEST_HOOK
                .scope(Arc::new(Mutex::new(Some(hook))), async {
                    let answers = Arc::new(Mutex::new(Vec::new()));
                    let into = answers.clone();
                    let fenced = with_read_fence(f.client.clone(), async move {
                        let reader = if memo {
                            ReadEligibility::new(f.client.clone())
                        } else {
                            ReadEligibility::without_support_memo(f.client.clone())
                        };
                        for _ in 0..2 {
                            let answer = reader
                                .current_support("s", record)
                                .await
                                .map(|support| support.len())
                                .map_err(|error| error.to_string());
                            into.lock().unwrap().push(format!("{answer:?}"));
                        }
                        *captured.lock().unwrap() = reader.support_memo_stats();
                        reader.verify_current().await
                    })
                    .await;
                    let answers = answers.lock().unwrap().clone();
                    (
                        answers,
                        fenced
                            .and_then(|read| read)
                            .map_err(|error| error.to_string()),
                    )
                })
                .await;
            // The hook ran after the sample and before the computation.
            assert_eq!(run.0, vec!["Ok(1)", "Ok(1)"], "{label}");
            assert_eq!(run.1, Ok(()), "{label}");
            // Bound to the pre-write epoch, the first answer is never reused.
            assert_eq!(stats.lock().unwrap().reused, 0, "{label}");
            delete_support(f, &added).await;
            runs.push(run);
        }
        assert_eq!(runs[0], runs[1], "{embedded}: memoized equals fresh");
    }
}
