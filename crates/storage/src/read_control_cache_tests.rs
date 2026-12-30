//! Control-payload cache controls: inside one fenced read request every commit
//! receipt and publication manifest is read from the store once, reads equal
//! uncached reads (items, truncation, observations, errors), and the final
//! fence refuses a response whose receipt changed, appeared or disappeared
//! after its first read. Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::large_futures,
    clippy::significant_drop_tightening,
    clippy::panic
)]
use super::closure_memo_tests::{allow_all, fixture, observed, ROOTS};
use super::historical_support_tests::put;
use super::pure_memo_tests::{fixture as support_fixture, Fixture as SupportFixture};
use super::*;
use crate::canonical_commit::CanonicalCommitReceipt;
use crate::read_control_cache::{ControlCache, Stats};
use crate::source_publication::stable_key;
use elephant_types::records::Event;

#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    items: Vec<String>,
    truncated: bool,
    observed: String,
}

/// One fenced read shaped like `filter_first`, with or without the request's
/// control-payload cache. Returns the outcome and the payload counters.
async fn run(
    storage: &StorageClient,
    roots: &[Event],
    authorize: &ReadAuthorization<'_>,
    cached: bool,
    wanted: usize,
) -> (Result<Outcome, String>, Stats) {
    let stats = Arc::new(Mutex::new(Stats::default()));
    let captured = stats.clone();
    let read = async move {
        let reader = ReadEligibility::new(storage.clone());
        let read = async {
            let mut items = Vec::new();
            for root in roots {
                if items.len() > wanted {
                    break;
                }
                if let Some(visible) = reader.project_in_batch(root.clone(), authorize).await? {
                    items.push(visible.base.id.to_string());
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
        *captured.lock().unwrap() = control_cache_stats().unwrap();
        read
    };
    let fenced = if cached {
        with_read_fence(storage.clone(), read).await
    } else {
        with_read_fence_without_control_cache(storage.clone(), read).await
    };
    let stats = *stats.lock().unwrap();
    (
        fenced
            .and_then(|read| read)
            .map_err(|error| error.to_string()),
        stats,
    )
}

#[tokio::test]
async fn cached_control_payloads_equal_uncached_reads_and_are_read_once_per_row() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let manual = f.manual.base.id.clone();
        let deny_manual = move |base: &BaseFields| base.id != manual;
        let mixed: Vec<Event> = f
            .shared
            .iter()
            .zip(&f.dependent)
            .flat_map(|(a, b)| [a.clone(), b.clone()])
            .collect();
        let authorizations: [(&str, &ReadAuthorization<'_>); 2] =
            [("allow", &allow_all), ("deny-manual", &deny_manual)];
        for (label, authorize) in authorizations {
            for (roots, name) in [
                (&f.shared, "shared"),
                (&f.dependent, "dependent"),
                (&mixed, "mixed"),
            ] {
                for wanted in [usize::MAX - 1, 3, 1] {
                    let case = format!("{embedded} {label} {name} {wanted}");
                    let (plain, uncached) = run(&f.storage, roots, authorize, false, wanted).await;
                    let (cached, stats) = run(&f.storage, roots, authorize, true, wanted).await;
                    assert!(plain.is_ok(), "{case}: {plain:?}");
                    assert_eq!(cached, plain, "{case}");
                    // Never more store reads than uncached; nothing reused uncached.
                    assert_eq!(uncached.reused, 0, "{case}");
                    assert!(
                        stats.fetched <= uncached.fetched,
                        "{case}: {stats:?} {uncached:?}"
                    );
                }
            }
        }
        let (_, stats) = run(&f.storage, &f.shared, &allow_all, true, ROOTS).await;
        let (_, uncached) = run(&f.storage, &f.shared, &allow_all, false, ROOTS).await;
        assert!(
            stats.reused > 0 && stats.fetched < uncached.fetched,
            "{embedded}: the fixture reuses payloads: {stats:?} {uncached:?}"
        );
    }
}

/// The current historical support's commit receipt of the support fixture.
fn receipt_row(f: &SupportFixture) -> String {
    stable_key(&["s", f.supports[1].last_commit_id.as_deref().unwrap()])
}

async fn read_receipt(f: &SupportFixture) -> Option<CanonicalCommitReceipt> {
    SourcePublicationRepository::new(f.client.clone())
        .read_control_payload_fresh("source_commit_receipt", &receipt_row(f), "s")
        .await
        .unwrap()
        .map(|payload| crate::source_publication::decode_payload(&payload).unwrap())
}

async fn delete_receipt(f: &SupportFixture) {
    let row = receipt_row(f);
    if let Some(store) = f.client.embedded_store() {
        store
            .mutate(|tx| {
                tx.hard_delete_extension_row(
                    "source_commit_receipt",
                    &format!("source_commit_receipt:{row}"),
                    "s",
                )?;
                Ok(())
            })
            .await
            .unwrap();
    } else {
        f.client
            .query_bind_checked(
                "DELETE $id;",
                crate::bindings! { "id" => crate::source_publication::control_thing("source_commit_receipt", &row) },
            )
            .await
            .unwrap();
    }
}

/// One fenced request: look up the fixture record's current support, apply
/// `change`, end. Returns the request's disposition.
async fn lookup_then<'a>(
    f: &'a SupportFixture,
    change: Option<
        &'a (dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>
                 + Sync),
    >,
) -> Result<String, String> {
    let fenced = with_read_fence(f.client.clone(), async move {
        let reader = ReadEligibility::new(f.client.clone());
        let answer = reader
            .current_support("s", &f.record)
            .await
            .map(|support| support.len());
        if let Some(change) = change {
            change().await;
        }
        reader.verify_current().await?;
        answer
    })
    .await;
    fenced
        .and_then(|read| read)
        .map(|count| format!("{count}"))
        .map_err(|error| error.to_string())
}

/// RED on the int-12 base, GREEN here: the receipt behind a current historical
/// support is replaced or deleted after the request read it. Receipts do not
/// rotate the canonical epoch, so only the control-payload recheck sees it.
#[tokio::test]
async fn a_receipt_changed_after_its_first_read_fails_the_final_fence() {
    for embedded in [false, true] {
        for case in ["replace", "delete"] {
            let f = support_fixture(embedded).await;
            let label = format!("{embedded} {case}");
            let quiet = lookup_then(&f, None).await;
            assert_eq!(quiet, Ok("1".into()), "{label}: no write publishes");
            let original = read_receipt(&f).await.unwrap();
            let change =
                || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
                    Box::pin(async {
                        if case == "replace" {
                            let mut changed = original.clone();
                            changed.input_fingerprint = "changed".into();
                            put(
                                &f.client,
                                "source_commit_receipt",
                                &receipt_row(&f),
                                &changed,
                                &f.source,
                            )
                            .await;
                        } else {
                            delete_receipt(&f).await;
                        }
                    })
                };
            let refused = lookup_then(&f, Some(&change)).await.unwrap_err();
            assert!(
                refused.contains("Publication control row changed during read"),
                "{label}: {refused}"
            );
        }
    }
}

/// RED on the int-12 base, GREEN here: a receipt absent at its first read and
/// written before the fence. The fence refuses, not the stale verdict.
#[tokio::test]
async fn a_receipt_absent_at_its_first_read_then_written_fails_the_final_fence() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let original = read_receipt(&f).await.unwrap();
        delete_receipt(&f).await;
        let absent = lookup_then(&f, None).await;
        assert!(
            absent.is_err(),
            "{embedded}: no receipt, no current support: {absent:?}"
        );
        let row = receipt_row(&f);
        let restore = || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(put(
                &f.client,
                "source_commit_receipt",
                &row,
                &original,
                &f.source,
            ))
        };
        let refused = lookup_then(&f, Some(&restore)).await.unwrap_err();
        assert!(
            refused.contains("Publication control row changed during read"),
            "{embedded}: {refused}"
        );
        // Restored: the next request starts afresh and publishes.
        assert_eq!(lookup_then(&f, None).await, Ok("1".into()), "{embedded}");
    }
}

/// Without the cache the same change publishes: the recheck covers exactly the
/// rows the cache serves, and readers outside a request never retain.
#[tokio::test]
async fn uncached_and_outside_reads_are_fresh_and_never_retained() {
    let f = support_fixture(false).await;
    let original = read_receipt(&f).await.unwrap();
    let mut changed = original.clone();
    changed.input_fingerprint = "changed".into();
    let fenced = with_read_fence_without_control_cache(f.client.clone(), async {
        let reader = ReadEligibility::new(f.client.clone());
        let first = reader
            .current_support("s", &f.record)
            .await
            .map(|s| s.len());
        put(
            &f.client,
            "source_commit_receipt",
            &receipt_row(&f),
            &changed,
            &f.source,
        )
        .await;
        let stats = control_cache_stats().unwrap();
        (first, stats)
    })
    .await
    .unwrap();
    assert_eq!(fenced.0.unwrap(), 1);
    assert_eq!(fenced.1.reused, 0);
    // Outside a request: every read is the store's current row.
    let publication = SourcePublicationRepository::new(f.client.clone());
    let row = receipt_row(&f);
    let before = publication
        .read_control_payload("source_commit_receipt", &row, "s")
        .await
        .unwrap();
    put(
        &f.client,
        "source_commit_receipt",
        &row,
        &original,
        &f.source,
    )
    .await;
    let after = publication
        .read_control_payload("source_commit_receipt", &row, "s")
        .await
        .unwrap();
    assert_ne!(before, after);
    assert!(control_cache_stats().is_none());
}

#[tokio::test]
async fn errors_other_tables_and_other_datastores_are_never_retained() {
    let cache = ControlCache::request(1);
    let table = "source_commit_receipt";
    let failing = async { Err(crate::StorageError::DataIntegrityError("fixture".into())) };
    assert!(cache.payload(1, table, "s", "r", failing).await.is_err());
    let first = async { Ok(Some("a".to_owned())) };
    assert_eq!(
        cache.payload(1, table, "s", "r", first).await.unwrap(),
        Some("a".into())
    );
    let unexpected = async { Err(crate::StorageError::DataIntegrityError("not called".into())) };
    assert_eq!(
        cache.payload(1, table, "s", "r", unexpected).await.unwrap(),
        Some("a".into())
    );
    // Absence is a retained first read too.
    let absent = async { Ok(None) };
    assert_eq!(
        cache.payload(1, table, "s", "gone", absent).await.unwrap(),
        None
    );
    let unexpected = async { Err(crate::StorageError::DataIntegrityError("not called".into())) };
    assert_eq!(
        cache
            .payload(1, table, "s", "gone", unexpected)
            .await
            .unwrap(),
        None
    );
    // Other rows, spaces, tables and datastores are fetched.
    for (incarnation, table, space, row) in [
        (1, "source_commit_receipt", "s", "other"),
        (1, "source_commit_receipt", "other", "r"),
        (1, "source_publication_manifest", "s", "r"),
        (1, "source_head", "s", "r"),
        (2, "source_commit_receipt", "s", "r"),
    ] {
        let fetched = async { Err(crate::StorageError::DataIntegrityError("fetched".into())) };
        assert!(
            cache
                .payload(incarnation, table, space, row, fetched)
                .await
                .is_err(),
            "{incarnation} {table} {space} {row}"
        );
    }
    let head = async { Ok(Some("h".to_owned())) };
    assert!(cache
        .payload(1, "source_head", "s", "r", head)
        .await
        .is_ok());
    let names: Vec<_> = cache
        .retained()
        .into_iter()
        .map(|(key, _)| (key.table, key.row))
        .collect();
    assert_eq!(
        names,
        vec![
            ("source_commit_receipt", "gone".to_owned()),
            ("source_commit_receipt", "r".to_owned())
        ]
    );
    assert_eq!(
        cache.stats(),
        Stats {
            fetched: 9,
            reused: 2
        }
    );
    // The default (outside a request) retains nothing.
    let outside = ControlCache::default();
    let first = async { Ok(Some("a".to_owned())) };
    assert!(outside.payload(1, table, "s", "r", first).await.is_ok());
    assert!(outside.retained().is_empty());
}

#[tokio::test]
async fn prefetch_reads_only_missing_rows_once_and_retains_them_as_first_reads() {
    let cache = ControlCache::request(1);
    let table = "source_commit_receipt";
    let first = async { Ok(Some("a".to_owned())) };
    cache.payload(1, table, "s", "a", first).await.unwrap();
    let rows: Vec<String> = ["a", "b", "c", "b"].map(String::from).to_vec();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let got = cache
        .prefetch(1, table, "s", &rows, |missing| async move {
            seen.lock().unwrap().push(missing.clone());
            Ok(missing
                .iter()
                .map(|row| (row != "c").then(|| format!("{row}-fresh")))
                .collect())
        })
        .await
        .unwrap()
        .unwrap();
    // One store read, of the missing rows only; "a" stays its first read.
    assert_eq!(
        *asked.lock().unwrap(),
        vec![vec!["b".to_owned(), "c".to_owned()]]
    );
    assert_eq!(
        got,
        vec![
            Some("a".into()),
            Some("b-fresh".into()),
            None,
            Some("b-fresh".into())
        ]
    );
    // Later reads are served from the cache, absence included.
    for (row, expected) in [("b", Some("b-fresh".to_owned())), ("c", None)] {
        let unexpected =
            async { Err(crate::StorageError::DataIntegrityError("not called".into())) };
        assert_eq!(
            cache.payload(1, table, "s", row, unexpected).await.unwrap(),
            expected
        );
    }
    // Nothing missing: no store read.
    let none = cache
        .prefetch(1, table, "s", &rows, |_| async {
            panic!("no read expected")
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(none, got);
    // A failed prefetch retains nothing; other tables and datastores are not served.
    let failed = cache
        .prefetch(1, table, "s", &["d".to_owned()], |_| async {
            Err(crate::StorageError::DataIntegrityError("fixture".into()))
        })
        .await
        .unwrap();
    assert!(failed.is_err());
    assert!(!cache.retained().iter().any(|(key, _)| key.row == "d"));
    for (incarnation, table) in [(2, "source_commit_receipt"), (1, "source_head")] {
        assert!(cache
            .prefetch(incarnation, table, "s", &rows, |_| async {
                panic!("no read expected")
            })
            .await
            .is_none());
    }
    assert!(ControlCache::default()
        .prefetch(1, "source_commit_receipt", "s", &rows, |_| async {
            panic!("no read expected")
        })
        .await
        .is_none());
}

/// Computing a record's current support inside a request prefetches its
/// historical receipts and manifests: the later proofs are served from them,
/// and every answer equals the uncached request's.
#[tokio::test]
async fn current_support_prefetches_its_receipts_and_manifests() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let mut runs = Vec::new();
        for cached in [true, false] {
            let read = async {
                let reader = ReadEligibility::new(f.client.clone());
                let mut answers = Vec::new();
                for _ in 0..3 {
                    answers.push(
                        reader
                            .current_support("s", &f.record)
                            .await
                            .map(|s| s.len())
                            .map_err(|e| e.to_string()),
                    );
                    for support in &f.supports {
                        answers.push(
                            reader
                                .historical_support_is_current(support)
                                .await
                                .map(usize::from)
                                .map_err(|e| e.to_string()),
                        );
                    }
                }
                (answers, control_cache_stats().unwrap())
            };
            let fenced = if cached {
                with_read_fence(f.client.clone(), read).await
            } else {
                with_read_fence_without_control_cache(f.client.clone(), read).await
            };
            runs.push(fenced.map_err(|e| e.to_string()));
        }
        let (cached, uncached) = (runs[0].as_ref().unwrap(), runs[1].as_ref().unwrap());
        assert_eq!(cached.0, uncached.0, "{embedded}");
        // Fewer store reads, the proofs served from the prefetched rows.
        assert!(
            cached.1.fetched < uncached.1.fetched,
            "{embedded}: {:?} {:?}",
            cached.1,
            uncached.1
        );
        assert!(cached.1.reused > 0, "{embedded}: {:?}", cached.1);
    }
}

#[tokio::test]
async fn review_controls_batch_by_table_and_refuse_changed_bindings() {
    use crate::source_publication_manifest as manifest;
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let mut mappings = Vec::new();
        for generation in ["first", "second", "third"] {
            let publication =
                super::historical_support_tests::manifest(&f.source, &f.record, generation);
            let mapping = publication.documents[0].clone();
            for (table, id) in [
                (manifest::REVISION_TABLE, &mapping.doc_revision_id),
                (manifest::DOCUMENT_TABLE, &mapping.doc_id),
            ] {
                put(
                    &f.client,
                    table,
                    &manifest::mapping_key("s", id),
                    &mapping,
                    &f.source,
                )
                .await;
            }
            mappings.push(mapping);
        }
        let revisions = mappings.iter().map(|m| m.doc_revision_id.clone()).collect();
        let fenced = with_read_fence(f.client.clone(), async {
            let reader = ReadEligibility::new(f.client.clone());
            reader.prefetch_review_controls("s", &revisions).await;
            let first = control_cache_stats().unwrap();
            assert_eq!(first.fetched, 6);
            reader.prefetch_review_controls("s", &revisions).await;
            let repo = SourcePublicationManifestRepository::new(f.client.clone());
            for mapping in &mappings {
                assert_eq!(
                    repo.source_revision_for_document_revision("s", &mapping.doc_revision_id)
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(mapping)
                );
                assert_eq!(
                    repo.source_revision_for_document("s", &mapping.doc_id)
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(mapping)
                );
                assert!(repo
                    .completion("s", &mapping.publication)
                    .await
                    .unwrap()
                    .is_none());
                assert!(SourcePublicationRepository::new(f.client.clone())
                    .revision_at_publication("s", &mapping.publication)
                    .await
                    .unwrap()
                    .is_none());
            }
            let after = control_cache_stats().unwrap();
            assert_eq!(after.fetched, first.fetched);
            assert!(after.reused >= 12);
            put(
                &f.client,
                manifest::DOCUMENT_TABLE,
                &manifest::mapping_key("s", &mappings[0].doc_id),
                &mappings[1],
                &f.source,
            )
            .await;
        })
        .await;
        assert!(matches!(fenced, Err(crate::StorageError::Conflict(_))));
    }
}

/// A first read of a row that lands while a prefetch is reading it stays the
/// request's value: the prefetch serves it and does not replace it.
#[tokio::test]
async fn a_concurrent_first_read_wins_over_a_prefetch() {
    let cache = ControlCache::request(1);
    let table = "source_commit_receipt";
    let rows = vec!["b".to_owned()];
    let got = cache
        .prefetch(1, table, "s", &rows, |missing| {
            let cache = &cache;
            async move {
                let first = async { Ok(Some("b-first".to_owned())) };
                cache.payload(1, table, "s", "b", first).await.unwrap();
                Ok(missing
                    .iter()
                    .map(|_| Some("b-prefetched".to_owned()))
                    .collect())
            }
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, vec![Some("b-first".to_owned())]);
    let unexpected = async { Err(crate::StorageError::DataIntegrityError("not called".into())) };
    assert_eq!(
        cache.payload(1, table, "s", "b", unexpected).await.unwrap(),
        Some("b-first".to_owned())
    );
}
