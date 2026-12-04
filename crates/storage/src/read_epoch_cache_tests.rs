//! Request epoch-cache controls: values bound to unchanged per-space epochs,
//! served only inside a projection, first observations kept, final fences full,
//! the declared A-to-B-to-A outcome. Synthetic rows are test authority only.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]
use super::historical_support_tests::put;
use super::pure_memo_tests::{fixture, put_head};
use super::*;
use crate::canonical_commit::CanonicalRepository;
use crate::read_epoch_cache::EpochCache;
use crate::source_publication::head_key;

fn outcome<T>(result: StorageResult<T>) -> Result<(), String> {
    result.map(|_| ()).map_err(|error| error.to_string())
}

async fn current_head(f: &super::pure_memo_tests::Fixture) -> SourceHead {
    SourcePublicationRepository::new(f.client.clone())
        .head("s", &f.source)
        .await
        .unwrap()
        .unwrap()
}

async fn restore_head(f: &super::pure_memo_tests::Fixture, head: &SourceHead) {
    put(
        &f.client,
        "source_head",
        &head_key("s", &f.source),
        head,
        &f.source,
    )
    .await;
}

#[test]
fn a_fill_whose_bracket_moved_is_not_retained() {
    let cache = Arc::new(EpochCache::default());
    // Outside a projection nothing is served or retained.
    cache.fill_head("s", "a".into(), "e1", Some("e1"), None);
    assert_eq!(cache.retained(), (0, 0));
    assert!(cache.head("s", "a").is_none());
    let projection = EpochCache::enter(&cache);
    cache.fill_head("s", "a".into(), "e1", Some("e1"), None);
    assert_eq!(cache.head("s", "a"), Some(None), "absence is a value");
    // The epoch moved during the read: drop, rebind to the newer token only.
    cache.fill_head("s", "b".into(), "e1", Some("e2"), None);
    assert_eq!(cache.retained(), (0, 0));
    assert_eq!(cache.token("s").as_deref(), Some("e2"));
    // An unreadable after-token keeps the space uncached.
    cache.fill_source("s", "a".into(), "e2", None, None);
    assert_eq!(cache.retained(), (0, 0));
    assert!(cache.token("s").is_none());
    // A boundary with a changed or missing token drops the space.
    cache.fill_head("s", "a".into(), "e3", Some("e3"), None);
    cache.confirm("s", Some("e3"));
    assert_eq!(cache.retained(), (1, 0));
    cache.confirm("s", Some("e4"));
    assert_eq!(cache.retained(), (0, 0));
    cache.fill_head("s", "a".into(), "e4", Some("e4"), None);
    cache.confirm("s", None);
    assert_eq!(cache.retained(), (0, 0));
    drop(projection);
    assert!(!cache.active());
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the head move and both fences."
)]
async fn a_head_move_is_seen_at_the_next_boundary_and_still_conflicts() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let cached = ReadEligibility::new(f.client.clone());
        let plain = ReadEligibility::without_epoch_cache(f.client.clone());
        let _a = EpochCache::enter(&cached.epoch_cache);
        let _b = EpochCache::enter(&plain.epoch_cache);
        for reader in [&cached, &plain] {
            reader.head("s", &f.source).await.unwrap();
        }
        assert_eq!(cached.epoch_cache.retained(), (1, 0));
        assert_eq!(plain.epoch_cache.retained(), (0, 0));
        put_head(&f, "moved", "moved-operation").await;
        // Within the record the cached reader serves its bound value.
        assert!(cached.head("s", &f.source).await.is_ok());
        assert!(plain.head("s", &f.source).await.is_err());
        // The next record boundary drops the entry; the fresh read is still
        // compared against the first observation.
        cached.confirm_cache_tokens().await;
        assert_eq!(cached.epoch_cache.retained(), (0, 0));
        let stats = cached.epoch_cache.stats();
        assert_eq!((stats.fills, stats.hits, stats.revalidations), (1, 1, 1));
        assert_eq!(
            plain.epoch_cache.stats(),
            crate::read_epoch_cache::Stats::default()
        );
        assert_eq!(
            outcome(cached.head("s", &f.source).await),
            outcome(plain.head("s", &f.source).await)
        );
        assert!(cached.head("s", &f.source).await.is_err());
        // Final fences are full and uncached.
        assert!(cached.verify_current().await.is_err());
        assert!(plain.verify_current().await.is_err());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through both head writes."
)]
async fn a_to_b_to_a_revalidates_fresh_and_succeeds_as_declared() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let original = current_head(&f).await;
        let cached = ReadEligibility::new(f.client.clone());
        let plain = ReadEligibility::without_epoch_cache(f.client.clone());
        let _a = EpochCache::enter(&cached.epoch_cache);
        for reader in [&cached, &plain] {
            reader.head("s", &f.source).await.unwrap();
        }
        let before = cached.cache_token_now("s").await.unwrap();
        put_head(&f, "moved", "moved-operation").await;
        restore_head(&f, &original).await;
        let after = cached.cache_token_now("s").await.unwrap();
        assert_ne!(before, after, "both writes rotate the epoch");
        cached.confirm_cache_tokens().await;
        assert_eq!(cached.epoch_cache.retained(), (0, 0));
        // The weaker contract: a changed token is not a conflict by itself.
        assert_eq!(
            cached.head("s", &f.source).await.unwrap(),
            Some(original.clone())
        );
        assert!(cached.verify_current().await.is_ok());
        assert!(plain.verify_current().await.is_ok());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the failed and repaired reads."
)]
async fn errors_and_tokenless_reads_are_never_retained() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let original = current_head(&f).await;
        let reader = ReadEligibility::new(f.client.clone());
        let _projection = EpochCache::enter(&reader.epoch_cache);
        put(
            &f.client,
            "source_head",
            &head_key("s", &f.source),
            &"not a head",
            &f.source,
        )
        .await;
        assert!(reader.head("s", &f.source).await.is_err());
        assert_eq!(reader.epoch_cache.retained(), (0, 0));
        restore_head(&f, &original).await;
        assert_eq!(
            reader.head("s", &f.source).await.unwrap(),
            Some(original.clone())
        );
        // A space without an epoch has no token: its reads stay fresh.
        assert!(reader.cache_token_now("empty").await.is_none());
        assert!(reader.head("empty", &f.source).await.unwrap().is_none());
        assert!(reader
            .source_row("empty", &f.source)
            .await
            .unwrap()
            .is_none());
        assert!(reader.epoch_cache.token("empty").is_none());
        assert_eq!(reader.epoch_cache.retained(), (1, 0));
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the source change."
)]
async fn outside_a_projection_reads_are_fresh_and_unrecorded() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        assert!(reader.source_row("s", &f.source).await.unwrap().is_some());
        reader.head("s", &f.source).await.unwrap();
        assert_eq!(reader.epoch_cache.retained(), (0, 0));
        assert!(reader.observed_source_rows.lock().unwrap().is_empty());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the source change."
)]
async fn the_final_fence_rechecks_every_cached_source_row_in_full() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        let projection = EpochCache::enter(&reader.epoch_cache);
        let mut source = reader.source_row("s", &f.source).await.unwrap().unwrap();
        assert_eq!(reader.epoch_cache.retained(), (0, 1));
        drop(projection);
        assert!(reader.verify_current().await.is_ok());
        source.external_id = Some("changed".into());
        crate::SourceRepository::new(f.client.clone())
            .update("s", &f.source, source)
            .await
            .unwrap();
        let fence = outcome(reader.verify_current().await);
        assert_eq!(
            fence,
            Err(
                crate::StorageError::Conflict("Source changed during read; retry".into())
                    .to_string()
            )
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the head move."
)]
async fn receipt_authority_through_the_cache_is_observed_and_fenced() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        let commit = f.supports[1].last_commit_id.clone().unwrap();
        let canonical = CanonicalRepository::new(f.client.clone());
        let projection = EpochCache::enter(&reader.epoch_cache);
        for _ in 0..2 {
            assert!(canonical
                .receipt_read_only_memo("s", &commit, &reader, &reader.pure_memo)
                .await
                .unwrap()
                .is_some());
        }
        assert_eq!(reader.epoch_cache.retained(), (1, 1));
        drop(projection);
        put_head(&f, "moved", "moved-operation").await;
        assert!(reader.verify_current().await.is_err());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the head move."
)]
async fn a_nested_tail_skips_only_under_the_watermark_epochs() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        let _projection = EpochCache::enter(&reader.epoch_cache);
        reader.head("s", &f.source).await.unwrap();
        assert!(reader.epoch_cache.watermark().is_none());
        reader.verify_nested().await.unwrap();
        let watermark = reader.epoch_cache.watermark().unwrap();
        assert_eq!(
            watermark.get("s").cloned(),
            reader.cache_token_now("s").await
        );
        reader.verify_nested().await.unwrap();
        let stats = reader.epoch_cache.stats();
        assert_eq!((stats.nested_full, stats.nested_skips), (1, 1));
        put_head(&f, "moved", "moved-operation").await;
        // The epoch moved: the nested tail is the full check again.
        assert!(reader.verify_nested().await.is_err());
        assert!(reader.epoch_cache.watermark().is_none());
        let plain = ReadEligibility::without_epoch_cache(f.client.clone());
        plain.head("s", &f.source).await.unwrap();
        plain.verify_nested().await.unwrap();
        assert!(
            plain.epoch_cache.watermark().is_none(),
            "disabled never skips"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through both authorization orders."
)]
async fn a_cache_hit_never_widens_authorization() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let source = crate::SourceRepository::new(f.client.clone())
            .get("s", &f.source)
            .await
            .unwrap()
            .unwrap();
        let root = BaseFields::new(f.record.clone(), "s".into(), "fixture".into());
        let allow = |_: &BaseFields| true;
        let deny_sources = |base: &BaseFields| base.id.table() != TableName::Source;
        let allow: &ReadAuthorization<'_> = &allow;
        let deny_sources: &ReadAuthorization<'_> = &deny_sources;
        for order in [[allow, deny_sources], [deny_sources, allow]] {
            let cached = ReadEligibility::new(f.client.clone());
            let plain = ReadEligibility::without_epoch_cache(f.client.clone());
            let _projection = EpochCache::enter(&cached.epoch_cache);
            for authorize in order {
                assert_eq!(
                    cached.base_support(&root, authorize).await.unwrap(),
                    plain.base_support(&root, authorize).await.unwrap()
                );
                assert_eq!(
                    cached.source(&source, authorize).await.unwrap(),
                    plain.source(&source, authorize).await.unwrap()
                );
                assert_eq!(
                    outcome(cached.project_in_batch(source.clone(), authorize).await),
                    outcome(plain.project_in_batch(source.clone(), authorize).await)
                );
            }
            assert!(cached.epoch_cache.retained() != (0, 0));
        }
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture store alive through both request scopes."
)]
async fn the_epoch_cache_is_scoped_to_one_request() {
    let f = fixture(true).await;
    let first = ReadEligibility::new(f.client.clone());
    let second = ReadEligibility::new(f.client.clone());
    assert!(!Arc::ptr_eq(&first.epoch_cache, &second.epoch_cache));
    let shared = with_read_fence(f.client.clone(), async {
        let a = ReadEligibility::new(f.client.clone());
        let b = ReadEligibility::new(f.client.clone());
        Arc::ptr_eq(&a.epoch_cache, &b.epoch_cache)
            && Arc::ptr_eq(&a.observed_source_rows, &b.observed_source_rows)
    })
    .await
    .unwrap();
    assert!(shared, "adapters in one fenced request share it");
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the head move."
)]
async fn outside_a_projection_a_nested_tail_is_the_full_check() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        reader.head("s", &f.source).await.unwrap();
        reader.verify_nested().await.unwrap();
        assert!(reader.epoch_cache.watermark().is_none());
        assert_eq!(reader.epoch_cache.stats().nested_full, 0);
        put_head(&f, "moved", "moved-operation").await;
        assert!(reader.verify_nested().await.is_err());
    }
}
