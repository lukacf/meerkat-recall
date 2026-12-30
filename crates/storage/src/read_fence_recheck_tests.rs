//! B3 slow-path invariants of the read fence (R-A18). A moved space epoch
//! alone no longer refuses a read; a read is refused only when something it
//! observed changed: a support row, a returned row or a snapshot closure node.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::large_futures,
    clippy::significant_drop_tightening
)]
use super::closure_memo_tests::{allow_all, entity, fixture, SPACE};
use super::historical_support_tests::put;
use super::pure_memo_tests::fixture as support_fixture;
use super::*;
use crate::canonical_commit::{support_key, SourceEffectSupport};
use crate::EntityRepository;
use elephant_types::records::Event;
use std::future::Future;
use std::pin::Pin;

type Edit<'a> = &'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Sync);

/// One fenced read of `roots` in order, with `edit` after the first root.
/// Returns the visible ids, or the refusal.
async fn read_roots(
    storage: &StorageClient,
    roots: &[Event],
    edit: Edit<'_>,
) -> Result<Vec<String>, String> {
    with_read_fence(storage.clone(), async move {
        let reader = ReadEligibility::new(storage.clone());
        let mut items = Vec::new();
        for (index, root) in roots.iter().enumerate() {
            if let Some(visible) = reader.project_in_batch(root.clone(), &allow_all).await? {
                items.push(visible.base.id.to_string());
            }
            if index == 0 {
                edit().await;
            }
        }
        reader.verify_current().await?;
        StorageResult::Ok(items)
    })
    .await
    .and_then(|read| read)
    .map_err(|error| error.to_string())
}

/// (1) A write the read never observed leaves it unrefused.
#[tokio::test]
async fn an_unrelated_write_during_a_read_leaves_it_unrefused() {
    for embedded in [false, true] {
        let f = fixture(embedded).await;
        let storage = f.storage.clone();
        let unrelated = move || -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let storage = storage.clone();
            Box::pin(async move {
                EntityRepository::new(storage)
                    .create(entity("Unrelated household write"))
                    .await
                    .unwrap();
            })
        };
        let quiet = || -> Pin<Box<dyn Future<Output = ()> + Send>> { Box::pin(async {}) };
        let expected = read_roots(&f.storage, &f.shared, &quiet).await.unwrap();
        let read = read_roots(&f.storage, &f.shared, &unrelated).await;
        assert_eq!(read, Ok(expected), "{embedded}");
    }
}

/// (2) A support row of a record the read looked up, changed mid-read,
/// refuses it.
#[tokio::test]
async fn a_support_row_change_during_a_read_refuses_it() {
    for embedded in [false, true] {
        let f = support_fixture(embedded).await;
        let record = elephant_types::RecordId::new_v4(elephant_types::TableName::Entity);
        let added = SourceEffectSupport {
            space_id: "s".into(),
            source_id: f.source.clone(),
            source_revision: f.supports[1].source_revision.clone(),
            record_id: record.clone(),
            independent: true,
            record_fingerprint: crate::source_publication::stable_key(&["added"]),
            last_commit_id: None,
            historical_origin: None,
            historical_unknown: None,
        };
        let key = support_key("s", &added.source_id, &added.source_revision, &record);
        let read = with_read_fence(f.client.clone(), async {
            let reader = ReadEligibility::new(f.client.clone());
            let epoch = reader.observe_support_epoch("s").await?.unwrap();
            reader.support_memo.seed_originals(
                f.client.incarnation_id(),
                "s",
                &epoch,
                BTreeMap::from([(record.clone(), Vec::new())]),
            );
            let before = reader.current_support("s", &record).await?;
            assert!(before.is_empty());
            let review = ReadEligibility::review_input(f.client.clone());
            assert_eq!(
                review
                    .support_memo
                    .original(f.client.incarnation_id(), "s", &record),
                Some((epoch.clone(), Vec::new()))
            );
            assert!(review.current_support("s", &record).await?.is_empty());
            assert_eq!(review.support_memo.stats().computed, 1);
            put(
                &f.client,
                "source_effect_support",
                &key,
                &added,
                &added.source_id,
            )
            .await;
            // Neither a fresh projection nor the fence may reuse the
            // prefetched absence once the record has gained support.
            assert_eq!(
                reader.projection_support("s", &record, None).await?.len(),
                1
            );
            assert_eq!(
                review.projection_support("s", &record, None).await?.len(),
                1
            );
            reader.verify_current().await?;
            StorageResult::Ok(before.len())
        })
        .await
        .and_then(|read| read);
        let refused = read.expect_err("a changed support row must refuse the read");
        assert!(
            refused.to_string().contains("changed during read"),
            "{embedded}: {refused}"
        );
    }
}

/// (3) A returned row edited mid-read refuses the read, even when its
/// support is unchanged.
#[tokio::test]
async fn a_returned_row_edited_during_a_read_refuses_it() {
    for embedded in [false, true] {
        let f = fixture(embedded).await;
        let entities = EntityRepository::new(f.storage.clone());
        let mut native = entity("Native row");
        native.base.provenance.sources = vec![f.manual.base.id.clone()];
        let native = entities.create(native).await.unwrap();
        let read = with_read_fence(f.storage.clone(), async {
            let reader = ReadEligibility::new(f.storage.clone());
            let visible = reader.project(native.clone(), &allow_all).await?;
            let mut edited = native.clone();
            edited.display_name = "Renamed mid-read".into();
            entities
                .update(SPACE, &native.base.id, edited)
                .await
                .unwrap();
            reader.verify_current().await?;
            StorageResult::Ok(visible.map(|row| row.display_name))
        })
        .await
        .and_then(|read| read);
        let refused = read.expect_err("an edited returned row must refuse the read");
        assert!(
            refused.to_string().contains("changed during read"),
            "{embedded}: {refused}"
        );
    }
}

#[tokio::test]
async fn ranked_discovery_fences_an_edit_before_projection() {
    for embedded in [false, true] {
        let f = fixture(embedded).await;
        let entities = EntityRepository::new(f.storage.clone());
        let mut native = entity("Stored candidate");
        native.base.provenance.sources = vec![f.manual.base.id.clone()];
        let candidate = entities.create(native).await.unwrap();
        let read = with_read_fence(f.storage.clone(), async {
            ReadEligibility::new(f.storage.clone())
                .observe_snapshot_epoch(SPACE)
                .await?;
            let mut edited = candidate.clone();
            edited.display_name = "Changed during discovery".into();
            entities.update(SPACE, &candidate.base.id, edited).await?;
            // The projection adapter constructs its own reader after ranking.
            ReadEligibility::new(f.storage.clone())
                .project_in_batch(candidate, &allow_all)
                .await
        })
        .await
        .and_then(|result| result);
        let refused = read.expect_err("a stored candidate changed before projection");
        assert!(
            refused.to_string().contains("changed during read"),
            "{refused}"
        );
    }
}

/// (4) A snapshot closure node deleted mid-read refuses the read.
#[tokio::test]
async fn a_closure_node_deleted_during_a_read_refuses_it() {
    for embedded in [false, true] {
        let f = fixture(embedded).await;
        let storage = f.storage.clone();
        let subject = f.subject.base.id.clone();
        let delete = move || -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let (storage, subject) = (storage.clone(), subject.clone());
            Box::pin(async move {
                EntityRepository::new(storage)
                    .delete(SPACE, &subject)
                    .await
                    .unwrap();
            })
        };
        let read = read_roots(&f.storage, &f.shared, &delete).await;
        let refused = read.expect_err("a deleted closure node must refuse the read");
        assert!(
            refused.contains("changed during read"),
            "{embedded}: {refused}"
        );
    }
}

/// A read whose slow path would recheck more than the cap is refused as
/// before, even when nothing it observed changed.
#[tokio::test]
async fn a_slow_path_over_its_cap_refuses_the_read() {
    for embedded in [false, true] {
        let f = fixture(embedded).await;
        let storage = f.storage.clone();
        let unrelated = move || -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let storage = storage.clone();
            Box::pin(async move {
                EntityRepository::new(storage)
                    .create(entity("Unrelated household write"))
                    .await
                    .unwrap();
            })
        };
        let read = super::fence_recheck::RECHECK_CAP_FOR_TEST
            .scope(1, read_roots(&f.storage, &f.shared, &unrelated))
            .await;
        let refused = read.expect_err("a slow path over its cap must refuse");
        assert!(
            refused.contains("changed during read"),
            "{embedded}: {refused}"
        );
    }
}
