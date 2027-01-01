//! Request pure-memo controls: byte-identical payload reuse only, fresh reads,
//! unchanged outcomes and authorization. Synthetic rows are test authority only.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]
use super::historical_support_tests::{manifest, put};
use super::*;
use crate::canonical_commit::{CanonicalCommitReceipt, CanonicalRepository};
use crate::historical_adoption::{HistoricalCommitProvenance, HistoricalUnknownOwnership};
use crate::source_publication::{head_key, stable_key};
use crate::source_publication_manifest::{manifest_key, SourcePublicationManifest};
use chrono::Utc;
use elephant_types::RecordId;

pub(super) struct Fixture {
    pub(super) client: StorageClient,
    pub(super) source: RecordId,
    pub(super) record: RecordId,
    manifests: Vec<SourcePublicationManifest>,
    pub(super) supports: Vec<SourceEffectSupport>,
}

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new_memory().await
    }
    .unwrap();
    if !embedded {
        for sql in [
            include_str!("../../migrations/sql/031_source_publication.surql"),
            include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
            include_str!("../../migrations/sql/046_source_support_index_fence.surql"),
        ] {
            client.query_checked(sql).await.unwrap();
        }
    }
    client
}

pub(super) async fn put_head(f: &Fixture, generation: &str, operation: &str) {
    let manifest = &f.manifests[1];
    let head = SourceHead {
        space_id: "s".into(),
        source_id: f.source.clone(),
        generation: generation.into(),
        desired_revision: Some(manifest.publication.revision_id.clone()),
        published_revision: Some(manifest.publication.revision_id.clone()),
        operation_id: operation.into(),
        lifecycle: SourceVisibility::Active,
        updated_at: Utc::now(),
    };
    put(
        &f.client,
        "source_head",
        &head_key("s", &f.source),
        &head,
        &f.source,
    )
    .await;
}

async fn put_manifest(f: &Fixture, manifest: &SourcePublicationManifest) {
    put(
        &f.client,
        "source_publication_manifest",
        &manifest_key("s", &manifest.publication),
        manifest,
        &f.source,
    )
    .await;
}

/// The old/new historical support pair of `historical_support_read_tests`, with
/// "new" current.
pub(super) async fn fixture(embedded: bool) -> Fixture {
    let client = client(embedded).await;
    let source = RecordId::new_v4(TableName::Source);
    crate::SourceRepository::new(client.clone())
        .create(elephant_types::records::Source::new(
            BaseFields::new(source.clone(), "s".into(), "fixture".into()),
            elephant_types::records::SourceType::Manual,
            "fixture".into(),
        ))
        .await
        .unwrap();
    let record = RecordId::new_v4(TableName::Entity);
    let mut f = Fixture {
        client,
        source,
        record,
        manifests: Vec::new(),
        supports: Vec::new(),
    };
    for generation in ["old", "new"] {
        let manifest = manifest(&f.source, &f.record, generation);
        manifest.validate().unwrap();
        let proof = manifest.historical_adoption.as_ref().unwrap();
        let commit = proof.commit_id(&manifest);
        let support = SourceEffectSupport {
            space_id: "s".into(),
            source_id: f.source.clone(),
            source_revision: manifest.publication.revision_id.clone(),
            record_id: f.record.clone(),
            independent: false,
            record_fingerprint: stable_key(&["graph"]),
            last_commit_id: Some(commit.clone()),
            historical_origin: None,
            historical_unknown: Some(HistoricalUnknownOwnership {
                snapshot_sha256: proof.snapshot_sha256.clone(),
                plan_id: proof.plan_id.clone(),
                commit_id: commit.clone(),
            }),
        };
        let receipt = CanonicalCommitReceipt {
            historical_import: Some(HistoricalCommitProvenance::for_manifest(&manifest).unwrap()),
            space_id: "s".into(),
            commit_id: commit.clone(),
            input_fingerprint: "fixture".into(),
            plan_fingerprint: manifest.digest().unwrap(),
            replay_output: None,
            source_ids: vec![f.source.clone()],
            publication_authority: Some(manifest.publication.clone()),
            maintenance_authority: vec![],
            source_id: Some(f.source.clone()),
            source_revision: Some(support.source_revision.clone()),
            effect_ids: vec![],
            extension_ids: vec![],
            outbox_ids: vec![],
            committed_at: Utc::now(),
        };
        put_manifest(&f, &manifest).await;
        put(
            &f.client,
            "source_commit_receipt",
            &stable_key(&["s", &commit]),
            &receipt,
            &f.source,
        )
        .await;
        put(
            &f.client,
            "source_effect_support",
            &crate::canonical_commit::support_key(
                "s",
                &f.source,
                &support.source_revision,
                &f.record,
            ),
            &support,
            &f.source,
        )
        .await;
        f.manifests.push(manifest);
        f.supports.push(support);
    }
    let current = &f.manifests[1].publication;
    put_head(
        &f,
        &current.generation.clone(),
        &current.operation_id.clone(),
    )
    .await;
    f
}

fn outcome<T: std::fmt::Debug>(result: StorageResult<T>) -> Result<String, String> {
    result
        .map(|value| format!("{value:?}"))
        .map_err(|error| error.to_string())
}

/// Support variants whose verdict must not depend on the memo.
fn variants(f: &Fixture) -> Vec<SourceEffectSupport> {
    let current = f.supports[1].clone();
    let mut wrong_fingerprint = current.clone();
    wrong_fingerprint.record_fingerprint = stable_key(&["other"]);
    let mut wrong_space = current.clone();
    wrong_space.space_id = "other".into();
    let mut wrong_plan = current.clone();
    wrong_plan.historical_unknown.as_mut().unwrap().plan_id = "0".repeat(64);
    let mut other_record = current.clone();
    other_record.record_id = RecordId::new_v4(TableName::Entity);
    vec![
        current,
        wrong_fingerprint,
        wrong_space,
        wrong_plan,
        other_record,
        f.supports[0].clone(),
    ]
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through every memo and no-memo comparison."
)]
async fn memo_and_no_memo_readers_agree_and_identical_payloads_decode_once() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let memo = ReadEligibility::new(f.client.clone());
        let plain = ReadEligibility::without_memo(f.client.clone());
        for round in 0..3 {
            for support in variants(&f) {
                assert_eq!(
                    outcome(memo.historical_support_is_current(&support).await),
                    outcome(plain.historical_support_is_current(&support).await),
                    "round {round}: {support:?}"
                );
            }
            assert_eq!(
                outcome(memo.current_support("s", &f.record).await),
                outcome(plain.current_support("s", &f.record).await)
            );
        }
        assert!(memo
            .historical_support_is_current(&f.supports[1])
            .await
            .unwrap());
        // Each exact payload decoded once; repeats reuse it.
        let retained = memo.pure_memo.retained();
        assert!(retained.0 >= 1 && retained.1 >= 1, "{retained:?}");
        memo.historical_support_is_current(&f.supports[1])
            .await
            .unwrap();
        assert_eq!(memo.pure_memo.retained(), retained);
        assert_eq!(plain.pure_memo.retained(), (0, 0));
    }
}

/// A newer revision accepted and then refused moves the head and publishes nothing:
/// what rests on the published import must stay readable. Retracting it must not.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through every head it is given."
)]
async fn an_unpublished_replacement_keeps_the_import_it_would_replace() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let published = f.manifests[1].publication.revision_id.clone();
        let head = |desired: Option<&str>, lifecycle| SourceHead {
            space_id: "s".into(),
            source_id: f.source.clone(),
            generation: "accepted-later".into(),
            desired_revision: desired.map(Into::into),
            published_revision: Some(published.clone()),
            operation_id: "refused".into(),
            lifecycle,
            updated_at: Utc::now(),
        };
        for (next, readable) in [
            (head(Some("next"), SourceVisibility::Active), true),
            // The same revision under another generation is not this import's publication.
            (head(Some(&published), SourceVisibility::Active), false),
            (head(None, SourceVisibility::Active), false),
            (head(None, SourceVisibility::Retracted), false),
            (head(Some("next"), SourceVisibility::Erasing), false),
            (head(Some("next"), SourceVisibility::Erased), false),
        ] {
            put(
                &f.client,
                "source_head",
                &head_key("s", &f.source),
                &next,
                &f.source,
            )
            .await;
            let reader = ReadEligibility::new(f.client.clone());
            let current = reader.current_support("s", &f.record).await;
            assert_eq!(
                current.is_ok_and(|support| support == vec![f.supports[1].clone()]),
                readable,
                "{next:?}"
            );
        }
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the rewrite and restore."
)]
async fn a_changed_payload_under_the_same_key_is_decoded_again() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        assert!(reader
            .historical_support_is_current(&f.supports[1])
            .await
            .unwrap());
        let repository = SourcePublicationManifestRepository::new(f.client.clone());
        let original = repository
            .get_memo("s", &f.manifests[1].publication, &reader.pure_memo)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.digest().unwrap(), f.manifests[1].digest().unwrap());
        let before = reader.pure_memo.retained().0;
        // Same publication key, different bytes: the record's fingerprint moved.
        let mut changed = f.manifests[1].clone();
        changed
            .historical_adoption
            .as_mut()
            .unwrap()
            .graph_fingerprints
            .insert(f.record.clone(), stable_key(&["changed"]));
        changed.validate().unwrap();
        put_manifest(&f, &changed).await;
        assert!(!reader
            .historical_support_is_current(&f.supports[1])
            .await
            .unwrap());
        assert_eq!(reader.pure_memo.retained().0, before + 1);
        let rewritten = repository
            .get_memo("s", &changed.publication, &reader.pure_memo)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rewritten.digest().unwrap(), changed.digest().unwrap());
        assert_ne!(rewritten.digest().unwrap(), original.digest().unwrap());
        put_manifest(&f, &f.manifests[1]).await;
        assert!(reader
            .historical_support_is_current(&f.supports[1])
            .await
            .unwrap());
        assert_eq!(
            reader.pure_memo.retained().0,
            before + 1,
            "the original bytes are reused"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the corruption and restore."
)]
async fn decode_and_validation_failures_are_never_remembered() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let reader = ReadEligibility::new(f.client.clone());
        let plain = ReadEligibility::without_memo(f.client.clone());
        // Valid JSON for the key, invalid manifest: validation fails.
        let mut invalid = f.manifests[1].clone();
        invalid.configuration.space_id = "elsewhere".into();
        assert!(invalid.validate().is_err());
        put_manifest(&f, &invalid).await;
        for _ in 0..2 {
            let memo_error = outcome(reader.historical_support_is_current(&f.supports[1]).await);
            assert!(memo_error.is_err(), "{memo_error:?}");
            assert_eq!(
                memo_error,
                outcome(plain.historical_support_is_current(&f.supports[1]).await)
            );
        }
        put_manifest(&f, &f.manifests[1]).await;
        assert!(reader
            .historical_support_is_current(&f.supports[1])
            .await
            .unwrap());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the head move and both fences."
)]
async fn a_head_move_after_a_memo_hit_still_conflicts_as_without_the_memo() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let memo = ReadEligibility::new(f.client.clone());
        let plain = ReadEligibility::without_memo(f.client.clone());
        for reader in [&memo, &plain] {
            assert!(reader
                .historical_support_is_current(&f.supports[1])
                .await
                .unwrap());
            assert!(reader
                .historical_support_is_current(&f.supports[1])
                .await
                .unwrap());
        }
        put_head(&f, "moved", "moved-operation").await;
        let memo_after = outcome(memo.historical_support_is_current(&f.supports[1]).await);
        assert!(memo_after.is_err(), "{memo_after:?}");
        assert_eq!(
            memo_after,
            outcome(plain.historical_support_is_current(&f.supports[1]).await)
        );
        assert!(memo.verify_current().await.is_err());
        assert!(plain.verify_current().await.is_err());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through the source change."
)]
async fn receipt_authority_is_read_fresh_on_every_memo_hit() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let memo = crate::read_pure_memo::PureMemo::default();
        let commit = f.supports[1].last_commit_id.clone().unwrap();
        let canonical = CanonicalRepository::new(f.client.clone());
        let reader = ReadEligibility::new(f.client.clone());
        for _ in 0..2 {
            assert!(canonical
                .receipt_read_only_memo("s", &commit, &reader, &memo)
                .await
                .unwrap()
                .is_some());
        }
        assert_eq!(memo.retained().1, 1);
        crate::SourceRepository::new(f.client.clone())
            .delete("s", &f.source)
            .await
            .unwrap();
        let memo_after = canonical
            .receipt_read_only_memo("s", &commit, &reader, &memo)
            .await;
        let plain_after = canonical.receipt_read_only("s", &commit).await;
        assert!(memo_after.is_err());
        assert_eq!(
            memo_after.map(|_| ()).map_err(|error| error.to_string()),
            plain_after.map(|_| ()).map_err(|error| error.to_string())
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep each fixture store alive through both authorization orders."
)]
async fn a_memo_hit_never_widens_authorization() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let root = BaseFields::new(f.record.clone(), "s".into(), "fixture".into());
        let allow = |_: &BaseFields| true;
        let deny_sources = |base: &BaseFields| base.id.table() != TableName::Source;
        // Allowed first, then a caller who may not read the source.
        let reader = ReadEligibility::new(f.client.clone());
        assert!(reader.base_support(&root, &allow).await.unwrap());
        assert!(!reader.base_support(&root, &deny_sources).await.unwrap());
        // And the other order.
        let reader = ReadEligibility::new(f.client.clone());
        assert!(!reader.base_support(&root, &deny_sources).await.unwrap());
        assert!(reader.base_support(&root, &allow).await.unwrap());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture store alive through both request scopes."
)]
async fn the_memo_is_scoped_to_one_request() {
    let f = fixture(true).await;
    let first = ReadEligibility::new(f.client.clone());
    let second = ReadEligibility::new(f.client.clone());
    assert!(!Arc::ptr_eq(&first.pure_memo, &second.pure_memo));
    let shared = with_read_fence(f.client.clone(), async {
        let a = ReadEligibility::new(f.client.clone());
        let b = ReadEligibility::new(f.client.clone());
        Arc::ptr_eq(&a.pure_memo, &b.pure_memo)
    })
    .await
    .unwrap();
    assert!(shared, "adapters in one fenced request share it");
}
