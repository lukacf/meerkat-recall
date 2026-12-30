//! Reproduce the historical check on an isolated, synthetic Embedded store.
use super::*;
use crate::canonical_commit::CanonicalRecord;
use crate::historical_retirement::RetirementSnapshots;
use crate::source_publication::{AcceptSourceRevision, SourceMutation};
use elephant_types::publication::SourcePrecondition;
use elephant_types::records::{entity::EntityType, Entity, Event};

async fn isolated_store(journal: &std::path::Path) -> StorageClient {
    StorageClient::new_with_durability(
        crate::StorageConfig {
            backend: crate::StorageBackendKind::ElephantDb,
            ..crate::StorageConfig::default()
        },
        None,
        Some(journal.to_owned()),
    )
    .await
    .unwrap()
}

async fn copy(storage: &StorageClient) -> StorageClient {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.snapshot");
    storage.export_snapshot(file.clone()).await.unwrap();
    let restored = isolated_store(storage.erasure_journal().unwrap().path()).await;
    restored.import_snapshot(file).await.unwrap();
    restored
}

struct Published {
    source: Source,
    accepted: elephant_types::publication::OperationReceipt,
    manifest: SourcePublicationManifest,
    original: crate::canonical_commit::CanonicalCommitReceipt,
    target: RecordId,
    id: RecordId,
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn seed(storage: &StorageClient, space: &str) -> Published {
    let configs = crate::SpaceConfigRepository::new(storage.clone());
    configs
        .create(SpaceConfig {
            base: base(TableName::SpaceConfig, space),
            embedding_provider: "openai".into(),
            embedding_model: "fixture-embedding".into(),
            embedding_dims: 3,
            purpose: None,
            skill: None,
            processing: Some(processing()),
        })
        .await
        .unwrap();
    let field = crate::EntityRepository::new(storage.clone())
        .create(Entity::new(
            base(TableName::Entity, space),
            EntityType::new("project"),
            "Field".into(),
        ))
        .await
        .unwrap();
    let mut source = Source::new(
        base(TableName::Source, space),
        SourceType::Manual,
        "immutable".into(),
    );
    source.external_id = Some("retired-owner".into());
    source.metadata = serde_json::json!({"_manual_doc":{"text":"fixture"}});
    let sources = SourcePublicationRepository::new(storage.clone());
    let accepted = sources
        .accept(AcceptSourceRevision {
            source: source.clone(),
            revision_id: "r1".into(),
            expected: SourcePrecondition::Absent,
            idempotency_key: "original".into(),
            request_fingerprint: "request".into(),
            reactivate: false,
            recreate_after_erasure: false,
            authorized: None,
            authorized_document: None,
        })
        .await
        .unwrap();
    let manifest = stage_actual_metadata_acceptance(
        storage,
        &accepted,
        configs.resolve_space(space).await.unwrap().token,
    )
    .await;
    let mut fields = base(TableName::Event, space);
    fields.subjects.push(Link::new(field.base.id.clone()));
    fields.provenance.sources.push(accepted.source_id.clone());
    let event = Event::new(
        fields,
        "dependent",
        vec![],
        vec![Link::new(accepted.source_id.clone())],
    )
    .unwrap();
    let id = event.base.id.clone();
    let original = Box::pin(publish_metadata_with_dependent(
        storage,
        &manifest,
        Some(CanonicalRecord::Event(Box::new(event))),
    ))
    .await;

    Published {
        source,
        accepted,
        manifest,
        original,
        target: field.base.id,
        id,
    }
}

async fn withdraw(
    storage: &StorageClient,
    accepted: &elephant_types::publication::OperationReceipt,
) -> elephant_types::publication::OperationReceipt {
    let space = accepted.space_id.as_str();
    let sources = SourcePublicationRepository::new(storage.clone());
    Box::pin(
        sources.retract(SourceMutation {
            space_id: space.into(),
            source_id: accepted.source_id.clone(),
            expected: SourcePrecondition::Generation(accepted.source_generation.clone()),
            idempotency_key: "withdraw".into(),
            request_fingerprint: "withdraw-request".into(),
            actor: "test".into(),
            authorized_document: None,
            authorized: sources
                .authorization_snapshot(space, &accepted.source_id)
                .await
                .unwrap()
                .unwrap(),
        }),
    )
    .await
    .unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise the full transition and its postconditions on one fixture"
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn match_archived_publication_and_withdrawal_and_reject_swapped_history() {
    let journal = tempfile::tempdir().unwrap();
    let storage = isolated_store(journal.path()).await;
    let space = "retirement";
    let Published {
        accepted,
        manifest,
        original,
        target,
        id,
        ..
    } = Box::pin(seed(&storage, space)).await;
    let before = copy(&storage).await;
    let withdrawal = Box::pin(withdraw(&storage, &accepted)).await;
    let after = copy(&storage).await;
    let reached = CanonicalRecord::load(&storage, space, &id)
        .await
        .unwrap()
        .unwrap();
    let snapshots = RetirementSnapshots {
        before: &before,
        after: &after,
        current: &storage,
    };
    let target = &target;
    Box::pin(snapshots.compare_dependent(space, &withdrawal, &reached, target))
        .await
        .unwrap();
    let original_row = CanonicalRecord::load(&before, space, &id)
        .await
        .unwrap()
        .unwrap();
    let supports = SourcePublicationRepository::new(before.clone())
        .support_for_record(space, &id)
        .await
        .unwrap();
    let effect = crate::canonical_commit::CanonicalEffect {
        before: Some(original_row),
        after: Some(reached.clone()),
    };
    let prior = BTreeMap::from([(id.clone(), supports)]);
    let targets = BTreeSet::from([target.clone()]);
    let empty = BTreeSet::new();
    let mut coverage = crate::historical_retirement::RetirementCoverage {
        predecessor: &manifest.publication,
        original: &original,
        transition: &withdrawal,
        targets: &targets,
        prior: &prior,
        surviving: &empty,
    };
    let expected =
        BTreeSet::from([
            fixture_binding(&manifest.publication, &withdrawal, target, &reached).unwrap(),
        ]);
    let missing = BTreeSet::new();
    let writes = std::slice::from_ref(&effect);
    coverage
        .verify(writes, &expected, &expected, fixture_binding)
        .unwrap();
    for (left, right) in [
        (&expected, &missing),
        (&missing, &expected),
        (&missing, &missing),
    ] {
        assert!(coverage
            .verify(writes, left, right, fixture_binding)
            .is_err());
    }
    assert!(coverage
        .verify(
            &[effect.clone(), effect.clone()],
            &expected,
            &expected,
            fixture_binding
        )
        .is_err());
    let mut stale = effect.clone();
    stale.after.as_mut().unwrap().base_mut().updated_at += chrono::Duration::seconds(1);
    assert!(coverage
        .verify(&[stale], &expected, &expected, fixture_binding)
        .is_err());
    let mut successor = withdrawal.clone();
    successor.state = elephant_types::publication::OperationState::Completed;
    successor.desired_revision = Some("r2".into());
    successor.published_revision = successor.desired_revision.clone();
    successor.operation_id = "successor".into();
    coverage.transition = &successor;
    assert!(coverage
        .verify(writes, &expected, &expected, fixture_binding)
        .is_err());
    let replacement =
        BTreeSet::from([
            fixture_binding(&manifest.publication, &successor, target, &reached).unwrap(),
        ]);
    coverage
        .verify(writes, &replacement, &replacement, fixture_binding)
        .unwrap();
    let surviving = BTreeSet::from([id.clone()]);
    coverage.surviving = &surviving;
    assert!(coverage
        .verify(writes, &replacement, &replacement, fixture_binding)
        .is_err());

    let swapped = RetirementSnapshots {
        before: &after,
        after: &before,
        current: &storage,
    };
    assert!(
        Box::pin(swapped.compare_dependent(space, &withdrawal, &reached, target))
            .await
            .is_err()
    );
    let supported = RetirementSnapshots {
        before: &before,
        after: &after,
        current: &before,
    };
    assert!(
        Box::pin(supported.compare_dependent(space, &withdrawal, &reached, target))
            .await
            .is_err()
    );
}

// The fixture uses transparent serialized tuples so changes are observable.
// The private writer supplies the exact versioned binding for each path.
fn fixture_binding(
    predecessor: &PublicationFence,
    transition: &elephant_types::publication::OperationReceipt,
    target: &RecordId,
    row: &CanonicalRecord,
) -> StorageResult<String> {
    encode_payload(&(predecessor, transition, target, row))
}

// Same consumer key and revision in two isolated stores must have distinct
// publication and support histories. Retiring one must not reach the other.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Exercise the full transition and its postconditions on one fixture"
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn isolated_rebuild_and_replacement_keep_distinct_retirement_authority() {
    use crate::canonical_commit::{CanonicalEffect, CanonicalRepository};
    use crate::historical_retirement::RetirementCoverage;
    use elephant_types::publication::OperationState;

    let left_dir = tempfile::tempdir().unwrap();
    let right_dir = tempfile::tempdir().unwrap();
    let old = isolated_store(left_dir.path()).await;
    let fresh = isolated_store(right_dir.path()).await;
    let a = Box::pin(seed(&old, "incumbent")).await;
    let space = "rebuild";
    let b = Box::pin(seed(&fresh, space)).await;
    assert_eq!(a.source.external_id, b.source.external_id);
    assert_eq!(a.source.metadata, b.source.metadata);
    assert_ne!(a.accepted.source_id, b.accepted.source_id);
    assert_ne!(a.accepted.operation_id, b.accepted.operation_id);
    assert_ne!(a.target, b.target);
    assert_ne!(a.id, b.id);
    let old_withdrawal = Box::pin(withdraw(&old, &a.accepted)).await;
    let tombstone = CanonicalRecord::load(&old, "incumbent", &a.id)
        .await
        .unwrap()
        .unwrap();
    assert!(tombstone.base().deleted_at.is_some());
    let reopened = copy(&fresh).await;
    let sources = SourcePublicationRepository::new(reopened.clone());
    let manifests = SourcePublicationManifestRepository::new(reopened.clone())
        .all_manifests()
        .await
        .unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].publication, b.manifest.publication);
    assert!(sources
        .head("incumbent", &a.accepted.source_id)
        .await
        .unwrap()
        .is_none());
    assert!(CanonicalRecord::load(&reopened, space, &a.id)
        .await
        .unwrap()
        .is_none());
    assert!(sources
        .support_for_record(space, &a.id)
        .await
        .unwrap()
        .is_empty());
    let before = CanonicalRecord::load(&reopened, space, &b.id)
        .await
        .unwrap()
        .unwrap();
    assert!(before.base().deleted_at.is_none());
    let supports = sources.support_for_record(space, &b.id).await.unwrap();
    assert_eq!(supports.len(), 1);
    assert_eq!(supports[0].source_id, b.accepted.source_id);
    assert_eq!(
        supports[0].last_commit_id.as_ref(),
        Some(&b.original.commit_id)
    );
    let mixed = RetirementSnapshots {
        before: &reopened,
        after: &old,
        current: &old,
    };
    assert!(
        matches!(Box::pin(mixed.compare_dependent("incumbent", &old_withdrawal, &tombstone, &a.target)).await,
        Err(StorageError::Conflict(code)) if code == "retirement_history_mismatch")
    );

    let mut next = b.source.clone();
    next.hash = "replacement".into();
    next.metadata = serde_json::json!({"_manual_doc":{"text":"new evidence"}});
    let accepted = sources
        .accept(AcceptSourceRevision {
            source: next,
            revision_id: "r2".into(),
            expected: SourcePrecondition::Generation(b.accepted.source_generation.clone()),
            idempotency_key: "new-generation".into(),
            request_fingerprint: "r2-input".into(),
            reactivate: false,
            recreate_after_erasure: false,
            authorized: sources
                .authorization_snapshot(space, &b.accepted.source_id)
                .await
                .unwrap(),
            authorized_document: None,
        })
        .await
        .unwrap();
    let config = crate::SpaceConfigRepository::new(reopened.clone())
        .resolve_space(space)
        .await
        .unwrap()
        .token;
    let successor = Box::pin(stage_actual_metadata_acceptance(
        &reopened, &accepted, config,
    ))
    .await;
    let plan = Box::pin(
        CanonicalRepository::new(reopened.clone())
            .prepare_source_replacement(space, &successor.publication),
    )
    .await
    .unwrap();
    let affected = plan
        .effects
        .iter()
        .find(|e| e.before.as_ref().is_some_and(|r| r.base().id == b.id))
        .unwrap();
    let retired = affected.after.as_ref().unwrap();
    assert!(retired.base().deleted_at.is_some());
    Box::pin(publish_actual_metadata_acceptance(&reopened, &successor)).await;
    let completed = sources
        .operation(space, &accepted.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, OperationState::Completed);
    let persisted = CanonicalRecord::load(&reopened, space, &b.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(retired).unwrap(),
        serde_json::to_value(&persisted).unwrap()
    );
    assert!(sources
        .support_for_record(space, &b.id)
        .await
        .unwrap()
        .is_empty());
    let targets = BTreeSet::from([b.target.clone()]);
    let prior = BTreeMap::from([(b.id.clone(), supports)]);
    let empty = BTreeSet::new();
    let guard = RetirementCoverage {
        predecessor: &b.manifest.publication,
        original: &b.original,
        transition: &completed,
        targets: &targets,
        prior: &prior,
        surviving: &empty,
    };
    let tokens = BTreeSet::from([fixture_binding(
        &b.manifest.publication,
        &completed,
        &b.target,
        &persisted,
    )
    .unwrap()]);
    let absent = BTreeSet::new();
    assert!(guard
        .verify(&plan.effects, &absent, &absent, fixture_binding)
        .is_err());
    guard
        .verify(&plan.effects, &tokens, &tokens, fixture_binding)
        .unwrap();
    let no_preimage = CanonicalEffect {
        before: None,
        after: Some(persisted),
    };
    assert!(guard
        .verify(&[no_preimage], &tokens, &tokens, fixture_binding)
        .is_err());
    let unchanged = CanonicalRecord::load(&old, "incumbent", &a.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&tombstone).unwrap(),
        serde_json::to_value(&unchanged).unwrap()
    );
}
