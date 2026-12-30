use super::*;
use elephant_storage::{PredicateAliasRepository, PredicateRegistryRepository};
use elephant_types::records::{
    AliasScope, AliasStatus, AliasType, PredicateAlias, PredicateRegistry, SemanticsStatus,
};

fn stamp(base: &mut BaseFields) {
    let id = RecordId::new_v4(TableName::WorkRun);
    base.provenance.run_id = Some(id.to_string());
    base.provenance.work_run_id = Some(id);
    base.updated_at = Utc::now();
}

fn registry(note: &PublicationFence, key: &str) -> PredicateRegistry {
    let mut base = base(TableName::PredicateRegistry);
    base.provenance.sources.push(note.source_id.clone());
    stamp(&mut base);
    PredicateRegistry {
        base,
        predicate_id: key.into(),
        description: None,
        status: "active".into(),
        semantics: None,
        semantics_status: SemanticsStatus::Default,
        first_seen_at: None,
        usage_count: 0,
        last_used_at: None,
    }
}

fn alias(note: &PublicationFence, target: &str, name: &str) -> PredicateAlias {
    let mut base = base(TableName::PredicateAlias);
    base.provenance.sources.push(note.source_id.clone());
    stamp(&mut base);
    PredicateAlias {
        base,
        alias: name.into(),
        alias_type: AliasType::RawString,
        source_plugin: None,
        confidence: 0.9,
        status: AliasStatus::Active,
        scope: AliasScope::Global,
        predicate_id: target.into(),
        confidence_version: 1,
        usage_count: 0,
    }
}

#[tokio::test]
async fn published_consumers_keep_vocabulary_after_audience_change() -> anyhow::Result<()> {
    for embedded in [true, false] {
        let storage = Box::pin(fixture(embedded)).await?;
        Box::pin(shared_vocabulary(&storage)).await?;
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn shared_vocabulary(storage: &StorageClient) -> anyhow::Result<()> {
    let notes = Box::pin(publish_notes(storage)).await?;
    let mut used = registry(&notes[0], "works_at");
    let mut name = alias(&notes[0], "works_at", "employed_by");
    let indirect = registry(&notes[0], "lives_in");
    let mut unused = registry(&notes[0], "retired");
    let registry = PredicateRegistryRepository::new(storage.clone());
    let aliases = PredicateAliasRepository::new(storage.clone());
    let sources = SourcePublicationRepository::new(storage.clone());
    Box::pin(commit(
        storage,
        &notes[0],
        "vocabulary",
        CanonicalMaintenanceOrigin::Derived,
        vec![
            created(CanonicalRecord::PredicateRegistry(Box::new(used.clone()))),
            created(CanonicalRecord::PredicateRegistry(Box::new(
                indirect.clone(),
            ))),
            created(CanonicalRecord::PredicateRegistry(Box::new(unused.clone()))),
            created(CanonicalRecord::PredicateAlias(Box::new(name.clone()))),
        ],
    ))
    .await?;
    assert_eq!(
        sources
            .support_for_record(SPACE, &used.base.id)
            .await?
            .len(),
        1
    );
    // Exercise both a lineage scrub and a later work run.
    used.base.provenance.work_run_id = None;
    used.base.provenance.run_id = None;
    used.base.updated_at -= chrono::Duration::minutes(16);
    registry.update(SPACE, &used.base.id, used.clone()).await?;
    stamp(&mut name.base);
    aliases.update(SPACE, &name.base.id, name.clone()).await?;
    stamp(&mut unused.base);
    registry
        .update(SPACE, &unused.base.id, unused.clone())
        .await?;

    let mut claim = employment_claim();
    claim
        .base
        .provenance
        .sources
        .push(notes[1].source_id.clone());
    claim.predicate_raw = "Employed_By".into();
    claim.predicate_id = Some("works_at".into());
    let other = alias(&notes[1], "lives_in", "resides_in");
    Box::pin(commit(
        storage,
        &notes[1],
        "consumer",
        CanonicalMaintenanceOrigin::Derived,
        vec![
            created(CanonicalRecord::Assertion(Box::new(claim.clone()))),
            created(CanonicalRecord::PredicateAlias(Box::new(other.clone()))),
        ],
    ))
    .await?;
    Box::pin(replace(storage, &notes[0], None)).await?;

    let kept = registry.get(SPACE, &used.base.id).await?.unwrap();
    assert_eq!(kept.predicate_id, "works_at");
    assert_eq!(kept.base.security, used.base.security);
    assert!(registry.get(SPACE, &unused.base.id).await?.is_none());
    assert!(registry.get(SPACE, &indirect.base.id).await?.is_some());
    let mapping = aliases
        .find_active_by_raw(SPACE, "employed_by")
        .await?
        .unwrap();
    assert_eq!(mapping.predicate_id, kept.predicate_id);
    for base in [&kept.base, &mapping.base] {
        assert!(!base.provenance.sources.contains(&notes[0].source_id));
        assert!(sources
            .support_for_record(SPACE, &base.id)
            .await?
            .is_empty());
    }
    let read = AssertionRepository::new(storage.clone())
        .get(SPACE, &claim.base.id)
        .await?
        .unwrap();
    assert_eq!(read.predicate_id.as_deref(), Some("works_at"));
    assert!(aliases.get(SPACE, &other.base.id).await?.is_some());
    for id in [&read.base.id, &other.base.id] {
        let proofs = sources.support_for_record(SPACE, id).await?;
        assert_eq!(proofs.len(), 1);
        assert_eq!(proofs[0].source_id, notes[1].source_id);
    }
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn run_change_cannot_hide_vocabulary_edits() -> anyhow::Result<()> {
    let storage = Box::pin(fixture(true)).await?;
    let notes = Box::pin(publish_notes(&storage)).await?;
    let mut row = registry(&notes[0], "works_at");
    Box::pin(commit(
        &storage,
        &notes[0],
        "definition",
        CanonicalMaintenanceOrigin::Derived,
        vec![created(CanonicalRecord::PredicateRegistry(Box::new(
            row.clone(),
        )))],
    ))
    .await?;
    stamp(&mut row.base);
    row.description = Some("independently reviewed".into());
    PredicateRegistryRepository::new(storage.clone())
        .update(SPACE, &row.base.id.clone(), row)
        .await?;
    Box::pin(replace(
        &storage,
        &notes[0],
        Some("decision_inverse_requires_independent_baseline"),
    ))
    .await
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn another_certified_vocabulary_support_survives_a_scrub() -> anyhow::Result<()> {
    for embedded in [true, false] {
        let storage = Box::pin(fixture(embedded)).await?;
        Box::pin(check_joint_support(storage)).await?;
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn check_joint_support(storage: StorageClient) -> anyhow::Result<()> {
    let notes = Box::pin(publish_notes(&storage)).await?;
    let mut row = registry(&notes[0], "works_at");
    row.base.provenance.sources.push(notes[1].source_id.clone());
    let record = CanonicalRecord::PredicateRegistry(Box::new(row.clone()));
    Box::pin(commit_with_sources(
        &storage,
        &notes,
        "original",
        CanonicalMaintenanceOrigin::Derived,
        vec![created(record)],
    ))
    .await?;
    // The joint decision alone cannot justify survival. B separately
    // published a live mapping to the predicate.
    Box::pin(commit(
        &storage,
        &notes[1],
        "second",
        CanonicalMaintenanceOrigin::IndependentMutation,
        vec![created(CanonicalRecord::PredicateAlias(Box::new(alias(
            &notes[1],
            "works_at",
            "employed_at",
        ))))],
    ))
    .await?;
    let sources = SourcePublicationRepository::new(storage.clone());
    let id = row.base.id.clone();
    assert_eq!(sources.support_for_record(SPACE, &id).await?.len(), 2);
    row.base.provenance.run_id = None;
    row.base.provenance.work_run_id = None;
    let repo = PredicateRegistryRepository::new(storage.clone());
    repo.update(SPACE, &id, row).await?;
    Box::pin(replace(&storage, &notes[0], None)).await?;
    let kept = repo.get(SPACE, &id).await?.unwrap();
    assert_eq!(kept.base.provenance.sources, [notes[1].source_id.clone()]);
    let proofs = sources.support_for_record(SPACE, &id).await?;
    assert_eq!(proofs.len(), 1);
    assert_eq!(proofs[0].source_id, notes[1].source_id);
    assert_eq!(
        proofs[0].record_fingerprint,
        CanonicalRecord::PredicateRegistry(Box::new(kept)).fingerprint()?
    );
    Ok(())
}
