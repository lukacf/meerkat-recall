//! Exercise decision withdrawal through actual note acceptance and the worker.

#[path = "decision_run_tombstone_tests.rs"]
mod run_tombstones;
#[path = "decision_vocabulary_tests.rs"]
mod vocabulary;
use super::*;
use elephant_pipeline::freshness::{
    prepare_claim_freshness, ClaimFreshnessObservation, FreshnessSweepWorker, SweepConfig,
};
use elephant_storage::reference_targets::{closure_mode, rebuild, ClosureMode};
use elephant_storage::{
    canonical_commit::{
        CanonicalCommit, CanonicalEffect, CanonicalMaintenanceContext, CanonicalMaintenanceOrigin,
        CanonicalPlan, CanonicalRecord, CanonicalRepository, PublishedSourceFence,
    },
    AssertionRepository, DocRepository, EntityRepository, FreshnessRepository, TruthSlotRepository,
};
use elephant_types::records::{
    Assertion, Entity, EntityType, EvidenceSpan, ResolutionStatus, TruthSlot,
};

async fn publish_notes(storage: &StorageClient) -> anyhow::Result<Vec<PublicationFence>> {
    let (notes, finalizers) = Box::pin(stage_finalizers(storage, 2, true)).await;
    for item in finalizers {
        Box::pin(dispatch(storage, &item)).await?;
    }
    Ok(notes)
}

async fn commit(
    storage: &StorageClient,
    note: &PublicationFence,
    name: &str,
    origin: CanonicalMaintenanceOrigin,
    effects: Vec<CanonicalEffect>,
) -> anyhow::Result<()> {
    Box::pin(commit_with_sources(
        storage,
        std::slice::from_ref(note),
        name,
        origin,
        effects,
    ))
    .await
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn commit_with_sources(
    storage: &StorageClient,
    notes: &[PublicationFence],
    name: &str,
    origin: CanonicalMaintenanceOrigin,
    effects: Vec<CanonicalEffect>,
) -> anyhow::Result<()> {
    let canonical = CanonicalRepository::new(storage.clone());
    let plan = CanonicalPlan {
        observed_epoch: canonical.epoch(SPACE).await?,
        effects,
        ..CanonicalPlan::default()
    };
    Box::pin(
        canonical.commit(CanonicalCommit {
            space_id: SPACE.into(),
            commit_id: name.into(),
            input_fingerprint: name.into(),
            replay_output: None,
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin,
                attempt: None,
                sources: notes
                    .iter()
                    .map(|note| PublishedSourceFence::Head {
                        source_id: note.source_id.clone(),
                        generation: note.generation.clone(),
                        published_revision: note.revision_id.clone(),
                    })
                    .collect(),
            }),
            plan,
        }),
    )
    .await?;
    Ok(())
}

fn created(row: CanonicalRecord) -> CanonicalEffect {
    CanonicalEffect {
        before: None,
        after: Some(row),
    }
}

fn base(table: TableName) -> BaseFields {
    BaseFields::new(RecordId::new_v4(table), SPACE.into(), ACTOR.into())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn replace(
    storage: &StorageClient,
    note: &PublicationFence,
    refusal: Option<&str>,
) -> anyhow::Result<()> {
    let next = Box::pin(accept_replacement(storage, note, true)).await?;
    let [item]: [WorkItem; 1] = Box::pin(run_stages_before_finalization(storage, 1))
        .await
        .try_into()
        .unwrap();
    let sources = SourcePublicationRepository::new(storage.clone());
    if let Some(code) = refusal {
        Box::pin(expect_terminal_refusal(storage, &item)).await?;
        let failed = sources
            .operation(SPACE, &next.operation.operation_id)
            .await?
            .unwrap();
        let wire = elephant_types::publication_wire::operation(&failed);
        assert_eq!(wire.state, "failed_final");
        assert_eq!(wire.error_code.as_deref(), Some(code));
    } else {
        Box::pin(dispatch(storage, &item)).await?;
        let template = next.source.manual_doc_template()?.unwrap();
        let doc_id = elephant_pipeline::source_queue::accepted_document_id(
            &next.publication,
            &template.doc_id,
        )?;
        let doc = DocRepository::new(storage.clone())
            .get(SPACE, &doc_id)
            .await?
            .unwrap();
        assert_eq!(doc.base.security.labels, ["family"]);
    }
    let head = sources.head(SPACE, &note.source_id).await?.unwrap();
    assert_eq!(
        head.published_revision.as_deref(),
        Some(if refusal.is_some() { "r1" } else { "r2" })
    );
    Ok(())
}

async fn fixture(embedded: bool) -> anyhow::Result<StorageClient> {
    if embedded {
        return Ok(StorageClient::new_embedded().await?);
    }
    let storage = StorageClient::new_memory().await?;
    Box::pin(initialize_fixture_schema(&storage)).await;
    Ok(storage)
}

#[tokio::test]
async fn derived_refreshes_allow_restricted_note_replacement() -> anyhow::Result<()> {
    for embedded in [true, false] {
        let storage = Box::pin(fixture(embedded)).await?;
        Box::pin(refresh_and_replace(&storage)).await?;
    }
    Ok(())
}

fn employment_claim() -> Assertion {
    Assertion {
        base: base(TableName::Assertion),
        subject_text: "Alex".into(),
        predicate_raw: "works_at".into(),
        predicate_id: None,
        object_text: Some("Acme".into()),
        object_literal: None,
        evidence: EvidenceSpan {
            revision: elephant_types::Link::new(RecordId::new_v4(TableName::DocRevision)),
            node: None,
            start: 0,
            end: 5,
            quote_hash: "quote".into(),
        },
        source_event_time: None,
        observed_at: Utc::now(),
        asserted_at: Utc::now(),
        assertion_key: "employment".into(),
        resolution_status: ResolutionStatus::Resolved,
        resolution_method: None,
        resolution_confidence: None,
        retry_state: elephant_types::records::AssertionRetryState::default(),
        subject_entity: None,
        object_entity: None,
        confidence: 0.9,
        subject_entity_type: None,
        object_entity_type: None,
        significance: None,
        temporal_scope: None,
        currentness: None,
        lifecycle_tier: "active".into(),
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn refresh_and_replace(storage: &StorageClient) -> anyhow::Result<()> {
    let notes = Box::pin(publish_notes(storage)).await?;
    let claim = employment_claim();
    let mut freshness = prepare_claim_freshness(
        None,
        &claim.base.id,
        "assertion",
        &claim.base,
        ClaimFreshnessObservation {
            evidence_times: &[],
            evidence_strength: 0.9,
            conflict_severity: 0.0,
            corroboration_count: 1,
        },
    );
    freshness.next_review_at = Some(Utc::now() - chrono::Duration::days(1));
    // The sweep leaves an old proof belonging only to the retiring revision.
    // The other derived rows have no support rows at all.
    freshness
        .base
        .provenance
        .sources
        .push(notes[0].source_id.clone());
    let slot = TruthSlot {
        base: base(TableName::TruthSlot),
        slot_key: "employment".into(),
        slot_type: "rel".into(),
        subject_entity: RecordId::new_v4(TableName::Entity).to_string(),
        predicate_id: "works_at".into(),
        current_values: vec![],
        conflict_group: None,
        confidence: 0.9,
        rationale: None,
        semantics_version: 1,
        alias_version: 1,
        stale: false,
        stale_reason: None,
        computed_at: Utc::now(),
        security_hash: "hash".into(),
    };
    let ids = [
        claim.base.id.clone(),
        freshness.base.id.clone(),
        slot.base.id.clone(),
    ];
    let effects = vec![
        created(CanonicalRecord::Assertion(Box::new(claim))),
        created(CanonicalRecord::Freshness(Box::new(freshness))),
        created(CanonicalRecord::TruthSlot(Box::new(slot))),
    ];
    Box::pin(commit(
        storage,
        &notes[0],
        "generated",
        CanonicalMaintenanceOrigin::Derived,
        effects,
    ))
    .await?;
    let assertions = AssertionRepository::new(storage.clone());
    let freshness = FreshnessRepository::new(storage.clone());
    let slots = TruthSlotRepository::new(storage.clone());
    let sources = SourcePublicationRepository::new(storage.clone());
    assert_eq!(sources.support_for_record(SPACE, &ids[1]).await?.len(), 1);
    let sweep = FreshnessSweepWorker::new(freshness.clone(), SweepConfig::default());
    assert_eq!(sweep.sweep(SPACE).await?.updated, 1);
    assert_eq!(assertions.archive_old_resolved(SPACE, -1).await?, 1);
    slots
        .mark_stale_by_predicate(SPACE, "works_at", "changed semantics")
        .await?;
    assert!(slots.get(SPACE, &ids[2]).await?.unwrap().stale);
    Box::pin(replace(storage, &notes[0], None)).await?;
    assert!(assertions.get(SPACE, &ids[0]).await?.is_none());
    assert!(freshness.get(SPACE, &ids[1]).await?.is_none());
    assert!(slots.get(SPACE, &ids[2]).await?.is_none());
    assert!(sources.support_for_record(SPACE, &ids[1]).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn swept_freshness_without_receipts_follows_restricted_replacement() -> anyhow::Result<()> {
    for embedded in [true, false] {
        let storage = Box::pin(fixture(embedded)).await?;
        Box::pin(check_swept_freshness(&storage)).await?;
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn check_swept_freshness(storage: &StorageClient) -> anyhow::Result<()> {
    use elephant_pipeline::freshness::record_claim_freshness;

    let notes = Box::pin(publish_notes(storage)).await?;
    let sources = SourcePublicationRepository::new(storage.clone());
    let freshness = FreshnessRepository::new(storage.clone());
    let assertions = AssertionRepository::new(storage.clone());
    let observation = ClaimFreshnessObservation {
        evidence_times: &[],
        evidence_strength: 0.9,
        conflict_severity: 0.0,
        corroboration_count: 1,
    };
    let mut targets = Vec::new();
    for (index, note) in notes.iter().enumerate() {
        let mut claim = employment_claim();
        claim.assertion_key = format!("employment-{index}");
        claim.base.provenance.sources.push(note.source_id.clone());
        Box::pin(commit(
            storage,
            note,
            &claim.assertion_key,
            CanonicalMaintenanceOrigin::Derived,
            vec![created(CanonicalRecord::Assertion(Box::new(claim.clone())))],
        ))
        .await?;
        // A's score is reached through its retiring target alone. B's score
        // used both notes, although B independently supports its target.
        let mut row =
            prepare_claim_freshness(None, &claim.base.id, "assertion", &claim.base, observation);
        row.base.provenance.sources = vec![notes[1].source_id.clone()];
        if index == 1 {
            row.base.provenance.sources.push(notes[0].source_id.clone());
        }
        row.next_review_at = Some(Utc::now() - chrono::Duration::days(1));
        let row = freshness.create(row).await?;
        targets.push((claim.base.id, row.base.id));
    }
    let sweep = FreshnessSweepWorker::new(freshness.clone(), SweepConfig::default());
    assert_eq!(sweep.sweep(SPACE).await?.updated, 2);
    for (_, id) in &targets {
        assert!(sources.support_for_record(SPACE, id).await?.is_empty());
    }
    if !storage.is_embedded() && closure_mode() == ClosureMode::Indexed {
        assert!(Box::pin(rebuild(storage)).await?.is_some());
    }
    let proof = sources.support_for_record(SPACE, &targets[1].0).await?;
    assert_eq!(proof.len(), 1);
    Box::pin(replace(storage, &notes[0], None)).await?;
    assert!(assertions.get(SPACE, &targets[0].0).await?.is_none());
    for (_, id) in &targets {
        assert!(freshness.get(SPACE, id).await?.is_none());
    }
    let kept = assertions.get(SPACE, &targets[1].0).await?.unwrap();
    assert_eq!(
        sources.support_for_record(SPACE, &kept.base.id).await?,
        proof
    );
    let rebuilt = record_claim_freshness(
        &freshness,
        &kept.base.id,
        "assertion",
        &kept.base,
        observation,
    )
    .await?;
    assert_eq!(rebuilt.base.id, targets[1].1);
    assert_eq!(
        rebuilt.base.provenance.sources,
        [notes[1].source_id.clone()]
    );
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn a_foreign_score_at_an_unrelated_key_still_blocks_replacement() -> anyhow::Result<()> {
    let storage = Box::pin(fixture(true)).await?;
    let notes = Box::pin(publish_notes(&storage)).await?;
    let mut claim = employment_claim();
    claim.base.provenance.sources = notes.iter().map(|note| note.source_id.clone()).collect();
    let mut row = prepare_claim_freshness(
        None,
        &claim.base.id,
        "assertion",
        &claim.base,
        ClaimFreshnessObservation {
            evidence_times: &[],
            evidence_strength: 0.9,
            conflict_severity: 0.0,
            corroboration_count: 2,
        },
    );
    row.base.id = RecordId::new_v4(TableName::Freshness);
    let freshness = FreshnessRepository::new(storage.clone());
    let prior = freshness.create(row).await?;
    Box::pin(replace(
        &storage,
        &notes[0],
        Some("source_erasure_unresolved_shared_support"),
    ))
    .await?;
    assert_eq!(freshness.get(SPACE, &prior.base.id).await?.unwrap(), prior);
    Ok(())
}

async fn decision_entity(
    storage: &StorageClient,
    note: &PublicationFence,
    source_backed: bool,
) -> anyhow::Result<Entity> {
    let mut entity = Entity::new(
        base(TableName::Entity),
        EntityType::new("project"),
        "Project".into(),
    );
    if source_backed {
        entity.base.provenance.sources.push(note.source_id.clone());
    }
    Box::pin(commit(
        storage,
        note,
        "created",
        CanonicalMaintenanceOrigin::Derived,
        vec![created(CanonicalRecord::Entity(Box::new(entity.clone())))],
    ))
    .await?;
    Ok(entity)
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn joined_members_and_name_embedding_allow_replacement() -> anyhow::Result<()> {
    use elephant_storage::ConflictGroupRepository;
    use elephant_types::records::ConflictGroup;
    let storage = StorageClient::new_embedded().await?;
    let notes = Box::pin(publish_notes(&storage)).await?;
    let group = ConflictGroup {
        base: base(TableName::ConflictGroup),
        slot_key: "employment".into(),
        slot_type: "rel".into(),
        claim_ids: vec![RecordId::new_v4(TableName::Rel).to_string()],
        resolved: false,
        resolution_rationale: None,
        detected_at: Utc::now(),
        resolved_at: None,
        adjudicated_claim_set_hash: None,
        adjudicated_at: None,
    };
    let id = group.base.id.clone();
    Box::pin(commit(
        &storage,
        &notes[0],
        "group",
        CanonicalMaintenanceOrigin::Derived,
        vec![created(CanonicalRecord::ConflictGroup(Box::new(group)))],
    ))
    .await?;
    let groups = ConflictGroupRepository::new(storage.clone());
    let joined = groups
        .merge_unresolved_claim_ids(
            SPACE,
            &id,
            vec![RecordId::new_v4(TableName::Rel).to_string()],
        )
        .await?
        .unwrap();
    assert_eq!(joined.claim_ids.len(), 2);
    let entity = Box::pin(decision_entity(&storage, &notes[0], false)).await?;
    let entities = EntityRepository::new(storage.clone());
    let hash = elephant_storage::entity_profile_embedding_repository::entity_input_hash(&entity);
    entities
        .set_name_embedding(SPACE, &entity.base.id, &[0.2, 0.8], "legacy", &hash)
        .await?;
    let stored = entities.get(SPACE, &entity.base.id).await?.unwrap();
    assert_eq!(stored.metadata["name_embedding_text_hash"], hash);
    Box::pin(replace(&storage, &notes[0], None)).await?;
    assert!(groups.get(SPACE, &id).await?.is_none());
    assert!(entities.get(SPACE, &entity.base.id).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn independent_edit_is_preserved_and_refused_once() -> anyhow::Result<()> {
    for embedded in [true, false] {
        Box::pin(check_edit(embedded)).await?;
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn check_edit(embedded: bool) -> anyhow::Result<()> {
    let storage = Box::pin(fixture(embedded)).await?;
    let notes = Box::pin(publish_notes(&storage)).await?;
    let mut entity = Box::pin(decision_entity(&storage, &notes[0], false)).await?;
    let id = entity.base.id.clone();
    entity.display_name = "Independent name".into();
    let entities = EntityRepository::new(storage.clone());
    let updated = entities.update(SPACE, &id, entity).await?;
    let hash = elephant_storage::entity_profile_embedding_repository::entity_input_hash(&updated);
    entities
        .set_name_embedding(SPACE, &id, &[0.2, 0.8], "legacy", &hash)
        .await?;
    if !embedded && closure_mode() == ClosureMode::Indexed {
        assert!(Box::pin(rebuild(&storage)).await?.is_some());
    }
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    Box::pin(replace(
        &storage,
        &notes[0],
        Some("decision_inverse_requires_independent_baseline"),
    ))
    .await?;
    assert_eq!(
        entities.get(SPACE, &id).await?.unwrap().display_name,
        "Independent name"
    );
    Ok(())
}

#[tokio::test]
async fn separately_supported_enrichment_survives_replacement() -> anyhow::Result<()> {
    for source_backed in [false, true] {
        Box::pin(check_enrichment(source_backed)).await?;
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn check_enrichment(source_backed: bool) -> anyhow::Result<()> {
    let storage = StorageClient::new_embedded().await?;
    let notes = Box::pin(publish_notes(&storage)).await?;
    let entity = Box::pin(decision_entity(&storage, &notes[0], source_backed)).await?;
    let id = entity.base.id.clone();
    let mut enriched = entity.clone();
    // B supplies its own revision and proof. The original support, when
    // present, still lives in the ledger until A's replacement commits.
    enriched.base.provenance.sources = vec![notes[1].source_id.clone()];
    Box::pin(commit(
        &storage,
        &notes[1],
        "enriched",
        CanonicalMaintenanceOrigin::IndependentMutation,
        vec![CanonicalEffect {
            before: Some(CanonicalRecord::Entity(Box::new(entity))),
            after: Some(CanonicalRecord::Entity(Box::new(enriched))),
        }],
    ))
    .await?;
    let sources = SourcePublicationRepository::new(storage.clone());
    let proofs = sources.support_for_record(SPACE, &id).await?;
    assert_eq!(proofs.len(), 1 + usize::from(source_backed));
    assert!(proofs.iter().all(|proof| !proof.independent));
    Box::pin(replace(&storage, &notes[0], None)).await?;
    let kept = EntityRepository::new(storage.clone())
        .get(SPACE, &id)
        .await?
        .unwrap();
    assert_eq!(kept.base.provenance.sources, [notes[1].source_id.clone()]);
    let proofs = sources.support_for_record(SPACE, &id).await?;
    assert_eq!(proofs.len(), 1);
    assert_eq!(proofs[0].source_id, notes[1].source_id);
    assert_eq!(
        proofs[0].record_fingerprint,
        CanonicalRecord::Entity(Box::new(kept)).fingerprint()?
    );
    assert!(CanonicalRepository::new(storage)
        .receipt(SPACE, "created")
        .await?
        .is_none());
    Ok(())
}
