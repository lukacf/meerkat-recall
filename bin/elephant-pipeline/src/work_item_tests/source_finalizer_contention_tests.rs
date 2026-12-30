//! Real accepted metadata sources sharing one canonical epoch. The staged
//! work and finalizers use the active dispatcher and original attempt receipts;
//! the fixture has no provider bindings and invokes no model or embedding.

use super::*;
use anyhow::Context as _;
use elephant_storage::source_publication::{AcceptSourceRevision, SourcePublicationRepository};
use elephant_storage::source_publication_manifest::SourcePublicationManifestRepository;
use elephant_types::publication::{OperationState, PublicationFence, SourcePrecondition};

pub(super) const SPACE: &str = "concurrent-finalizer-space";
pub(super) const ACTOR: &str = "concurrent-finalizer-oracle";
const COUNT: usize = 14;

#[path = "decision_inverse_tests.rs"]
mod decision_inverse_tests;

pub(super) async fn accept_sources(
    storage: &StorageClient,
    count: usize,
    with_document: bool,
) -> Vec<PublicationFence> {
    ensure_fixture_space(storage, SPACE, ACTOR).await;
    let configuration = SpaceConfigRepository::new(storage.clone())
        .resolve_space(SPACE)
        .await
        .unwrap()
        .token;
    let sources = SourcePublicationRepository::new(storage.clone());
    let mut publications = Vec::new();
    for index in 0..count {
        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                SPACE.into(),
                ACTOR.into(),
            ),
            SourceType::Manual,
            format!("metadata-content-{index}"),
        );
        source.set_requested_ingest_mode(IngestMode::Metadata);
        if with_document {
            source
                .set_manual_doc_template(&ManualDocTemplate {
                    doc_id: RecordId::new_v4(TableName::Doc).to_string(),
                    title: format!("Original document {index}"),
                    text: format!("Original accepted text {index}"),
                    sidecar_text: None,
                    media_attachments: Vec::new(),
                    rendition_key: format!("readiness-document-{index}"),
                    metadata: serde_json::json!({}),
                })
                .unwrap();
        }
        let accepted = sources
            .accept(AcceptSourceRevision {
                source: source.clone(),
                revision_id: "r1".into(),
                expected: SourcePrecondition::Absent,
                idempotency_key: format!("accept-{index}"),
                request_fingerprint: format!("request-{index}"),
                reactivate: false,
                recreate_after_erasure: false,
                authorized: None,
                authorized_document: None,
            })
            .await
            .unwrap();
        let publication = PublicationFence {
            source_id: accepted.source_id,
            generation: accepted.source_generation,
            revision_id: accepted.desired_revision.unwrap(),
            operation_id: accepted.operation_id,
        };
        if with_document {
            Box::pin(elephant_storage::source_intake::stage_source_revision(
                storage,
                &source,
                &publication,
            ))
            .await
            .unwrap();
        }
        elephant_pipeline::source_queue::enqueue_source_plan(
            storage,
            &source,
            &publication,
            &configuration,
            ACTOR,
        )
        .await
        .unwrap();
        publications.push(publication);
    }
    drop(sources);
    publications
}

async fn dispatch(storage: &StorageClient, item: &WorkItem) -> anyhow::Result<WorkRunMetrics> {
    let run = RecordId::new_v4(TableName::WorkRun);
    Box::pin(dispatch_fixture_with_extractor(
        item,
        &run,
        storage.clone(),
        &WorkQueueWorkerConfig::default(),
        &TmContext::none(),
        None,
    ))
    .await
}

#[derive(Debug)]
pub(super) enum FinalizerOutcome {
    Completed,
    ExecutionFailed {
        class: FailureClass,
        action: RetryAction,
        error: anyhow::Error,
    },
}

/// Use the worker's complete failure path for an already claimed attempt. The shared
/// stage fixture intentionally terminalizes errors other than dependencies;
/// that would bypass the finite transient retries needed for a commit-time CAS
/// conflict, which the finalizer adapter deliberately does not reclassify.
async fn dispatch_finalizer(
    storage: &StorageClient,
    claimed: &WorkItem,
    run_id: &RecordId,
) -> anyhow::Result<FinalizerOutcome> {
    Box::pin(dispatch_prepared(storage, claimed, run_id, None)).await
}

pub(super) async fn dispatch_claimed(
    storage: &StorageClient,
    claimed: &WorkItem,
    extractor: Option<&dyn Extractor>,
) -> anyhow::Result<FinalizerOutcome> {
    let run_id = prepare_claimed_run(storage, claimed)
        .await
        .context("prepare original claimed run")?;
    Box::pin(dispatch_prepared(storage, claimed, &run_id, extractor))
        .await
        .context("dispatch and settle original claimed run")
}

async fn prepare_claimed_run(
    storage: &StorageClient,
    claimed: &WorkItem,
) -> anyhow::Result<RecordId> {
    let space = claimed.base.space_id.as_str();
    let attempt = elephant_storage::work_attempt_repository::fence_from_claim(claimed)?;
    ensure_fixture_space(storage, space, ACTOR).await;
    let run_id = RecordId::new_v4(TableName::WorkRun);
    let mut metrics = WorkRunMetrics::default();
    metrics
        .custom
        .insert("attempt_fence".into(), serde_json::to_value(&attempt)?);
    // Production creates the original fenced receipt in one write. Creating
    // an unfenced row and updating it afterward adds a fixture-only conflict
    // window before dispatch; keep the original ID and attempt together.
    let mut base = claimed.base.clone();
    base.id = run_id;
    base.created_by = ACTOR.into();
    base.created_at = Utc::now();
    base.updated_at = base.created_at;
    let run = WorkRun {
        base,
        work_item: Link::new(claimed.base.id.clone()),
        attempt: claimed.attempts,
        started_at: Utc::now(),
        completed_at: None,
        success: false,
        error: None,
        metrics,
        worker_id: "test-worker".into(),
        worker_version: "test-v1".into(),
        model_version: None,
        prompt_id: None,
        config_hash: None,
    };
    Ok(create_fixture_run(storage, &run).await)
}

async fn dispatch_prepared(
    storage: &StorageClient,
    claimed: &WorkItem,
    run_id: &RecordId,
    extractor: Option<&dyn Extractor>,
) -> anyhow::Result<FinalizerOutcome> {
    let space = claimed.base.space_id.as_str();
    let attempt = elephant_storage::work_attempt_repository::fence_from_claim(claimed)?;
    let observer = elephant_pipeline::provider_usage::DurableUsageObserver::for_attempt(
        storage.clone(),
        run_id,
        attempt,
    );
    let config = WorkQueueWorkerConfig::default();
    let started = std::time::Instant::now();
    let result = storage
        .with_activity(
            elephant_pipeline::provider_dispatch::with_dispatch_observer(
                observer.clone(),
                Box::pin(super::super::execute_work_item_with_extractor(
                    claimed,
                    run_id,
                    storage.clone(),
                    &config,
                    &TmContext::none(),
                    extractor,
                )),
            ),
        )
        .await?;
    let completed_at = Utc::now();
    let wall_time_ms = u64::try_from(started.elapsed().as_millis()).expect("bounded fixture time");
    let usage = observer
        .summarize(AttemptUsage::reserved(0, 0.0))
        .await
        .context("summarize original attempt usage")?;
    drop(observer);
    match result {
        Ok(mut metrics) => {
            let mut run = WorkRunRepository::new(storage.clone())
                .get(space, run_id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("original run disappeared"))?;
            for (key, value) in run.metrics.custom {
                metrics.custom.entry(key).or_insert(value);
            }
            usage.write_metrics(&mut metrics)?;
            metrics.wall_time_ms = wall_time_ms;
            run.metrics = metrics;
            run.success = true;
            run.completed_at = Some(completed_at);
            WorkRunRepository::new(storage.clone())
                .update(space, run_id, run)
                .await
                .context("persist original successful run")?;
            elephant_pipeline::provider_usage::reconcile_finished_usage(storage, space, run_id)
                .await
                .context("reconcile original successful usage")?;
            let queue =
                WorkQueue::new(storage.clone(), WorkQueueConfig::default()).for_attempt(claimed)?;
            complete_work_item_and_promote(
                &queue,
                &DagExecutor::new(storage.clone()),
                space,
                &claimed.base.id,
            )
            .await
            .context("complete original work item")?;
            Ok(FinalizerOutcome::Completed)
        }
        Err(error) => {
            let (class, action) = Box::pin(source_runtime::record_failed_execution(
                storage,
                claimed,
                run_id,
                &error,
                &usage,
                completed_at,
                wall_time_ms,
                &config,
            ))
            .await?;
            Box::pin(source_runtime::apply_failed_disposition(
                storage, claimed, &error, class, action,
            ))
            .await?;
            Ok(FinalizerOutcome::ExecutionFailed {
                class,
                action,
                error,
            })
        }
    }
}

/// Close actual metadata producers while retaining their original finalizers.
pub(super) async fn stage_finalizers(
    storage: &StorageClient,
    count: usize,
    with_document: bool,
) -> (Vec<PublicationFence>, Vec<WorkItem>) {
    let publications = Box::pin(accept_sources(storage, count, with_document)).await;
    let finalizers = Box::pin(run_stages_before_finalization(storage, count)).await;
    (publications, finalizers)
}

async fn run_stages_before_finalization(storage: &StorageClient, count: usize) -> Vec<WorkItem> {
    let kind = elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND;
    Box::pin(run_until(storage, count, kind)).await
}

async fn run_until(storage: &StorageClient, count: usize, kind: &str) -> Vec<WorkItem> {
    let items = WorkItemRepository::new(storage.clone());
    for _ in 0..count * 8 {
        let ready = items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .unwrap();
        let stages: Vec<_> = ready.into_iter().filter(|item| item.kind != kind).collect();
        if stages.is_empty() {
            break;
        }
        for item in stages {
            Box::pin(dispatch(storage, &item)).await.unwrap();
        }
    }
    let waiting = items
        .find_by_status(SPACE, WorkItemStatus::Runnable)
        .await
        .unwrap();
    drop(items);
    assert_eq!(waiting.len(), count);
    assert!(waiting.iter().all(|item| item.kind == kind));
    waiting
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn ready_publications_progress_during_successive_bundle_arrivals() -> anyhow::Result<()> {
    const WAVES: usize = 4;
    let storage = StorageClient::new_embedded().await?;
    let sources = Box::pin(accept_sources(&storage, WAVES * 2, false)).await;
    let mut commits = Box::pin(run_until(&storage, WAVES * 2, COMMIT_ARTIFACTS_KIND)).await;
    // Accept inputs up front so each new arrival models the end of extraction,
    // independent of providers, wall-clock sleeps or a concurrent head change.
    for commit in commits.drain(..WAVES) {
        Box::pin(dispatch(&storage, &commit)).await?;
    }
    let items = WorkItemRepository::new(storage.clone());
    let ready = items
        .find_by_status(SPACE, WorkItemStatus::Runnable)
        .await?;
    let finalizers: Vec<_> = ready
        .into_iter()
        .filter(|item| {
            item.kind == elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
        })
        .collect();
    assert_eq!(finalizers.len(), WAVES);
    for (finalizer, arriving) in finalizers.iter().zip(&commits) {
        let (published, staged) = tokio::join!(
            Box::pin(dispatch(&storage, finalizer)),
            Box::pin(dispatch(&storage, arriving)),
        );
        published?;
        staged?;
    }
    let remaining = items
        .find_by_status(SPACE, WorkItemStatus::Runnable)
        .await?;
    assert_eq!(remaining.len(), WAVES);
    for item in remaining {
        Box::pin(dispatch(&storage, &item)).await?;
    }
    let publications = SourcePublicationRepository::new(storage);
    for source in sources {
        let head = publications.head(SPACE, &source.source_id).await?.unwrap();
        assert_eq!(head.published_revision.as_deref(), Some("r1"));
    }
    Ok(())
}

#[tokio::test]
async fn unresolved_shared_support_refuses_replacement_on_the_first_attempt() -> anyhow::Result<()>
{
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await?
        } else {
            let storage = StorageClient::new_memory().await?;
            Box::pin(initialize_fixture_schema(&storage)).await;
            storage
        };
        Box::pin(check_shared_support_refusal(&storage)).await?;
    }
    Ok(())
}

async fn stage_replacement(
    storage: &StorageClient,
) -> anyhow::Result<(
    Vec<PublicationFence>,
    elephant_storage::source_intake::AcceptedSourceIntake,
)> {
    let (published, finalizers) = Box::pin(stage_finalizers(storage, 2, false)).await;
    for item in finalizers {
        Box::pin(dispatch(storage, &item)).await?;
    }
    let next = Box::pin(accept_replacement(storage, &published[0], false)).await?;
    Ok((published, next))
}

async fn accept_replacement(
    storage: &StorageClient,
    first: &PublicationFence,
    restrict: bool,
) -> anyhow::Result<elephant_storage::source_intake::AcceptedSourceIntake> {
    use elephant_storage::source_intake::{IntakeControl, PreparedSourceIntake};
    let mut source = SourceRepository::new(storage.clone())
        .get(SPACE, &first.source_id)
        .await?
        .unwrap();
    if restrict {
        source.base.security.labels = vec!["family".into()];
    }
    let intake = Box::pin(PreparedSourceIntake::prepare(
        storage,
        source,
        IntakeControl {
            revision_id: Some("r2".into()),
            expected_generation: Some(first.generation.clone()),
            idempotency_key: Some(format!("replace-{}", first.source_id)),
            ..IntakeControl::default()
        },
    ))
    .await?;
    let next = Box::pin(intake.accept(storage)).await?;
    Box::pin(elephant_pipeline::source_queue::enqueue_accepted_source(
        storage,
        &next.source,
        &next.publication,
        ACTOR,
    ))
    .await?;

    Ok(next)
}

async fn check_shared_support_refusal(storage: &StorageClient) -> anyhow::Result<()> {
    use elephant_storage::EntityRepository;
    use elephant_types::records::{Entity, EntityType};
    let (published, next) = Box::pin(stage_replacement(storage)).await?;
    let first = &published[0];
    let sources = SourcePublicationRepository::new(storage.clone());
    let previous = sources
        .operation(SPACE, &first.operation_id)
        .await?
        .unwrap();
    assert_eq!(previous.published_revision.as_deref(), Some("r1"));

    // Historical graph data can name both sources without a per-source support receipt.
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Entity),
        SPACE.into(),
        ACTOR.into(),
    );
    base.provenance.sources = published.iter().map(|p| p.source_id.clone()).collect();
    let entities = EntityRepository::new(storage.clone());
    let entity = entities
        .create(Entity::new(
            base,
            EntityType::new("project"),
            "Shared project".into(),
        ))
        .await?;

    let [item]: [WorkItem; 1] = Box::pin(run_stages_before_finalization(storage, 1))
        .await
        .try_into()
        .unwrap();
    Box::pin(expect_terminal_refusal(storage, &item)).await?;
    let failed = sources
        .operation(SPACE, &next.operation.operation_id)
        .await?
        .unwrap();
    let response = elephant_types::publication_wire::operation(&failed);
    assert_eq!(response.state, "failed_final");
    assert_eq!(
        response.error_code.as_deref(),
        Some("source_erasure_unresolved_shared_support")
    );
    let head = sources.head(SPACE, &first.source_id).await?.unwrap();
    assert_eq!(head.generation, next.publication.generation);
    assert_eq!(head.published_revision.as_deref(), Some("r1"));
    // A stopped-copy probe can reproduce the first refusal from the failed
    // publication itself, without another claim or any new operation.
    assert_eq!(head.source_id, next.publication.source_id);
    assert_eq!(head.operation_id, next.publication.operation_id);
    assert_eq!(
        head.desired_revision.as_ref(),
        Some(&next.publication.revision_id)
    );
    let canonical = elephant_storage::canonical_commit::CanonicalRepository::new(storage.clone());
    let epoch = canonical.observe_epoch(SPACE).await?;
    let probe = Box::pin(canonical.prepare_source_replacement(SPACE, &next.publication)).await;
    assert!(matches!(
        probe, Err(elephant_storage::StorageError::Conflict(reason))
            if reason == "source_erasure_unresolved_shared_support"
    ));
    assert_eq!(canonical.observe_epoch(SPACE).await?, epoch);
    drop(canonical);
    assert_eq!(sources.head(SPACE, &first.source_id).await?, Some(head));
    assert_eq!(
        sources
            .operation(SPACE, &next.publication.operation_id)
            .await?,
        Some(failed)
    );
    assert_eq!(
        sources.operation(SPACE, &first.operation_id).await?,
        Some(previous)
    );
    drop(sources);
    let preserved = entities.get(SPACE, &entity.base.id).await?.unwrap();
    drop(entities);
    assert_eq!(
        preserved.base.provenance.sources,
        entity.base.provenance.sources
    );
    assert_eq!(preserved.display_name, entity.display_name);
    Ok(())
}

async fn expect_terminal_refusal(storage: &StorageClient, item: &WorkItem) -> anyhow::Result<()> {
    let work = WorkItemRepository::new(storage.clone());
    let claimed = work
        .claim_with_lease(
            SPACE,
            &item.base.id,
            ACTOR,
            Utc::now() + chrono::Duration::minutes(5),
        )
        .await?
        .unwrap();
    let outcome = Box::pin(dispatch_claimed(storage, &claimed, None)).await?;
    assert!(
        matches!(
            outcome,
            FinalizerOutcome::ExecutionFailed {
                class: FailureClass::Terminal,
                action: RetryAction::Fail,
                ..
            }
        ),
        "{outcome:?}"
    );

    let item = work.get(SPACE, &item.base.id).await?.context("finalizer")?;
    drop(work);
    assert_eq!((item.status, item.attempts), (WorkItemStatus::Failed, 1));
    Ok(())
}

#[tokio::test]
async fn replacement_refuses_an_archived_foreign_reference_that_can_restore() -> anyhow::Result<()>
{
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await?
        } else {
            let storage = StorageClient::new_memory().await?;
            Box::pin(initialize_fixture_schema(&storage)).await;
            storage
        };
        Box::pin(check_archived_foreign_attribute(&storage)).await?;
    }
    Ok(())
}

async fn lifecycle_request(
    sources: &SourcePublicationRepository,
    id: &RecordId,
    key: &str,
) -> anyhow::Result<elephant_storage::source_publication::SourceMutation> {
    Ok(elephant_storage::source_publication::SourceMutation {
        space_id: SPACE.into(),
        source_id: id.clone(),
        expected: SourcePrecondition::Generation(
            sources.head(SPACE, id).await?.unwrap().generation,
        ),
        idempotency_key: key.into(),
        request_fingerprint: format!("fixture-{key}"),
        actor: ACTOR.into(),
        authorized_document: None,
        authorized: sources.authorization_snapshot(SPACE, id).await?.unwrap(),
    })
}

async fn check_archived_foreign_attribute(storage: &StorageClient) -> anyhow::Result<()> {
    use elephant_storage::{AttributeRepository, EntityRepository};
    use elephant_types::records::{Attribute, Entity, EntityType, Literal};
    let (published, next) = Box::pin(stage_replacement(storage)).await?;
    let entities = EntityRepository::new(storage.clone());
    let mut owned = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            SPACE.into(),
            ACTOR.into(),
        ),
        EntityType::new("project"),
        "Previous project".into(),
    );
    owned
        .base
        .provenance
        .sources
        .push(published[0].source_id.clone());
    let owned = entities.create(owned).await?;
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Attribute),
        SPACE.into(),
        ACTOR.into(),
    );
    base.provenance.sources.push(published[1].source_id.clone());
    base.security.labels = vec!["private archive".into()];
    base.security.level = 3;
    let attributes = AttributeRepository::new(storage.clone());
    let attribute = attributes
        .create(Attribute {
            base,
            subject: elephant_types::Link::new(owned.base.id.clone()),
            attr_type: "old_name".into(),
            value: Literal::String("Retained archive value".into()),
            confidence: 1.0,
            status: elephant_types::records::rel::ClaimStatus::default(),
            validity_window: None,
            evidence: Vec::new(),
            temporal_audit: None,
        })
        .await?;
    let sources = SourcePublicationRepository::new(storage.clone());
    let withdraw =
        lifecycle_request(&sources, &published[1].source_id, "archive-foreign-source").await?;
    sources.retract(withdraw).await?;
    let original = attributes
        .get_with_deleted(SPACE, &attribute.base.id)
        .await?
        .unwrap();
    assert!(original.base.deleted_at.is_some());
    assert!(sources
        .support_for_record(SPACE, &attribute.base.id)
        .await?
        .is_empty());
    let [item]: [WorkItem; 1] = Box::pin(run_stages_before_finalization(storage, 1))
        .await
        .try_into()
        .unwrap();
    Box::pin(expect_terminal_refusal(storage, &item)).await?;
    let failed = sources
        .operation(SPACE, &next.operation.operation_id)
        .await?
        .unwrap();
    let wire = elephant_types::publication_wire::operation(&failed);
    assert_eq!(wire.state, "failed_final");
    assert_eq!(
        wire.error_code.as_deref(),
        Some("source_erasure_unresolved_shared_support")
    );
    let head = sources.head(SPACE, &published[0].source_id).await?.unwrap();
    assert_eq!(head.published_revision.as_deref(), Some("r1"));
    assert!(entities.get(SPACE, &owned.base.id).await?.is_some());
    assert_eq!(
        attributes
            .get_with_deleted(SPACE, &attribute.base.id)
            .await?,
        Some(original.clone())
    );
    assert!(attributes.get(SPACE, &attribute.base.id).await?.is_none());

    // A logical replacement does not authorize removal of foreign history.
    // The physical erasure path independently refuses before reserving a purge.
    let erase = lifecycle_request(
        &sources,
        &published[0].source_id,
        "erase-with-foreign-inverse",
    )
    .await?;
    let refusal = sources.erase_live(erase).await.unwrap_err();
    assert_eq!(
        refusal.publication_refusal_code(),
        Some("source_erasure_unresolved_shared_support")
    );
    assert_eq!(
        sources.head(SPACE, &published[0].source_id).await?,
        Some(head)
    );
    assert!(storage.recovery_status().ready);
    assert_eq!(
        sources
            .operation(SPACE, &next.operation.operation_id)
            .await?,
        Some(failed)
    );

    // The other source owns a restorable before-image. Restoring it puts the
    // exact attribute and its original access rules back, including the subject.
    let restore =
        lifecycle_request(&sources, &published[1].source_id, "restore-foreign-source").await?;
    assert!(sources.restore_retracted(&restore).await?.is_some());
    let revived = attributes.get(SPACE, &attribute.base.id).await?.unwrap();
    assert_eq!(revived.base.security, original.base.security);
    assert_eq!(revived.base.provenance, original.base.provenance);
    assert_eq!(revived.value, attribute.value);
    assert_eq!(revived.subject.id(), &owned.base.id);
    assert!(entities.get(SPACE, revived.subject.id()).await?.is_some());
    assert!(sources
        .support_for_record(SPACE, &attribute.base.id)
        .await?
        .is_empty());
    let reader = elephant_storage::read_eligibility::ReadEligibility::new(storage.clone());
    assert!(reader
        .project(revived.clone(), &|base| base.security.level < 3)
        .await?
        .is_none());
    assert!(
        reader.project(revived, &|_| true).await?.is_none(),
        "a headed record with no authoritative support remains unreadable"
    );
    let restored_source = SourceRepository::new(storage.clone())
        .get(SPACE, &published[1].source_id)
        .await?
        .unwrap();
    assert!(reader.project(restored_source, &|_| true).await?.is_some());
    drop(reader);
    // Each erasure still requires its own authorized request. Once the actual
    // owner erases the foreign record the original subject can also be erased.
    let erase_foreign =
        lifecycle_request(&sources, &published[1].source_id, "erase-foreign-owner").await?;
    sources.erase_live(erase_foreign).await?;
    assert!(attributes
        .get_with_deleted(SPACE, &attribute.base.id)
        .await?
        .is_none());
    assert!(entities.get(SPACE, &owned.base.id).await?.is_some());
    drop(attributes);
    let erase_owner =
        lifecycle_request(&sources, &published[0].source_id, "erase-original-owner").await?;
    sources.erase_live(erase_owner).await?;
    drop(sources);
    assert!(entities
        .get_with_deleted(SPACE, &owned.base.id)
        .await?
        .is_none());
    drop(entities);
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep accepted-source staging, concurrent execution and final receipt assertions together"
)]
async fn concurrent_publications(embedded: bool) {
    let storage = if embedded {
        StorageClient::new_embedded().await.unwrap()
    } else {
        let storage = StorageClient::new_memory().await.unwrap();
        Box::pin(initialize_fixture_schema(&storage)).await;
        storage
    };
    let (publications, _) = Box::pin(stage_finalizers(&storage, COUNT, false)).await;
    let items = WorkItemRepository::new(storage.clone());
    let reuses = elephant_storage::source_lifecycle::replacement_plan_reuses();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(180);
    let mut completed = std::collections::BTreeSet::new();
    // Every round begins with all due finalizers together; completed source
    // publications provide the competing real epoch writes for their peers.
    // Scheduling is intentionally not asserted: the expected outcome is that
    // all accepted sources complete regardless of which publication wins.
    while completed.len() < COUNT {
        assert!(
            tokio::time::Instant::now() < deadline,
            "finalizers did not become quiescent"
        );
        let ready = items
            .find_by_status(SPACE, WorkItemStatus::Runnable)
            .await
            .unwrap();
        if ready.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            continue;
        }
        // The production queue acquires a batch serially before dispatching it.
        // Claim failures precede execution and cannot be counted as a consumed
        // execution attempt. Keep them outside the execution-error oracle.
        let mut claimed = Vec::with_capacity(ready.len());
        for item in ready {
            assert_eq!(
                item.kind,
                elephant_pipeline::source_finalization::FINALIZE_SOURCE_REVISION_KIND
            );
            let original = items
                .claim_with_lease(
                    SPACE,
                    &item.base.id,
                    ACTOR,
                    Utc::now() + chrono::Duration::minutes(5),
                )
                .await
                .unwrap_or_else(|error| {
                    panic!("pre-execution claim failed for {}: {error:#}", item.base.id)
                })
                .expect("original finalizer must be runnable before execution");
            assert_eq!(original.attempts, item.attempts + 1);
            assert_eq!(original.status, WorkItemStatus::Running);
            elephant_storage::work_attempt_repository::fence_from_claim(&original)
                .expect("original claimed authority before dispatch");
            claimed.push(original);
        }
        // Run rows and their original attempt fences are fixture setup, not
        // finalization. Finish them before concurrent canonical publication so
        // synthetic bookkeeping does not consume the query conflict budget.
        let run_ids = tokio::time::timeout_at(deadline, async {
            let mut runs = Vec::with_capacity(claimed.len());
            for item in &claimed {
                runs.push(prepare_claimed_run(&storage, item).await?);
            }
            Ok::<_, anyhow::Error>(runs)
        })
        .await
        .expect("bounded original run preparation")
        .expect("prepare original claimed runs");
        let results = tokio::time::timeout_at(
            deadline,
            futures::future::join_all(
                claimed
                    .iter()
                    .zip(&run_ids)
                    .map(|(item, run_id)| dispatch_finalizer(&storage, item, run_id)),
            ),
        )
        .await
        .expect("bounded concurrent publication");
        for (item, result) in claimed.iter().zip(results) {
            let outcome = result.unwrap_or_else(|error| {
                panic!(
                    "attempt bookkeeping failed for {} at claimed attempt {}: {error:#}",
                    item.base.id, item.attempts
                )
            });
            match outcome {
                FinalizerOutcome::Completed => {
                    assert!(completed.insert(item.base.id.clone()));
                }
                FinalizerOutcome::ExecutionFailed {
                    class,
                    action,
                    error,
                } => {
                    assert_eq!(class, classify_failure(&error));
                    assert!(
                        matches!(
                            class,
                            FailureClass::PendingDependencies | FailureClass::Transient
                        ),
                        "unexpected finalizer failure: {error:#}"
                    );
                    assert!(
                        matches!(
                            (class, action),
                            (FailureClass::PendingDependencies, RetryAction::Blocked { .. })
                                | (FailureClass::Transient, RetryAction::Retry { .. })
                        ),
                        "unexpected disposition {class:?}/{action:?} at claimed attempt {}: {error:#}",
                        item.attempts
                    );
                    let queued = items.get(SPACE, &item.base.id).await.unwrap().unwrap();
                    assert_eq!(
                        queued.status,
                        WorkItemStatus::Runnable,
                        "finalizer exhausted its preserved retry budget: {error:#}"
                    );
                    assert_eq!(
                        queued.attempts,
                        item.attempts - u32::from(class == FailureClass::PendingDependencies),
                        "execution budget mismatch for {} at claimed attempt {}, {class:?}/{action:?}: {error:#}",
                        item.base.id,
                        item.attempts
                    );
                    if elephant_pipeline::source_finalization::lost_publication_race(&error) {
                        assert_eq!(queued.priority, item.priority.saturating_sub(1));
                        let generation =
                            elephant_storage::work_attempt_repository::fence_from_claim(item)
                                .expect("original generation")
                                .generation;
                        let delay_secs = match generation {
                            0 | 1 => 2,
                            2 => 4,
                            3 => 6,
                            _ => 8,
                        };
                        assert_eq!(action, RetryAction::Blocked { delay_secs });
                    }
                    assert!(queued.run_after.is_some());
                    assert!(queued.leased_by.is_none() && queued.lease_expires_at.is_none());
                }
            }
        }
    }
    let sources = SourcePublicationRepository::new(storage.clone());
    let manifests = SourcePublicationManifestRepository::new(storage.clone());
    let canonical = elephant_storage::canonical_commit::CanonicalRepository::new(storage.clone());
    drop(storage);
    for publication in publications {
        let operation = sources
            .operation(SPACE, &publication.operation_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(operation.state, OperationState::Completed);
        assert_eq!(operation.published_revision.as_deref(), Some("r1"));
        assert_eq!(operation.source_generation, publication.generation);
        let completion = manifests
            .completion(SPACE, &publication)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completion.publication, publication);
        let receipt = canonical
            .receipt(SPACE, &completion.commit_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.publication_authority.as_ref(), Some(&publication));
    }
    drop(sources);
    drop(manifests);
    drop(canonical);
    assert!(items
        .find_by_status(SPACE, WorkItemStatus::Failed)
        .await
        .unwrap()
        .is_empty());
    assert!(items
        .find_by_status(SPACE, WorkItemStatus::Running)
        .await
        .unwrap()
        .is_empty());
    // Model-free fixture: no extraction work is regenerated by publication
    // retries, and every original work kind remains part of the metadata chain.
    let all = items.list(SPACE, COUNT * 16, None).await.unwrap();
    drop(items);
    assert!(all.len() < COUNT * 16);
    assert!(!all.iter().any(|item| item.kind == EXTRACT_ASSERTIONS_KIND));
    // A commit only lands at the epoch its finalizer prepared at, so each one
    // reused that prepared replacement instead of a second inventory.
    assert!(
        elephant_storage::source_lifecycle::replacement_plan_reuses() - reuses >= COUNT,
        "every published finalizer reuses its prepared replacement"
    );
}

#[tokio::test]
async fn embedded_fourteen_same_space_source_finalizers_complete() {
    Box::pin(concurrent_publications(true)).await;
}

#[tokio::test]
async fn surreal_fourteen_same_space_source_finalizers_complete() {
    Box::pin(concurrent_publications(false)).await;
}
