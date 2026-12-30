//! Shared metadata publication fixture for storage and read-surface tests.
#![allow(clippy::unwrap_used)]
use super::{
    source_plan_id, ArtifactStatus, FromStr, IngestMode, PublicationFence, RecordId, Repository,
    SourcePublicationManifest, SourcePublicationManifestRepository, SpaceConfigToken,
    StorageClient, TableName, Utc, Uuid, WorkArtifact, WorkItem, WorkItemStatus, WorkRun,
};
use elephant_types::{records::base::BaseFields, Link};

pub(super) fn base(table: TableName, space: &str) -> BaseFields {
    BaseFields::new(
        RecordId::new_v4(table),
        space.into(),
        "manifest-fixture".into(),
    )
}

pub(super) fn artifact(space: &str, kind: &str, data: serde_json::Value) -> WorkArtifact {
    WorkArtifact {
        base: base(TableName::WorkArtifact, space),
        work_run: Link::new(RecordId::new_v4(TableName::WorkRun)),
        artifact_type: kind.into(),
        data,
        status: ArtifactStatus::Validated,
        validation_errors: None,
        validated_at: Some(Utc::now()),
        committed_at: None,
    }
}

pub(super) fn work_item(space: &str, kind: &str, payload: serde_json::Value) -> WorkItem {
    WorkItem {
        base: base(TableName::WorkItem, space),
        kind: kind.into(),
        payload,
        status: WorkItemStatus::Runnable,
        priority: 0,
        idempotency_key: Uuid::new_v4().to_string(),
        attempts: 0,
        lease_expires_at: None,
        leased_by: None,
        run_after: None,
        last_error: None,
    }
}

pub(super) async fn create_successful_origin_with_payload(
    storage: &StorageClient,
    artifact: &WorkArtifact,
    payload: serde_json::Value,
) -> WorkItem {
    let mut item = work_item(&artifact.base.space_id, "fixture_origin", payload);
    item.status = WorkItemStatus::Done;
    crate::WorkItemRepository::new(storage.clone())
        .create(item.clone())
        .await
        .unwrap();
    let mut run_base = base(TableName::WorkRun, &artifact.base.space_id);
    run_base.id = artifact.work_run.id().clone();
    let run = WorkRun {
        base: run_base,
        work_item: Link::new(item.base.id.clone()),
        attempt: 1,
        started_at: Utc::now(),
        completed_at: Some(Utc::now()),
        success: true,
        error: None,
        metrics: elephant_types::records::work::WorkRunMetrics::default(),
        worker_id: "fixture".into(),
        worker_version: "1".into(),
        model_version: None,
        prompt_id: None,
        config_hash: None,
    };
    crate::WorkRunRepository::new(storage.clone())
        .create(run)
        .await
        .unwrap();
    item
}

pub(super) async fn complete_claim(storage: &StorageClient, item: &WorkItem) {
    crate::WorkItemRepository::new(storage.clone())
        .update_running_for_worker(
            &item.base.space_id,
            &item.base.id,
            item.leased_by.as_deref().unwrap(),
            WorkItemStatus::Done,
            None,
        )
        .await
        .unwrap()
        .unwrap();
}

pub(super) fn plan_payload(manifest: &SourcePublicationManifest) -> serde_json::Value {
    serde_json::json!({
        "_publication": manifest.publication,
        "_source_configuration": manifest.configuration,
        "_source_plan": source_plan_id(&manifest.publication, &manifest.configuration),
    })
}

pub(super) async fn claim_plan_work(
    storage: &StorageClient,
    manifest: &SourcePublicationManifest,
    kind: &str,
    payload: serde_json::Value,
) -> WorkItem {
    let item = work_item(&manifest.space_id, kind, payload);
    let items = crate::WorkItemRepository::new(storage.clone());
    items.create(item.clone()).await.unwrap();
    items
        .claim_with_lease(
            &manifest.space_id,
            &item.base.id,
            "replan-fixture",
            Utc::now() + chrono::Duration::minutes(5),
        )
        .await
        .unwrap()
        .unwrap()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture, repository, and mutation owners alive through the original conformance phase."
)]
pub(super) async fn new_version_metadata(
    storage: &StorageClient,
    next: &mut SourcePublicationManifest,
) -> WorkItem {
    let space = next.space_id.clone();
    let candidates = crate::WorkArtifactRepository::new(storage.clone());
    let mut candidate = artifact(
        &space,
        "source_metadata",
        serde_json::json!({"source_id": next.publication.source_id.to_string()}),
    );
    let metadata_payload = candidate.data.clone();
    candidate
        .data
        .as_object_mut()
        .unwrap()
        .extend(plan_payload(next).as_object().unwrap().clone());
    let mut bundle = artifact(
        &space,
        "commit_bundle",
        serde_json::json!({
            "publication": next.publication, "source_artifact_id": candidate.base.id.to_string(),
            "source_artifact_type": "source_metadata", "bundle_kind": "source_metadata",
            "payload": {"kind":"source_metadata", "data":metadata_payload},
        }),
    );
    bundle.work_run = candidate.work_run.clone();
    // Admit the intended payload once: private original producer evidence must
    // not be invalidated by rewriting semantic intent after admission.
    create_successful_origin_with_payload(storage, &bundle, plan_payload(next)).await;
    candidates.create(candidate).await.unwrap();
    candidates.create(bundle.clone()).await.unwrap();
    next.metadata_artifact_ids = vec![bundle.base.id.clone()];
    let mut payload = plan_payload(next);
    payload["work_run_id"] = serde_json::json!(bundle.work_run.id().to_string());
    let claim = claim_plan_work(storage, next, "commit_artifacts", payload).await;
    let attempt = crate::work_attempt_repository::fence_from_claim(&claim).unwrap();
    SourcePublicationManifestRepository::new(storage.clone())
        .register_bundle(&space, &next.publication, &bundle.base.id, &attempt)
        .await
        .unwrap();
    claim
}

pub(super) async fn stage_actual_metadata_acceptance(
    storage: &StorageClient,
    accepted: &elephant_types::publication::OperationReceipt,
    configuration: SpaceConfigToken,
) -> SourcePublicationManifest {
    let mut manifest = SourcePublicationManifest {
        historical_adoption: None,
        space_id: accepted.space_id.clone(),
        publication: PublicationFence {
            source_id: accepted.source_id.clone(),
            generation: accepted.source_generation.clone(),
            revision_id: accepted.desired_revision.clone().unwrap(),
            operation_id: accepted.operation_id.clone(),
        },
        mode: IngestMode::Metadata,
        configuration,
        embedding_profile: None,
        documents: Vec::new(),
        metadata_artifact_ids: Vec::new(),
        planning_artifact_ids: Vec::new(),
        bundles: Vec::new(),
        embeddings: Vec::new(),
        embedding_work_item_ids: Vec::new(),
    };
    let stage = new_version_metadata(storage, &mut manifest).await;
    complete_claim(storage, &stage).await;
    SourcePublicationManifestRepository::new(storage.clone())
        .set_operation_plan(manifest.clone())
        .await
        .unwrap();
    manifest
}

pub(super) async fn publish_actual_metadata_acceptance(
    storage: &StorageClient,
    manifest: &SourcePublicationManifest,
) -> crate::canonical_commit::CanonicalCommitReceipt {
    publish_metadata_with_dependent(storage, manifest, None).await
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture, repository, and mutation owners alive through the original conformance phase."
)]
pub(super) async fn publish_metadata_with_dependent(
    storage: &StorageClient,
    manifest: &SourcePublicationManifest,
    dependent: Option<crate::canonical_commit::CanonicalRecord>,
) -> crate::canonical_commit::CanonicalCommitReceipt {
    use crate::canonical_commit::{
        CanonicalCommit, CanonicalPublicationContext, CanonicalRecord, CanonicalRepository,
    };
    let claim = claim_plan_work(
        storage,
        manifest,
        "finalize_source_revision",
        plan_payload(manifest),
    )
    .await;
    let attempt = crate::work_attempt_repository::fence_from_claim(&claim).unwrap();
    let requirements = SourcePublicationManifestRepository::new(storage.clone())
        .requirements_for_attempt(&manifest.space_id, &manifest.publication, &attempt)
        .await
        .unwrap();
    let canonical = CanonicalRepository::new(storage.clone());
    let mut plan = canonical
        .prepare_source_replacement(&manifest.space_id, &manifest.publication)
        .await
        .unwrap();
    if let Some(row) = dependent {
        plan.push(None, Some(row)).unwrap();
    }
    let artifacts = crate::WorkArtifactRepository::new(storage.clone());
    for id in &manifest.metadata_artifact_ids {
        let bundle = artifacts
            .get(&manifest.space_id, id)
            .await
            .unwrap()
            .unwrap();
        let candidate_id =
            RecordId::from_str(bundle.data["source_artifact_id"].as_str().unwrap()).unwrap();
        let candidate = artifacts
            .get(&manifest.space_id, &candidate_id)
            .await
            .unwrap()
            .unwrap();
        for before in [bundle, candidate] {
            let mut after = before.clone();
            after.status = ArtifactStatus::Committed;
            after.committed_at = Some(Utc::now());
            after.base.updated_at = Utc::now();
            plan.push(
                Some(CanonicalRecord::WorkArtifact(Box::new(before))),
                Some(CanonicalRecord::WorkArtifact(Box::new(after))),
            )
            .unwrap();
        }
    }
    let before = crate::SourceRepository::new(storage.clone())
        .get(&manifest.space_id, &manifest.publication.source_id)
        .await
        .unwrap()
        .unwrap();
    let mut after = before.clone();
    after.current_ingest_mode = Some(IngestMode::Metadata);
    after.latest_ingest_decision = requirements.published_ingest_decision().unwrap();
    after.lifecycle_status = elephant_types::records::source::SourceLifecycleStatus::MetadataReady;
    after.base.updated_at = Utc::now();
    plan.push(
        Some(CanonicalRecord::Source(Box::new(before))),
        Some(CanonicalRecord::Source(Box::new(after))),
    )
    .unwrap();
    let receipt = canonical
        .commit(CanonicalCommit {
            space_id: manifest.space_id.clone(),
            commit_id: requirements.commit_id(),
            input_fingerprint: manifest.digest().unwrap(),
            replay_output: None,
            publication: Some(CanonicalPublicationContext {
                source: manifest.publication.clone(),
                attempt,
            }),
            plan,
            finalization: Some(requirements),
            maintenance: None,
        })
        .await
        .unwrap();
    complete_claim(storage, &claim).await;
    receipt
}

/// Finalize a real accepted successor using a metadata-only publication.
pub async fn publish_metadata_revision(
    storage: &StorageClient,
    accepted: &elephant_types::publication::OperationReceipt,
) {
    let token = crate::SpaceConfigRepository::new(storage.clone())
        .resolve_space(&accepted.space_id)
        .await
        .unwrap()
        .token;
    let manifest = stage_actual_metadata_acceptance(storage, accepted, token).await;
    Box::pin(publish_actual_metadata_acceptance(storage, &manifest)).await;
}
