//! Persistence of a verdict seal with its artifact, against real storage on
//! both backends. The seals here are those of an empty proposal: what a
//! seal contains is not this module's subject, how it is kept is.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]

use super::*;
use elephant_storage::{WorkArtifactRepository, WorkItemRepository};
use elephant_types::ids::TableName;
use elephant_types::records::base::BaseFields;
use elephant_types::records::work::{
    ArtifactStatus, WorkItem, WorkItemStatus, WorkRun, WorkRunMetrics,
};
use elephant_types::Link;
use serde_json::json;

const SPACE: &str = "default";

async fn backends() -> Vec<StorageClient> {
    vec![
        StorageClient::new_memory().await.expect("surreal"),
        StorageClient::new_embedded().await.expect("embedded"),
    ]
}

async fn unfinished_run(storage: &StorageClient) -> WorkRun {
    let item_id = RecordId::new_v4(TableName::WorkItem);
    WorkItemRepository::new(storage.clone())
        .create(WorkItem {
            base: BaseFields::new(item_id.clone(), SPACE.into(), "test".into()),
            kind: "extract_assertions".into(),
            payload: json!({}),
            status: WorkItemStatus::Runnable,
            priority: 0,
            idempotency_key: format!("test:{item_id}"),
            attempts: 0,
            lease_expires_at: None,
            leased_by: None,
            run_after: None,
            last_error: None,
        })
        .await
        .expect("work item");
    WorkRunRepository::new(storage.clone())
        .create(WorkRun {
            base: BaseFields::new(
                RecordId::new_v4(TableName::WorkRun),
                SPACE.into(),
                "test".into(),
            ),
            work_item: Link::new(item_id),
            attempt: 1,
            started_at: chrono::Utc::now(),
            completed_at: None,
            success: false,
            error: None,
            metrics: WorkRunMetrics::default(),
            worker_id: "test-worker".into(),
            worker_version: "test".into(),
            model_version: None,
            prompt_id: None,
            config_hash: None,
        })
        .await
        .expect("work run")
}

fn candidate(space: &str, run: &RecordId) -> WorkArtifact {
    WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            space.into(),
            "test".into(),
        ),
        work_run: Link::new(run.clone()),
        artifact_type: crate::scheduler::extraction_work_kinds::KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
            .into(),
        data: json!({"assertions": []}),
        status: ArtifactStatus::Draft,
        validation_errors: None,
        validated_at: None,
        committed_at: None,
    }
}

fn frozen() -> VerificationSnapshot {
    VerificationSnapshot::new(
        crate::extraction::SupportEvidenceContext::Quote,
        crate::extraction::UnsupportedClaims::Reject,
        true,
        None,
    )
}

/// The seal of an empty proposal verified against a fresh node: two calls
/// give two different seals.
fn seal_of_an_empty_proposal() -> VerdictSeal {
    build_seal(
        &RecordId::new_v4(TableName::DocRevision),
        &RecordId::new_v4(TableName::DocNode),
        &[],
        &[],
        &[],
        false,
        &frozen(),
    )
    .expect("seal")
}

/// An unfinished run that froze its format, as it is stored.
async fn frozen_run(storage: &StorageClient) -> WorkRun {
    let run = unfinished_run(storage).await;
    freeze_format(storage, SPACE, &run.base.id, frozen())
        .await
        .expect("frozen");
    run_of(storage, &run.base.id).await
}

async fn run_of(storage: &StorageClient, id: &RecordId) -> WorkRun {
    WorkRunRepository::new(storage.clone())
        .get(SPACE, id)
        .await
        .expect("read")
        .expect("run")
}

fn stored(seal: &VerdictSeal) -> Value {
    serde_json::to_value(seal).expect("seal")
}

/// Same-operation retry: the identical paired write again changes nothing;
/// a different seal for the sealed artifact is an integrity failure and
/// changes nothing; no later run update loses, adds or replaces a seal.
#[tokio::test]
async fn a_retried_paired_write_is_idempotent_and_a_different_one_is_refused() {
    for storage in backends().await {
        let run = frozen_run(&storage).await;
        let id = run.base.id.clone();
        let artifacts = WorkArtifactRepository::new(storage.clone());
        let artifact = candidate(SPACE, &id);
        let seal = seal_of_an_empty_proposal();
        let sealed = json!({ artifact.base.id.to_string(): stored(&seal) });

        write_sealed_artifact(&storage, SPACE, &id, artifact.clone(), &seal)
            .await
            .expect("first write");
        let first = run_of(&storage, &id).await;
        assert_eq!(first.metrics.custom.get(VERDICT_SEALS_KEY), Some(&sealed));
        let staged = artifacts
            .get(SPACE, &artifact.base.id)
            .await
            .expect("read")
            .expect("artifact");

        // The identical operation again: accepted, nothing rewritten.
        write_sealed_artifact(&storage, SPACE, &id, artifact.clone(), &seal)
            .await
            .expect("retry");
        assert_eq!(run_of(&storage, &id).await, first);
        assert_eq!(
            artifacts.get(SPACE, &artifact.base.id).await.expect("read"),
            Some(staged.clone())
        );

        // Another seal for the artifact: an integrity failure, nothing changed.
        let error = write_sealed_artifact(
            &storage,
            SPACE,
            &id,
            artifact.clone(),
            &seal_of_an_empty_proposal(),
        )
        .await
        .expect_err("a different seal is refused");
        assert!(is_integrity_failure(&error), "{error}");
        assert_eq!(run_of(&storage, &id).await, first);
        assert_eq!(
            artifacts.get(SPACE, &artifact.base.id).await.expect("read"),
            Some(staged)
        );

        // A writer holding the run as it was before the seal (a renewal, a
        // progress update, a settlement) writes its whole record back.
        let mut stale = run.clone();
        stale.metrics.steps_taken = 3;
        stale.completed_at = Some(chrono::Utc::now());
        stale.success = true;
        WorkRunRepository::new(storage.clone())
            .update(SPACE, &id, stale)
            .await
            .expect("stale update");
        let settled = run_of(&storage, &id).await;
        assert_eq!(settled.metrics.steps_taken, 3);
        assert!(settled.success);
        assert_eq!(settled.metrics.custom.get(VERDICT_SEALS_KEY), Some(&sealed));

        // A whole-record update can neither replace the seal nor add one.
        for forged in [
            json!({ artifact.base.id.to_string(): stored(&seal_of_an_empty_proposal()) }),
            json!({ artifact.base.id.to_string(): stored(&seal), "work_artifact:other": stored(&seal) }),
        ] {
            let mut changed = settled.clone();
            changed
                .metrics
                .custom
                .insert(VERDICT_SEALS_KEY.into(), forged);
            assert!(WorkRunRepository::new(storage.clone())
                .update(SPACE, &id, changed)
                .await
                .is_err());
            assert_eq!(run_of(&storage, &id).await, settled);
        }
    }
}

/// Rollback: the artifact cannot be created in the transaction that already
/// staged the seal (its id is taken in another space). Neither the seal nor
/// the artifact is stored, so the verified proposal is not thrown away by a
/// leftover seal: the same operation retried under a free id is an ordinary
/// first write.
#[tokio::test]
async fn a_failed_paired_write_stores_neither_the_seal_nor_the_artifact() {
    for storage in backends().await {
        let run = frozen_run(&storage).await;
        let id = run.base.id.clone();
        let artifacts = WorkArtifactRepository::new(storage.clone());
        let artifact = candidate(SPACE, &id);
        let seal = seal_of_an_empty_proposal();
        let mut blocker = candidate("another-space", &id);
        blocker.base.id = artifact.base.id.clone();
        artifacts.create(blocker).await.expect("blocker");

        let error = write_sealed_artifact(&storage, SPACE, &id, artifact.clone(), &seal)
            .await
            .expect_err("the pair cannot commit");
        assert!(!is_integrity_failure(&error), "{error}");
        assert_eq!(run_of(&storage, &id).await, run);
        assert!(artifacts
            .get(SPACE, &artifact.base.id)
            .await
            .expect("read")
            .is_none());

        let retried = candidate(SPACE, &id);
        write_sealed_artifact(&storage, SPACE, &id, retried.clone(), &seal)
            .await
            .expect("retry");
        assert_eq!(
            run_of(&storage, &id)
                .await
                .metrics
                .custom
                .get(VERDICT_SEALS_KEY),
            Some(&json!({ retried.base.id.to_string(): stored(&seal) }))
        );
        assert!(artifacts
            .get(SPACE, &retried.base.id)
            .await
            .expect("read")
            .is_some());
    }
}

/// A run that froze no sealed format cannot seal, and nothing is stored.
#[tokio::test]
async fn a_run_without_a_frozen_format_seals_nothing() {
    for storage in backends().await {
        let run = unfinished_run(&storage).await;
        let artifact = candidate(SPACE, &run.base.id);
        assert!(write_sealed_artifact(
            &storage,
            SPACE,
            &run.base.id,
            artifact.clone(),
            &seal_of_an_empty_proposal()
        )
        .await
        .is_err());
        assert_eq!(run_of(&storage, &run.base.id).await, run);
        assert!(WorkArtifactRepository::new(storage.clone())
            .get(SPACE, &artifact.base.id)
            .await
            .expect("read")
            .is_none());
    }
}

/// With the new settings off no verdict records are produced, the producer
/// creates its artifact as before and the run record is not touched.
#[tokio::test]
async fn an_unsealed_artifact_leaves_its_run_untouched() {
    for storage in backends().await {
        let run = unfinished_run(&storage).await;
        WorkArtifactRepository::new(storage.clone())
            .create(candidate(SPACE, &run.base.id))
            .await
            .expect("artifact");
        let after = run_of(&storage, &run.base.id).await;
        assert_eq!(after, run);
        assert!(!after.metrics.custom.contains_key(VERDICT_SEALS_KEY));
        assert!(!after.metrics.custom.contains_key(VERIFICATION_FORMAT_KEY));
    }
}

/// Each update is refused as an integrity failure of the terminal class and
/// leaves the stored run as it was.
async fn assert_refused(storage: &StorageClient, id: &RecordId, updates: Vec<WorkRun>) {
    use crate::scheduler::execution_contract::{
        classify_failure, durable_failure_text, FailureClass,
    };
    for (position, update) in updates.into_iter().enumerate() {
        let before = run_of(storage, id).await;
        let refused = WorkRunRepository::new(storage.clone())
            .update(SPACE, id, update)
            .await
            .expect_err("the update is refused");
        // The store's refusal as it arrives unconverted under a worker
        // stage: terminal, and kept as the stage and the code.
        let code = elephant_storage::work_run_repository::WRITE_ONCE_CONFLICT;
        assert!(
            matches!(&refused, elephant_storage::StorageError::Conflict(stored) if stored == code),
            "update {position}: {refused}"
        );
        let unconverted = anyhow::Error::new(PipelineError::StorageError(
            elephant_storage::StorageError::Conflict(code.into()),
        ))
        .context("extract_assertions failed");
        assert_eq!(classify_failure(&unconverted), FailureClass::Terminal);
        assert_eq!(
            durable_failure_text(&unconverted),
            "extract_assertions failed: extraction_integrity:run_update",
            "update {position}"
        );
        // Converted, it is an integrity failure by its reason, terminal,
        // and kept as the code alone.
        let error = PipelineError::from(refused);
        assert!(is_integrity_failure(&error), "update {position}: {error}");
        let error = anyhow::Error::new(error);
        assert_eq!(
            classify_failure(&error),
            FailureClass::Terminal,
            "update {position}"
        );
        assert_eq!(
            durable_failure_text(&error),
            "extraction_integrity:run_update",
            "update {position}"
        );
        assert_eq!(run_of(storage, id).await, before, "update {position}");
    }
}

/// A run update that would add a seal, replace one, be the first to seal, or
/// change the frozen format is refused as a terminal integrity failure, not
/// as a storage conflict to retry. A writer that merely lacks the stored
/// values (it read the run earlier) is not refused: they are carried.
#[tokio::test]
async fn a_refused_run_update_is_a_terminal_integrity_failure_and_a_stale_one_is_carried() {
    for storage in backends().await {
        let repo = WorkRunRepository::new(storage.clone());
        let unfrozen = unfinished_run(&storage).await;
        let id = unfrozen.base.id.clone();
        let run = {
            freeze_format(&storage, SPACE, &id, frozen())
                .await
                .expect("frozen");
            run_of(&storage, &id).await
        };
        let artifact = candidate(SPACE, &id);
        let key = artifact.base.id.to_string();
        let seal = seal_of_an_empty_proposal();

        // A live run cannot be closed for seals by an update that supplies
        // the closure marker, whatever the value.
        let mut closing = run.clone();
        closing.metrics.custom.insert(
            elephant_storage::work_run_repository::SEALS_CLOSED_KEY.into(),
            json!(true),
        );
        let mut closing_false = run.clone();
        closing_false.metrics.custom.insert(
            elephant_storage::work_run_repository::SEALS_CLOSED_KEY.into(),
            json!(false),
        );
        assert_refused(&storage, &id, vec![closing, closing_false]).await;

        // The first seals map cannot come from an update.
        let mut first = run.clone();
        first.metrics.custom.insert(
            VERDICT_SEALS_KEY.into(),
            json!({ key.clone(): stored(&seal) }),
        );
        assert_refused(&storage, &id, vec![first]).await;

        write_sealed_artifact(&storage, SPACE, &id, artifact, &seal)
            .await
            .expect("sealed");
        let sealed = run_of(&storage, &id).await;
        let mut added = sealed.clone();
        added.metrics.custom.insert(
            VERDICT_SEALS_KEY.into(),
            json!({ key.clone(): stored(&seal), "work_artifact:other": stored(&seal) }),
        );
        let mut changed = sealed.clone();
        changed.metrics.custom.insert(
            VERDICT_SEALS_KEY.into(),
            json!({ key.clone(): stored(&seal_of_an_empty_proposal()) }),
        );
        let mut reformatted = sealed.clone();
        reformatted.metrics.custom.insert(
            VERIFICATION_FORMAT_KEY.into(),
            serde_json::to_value(VerificationSnapshot::new(
                crate::extraction::SupportEvidenceContext::Document,
                crate::extraction::UnsupportedClaims::Drop,
                true,
                None,
            ))
            .expect("format"),
        );
        assert_refused(&storage, &id, vec![added, changed, reformatted]).await;

        // The writer that read the run before the format was frozen and the
        // artifact sealed writes its record back: carried, not refused.
        let mut stale = unfrozen.clone();
        stale.metrics.steps_taken = 5;
        repo.update(SPACE, &id, stale).await.expect("stale update");
        let carried = run_of(&storage, &id).await;
        assert_eq!(carried.metrics.steps_taken, 5);
        assert_eq!(
            carried.metrics.custom.get(VERDICT_SEALS_KEY),
            sealed.metrics.custom.get(VERDICT_SEALS_KEY)
        );
        assert_eq!(
            carried.metrics.custom.get(VERIFICATION_FORMAT_KEY),
            sealed.metrics.custom.get(VERIFICATION_FORMAT_KEY)
        );
    }
}

/// A producer whose run was closed (interrupted, lease recovered) cannot
/// seal, also after a stale writer made the run unfinished again. The
/// refusal has the disposition of a lost attempt, not a retry and not an
/// integrity failure, and stores nothing.
#[tokio::test]
async fn a_closed_run_cannot_seal_and_the_refusal_is_a_lost_attempt() {
    use crate::scheduler::execution_contract::{classify_failure, FailureClass};
    for storage in backends().await {
        let repo = WorkRunRepository::new(storage.clone());
        let run = frozen_run(&storage).await;
        let id = run.base.id.clone();
        let mut closed = run.clone();
        closed.completed_at = Some(chrono::Utc::now());
        closed.error = Some("attempt_interrupted".into());
        repo.update(SPACE, &id, closed).await.expect("closed");

        for reopened in [false, true] {
            if reopened {
                // The interrupted attempt writes its earlier copy back.
                repo.update(SPACE, &id, run.clone()).await.expect("stale");
                assert!(run_of(&storage, &id).await.completed_at.is_none());
            }
            let before = run_of(&storage, &id).await;
            let artifact = candidate(SPACE, &id);
            let error = write_sealed_artifact(
                &storage,
                SPACE,
                &id,
                artifact.clone(),
                &seal_of_an_empty_proposal(),
            )
            .await
            .expect_err("a closed run cannot seal");
            assert!(!is_integrity_failure(&error), "{error}");
            assert_eq!(
                classify_failure(&anyhow::Error::new(error)),
                FailureClass::LostLease,
                "reopened: {reopened}"
            );
            assert_eq!(run_of(&storage, &id).await, before);
            assert!(WorkArtifactRepository::new(storage.clone())
                .get(SPACE, &artifact.base.id)
                .await
                .expect("read")
                .is_none());
        }
    }
}
