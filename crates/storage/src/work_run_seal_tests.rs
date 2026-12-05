//! Write-once persistence of the per-artifact seals of a work run, on both
//! backends: the seal and its artifact are one transaction, and no other
//! writer of the run can lose, add or change a seal.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]

use super::*;
use crate::work_retention::archive_terminal_work;
use crate::{WorkArtifactRepository, WorkItemRepository};
use elephant_types::records::work::{ArtifactStatus, WorkArtifact, WorkItemStatus};
use elephant_types::TableName;
use serde_json::{json, Value};

const SPACE: &str = "space";
const SEALS: &str = WRITE_ONCE_RUN_METRIC_MAPS[0];

async fn client(embedded: bool) -> StorageClient {
    if embedded {
        return StorageClient::new_embedded().await.unwrap();
    }
    let client = StorageClient::new_memory().await.unwrap();
    for migration in [
        include_str!("../../migrations/sql/028_work_queue_indexes.surql"),
        include_str!("../../migrations/sql/029_work_history_archives.surql"),
    ] {
        client.query_checked(migration).await.unwrap();
    }
    client
}

async fn unfinished_run(client: &StorageClient) -> WorkRun {
    let base = BaseFields::new(
        RecordId::new_v4(TableName::WorkItem),
        SPACE.to_string(),
        "test".to_string(),
    );
    let item = WorkItemRepository::new(client.clone())
        .create(WorkItem {
            idempotency_key: base.id.to_string(),
            base,
            kind: "extract_assertions".to_string(),
            status: WorkItemStatus::Runnable,
            payload: json!({}),
            priority: 1,
            attempts: 1,
            lease_expires_at: None,
            leased_by: None,
            run_after: None,
            last_error: None,
        })
        .await
        .unwrap();
    let mut metrics = WorkRunMetrics::default();
    metrics.custom.insert("frozen".into(), json!({"limit": 3}));
    WorkRunRepository::new(client.clone())
        .create(WorkRun {
            base: BaseFields::new(
                RecordId::new_v4(TableName::WorkRun),
                SPACE.to_string(),
                "test".to_string(),
            ),
            work_item: Link::new(item.base.id),
            attempt: 1,
            started_at: Utc::now(),
            completed_at: None,
            success: false,
            error: None,
            metrics,
            worker_id: "worker".to_string(),
            worker_version: "1".to_string(),
            model_version: None,
            prompt_id: None,
            config_hash: None,
        })
        .await
        .unwrap()
}

fn artifact_in(space: &str, run: &RecordId) -> WorkArtifact {
    WorkArtifact {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkArtifact),
            space.to_string(),
            "test".to_string(),
        ),
        work_run: Link::new(run.clone()),
        artifact_type: "knowledge_candidates".to_string(),
        data: json!({"assertions": [], "claim_verdicts": []}),
        status: ArtifactStatus::Draft,
        validation_errors: None,
        validated_at: None,
        committed_at: None,
    }
}

/// A synthetic seal with the value shapes a real one holds: nested objects,
/// arrays, nulls, integers and a fraction.
fn seal(marker: &str) -> Value {
    json!({
        "contract": "extraction-verdict-seal-v1",
        "records_sha256": marker,
        "staged": [{"proposal_index": 0, "receipt": "r0"}, {"proposal_index": 2, "receipt": null}],
        "verifier": null,
        "settings": {"zone": 0.25, "occurrence": true, "context": 2},
    })
}

async fn stored_seals(runs: &WorkRunRepository, run: &RecordId) -> Option<Value> {
    runs.get(SPACE, run)
        .await
        .unwrap()
        .unwrap()
        .metrics
        .custom
        .get(SEALS)
        .cloned()
}

async fn write_once(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let artifacts = WorkArtifactRepository::new(client.clone());
    let run = unfinished_run(&client).await;
    let id = run.base.id.clone();
    let artifact = artifact_in(SPACE, &id);
    let key = artifact.base.id.to_string();

    // Absent: the seal and the artifact are stored together.
    assert!(runs
        .create_sealed_artifact(SPACE, &id, artifact.clone(), seal("a"))
        .await
        .unwrap());
    let sealed = json!({ key.clone(): seal("a") });
    assert_eq!(stored_seals(&runs, &id).await, Some(sealed.clone()));
    assert!(artifacts
        .get(SPACE, &artifact.base.id)
        .await
        .unwrap()
        .is_some());
    let after_first = runs.get(SPACE, &id).await.unwrap().unwrap();

    // Identical: idempotent, the run record is not written again.
    assert!(!runs
        .create_sealed_artifact(SPACE, &id, artifact.clone(), seal("a"))
        .await
        .unwrap());
    assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), after_first);

    // Different: refused, the stored seal and run are unchanged.
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, artifact.clone(), seal("b"))
            .await,
        Err(StorageError::DataIntegrityError(_))
    ));
    assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), after_first);

    // A second artifact of the run gets its own entry beside the first.
    let second = artifact_in(SPACE, &id);
    assert!(runs
        .create_sealed_artifact(SPACE, &id, second.clone(), seal("c"))
        .await
        .unwrap());
    let both = json!({ key.clone(): seal("a"), second.base.id.to_string(): seal("c") });
    assert_eq!(stored_seals(&runs, &id).await, Some(both.clone()));

    // A stale whole-run update, read before any seal existed, keeps both
    // seals and still applies its own change; the frozen key is untouched.
    let mut stale = run.clone();
    stale.metrics.tokens_used = 41;
    stale.metrics.custom.insert("progress".into(), json!(1));
    let written = runs.update(SPACE, &id, stale).await.unwrap();
    assert_eq!(written.metrics.custom.get(SEALS), Some(&both));
    let current = runs.get(SPACE, &id).await.unwrap().unwrap();
    assert_eq!(current, written);
    assert_eq!(current.metrics.tokens_used, 41);
    assert_eq!(current.metrics.custom.get("progress"), Some(&json!(1)));
    assert_eq!(
        current.metrics.custom.get("frozen"),
        Some(&json!({"limit": 3}))
    );

    // A writer that read after the first seal only (a subset) keeps both.
    let mut subset = after_first.clone();
    subset.metrics.tokens_used = 42;
    runs.update(SPACE, &id, subset).await.unwrap();
    assert_eq!(stored_seals(&runs, &id).await, Some(both.clone()));

    // No whole-run update may change, add or replace an entry.
    let current = runs.get(SPACE, &id).await.unwrap().unwrap();
    for forged in [
        json!({ key.clone(): seal("b") }),
        json!({ key.clone(): seal("a"), "work_artifact:other": seal("a") }),
        json!("not a map"),
        Value::Null,
    ] {
        let mut changed = current.clone();
        changed.metrics.tokens_used = 99;
        changed.metrics.custom.insert(SEALS.into(), forged);
        assert!(matches!(
            runs.update(SPACE, &id, changed).await,
            Err(StorageError::Conflict(code)) if code == WRITE_ONCE_CONFLICT
        ));
        assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), current);
    }

    // Finishing the run keeps the seals; a finished run takes no new seal.
    let mut finished = run.clone();
    finished.completed_at = Some(Utc::now() - chrono::Duration::days(60));
    finished.success = true;
    runs.update(SPACE, &id, finished).await.unwrap();
    let late = artifact_in(SPACE, &id);
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, late.clone(), seal("d"))
            .await,
        Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
    ));
    assert!(artifacts.get(SPACE, &late.base.id).await.unwrap().is_none());
    assert_eq!(stored_seals(&runs, &id).await, Some(both.clone()));

    // Retention moves the record whole; an update of the archived run
    // restores it with the seals it had.
    let item = WorkItemRepository::new(client.clone())
        .get(SPACE, run.work_item.id())
        .await
        .unwrap()
        .unwrap();
    let mut done = item.clone();
    done.status = WorkItemStatus::Done;
    WorkItemRepository::new(client.clone())
        .update(SPACE, &item.base.id, done)
        .await
        .unwrap();
    let archived = archive_terminal_work(&client, Utc::now() - chrono::Duration::days(30), 10)
        .await
        .unwrap();
    assert_eq!(archived.runs_archived, 1);
    assert_eq!(stored_seals(&runs, &id).await, Some(both.clone()));
    let mut restored = run.clone();
    restored.error = Some("reopened".into());
    runs.update(SPACE, &id, restored).await.unwrap();
    assert_eq!(stored_seals(&runs, &id).await, Some(both.clone()));

    // The stale copy made the run hot and unfinished again. Its closure
    // still holds for seals: no new artifact can be sealed in it, whatever
    // a later stale writer does. History access and the seals are intact.
    let reopened = runs.get(SPACE, &id).await.unwrap().unwrap();
    assert!(reopened.completed_at.is_none());
    assert_eq!(reopened.error.as_deref(), Some("reopened"));
    assert_eq!(
        reopened.metrics.custom.get(SEALS_CLOSED_KEY),
        Some(&json!(true))
    );
    let mut again = run.clone();
    again.metrics.tokens_used = 3;
    runs.update(SPACE, &id, again).await.unwrap();
    for offered in [seal("e"), seal("a")] {
        let after_closure = artifact_in(SPACE, &id);
        assert!(matches!(
            runs.create_sealed_artifact(SPACE, &id, after_closure.clone(), offered)
                .await,
            Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
        ));
        assert!(artifacts
            .get(SPACE, &after_closure.base.id)
            .await
            .unwrap()
            .is_none());
    }
    let last = runs.get(SPACE, &id).await.unwrap().unwrap();
    assert_eq!(last.metrics.tokens_used, 3);
    assert_eq!(last.metrics.custom.get(SEALS), Some(&both));
    assert_eq!(
        last.metrics.custom.get(SEALS_CLOSED_KEY),
        Some(&json!(true))
    );
    assert!(artifacts
        .get(SPACE, &artifact.base.id)
        .await
        .unwrap()
        .is_some());
}

/// A run closed in place (never archived) and written back as unfinished by
/// a stale writer takes no seal either; a run that was never closed carries
/// no marker and seals as before.
async fn closure_is_permanent(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let run = unfinished_run(&client).await;
    let id = run.base.id.clone();

    let mut progress = run.clone();
    progress.metrics.tokens_used = 1;
    let written = runs.update(SPACE, &id, progress).await.unwrap();
    assert!(!written.metrics.custom.contains_key(SEALS_CLOSED_KEY));
    assert!(runs
        .create_sealed_artifact(SPACE, &id, artifact_in(SPACE, &id), seal("a"))
        .await
        .unwrap());

    let mut closed = runs.get(SPACE, &id).await.unwrap().unwrap();
    closed.completed_at = Some(Utc::now());
    closed.error = Some("attempt_interrupted".into());
    let closed = runs.update(SPACE, &id, closed).await.unwrap();
    assert!(!closed.metrics.custom.contains_key(SEALS_CLOSED_KEY));

    // The interrupted attempt is still running and writes its copy back.
    let written = runs.update(SPACE, &id, run.clone()).await.unwrap();
    assert!(written.completed_at.is_none());
    assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), written);
    let late = artifact_in(SPACE, &id);
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, late.clone(), seal("b")).await,
        Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
    ));
    assert!(WorkArtifactRepository::new(client.clone())
        .get(SPACE, &late.base.id)
        .await
        .unwrap()
        .is_none());
    // Closing it again and reopening it again changes nothing.
    let mut closed = written.clone();
    closed.completed_at = Some(Utc::now());
    runs.update(SPACE, &id, closed).await.unwrap();
    runs.update(SPACE, &id, run.clone()).await.unwrap();
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, late, seal("b")).await,
        Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
    ));
    assert_eq!(
        stored_seals(&runs, &id)
            .await
            .map(|seals| seals.as_object().map(serde_json::Map::len)),
        Some(Some(1))
    );
}

#[tokio::test]
async fn closure_ends_the_right_to_seal_embedded() {
    closure_is_permanent(true).await;
}

#[tokio::test]
async fn closure_ends_the_right_to_seal_surreal() {
    closure_is_permanent(false).await;
}

/// Ordinary creation never installs a seal: a run supplied with a nonempty
/// seals map (or a value that is not a map) is refused and nothing is
/// stored. An absent or empty map is created as before. The transfer import
/// needs exclusive transfer custody.
async fn creation_refuses_seals(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let template = unfinished_run(&client).await;
    for supplied in [json!({"work_artifact:a": seal("a")}), json!("sealed")] {
        let mut run = template.clone();
        run.base.id = RecordId::new_v4(TableName::WorkRun);
        run.metrics.custom.insert(SEALS.into(), supplied);
        assert!(matches!(
            runs.create(run.clone()).await,
            Err(StorageError::DataIntegrityError(code)) if code == SEALS_ON_CREATE
        ));
        assert!(runs.get(SPACE, &run.base.id).await.unwrap().is_none());
        // Outside a backend transfer the history import is not available.
        assert!(matches!(
            runs.import_for_transfer(run.clone()).await,
            Err(StorageError::Conflict(_))
        ));
        assert!(runs.get(SPACE, &run.base.id).await.unwrap().is_none());
    }
    let mut empty = template.clone();
    empty.base.id = RecordId::new_v4(TableName::WorkRun);
    empty.metrics.custom.insert(SEALS.into(), json!({}));
    assert_eq!(runs.create(empty.clone()).await.unwrap(), empty);
}

#[tokio::test]
async fn ordinary_creation_refuses_seals_embedded() {
    creation_refuses_seals(true).await;
}

#[tokio::test]
async fn ordinary_creation_refuses_seals_surreal() {
    creation_refuses_seals(false).await;
}

/// No caller can establish closure. A live run created or updated with the
/// closure marker supplied (whatever its value) is refused and keeps its
/// right to seal; only the exact value the store writes reads as closed;
/// a stored marker is carried and cannot be changed.
async fn closure_cannot_be_supplied(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let template = unfinished_run(&client).await;

    // Create with a supplied marker: refused, nothing stored.
    for supplied in [json!(true), json!(false), json!("closed")] {
        let mut run = template.clone();
        run.base.id = RecordId::new_v4(TableName::WorkRun);
        run.metrics.custom.insert(SEALS_CLOSED_KEY.into(), supplied);
        assert!(matches!(
            runs.create(run.clone()).await,
            Err(StorageError::DataIntegrityError(code)) if code == SEALS_ON_CREATE
        ));
        assert!(runs.get(SPACE, &run.base.id).await.unwrap().is_none());
    }

    // Update of a live, unmarked run with a supplied marker: refused, the
    // run is unchanged and still seals.
    let id = template.base.id.clone();
    for supplied in [json!(true), json!(false), json!("closed")] {
        let mut update = template.clone();
        update.metrics.tokens_used = 9;
        update
            .metrics
            .custom
            .insert(SEALS_CLOSED_KEY.into(), supplied);
        assert!(matches!(
            runs.update(SPACE, &id, update).await,
            Err(StorageError::Conflict(code)) if code == WRITE_ONCE_CONFLICT
        ));
        assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), template);
    }
    let first = artifact_in(SPACE, &id);
    assert!(runs
        .create_sealed_artifact(SPACE, &id, first, seal("a"))
        .await
        .unwrap());

    // Only the store's own value reads as closed: a legacy record holding
    // another value under the key still seals, one holding `true` does not.
    for (stored, closed) in [
        (json!(false), false),
        (json!("closed"), false),
        (json!(true), true),
    ] {
        let mut legacy = template.clone();
        legacy.base.id = RecordId::new_v4(TableName::WorkRun);
        legacy
            .metrics
            .custom
            .insert(SEALS_CLOSED_KEY.into(), stored);
        let legacy = store_legacy_run(&client, legacy).await;
        let outcome = runs
            .create_sealed_artifact(
                SPACE,
                &legacy.base.id,
                artifact_in(SPACE, &legacy.base.id),
                seal("a"),
            )
            .await;
        if closed {
            assert!(matches!(
                outcome,
                Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
            ));
        } else {
            assert!(outcome.unwrap());
        }
    }

    // The real closure: close, then a stale write-back. The store writes the
    // marker; afterwards it is carried, and a writer cannot change it.
    let mut closed = runs.get(SPACE, &id).await.unwrap().unwrap();
    closed.completed_at = Some(Utc::now());
    runs.update(SPACE, &id, closed).await.unwrap();
    let reopened = runs.update(SPACE, &id, template.clone()).await.unwrap();
    assert_eq!(
        reopened.metrics.custom.get(SEALS_CLOSED_KEY),
        Some(&json!(true))
    );
    for offered in [json!(false), json!("open")] {
        let mut update = reopened.clone();
        update
            .metrics
            .custom
            .insert(SEALS_CLOSED_KEY.into(), offered);
        assert!(matches!(
            runs.update(SPACE, &id, update).await,
            Err(StorageError::Conflict(code)) if code == WRITE_ONCE_CONFLICT
        ));
    }
    // Repeating the stored value, or omitting it, is carried.
    let mut same = reopened.clone();
    same.metrics.tokens_used = 4;
    runs.update(SPACE, &id, same).await.unwrap();
    runs.update(SPACE, &id, template.clone()).await.unwrap();
    let last = runs.get(SPACE, &id).await.unwrap().unwrap();
    assert_eq!(
        last.metrics.custom.get(SEALS_CLOSED_KEY),
        Some(&json!(true))
    );
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, artifact_in(SPACE, &id), seal("b"))
            .await,
        Err(StorageError::Conflict(code)) if code == SEAL_REFUSED
    ));
}

#[tokio::test]
async fn closure_cannot_be_supplied_by_a_caller_embedded() {
    closure_cannot_be_supplied(true).await;
}

#[tokio::test]
async fn closure_cannot_be_supplied_by_a_caller_surreal() {
    closure_cannot_be_supplied(false).await;
}

/// Fixture only: store `run` as it is, seals included, the way a store
/// written before seals were paired with their artifacts could hold it. No
/// repository operation can produce this record.
async fn store_legacy_run(client: &StorageClient, run: WorkRun) -> WorkRun {
    if let Some(store) = client.embedded_store() {
        return store.create(run).await.unwrap();
    }
    client
        .query_bind_checked(
            "CREATE $id CONTENT $record;",
            crate::bindings! {
                "id" => crate::surreal::thing_from_record_id(&run.base.id),
                "record" => WorkRunRepository::work_run_to_value(&run).unwrap(),
            },
        )
        .await
        .unwrap();
    run
}

#[tokio::test]
async fn seal_is_write_once_embedded() {
    write_once(true).await;
}

#[tokio::test]
async fn seal_is_write_once_surreal() {
    write_once(false).await;
}

/// The pair is one transaction. When the artifact cannot be created after
/// the seal was staged in the same transaction (its id is taken in another
/// space), nothing of the pair is stored: the run holds no seal, so no seal
/// waits for a later candidate, and the retry is an ordinary first write.
async fn interrupted_pair(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let artifacts = WorkArtifactRepository::new(client.clone());
    let run = unfinished_run(&client).await;
    let id = run.base.id.clone();
    let before = runs.get(SPACE, &id).await.unwrap().unwrap();

    let artifact = artifact_in(SPACE, &id);
    let mut foreign = artifact_in("elsewhere", &id);
    foreign.base.id = artifact.base.id.clone();
    artifacts.create(foreign).await.unwrap();
    assert!(runs
        .create_sealed_artifact(SPACE, &id, artifact.clone(), seal("a"))
        .await
        .is_err());
    assert_eq!(runs.get(SPACE, &id).await.unwrap().unwrap(), before);
    assert!(artifacts
        .get(SPACE, &artifact.base.id)
        .await
        .unwrap()
        .is_none());

    // Recovery: the retried producer stages what its new verification
    // returned, here another proposal, as a first write.
    let retry = artifact_in(SPACE, &id);
    assert!(runs
        .create_sealed_artifact(SPACE, &id, retry.clone(), seal("b"))
        .await
        .unwrap());
    assert_eq!(
        stored_seals(&runs, &id).await,
        Some(json!({ retry.base.id.to_string(): seal("b") }))
    );

    // An artifact that already exists unsealed is never sealed afterwards,
    // and an artifact of another run or space is not this run's to seal.
    let unsealed = artifact_in(SPACE, &id);
    artifacts.create(unsealed.clone()).await.unwrap();
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, unsealed, seal("c"))
            .await,
        Err(StorageError::DataIntegrityError(code)) if code == SEAL_CONFLICT
    ));
    let other_run = RecordId::new_v4(TableName::WorkRun);
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &id, artifact_in(SPACE, &other_run), seal("c"))
            .await,
        Err(StorageError::DataIntegrityError(_))
    ));
    assert!(matches!(
        runs.create_sealed_artifact(SPACE, &other_run, artifact_in(SPACE, &other_run), seal("c"))
            .await,
        Err(StorageError::NotFound(_))
    ));
    assert_eq!(
        stored_seals(&runs, &id).await,
        Some(json!({ retry.base.id.to_string(): seal("b") }))
    );
}

#[tokio::test]
async fn interrupted_pair_write_stores_nothing_embedded() {
    interrupted_pair(true).await;
}

#[tokio::test]
async fn interrupted_pair_write_stores_nothing_surreal() {
    interrupted_pair(false).await;
}

/// A seal that exists without its artifact (a legacy record: no repository
/// operation stores one) authorizes nothing: offering the
/// identical seal again is refused rather than completed.
async fn orphan_seal(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let run = unfinished_run(&client).await;
    let artifact = artifact_in(SPACE, &RecordId::new_v4(TableName::WorkRun));
    let mut orphaned = run.clone();
    orphaned.base.id = artifact.work_run.id().clone();
    orphaned.metrics.custom.insert(
        SEALS.into(),
        json!({ artifact.base.id.to_string(): seal("a") }),
    );
    let orphaned = store_legacy_run(&client, orphaned).await;
    for offered in [seal("a"), seal("b")] {
        assert!(matches!(
            runs.create_sealed_artifact(SPACE, &orphaned.base.id, artifact.clone(), offered)
                .await,
            Err(StorageError::DataIntegrityError(_))
        ));
    }
    assert_eq!(
        runs.get(SPACE, &orphaned.base.id).await.unwrap().unwrap(),
        orphaned
    );
    assert!(WorkArtifactRepository::new(client.clone())
        .get(SPACE, &artifact.base.id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn orphan_seal_authorizes_nothing_embedded() {
    orphan_seal(true).await;
}

#[tokio::test]
async fn orphan_seal_authorizes_nothing_surreal() {
    orphan_seal(false).await;
}

/// A run that never sealed is persisted exactly as before: an update stores
/// the record it was given and adds no key.
async fn unsealed_run_unchanged(embedded: bool) {
    let client = client(embedded).await;
    let runs = WorkRunRepository::new(client.clone());
    let run = unfinished_run(&client).await;
    let mut next = run.clone();
    next.metrics.tokens_used = 7;
    next.metrics.custom.insert("progress".into(), json!([1, 2]));
    next.completed_at = Some(Utc::now());
    next.success = true;
    let written = runs
        .update(SPACE, &run.base.id, next.clone())
        .await
        .unwrap();
    next.base.updated_at = written.base.updated_at;
    assert_eq!(written, next);
    assert_eq!(
        runs.get(SPACE, &run.base.id).await.unwrap().unwrap(),
        written
    );
    assert!(!written.metrics.custom.contains_key(SEALS));
}

#[tokio::test]
async fn unsealed_run_update_unchanged_embedded() {
    unsealed_run_unchanged(true).await;
}

#[tokio::test]
async fn unsealed_run_update_unchanged_surreal() {
    unsealed_run_unchanged(false).await;
}

#[test]
fn an_update_carries_stored_seals_and_never_adds_or_changes_one() {
    let format = WRITE_ONCE_RUN_METRICS[0];
    let stored_seals = json!({"a": seal("a")});
    let mut stored = std::collections::HashMap::new();
    // Nothing stored: nothing carried, an empty map is dropped, the format
    // may be set once, a first seal may not come from an update.
    let mut incoming = std::collections::HashMap::new();
    incoming.insert(SEALS.to_string(), json!({}));
    incoming.insert(format.to_string(), json!({"version": "v1"}));
    preserve_write_once_metrics(&stored, &mut incoming).unwrap();
    assert!(!incoming.contains_key(SEALS));
    assert_eq!(incoming[format], json!({"version": "v1"}));
    let mut first = std::collections::HashMap::new();
    first.insert(SEALS.to_string(), stored_seals.clone());
    assert!(preserve_write_once_metrics(&stored, &mut first).is_err());

    // Nor can the closure marker: offered where none is stored it is
    // refused, whatever its value.
    for offered in [json!(true), json!(false)] {
        let mut marked = std::collections::HashMap::new();
        marked.insert(SEALS_CLOSED_KEY.to_string(), offered);
        assert!(matches!(
            preserve_write_once_metrics(&stored, &mut marked),
            Err(StorageError::Conflict(code)) if code == WRITE_ONCE_CONFLICT
        ));
    }

    stored.insert(SEALS.to_string(), stored_seals.clone());
    stored.insert(SEALS_CLOSED_KEY.to_string(), json!(true));
    let mut incoming = std::collections::HashMap::new();
    preserve_write_once_metrics(&stored, &mut incoming).unwrap();
    assert_eq!(incoming[SEALS], stored_seals);
    assert_eq!(incoming[SEALS_CLOSED_KEY], json!(true));
    let mut reopened = std::collections::HashMap::new();
    reopened.insert(SEALS_CLOSED_KEY.to_string(), json!(false));
    assert!(preserve_write_once_metrics(&stored, &mut reopened).is_err());
    for forged in [
        json!({"a": seal("b")}),
        json!({"a": seal("a"), "b": seal("a")}),
        json!({"b": seal("a")}),
        json!(1),
        Value::Null,
    ] {
        let mut changed = std::collections::HashMap::new();
        changed.insert(SEALS.to_string(), forged);
        assert!(matches!(
            preserve_write_once_metrics(&stored, &mut changed),
            Err(StorageError::Conflict(code)) if code == WRITE_ONCE_CONFLICT
        ));
    }
}
