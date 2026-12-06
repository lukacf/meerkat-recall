//! Work run repository implementation for `SurrealDB`.
//!
//! Per spec §5, work runs represent execution attempts of work items.

use async_trait::async_trait;
use chrono::Utc;
use serde::Deserialize;

use elephant_types::records::base::{BaseFields, Provenance, Security, SubjectsState};
use elephant_types::records::entity::Entity;
use elephant_types::records::work::{WorkItem, WorkRun, WorkRunMetrics};
use elephant_types::{Link, RecordId};

use crate::client::StorageClient;
use crate::error::{StorageError, StorageResult};
use crate::repository::Repository;

#[path = "trusted_proposal_context.rs"]
mod trusted_proposal_context;
pub use trusted_proposal_context::create_trusted_proposal_context;

/// Custom metrics of a work run that are written once: a stored value is
/// never replaced or lost by a later update of the run.
pub const WRITE_ONCE_RUN_METRICS: [&str; 1] = ["extraction_verification_format"];

/// Custom metric that records that a work run was closed and then written
/// back as unfinished (by a writer holding an earlier copy of it, also
/// after the run was archived).
///
/// Closing an attempt ends its right to add seals for good. A reopened run
/// reads as unfinished, so the store sets this marker in the transaction
/// that reopens it, and [`WorkRunRepository::create_sealed_artifact`]
/// refuses a run that carries it. A run that was never reopened carries no
/// marker.
///
/// Only the store establishes closure. The marker is first written by the
/// update that reopens a closed run, or arrives with history imported under
/// transfer custody. Ordinary creation, an ordinary update and metrics
/// returned at settlement cannot supply it: a record that offers the key
/// where the stored run has none is refused, so no caller can take the
/// right to seal away from a live attempt. Once stored it is carried by
/// every update and cannot be dropped or changed. Only the exact value the
/// store writes (`true`) reads as closed.
pub const SEALS_CLOSED_KEY: &str = "extraction_seals_closed";

/// Custom metrics of a work run that are maps of write-once entries, one
/// per work artifact id.
///
/// A stored entry is never replaced or lost, and an entry is only ever
/// added by [`WorkRunRepository::create_sealed_artifact`], in the
/// transaction that creates its artifact. No update of the run can add one.
pub const WRITE_ONCE_RUN_METRIC_MAPS: [&str; 1] = ["extraction_verdict_seals"];

/// Error text of an update that would change a write-once run metric or
/// add an entry to a write-once map.
pub const WRITE_ONCE_CONFLICT: &str = "work_run_write_once_metric_conflict";

/// Error text of a paired write whose seal differs from the stored one, is
/// stored without its artifact, or whose artifact already exists unsealed.
pub const SEAL_CONFLICT: &str = "work_run_seal_conflict";

/// Error text of a paired write offered to a run that is finished, or was
/// finished and reopened: the attempt no longer has the right to seal.
pub const SEAL_REFUSED: &str = "work_run_seal_refused";

/// Carry the write-once metrics stored in `old` into `new`.
///
/// `new` is about to replace `old`. A value or entry that `new` lacks is
/// restored from `old` (an update built from an earlier read of the run
/// cannot lose it); one that `new` holds with a different value is a
/// conflict. A write-once value that `old` lacks may be set once. A map
/// entry that `old` lacks is a conflict: `new` may repeat stored entries,
/// never add one.
///
/// # Errors
///
/// `StorageError::Conflict` with [`WRITE_ONCE_CONFLICT`].
#[allow(
    clippy::implicit_hasher,
    reason = "The metrics map of a work run uses the default hasher."
)]
pub fn preserve_write_once_metrics(
    old: &std::collections::HashMap<String, serde_json::Value>,
    new: &mut std::collections::HashMap<String, serde_json::Value>,
) -> StorageResult<()> {
    let conflict = || StorageError::Conflict(WRITE_ONCE_CONFLICT.into());
    // The closure marker: carried when stored, never supplied by a caller.
    match (old.get(SEALS_CLOSED_KEY), new.get(SEALS_CLOSED_KEY)) {
        (None, None) => {}
        (Some(stored), None) => {
            new.insert(SEALS_CLOSED_KEY.to_string(), stored.clone());
        }
        (Some(stored), Some(offered)) if offered == stored => {}
        (None | Some(_), Some(_)) => return Err(conflict()),
    }
    for key in WRITE_ONCE_RUN_METRICS {
        let Some(stored) = old.get(key) else { continue };
        match new.get(key) {
            None => {
                new.insert(key.to_string(), stored.clone());
            }
            Some(value) if value == stored => {}
            Some(_) => return Err(conflict()),
        }
    }
    for key in WRITE_ONCE_RUN_METRIC_MAPS {
        let Some(stored) = old.get(key) else {
            // Nothing sealed: an update cannot be the first to seal. An
            // empty map adds no entry and is dropped.
            match new.get(key).map(serde_json::Value::as_object) {
                None => {}
                Some(Some(entries)) if entries.is_empty() => {
                    new.remove(key);
                }
                Some(_) => return Err(conflict()),
            }
            continue;
        };
        let Some(stored_entries) = stored.as_object() else {
            // Not a map: the whole value is write-once.
            match new.get(key) {
                None => {
                    new.insert(key.to_string(), stored.clone());
                }
                Some(value) if value == stored => {}
                Some(_) => return Err(conflict()),
            }
            continue;
        };
        let entries = new
            .entry(key.to_string())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let Some(entries) = entries.as_object_mut() else {
            return Err(conflict());
        };
        if entries
            .keys()
            .any(|name| !stored_entries.contains_key(name))
        {
            return Err(conflict());
        }
        for (name, value) in stored_entries {
            match entries.get(name) {
                None => {
                    entries.insert(name.clone(), value.clone());
                }
                Some(current) if current == value => {}
                Some(_) => return Err(conflict()),
            }
        }
    }
    Ok(())
}

/// Keep the closure of `old` for seal eligibility in `new`, which is about
/// to replace it: a closed run written back as unfinished is marked with
/// [`SEALS_CLOSED_KEY`].
pub(crate) fn preserve_seal_closure(old: &WorkRun, new: &mut WorkRun) {
    if reopens(old, new) {
        new.metrics
            .custom
            .insert(SEALS_CLOSED_KEY.to_string(), serde_json::Value::Bool(true));
    }
}

/// Whether `new` would make the closed run `old` unfinished again.
pub(crate) const fn reopens(old: &WorkRun, new: &WorkRun) -> bool {
    old.completed_at.is_some() && new.completed_at.is_none()
}

/// Whether `run` can no longer take a seal: it is finished, or it was
/// finished once and written back as unfinished.
pub(crate) fn seals_closed(run: &WorkRun) -> bool {
    run.completed_at.is_some()
        || run.metrics.custom.get(SEALS_CLOSED_KEY) == Some(&serde_json::Value::Bool(true))
}

/// Whether `metrics` hold a verdict seal (anything but an absent or empty
/// seals map).
pub(crate) fn holds_seals(metrics: &std::collections::HashMap<String, serde_json::Value>) -> bool {
    WRITE_ONCE_RUN_METRIC_MAPS.iter().any(|key| {
        metrics
            .get(*key)
            .is_some_and(|seals| seals.as_object().is_none_or(|entries| !entries.is_empty()))
    })
}

/// Error text of an ordinary run creation that supplies verdict seals or
/// the closure marker.
pub const SEALS_ON_CREATE: &str = "work_run_created_with_seals";

/// Whether either side holds a write-once run metric.
fn holds_write_once_metric(metrics: &std::collections::HashMap<String, serde_json::Value>) -> bool {
    WRITE_ONCE_RUN_METRICS
        .iter()
        .chain(WRITE_ONCE_RUN_METRIC_MAPS.iter())
        .chain(std::iter::once(&SEALS_CLOSED_KEY))
        .any(|key| metrics.contains_key(*key))
}

pub(crate) fn involves_write_once_metric(old: &WorkRun, new: &WorkRun) -> bool {
    holds_write_once_metric(&old.metrics.custom) || holds_write_once_metric(&new.metrics.custom)
}

pub(crate) const WORK_RUN_PROJECTION: &str = r"
    id,
    space_id,
    created_at,
    updated_at,
    created_by,
    deleted_at,
    security,
    IF provenance IS NOT NONE THEN {
        sources: IF provenance.sources IS NOT NONE THEN array::map(provenance.sources, |$s| string::concat(meta::tb($s), ':', meta::id($s))) ELSE [] END,
        extractor: provenance.extractor,
        run_id: provenance.run_id,
        work_run_id: provenance.work_run_id,
        prompt_id: provenance.prompt_id,
        config_id: provenance.config_id,
        chain: provenance.chain
    } ELSE NONE END AS provenance,
    subjects,
    subjects_state,
    work_item,
    attempt,
    started_at,
    completed_at,
    success,
    error,
    metrics,
    worker_id,
    worker_version,
    model_version,
    prompt_id,
    config_hash
";

/// Database-only proxy for WorkRun.
#[derive(Deserialize)]
pub(crate) struct WorkRunDb {
    id: surrealdb::sql::Thing,
    space_id: Option<String>,
    created_at: Option<chrono::DateTime<Utc>>,
    updated_at: Option<chrono::DateTime<Utc>>,
    created_by: Option<String>,
    deleted_at: Option<chrono::DateTime<Utc>>,
    provenance: Option<Provenance>,
    security: Option<Security>,
    subjects: Option<Vec<Link<Entity>>>,
    subjects_state: Option<SubjectsState>,
    work_item: Option<Link<WorkItem>>,
    attempt: Option<u32>,
    started_at: Option<chrono::DateTime<Utc>>,
    completed_at: Option<chrono::DateTime<Utc>>,
    success: Option<bool>,
    error: Option<String>,
    metrics: Option<WorkRunMetrics>,
    worker_id: Option<String>,
    worker_version: Option<String>,
    model_version: Option<String>,
    prompt_id: Option<String>,
    config_hash: Option<String>,
}

impl TryFrom<WorkRunDb> for WorkRun {
    type Error = StorageError;

    fn try_from(db: WorkRunDb) -> Result<Self, Self::Error> {
        Ok(Self {
            base: BaseFields {
                id: crate::surreal::record_id_from_thing(&db.id)
                    .map_err(|e| StorageError::QueryError(e.to_string()))?,
                space_id: db
                    .space_id
                    .ok_or_else(|| StorageError::QueryError("Missing space_id".to_string()))?,
                created_at: db
                    .created_at
                    .ok_or_else(|| StorageError::QueryError("Missing created_at".to_string()))?,
                updated_at: db
                    .updated_at
                    .ok_or_else(|| StorageError::QueryError("Missing updated_at".to_string()))?,
                created_by: db
                    .created_by
                    .ok_or_else(|| StorageError::QueryError("Missing created_by".to_string()))?,
                deleted_at: db.deleted_at,
                provenance: db
                    .provenance
                    .ok_or_else(|| StorageError::QueryError("Missing provenance".to_string()))?,
                security: db
                    .security
                    .ok_or_else(|| StorageError::QueryError("Missing security".to_string()))?,
                subjects: db
                    .subjects
                    .ok_or_else(|| StorageError::QueryError("Missing subjects".to_string()))?,
                subjects_state: db.subjects_state.ok_or_else(|| {
                    StorageError::QueryError("Missing subjects_state".to_string())
                })?,
            },
            work_item: db
                .work_item
                .ok_or_else(|| StorageError::QueryError("Missing work_item".to_string()))?,
            attempt: db
                .attempt
                .ok_or_else(|| StorageError::QueryError("Missing attempt".to_string()))?,
            started_at: db
                .started_at
                .ok_or_else(|| StorageError::QueryError("Missing started_at".to_string()))?,
            completed_at: db.completed_at,
            success: db
                .success
                .ok_or_else(|| StorageError::QueryError("Missing success".to_string()))?,
            error: db.error,
            metrics: db
                .metrics
                .ok_or_else(|| StorageError::QueryError("Missing metrics".to_string()))?,
            worker_id: db
                .worker_id
                .ok_or_else(|| StorageError::QueryError("Missing worker_id".to_string()))?,
            worker_version: db
                .worker_version
                .ok_or_else(|| StorageError::QueryError("Missing worker_version".to_string()))?,
            model_version: db.model_version,
            prompt_id: db.prompt_id,
            config_hash: db.config_hash,
        })
    }
}

/// Work run repository for `SurrealDB`.
#[derive(Clone, Debug)]
pub struct WorkRunRepository {
    client: StorageClient,
}

impl WorkRunRepository {
    /// Creates a new work run repository.
    #[must_use]
    pub const fn new(client: StorageClient) -> Self {
        Self { client }
    }

    /// Preserve a historical run, with the verdict seals it holds, under
    /// backend-transfer custody.
    ///
    /// Ordinary creation ([`Repository::create`]) refuses a run that
    /// already holds seals, because a seal is only ever stored with its
    /// artifact. A transfer copies history that was sealed that way in its
    /// source store, so it keeps the record exactly as it was.
    ///
    /// # Errors
    /// Requires exclusive backend-transfer custody and refuses an existing
    /// hot or archived identity. The caller must reconcile the transfer.
    pub async fn import_for_transfer(&self, record: WorkRun) -> StorageResult<WorkRun> {
        crate::work_retention::import_run_for_transfer(&self.client, record).await
    }

    /// Converts a WorkRun to a SurrealDB value for insertion.
    pub(crate) fn work_run_to_value(item: &WorkRun) -> StorageResult<surrealdb::sql::Value> {
        use surrealdb::sql::{Object, Value};
        let mut fields = crate::surreal::base_fields_to_object(&item.base)?.0;
        fields.insert(
            "work_item".to_string(),
            crate::surreal::thing_from_record_id(item.work_item.id()).into(),
        );
        fields.insert("attempt".to_string(), item.attempt.into());
        fields.insert(
            "started_at".to_string(),
            crate::surreal::datetime_from_chrono(item.started_at).into(),
        );
        fields.insert(
            "completed_at".to_string(),
            item.completed_at.map_or(Value::None, |at| {
                crate::surreal::datetime_from_chrono(at).into()
            }),
        );
        fields.insert("success".to_string(), item.success.into());
        fields.insert(
            "error".to_string(),
            item.error.clone().map_or(Value::None, Into::into),
        );
        fields.insert(
            "metrics".to_string(),
            crate::surreal::json_to_surreal(
                serde_json::to_value(&item.metrics)
                    .map_err(|error| StorageError::SerializationError(error.to_string()))?,
            )?,
        );
        fields.insert("worker_id".to_string(), item.worker_id.clone().into());
        fields.insert(
            "worker_version".to_string(),
            item.worker_version.clone().into(),
        );
        fields.insert(
            "model_version".to_string(),
            item.model_version.clone().map_or(Value::None, Into::into),
        );
        fields.insert(
            "prompt_id".to_string(),
            item.prompt_id.clone().map_or(Value::None, Into::into),
        );
        fields.insert(
            "config_hash".to_string(),
            item.config_hash.clone().map_or(Value::None, Into::into),
        );
        Ok(Value::Object(Object::from(fields)))
    }
}

#[async_trait]
impl Repository<WorkRun> for WorkRunRepository {
    async fn create(&self, record: WorkRun) -> StorageResult<WorkRun> {
        crate::work_retention::create_run(&self.client, record).await
    }

    async fn get(&self, space_id: &str, id: &RecordId) -> StorageResult<Option<WorkRun>> {
        crate::work_retention::get_run(&self.client, space_id, id).await
    }

    async fn update(
        &self,
        space_id: &str,
        id: &RecordId,
        record: WorkRun,
    ) -> StorageResult<WorkRun> {
        crate::work_retention::update_run(&self.client, space_id, id, record).await
    }

    async fn delete(&self, space_id: &str, id: &RecordId) -> StorageResult<()> {
        if let Some(mut run) = self.get(space_id, id).await? {
            run.base.deleted_at = Some(Utc::now());
            self.update(space_id, id, run).await?;
        }
        Ok(())
    }

    async fn list(
        &self,
        space_id: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> StorageResult<Vec<WorkRun>> {
        crate::work_retention::list_runs(&self.client, space_id, limit, cursor).await
    }
}

/// Additional work-run-specific operations.
impl WorkRunRepository {
    /// Close an interrupted run only when its original lease is no longer live.
    ///
    /// The recorded attempt identifies the historical receipt, never authority
    /// to execute or publish. Outcome and lease inspection share a transaction.
    ///
    /// # Errors
    /// Returns malformed-receipt or storage errors. Legacy runs with no captured
    /// fence, already finished runs, and live attempts are left unchanged.
    #[allow(
        clippy::too_many_lines,
        reason = "Keep original lease/generation checks, renewal serialization and interrupted-run completion in one transaction on both backends."
    )]
    pub async fn finish_abandoned(&self, observed: &WorkRun) -> StorageResult<bool> {
        use elephant_types::publication::AttemptFence;
        use elephant_types::records::work::WorkItemStatus;
        let Some(value) = observed.metrics.custom.get("attempt_fence") else {
            return Ok(false);
        };
        let fence: AttemptFence = serde_json::from_value(value.clone())
            .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
        if fence.space_id != observed.base.space_id
            || &fence.work_item_id != observed.work_item.id()
        {
            return Err(StorageError::DataIntegrityError(
                "work run attempt identity mismatch".into(),
            ));
        }
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    let Some(mut run) =
                        tx.get::<WorkRun>(&observed.base.space_id, &observed.base.id, false)?
                    else {
                        return Ok(false);
                    };
                    if run.completed_at.is_some()
                        || run.work_item != observed.work_item
                        || run.metrics.custom.get("attempt_fence") != Some(value)
                    {
                        return Ok(false);
                    }
                    let now = Utc::now();
                    let item = tx.get::<WorkItem>(&fence.space_id, &fence.work_item_id, false)?;
                    let authority =
                        crate::work_attempt_repository::read_attempt(tx, &fence.work_item_id)?;
                    let live = item.as_ref().is_some_and(|item| {
                        item.status == WorkItemStatus::Running
                            && item.leased_by.as_deref() == Some(fence.lease_token.as_str())
                            && item.lease_expires_at.is_some_and(|expiry| expiry > now)
                    }) && authority.as_ref().is_some_and(|row| {
                        row.space_id == fence.space_id
                            && row.work_item_id == fence.work_item_id
                            && row.generation == fence.generation
                            && row.lease_token == fence.lease_token
                            && row.status == "running"
                            && row.lease_expires_at.is_some_and(|expiry| expiry > now)
                    });
                    if live {
                        return Ok(false);
                    }
                    // Serialize expiry observation with an overlapping renewal
                    // of this exact generation; never touch a successor attempt.
                    if let Some(mut row) = authority.filter(|row| {
                        row.space_id == fence.space_id
                            && row.work_item_id == fence.work_item_id
                            && row.generation == fence.generation
                            && row.lease_token == fence.lease_token
                    }) {
                        row.commit_nonce = uuid::Uuid::new_v4().to_string();
                        tx.upsert_extension_row(
                            "work_attempt",
                            serde_json::to_value(row).map_err(|error| {
                                StorageError::SerializationError(error.to_string())
                            })?,
                        )?;
                    }
                    run.completed_at = Some(now);
                    run.success = false;
                    run.error =
                        Some("attempt_interrupted: original lease is no longer live".into());
                    run.base.updated_at = now;
                    run.metrics.custom.insert("interrupted".into(), true.into());
                    tx.replace(run)?;
                    Ok(true)
                })
                .await;
        }
        let mut response = self.client.query_bind_checked(
            "BEGIN TRANSACTION;
             LET $run = SELECT * FROM ONLY $run_id;
             LET $item = SELECT * FROM ONLY $item_id;
             LET $authority = SELECT * FROM ONLY $attempt_id;
             LET $live = $item IS NOT NONE AND $item.space_id = $space AND $item.deleted_at IS NONE AND $item.status = 'running' AND $item.leased_by = $work_lease_token AND $item.lease_expires_at > time::now()
                AND $authority IS NOT NONE AND $authority.space_id = $space AND $authority.work_item_id = $item_id AND $authority.generation = $generation AND $authority.lease_token = $work_lease_token AND $authority.status = 'running' AND $authority.lease_expires_at > time::now();
             LET $changed = IF $run IS NOT NONE AND $run.space_id = $space AND $run.deleted_at IS NONE AND $run.completed_at IS NONE AND $run.work_item = $item_id AND $run.metrics.custom.attempt_fence = $fence AND $live = false {
                UPDATE $attempt_id SET commit_nonce = $nonce WHERE space_id = $space AND work_item_id = $item_id AND generation = $generation AND lease_token = $work_lease_token;
                UPDATE $run_id SET completed_at = time::now(), success = false, error = 'attempt_interrupted: original lease is no longer live', updated_at = time::now(), metrics.custom.interrupted = true;
                RETURN true;
             } ELSE { RETURN false; };
             RETURN $changed; COMMIT TRANSACTION;",
            crate::bindings! {
                "run_id" => crate::surreal::thing_from_record_id(&observed.base.id),
                "item_id" => crate::surreal::thing_from_record_id(&fence.work_item_id),
                "attempt_id" => crate::work_attempt_repository::attempt_id(&fence.work_item_id),
                "space" => fence.space_id,
                "work_lease_token" => fence.lease_token,
                "generation" => fence.generation,
                "nonce" => uuid::Uuid::new_v4().to_string(),
                "fence" => crate::surreal::json_to_surreal(value.clone())?,
            },
        ).await?;
        let changed: Option<bool> =
            response
                .take(response.num_statements() - 1)
                .map_err(|error| {
                    StorageError::DataIntegrityError(format!(
                        "invalid interrupted-run result: {error}"
                    ))
                })?;
        changed.ok_or_else(|| {
            StorageError::DataIntegrityError("missing interrupted-run result".into())
        })
    }

    /// Create `artifact` and commit `seal` for it in its producing run, as
    /// one transaction: both are stored or neither is. This is the only
    /// way a seal entry is added to a run.
    ///
    /// The seal is kept in the run's `extraction_verdict_seals` custom
    /// metric ([`WRITE_ONCE_RUN_METRIC_MAPS`]), keyed by the artifact id:
    ///
    /// - no entry for the artifact: the entry is added and the artifact is
    ///   created (`Ok(true)`); if the artifact cannot be created the entry is
    ///   not added either;
    /// - the identical entry and the artifact are already stored (the same
    ///   operation retried): nothing is written (`Ok(false)`);
    /// - another entry is stored, the entry is stored without its artifact,
    ///   or the artifact exists without an entry: refused, nothing is
    ///   written.
    ///
    /// Crash recovery follows from the pairing. There is no stored state in
    /// which a seal exists and its artifact does not, so an interrupted
    /// producer leaves either the complete pair, which the producer replays
    /// without verifying again, or nothing, which is an ordinary retry. A
    /// failure after verification cannot leave a seal that blocks or
    /// discards the verified proposal, and a seal can never wait for a
    /// later, different candidate. The run must be the hot, unfinished run
    /// the artifact links to, and it must never have been closed: closing
    /// an attempt ends its right to seal for good, also when a writer
    /// holding an earlier copy writes the run back as unfinished or
    /// restores it from the archive ([`SEALS_CLOSED_KEY`]).
    ///
    /// The seal value and the artifact's type and status are opaque here: a
    /// run may seal several artifacts, an empty proposal or a rejected one.
    ///
    /// # Errors
    ///
    /// `StorageError::DataIntegrityError` naming [`SEAL_CONFLICT`] for a
    /// different seal, a seal stored without its artifact, an artifact that
    /// already exists unsealed, or an artifact that does not belong to the
    /// run: none of these is resolved by retrying.
    /// `StorageError::Conflict` naming [`SEAL_REFUSED`] when the run is
    /// finished or was finished before. `StorageError::NotFound` when the run is missing; other
    /// storage failures.
    pub async fn create_sealed_artifact(
        &self,
        space_id: &str,
        run_id: &RecordId,
        artifact: elephant_types::records::work::WorkArtifact,
        seal: serde_json::Value,
    ) -> StorageResult<bool> {
        crate::work_retention::create_sealed_artifact(
            &self.client,
            space_id,
            run_id,
            artifact,
            seal,
        )
        .await
    }

    /// Finds all runs for a specific work item.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    pub async fn find_by_work_item(&self, work_item_id: &RecordId) -> StorageResult<Vec<WorkRun>> {
        crate::work_retention::runs_for_item(&self.client, work_item_id).await
    }

    /// Close the unfinished run of an attempt whose expired lease was just
    /// recovered. `original` is the work item as it stood before recovery:
    /// its claim fence names the attempt, and its lease expiry bounds when
    /// that attempt could still execute, so the run ends there (never before
    /// it started, never after now). Without a recorded expiry nothing is
    /// stamped and the run's duration stays unknown.
    ///
    /// # Errors
    /// Returns storage failures.
    pub async fn close_expired_attempt(&self, original: &WorkItem) -> StorageResult<usize> {
        use elephant_types::publication::AttemptFence;
        let Some(expiry) = original.lease_expires_at else {
            return Ok(0);
        };
        let Some(Ok(fence)) = original
            .payload
            .get(crate::work_attempt_repository::ATTEMPT_PAYLOAD_KEY)
            .map(|value| serde_json::from_value::<AttemptFence>(value.clone()))
        else {
            return Ok(0);
        };
        let now = Utc::now();
        let mut closed = 0;
        for run in self.find_by_work_item(&original.base.id).await? {
            let Some(stored) = run.metrics.custom.get("attempt_fence").cloned() else {
                continue;
            };
            if run.completed_at.is_some()
                || run.base.space_id != original.base.space_id
                || serde_json::from_value::<AttemptFence>(stored.clone())
                    .ok()
                    .as_ref()
                    != Some(&fence)
            {
                continue;
            }
            let end = expiry.min(now).max(run.started_at);
            let changed = if let Some(store) = self.client.embedded_store() {
                store
                    .mutate(|tx| {
                        let Some(mut current) =
                            tx.get::<WorkRun>(&run.base.space_id, &run.base.id, false)?
                        else {
                            return Ok(false);
                        };
                        if current.completed_at.is_some()
                            || current.metrics.custom.get("attempt_fence") != Some(&stored)
                        {
                            return Ok(false);
                        }
                        current.completed_at = Some(end);
                        current.success = false;
                        current.error = Some(
                            "attempt_interrupted: lease expired before the attempt finished".into(),
                        );
                        current.base.updated_at = now;
                        current
                            .metrics
                            .custom
                            .insert("interrupted".into(), true.into());
                        tx.replace(current)?;
                        Ok(true)
                    })
                    .await?
            } else {
                let mut response = self
                    .client
                    .query_bind_checked(
                        "UPDATE $run_id SET completed_at = <datetime> $end, success = false, error = 'attempt_interrupted: lease expired before the attempt finished', updated_at = time::now(), metrics.custom.interrupted = true WHERE completed_at IS NONE AND deleted_at IS NONE AND metrics.custom.attempt_fence = $fence RETURN VALUE id;",
                        crate::bindings! {
                            "run_id" => crate::surreal::thing_from_record_id(&run.base.id),
                            "end" => end.to_rfc3339(),
                            "fence" => crate::surreal::json_to_surreal(stored)?,
                        },
                    )
                    .await?;
                let ids: Vec<surrealdb::sql::Thing> = response.take(0).map_err(|error| {
                    StorageError::QueryError(format!("expired attempt close: {error}"))
                })?;
                !ids.is_empty()
            };
            if changed {
                closed += 1;
            }
        }
        Ok(closed)
    }
}

#[cfg(test)]
#[path = "work_run_seal_tests.rs"]
mod seal_tests;

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code
    )]
    use super::*;
    use crate::StorageConfig;
    use elephant_types::TableName;

    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(80600);

    const WORK_RUN_SCHEMA: &str = r"
        DEFINE TABLE work_run SCHEMALESS;
    ";

    async fn setup_test_repo() -> WorkRunRepository {
        let db_id = TEST_DB_COUNTER.fetch_add(1, Ordering::SeqCst);
        let config = StorageConfig {
            database: format!("work_run_repo_test_{db_id}"),
            ..StorageConfig::default()
        };
        let client = StorageClient::new(config).await.unwrap();

        client.query(WORK_RUN_SCHEMA).await.unwrap();

        WorkRunRepository::new(client)
    }

    fn create_test_work_run() -> WorkRun {
        let id = RecordId::new_v4(TableName::WorkRun);
        let base = BaseFields::new(id, "test_space".to_string(), "test_agent".to_string());
        let work_item_id = RecordId::new_v4(TableName::WorkItem);

        WorkRun {
            base,
            work_item: Link::new(work_item_id),
            attempt: 1,
            started_at: Utc::now(),
            completed_at: None,
            success: false,
            error: None,
            metrics: WorkRunMetrics::default(),
            worker_id: "worker-1".to_string(),
            worker_version: "1.0.0".to_string(),
            model_version: None,
            prompt_id: None,
            config_hash: None,
        }
    }

    fn create_test_work_run_db() -> WorkRunDb {
        let work_item_id = RecordId::new_v4(TableName::WorkItem);
        let record_id = RecordId::new_v4(TableName::WorkRun);
        WorkRunDb {
            id: crate::surreal::thing_from_record_id(&record_id),
            space_id: Some("test_space".to_string()),
            created_at: Some(Utc::now()),
            updated_at: Some(Utc::now()),
            created_by: Some("test_agent".to_string()),
            deleted_at: None,
            provenance: Some(Provenance::default()),
            security: Some(Security::default()),
            subjects: Some(Vec::new()),
            subjects_state: Some(SubjectsState::Unknown),
            work_item: Some(Link::new(work_item_id)),
            attempt: Some(1),
            started_at: Some(Utc::now()),
            completed_at: None,
            success: Some(false),
            error: None,
            metrics: Some(WorkRunMetrics::default()),
            worker_id: Some("worker-1".to_string()),
            worker_version: Some("1.0.0".to_string()),
            model_version: None,
            prompt_id: None,
            config_hash: None,
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_create_work_run() {
        let repo = setup_test_repo().await;
        let item = create_test_work_run();

        let created = repo.create(item.clone()).await.unwrap();

        assert_eq!(created.worker_id, "worker-1");
        assert_eq!(created.attempt, 1);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_get_work_run() {
        let repo = setup_test_repo().await;
        let item = create_test_work_run();
        let id = item.base.id.clone();

        repo.create(item).await.unwrap();

        let retrieved = repo.get("test_space", &id).await.unwrap();
        assert!(retrieved.is_some());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_work_run_roundtrip() {
        let repo = setup_test_repo().await;
        let mut item = create_test_work_run();
        item.metrics.tokens_used = 1000;
        item.metrics.wall_time_ms = 5000;
        item.model_version = Some("gpt-4".to_string());

        let created = repo.create(item.clone()).await.unwrap();

        // Verify roundtrip
        assert_eq!(created.metrics.tokens_used, 1000);
        assert_eq!(created.metrics.wall_time_ms, 5000);
        assert_eq!(created.model_version, Some("gpt-4".to_string()));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_update_work_run() {
        let repo = setup_test_repo().await;
        let item = create_test_work_run();
        let id = item.base.id.clone();

        let created = repo.create(item).await.unwrap();

        let mut updated = created.clone();
        updated.success = true;
        updated.completed_at = Some(Utc::now());

        let result = repo.update("test_space", &id, updated).await.unwrap();
        assert!(result.success);
        assert!(result.completed_at.is_some());
    }

    /// A run update is a whole-record replacement. Write-once metrics
    /// stored by one writer survive a replacement built from an earlier
    /// read by another and are never replaced; a seal is only added with
    /// its artifact, never by an update.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        clippy::significant_drop_in_scrutinee,
        reason = "Keep each client and repo in scope through the assertions on its backend."
    )]
    async fn write_once_run_metrics_survive_stale_updates_and_refuse_replacement() {
        use serde_json::json;
        for client in [
            StorageClient::new_memory().await.unwrap(),
            StorageClient::new_embedded().await.unwrap(),
        ] {
            let repo = WorkRunRepository::new(client);
            let created = repo.create(create_test_work_run()).await.unwrap();
            let artifact = || elephant_types::records::work::WorkArtifact {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::WorkArtifact),
                    "test_space".to_string(),
                    "test_agent".to_string(),
                ),
                work_run: Link::new(created.base.id.clone()),
                artifact_type: "knowledge_candidates".to_string(),
                data: json!({}),
                status: elephant_types::records::work::ArtifactStatus::Draft,
                validation_errors: None,
                validated_at: None,
                committed_at: None,
            };
            let (a, b) = (artifact(), artifact());
            let (key_a, key_b) = (a.base.id.to_string(), b.base.id.to_string());
            let id = created.base.id.clone();
            let format_key = WRITE_ONCE_RUN_METRICS[0];
            let seals_key = WRITE_ONCE_RUN_METRIC_MAPS[0];

            // The settlement path read the run before anything was sealed.
            let stale = repo.get("test_space", &id).await.unwrap().unwrap();

            // The extraction freezes its format and seals one artifact.
            let mut sealing = stale.clone();
            sealing
                .metrics
                .custom
                .insert(format_key.into(), json!({"version": "v1", "rule": true}));
            repo.update("test_space", &id, sealing).await.unwrap();
            assert!(repo
                .create_sealed_artifact("test_space", &id, a, json!({"rows": 2}))
                .await
                .unwrap());

            // The stale copy is written back with other changes: the
            // interrupted writer cannot lose what was sealed in between.
            let mut settled = stale.clone();
            settled.success = true;
            settled.metrics.tokens_used = 77;
            settled
                .metrics
                .custom
                .insert("other".into(), json!("kept as written"));
            let written = repo.update("test_space", &id, settled).await.unwrap();
            for run in [written, repo.get("test_space", &id).await.unwrap().unwrap()] {
                assert!(run.success);
                assert_eq!(run.metrics.tokens_used, 77);
                assert_eq!(run.metrics.custom["other"], json!("kept as written"));
                assert_eq!(
                    run.metrics.custom[format_key],
                    json!({"version": "v1", "rule": true})
                );
                assert_eq!(
                    run.metrics.custom[seals_key],
                    json!({ key_a.clone(): {"rows": 2} })
                );
            }

            // A second artifact can be sealed with its artifact; the first
            // entry stays.
            assert!(repo
                .create_sealed_artifact("test_space", &id, b, json!({"rows": 0}))
                .await
                .unwrap());
            let both = json!({ key_a.clone(): {"rows": 2}, key_b.clone(): {"rows": 0} });

            // Conflicting writes: another seal for a sealed artifact, a seal
            // added by an update, another format, a seal map replaced by
            // something that is not a map.
            for (key, value) in [
                (seals_key, json!({ key_a.clone(): {"rows": 3} })),
                (
                    seals_key,
                    json!({ key_a.clone(): {"rows": 2}, key_b.clone(): {"rows": 0}, "work_artifact:c": {"rows": 1} }),
                ),
                (format_key, json!({"version": "v1", "rule": false})),
                (seals_key, json!("lost")),
            ] {
                let mut conflicting = repo.get("test_space", &id).await.unwrap().unwrap();
                conflicting.metrics.custom.insert(key.into(), value);
                conflicting.metrics.tokens_used = 1;
                let error = repo
                    .update("test_space", &id, conflicting)
                    .await
                    .expect_err("a write-once metric cannot be replaced");
                assert!(
                    matches!(&error, StorageError::Conflict(reason) if reason == WRITE_ONCE_CONFLICT),
                    "{error}"
                );
            }
            // Nothing of the refused writes was stored.
            let stored = repo.get("test_space", &id).await.unwrap().unwrap();
            assert_eq!(stored.metrics.tokens_used, 77);
            assert_eq!(stored.metrics.custom[seals_key], both);
            assert_eq!(
                stored.metrics.custom[format_key],
                json!({"version": "v1", "rule": true})
            );
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep repo in the original fixture scope through assertions and cleanup."
    )]
    async fn test_delete_work_run() {
        let repo = setup_test_repo().await;
        let item = create_test_work_run();
        let id = item.base.id.clone();

        repo.create(item).await.unwrap();
        repo.delete("test_space", &id).await.unwrap();

        let retrieved = repo.get("test_space", &id).await.unwrap();
        assert!(retrieved.is_none());
    }

    #[test]
    fn test_work_run_missing_base_fields_errors() {
        let mut db = create_test_work_run_db();
        db.space_id = None;

        let err = WorkRun::try_from(db).expect_err("missing space_id should error");
        match err {
            StorageError::QueryError(message) => {
                assert!(message.contains("space_id"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
