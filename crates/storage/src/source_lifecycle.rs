//! Source-scoped retraction and physical erasure on both storage backends.
//!
//! A lifecycle reservation uses the same accepted head and authorization snapshot
//! as intake. An independently durable, payload-free journal is written only
//! after that reservation succeeds. Erasure then drains old producers, removes
//! the complete dependency closure, persists the result, and completes the receipt.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::str::FromStr;

use chrono::Utc;
use elephant_types::publication::{
    OperationReceipt, OperationState, PublicationFence, SourceAuthorizationEnvelope, SourceHead,
    SourceVisibility,
};
use elephant_types::records::{BaseFields, Source, SystemEvent};
use elephant_types::{RecordId, TableName};
use serde::{Deserialize, Serialize};
use surrealdb::sql::{Array, Thing, Value};
use uuid::Uuid;

use crate::canonical_commit::{
    check_source_fence, epoch_tx, CanonicalEffect, CanonicalPlan, CanonicalRecord,
    CanonicalRepository, SourceEffectSupport, SourceReplacementPlan,
};
use crate::erasure_journal::ErasureIntent;
use crate::error::{
    DECISION_BASELINE_REQUIRED, DECISION_SUPPORT_CHANGED, SHARED_SEMANTIC_REFERENCE,
    SOURCE_HAS_DEPENDENTS, SUPPORT_FINGERPRINT_CHANGED, UNRESOLVED_SHARED_SUPPORT,
};
use crate::source_publication::{
    authorization_snapshot_tx, check_authorized_snapshot, check_precondition, conflict,
    control_thing, control_value, decode_payload, encode_payload, head_key, integrity,
    operation_key, publication_error, read_control_tx, require_space, stable_key, write_control_tx,
    SourceMutation, SourcePublicationRepository, StoredOperation, HEAD_TABLE, OPERATION_TABLE,
};
use crate::source_publication_window::publication_progress;
use crate::{EmbeddedMutation, StorageResult};

#[path = "source_lifecycle_archive.rs"]
mod operational_archive;
#[path = "source_lifecycle_restore.rs"]
mod restore;

// Keep diagnostics at the storage boundary so adapters with generic 409
// responses can distinguish a stale pin from missing support or a lost race.
// Conflict strings can contain private data. Emit exact known constants only.
fn retraction_reason(error: &crate::StorageError) -> &'static str {
    use crate::StorageError;
    const KNOWN: &[&str] = &[
        "idempotency_conflict",
        "conflict_generation",
        "authorized_source_changed",
        "source_not_found",
        "source_erased",
        "source_head_operation_changed",
        "source_acceptance_operation_changed",
        "retraction_operation_changed",
        "retraction_predecessor_unknown",
        "retraction_predecessor_changed",
        "lifecycle_original_operation_changed",
        "canonical_epoch_changed",
        "canonical_inputs_changed",
        SUPPORT_FINGERPRINT_CHANGED,
        "source_erasure_unresolved_shared_support",
        "source_erasure_historical_baseline_unresolved",
        "source_erasure_historical_lineage_unresolved",
        SHARED_SEMANTIC_REFERENCE,
        "source_continuation_references_erased_identity",
        "decision_inverse_ambiguous_array",
        "decision_inverse_ambiguous_type",
        "decision_inverse_requires_independent_baseline",
        "decision_independent_support_changed",
        "contact_lineage_input_support_changed",
        "contact_continuation_original_missing",
        "contact_continuation_original_changed",
        "contact_continuation_survivor_changed",
    ];
    match error {
        StorageError::Conflict(code) => KNOWN
            .iter()
            .copied()
            .find(|&known| known == code.as_str())
            .unwrap_or("other_conflict"),
        StorageError::SourceHasDependents(_) => SOURCE_HAS_DEPENDENTS,
        StorageError::ErasureInProgress => "erasure_in_progress",
        StorageError::DataIntegrityError(_) => "data_integrity",
        _ => "other_storage_error",
    }
}

/// Deliberate failures at durable erasure boundaries. They exercise the active path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ErasureFault {
    /// Complete the operation normally.
    #[default]
    None,
    /// Reservation committed; no journal intent has yet been appended.
    AfterReservation,
    /// Independently durable journal intent exists; no payload was removed.
    AfterJournal,
    /// Shared Space admission is reserved; no reference membership was fsynced.
    AfterAdmissionReservation,
    /// Private reference membership is durable; payload is still present.
    AfterReferenceMembership,
    /// Abort inside the atomic payload transaction after its first deletion.
    DuringPurge,
    /// Payload transaction committed; persistent local state has not been replaced.
    AfterPurge,
    /// Purged local state persisted; the complete receipt has not been committed.
    AfterPersistence,
    /// The reserved purge's plan refuses cleanly (as a closure refusal does),
    /// after the reservation and intent are durable.
    RefusedPlan,
}

/// Control table of each erasure reservation's pre-reservation state, so a
/// purge the planner refuses after the reservation releases it exactly.
const RELEASE_TABLE: &str = "source_erasure_release";

/// The head and prior operation an erasure reservation replaced.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ErasureRelease {
    before: SourceHead,
    prior_operation: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MutationKind {
    Retract,
    Erase,
}

impl MutationKind {
    const fn lifecycle(self) -> SourceVisibility {
        match self {
            Self::Retract => SourceVisibility::Retracted,
            Self::Erase => SourceVisibility::Erasing,
        }
    }
    const fn state(self) -> OperationState {
        match self {
            Self::Retract => OperationState::Retracted,
            Self::Erase => OperationState::Erasing,
        }
    }
    const fn name(self) -> &'static str {
        match self {
            Self::Retract => "retract",
            Self::Erase => "erase",
        }
    }
}

#[derive(Clone)]
struct LifecycleReservation {
    before: SourceHead,
    after: SourceHead,
    operation: StoredOperation,
    prior_operation: StoredOperation,
    observed_operations: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
struct InventoryRow {
    table: String,
    key: String,
    native_id: Option<Thing>,
    record_id: Option<RecordId>,
    value: serde_json::Value,
    // Keep native composite-ID component types for original-journal comparisons.
    // The conservative JSON search projection is not an authoritative postimage.
    native_value: Option<Value>,
}

impl InventoryRow {
    fn contains(&self, ids: &BTreeSet<Uuid>) -> bool {
        contains_reference(&self.value, ids)
    }

    fn is_deleted(&self) -> bool {
        match &self.native_value {
            Some(Value::Object(row)) => matches!(row.get("deleted_at"), Some(Value::Datetime(_))),
            Some(_) => false,
            None => self
                .value
                .get("deleted_at")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|stamp| chrono::DateTime::parse_from_rfc3339(stamp).is_ok()),
        }
    }

    // Mask only typed run links on a scratch image. Other fields, including
    // embedded JSON and native Things, still participate in reference checks.
    fn without_foreign_run_links(&self, source: &RecordId) -> Option<Self> {
        let provenance = self.value.get("provenance")?;
        let sources = provenance.get("sources")?.as_array()?;
        if sources.is_empty()
            || !sources.iter().all(|value| {
                completion_record_id(Some(value))
                    .is_some_and(|id| id.table() == TableName::Source && id != *source)
            })
        {
            return None;
        }
        let mut masked = self.clone();
        let fields = masked.value.get_mut("provenance")?.as_object_mut()?;
        let mut found = false;
        for field in ["run_id", "work_run_id"] {
            if completion_record_id(provenance.get(field))
                .is_some_and(|id| id.table() == TableName::WorkRun)
            {
                fields.remove(field);
                if let Some(Value::Object(row)) = &mut masked.native_value {
                    let Value::Object(native) = row.0.get_mut("provenance")? else {
                        return None;
                    };
                    native.0.remove(field);
                }
                found = true;
            }
        }
        found.then_some(masked)
    }

    fn physical_key(&self) -> (String, String) {
        (self.table.clone(), self.key.clone())
    }

    fn reference_key(&self) -> String {
        self.native_id
            .as_ref()
            .map_or_else(|| self.key.clone(), normalized_native_key)
    }

    fn physical_identity(&self) -> StorageResult<Thing> {
        if let Some(identity) = &self.native_id {
            return Ok(identity.clone());
        }
        if let Some(identity) = &self.record_id {
            return Ok(Thing::from((
                self.table.as_str(),
                surrealdb::sql::Id::Uuid(identity.id().into()),
            )));
        }
        // Internal control tables use native string keys, while declared
        // extensions preserve their explicit typed object/number identity.
        crate::canonical_extension::embedded_physical_identity(&self.table, &self.value)
    }

    fn contains_key_reference(
        &self,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
        keys: &BTreeSet<String>,
        identity_tokens: &BTreeSet<String>,
    ) -> StorageResult<bool> {
        if contains_key_reference(&self.value, keys) {
            return Ok(true);
        }
        if self.native_value.is_none() {
            return Ok(false);
        }
        // Core/control display keys intentionally normalize UUID spelling. They
        // are not a reversible native identity encoding (nor always valid SQL).
        // Tokens come directly from the original physical Things instead.
        self.intersects_membership(journal, space, identity_tokens)
    }

    fn references_erased_identity(
        &self,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
        plan: &LifecyclePlan,
        historical_membership: &BTreeSet<String>,
    ) -> StorageResult<bool> {
        Ok(self.contains(&plan.removed)
            || self.contains_key_reference(
                journal,
                space,
                &plan.removed_keys,
                &plan.removed_identity_tokens,
            )?
            || self.intersects_membership(journal, space, historical_membership)?)
    }

    fn intersects_membership(
        &self,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
        memberships: &BTreeSet<String>,
    ) -> StorageResult<bool> {
        if memberships.is_empty() {
            return Ok(false);
        }
        let converted;
        let value = if let Some(value) = &self.native_value {
            value
        } else {
            converted = crate::surreal::json_to_surreal(self.value.clone())?;
            &converted
        };
        let references = crate::reference_fence::reference_row_tokens(
            journal.identity(),
            space,
            journal.reference_key_bytes(),
            &self.physical_identity()?,
            value,
        )?;
        Ok(!references.is_disjoint(memberships))
    }
}

/// Closure refusals an erasure returns before reserving: a data condition
/// that refuses the same request again until data or a decision changes, or a
/// stale observation the caller retries. Everything else (integrity faults
/// such as a corrupted survivor proof or a journal disagreeing with the
/// inventory) keeps the reserved, fail-closed purge.
const CLEAN_ERASURE_REFUSALS: &[&str] = &[
    SHARED_SEMANTIC_REFERENCE,
    "source_erasure_requires_shared_aggregate_reconciliation",
    UNRESOLVED_SHARED_SUPPORT,
    "source_erasure_historical_baseline_unresolved",
    "source_erasure_historical_lineage_unresolved",
    "source_pair_erasure_ownership_unresolved",
    "source_erasure_survivor_references_erased_identity",
    "source_support_continuation_references_erased_identity",
    "source_continuation_references_erased_identity",
    SUPPORT_FINGERPRINT_CHANGED,
    "canonical_epoch_changed",
    "conflict_generation",
];

fn refuses_before_reservation(error: &crate::StorageError) -> bool {
    match error {
        crate::StorageError::SourceHasDependents(_) => true,
        crate::StorageError::Conflict(code) => CLEAN_ERASURE_REFUSALS.contains(&code.as_str()),
        _ => false,
    }
}

/// How the closure treats another source row it reached.
enum ReachedSource {
    /// Refuse, naming these sources.
    Dependents(Vec<String>),
    /// Select it like any row naming what the plan removes.
    Select,
    /// Leave it alone; it only mentions a removed id (retraction only).
    Skip,
}

/// Document ids a headless original source names as its own document: its
/// external id and `_manual_doc.doc_id` (doc-keyed manual intake).
fn original_document_ids(value: &serde_json::Value) -> BTreeSet<Uuid> {
    [
        value.get("external_id"),
        value.pointer("/metadata/_manual_doc/doc_id"),
    ]
    .into_iter()
    .flatten()
    .filter_map(serde_json::Value::as_str)
    .filter_map(|text| {
        RecordId::from_str(text)
            .ok()
            .filter(|id| id.table() == TableName::Doc)
            .map(|id| id.id())
    })
    .collect()
}

/// The source a publication manifest row belongs to.
fn manifest_owner(value: &serde_json::Value) -> Option<String> {
    let payload = value
        .get("payload")
        .and_then(serde_json::Value::as_str)
        .and_then(|payload| serde_json::from_str::<serde_json::Value>(payload).ok());
    payload
        .as_ref()
        .unwrap_or(value)
        .pointer("/publication/source_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

// One indexed closure, including retries after a reference-only write.
// Support mutations advance canonical_epoch (031). Operations, point reads,
// and the entire reference frontier must be read again on every retry.
#[derive(Default)]
struct IndexedInventory {
    /// At least one completed indexed plan lost its reference or index snapshot.
    snapshot_moved: bool,
    expected_epoch: Option<String>,
    supports: Option<(String, Vec<InventoryRow>)>,
    nonce: Option<String>,
    #[cfg(test)]
    reused: usize,
}

#[derive(Default)]
struct LifecyclePlan {
    observed_epoch: String,
    archive_deletes: operational_archive::ArchiveSelection,
    deletes: Vec<InventoryRow>,
    replacements: Vec<CanonicalRecord>,
    // Mixed provenance without a receipt requires a typed check at replacement.
    invalidated_freshness: BTreeSet<RecordId>,
    // Only revision replacement can retain these unsupported foreign rows.
    retained_run_tombstones: BTreeSet<RecordId>,
    removed: BTreeSet<Uuid>,
    removed_keys: BTreeSet<String>,
    removed_identity_tokens: BTreeSet<String>,
    media_assets: BTreeSet<RecordId>,
    support_deletes: Vec<InventoryRow>,
    inverse_effects: Vec<CanonicalEffect>,
    extension_effects: Vec<crate::canonical_extension::CanonicalExtensionEffect>,
    invalidation_deletes: Vec<InventoryRow>,
    support_updates: Vec<SourceEffectSupport>,
    original_supports: Vec<SourceEffectSupport>,
    refreshed_deletes: BTreeMap<RecordId, SourceEffectSupport>,
    restamps: crate::source_decision::VocabularyRestamps,
    support_continuations: Option<crate::source_contact_lineage::PreparedSupportContinuations>,
    contact_survival: Option<crate::source_contact_survival_proof::PreparedContactSurvival>,
    event_records: Vec<RecordId>,
    /// What a retraction changed, recorded so a restore can reverse it exactly
    /// (non-physical plans only).
    inverse: Vec<crate::source_retraction_inverse::InverseEntry>,
}

struct PreparedReplacement {
    store: std::sync::Arc<crate::reference_targets::State>,
    space: String,
    source: PublicationFence,
    plan: SourceReplacementPlan,
}

tokio::task_local! {
    static REPLACEMENT_REUSE: std::cell::RefCell<Option<PreparedReplacement>>;
}

static REPLACEMENT_REUSES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many source replacement plans this process has reused (see
/// [`with_replacement_reuse`]).
#[must_use]
pub fn replacement_plan_reuses() -> usize {
    REPLACEMENT_REUSES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Runs `work` so that its first source replacement plan can be reused once by
/// the commit that publishes it (see `prepare_source_replacement`).
pub async fn with_replacement_reuse<F: std::future::Future>(work: F) -> F::Output {
    REPLACEMENT_REUSE
        .scope(std::cell::RefCell::new(None), work)
        .await
}

/// A lifecycle plan holds a whole-space inventory until it returns. Finalizer
/// claims, their canonical commits and erasures each build one, so concurrent
/// plans multiplied the largest allocation in the process. One at a time.
static LIFECYCLE_INVENTORY_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// Shortest all-float array treated as a vector payload (embeddings).
const SEARCH_VECTOR_MIN_LEN: usize = 8;

/// Control authority survives payload erasure and contains no source document.
/// Whether the closure never selects rows of `table` (retained lifecycle control).
pub(crate) fn retained_control_table(table: &str) -> bool {
    RETAINED_CONTROL_TABLES.contains(&table)
}

const RETAINED_CONTROL_TABLES: &[&str] = &[
    "source_head",
    "source_authorization",
    "source_identity",
    "source_operation",
    "source_tombstone_ref",
    "source_erasure_files",
    "source_erasure_journal_anchor",
    "source_erasure_guard",
    "source_erasure_membership",
    "canonical_epoch",
    "source_decision_sequence",
    "space_grant",
    "outbox_checkpoint",
];

/// Every typed table is enumerated, including cold archives and retained lifecycle tables.
const RECORD_TABLES: &[TableName] = &[
    TableName::Entity,
    TableName::Rel,
    TableName::Doc,
    TableName::MediaAsset,
    TableName::DocChunk,
    TableName::ChunkEmbedding,
    TableName::EntityIdentityKey,
    TableName::SystemEvent,
    TableName::Event,
    TableName::Source,
    TableName::AuditLog,
    TableName::IdMap,
    TableName::IdentityCandidate,
    TableName::RelEvidence,
    TableName::EntityMerge,
    TableName::SpaceConfig,
    TableName::DocRevision,
    TableName::DocNode,
    TableName::Assertion,
    TableName::Attribute,
    TableName::WorkItem,
    TableName::WorkItemArchive,
    TableName::WorkEdge,
    TableName::WorkRun,
    TableName::WorkRunArchive,
    TableName::WorkArtifact,
    TableName::WorkDeadletter,
    TableName::PredicateRegistry,
    TableName::PredicateAlias,
    TableName::ConflictGroup,
    TableName::TruthSlot,
    TableName::IngestDecision,
    TableName::CostLedgerDaily,
    TableName::Freshness,
    TableName::ReprocessJob,
    TableName::KnowledgeView,
    TableName::KnowledgeViewRevision,
    TableName::KnowledgeViewDefinition,
    TableName::KnowledgeViewDependency,
    TableName::SourceWatch,
    TableName::SourceWatchCheck,
];

impl SourcePublicationRepository {
    /// Prepares the retirement prefix for replacing support without withdrawing
    /// the source head. The canonical authority validates and applies this prefix
    /// together with the new revision's complete effects.
    ///
    /// Inside [`with_replacement_reuse`], the plan prepared first is handed once to
    /// the next preparation of the same space and source (the canonical commit's
    /// recheck) when the space's canonical epoch has not moved. Every table the
    /// plan depends on advances that epoch when written, so an unchanged epoch
    /// means a fresh preparation would read the same state. The commit still
    /// fences on that epoch and every row's before-image.
    pub(crate) async fn prepare_source_replacement(
        &self,
        space: &str,
        source: &PublicationFence,
    ) -> StorageResult<SourceReplacementPlan> {
        let reusable = REPLACEMENT_REUSE
            .try_with(|reuse| reuse.borrow_mut().take())
            .ok()
            .flatten()
            .filter(|entry| {
                std::sync::Arc::ptr_eq(&entry.store, &self.client.reference_targets)
                    && entry.space == space
                    && &entry.source == source
            });
        if let Some(PreparedReplacement { plan, .. }) = reusable {
            if CanonicalRepository::new(self.client.clone())
                .epoch(space)
                .await?
                == plan.plan.observed_epoch
            {
                tracing::info!(
                    space,
                    "source replacement plan reused at an unchanged epoch"
                );
                REPLACEMENT_REUSES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return Ok(plan);
            }
        }
        let plan = if REPLACEMENT_REUSE.try_with(|_| ()).is_ok() {
            Box::pin(REPLACEMENT_SCAN.scope(std::cell::RefCell::default(), async {
                let result = Box::pin(self.prepare_source_replacement_fresh(space, source)).await;
                // A scan can outlive a maintenance commit. Before promotion
                // (no provider work or writes here), re-evaluate the closure
                // against a fresh inventory, reusing only exact row parses.
                // New reverse references participate even for new row IDs.
                if matches!(&result, Err(crate::StorageError::Conflict(code)) if code == "canonical_epoch_changed") {
                    tracing::info!(space, "rechecking replacement closure against changed inventory");
                    Box::pin(self.prepare_source_replacement_fresh(space, source)).await
                } else {
                    result
                }
            })).await?
        } else {
            self.prepare_source_replacement_fresh(space, source).await?
        };
        let _ = REPLACEMENT_REUSE.try_with(|reuse| {
            *reuse.borrow_mut() = Some(PreparedReplacement {
                store: self.client.reference_targets.clone(),
                space: space.to_owned(),
                source: source.clone(),
                plan: plan.clone(),
            });
        });
        Ok(plan)
    }

    // Use the same inclusive-of-deleted projections and conversions as
    // CanonicalRecord::load. Surreal record access with a bounded Thing list
    // avoids one round trip per shared row and retirement before-image.
    async fn publication_rows(
        &self,
        space: &str,
        ids: BTreeSet<RecordId>,
    ) -> StorageResult<BTreeMap<RecordId, CanonicalRecord>> {
        let mut rows = BTreeMap::new();
        let mut groups = BTreeMap::new();
        for id in ids {
            groups
                .entry(id.table().as_str())
                .or_insert_with(Vec::new)
                .push(id);
        }
        for (table, ids) in groups {
            for chunk in ids.chunks(64) {
                publication_progress();
                macro_rules! batch {
                    ($module:ident, $projection:ident, $db:ident, $variant:ident) => {{
                        use crate::$module::{$projection, $db};
                        let things: Vec<_> = chunk.iter()
                            .map(|id| Value::Thing(crate::surreal::thing_from_record_id(id)))
                            .collect();
                        let sql = format!(
                            "SELECT {} FROM $ids WHERE space_id = $space AND meta::tb(id) = $table",
                            $projection
                        );
                        let mut result = self.client.query_bind_checked(
                            &sql,
                            crate::bindings! {
                                "space" => space,
                                "table" => table,
                                "ids" => Value::Array(things.into())
                            },
                        ).await?;
                        let raw: Vec<$db> = result.take(0)
                            .map_err(|e| integrity(&format!("invalid publication {table} row: {e}")))?;
                        for data in raw {
                            let row = CanonicalRecord::$variant(Box::new(data.try_into()?));
                            let id = &row.base().id;
                            if !chunk.contains(id)
                                || row.base().space_id != space
                                || rows.insert(id.clone(), row).is_some()
                            {
                                return Err(integrity("invalid publication row identity"));
                            }
                        }
                        continue;
                    }};
                }
                if self.client.embedded_store().is_none() && chunk.len() > 1 {
                    match table {
                        "assertion" => batch!(
                            assertion_repository,
                            ASSERTION_PROJECTION,
                            AssertionDb,
                            Assertion
                        ),
                        "entity" => batch!(entity_repository, ENTITY_PROJECTION, EntityDb, Entity),
                        "entity_identity_key" => batch!(
                            entity_identity_key_repository,
                            ENTITY_IDENTITY_KEY_PROJECTION,
                            EntityIdentityKeyDb,
                            EntityIdentityKey
                        ),
                        "event" => batch!(event_repository, EVENT_PROJECTION, EventDb, Event),
                        "rel" => batch!(rel_repository, REL_PROJECTION, RelDb, Rel),
                        "attribute" => batch!(
                            attribute_repository,
                            ATTRIBUTE_PROJECTION,
                            AttributeDb,
                            Attribute
                        ),
                        _ => {}
                    }
                }
                for id in chunk {
                    if let Some(row) = CanonicalRecord::load(&self.client, space, id).await? {
                        rows.insert(id.clone(), row);
                    }
                }
            }
        }
        Ok(rows)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Construct one atomic replacement from the settled lifecycle plan."
    )]
    async fn prepare_source_replacement_fresh(
        &self,
        space: &str,
        source: &PublicationFence,
    ) -> StorageResult<SourceReplacementPlan> {
        let mut lifecycle = self
            .prepare_lifecycle_plan(space, &source.source_id, false)
            .await?;
        let head = self
            .head(space, &source.source_id)
            .await?
            .ok_or_else(|| conflict("source_head_missing"))?;
        check_source_fence(&head, source)?;
        let source_record = CanonicalRecord::load(&self.client, space, &source.source_id)
            .await?
            .filter(|record| record.base().deleted_at.is_none())
            .ok_or_else(|| conflict("source_missing"))?;
        let mut plan = CanonicalPlan {
            observed_epoch: lifecycle.observed_epoch,
            dependencies: vec![source_record],
            extension_effects: lifecycle.extension_effects,
            ..CanonicalPlan::default()
        };
        for effect in lifecycle.inverse_effects {
            let row = effect
                .after
                .as_ref()
                .or(effect.before.as_ref())
                .ok_or_else(|| integrity("empty replacement inverse"))?;
            // A decision inverse may restore an older score. Invalidate that
            // overlay image against the original before-image in one effect.
            if lifecycle.invalidated_freshness.remove(&row.base().id) {
                if !effect.after.as_ref().is_some_and(is_target_freshness) {
                    return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
                }
                if effect.before.is_some() {
                    plan.push(effect.before, None)?;
                }
                continue;
            }
            // Retained merges may have rewritten document subjects or other
            // payload references. Preserve those causal inverses when the row
            // survives, while acceptance remains authoritative for this source.
            // Exclusive raw payload deletion belongs to physical erasure.
            if row.base().id != source.source_id
                && (effect.after.is_some() || replacement_effect_table(row.base().id.table()))
            {
                plan.push(effect.before, effect.after)?;
            }
        }
        let ids = lifecycle
            .replacements
            .iter()
            .map(|row| &row.base().id)
            .chain(&lifecycle.invalidated_freshness)
            .chain(
                lifecycle
                    .support_deletes
                    .iter()
                    .chain(&lifecycle.invalidation_deletes)
                    .filter_map(|row| row.record_id.as_ref()),
            )
            .filter(|id| replacement_effect_table(id.table()))
            .filter(|id| {
                !plan.effects.iter().any(|effect| {
                    effect
                        .after
                        .as_ref()
                        .or(effect.before.as_ref())
                        .is_some_and(|row| row.base().id == **id)
                })
            })
            .cloned()
            .collect();
        let mut originals = Box::pin(self.publication_rows(space, ids)).await?;
        for mut after in lifecycle.replacements {
            // Recomputing the same retirement prefix must be deterministic.
            // The accepted head timestamp belongs to this original generation.
            if after.base().deleted_at.is_some() {
                after.base_mut().deleted_at = Some(head.updated_at);
            }
            after.base_mut().updated_at = head.updated_at;
            let id = &after.base().id;
            if !replacement_effect_table(id.table()) {
                continue;
            }
            let before = plan
                .effects
                .iter()
                .find(|effect| {
                    effect
                        .after
                        .as_ref()
                        .or(effect.before.as_ref())
                        .is_some_and(|record| record.base().id == *id)
                })
                .map_or_else(|| originals.remove(id), |effect| effect.after.clone());
            plan.push(before, Some(after))?;
        }
        // A surviving target can be scored again at the same deterministic
        // key. A tombstone would block that insert, and keeping the old score
        // would carry the withdrawn evidence into the new audience.
        for id in lifecycle.invalidated_freshness {
            let before = originals.remove(&id);
            if !before.as_ref().is_some_and(is_target_freshness) {
                return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
            }
            plan.push(before, None)?;
        }
        let mut control_deletes = BTreeSet::new();
        for row in lifecycle
            .support_deletes
            .into_iter()
            .chain(lifecycle.invalidation_deletes)
        {
            if let Some(id) = row.record_id {
                if !replacement_effect_table(id.table()) {
                    continue;
                }
                let before = plan
                    .effects
                    .iter()
                    .find(|effect| {
                        effect
                            .after
                            .as_ref()
                            .or(effect.before.as_ref())
                            .is_some_and(|record| record.base().id == id)
                    })
                    .map_or_else(|| originals.remove(&id), |effect| effect.after.clone());
                if let Some(before) = before {
                    plan.push(Some(before), None)?;
                }
            } else {
                control_deletes.insert((row.table, row.key));
            }
        }
        // Retain the first epoch: this is a consistency check, never a refresh
        // after preparation. The actual publication checks it again in its tx.
        if CanonicalRepository::new(self.client.clone())
            .epoch(space)
            .await?
            != plan.observed_epoch
        {
            return Err(conflict("canonical_epoch_changed"));
        }
        publication_progress();
        Ok(SourceReplacementPlan {
            refreshed_deletes: lifecycle.refreshed_deletes,
            restamps: lifecycle.restamps,
            // A support inverse changes the overlay. In that case the commit
            // must read the actual supports, never the reconstructed baseline.
            supports: plan
                .extension_effects
                .iter()
                .all(|effect| effect.id.tb != "source_effect_support")
                .then(|| std::sync::Arc::new(lifecycle.original_supports)),
            plan,
            contact_survival: lifecycle.contact_survival,
            control_deletes: control_deletes.into_iter().collect(),
        })
    }

    /// Withdraws current support with source-head CAS and the authorized old envelope.
    pub async fn retract(&self, request: SourceMutation) -> StorageResult<OperationReceipt> {
        Box::pin(self.retract_inner(request, None)).await
    }

    /// Retracts only while the original head and all authorized documents match.
    /// Matching original receipts are read-only replays before document guards.
    pub async fn retract_with_document_guards(
        &self,
        request: SourceMutation,
        documents: &crate::source_document_guards::PreparedDocGuards,
    ) -> StorageResult<OperationReceipt> {
        Box::pin(self.retract_inner(request, Some(documents))).await
    }

    async fn retract_inner(
        &self,
        request: SourceMutation,
        documents: Option<&crate::source_document_guards::PreparedDocGuards>,
    ) -> StorageResult<OperationReceipt> {
        let started = std::time::Instant::now();
        let log_failure = |phase: &'static str, error: &crate::StorageError| {
            tracing::warn!(
                phase,
                reason = retraction_reason(error),
                elapsed_ms = started.elapsed().as_millis(),
                "Source retraction refused"
            );
        };
        if let Some(receipt) = self
            .lifecycle_replay(&request, MutationKind::Retract)
            .await
            .inspect_err(|error| log_failure("receipt", error))?
        {
            return Ok(receipt);
        }
        let mut phase = "precondition";
        let result: StorageResult<OperationReceipt> = async {
            if let Some(documents) = documents {
                documents.validate_scope(&request.space_id, &request.source_id)?;
            }
            let reservation = self
                .prepare_lifecycle(&request, MutationKind::Retract)
                .await?;
            phase = "plan";
            let mut plan = self
                .prepare_lifecycle_plan(&request.space_id, &request.source_id, false)
                .await?;
            if !plan.invalidated_freshness.is_empty() || !plan.retained_run_tombstones.is_empty() {
                return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
            }
            phase = "continuations";
            self.prepare_lifecycle_support_continuations(
                &request.space_id,
                &request.source_id,
                &reservation.after.operation_id,
                &mut plan,
                false,
            )
            .await?;
            phase = "commit";
            self.commit_lifecycle_reservation(&request, &reservation, Some(&plan), documents)
                .await?;
            Ok(reservation.operation.receipt)
        }
        .await;
        match result {
            Ok(receipt) => Ok(receipt),
            Err(error) => self
                .lifecycle_replay(&request, MutationKind::Retract)
                .await
                .inspect_err(|error| log_failure("receipt_recheck", error))?
                .ok_or(error)
                .inspect_err(|error| log_failure(phase, error)),
        }
    }

    /// Physically removes this source incarnation and every exclusively derived representation.
    pub async fn erase_live(&self, request: SourceMutation) -> StorageResult<OperationReceipt> {
        self.erase_live_with_fault(request, ErasureFault::None)
            .await
    }

    /// The same erasure path with explicit durable-boundary fault injection.
    pub async fn erase_live_with_fault(
        &self,
        request: SourceMutation,
        fault: ErasureFault,
    ) -> StorageResult<OperationReceipt> {
        // Once the authorized mutation begins, a disconnected HTTP/MCP caller
        // must not cancel between a successful durable reservation and journal
        // append. The owned task retains the storage client through cleanup.
        let repository = self.clone();
        tokio::spawn(async move { Box::pin(repository.erase_live_owned(request, fault)).await })
            .await
            .map_err(|_| conflict("source_erasure_task_failed"))?
    }

    async fn erase_live_owned(
        &self,
        request: SourceMutation,
        fault: ErasureFault,
    ) -> StorageResult<OperationReceipt> {
        let (receipt, already_reserved) =
            if let Some(receipt) = self.lifecycle_replay(&request, MutationKind::Erase).await? {
                (receipt, true)
            } else {
                let reserve: StorageResult<OperationReceipt> = async {
                    let reservation = self
                        .prepare_lifecycle(&request, MutationKind::Erase)
                        .await?;
                    // The purge runs after a durable reservation and intent. A
                    // deterministic or stale closure refusal is returned first with
                    // nothing written. Integrity faults stay with the reserved purge,
                    // which keeps the intent and fails closed until repaired.
                    if let Err(error) = Box::pin(self.prepare_lifecycle_plan_mode(
                        &request.space_id,
                        &request.source_id,
                        true,
                        true,
                    ))
                    .await
                    {
                        if refuses_before_reservation(&error) {
                            return Err(error);
                        }
                    }
                    self.commit_lifecycle_reservation(&request, &reservation, None, None)
                        .await?;
                    Ok(reservation.operation.receipt)
                }
                .await;
                match reserve {
                    Ok(receipt) => (receipt, false),
                    Err(error) => (
                        self.lifecycle_replay(&request, MutationKind::Erase)
                            .await?
                            .ok_or(error)?,
                        true,
                    ),
                }
            };
        if let Some(refusal) = refused_erasure(&receipt) {
            return Err(refusal);
        }
        if receipt.state == OperationState::Erased || already_reserved {
            // The first owned task or startup recovery owns outstanding cleanup.
            // An identical concurrent request returns its durable pending receipt
            // instead of starting a second exclusive purge and poisoning readiness.
            return Ok(receipt);
        }
        if fault == ErasureFault::AfterReservation {
            self.client.block_on_incomplete_erasure();
            return Err(injected_fault());
        }
        let intent = match self
            .client
            .erasure_journal()?
            .record_intent(&request.space_id, &request.source_id)
        {
            Ok(intent) => intent,
            Err(error) => {
                self.client.block_on_incomplete_erasure();
                return Err(error);
            }
        };
        if fault == ErasureFault::AfterJournal {
            self.client.block_on_incomplete_erasure();
            return Err(injected_fault());
        }
        let space = request.space_id;
        let operation_id = receipt.operation_id;
        Box::pin(
            self.client
                .with_erasure_barrier(move |exclusive| async move {
                    let repository = Self::new(exclusive.clone());
                    Box::pin(repository.purge_all_reserved_sources(Some((&intent, fault)))).await?;
                    repository
                        .operation(&space, &operation_id)
                        .await?
                        .ok_or_else(|| integrity("erasure completion receipt missing"))
                }),
        )
        .await
        .and_then(|receipt| refused_erasure(&receipt).map_or(Ok(receipt), Err))
    }

    /// Recovers the durable reservation-to-journal gap before storage becomes ready.
    pub async fn recover_pending_erasures(&self) -> StorageResult<()> {
        Box::pin(self.client.with_erasure_barrier(|exclusive| async move {
            let repository = Self::new(exclusive.clone());
            Box::pin(repository.purge_all_reserved_sources(None)).await
        }))
        .await
    }

    /// Replays an immutable journal identity against its old physical source ID.
    /// It never resolves the external-identity pointer to a later incarnation.
    pub async fn replay_erasure(
        &self,
        space: &str,
        source: &RecordId,
        intent_id: &str,
    ) -> StorageResult<()> {
        let intent = self
            .client
            .erasure_journal()?
            .intents()?
            .into_iter()
            .find(|intent| {
                intent.intent_id == intent_id
                    && intent.space_id == space
                    && intent.source_id == *source
            })
            .ok_or_else(|| integrity("erasure replay has no matching durable intent"))?;
        Box::pin(
            self.client
                .with_erasure_barrier(move |exclusive| async move {
                    Box::pin(
                        Self::new(exclusive)
                            .purge_all_reserved_sources(Some((&intent, ErasureFault::None))),
                    )
                    .await
                }),
        )
        .await
    }

    async fn lifecycle_replay(
        &self,
        request: &SourceMutation,
        kind: MutationKind,
    ) -> StorageResult<Option<OperationReceipt>> {
        let operation_id = operation_key(&request.space_id, &request.idempotency_key);
        let Some(operation) = self
            .read_control::<StoredOperation>(OPERATION_TABLE, &operation_id, &request.space_id)
            .await?
        else {
            return Ok(None);
        };
        if operation.receipt.source_id != request.source_id
            || operation.request_fingerprint != request.request_fingerprint
            || operation.input_fingerprint != mutation_fingerprint(request, kind)?
            || operation.authorization != request.authorized.envelope
        {
            return Err(conflict("idempotency_conflict"));
        }
        Ok(Some(operation.receipt))
    }

    async fn lifecycle_operation_snapshot(
        &self,
        space: &str,
        key: &str,
    ) -> StorageResult<(StoredOperation, String)> {
        let payload = if let Some(store) = self.client.embedded_store() {
            store
                .mutate(|tx| lifecycle_operation_payload_tx(tx, space, key))
                .await?
        } else {
            #[derive(Deserialize)]
            struct Payload {
                payload: String,
            }
            let mut response = self.client.query_bind_checked(
                "SELECT payload FROM $original_operation WHERE space_id = $space;",
                crate::bindings! { "original_operation" => control_thing(OPERATION_TABLE, key), "space" => space },
            ).await?;
            let rows: Vec<Payload> = response.take(0).map_err(|error| integrity(&error.to_string()))?;
            rows.into_iter().next().map(|row| row.payload)
        }
        .ok_or_else(|| integrity("source head operation missing"))?;
        Ok((decode_payload(&payload)?, payload))
    }

    #[expect(
        clippy::suspicious_operation_groupings,
        reason = "OperationReceipt.source_generation must equal the observed SourceHead.generation before this lifecycle transition."
    )]
    #[allow(
        clippy::too_many_lines,
        reason = "Lifecycle preparation captures authorization, references, inverse effects, and contact guards before accepting a durable reservation; preserve this phase ordering."
    )]
    async fn prepare_lifecycle(
        &self,
        request: &SourceMutation,
        kind: MutationKind,
    ) -> StorageResult<LifecycleReservation> {
        if request.space_id.trim().is_empty()
            || request.source_id.table() != TableName::Source
            || request.idempotency_key.trim().is_empty()
            || request.request_fingerprint.trim().is_empty()
            || request.actor.trim().is_empty()
        {
            return Err(integrity("invalid source mutation"));
        }
        let before = self
            .head(&request.space_id, &request.source_id)
            .await?
            .ok_or_else(|| conflict("source_not_found"))?;
        check_precondition(Some(&before), &request.expected)?;
        let observed = self
            .authorization_snapshot(&request.space_id, &request.source_id)
            .await?;
        check_authorized_snapshot(observed.as_ref(), Some(&request.authorized))?;
        if matches!(
            before.lifecycle,
            SourceVisibility::Erasing | SourceVisibility::Erased
        ) {
            return Err(conflict("source_erased"));
        }
        let now = Utc::now();
        let mut after = before.clone();
        after.generation = Uuid::new_v4().to_string();
        after.operation_id = operation_key(&request.space_id, &request.idempotency_key);
        after.lifecycle = kind.lifecycle();
        after.published_revision = None;
        after.updated_at = now;
        let receipt = OperationReceipt {
            space_id: request.space_id.clone(),
            operation_id: after.operation_id.clone(),
            source_id: request.source_id.clone(),
            source_generation: after.generation.clone(),
            desired_revision: after.desired_revision.clone(),
            published_revision: None,
            state: kind.state(),
            accepted_at: now,
            completed_at: (kind == MutationKind::Retract).then_some(now),
            error_code: None,
        };
        // Preserve original serialization, including absent defaulted fields,
        // for the transaction comparison; do not manufacture a new preimage.
        let (mut prior_operation, prior_snapshot) = self
            .lifecycle_operation_snapshot(&request.space_id, &before.operation_id)
            .await?;
        let prior_receipt = &prior_operation.receipt;
        if prior_receipt.space_id != request.space_id
            || prior_receipt.source_id != request.source_id
            || prior_receipt.operation_id != before.operation_id
            || prior_receipt.source_generation != before.generation
            || prior_receipt.desired_revision != before.desired_revision
        {
            return Err(conflict("source_head_operation_changed"));
        }
        let mut observed_operations = vec![(before.operation_id.clone(), prior_snapshot)];
        let predecessor_publication = if kind == MutationKind::Retract {
            let predecessor = match before.lifecycle {
                SourceVisibility::Active => {
                    if matches!(
                        prior_receipt.state,
                        OperationState::Retracted
                            | OperationState::Erasing
                            | OperationState::Erased
                    ) || prior_operation.predecessor_publication.is_some()
                    {
                        return Err(conflict("source_acceptance_operation_changed"));
                    }
                    PublicationFence {
                        source_id: before.source_id.clone(),
                        generation: before.generation.clone(),
                        revision_id: before
                            .desired_revision
                            .clone()
                            .ok_or_else(|| integrity("source acceptance revision missing"))?,
                        operation_id: before.operation_id.clone(),
                    }
                }
                SourceVisibility::Retracted => {
                    if prior_receipt.state != OperationState::Retracted {
                        return Err(conflict("retraction_operation_changed"));
                    }
                    let original = prior_operation
                        .predecessor_publication
                        .clone()
                        .ok_or_else(|| conflict("retraction_predecessor_unknown"))?;
                    if original.source_id != request.source_id
                        || Some(original.revision_id.as_str()) != before.desired_revision.as_deref()
                        || original.operation_id == before.operation_id
                        || original.generation == before.generation
                    {
                        return Err(conflict("retraction_predecessor_changed"));
                    }
                    let (accepted, snapshot) = self
                        .lifecycle_operation_snapshot(&request.space_id, &original.operation_id)
                        .await?;
                    if accepted.receipt.space_id != request.space_id
                        || accepted.receipt.source_id != original.source_id
                        || accepted.receipt.operation_id != original.operation_id
                        || accepted.receipt.source_generation != original.generation
                        || accepted.receipt.desired_revision.as_deref()
                            != Some(original.revision_id.as_str())
                        || matches!(
                            accepted.receipt.state,
                            OperationState::Retracted
                                | OperationState::Erasing
                                | OperationState::Erased
                        )
                        || accepted.predecessor_publication.is_some()
                    {
                        return Err(conflict("retraction_predecessor_changed"));
                    }
                    observed_operations.push((original.operation_id.clone(), snapshot));
                    original
                }
                SourceVisibility::Erasing | SourceVisibility::Erased => {
                    return Err(conflict("source_erased"));
                }
            };
            if predecessor.generation.trim().is_empty()
                || predecessor.operation_id.trim().is_empty()
                || predecessor.revision_id.trim().is_empty()
            {
                return Err(integrity("empty original acceptance identity"));
            }
            Some(predecessor)
        } else {
            None
        };
        let operation = StoredOperation {
            has_review_record: false,
            receipt,
            predecessor_publication,
            contact_digest: None,
            producer_origin: elephant_types::publication::SourceProducerOrigin::UnknownOriginal,
            request_fingerprint: request.request_fingerprint.clone(),
            input_fingerprint: mutation_fingerprint(request, kind)?,
            authorization: request.authorized.envelope.clone(),
        };
        if matches!(
            prior_operation.receipt.state,
            OperationState::Accepted | OperationState::Processing | OperationState::FailedRetryable
        ) {
            prior_operation.receipt.state = OperationState::Superseded;
            prior_operation.receipt.completed_at = Some(now);
        }
        Ok(LifecycleReservation {
            before,
            after,
            operation,
            prior_operation,
            observed_operations,
        })
    }
}

/// What this retraction records for its restore (see
/// [`crate::source_retraction_inverse`]). A first retraction of an active
/// publication records its whole inverse; a repeated one keeps it when it
/// changed nothing and drops it otherwise.
fn retraction_inverse(
    request: &SourceMutation,
    reservation: &LifecycleReservation,
    plan: &LifecyclePlan,
    source_row: Option<crate::canonical_commit::CanonicalRecord>,
) -> StorageResult<crate::source_retraction_inverse::InverseWrite> {
    use crate::source_retraction_inverse::{rows, Envelope, InverseEntry, InverseWrite};
    let publication = reservation
        .operation
        .predecessor_publication
        .as_ref()
        .ok_or_else(|| integrity("retraction lacks its publication"))?
        .operation_id
        .clone();
    if reservation.before.lifecycle != SourceVisibility::Active {
        return Ok(if plan.inverse.is_empty() {
            InverseWrite::Keep
        } else {
            InverseWrite::Invalidate { publication }
        });
    }
    let prior_operation = reservation
        .observed_operations
        .first()
        .map(|(_, payload)| payload.clone())
        .ok_or_else(|| integrity("retraction lacks its prior operation"))?;
    let mut entries = Vec::with_capacity(plan.inverse.len() + 1);
    entries.push(InverseEntry::Header {
        head: reservation.before.clone(),
        source: source_row,
        prior_operation,
    });
    entries.extend(plan.inverse.iter().cloned());
    let rows = rows(
        &request.space_id,
        &request.source_id,
        &publication,
        &Envelope::from(&request.authorized.envelope),
        &entries,
        Utc::now(),
    )?;
    Ok(InverseWrite::Record { publication, rows })
}

/// The typed refusal a released erasure ended with, if it was refused.
fn refused_erasure(receipt: &OperationReceipt) -> Option<crate::StorageError> {
    (receipt.state == OperationState::FailedTerminal)
        .then(|| receipt.error_code.clone())
        .flatten()
        .map(crate::StorageError::Conflict)
}

/// The pre-reservation state an erasure reservation records (see
/// [`RELEASE_TABLE`]); `None` for a retraction.
fn erasure_release(reservation: &LifecycleReservation) -> StorageResult<Option<ErasureRelease>> {
    if reservation.after.lifecycle != SourceVisibility::Erasing {
        return Ok(None);
    }
    let prior_operation = reservation
        .observed_operations
        .first()
        .map(|(_, payload)| payload.clone())
        .ok_or_else(|| integrity("erasure reservation lacks its prior operation"))?;
    Ok(Some(ErasureRelease {
        before: reservation.before.clone(),
        prior_operation,
    }))
}

fn lifecycle_operation_payload_tx(
    tx: &EmbeddedMutation<'_>,
    space: &str,
    key: &str,
) -> StorageResult<Option<String>> {
    let physical_key = format!("{OPERATION_TABLE}:{key}");
    tx.scan_extension_rows(OPERATION_TABLE)?
        .into_iter()
        .find(|(key, row)| {
            key == &physical_key
                && row.get("space_id").and_then(serde_json::Value::as_str) == Some(space)
        })
        .map(|(_, row)| {
            row.get("payload")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| integrity("missing source operation payload"))
        })
        .transpose()
}

fn mutation_fingerprint(request: &SourceMutation, kind: MutationKind) -> StorageResult<String> {
    Ok(stable_key(&[
        &request.space_id,
        &request.source_id.to_string(),
        kind.name(),
        &encode_payload(&request.authorized.envelope)?,
    ]))
}

fn injected_fault() -> crate::StorageError {
    conflict("injected_source_erasure_fault")
}

fn contains_key_reference(value: &serde_json::Value, keys: &BTreeSet<String>) -> bool {
    if keys.is_empty() {
        return false;
    }
    match value {
        serde_json::Value::String(value) => {
            keys.contains(value)
                || (value.contains(':')
                    && surrealdb::sql::thing(value).is_ok_and(|id| {
                        id.to_string() == *value && keys.contains(&normalized_native_key(&id))
                    }))
                || ((value.trim_start().starts_with('{')
                    || value.trim_start().starts_with('[')
                    || value.trim_start().starts_with('"'))
                    && serde_json::from_str::<serde_json::Value>(value)
                        .is_ok_and(|value| contains_key_reference(&value, keys)))
        }
        serde_json::Value::Array(values) => values
            .iter()
            .any(|value| contains_key_reference(value, keys)),
        serde_json::Value::Object(values) => {
            let native = values
                .get("tb")
                .or_else(|| values.get("table"))
                .and_then(serde_json::Value::as_str)
                .filter(|_| values.contains_key("id"))
                .and_then(|table| {
                    crate::canonical_extension::embedded_extension_identity(table, value).ok()
                });
            native.is_some_and(|id| keys.contains(&normalized_native_key(&id)))
                || values.iter().any(|(key, value)| {
                    keys.contains(key)
                        || (key.contains(':')
                            && surrealdb::sql::thing(key).is_ok_and(|id| {
                                id.to_string() == *key && keys.contains(&normalized_native_key(&id))
                            }))
                        || contains_key_reference(value, keys)
                })
        }
        _ => false,
    }
}

fn contains_reference(value: &serde_json::Value, removed: &BTreeSet<Uuid>) -> bool {
    fn string_reference(value: &str, removed: &BTreeSet<Uuid>) -> bool {
        // Legacy control payloads also carry whole bare UUIDs. Preserve that
        // documented form without searching within prose, paths, or prefixes.
        if Uuid::parse_str(value).is_ok_and(|id| removed.contains(&id)) {
            return true;
        }
        if let Some(uuid) = value
            .strip_prefix("u'")
            .and_then(|value| value.strip_suffix("'"))
        {
            if Uuid::parse_str(uuid).is_ok_and(|id| removed.contains(&id)) {
                return true;
            }
        }
        if let Ok(id) = RecordId::from_str(value) {
            if removed.contains(&id.id()) {
                return true;
            }
        }
        if let Ok(id) = surrealdb::sql::thing(value) {
            if id.to_string() == value {
                // Opaque extension UUID-looking keys retain table/type identity.
                // Composite keys may contain a reference to a core record.
                match &id.id {
                    surrealdb::sql::Id::Array(values) => {
                        return contains_reference(
                            &inventory_json(Value::Array(values.clone())),
                            removed,
                        );
                    }
                    surrealdb::sql::Id::Object(values) => {
                        return contains_reference(
                            &inventory_json(Value::Object(values.clone())),
                            removed,
                        );
                    }
                    _ if crate::canonical_extension::validate_extension_table(&id.tb).is_err()
                        && uuid_from_key(value).is_some_and(|uuid| removed.contains(&uuid)) =>
                    {
                        return true;
                    }
                    _ => {}
                }
            }
        }
        let first = value.trim_start().as_bytes().first().copied();
        matches!(first, Some(b'{' | b'[' | b'"'))
            && serde_json::from_str::<serde_json::Value>(value)
                .is_ok_and(|value| contains_reference(&value, removed))
    }
    match value {
        serde_json::Value::String(value) => string_reference(value, removed),
        serde_json::Value::Array(values) => values
            .iter()
            .any(|value| contains_reference(value, removed)),
        serde_json::Value::Object(values) => {
            let declared = values
                .get("tb")
                .or_else(|| values.get("table"))
                .and_then(serde_json::Value::as_str);
            let opaque_identity = declared.is_some_and(|table| {
                crate::canonical_extension::validate_extension_table(table).is_ok()
            });
            values.iter().any(|(key, value)| {
                string_reference(key, removed)
                    || (!(opaque_identity && key == "id" && value.is_string())
                        && contains_reference(value, removed))
            })
        }
        _ => false,
    }
}

impl SourcePublicationRepository {
    /// Test-only physical row projection for independent lifecycle oracles.
    /// This bypasses eligibility views so absence assertions inspect actual payloads.
    #[cfg(test)]
    pub(crate) async fn erasure_inventory_rows(
        &self,
        space: &str,
    ) -> StorageResult<Vec<serde_json::Value>> {
        Ok(self
            .inventory(space, true)
            .await?
            .into_iter()
            .map(|row| row.value)
            .collect())
    }

    /// Every row of `space` (see [`Self::inventory_at`]).
    async fn inventory(
        &self,
        space: &str,
        physical_tables: bool,
    ) -> StorageResult<Vec<InventoryRow>> {
        Ok(self.inventory_at(space, physical_tables).await?.0)
    }

    /// Every row of `space` and the canonical epoch, read in ONE storage
    /// transaction, so the rows are one consistent snapshot at that epoch
    /// (SurrealDB's RocksDB transactions read from a single snapshot; the
    /// embedded store reads inside one mutation). Without `physical_tables`, the
    /// tables only physical erasure changes are left out (see
    /// [`physical_only_table`]).
    #[allow(
        clippy::too_many_lines,
        reason = "Both backends' snapshot reads and their table filter stay in one place so the projections cannot drift."
    )]
    async fn inventory_at(
        &self,
        space: &str,
        physical_tables: bool,
    ) -> StorageResult<(Vec<InventoryRow>, Option<String>)> {
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    let epoch = crate::canonical_commit::epoch_tx(tx, space)?;
                    let mut rows = Vec::new();
                    for table in RECORD_TABLES {
                        if !physical_tables && physical_only_table(table.as_str()) {
                            continue;
                        }
                        for (id, value) in tx.scan_raw_rows(*table)? {
                            if row_space(&value) != Some(space) {
                                continue;
                            }
                            rows.push(InventoryRow {
                                table: table.as_str().into(),
                                key: format!("{}:{}", table.as_str(), id.id()),
                                native_id: None,
                                record_id: Some(id),
                                value,
                                native_value: None,
                            });
                        }
                    }
                    for table in tx.extension_table_names() {
                        if !physical_tables && physical_only_table(&table) {
                            continue;
                        }
                        for (key, value) in tx.scan_extension_rows(&table)? {
                            if row_space(&value) != Some(space) {
                                continue;
                            }
                            // Keep the original physical key for deletion. Opaque
                            // identities can use object/numeric/unqualified JSON
                            // forms whose canonical native reference differs.
                            let native_id =
                                if crate::canonical_extension::validate_extension_table(&table)
                                    .is_ok()
                                {
                                    Some(crate::canonical_extension::embedded_extension_identity(
                                        &table, &value,
                                    )?)
                                } else {
                                    None
                                };
                            rows.push(InventoryRow {
                                table: table.clone(),
                                key,
                                native_id,
                                record_id: None,
                                value,
                                native_value: None,
                            });
                        }
                    }
                    Ok((rows, epoch))
                })
                .await;
        }
        let mut tables = Vec::new();
        for table in self.client.list_tables().await? {
            if !physical_tables && physical_only_table(&table) {
                continue;
            }
            // The reverse index is derived from these rows, not part of them.
            if crate::reference_targets::index_table(&table) {
                continue;
            }
            // Table identifiers are discovered from the database and still validated
            // before interpolation; tenant values are always bound parameters.
            if !table
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return Err(integrity("unsupported erasure inventory table identifier"));
            }
            tables.push(table);
        }
        let mut sql = String::from(
            "BEGIN TRANSACTION;\nLET $inventory_epoch = (SELECT VALUE epoch FROM $epoch_id)[0];\n",
        );
        for (index, table) in tables.iter().enumerate() {
            let omit = inventory_vector_fields(table);
            let omit = if omit.is_empty() {
                String::new()
            } else {
                format!(" OMIT {}", omit.join(", "))
            };
            let _ = writeln!(
                sql,
                "LET $inventory_{index} = (SELECT *{omit} FROM {table} WHERE space_id = $space);"
            );
        }
        let _ = writeln!(
            sql,
            "RETURN {{ epoch: $inventory_epoch, tables: [{}] }};\nCOMMIT TRANSACTION;",
            (0..tables.len())
                .map(|index| format!("$inventory_{index}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut response = self
            .client
            .query_bind_checked(
                &sql,
                crate::bindings! {
                    "space" => space,
                    "epoch_id" => control_thing("canonical_epoch", space),
                },
            )
            .await?;
        let value: surrealdb::Value = response
            .take(0)
            .map_err(|error| integrity(&error.to_string()))?;
        let Value::Object(mut snapshot) = value.into_inner() else {
            return Err(integrity(
                "source erasure inventory snapshot is not an object",
            ));
        };
        let epoch = match snapshot.remove("epoch") {
            Some(Value::Strand(epoch)) => Some(epoch.0),
            Some(Value::None | Value::Null) | None => None,
            Some(_) => return Err(integrity("canonical epoch is not a string")),
        };
        let Some(Value::Array(results)) = snapshot.remove("tables") else {
            return Err(integrity("source erasure inventory is not an array"));
        };
        if results.len() != tables.len() {
            return Err(integrity("source erasure inventory table count changed"));
        }
        let mut rows = Vec::new();
        for (table, values) in tables.into_iter().zip(results.0) {
            let Value::Array(values) = values else {
                return Err(integrity("source erasure inventory is not an array"));
            };
            for value in values.0 {
                rows.push(native_inventory_row(&table, value)?);
            }
        }
        Ok((rows, epoch))
    }

    /// The lifecycle plan from the closure `RECALL_FINALIZE_CLOSURE` selects.
    /// Physical erasure, the embedded backend and scan mode read the whole
    /// space inventory. Indexed reads only referencing rows, and keeps its
    /// result only when the index state and the reference-guard revision are
    /// identical before its first read and after its last. A moved canonical
    /// epoch rejects preparation. Shadow runs both and keeps the scan plan.
    async fn prepare_lifecycle_plan(
        &self,
        space: &str,
        source: &RecordId,
        physical: bool,
    ) -> StorageResult<LifecyclePlan> {
        use crate::reference_targets::{closure_mode, ClosureMode};
        let mode = closure_mode();
        if mode == ClosureMode::Scan {
            crate::reference_targets::disable_once(&self.client).await;
        }
        if physical || mode == ClosureMode::Scan {
            return self
                .plan_rows_boxed(space, source, physical, false, None)
                .await;
        }
        if mode == ClosureMode::Shadow {
            let before =
                crate::reference_fence::reference_guard_revision(&self.client, space).await?;
            let scan = self
                .plan_rows_boxed(space, source, false, false, None)
                .await?;
            let started = std::time::Instant::now();
            let indexed = self
                .indexed_attempt_boxed(space, source, &mut IndexedInventory::default())
                .await;
            let moved = crate::reference_fence::reference_guard_revision(&self.client, space)
                .await?
                != before;
            match indexed {
                Ok(Some(_)) if moved => {
                    tracing::info!(space, "lifecycle shadow skipped: writes during comparison");
                }
                Ok(Some(indexed)) => {
                    compare_shadow_plans(space, &scan, &indexed, started.elapsed());
                }
                Ok(None) => tracing::info!(
                    space,
                    "lifecycle shadow skipped: index not current or writes during comparison"
                ),
                Err(error) if indexed_too_large(&error).is_some() => {
                    record_indexed_fallback(space, indexed_too_large(&error).unwrap_or_default());
                }
                Err(error) => {
                    SHADOW_FAILURES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    #[cfg(test)]
                    tests::shadow_tally::failure();
                    tracing::warn!(space, %error, "lifecycle shadow indexed closure failed");
                }
            }
            return Ok(scan);
        }
        let epoch = CanonicalRepository::new(self.client.clone())
            .epoch(space)
            .await?;
        Box::pin(self.indexed_or_scan(space, source, &epoch)).await
    }

    async fn check_lifecycle_epoch(&self, space: &str, epoch: &str) -> StorageResult<()> {
        if CanonicalRepository::new(self.client.clone())
            .observe_epoch(space)
            .await?
            .as_deref()
            != Some(epoch)
        {
            return Err(conflict("canonical_epoch_changed"));
        }
        Ok(())
    }

    async fn indexed_or_scan(
        &self,
        space: &str,
        source: &RecordId,
        epoch: &str,
    ) -> StorageResult<LifecyclePlan> {
        const MAX_ATTEMPTS: usize = 3;
        let mut inventory = IndexedInventory {
            expected_epoch: Some(epoch.to_owned()),
            ..IndexedInventory::default()
        };
        for attempt in 1..=MAX_ATTEMPTS {
            let result = self
                .indexed_attempt_boxed(space, source, &mut inventory)
                .await;
            // A failed attempt can report index churn or a different error
            // after its first epoch observation. Never turn staleness into a scan.
            self.check_lifecycle_epoch(space, epoch).await?;
            match result {
                Ok(Some(plan)) => return Ok(plan),
                // An unavailable index still permits the scan. Once a built
                // plan loses its inputs, exhaustion yields to the queue.
                Ok(None) if inventory.snapshot_moved && attempt == MAX_ATTEMPTS => {
                    tracing::info!(
                        space,
                        attempt,
                        "indexed closure inputs kept changing; yielding"
                    );
                    return Err(conflict("canonical_inputs_changed"));
                }
                Ok(None) => {}
                Err(crate::StorageError::Conflict(code))
                    if matches!(
                        code.as_str(),
                        "canonical_epoch_changed" | "canonical_inputs_changed"
                    ) =>
                {
                    return Err(crate::StorageError::Conflict(code));
                }
                // Both plans use the same decision ledger before reading inventory, and
                // scrub the same surviving rows.
                Err(error)
                    if matches!(
                        error.publication_refusal_code(),
                        Some(
                            DECISION_BASELINE_REQUIRED
                                | DECISION_SUPPORT_CHANGED
                                | SHARED_SEMANTIC_REFERENCE
                                | SOURCE_HAS_DEPENDENTS
                                | SUPPORT_FINGERPRINT_CHANGED
                        )
                    ) =>
                {
                    return Err(error)
                }
                Err(error) if indexed_too_large(&error).is_some() => {
                    record_indexed_fallback(space, indexed_too_large(&error).unwrap_or_default());
                    break;
                }
                Err(error) => {
                    tracing::warn!(space, %error, "lifecycle indexed closure failed; using scan");
                    break;
                }
            }
        }
        drop(inventory);
        let scan = self
            .plan_rows_boxed(space, source, false, false, None)
            .await?;
        self.check_lifecycle_epoch(space, epoch).await?;
        Ok(scan)
    }

    /// [`Self::prepare_lifecycle_plan_rows`] behind a plain function: the
    /// future is built in this small frame, not in every caller's async frame
    /// (an unoptimized build otherwise reserves room for it at each call site,
    /// which put a debug test thread over its 2 MiB stack).
    fn plan_rows_boxed<'a>(
        &'a self,
        space: &'a str,
        source: &'a RecordId,
        physical: bool,
        dry: bool,
        inventory: Option<&'a mut IndexedInventory>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = StorageResult<LifecyclePlan>> + Send + 'a>,
    > {
        Box::pin(self.prepare_lifecycle_plan_rows(space, source, physical, dry, inventory))
    }

    /// [`Self::indexed_plan_attempt`] behind a plain function (see
    /// [`Self::plan_rows_boxed`]).
    fn indexed_attempt_boxed<'a>(
        &'a self,
        space: &'a str,
        source: &'a RecordId,
        inventory: &'a mut IndexedInventory,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = StorageResult<Option<LifecyclePlan>>> + Send + 'a>,
    > {
        Box::pin(self.indexed_plan_attempt(space, source, inventory))
    }

    /// One indexed plan, kept only under an unchanged usable index state and
    /// reference-guard revision. Several reads replace the one-snapshot
    /// inventory: any payload write between them advances the guard revision,
    /// and any index change (rebuild, restore, new table, removal) moves the
    /// index state. `None` when the index is not current or anything moved.
    async fn indexed_plan_attempt(
        &self,
        space: &str,
        source: &RecordId,
        inventory: &mut IndexedInventory,
    ) -> StorageResult<Option<LifecyclePlan>> {
        let Some(index) = crate::reference_targets::ready(&self.client).await? else {
            return Ok(None);
        };
        let revision =
            crate::reference_fence::reference_guard_revision(&self.client, space).await?;
        let plan = self
            .plan_rows_boxed(space, source, false, false, Some(inventory))
            .await?;
        #[cfg(test)]
        if tests::MOVE_REFERENCE
            .try_with(|count| count.set(count.get() + 1))
            .is_ok()
        {
            self.client
                .query_bind_checked(
                    "fn::recall_reference_guard({space_id:$space}, false);",
                    crate::bindings! { "space" => space },
                )
                .await?;
        }
        if crate::reference_fence::reference_guard_revision(&self.client, space).await? != revision
            || crate::reference_targets::snapshot(&self.client).await? != index
        {
            inventory.snapshot_moved = true;
            return Ok(None);
        }
        Ok(Some(plan))
    }

    /// The rows of the whole inventory the indexed closure needs regardless of
    /// references: all source supports and operations, erased-completion
    /// events, and every row named by the invalidation, in one transaction.
    #[expect(
        clippy::too_many_lines,
        reason = "Keep complete indexed inventory loading and validation together."
    )]
    async fn indexed_base_inventory(
        &self,
        space: &str,
        invalidation: &crate::source_decision::SourceDecisionInvalidation,
        inventory: &mut IndexedInventory,
    ) -> StorageResult<(Vec<InventoryRow>, Option<String>)> {
        let cached = inventory
            .supports
            .take()
            .filter(|(epoch, _)| *epoch == invalidation.observed_epoch);
        let mut point_ids = Vec::new();
        for effect in &invalidation.effects {
            for record in effect.before.iter().chain(effect.after.iter()) {
                point_ids.push(crate::surreal::thing_from_record_id(&record.base().id));
            }
        }
        point_ids.extend(
            invalidation
                .extension_effects
                .iter()
                .map(|effect| effect.id.clone()),
        );
        point_ids.extend(
            invalidation
                .decision_keys
                .iter()
                .map(|key| Thing::from(("source_decision_receipt", key.as_str()))),
        );
        point_ids.extend(
            invalidation
                .receipt_keys
                .iter()
                .map(|key| Thing::from(("source_commit_receipt", key.as_str()))),
        );
        point_ids.extend(
            invalidation
                .outbox_ids
                .iter()
                .map(crate::surreal::thing_from_record_id),
        );
        let mut response = self
            .client
            .query_bind_checked(
                r"BEGIN TRANSACTION;
                LET $inventory_epoch = (SELECT VALUE epoch FROM $epoch_id)[0];
                LET $nonce = (SELECT VALUE support_nonce FROM ONLY canonical_epoch:['recall_source_support_index',1]);
                LET $reuse = $reuse_supports AND type::is::string($nonce) AND $nonce = $prior_nonce;
                LET $supports = IF $reuse THEN [] ELSE
                    (SELECT * FROM source_effect_support WHERE space_id = $space) END;
                LET $operations = (SELECT * FROM source_operation WHERE space_id = $space);
                LET $points = IF array::len($point_ids) = 0 THEN [] ELSE
                    (SELECT * FROM $point_ids WHERE space_id = $space) END;
                RETURN { epoch: $inventory_epoch, nonce: $nonce, reused: $reuse,
                         rows: array::concat($supports, $operations, $points) };
                COMMIT TRANSACTION;",
                crate::bindings! {
                    "space" => space,
                    "epoch_id" => control_thing("canonical_epoch", space),
                    "reuse_supports" => cached.is_some() && inventory.nonce.is_some(),
                    "prior_nonce" => inventory.nonce.take().unwrap_or_default(),
                    "point_ids" => Value::Array(point_ids.into_iter().map(Value::Thing).collect::<Vec<_>>().into()),
                },
            )
            .await?;
        let value: surrealdb::Value = response
            .take(0)
            .map_err(|error| integrity(&error.to_string()))?;
        let Value::Object(mut snapshot) = value.into_inner() else {
            return Err(integrity("indexed lifecycle inventory is not an object"));
        };
        let epoch = match snapshot.remove("epoch") {
            Some(Value::Strand(epoch)) => Some(epoch.0),
            Some(Value::None | Value::Null) | None => None,
            Some(_) => return Err(integrity("canonical epoch is not a string")),
        };
        let Some(Value::Array(values)) = snapshot.remove("rows") else {
            return Err(integrity("indexed lifecycle inventory is not an array"));
        };
        if epoch.as_deref() != Some(invalidation.observed_epoch.as_str()) {
            return Err(conflict("canonical_epoch_changed"));
        }
        self.check_lifecycle_epoch(space, &invalidation.observed_epoch)
            .await?;
        // The global support fence (046) also covers a move out of this space.
        inventory.nonce = match snapshot.remove("nonce") {
            Some(Value::Strand(value)) => Some(value.0),
            _ => None,
        };
        let mut rows = if snapshot.remove("reused") == Some(Value::Bool(true)) {
            let (_, rows) = cached.ok_or_else(|| integrity("missing indexed support snapshot"))?;
            tracing::info!(
                space,
                rows = rows.len(),
                "lifecycle support inventory reused"
            );
            #[cfg(test)]
            {
                inventory.reused += 1;
            }
            rows
        } else {
            Vec::new()
        };
        let mut present = rows
            .iter()
            .map(InventoryRow::physical_key)
            .collect::<BTreeSet<_>>();
        for value in values.0 {
            let row = native_row_from_value(value)?;
            if present.insert(row.physical_key()) {
                rows.push(row);
            }
        }
        // Erased-completion events have identities derived from operations.
        let completion_ids = rows
            .iter()
            .filter(|row| row.table == OPERATION_TABLE)
            .filter_map(|row| {
                let payload = row.value.get("payload")?.as_str()?;
                let operation: StoredOperation = decode_payload(payload).ok()?;
                Some(Value::Thing(crate::surreal::thing_from_record_id(
                    &RecordId::new(
                        TableName::SystemEvent,
                        Uuid::new_v5(
                            &Uuid::NAMESPACE_OID,
                            format!("{}:source.erased", operation.receipt.operation_id).as_bytes(),
                        ),
                    ),
                )))
            })
            .collect::<Vec<_>>();
        if !completion_ids.is_empty() {
            let mut response = self
                .client
                .query_bind_checked(
                    "SELECT * FROM $ids WHERE space_id = $space",
                    crate::bindings! {
                        "ids" => Value::Array(completion_ids.into()),
                        "space" => space,
                    },
                )
                .await?;
            let value: surrealdb::Value = response
                .take(0)
                .map_err(|error| integrity(&error.to_string()))?;
            if let Value::Array(values) = value.into_inner() {
                for value in values.0 {
                    let row = native_row_from_value(value)?;
                    if present.insert(row.physical_key()) {
                        rows.push(row);
                    }
                }
            }
        }
        Ok((rows, epoch))
    }

    /// Adds every row whose targets meet what the plan removes so far, then the
    /// owners of every managed asset any loaded row names, repeating for the
    /// owners' own assets until nothing new loads. Owners must be present
    /// before the pass that may select their asset's referencing row, or the
    /// shared-owner check would miss them. True when rows were added.
    #[expect(
        clippy::too_many_lines,
        reason = "Keep closure expansion and bounded dependency accounting together."
    )]
    async fn extend_indexed_rows(
        &self,
        space: &str,
        frontier: &mut IndexedFrontier,
        plan: &LifecyclePlan,
        rows: &mut Vec<InventoryRow>,
    ) -> StorageResult<bool> {
        let journal = self.client.erasure_journal()?;
        let key = journal.reference_key_bytes();
        let target_error = |_| integrity("private reference target normalization failed");
        let mut wanted = BTreeSet::new();
        for id in &plan.removed {
            wanted.insert(
                surrealdb::recall_reference_uuid_target(journal.identity(), space, key, id)
                    .map_err(target_error)?,
            );
        }
        for removed_key in &plan.removed_keys {
            wanted.insert(
                surrealdb::recall_reference_key_target(journal.identity(), space, key, removed_key)
                    .map_err(target_error)?,
            );
        }
        wanted.extend(plan.removed_identity_tokens.iter().cloned());
        let mut added = false;
        loop {
            for row in &rows[frontier.asset_rows..] {
                // Only selected rows' assets matter, and the closure reports their
                // malformed references itself; never fail a row it may skip.
                let Ok(assets) = managed_asset_references(&row.value) else {
                    continue;
                };
                for asset in assets {
                    let thing = crate::surreal::thing_from_record_id(&asset);
                    wanted.insert(
                        surrealdb::recall_reference_uuid_target(
                            journal.identity(),
                            space,
                            key,
                            &asset.id(),
                        )
                        .map_err(target_error)?,
                    );
                    for spelling in [asset.to_string(), normalized_native_key(&thing)] {
                        wanted.insert(
                            surrealdb::recall_reference_key_target(
                                journal.identity(),
                                space,
                                key,
                                &spelling,
                            )
                            .map_err(target_error)?,
                        );
                    }
                    wanted.insert(crate::reference_fence::reference_identity_token(
                        journal.identity(),
                        space,
                        key,
                        &thing,
                    )?);
                }
            }
            frontier.asset_rows = rows.len();
            let new_targets = std::mem::take(&mut wanted)
                .into_iter()
                .filter(|target| frontier.queried.insert(target.clone()))
                .collect::<Vec<_>>();
            let first = !frontier.incomplete_read;
            if new_targets.is_empty() && !first {
                return Ok(added);
            }
            if frontier.queried.len() > max_indexed_targets() {
                return Err(crate::StorageError::Conflict(format!(
                    "{INDEXED_TOO_LARGE}:{}",
                    frontier.queried.len()
                )));
            }
            frontier.incomplete_read = true;
            self.check_lifecycle_epoch(space, &plan.observed_epoch)
                .await?;
            let ids = crate::reference_targets::candidates(
                &self.client,
                &new_targets,
                first.then_some(space),
            )
            .await?
            .into_iter()
            .filter(|id| !physical_only_table(&id.tb))
            // Many targets name the same support or operation. The overlay
            // already owns these rows, including its intentional deletions.
            .filter(|id| {
                let key = (id.tb.clone(), normalized_native_key(id));
                !frontier.present.contains(&key) && !frontier.excluded.contains(&key)
            })
            .map(Value::Thing)
            .collect::<Vec<_>>();
            let mut loaded = false;
            if !ids.is_empty() {
                let mut response = self
                    .client
                    .query_bind_checked(
                        "SELECT * FROM $ids WHERE space_id = $space",
                        crate::bindings! {
                            "ids" => Value::Array(ids.into()),
                            "space" => space,
                        },
                    )
                    .await?;
                let value: surrealdb::Value = response
                    .take(0)
                    .map_err(|error| integrity(&error.to_string()))?;
                let Value::Array(values) = value.into_inner() else {
                    return Err(integrity("indexed lifecycle candidates are not an array"));
                };
                for value in values.0 {
                    let row = native_row_from_value(value)?;
                    let physical_key = row.physical_key();
                    if frontier.excluded.contains(&physical_key)
                        || !frontier.present.insert(physical_key)
                    {
                        continue;
                    }
                    rows.push(row);
                    loaded = true;
                }
            }
            added |= loaded;
            publication_progress();
            // New rows may name further assets whose owners must load first.
            if !loaded {
                return Ok(added);
            }
        }
    }

    /// The revision this source last published, as it stood before a
    /// retraction or an erasure reservation changed its head: the head's own
    /// published revision while active; the retracted head recorded by the
    /// retraction's inverse (or its predecessor fence) while retracted; the
    /// reservation's recorded head while erasing.
    async fn last_published_revision(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<Option<String>> {
        let Some(mut head) = self.head(space, source).await? else {
            return Ok(None);
        };
        if head.lifecycle == SourceVisibility::Erasing {
            let Some(release) = self
                .read_control::<ErasureRelease>(RELEASE_TABLE, &head.operation_id, space)
                .await?
            else {
                return Ok(None);
            };
            head = release.before;
        }
        match head.lifecycle {
            SourceVisibility::Active => Ok(head.published_revision),
            SourceVisibility::Retracted => {
                let Some(publication) = self.recorded_retraction_fence(space, &head).await? else {
                    return Ok(None);
                };
                let recorded = crate::source_retraction_inverse::load(
                    &self.client,
                    space,
                    &publication.operation_id,
                )
                .await?;
                Ok(match recorded.first().map(|stored| &stored.entry) {
                    Some(crate::source_retraction_inverse::InverseEntry::Header {
                        head, ..
                    }) => head.published_revision.clone(),
                    _ => Some(publication.revision_id),
                })
            }
            SourceVisibility::Erasing | SourceVisibility::Erased => Ok(None),
        }
    }

    /// The publication a retracted head's retraction withdrew, read from the
    /// retraction's own operation. Unlike `publication_before_retraction` it
    /// does not require that head to be current (an erasure reservation has
    /// replaced it with the Erasing head).
    async fn recorded_retraction_fence(
        &self,
        space: &str,
        retracted: &SourceHead,
    ) -> StorageResult<Option<PublicationFence>> {
        if retracted.lifecycle != SourceVisibility::Retracted {
            return Ok(None);
        }
        Ok(self
            .read_control::<StoredOperation>(OPERATION_TABLE, &retracted.operation_id, space)
            .await?
            .filter(|operation| {
                operation.receipt.state == OperationState::Retracted
                    && operation.receipt.source_id == retracted.source_id
            })
            .and_then(|operation| operation.predecessor_publication))
    }

    /// The own supports a recorded retraction of this source deleted (see
    /// [`crate::source_retraction_inverse`]), while the source is retracted or
    /// reserved for erasure after a retraction; empty otherwise.
    async fn retracted_own_supports(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<Vec<SourceEffectSupport>> {
        let Some(mut head) = self.head(space, source).await? else {
            return Ok(Vec::new());
        };
        if head.lifecycle == SourceVisibility::Erasing {
            let Some(release) = self
                .read_control::<ErasureRelease>(RELEASE_TABLE, &head.operation_id, space)
                .await?
            else {
                return Ok(Vec::new());
            };
            head = release.before;
        }
        let Some(publication) = self.recorded_retraction_fence(space, &head).await? else {
            return Ok(Vec::new());
        };
        Ok(
            crate::source_retraction_inverse::load(&self.client, space, &publication.operation_id)
                .await?
                .into_iter()
                .filter_map(|stored| match stored.entry {
                    crate::source_retraction_inverse::InverseEntry::OwnSupport { support } => {
                        Some(support)
                    }
                    _ => None,
                })
                .collect(),
        )
    }

    /// Release an erasure reservation whose purge the planner refused before
    /// anything was purged or fenced (R-A16): the reference guard is released,
    /// the journal intent withdrawn, then the head and prior operation return
    /// to their recorded pre-reservation state and the erasure operation ends
    /// FailedTerminal with the refusal code. Each step is safe to repeat: a
    /// crash between them leaves an Erasing head that recovery reserves, plans
    /// and releases again.
    #[allow(
        clippy::too_many_lines,
        reason = "The three ordered release steps on both backends stay together so their crash-safe order is visible."
    )]
    async fn release_refused_erasure(
        &self,
        space: &str,
        source: &RecordId,
        intent: &ErasureIntent,
        code: &str,
    ) -> StorageResult<()> {
        let head = self
            .head(space, source)
            .await?
            .filter(|head| head.lifecycle == SourceVisibility::Erasing)
            .ok_or_else(|| integrity("a refused erasure has no Erasing head"))?;
        let release = self
            .read_control::<ErasureRelease>(RELEASE_TABLE, &head.operation_id, space)
            .await?
            .ok_or_else(|| integrity("a refused erasure has no recorded release"))?;
        let mut operation = self
            .read_control::<StoredOperation>(OPERATION_TABLE, &head.operation_id, space)
            .await?
            .ok_or_else(|| integrity("a refused erasure has no operation"))?;
        let prior: StoredOperation = decode_payload(&release.prior_operation)?;
        let now = Utc::now();
        operation.receipt.state = OperationState::FailedTerminal;
        operation.receipt.error_code = Some(code.chars().take(96).collect());
        operation.receipt.completed_at = Some(now);
        let mut before = release.before.clone();
        before.updated_at = now;
        tracing::warn!(space, source = %source, code, "erasure refused after its reservation; released");
        // 1. The reference guard, so recovery never finds a reservation
        //    without its intent.
        if let Some(store) = self.client.embedded_store() {
            store
                .mutate(|tx| {
                    crate::reference_fence::release_reference_guard_tx(tx, space, &intent.intent_id)
                })
                .await?;
        } else {
            let mut bindings = crate::bindings! {};
            let mut sql = String::from("BEGIN TRANSACTION;\n");
            crate::reference_fence::append_release_reference_guard_sql(
                &mut sql,
                &mut bindings,
                space,
                &intent.intent_id,
            )?;
            sql.push_str("COMMIT TRANSACTION;");
            self.client
                .query_bind_checked(&sql, bindings)
                .await
                .map_err(publication_error)?;
        }
        // 2. The intent, so recovery never purges a source after its release.
        self.client
            .erasure_journal()?
            .release_unpersisted_intent(intent)?;
        // 3. The head, the prior operation and the refused operation.
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    let current: Option<SourceHead> =
                        read_control_tx(tx, HEAD_TABLE, &head_key(space, source), space)?;
                    if current.as_ref() != Some(&head) {
                        return Err(conflict("conflict_generation"));
                    }
                    write_control_tx(
                        tx,
                        HEAD_TABLE,
                        &head_key(space, source),
                        space,
                        source,
                        &before,
                    )?;
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &before.operation_id,
                        space,
                        source,
                        &prior,
                    )?;
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &head.operation_id,
                        space,
                        source,
                        &operation,
                    )?;
                    tx.hard_delete_extension_row(
                        RELEASE_TABLE,
                        &format!("{RELEASE_TABLE}:{}", head.operation_id),
                        space,
                    )?;
                    Ok(())
                })
                .await;
        }
        let bindings = crate::bindings! {
            "head" => control_thing(HEAD_TABLE, &head_key(space, source)),
            "old_head_payload" => encode_payload(&head)?,
            "head_record" => control_value(space, source, &before)?,
            "prior_operation" => control_thing(OPERATION_TABLE, &before.operation_id),
            "prior_record" => control_value(space, source, &prior)?,
            "operation" => control_thing(OPERATION_TABLE, &head.operation_id),
            "operation_record" => control_value(space, source, &operation)?,
            "release" => control_thing(RELEASE_TABLE, &head.operation_id),
        };
        self.client
            .query_bind_checked(
                "BEGIN TRANSACTION;\nIF (SELECT VALUE payload FROM ONLY $head) != $old_head_payload { THROW 'publication:conflict_generation'; };\nUPDATE $head CONTENT $head_record;\nUPDATE $prior_operation CONTENT $prior_record;\nUPDATE $operation CONTENT $operation_record;\nDELETE $release;\nCOMMIT TRANSACTION;",
                bindings,
            )
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    /// A source row the closure reached through a removed id. A source with its
    /// own head owns its lifecycle: it is a dependent. A headless row is a
    /// historical original kept for provenance (no head, identity, revision or
    /// operation of its own): it is selected when its original document link
    /// names a document this plan removes and no other source's publication
    /// manifest names it, and a dependent of those other sources otherwise.
    /// One that only mentions a removed id is skipped by retraction; erasure
    /// refuses naming it, since a surviving reference to an erased id fails
    /// the history authority (severing such links is a separate decision).
    fn classify_reached_source(
        source: &RecordId,
        row: &InventoryRow,
        head: Option<&str>,
        plan: &LifecyclePlan,
        rows: &[InventoryRow],
        physical: bool,
    ) -> StorageResult<ReachedSource> {
        let Some(id) = row.record_id.clone() else {
            return Ok(ReachedSource::Dependents(vec![row.reference_key()]));
        };
        if let Some(payload) = head {
            decode_payload::<SourceHead>(payload)?;
            return Ok(ReachedSource::Dependents(vec![id.to_string()]));
        }
        if !original_document_ids(&row.value)
            .iter()
            .any(|document| plan.removed.contains(document))
        {
            return Ok(if physical {
                ReachedSource::Dependents(vec![id.to_string()])
            } else {
                ReachedSource::Skip
            });
        }
        let named = BTreeSet::from([id.id()]);
        let owners = rows
            .iter()
            .filter(|candidate| candidate.table == "source_publication_manifest")
            .filter(|candidate| candidate.contains(&named))
            .filter_map(|manifest| manifest_owner(&manifest.value))
            .filter(|owner| *owner != source.to_string())
            .collect::<BTreeSet<_>>();
        if owners.is_empty() {
            Ok(ReachedSource::Select)
        } else {
            Ok(ReachedSource::Dependents(owners.into_iter().collect()))
        }
    }

    /// A plan with `dry` set: an erasure preflight (always a scan, like every
    /// physical plan).
    async fn prepare_lifecycle_plan_mode(
        &self,
        space: &str,
        source: &RecordId,
        physical: bool,
        dry: bool,
    ) -> StorageResult<LifecyclePlan> {
        self.plan_rows_boxed(space, source, physical, dry, None)
            .await
    }

    /// `dry`: an erasure preflight before any reservation or intent exists. The
    /// physical closure then has no recorded historical membership yet; it
    /// only decides whether other sources depend on this one, and writes
    /// nothing.
    #[allow(
        clippy::too_many_lines,
        reason = "The erasure plan derives canonical inverses, references, and dependent work from a single ordered observation; splitting its shared overlays risks changing deletion and survival precedence."
    )]
    async fn prepare_lifecycle_plan_rows(
        &self,
        space: &str,
        source: &RecordId,
        physical: bool,
        dry: bool,
        mut inventory: Option<&mut IndexedInventory>,
    ) -> StorageResult<LifecyclePlan> {
        let indexed = inventory.is_some();
        let historical_membership = if physical {
            let journal = self.client.erasure_journal()?;
            let intent = journal
                .intents()?
                .into_iter()
                .find(|intent| intent.space_id == space && intent.source_id == *source);
            match intent {
                Some(intent) => journal.reference_membership(&intent)?,
                None if dry => BTreeSet::new(),
                None => return Err(integrity("physical closure has no durable intent")),
            }
        } else {
            BTreeSet::new()
        };
        let queued = std::time::Instant::now();
        let _inventory_permit = LIFECYCLE_INVENTORY_GATE
            .acquire()
            .await
            .map_err(|_| integrity("lifecycle inventory gate closed"))?;
        tracing::info!(
            wait_ms = queued.elapsed().as_millis(),
            indexed,
            physical,
            "lifecycle inventory permit acquired"
        );
        let invalidation_started = std::time::Instant::now();
        let observed_epoch = CanonicalRepository::new(self.client.clone())
            .epoch(space)
            .await?;
        // The inventory permit can queue behind another finalization or erase.
        if inventory
            .as_ref()
            .and_then(|state| state.expected_epoch.as_ref())
            .is_some_and(|expected| expected != &observed_epoch)
        {
            return Err(conflict("canonical_epoch_changed"));
        }
        let invalidation =
            crate::source_decision::SourceDecisionRepository::new(self.client.clone())
                .invalidation(space, source)
                .await;
        if invalidation
            .as_ref()
            .is_err_and(|err| err.publication_refusal_code().is_some())
        {
            self.check_lifecycle_epoch(space, &observed_epoch).await?;
        }
        let invalidation = invalidation?;
        publication_progress();
        tracing::info!(
            space,
            elapsed_ms = invalidation_started.elapsed().as_millis(),
            "lifecycle invalidation loaded"
        );
        if invalidation.observed_epoch != observed_epoch {
            return Err(conflict("canonical_epoch_changed"));
        }
        let inventory_started = std::time::Instant::now();
        let (mut rows, inventory_epoch) = if let Some(snapshot) = inventory.as_deref_mut() {
            self.check_lifecycle_epoch(space, &observed_epoch).await?;
            Box::pin(self.indexed_base_inventory(space, &invalidation, snapshot)).await?
        } else {
            self.inventory_at(space, physical).await?
        };
        // The inventory is one snapshot; it must be the snapshot of the epoch
        // this plan observed, or a commit landed in between.
        if inventory_epoch.is_some_and(|epoch| epoch != observed_epoch) {
            return Err(conflict("canonical_epoch_changed"));
        }
        tracing::info!(
            space,
            rows = rows.len(),
            elapsed_ms = inventory_started.elapsed().as_millis(),
            indexed,
            "lifecycle inventory loaded"
        );
        publication_progress();
        // Rows the overlay below removes must never return through the index.
        let loaded_keys = if indexed {
            rows.iter()
                .map(InventoryRow::physical_key)
                .collect::<BTreeSet<_>>()
        } else {
            BTreeSet::new()
        };
        // Keep only what the original-inventory checks below read, not a
        // second copy of the whole space.
        let original_record_ids = if physical {
            rows.iter()
                .filter_map(|row| row.record_id.clone())
                .collect::<BTreeSet<_>>()
        } else {
            BTreeSet::new()
        };
        let original_support_rows = rows
            .iter()
            .filter(|row| row.table == "source_effect_support")
            .cloned()
            .collect::<Vec<_>>();
        let retained_completions = retained_erasure_completions(space, &rows)?;
        // Build the physical dependency closure over the surviving causal state,
        // not the invalidated decision output. Otherwise erasing source B could
        // delete source A's baseline merely because B temporarily superseded it.
        let mut invalidation_deletes = Vec::new();
        for effect in &invalidation.effects {
            let Some(record) = effect.after.as_ref().or(effect.before.as_ref()) else {
                return Err(integrity("empty lifecycle decision inverse"));
            };
            let id = &record.base().id;
            if let Some(position) = rows.iter().position(|row| {
                row.table == id.table().as_str() && row.record_id.as_ref() == Some(id)
            }) {
                match &effect.after {
                    Some(after) => {
                        rows[position].value = canonical_row_json(after)?;
                        rows[position].native_value = None;
                    }
                    None => {
                        rows.remove(position);
                    }
                }
            } else if let Some(after) = &effect.after {
                rows.push(InventoryRow {
                    table: id.table().as_str().into(),
                    key: id.to_string(),
                    native_id: Some(crate::surreal::thing_from_record_id(id)),
                    record_id: Some(id.clone()),
                    value: canonical_row_json(after)?,
                    native_value: None,
                });
            }
        }
        // A merge can rewrite declared native extension fields. Reconstruct
        // their surviving baseline before dependency closure, preserving Things
        // and native datetimes in the eventual inverse write.
        for effect in &invalidation.extension_effects {
            let key = normalized_native_key(&effect.id);
            let position = rows.iter().position(|row| {
                row.native_id.as_ref() == Some(&effect.id) || row.reference_key() == key
            });
            match (position, &effect.after) {
                (Some(position), Some(after)) => {
                    rows[position].value = inventory_json(after.clone());
                    rows[position].native_value = Some(after.clone());
                }
                (Some(position), None) => {
                    rows.remove(position);
                }
                (None, Some(after)) => rows.push(InventoryRow {
                    table: effect.id.tb.clone(),
                    key,
                    native_id: Some(effect.id.clone()),
                    record_id: None,
                    value: inventory_json(after.clone()),
                    native_value: Some(after.clone()),
                }),
                (None, None) => {}
            }
        }
        let decision_keys = invalidation
            .decision_keys
            .iter()
            .map(|key| format!("source_decision_receipt:{key}"))
            .collect::<BTreeSet<_>>();
        let receipt_keys = invalidation
            .receipt_keys
            .iter()
            .map(|key| format!("source_commit_receipt:{key}"))
            .collect::<BTreeSet<_>>();
        rows.retain(|row| {
            let invalid = decision_keys.contains(&row.key)
                || receipt_keys.contains(&row.key)
                || row
                    .record_id
                    .as_ref()
                    .is_some_and(|id| invalidation.outbox_ids.contains(id));
            if invalid {
                invalidation_deletes.push(row.clone());
            }
            !invalid
        });
        let mut supports: Vec<SourceEffectSupport> = rows
            .iter()
            .filter(|row| row.table == "source_effect_support")
            .map(|row| {
                row.value
                    .get("payload")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| integrity("source support missing payload"))
                    .and_then(decode_payload)
            })
            .collect::<StorageResult<_>>()?;
        if physical {
            // A retraction deleted this source's own supports and recorded them
            // in its inverse; erasure still owes every row they carried (an
            // imported row's lineage lives only in its support, not in its
            // provenance), so the closure starts from the recorded supports too.
            for support in self.retracted_own_supports(space, source).await? {
                if !supports.contains(&support) {
                    supports.push(support);
                }
            }
        }
        let mut refreshed_deletes = BTreeMap::new();
        for effect in &invalidation.effects {
            if let Some(before) = &effect.before {
                let fingerprint = before.fingerprint()?;
                for support in supports.iter().filter(|support| {
                    support.record_id == before.base().id
                        && support.record_fingerprint != fingerprint
                }) {
                    if invalidation
                        .restamps
                        .get(&support.record_id)
                        .is_some_and(|stamp| stamp.covers(support, &fingerprint))
                    {
                        continue;
                    }
                    if effect.after.is_some()
                        || invalidation.refreshed.get(&support.record_id) != Some(support)
                    {
                        return Err(conflict(SUPPORT_FINGERPRINT_CHANGED));
                    }
                    refreshed_deletes.insert(support.record_id.clone(), support.clone());
                }
            }
        }
        let mut plan = LifecyclePlan {
            observed_epoch,
            inverse_effects: invalidation.effects,
            extension_effects: invalidation.extension_effects,
            contact_survival: invalidation.contact_survival,
            invalidation_deletes,
            original_supports: supports.clone(),
            restamps: invalidation.restamps,
            refreshed_deletes,
            ..LifecyclePlan::default()
        };
        plan.removed.insert(source.id());
        let journal = self.client.erasure_journal()?;
        let identity_token = |identity: &Thing| {
            crate::reference_fence::reference_identity_token(
                journal.identity(),
                space,
                journal.reference_key_bytes(),
                identity,
            )
        };
        // Rows removed from the overlay still seed reverse dependencies and
        // permanent late-writer fences. Otherwise an artifact that names only
        // an invalidated output/event could outlive the erased source.
        for effect in &plan.inverse_effects {
            if effect.after.is_none() {
                if let Some(before) = &effect.before {
                    plan.removed.insert(before.base().id.id());
                    plan.removed_identity_tokens.insert(identity_token(
                        &crate::surreal::thing_from_record_id(&before.base().id),
                    )?);
                }
            }
        }
        for effect in &plan.extension_effects {
            if effect.after.is_none() {
                plan.removed_keys.insert(normalized_native_key(&effect.id));
                plan.removed_identity_tokens
                    .insert(identity_token(&effect.id)?);
            }
        }
        for row in &plan.invalidation_deletes {
            plan.removed_keys.insert(row.reference_key());
            plan.removed_identity_tokens
                .insert(identity_token(&row.physical_identity()?)?);
            if let Some(id) = &row.record_id {
                plan.removed.insert(id.id());
            }
            if let Some(id) = uuid_from_key(&row.key) {
                plan.removed.insert(id);
            }
        }
        let removed_inverse_ids = plan
            .inverse_effects
            .iter()
            .filter(|effect| effect.after.is_none())
            .filter_map(|effect| {
                effect
                    .before
                    .as_ref()
                    .map(|record| record.base().id.clone())
            })
            .collect::<BTreeSet<_>>();
        let mut inverse_survivors = BTreeSet::new();
        for record in plan
            .inverse_effects
            .iter()
            .filter_map(|effect| effect.after.as_ref())
        {
            if !contains_reference(&canonical_row_json(record)?, &BTreeSet::from([source.id()])) {
                inverse_survivors.insert(record.base().id.clone());
            }
        }
        // The erased source's own supports all go with it; imported ones only
        // need a resolvable lineage: a revision the source last published. That
        // publication is judged as it stood before the request (an erasure's
        // reservation has already moved the head to Erasing; a retraction has
        // withdrawn it), not by the head the request itself wrote (R-A16).
        if supports
            .iter()
            .any(|support| support.source_id == *source && support.historical_unknown.is_some())
            && self.last_published_revision(space, source).await?.is_none()
        {
            return Err(conflict("source_erasure_historical_baseline_unresolved"));
        }
        let archives = if physical {
            operational_archive::open_registered(&self.client).await?
        } else {
            Vec::new()
        };
        let mut selected = BTreeSet::new();
        let mut shared: BTreeMap<_, _> = invalidation
            .retained_vocabulary
            .iter()
            .map(|id| (id.id(), id.clone()))
            .collect();
        // A large replacement can have thousands of dependants. Group once,
        // preserving every support and its original order within each record.
        let mut by_record = BTreeMap::new();
        for support in &supports {
            by_record
                .entry(&support.record_id)
                .or_insert_with(Vec::new)
                .push(support);
        }
        for support in supports
            .iter()
            .filter(|support| support.source_id == *source)
        {
            // A derived output requires every input even when its support ledger
            // contains several sources. Its causal inverse already deleted it
            // from the overlay; surviving support cannot resurrect that output.
            if removed_inverse_ids.contains(&support.record_id) {
                continue;
            }
            // Pre-existing operational rows also receive support on publication.
            // Their independent flag cannot make immutable source-owned payload
            // (for example an artifact's publication fence) a shared graph fact.
            if is_shared_graph_table(support.record_id.table().as_str())
                && (invalidation
                    .retained_vocabulary
                    .contains(&support.record_id)
                    || inverse_survivors.contains(&support.record_id)
                    || support.independent
                    || by_record[&support.record_id]
                        .iter()
                        .any(|other| other.source_id != *source))
            {
                shared.insert(support.record_id.id(), support.record_id.clone());
            } else {
                plan.removed.insert(support.record_id.id());
            }
        }
        let replacement = REPLACEMENT_SCAN.try_with(|_| ()).is_ok();
        let preparing = std::time::Instant::now();
        let mut positions = std::collections::HashMap::new();
        let references = if physical || indexed || !reference_memo_enabled() {
            None
        } else {
            let possible_keys = rows
                .iter()
                .chain(&plan.invalidation_deletes)
                .map(InventoryRow::reference_key)
                .chain(
                    plan.extension_effects
                        .iter()
                        .map(|effect| normalized_native_key(&effect.id)),
                )
                .collect::<PossibleKeys>();
            Some(RowReferenceMemo::prepared(&rows, possible_keys))
        };
        let mut references_removed = |index: usize, row: &InventoryRow, plan: &LifecyclePlan| {
            let journal = self.client.erasure_journal()?;
            if indexed && replacement {
                return REPLACEMENT_SCAN.with(|cache| {
                    cache.borrow_mut().references_removed(
                        &mut positions,
                        index,
                        row,
                        journal,
                        space,
                        plan,
                    )
                });
            }
            match &references {
                Some(memo) => memo.references_removed(index, row, journal, space, plan),
                None => Ok(row.contains(&plan.removed)
                    || row.contains_key_reference(
                        journal,
                        space,
                        &plan.removed_keys,
                        &plan.removed_identity_tokens,
                    )?),
            }
        };
        let preparation_ms = preparing.elapsed().as_millis();
        let closure_started = std::time::Instant::now();
        let mut passes = 0usize;
        let mut reverse_time = std::time::Duration::ZERO;
        let mut owner_time = std::time::Duration::ZERO;
        let mut filter_time = std::time::Duration::ZERO;
        let mut candidate_time = std::time::Duration::ZERO;
        let mut reference_time = std::time::Duration::ZERO;
        let mut classification_time = std::time::Duration::ZERO;
        let mut owner_index = std::collections::HashMap::<Uuid, Vec<usize>>::new();
        let mut owners_indexed = 0;
        let mut inspected = 0;
        let mut candidates = Vec::new();
        let mut pending_tombstones = BTreeMap::new();
        // Other sources the closure reaches are classified once their pass
        // completes: a source with its own head is a dependent and the request
        // is refused naming every one; a headless historical original is
        // selected or skipped (see classify_reached_source).
        let mut dependents = BTreeSet::new();
        let mut reached_sources = Vec::new();
        let mut skipped_sources = BTreeSet::new();
        let mut frontier = indexed.then(|| {
            let present = rows
                .iter()
                .map(InventoryRow::physical_key)
                .collect::<BTreeSet<_>>();
            IndexedFrontier {
                excluded: loaded_keys
                    .difference(&present)
                    .cloned()
                    .chain(
                        plan.invalidation_deletes
                            .iter()
                            .map(InventoryRow::physical_key),
                    )
                    .collect(),
                present,
                ..IndexedFrontier::default()
            }
        });
        let frontier_time = closure_started.elapsed();
        // IDs belonging to a source are discovered to a fixed point. This includes
        // reverse refs from hot/cold work, revisions, views, and dynamic vectors.
        loop {
            // The indexed closure reads exactly the rows that reference what is
            // removed so far, and the owners of their managed assets.
            passes += 1;
            let reverse_started = std::time::Instant::now();
            let fetched = match frontier.as_mut() {
                Some(frontier) => {
                    self.check_lifecycle_epoch(space, &plan.observed_epoch)
                        .await?;
                    let added =
                        Box::pin(self.extend_indexed_rows(space, frontier, &plan, &mut rows))
                            .await?;
                    self.check_lifecycle_epoch(space, &plan.observed_epoch)
                        .await?;
                    added
                }
                None => false,
            };
            reverse_time += reverse_started.elapsed();
            publication_progress();
            let filtering = std::time::Instant::now();
            let mut changed = false;
            // The frontier only appends rows. Filter the space-wide support
            // and operation inventory once, then examine just the candidates.
            for (index, row) in rows.iter().enumerate().skip(inspected) {
                if row.table != "source_effect_support"
                    && row.table != crate::source_retraction_inverse::INVERSE_TABLE
                    && !retained_control_table(&row.table)
                    && !retained_completions.contains(&row.physical_key())
                {
                    candidates.push(index);
                }
            }
            inspected = rows.len();
            filter_time += filtering.elapsed();
            let examining = std::time::Instant::now();
            for (position, &index) in candidates.iter().enumerate() {
                if position % 128 == 0 {
                    publication_progress();
                }
                let row = &rows[index];
                if selected.contains(&row.physical_key()) {
                    continue;
                }
                let own_id = row.record_id.as_ref().map(RecordId::id);
                let follows_endpoint =
                    row.table == "rel" && rel_follows_removed_endpoint(&row.value, &plan.removed);
                if !follows_endpoint && own_id.is_some_and(|id| shared.contains_key(&id)) {
                    continue;
                }
                let checking = std::time::Instant::now();
                let references_removed_row = references_removed(index, row, &plan)?;
                reference_time += checking.elapsed();
                if !references_removed_row
                    && (!physical
                        || !row.intersects_membership(
                            self.client.erasure_journal()?,
                            space,
                            &historical_membership,
                        )?)
                {
                    continue;
                }
                if row.table == "space_config" || row.table == "cost_ledger_daily" {
                    return Err(conflict(
                        "source_erasure_requires_shared_aggregate_reconciliation",
                    ));
                }
                // A second source owns its own lifecycle. A provenance-bearing
                // source cannot be destroyed through an unrelated source request;
                // classified after this pass.
                if row.table == "source" && own_id != Some(source.id()) {
                    if !skipped_sources.contains(&row.physical_key()) {
                        reached_sources.push(index);
                    }
                    continue;
                }
                if follows_endpoint {
                    if let Some(id) = own_id {
                        shared.remove(&id);
                    }
                } else if is_shared_graph_table(&row.table) {
                    let Some(id) = row.record_id.as_ref() else {
                        return Err(integrity("canonical graph row missing typed identity"));
                    };
                    let row_support = by_record.get(id).map(Vec::as_slice).unwrap_or_default();
                    if row_support
                        .iter()
                        .any(|support| support.independent || support.source_id != *source)
                    {
                        shared.insert(id.id(), id.clone());
                        continue;
                    }
                    // Historical mixed provenance without a ledger cannot prove
                    // which aliases/text belong to an independent baseline.
                    if row_support.is_empty() && has_other_source(&row.value, source) {
                        // A work run can span sources. A retired foreign row
                        // must not extend the frontier through its own ID.
                        // Check all other paths against the *settled* closure.
                        if !physical && row.is_deleted() {
                            pending_tombstones
                                .entry(index)
                                .or_insert_with(|| id.clone());
                            continue;
                        }
                        if physical || id.table() != TableName::Freshness {
                            // Log only fixed graph fields at the actual post-inverse
                            // refusal. Other keys may contain user-provided text.
                            let reached = |field: &str| {
                                row.value.get(field).is_some_and(|value| {
                                    contains_reference(value, &plan.removed)
                                        || contains_key_reference(value, &plan.removed_keys)
                                })
                            };
                            tracing::warn!(
                                parent: None,
                                table = %row.table,
                                indexed,
                                physical,
                                tombstone = row.value.get("deleted_at").is_some_and(|v| !v.is_null()),
                                inverse_touched = plan.inverse_effects.iter().any(|effect| {
                                    effect.after.as_ref().is_some_and(|after| after.base().id == *id)
                                }),
                                via_subjects = reached("subjects"),
                                via_provenance = reached("provenance"),
                                via_evidence = reached("evidence"),
                                via_subject_entity = reached("subject_entity"),
                                via_object_entity = reached("object_entity"),
                                via_participants = reached("participants"),
                                via_endpoint = reached("in") || reached("out"),
                                own_supports = row_support.len(),
                                reason = UNRESOLVED_SHARED_SUPPORT,
                                "Shared graph row has no source support receipt"
                            );
                            return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
                        }
                        // A projection can inherit several sources without
                        // owning any graph fact. Follow its reverse dependants
                        // normally. Only replacement may discharge this check.
                        plan.invalidated_freshness.insert(id.clone());
                    }
                }
                selected.insert(row.physical_key());
                changed |= plan.removed_keys.insert(row.reference_key());
                changed |= plan
                    .removed_identity_tokens
                    .insert(identity_token(&row.physical_identity()?)?);
                if let Some(id) = own_id {
                    changed |= plan.removed.insert(id);
                }
                // Internal control UUIDs share the core incarnation fence. An
                // arbitrary extension key that merely looks like a UUID must
                // retain its native type and table in the exact-reference path.
                if crate::canonical_extension::validate_extension_table(&row.table).is_err() {
                    if let Some(id) = uuid_from_key(&row.key) {
                        changed |= plan.removed.insert(id);
                    }
                }
                // Managed assets are forward links from source documents. Only
                // assets without an unaffected owner can be physically removed.
                for asset in managed_asset_references(&row.value)? {
                    let started = std::time::Instant::now();
                    // Even support payloads can name an asset. Parse once per
                    // indexed inventory row rather than once per asset, and
                    // preserve row order and the live selection checks below.
                    if indexed {
                        for (position, owner) in rows.iter().enumerate().skip(owners_indexed) {
                            if retained_control_table(&owner.table) {
                                continue;
                            }
                            let mut ids = BTreeSet::new();
                            collect_reference_ids(&owner.value, &mut ids);
                            for id in ids {
                                owner_index.entry(id).or_default().push(position);
                            }
                        }
                        owners_indexed = rows.len();
                    }
                    let asset_tokens = BTreeSet::from([asset.id()]);
                    let mut shared_owner = false;
                    let owners: Box<dyn Iterator<Item = usize> + '_> = if indexed {
                        Box::new(owner_index.get(&asset.id()).into_iter().flatten().copied())
                    } else {
                        Box::new(0..rows.len())
                    };
                    for owner_index in owners {
                        let owner = &rows[owner_index];
                        if owner.physical_key() != row.physical_key()
                            && !selected.contains(&owner.physical_key())
                            && owner.record_id.as_ref() != Some(&asset)
                            && !RETAINED_CONTROL_TABLES.contains(&owner.table.as_str())
                            && references.as_ref().map_or_else(
                                || owner.contains(&asset_tokens),
                                |memo| memo.contains_id(owner_index, owner, asset.id()),
                            )
                            && !references_removed(owner_index, owner, &plan)?
                        {
                            shared_owner = true;
                            break;
                        }
                    }
                    owner_time += started.elapsed();
                    if !shared_owner {
                        plan.media_assets.insert(asset.clone());
                        changed |= plan.removed.insert(asset.id());
                    }
                }
            }
            candidate_time += examining.elapsed();
            publication_progress();
            let classifying = std::time::Instant::now();
            let keys: Vec<_> = reached_sources
                .iter()
                .filter_map(|&index| rows[index].record_id.as_ref())
                .map(|id| head_key(space, id))
                .collect();
            let mut heads = self
                .read_control_payloads_fresh(HEAD_TABLE, space, &keys)
                .await?
                .into_iter();
            for index in std::mem::take(&mut reached_sources) {
                let row = &rows[index];
                let head = if row.record_id.is_some() {
                    heads
                        .next()
                        .ok_or_else(|| integrity("missing source head lookup result"))?
                } else {
                    None
                };
                match Self::classify_reached_source(
                    source,
                    row,
                    head.as_deref(),
                    &plan,
                    &rows,
                    physical,
                )? {
                    ReachedSource::Dependents(ids) => dependents.extend(ids),
                    ReachedSource::Skip => {
                        skipped_sources.insert(row.physical_key());
                    }
                    ReachedSource::Select => {
                        selected.insert(row.physical_key());
                        plan.removed_keys.insert(row.reference_key());
                        plan.removed_identity_tokens
                            .insert(identity_token(&row.physical_identity()?)?);
                        if let Some(id) = row.record_id.as_ref() {
                            plan.removed.insert(id.id());
                        }
                        changed = true;
                    }
                }
            }
            if !dependents.is_empty() {
                return Err(crate::StorageError::SourceHasDependents(
                    dependents.into_iter().collect(),
                ));
            }
            // Both inventories participate in the same fixed point. An archived
            // run selected from a source can select a native document on the next
            // iteration; a native inverse can likewise select archived artifacts.
            if physical {
                changed |= operational_archive::extend_selection(
                    &archives,
                    journal,
                    space,
                    &historical_membership,
                    &mut plan,
                )?;
            }
            classification_time += classifying.elapsed();
            if !changed && !fetched {
                break;
            }
        }
        for (index, id) in pending_tombstones {
            let row = &rows[index];
            let Some(masked) = row.without_foreign_run_links(source) else {
                return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
            };
            // Bypass the reference memo: it describes the original image.
            if masked.references_erased_identity(journal, space, &plan, &historical_membership)? {
                return Err(conflict(UNRESOLVED_SHARED_SUPPORT));
            }
            plan.retained_run_tombstones.insert(id);
        }
        let elapsed = closure_started.elapsed();
        // Exclusive timings: reference checks and asset owners are nested
        // in candidate traversal. The rest includes selection and key work.
        let selection_time = candidate_time.saturating_sub(reference_time + owner_time);
        tracing::info!(
            space,
            selected = selected.len(),
            shared = shared.len(),
            inventory_rows = rows.len(),
            candidates = candidates.len(),
            passes,
            indexed,
            preparation_ms,
            frontier_ms = frontier_time.as_millis(),
            reverse_ms = reverse_time.as_millis(),
            candidate_filter_ms = filter_time.as_millis(),
            reference_check_ms = reference_time.as_millis(),
            selection_ms = selection_time.as_millis(),
            asset_owner_ms = owner_time.as_millis(),
            classification_ms = classification_time.as_millis(),
            elapsed_ms = elapsed.as_millis(),
            "lifecycle closure settled"
        );
        if replacement {
            if indexed {
                REPLACEMENT_SCAN.with(|cache| {
                    let cache = cache.borrow();
                    tracing::info!(
                        space,
                        parsed = cache.rows.len(),
                        reused = cache.reused,
                        "indexed publication references"
                    );
                });
            }
            #[cfg(test)]
            if let Some(write) = tests::DURING_CLOSURE
                .try_with(std::cell::RefCell::take)
                .ok()
                .flatten()
            {
                Box::pin(self.accept(write)).await?;
            }
            self.check_lifecycle_epoch(space, &plan.observed_epoch)
                .await?;
        }
        let shared_started = std::time::Instant::now();
        let mut shared_rows =
            Box::pin(self.publication_rows(space, shared.values().cloned().collect())).await?;
        for id in shared.values() {
            let original = shared_rows
                .remove(id)
                .ok_or_else(|| integrity("shared support points to missing canonical row"))?;
            let fingerprint = original.fingerprint()?;
            if by_record.get(id).is_some_and(|entries| {
                entries.iter().any(|support| {
                    support.record_fingerprint != fingerprint
                        && !plan
                            .restamps
                            .get(id)
                            .is_some_and(|stamp| stamp.covers(support, &fingerprint))
                })
            }) {
                return Err(conflict(SUPPORT_FINGERPRINT_CHANGED));
            }
            let mut record = if let Some(effect) = plan.inverse_effects.iter().find(|effect| {
                effect
                    .after
                    .as_ref()
                    .is_some_and(|record| record.base().id == *id)
            }) {
                effect
                    .after
                    .clone()
                    .ok_or_else(|| integrity("missing decision inverse row"))?
            } else {
                original.clone()
            };
            if scrub_source_lineage(&mut record, &plan.removed)? {
                if !physical {
                    plan.inverse
                        .push(crate::source_retraction_inverse::InverseEntry::SharedRow {
                            before: original.clone(),
                            after_fingerprint: record.fingerprint()?,
                        });
                }
                plan.replacements.push(record);
            }
        }
        tracing::info!(
            space,
            replacements = plan.replacements.len(),
            elapsed_ms = shared_started.elapsed().as_millis(),
            "lifecycle shared rows reloaded"
        );
        if physical {
            validate_source_pair_sanitization(&rows, &plan, &selected)?;
        }
        let mut retired_support_keys = BTreeSet::new();
        for support in &supports {
            if support.source_id == *source || removed_inverse_ids.contains(&support.record_id) {
                continue;
            }
            let replacement = plan
                .replacements
                .iter()
                .find(|row| row.base().id == support.record_id)
                .or_else(|| {
                    plan.inverse_effects
                        .iter()
                        .filter_map(|effect| effect.after.as_ref())
                        .find(|row| row.base().id == support.record_id)
                });
            if let Some(replacement) = replacement {
                if !physical {
                    plan.inverse.push(
                        crate::source_retraction_inverse::InverseEntry::OtherSupport {
                            before: support.clone(),
                        },
                    );
                }
                let mut support = support.clone();
                // A rewritten row's other historical supports are retired with
                // the rewrite, never refreshed in place (that fails their proof).
                if support.historical_unknown.is_some() {
                    use crate::canonical_commit::HistoricalRetirement;
                    match crate::canonical_commit::classify_historical_support(
                        &self.client,
                        &support,
                    )
                    .await?
                    {
                        HistoricalRetirement::Convert => {
                            crate::canonical_commit::retire_historical_ownership(&mut support);
                        }
                        HistoricalRetirement::Delete => {
                            let (table, key) = crate::canonical_commit::support_control(&support);
                            if let Some(bare) = key.strip_prefix(&format!("{table}:")) {
                                retired_support_keys.insert(bare.to_owned());
                            }
                            retired_support_keys.insert(key);
                            continue;
                        }
                        HistoricalRetirement::Unresolved => {
                            return Err(conflict("source_erasure_historical_lineage_unresolved"));
                        }
                    }
                }
                support.record_fingerprint = replacement.fingerprint()?;
                plan.support_updates.push(support);
            }
        }
        // An erasure removes every recorded retraction inverse that names this
        // source or copies anything it removes, whole: a restore never applies
        // part of one. Only a physical inventory loads these rows.
        let mut erased_inverses = BTreeSet::new();
        for row in rows
            .iter()
            .filter(|row| row.table == crate::source_retraction_inverse::INVERSE_TABLE)
        {
            let copied = row
                .value
                .get("payload")
                .and_then(serde_json::Value::as_str)
                .and_then(|payload| serde_json::from_str::<serde_json::Value>(payload).ok());
            if row.contains(&BTreeSet::from([source.id()]))
                || copied.is_none_or(|copied| contains_reference(&copied, &plan.removed))
            {
                if let Some(publication) = row
                    .value
                    .get("operation_id")
                    .and_then(serde_json::Value::as_str)
                {
                    erased_inverses.insert(publication.to_owned());
                }
            }
        }
        for row in rows {
            if row.table == crate::source_retraction_inverse::INVERSE_TABLE {
                if physical
                    && row
                        .value
                        .get("operation_id")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|publication| erased_inverses.contains(publication))
                {
                    plan.deletes.push(row);
                }
            } else if row.table == "source_effect_support"
                && (row
                    .value
                    .get("source_id")
                    .and_then(serde_json::Value::as_str)
                    == Some(source.to_string().as_str())
                    || retired_support_keys.contains(&row.key))
            {
                plan.support_deletes.push(row);
            } else if selected.contains(&row.physical_key()) {
                if physical {
                    plan.deletes.push(row);
                } else if is_shared_graph_table(&row.table) {
                    if let Some(id) = &row.record_id {
                        if plan.invalidated_freshness.contains(id) {
                            continue;
                        }
                        if let Some(mut record) =
                            CanonicalRecord::load(&self.client, space, id).await?
                        {
                            let before = record.clone();
                            record.base_mut().deleted_at = Some(Utc::now());
                            record.base_mut().updated_at = Utc::now();
                            plan.inverse.push(
                                crate::source_retraction_inverse::InverseEntry::ExclusiveRow {
                                    before,
                                    after_fingerprint: record.fingerprint()?,
                                },
                            );
                            plan.replacements.push(record);
                        }
                    }
                }
            }
        }
        // A physically removed canonical row cannot retain support from any
        // source. Independent mutations also create source-bearing audit rows:
        // dependency closure removes those directly, without a decision inverse.
        // The independent fact can survive while its payload-bearing audit and
        // every support identity naming that audit must physically disappear.
        // Retraction keeps ordinary payload rows, so only actual inverse deletes
        // contribute in that case.
        if !physical {
            use crate::source_retraction_inverse::InverseEntry;
            for support in supports
                .iter()
                .filter(|support| support.source_id == *source)
            {
                plan.inverse.push(InverseEntry::OwnSupport {
                    support: support.clone(),
                });
            }
            for effect in &plan.inverse_effects {
                plan.inverse.push(InverseEntry::Effect {
                    effect: effect.clone(),
                });
            }
            for effect in &plan.extension_effects {
                plan.inverse.push(InverseEntry::Extension {
                    effect: effect.clone(),
                });
            }
            for row in plan
                .invalidation_deletes
                .iter()
                .filter(|row| row.record_id.is_none())
            {
                plan.inverse.push(InverseEntry::InvalidatedRow {
                    table: row.table.clone(),
                    key: row.key.clone(),
                    value: row.value.clone(),
                    native_id: row.native_id.clone(),
                    native: row.native_value.clone(),
                });
            }
        }
        let mut deleted_support_records = removed_inverse_ids
            .into_iter()
            .chain(
                plan.deletes
                    .iter()
                    .filter(|_| physical)
                    .filter_map(|row| row.record_id.clone()),
            )
            .map(|id| id.to_string())
            .collect::<BTreeSet<_>>();
        if physical && !historical_membership.is_empty() {
            // A prior purge may have committed the payload delete and then failed
            // native closure because another source's support was left behind.
            // Replay must use the original durable *record identity*, even when
            // that record is now absent. A stale receipt pointer alone does not
            // justify deleting support for an independently surviving fact.
            for support in &supports {
                let token =
                    identity_token(&crate::surreal::thing_from_record_id(&support.record_id))?;
                if historical_membership.contains(&token) {
                    let record = support.record_id.to_string();
                    if !deleted_support_records.contains(&record)
                        && original_record_ids.contains(&support.record_id)
                    {
                        // Deleted-identity membership is distinct from historical
                        // version commitments. Never discard a retained fact's
                        // support if those authorities disagree with inventory.
                        return Err(conflict("source_erasure_membership_names_surviving_record"));
                    }
                    deleted_support_records.insert(record);
                }
            }
        }
        // Inverse preparation removed rows from the overlay. Read support from
        // the original inventory so inverse, closure and replay are covered.
        for row in &original_support_rows {
            if row
                .value
                .get("record_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|id| deleted_support_records.contains(id))
                && !plan
                    .support_deletes
                    .iter()
                    .any(|other| other.physical_key() == row.physical_key())
            {
                plan.support_deletes.push(row.clone());
            }
        }
        if let Some(snapshot) = inventory {
            snapshot.supports = Some((plan.observed_epoch.clone(), original_support_rows));
        }
        if physical && !historical_membership.is_empty() {
            // Historical active membership was admitted before the original
            // purge. A restored independent survivor must not retain one of
            // those exact references; never ignore this disagreement at Ready.
            for record in plan
                .inverse_effects
                .iter()
                .filter_map(|effect| effect.after.as_ref())
                .chain(plan.replacements.iter())
            {
                let row = InventoryRow {
                    table: record.base().id.table().as_str().into(),
                    key: record.base().id.to_string(),
                    native_id: Some(crate::surreal::thing_from_record_id(&record.base().id)),
                    record_id: Some(record.base().id.clone()),
                    value: canonical_row_json(record)?,
                    native_value: None,
                };
                if row.intersects_membership(
                    self.client.erasure_journal()?,
                    space,
                    &historical_membership,
                )? {
                    return Err(conflict(
                        "source_erasure_survivor_references_erased_identity",
                    ));
                }
            }
        }
        plan.event_records = plan
            .replacements
            .iter()
            .map(|record| record.base().id.clone())
            .chain(plan.inverse_effects.iter().filter_map(|effect| {
                effect
                    .after
                    .as_ref()
                    .or(effect.before.as_ref())
                    .map(|record| record.base().id.clone())
            }))
            .chain(plan.deletes.iter().filter_map(|row| row.record_id.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(plan)
    }

    #[allow(
        clippy::too_many_lines,
        reason = "This proof phase joins surviving source supports with the lifecycle inverse under its captured epoch; keep the dependent reads and final checks together."
    )]
    async fn prepare_lifecycle_support_continuations(
        &self,
        space: &str,
        source: &RecordId,
        lifecycle_commit_id: &str,
        plan: &mut LifecyclePlan,
        physical: bool,
    ) -> StorageResult<()> {
        let deleted_records = plan
            .deletes
            .iter()
            .filter(|_| physical)
            .filter_map(|row| row.record_id.clone())
            .chain(plan.inverse_effects.iter().filter_map(|effect| {
                effect
                    .after
                    .is_none()
                    .then(|| effect.before.as_ref().map(|row| row.base().id.clone()))
                    .flatten()
            }))
            .collect::<BTreeSet<_>>();
        let deleted_receipts = plan
            .invalidation_deletes
            .iter()
            .chain(plan.deletes.iter().filter(|_| physical))
            .filter(|row| row.table == "source_commit_receipt")
            .map(|row| {
                row.reference_key()
                    .strip_prefix("source_commit_receipt:")
                    .map(str::to_owned)
                    .ok_or_else(|| integrity("invalid lifecycle receipt identity"))
            })
            .collect::<StorageResult<BTreeSet<_>>>()?;
        // Coalesce the actual final rows in transaction write order. Replacing
        // a row after an inverse must not certify the superseded intermediate.
        let mut surviving_records = plan
            .inverse_effects
            .iter()
            .filter_map(|effect| effect.after.clone())
            .chain(plan.replacements.iter().cloned())
            .map(|row| (row.base().id.clone(), row))
            .collect::<BTreeMap<_, _>>();
        let tombstones = surviving_records
            .values()
            .filter(|row| row.base().is_deleted())
            .map(|row| row.base().id.clone())
            .collect::<BTreeSet<_>>();
        surviving_records.retain(|id, _| !deleted_records.contains(id) && !tombstones.contains(id));
        // An invalidated transaction can leave identical domain bytes. Its
        // support pointer still needs repair before that receipt disappears.
        let mut unknown_updates = Vec::new();
        for support in &plan.original_supports {
            if support.source_id == *source
                || deleted_records.contains(&support.record_id)
                || tombstones.contains(&support.record_id)
                || surviving_records.contains_key(&support.record_id)
                || !support
                    .last_commit_id
                    .as_ref()
                    .is_some_and(|commit| deleted_receipts.contains(&stable_key(&[space, commit])))
            {
                continue;
            }
            let record = CanonicalRecord::load(&self.client, space, &support.record_id)
                .await?
                .ok_or_else(|| integrity("surviving support points to missing canonical row"))?;
            let fingerprint = record.fingerprint()?;
            if fingerprint != support.record_fingerprint
                && !plan
                    .restamps
                    .get(&support.record_id)
                    .is_some_and(|stamp| stamp.covers(support, &fingerprint))
            {
                return Err(conflict(SUPPORT_FINGERPRINT_CHANGED));
            }
            if record.base().is_deleted() {
                // An ineligible tombstone grants no fact authority. Its pointer
                // cannot continue naming a receipt physically removed below.
                let mut unknown = support.clone();
                unknown.last_commit_id = None;
                unknown_updates.push(unknown);
                continue;
            }
            surviving_records.insert(support.record_id.clone(), record);
        }
        let prepared = crate::source_contact_lineage::prepare_support_continuations(
            &self.client,
            space,
            source,
            &plan.observed_epoch,
            lifecycle_commit_id,
            &surviving_records.into_values().collect::<Vec<_>>(),
            &plan.original_supports,
            &deleted_receipts.iter().cloned().collect::<Vec<_>>(),
            &plan.restamps,
        )
        .await?;
        // These receipts did not exist during inventory. Validate their exact
        // future database rows before allowing the current purge to create any.
        // The native permanent fence is installed after inverse writes, so its
        // ordering alone cannot certify a newly prepared continuation payload.
        let journal = self.client.erasure_journal()?;
        let historical_membership = if physical {
            let intent = journal
                .intents()?
                .into_iter()
                .find(|intent| intent.space_id == space && intent.source_id == *source)
                .ok_or_else(|| integrity("physical continuation has no durable intent"))?;
            journal.reference_membership(&intent)?
        } else {
            BTreeSet::new()
        };
        for (id, value) in prepared.native_rows()? {
            let row = InventoryRow {
                table: id.tb.clone(),
                key: normalized_native_key(&id),
                native_id: Some(id),
                record_id: None,
                value: inventory_json(value.clone()),
                native_value: Some(value),
            };
            if row.references_erased_identity(journal, space, plan, &historical_membership)? {
                return Err(conflict("source_continuation_references_erased_identity"));
            }
        }
        // Keep fingerprint refreshes for ineligible generic tombstones without
        // retaining deleted receipt pointers. Only the owner helper can supply
        // a proven surviving contact pointer or a new private continuation.
        for support in &mut plan.support_updates {
            if support
                .last_commit_id
                .as_ref()
                .is_some_and(|commit| deleted_receipts.contains(&stable_key(&[space, commit])))
            {
                support.last_commit_id = None;
            }
        }
        for support in unknown_updates
            .into_iter()
            .chain(prepared.support_updates.iter().cloned())
        {
            if let Some(existing) = plan.support_updates.iter_mut().find(|existing| {
                existing.space_id == support.space_id
                    && existing.source_id == support.source_id
                    && existing.source_revision == support.source_revision
                    && existing.record_id == support.record_id
            }) {
                *existing = support;
            } else {
                plan.support_updates.push(support);
            }
        }
        for support in &plan.support_updates {
            let value =
                serde_json::to_value(support).map_err(|error| integrity(&error.to_string()))?;
            if support.space_id != space
                || support.source_id == *source
                || deleted_records.contains(&support.record_id)
                || contains_reference(&value, &plan.removed)
                || contains_key_reference(&value, &plan.removed_keys)
                || support
                    .last_commit_id
                    .as_ref()
                    .is_some_and(|commit| deleted_receipts.contains(&stable_key(&[space, commit])))
            {
                return Err(conflict(
                    "source_support_continuation_references_erased_identity",
                ));
            }
        }
        plan.support_continuations = Some(prepared);
        Ok(())
    }
}

/// Reverse-index targets of everything a plan removes.
fn erased_reference_targets(
    journal: &crate::erasure_journal::ErasureJournal,
    space: &str,
    plan: &LifecyclePlan,
) -> StorageResult<Vec<String>> {
    let key = journal.reference_key_bytes();
    let target_error = |_| integrity("private reference target normalization failed");
    let mut targets = plan.removed_identity_tokens.clone();
    for id in &plan.removed {
        targets.insert(
            surrealdb::recall_reference_uuid_target(journal.identity(), space, key, id)
                .map_err(target_error)?,
        );
    }
    for removed_key in &plan.removed_keys {
        targets.insert(
            surrealdb::recall_reference_key_target(journal.identity(), space, key, removed_key)
                .map_err(target_error)?,
        );
    }
    Ok(targets.into_iter().collect())
}

/// Native inventory row of `table`, exactly as the scan inventory builds it.
fn native_inventory_row(table: &str, value: Value) -> StorageResult<InventoryRow> {
    let Value::Object(object) = &value else {
        return Err(integrity("source erasure row is not an object"));
    };
    let Some(Value::Thing(id)) = object.get("id") else {
        return Err(integrity("source erasure row has no native identity"));
    };
    let id = id.clone();
    let record_id = crate::surreal::record_id_from_thing(&id).ok();
    let mut value = value;
    if !exact_image_table(table) {
        drop_search_vectors(&mut value);
    }
    Ok(InventoryRow {
        table: table.to_owned(),
        key: normalized_native_key(&id),
        native_id: Some(id),
        record_id,
        value: inventory_json(value.clone()),
        native_value: Some(value),
    })
}

/// A native row read by identity; its table is its identity's table.
fn native_row_from_value(value: Value) -> StorageResult<InventoryRow> {
    let table = match &value {
        Value::Object(object) => match object.get("id") {
            Some(Value::Thing(id)) => id.tb.clone(),
            _ => return Err(integrity("source erasure row has no native identity")),
        },
        _ => return Err(integrity("source erasure row is not an object")),
    };
    native_inventory_row(&table, value)
}

/// What the indexed closure has read and asked for so far.
#[derive(Default)]
struct IndexedFrontier {
    /// Targets already looked up.
    queried: BTreeSet<String>,
    /// Rows loaded, by physical key.
    present: BTreeSet<(String, String)>,
    /// Rows the invalidation overlay removed; never reloaded.
    excluded: BTreeSet<(String, String)>,
    /// Loaded rows whose managed-asset owners are already requested.
    asset_rows: usize,
    /// Rows indexed as incomplete were read on the first lookup.
    incomplete_read: bool,
}

/// Referenced targets an indexed closure may look up before it gives way to
/// the scan. With chunked lookups the indexed cost is linear, about 0.1 ms
/// per target (about 6 s at 30k targets), while the scan costs about 20 s on a
/// production-sized space whatever the closure (profiled 11-05).
const DEFAULT_MAX_INDEXED_TARGETS: usize = 30_000;
const MAX_INDEXED_TARGETS_ENV: &str = "RECALL_FINALIZE_CLOSURE_MAX_TARGETS";
const INDEXED_TOO_LARGE: &str = "indexed_closure_too_large";

#[cfg(test)]
thread_local! {
    pub(crate) static MAX_INDEXED_TARGETS_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

fn max_indexed_targets() -> usize {
    #[cfg(test)]
    if let Some(max) = MAX_INDEXED_TARGETS_OVERRIDE.with(std::cell::Cell::get) {
        return max;
    }
    std::env::var(MAX_INDEXED_TARGETS_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|max| *max > 0)
        .unwrap_or(DEFAULT_MAX_INDEXED_TARGETS)
}

/// The looked-up target count of an indexed closure that gave way to the scan.
fn indexed_too_large(error: &crate::StorageError) -> Option<usize> {
    match error {
        crate::StorageError::Conflict(reason) => reason
            .strip_prefix(INDEXED_TOO_LARGE)
            .and_then(|rest| rest.strip_prefix(':'))
            .and_then(|count| count.parse().ok()),
        _ => None,
    }
}

static INDEXED_FALLBACKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Indexed closures that gave way to the scan in this process (too many targets).
#[must_use]
pub fn indexed_fallbacks() -> u64 {
    INDEXED_FALLBACKS.load(std::sync::atomic::Ordering::SeqCst)
}

fn record_indexed_fallback(space: &str, targets: usize) {
    INDEXED_FALLBACKS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    #[cfg(test)]
    tests::shadow_tally::fallback();
    tracing::info!(
        space,
        targets,
        max = max_indexed_targets(),
        "lifecycle indexed closure too large; using scan"
    );
}

static SHADOW_COMPARISONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SHADOW_MISMATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SHADOW_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (comparisons, mismatches, indexed failures) of shadow mode in this process.
#[must_use]
pub fn shadow_counts() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::SeqCst;
    (
        SHADOW_COMPARISONS.load(SeqCst),
        SHADOW_MISMATCHES.load(SeqCst),
        SHADOW_FAILURES.load(SeqCst),
    )
}

/// Every selection-dependent part of a plan, as comparable sets.
fn plan_shape(plan: &LifecyclePlan) -> BTreeMap<&'static str, BTreeSet<String>> {
    let keys = |rows: &[InventoryRow]| {
        rows.iter()
            .map(|row| format!("{}|{}", row.table, row.key))
            .collect::<BTreeSet<_>>()
    };
    BTreeMap::from([
        (
            "removed",
            plan.removed.iter().map(ToString::to_string).collect(),
        ),
        ("removed_keys", plan.removed_keys.clone()),
        (
            "removed_identity_tokens",
            plan.removed_identity_tokens.clone(),
        ),
        (
            "media_assets",
            plan.media_assets.iter().map(ToString::to_string).collect(),
        ),
        (
            "replacements",
            plan.replacements
                .iter()
                .map(|record| record.base().id.to_string())
                .collect(),
        ),
        (
            "invalidated_freshness",
            plan.invalidated_freshness
                .iter()
                .map(ToString::to_string)
                .collect(),
        ),
        (
            "retained_run_tombstones",
            plan.retained_run_tombstones
                .iter()
                .map(ToString::to_string)
                .collect(),
        ),
        ("deletes", keys(&plan.deletes)),
        ("support_deletes", keys(&plan.support_deletes)),
        ("invalidation_deletes", keys(&plan.invalidation_deletes)),
        (
            "support_updates",
            plan.support_updates
                .iter()
                .map(|support| format!("{}|{}", support.source_id, support.record_id))
                .collect(),
        ),
        (
            "event_records",
            plan.event_records.iter().map(ToString::to_string).collect(),
        ),
    ])
}

/// Logs only field names and counts; identities stay out of the log.
fn compare_shadow_plans(
    space: &str,
    scan: &LifecyclePlan,
    indexed: &LifecyclePlan,
    elapsed: std::time::Duration,
) {
    use std::sync::atomic::Ordering::SeqCst;
    SHADOW_COMPARISONS.fetch_add(1, SeqCst);
    let (scan, indexed) = (plan_shape(scan), plan_shape(indexed));
    let differing = scan
        .iter()
        .filter_map(|(field, values)| {
            let other = &indexed[field];
            (values != other).then(|| {
                format!(
                    "{field}(scan_only={},indexed_only={})",
                    values.difference(other).count(),
                    other.difference(values).count()
                )
            })
        })
        .collect::<Vec<_>>();
    #[cfg(test)]
    tests::shadow_tally::record(!differing.is_empty());
    if differing.is_empty() {
        tracing::info!(
            space,
            indexed_ms = elapsed.as_millis(),
            "lifecycle shadow closure matched"
        );
    } else {
        SHADOW_MISMATCHES.fetch_add(1, SeqCst);
        tracing::warn!(
            space,
            indexed_ms = elapsed.as_millis(),
            fields = differing.join(","),
            "lifecycle shadow closure MISMATCH"
        );
    }
}

/// Operator opt-in for the per-plan reference memo of the scan closure
/// (`1` or `true`). Unset or anything else leaves it off: the closure then
/// searches each row directly on the planning task, with no extraction threads.
const REFERENCE_MEMO_ENV: &str = "RECALL_LIFECYCLE_REFERENCE_MEMO";

fn parse_reference_memo(value: Option<&str>) -> bool {
    matches!(value.map(str::trim), Some("1" | "true"))
}

/// Whether scan closures use [`RowReferenceMemo`]; read once per process.
fn reference_memo_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| parse_reference_memo(std::env::var(REFERENCE_MEMO_ENV).ok().as_deref()))
}

// Scope these parses to one publication, space, store and erasure journal.
// Only rows actually examined by the indexed closure enter the map. Each
// inventory has its own position -> fingerprint mapping, since rows can move.
tokio::task_local! {
    static REPLACEMENT_SCAN: std::cell::RefCell<PublicationReferences>;
}

#[derive(Default)]
struct PublicationReferences {
    rows: std::collections::HashMap<[u8; 32], ParsedReferences>,
    reused: usize,
}

#[derive(Default)]
struct ParsedReferences {
    ids: BTreeSet<Uuid>,
    keys: Option<BTreeSet<String>>,
    native: Option<BTreeSet<String>>,
}

impl PublicationReferences {
    // Include both the post-inverse JSON projection and the typed native
    // image. An extension number, string and UUID can render alike.
    fn fingerprint(row: &InventoryRow) -> Option<[u8; 32]> {
        use sha2::{Digest, Sha256};
        let bytes = surrealdb::sql::serde::serialize(&(
            &row.table,
            &row.key,
            &row.native_id,
            &row.native_value,
        ))
        .ok()?;
        let mut hash = Sha256::new();
        hash.update(bytes);
        serde_json::to_writer(&mut hash, &row.value).ok()?;
        Some(hash.finalize().into())
    }

    fn references_removed(
        &mut self,
        positions: &mut std::collections::HashMap<usize, Option<[u8; 32]>>,
        index: usize,
        row: &InventoryRow,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
        plan: &LifecyclePlan,
    ) -> StorageResult<bool> {
        let fingerprint = positions.entry(index).or_insert_with(|| {
            let key = Self::fingerprint(row);
            if key.is_some_and(|key| self.rows.contains_key(&key)) {
                self.reused += 1;
            }
            key
        });
        let Some(key) = *fingerprint else {
            return Ok(row.contains(&plan.removed)
                || row.contains_key_reference(
                    journal,
                    space,
                    &plan.removed_keys,
                    &plan.removed_identity_tokens,
                )?);
        };
        let parsed = self.rows.entry(key).or_insert_with(|| {
            let mut parsed = ParsedReferences::default();
            collect_reference_ids(&row.value, &mut parsed.ids);
            parsed
        });
        if !parsed.ids.is_disjoint(&plan.removed) {
            return Ok(true);
        }
        // Indexed rows can join the frontier on any pass. Parse the row's
        // keys once, then compare them against the live set on every pass.
        if !plan.removed_keys.is_empty() {
            let keys = parsed.keys.get_or_insert_with(|| {
                let mut keys = BTreeSet::new();
                collect_reference_keys(&row.value, &PossibleKeys::Native, &mut keys);
                keys
            });
            if !keys.is_disjoint(&plan.removed_keys) {
                return Ok(true);
            }
        }
        if row.native_value.is_none() || plan.removed_identity_tokens.is_empty() {
            return Ok(false);
        }
        if parsed.native.is_none() {
            parsed.native = RowReferenceMemo::native_tokens(row, journal, space)?;
        }
        Ok(parsed
            .native
            .as_ref()
            .is_some_and(|tokens| !tokens.is_disjoint(&plan.removed_identity_tokens)))
    }
}

/// Search projections and demand-loaded native references for a non-physical closure.
struct RowReferenceMemo {
    /// Every key a non-physical plan can add to `removed_keys`.
    possible_keys: PossibleKeys,
    rows: Vec<RowReferences>,
}

#[derive(Default)]
struct RowReferences {
    /// Exactly the IDs and keys [`contains_reference`] and
    /// [`contains_key_reference`] compare, keys limited to possible ones.
    search: std::sync::OnceLock<(BTreeSet<Uuid>, BTreeSet<String>)>,
    /// [`InventoryRow::intersects_membership`] tokens of a native row.
    tokens: std::sync::OnceLock<BTreeSet<String>>,
}

/// Operator cap on workers preparing the closure's UUID and key searches.
/// Unset or invalid uses the machine's parallelism, at most 8.
const EXTRACTION_THREADS_ENV: &str = "PIPELINE_FINALIZE_EXTRACTION_THREADS";

fn extraction_workers(cap: Option<&str>, parallelism: usize) -> usize {
    let default = parallelism.clamp(1, 8);
    cap.and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|threads| (1..=64).contains(threads))
        .unwrap_or(default)
}

impl RowReferenceMemo {
    /// Prepare ID and key searches on workers. The closure extracts exact native
    /// tokens only after its cheaper predicates miss and it has membership to test.
    fn prepared(rows: &[InventoryRow], possible_keys: PossibleKeys) -> Self {
        let memo = Self {
            possible_keys,
            rows: (0..rows.len()).map(|_| RowReferences::default()).collect(),
        };
        let workers = extraction_workers(
            std::env::var(EXTRACTION_THREADS_ENV).ok().as_deref(),
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
        );
        let chunk = rows.len().div_ceil(workers).max(1);
        std::thread::scope(|scope| {
            for (offset, rows) in rows.chunks(chunk).enumerate() {
                let memo = &memo;
                scope.spawn(move || {
                    for (index, row) in rows.iter().enumerate() {
                        memo.search(offset * chunk + index, row);
                    }
                });
            }
        });
        memo
    }

    /// [`InventoryRow::intersects_membership`] tokens, `None` without a native value.
    fn native_tokens(
        row: &InventoryRow,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
    ) -> StorageResult<Option<BTreeSet<String>>> {
        let Some(native) = &row.native_value else {
            return Ok(None);
        };
        crate::reference_fence::reference_row_tokens(
            journal.identity(),
            space,
            journal.reference_key_bytes(),
            &row.physical_identity()?,
            native,
        )
        .map(Some)
    }

    fn search(&self, index: usize, row: &InventoryRow) -> &(BTreeSet<Uuid>, BTreeSet<String>) {
        self.rows[index].search.get_or_init(|| {
            let mut ids = BTreeSet::new();
            let mut keys = BTreeSet::new();
            collect_reference_ids(&row.value, &mut ids);
            collect_reference_keys(&row.value, &self.possible_keys, &mut keys);
            (ids, keys)
        })
    }

    fn contains_id(&self, index: usize, row: &InventoryRow, id: Uuid) -> bool {
        self.search(index, row).0.contains(&id)
    }

    /// Same answer as `row.contains(removed) || row.contains_key_reference(..)`.
    fn references_removed(
        &self,
        index: usize,
        row: &InventoryRow,
        journal: &crate::erasure_journal::ErasureJournal,
        space: &str,
        plan: &LifecyclePlan,
    ) -> StorageResult<bool> {
        let (ids, keys) = self.search(index, row);
        if ids.iter().any(|id| plan.removed.contains(id))
            || keys.iter().any(|key| plan.removed_keys.contains(key))
        {
            return Ok(true);
        }
        if row.native_value.is_none() || plan.removed_identity_tokens.is_empty() {
            return Ok(false);
        }
        let tokens = if let Some(tokens) = self.rows[index].tokens.get() {
            tokens
        } else {
            let tokens = Self::native_tokens(row, journal, space)?.unwrap_or_default();
            self.rows[index].tokens.get_or_init(|| tokens)
        };
        Ok(!tokens.is_disjoint(&plan.removed_identity_tokens))
    }
}

/// Whether `value` can parse as a [`RecordId`] or render back as a canonical
/// SurrealQL thing: both need `table:` with a plain ASCII identifier, or an
/// escaped (backtick or angle bracket) table. Failed thing parses render a
/// syntax error, so skipping datetimes, prose and URLs avoids most of them.
fn may_be_record_reference(value: &str) -> bool {
    let Some((table, _)) = value.split_once(':') else {
        return false;
    };
    value.starts_with(['`', '⟨'])
        || (!table.is_empty()
            && table
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'))
}

/// A scan knows its complete inventory up front. The indexed closure only
/// knows that every key comes from normalized_native_key (table and id).
enum PossibleKeys {
    Inventory {
        keys: std::collections::HashSet<String>,
        longest: usize,
    },
    Native,
}

impl PossibleKeys {
    fn contains(&self, value: &str) -> bool {
        match self {
            Self::Inventory { keys, longest } => value.len() <= *longest && keys.contains(value),
            Self::Native => may_be_record_reference(value),
        }
    }
}

impl FromIterator<String> for PossibleKeys {
    fn from_iter<I: IntoIterator<Item = String>>(keys: I) -> Self {
        let keys = keys.into_iter().collect::<std::collections::HashSet<_>>();
        let longest = keys.iter().map(String::len).max().unwrap_or(0);
        Self::Inventory { keys, longest }
    }
}

/// Every ID whose membership in `removed` makes [`contains_reference`] true.
fn collect_reference_ids(value: &serde_json::Value, out: &mut BTreeSet<Uuid>) {
    fn string_ids(value: &str, out: &mut BTreeSet<Uuid>) {
        if let Ok(id) = Uuid::parse_str(value) {
            out.insert(id);
        }
        if let Some(uuid) = value
            .strip_prefix("u'")
            .and_then(|value| value.strip_suffix("'"))
        {
            if let Ok(id) = Uuid::parse_str(uuid) {
                out.insert(id);
            }
        }
        // Neither a record id nor a canonical thing otherwise; only JSON remains.
        if may_be_record_reference(value) {
            if let Ok(id) = RecordId::from_str(value) {
                out.insert(id.id());
            }
            if let Ok(id) = surrealdb::sql::thing(value) {
                if id.to_string() == value {
                    match &id.id {
                        surrealdb::sql::Id::Array(values) => {
                            collect_reference_ids(
                                &inventory_json(Value::Array(values.clone())),
                                out,
                            );
                            return;
                        }
                        surrealdb::sql::Id::Object(values) => {
                            collect_reference_ids(
                                &inventory_json(Value::Object(values.clone())),
                                out,
                            );
                            return;
                        }
                        _ if crate::canonical_extension::validate_extension_table(&id.tb)
                            .is_err() =>
                        {
                            if let Some(uuid) = uuid_from_key(value) {
                                out.insert(uuid);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        let first = value.trim_start().as_bytes().first().copied();
        if matches!(first, Some(b'{' | b'[' | b'"')) {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(value) {
                collect_reference_ids(&value, out);
            }
        }
    }
    match value {
        serde_json::Value::String(value) => string_ids(value, out),
        serde_json::Value::Array(values) => {
            for value in values {
                collect_reference_ids(value, out);
            }
        }
        serde_json::Value::Object(values) => {
            let declared = values
                .get("tb")
                .or_else(|| values.get("table"))
                .and_then(serde_json::Value::as_str);
            let opaque_identity = declared.is_some_and(|table| {
                crate::canonical_extension::validate_extension_table(table).is_ok()
            });
            for (key, value) in values {
                string_ids(key, out);
                if !(opaque_identity && key == "id" && value.is_string()) {
                    collect_reference_ids(value, out);
                }
            }
        }
        _ => {}
    }
}

/// Every string of `possible` whose membership in `keys` makes
/// [`contains_key_reference`] true.
fn collect_reference_keys(
    value: &serde_json::Value,
    possible: &PossibleKeys,
    out: &mut BTreeSet<String>,
) {
    fn string_keys(value: &str, possible: &PossibleKeys, out: &mut BTreeSet<String>) {
        if possible.contains(value) {
            out.insert(value.to_owned());
        }
        if may_be_record_reference(value) {
            if let Ok(id) = surrealdb::sql::thing(value) {
                let key = normalized_native_key(&id);
                if id.to_string() == *value && possible.contains(&key) {
                    out.insert(key);
                }
            }
        }
    }
    match value {
        serde_json::Value::String(value) => {
            string_keys(value, possible, out);
            if value.trim_start().starts_with('{')
                || value.trim_start().starts_with('[')
                || value.trim_start().starts_with('"')
            {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(value) {
                    collect_reference_keys(&value, possible, out);
                }
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect_reference_keys(value, possible, out);
            }
        }
        serde_json::Value::Object(values) => {
            let native = values
                .get("tb")
                .or_else(|| values.get("table"))
                .and_then(serde_json::Value::as_str)
                .filter(|_| values.contains_key("id"))
                .and_then(|table| {
                    crate::canonical_extension::embedded_extension_identity(table, value).ok()
                });
            if let Some(key) = native.map(|id| normalized_native_key(&id)) {
                if possible.contains(&key) {
                    out.insert(key);
                }
            }
            for (key, value) in values {
                string_keys(key, possible, out);
                collect_reference_keys(value, possible, out);
            }
        }
        _ => {}
    }
}

/// Tables a replacement or retraction plan never changes: node embeddings
/// (legacy and serving partitions) and historical source pair custody.
///
/// Those plans retire shared graph rows only and delete nothing, and no graph
/// row cites one of these rows, so their selection cannot reach a graph row.
/// Physical erasure deletes them and still reads them. On production they are
/// most of the space: about 450k 3072-float vector rows (decoded in full even
/// when the query omits the vector) and about 1M source pair rows, which made
/// one inventory take minutes and tens of GB.
pub(crate) fn physical_only_table(table: &str) -> bool {
    table == "chunk_embedding"
        // A temporary source retraction hides its entities from the decision
        // reader. Only physical removal of an endpoint may purge the history.
        || table == crate::protected_identity::TABLE
        || table == crate::source_retraction_inverse::INVERSE_TABLE
        || table == RELEASE_TABLE
        || table == crate::historical_source_pair::TABLE
        || elephant_embeddings::PartitionKey::from_table_name(table).is_ok()
}

/// Embedding fields the inventory never loads. Each is an array of floats
/// (3072 per row in production, about 1.2 billion over the node and serving
/// vector tables), so one inventory held tens of GB inside the query result.
fn inventory_vector_fields(table: &str) -> &'static [&'static str] {
    match table {
        "chunk_embedding" => &["vector"],
        "entity" => &["name_embedding"],
        "doc_chunk" => &["embedding"],
        table if elephant_embeddings::PartitionKey::from_table_name(table).is_ok() => &["vector"],
        _ => &[],
    }
}

/// Control tables whose inventory row is not only searched: a retraction keeps
/// an invalidated decision or commit receipt as the exact image a restore
/// writes back (`InverseEntry::InvalidatedRow`). Such a row holds its receipt
/// twice, as a payload string and as structured state, and the state carries
/// complete effect records with arbitrary metadata. These rows therefore keep
/// every field of the row the inventory snapshot read.
fn exact_image_table(table: &str) -> bool {
    matches!(table, "source_decision_receipt" | "source_commit_receipt")
}

/// Empty every all-float array of at least [`SEARCH_VECTOR_MIN_LEN`] items.
///
/// Inventory values are only searched for references and identities, and
/// deletes use the physical key. Floats are never references, so embedding
/// vectors only cost memory (one inventory held several times their size).
fn drop_search_vectors(value: &mut Value) {
    match value {
        Value::Array(values) => {
            if values.len() >= SEARCH_VECTOR_MIN_LEN
                && values
                    .iter()
                    .all(|item| matches!(item, Value::Number(surrealdb::sql::Number::Float(_))))
            {
                values.0 = Vec::new();
            } else {
                values.iter_mut().for_each(drop_search_vectors);
            }
        }
        Value::Object(values) => values.values_mut().for_each(drop_search_vectors),
        _ => {}
    }
}

/// A conservative search projection only.
///
/// Never deserialize it as an
/// authoritative record or use it to write native rows. Unknown native field
/// types must not make unrelated tenant rows block source cleanup.
fn inventory_json(value: Value) -> serde_json::Value {
    match value {
        Value::None | Value::Null => serde_json::Value::Null,
        Value::Bool(value) => serde_json::Value::Bool(value),
        // Declared native reference objects use integer-valued `id` fields.
        // Stringifying them would silently turn Number(42) into String("42")
        // and omit reverse dependencies from the physical erasure closure.
        Value::Number(surrealdb::sql::Number::Int(value)) => {
            serde_json::Value::Number(value.into())
        }
        Value::Strand(value) => serde_json::Value::String(value.0),
        Value::Array(values) => {
            serde_json::Value::Array(values.0.into_iter().map(inventory_json).collect())
        }
        Value::Object(values) => serde_json::Value::Object(
            values
                .0
                .into_iter()
                .map(|(key, value)| (key, inventory_json(value)))
                .collect(),
        ),
        value => serde_json::Value::String(value.to_string()),
    }
}

// Completion events retain only opaque IDs and the already-retained authorization
// envelope. A producer-supplied event label must not exempt arbitrary content.
#[allow(
    clippy::too_many_lines,
    reason = "A retained completion is accepted only after all journal, receipt, outbox, and physical-history checks succeed; retain the complete fail-closed proof in one phase."
)]
fn retained_erasure_completions(
    space: &str,
    rows: &[InventoryRow],
) -> StorageResult<BTreeSet<(String, String)>> {
    let operations = rows
        .iter()
        .filter(|row| row.table == OPERATION_TABLE && row_space(&row.value) == Some(space))
        .map(|row| {
            let operation: StoredOperation = decode_payload(
                row.value
                    .get("payload")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| integrity("operation missing payload"))?,
            )?;
            Ok((operation.receipt.operation_id.clone(), operation))
        })
        .collect::<StorageResult<BTreeMap<_, _>>>()?;
    let mut retained = BTreeSet::new();
    for row in rows.iter().filter(|row| row.table == "system_event") {
        let value = &row.value;
        let Some(payload) = value.get("payload").and_then(serde_json::Value::as_object) else {
            continue;
        };
        let Some(operation_id) = payload
            .get("operation_id")
            .and_then(serde_json::Value::as_str)
        else {
            continue;
        };
        let Some(operation) = operations.get(operation_id) else {
            continue;
        };
        let receipt = &operation.receipt;
        let expected_id = RecordId::new(
            TableName::SystemEvent,
            Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("{operation_id}:source.erased").as_bytes(),
            ),
        );
        if receipt.space_id != space
            || receipt.state != OperationState::Erased
            || row.record_id.as_ref() != Some(&expected_id)
            || row_space(value) != Some(space)
            || value.get("event_type").and_then(serde_json::Value::as_str) != Some("source.erased")
            || value.get("created_by").and_then(serde_json::Value::as_str)
                != Some("source-lifecycle")
            || value
                .get("deleted_at")
                .is_some_and(|value| !value.is_null())
            || value
                .get("seq")
                .and_then(serde_json::Value::as_i64)
                .is_none_or(|seq| seq < 0)
            || payload.len() != 4
            || payload.get("space_id").and_then(serde_json::Value::as_str) != Some(space)
            || completion_record_id(payload.get("source_id")) != Some(receipt.source_id.clone())
        {
            continue;
        }
        let allowed = [
            "id",
            "space_id",
            "created_at",
            "updated_at",
            "created_by",
            "deleted_at",
            "security",
            "provenance",
            "subjects",
            "subjects_state",
            "seq",
            "event_type",
            "payload",
        ];
        if value
            .as_object()
            .is_none_or(|fields| fields.keys().any(|key| !allowed.contains(&key.as_str())))
            || ["created_at", "updated_at"].iter().any(|field| {
                value
                    .get(*field)
                    .and_then(serde_json::Value::as_str)
                    .is_none_or(|stamp| {
                        let stamp = stamp
                            .strip_prefix("d'")
                            .and_then(|stamp| stamp.strip_suffix('\''))
                            .unwrap_or(stamp);
                        chrono::DateTime::parse_from_rfc3339(stamp).is_err()
                    })
            })
        {
            continue;
        }
        let provenance_safe = value
            .get("provenance")
            .and_then(serde_json::Value::as_object)
            .is_some_and(|fields| {
                fields.iter().all(|(key, value)| match key.as_str() {
                    "sources" | "chain" => value.as_array().is_some_and(Vec::is_empty),
                    "extractor" | "run_id" | "work_run_id" | "prompt_id" | "config_id" => {
                        value.is_null()
                    }
                    _ => false,
                })
            });
        let expected_security = serde_json::to_value(&operation.authorization.security)
            .map_err(|error| integrity(&error.to_string()))?;
        let expected_subjects_state = serde_json::to_value(operation.authorization.subjects_state)
            .map_err(|error| integrity(&error.to_string()))?;
        let expected_subjects = operation
            .authorization
            .subjects
            .iter()
            .map(|subject| subject.id().clone())
            .collect::<Vec<_>>();
        let actual_subjects = value
            .get("subjects")
            .and_then(serde_json::Value::as_array)
            .and_then(|subjects| {
                subjects
                    .iter()
                    .map(|subject| completion_record_id(Some(subject)))
                    .collect::<Option<Vec<_>>>()
            });
        if !provenance_safe
            || value.get("security") != Some(&expected_security)
            || value.get("subjects_state") != Some(&expected_subjects_state)
            || actual_subjects.as_ref() != Some(&expected_subjects)
        {
            continue;
        }
        let Some(records) = payload.get("records").and_then(serde_json::Value::as_array) else {
            continue;
        };
        let mut source_deletes = 0;
        let safe_records = records.iter().all(|record| {
            let Some(fields) = record.as_object() else {
                return false;
            };
            let Some(id) = completion_record_id(fields.get("id")) else {
                return false;
            };
            if fields.len() != 3
                || fields.get("table").and_then(serde_json::Value::as_str)
                    != Some(id.table().as_str())
            {
                return false;
            }
            let expected_op = if id == receipt.source_id {
                source_deletes += 1;
                "delete"
            } else {
                "update"
            };
            fields.get("op").and_then(serde_json::Value::as_str) == Some(expected_op)
        });
        if safe_records && source_deletes >= 1 {
            retained.insert(row.physical_key());
        }
    }
    Ok(retained)
}

fn completion_record_id(value: Option<&serde_json::Value>) -> Option<RecordId> {
    let value = value?.as_str()?;
    RecordId::from_str(value).ok().or_else(|| {
        let native = surrealdb::sql::thing(value).ok()?;
        (native.to_string() == value)
            .then(|| crate::surreal::record_id_from_thing(&native).ok())
            .flatten()
    })
}

fn row_space(value: &serde_json::Value) -> Option<&str> {
    value.get("space_id").and_then(serde_json::Value::as_str)
}

fn is_shared_graph_table(table: &str) -> bool {
    matches!(
        table,
        "entity"
            | "entity_identity_key"
            | "assertion"
            | "rel"
            | "attribute"
            | "event"
            | "freshness"
            | "truth_slot"
            | "conflict_group"
            | "identity_candidate"
            | "entity_merge"
            | "predicate_registry"
            | "predicate_alias"
    )
}

fn replacement_effect_table(table: TableName) -> bool {
    is_shared_graph_table(table.as_str())
        || matches!(
            table,
            TableName::AuditLog
                | TableName::SystemEvent
                | TableName::IdMap
                | TableName::ReprocessJob
        )
}

/// Only the stable per-target projection produced by prepare_claim_freshness
/// is rebuildable. A manually managed or independently archived score is not.
fn is_target_freshness(record: &CanonicalRecord) -> bool {
    let CanonicalRecord::Freshness(row) = record else {
        return false;
    };
    let Ok(target) = row.target.parse::<RecordId>() else {
        return false;
    };
    row.base.created_by == "freshness_projection"
        && !row.base.is_deleted()
        && row.assertion_review.as_ref().is_none_or(|review| {
            target.table() == TableName::Assertion
                && review.submitted.is_none()
                && review.inputs.contains_key(&target)
        })
        && matches!(
            target.table(),
            TableName::Assertion
                | TableName::Attribute
                | TableName::Rel
                | TableName::Event
                | TableName::Entity
        )
        && row.target_type == target.table().as_str()
        && row.base.id
            == elephant_types::records::Freshness::for_target_id(&row.base.space_id, &target)
}

fn has_other_source(value: &serde_json::Value, source: &RecordId) -> bool {
    value
        .get("provenance")
        .and_then(|value| value.get("sources"))
        .and_then(serde_json::Value::as_array)
        .is_some_and(|sources| {
            sources
                .iter()
                .any(|value| !contains_reference(value, &BTreeSet::from([source.id()])))
        })
}

fn uuid_from_key(key: &str) -> Option<Uuid> {
    let value = key.rsplit(':').next()?.trim_matches(['⟨', '⟩', '\'', 'u']);
    Uuid::parse_str(value).ok()
}

fn managed_asset_references(value: &serde_json::Value) -> StorageResult<BTreeSet<RecordId>> {
    fn asset_identity(value: &str) -> StorageResult<RecordId> {
        let asset = RecordId::from_str(value).or_else(|_| {
            surrealdb::sql::thing(value)
                .map_err(|error| integrity(&error.to_string()))
                .and_then(|id| {
                    crate::surreal::record_id_from_thing(&id)
                        .map_err(|error| integrity(&error.to_string()))
                })
        })?;
        if asset.table() != TableName::MediaAsset {
            return Err(integrity("managed media reference has wrong table"));
        }
        Ok(asset)
    }
    fn visit(value: &serde_json::Value, output: &mut BTreeSet<RecordId>) -> StorageResult<()> {
        match value {
            serde_json::Value::Object(object) => {
                // Accepted intake can persist complete staged MediaAsset rows
                // before the media repository is reached. Their IDs must join
                // the same cleanup closure as ordinary attachment links.
                if let Some(serde_json::Value::String(id)) = object.get("id") {
                    if id.starts_with("media_asset:") {
                        output.insert(asset_identity(id)?);
                    }
                }
                if let Some(serde_json::Value::String(asset)) = object.get("asset_id") {
                    output.insert(asset_identity(asset)?);
                }
                for value in object.values() {
                    visit(value, output)?;
                }
            }
            serde_json::Value::Array(values) => {
                for value in values {
                    visit(value, output)?;
                }
            }
            // Accepted inputs and artifacts also contain JSON payload strings.
            serde_json::Value::String(value)
                if value.starts_with('{') || value.starts_with('[') =>
            {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(value) {
                    visit(&value, output)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut output = BTreeSet::new();
    visit(value, &mut output)?;
    Ok(output)
}

/// Field paths (array positions collapsed, counts only) whose own value names
/// a removed id. No values are reported.
fn reference_field_paths(
    value: &serde_json::Value,
    removed: &BTreeSet<Uuid>,
    path: &str,
    out: &mut BTreeMap<String, usize>,
) {
    match value {
        serde_json::Value::Object(fields) => {
            for (key, child) in fields {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                reference_field_paths(child, removed, &child_path, out);
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                reference_field_paths(child, removed, &format!("{path}[]"), out);
            }
        }
        leaf if contains_reference(leaf, removed) => {
            *out.entry(path.to_owned()).or_default() += 1;
        }
        _ => {}
    }
}

/// Remove only source lineage from a shared semantic row. Unsupported residual
/// references fail the transaction instead of discarding independent fields.
/// A relationship whose endpoint the plan removes and that carries no evidence
/// beyond what the plan removes (a snapshot anchor's evidence-less edge, for
/// example) means nothing without that endpoint: it follows the endpoint,
/// retracted or erased with it (and restored with it by a recorded inverse),
/// instead of blocking the request as shared content. A relationship with
/// other evidence stays shared, and its scrub refuses the request.
fn rel_follows_removed_endpoint(value: &serde_json::Value, removed: &BTreeSet<Uuid>) -> bool {
    let endpoint_removed = ["in", "out"].iter().any(|field| {
        value
            .get(*field)
            .is_some_and(|end| contains_reference(end, removed))
    });
    let other_evidence = value
        .get("evidence")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|evidence| {
            evidence
                .iter()
                .any(|entry| !contains_reference(entry, removed))
        });
    endpoint_removed && !other_evidence
}

/// A truth slot is a computed answer: its claims are the shared records, and it
/// is recomputed from them. Losing a source removes that source's evidence, and a
/// value nothing supports any more, and leaves the slot stale for recomputation.
fn scrub_truth_slot(
    fields: &mut serde_json::Map<String, serde_json::Value>,
    removed: &BTreeSet<Uuid>,
) {
    let Some(serde_json::Value::Array(values)) = fields.get_mut("current_values") else {
        return;
    };
    let mut changed = false;
    values.retain_mut(|value| {
        if value
            .get("claim_id")
            .is_some_and(|claim| contains_reference(claim, removed))
        {
            changed = true;
            return false;
        }
        let Some(serde_json::Value::Array(evidence)) = value.get_mut("evidence") else {
            return true;
        };
        let before = evidence.len();
        evidence.retain(|item| !contains_reference(item, removed));
        changed |= evidence.len() != before;
        evidence.len() == before || !evidence.is_empty()
    });
    if changed {
        fields.insert("stale".into(), true.into());
        fields.insert("stale_reason".into(), "source_evidence_removed".into());
    }
}

pub(crate) fn scrub_source_lineage(
    record: &mut CanonicalRecord,
    removed: &BTreeSet<Uuid>,
) -> StorageResult<bool> {
    let original = serde_json::to_value(&*record).map_err(|error| integrity(&error.to_string()))?;
    let mut value = original.clone();
    let fields = value
        .get_mut("record")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| integrity("canonical source scrub missing record"))?;
    if let Some(provenance) = fields
        .get_mut("provenance")
        .and_then(serde_json::Value::as_object_mut)
    {
        for field in ["sources", "chain"] {
            if let Some(serde_json::Value::Array(values)) = provenance.get_mut(field) {
                values.retain(|value| !contains_reference(value, removed));
            }
        }
        for field in ["work_run_id", "run_id"] {
            if provenance
                .get(field)
                .is_some_and(|value| contains_reference(value, removed))
            {
                provenance.remove(field);
            }
        }
    }
    for field in ["evidence", "assertion_refs", "source_refs"] {
        if let Some(serde_json::Value::Array(values)) = fields.get_mut(field) {
            values.retain(|value| !contains_reference(value, removed));
        }
    }
    if matches!(record, CanonicalRecord::TruthSlot(_)) {
        if let Some(fields) = value
            .get_mut("record")
            .and_then(serde_json::Value::as_object_mut)
        {
            scrub_truth_slot(fields, removed);
        }
    }
    if contains_reference(&value, removed) {
        // Which fields still name what the erasure removes decides whether the
        // scrubbable set is missing a field or the content is genuinely shared.
        let mut fields = BTreeMap::new();
        reference_field_paths(&value, removed, "", &mut fields);
        tracing::warn!(
            table = %record.base().id.table(),
            fields = ?fields,
            "source erasure shared semantic reference remains"
        );
        return Err(conflict(SHARED_SEMANTIC_REFERENCE));
    }
    if value == original {
        return Ok(false);
    }
    *record = serde_json::from_value(value).map_err(|error| integrity(&error.to_string()))?;
    record.base_mut().updated_at = Utc::now();
    Ok(true)
}

impl SourcePublicationRepository {
    #[allow(
        clippy::too_many_lines,
        reason = "Reservation guards, source tombstone, journal membership, head, and outbox changes form one transaction on each backend; retain both complete transaction branches."
    )]
    async fn commit_lifecycle_reservation(
        &self,
        request: &SourceMutation,
        reservation: &LifecycleReservation,
        plan: Option<&LifecyclePlan>,
        documents: Option<&crate::source_document_guards::PreparedDocGuards>,
    ) -> StorageResult<()> {
        let space = &request.space_id;
        let source = &request.source_id;
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    require_space(tx, space)?;
                    let current: Option<SourceHead> =
                        read_control_tx(tx, HEAD_TABLE, &head_key(space, source), space)?;
                    if current.as_ref() != Some(&reservation.before) {
                        return Err(conflict("conflict_generation"));
                    }
                    check_precondition(current.as_ref(), &request.expected)?;
                    for (key, expected) in &reservation.observed_operations {
                        if lifecycle_operation_payload_tx(tx, space, key)?.as_ref()
                            != Some(expected)
                        {
                            return Err(conflict("lifecycle_original_operation_changed"));
                        }
                    }
                    let observed = authorization_snapshot_tx(tx, space, source)?;
                    check_authorized_snapshot(observed.as_ref(), Some(&request.authorized))?;
                    crate::source_publication::check_authorized_document_tx(
                        tx,
                        space,
                        source,
                        request.authorized_document.as_ref(),
                    )?;
                    if let Some(documents) = documents {
                        documents.check_tx(tx)?;
                    }
                    if read_control_tx::<StoredOperation>(
                        tx,
                        OPERATION_TABLE,
                        &reservation.after.operation_id,
                        space,
                    )?
                    .is_some()
                    {
                        return Err(conflict("idempotency_conflict"));
                    }
                    if let Some(plan) = plan {
                        check_epoch(tx, space, &plan.observed_epoch)?;
                        crate::event_sequence::preserve_tx(tx, space)?;
                        let inverse = retraction_inverse(
                            request,
                            reservation,
                            plan,
                            tx.get::<Source>(space, source, true)?.map(|row| {
                                crate::canonical_commit::CanonicalRecord::Source(Box::new(row))
                            }),
                        )?;
                        apply_plan_tx(tx, space, plan, false, ErasureFault::None)?;
                        crate::source_retraction_inverse::write_tx(tx, space, inverse)?;
                        if let Some(mut row) = tx.get::<Source>(space, source, true)? {
                            row.base.deleted_at = Some(Utc::now());
                            row.base.updated_at = Utc::now();
                            tx.replace(row)?;
                        }
                        append_event_tx(
                            tx,
                            lifecycle_event(
                                space,
                                source,
                                &reservation.after,
                                &request.authorized.envelope,
                                "source.retracted",
                                &plan.event_records,
                            ),
                        )?;
                    }
                    if let Some(release) = erasure_release(reservation)? {
                        write_control_tx(
                            tx,
                            RELEASE_TABLE,
                            &reservation.after.operation_id,
                            space,
                            source,
                            &release,
                        )?;
                    }
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &reservation.before.operation_id,
                        space,
                        source,
                        &reservation.prior_operation,
                    )?;
                    write_control_tx(
                        tx,
                        HEAD_TABLE,
                        &head_key(space, source),
                        space,
                        source,
                        &reservation.after,
                    )?;
                    write_control_tx(
                        tx,
                        "source_authorization",
                        &head_key(space, source),
                        space,
                        source,
                        &request.authorized.envelope,
                    )?;
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &reservation.after.operation_id,
                        space,
                        source,
                        &reservation.operation,
                    )?;
                    Ok(())
                })
                .await;
        }
        let mut bindings = crate::bindings! {
            "space" => space.clone(), "source" => crate::surreal::thing_from_record_id(source),
            "head" => control_thing(HEAD_TABLE, &head_key(space, source)),
            "old_head_payload" => encode_payload(&reservation.before)?,
            "head_record" => control_value(space, source, &reservation.after)?,
            "authorization" => control_thing("source_authorization", &head_key(space, source)),
            "authorization_record" => control_value(space, source, &request.authorized.envelope)?,
            "operation" => control_thing(OPERATION_TABLE, &reservation.after.operation_id),
            "operation_record" => control_value(space, source, &reservation.operation)?,
            "prior_operation" => control_thing(OPERATION_TABLE, &reservation.before.operation_id),
            "prior_record" => control_value(space, source, &reservation.prior_operation)?,
            "authorized_updated" => request.authorized.source_updated_at.map_or(Value::None, |value| crate::surreal::datetime_from_chrono(value).into()),
            "authorized_deleted" => request.authorized.source_deleted_at.map_or(Value::None, |value| crate::surreal::datetime_from_chrono(value).into()),
            "authorized_security" => crate::surreal::json_to_surreal(serde_json::to_value(&request.authorized.envelope.security).map_err(|error| integrity(&error.to_string()))?)?,
            "authorized_subjects" => Array::from(request.authorized.envelope.subjects.iter().map(|subject| Value::from(crate::surreal::thing_from_record_id(subject.id()))).collect::<Vec<_>>()),
            "authorized_subjects_state" => crate::surreal::enum_to_surreal(&request.authorized.envelope.subjects_state)?,
        };
        let mut sql = String::from("BEGIN TRANSACTION;\nLET $spaces = SELECT id FROM space_config WHERE space_id = $space AND deleted_at IS NONE;\nIF array::len($spaces) != 1 { THROW 'publication:unknown_space'; };\nIF (SELECT VALUE payload FROM ONLY $head) != $old_head_payload { THROW 'publication:conflict_generation'; };\nIF (SELECT * FROM ONLY $operation) != NONE { THROW 'publication:idempotency_conflict'; };\nLET $authorized_current = SELECT * FROM ONLY $source;\nIF $authorized_current = NONE OR $authorized_current.space_id != $space OR $authorized_current.updated_at != $authorized_updated OR $authorized_current.deleted_at != $authorized_deleted OR $authorized_current.security != $authorized_security OR $authorized_current.subjects != $authorized_subjects OR $authorized_current.subjects_state != $authorized_subjects_state { THROW 'publication:authorized_source_changed'; };\n");
        for (index, (key, expected)) in reservation.observed_operations.iter().enumerate() {
            bindings.insert(
                format!("lifecycle_original_operation_{index}"),
                control_thing(OPERATION_TABLE, key).into(),
            );
            bindings.insert(
                format!("lifecycle_original_payload_{index}"),
                expected.clone().into(),
            );
            let _ = writeln!(sql,
                "LET $lifecycle_original_row_{index} = SELECT * FROM ONLY $lifecycle_original_operation_{index};\nIF $lifecycle_original_row_{index} = NONE OR $lifecycle_original_row_{index}.space_id != $space OR $lifecycle_original_row_{index}.payload != $lifecycle_original_payload_{index} {{ THROW 'publication:lifecycle_original_operation_changed'; }};"
            );
        }
        crate::source_publication::append_authorized_document_guard(
            &mut sql,
            &mut bindings,
            space,
            source,
            request.authorized_document.as_ref(),
        )?;
        if let Some(documents) = documents {
            documents.append_guard_sql(&mut sql, &mut bindings)?;
        }
        if let Some(plan) = plan {
            append_epoch_guard(&mut sql, &mut bindings, space, &plan.observed_epoch);
            crate::event_sequence::append_preserve_sql(
                &mut sql,
                &mut bindings,
                space,
                "lifecycle_retired_events",
            )?;
            append_plan_sql(
                &mut sql,
                &mut bindings,
                space,
                plan,
                false,
                ErasureFault::None,
            )?;
            // The source row's before-image is read ahead of the transaction;
            // the authorized-source guard above fences any change to it since.
            let source_row =
                crate::canonical_commit::CanonicalRecord::load(&self.client, space, source).await?;
            crate::source_retraction_inverse::append_sql(
                &mut sql,
                &mut bindings,
                retraction_inverse(request, reservation, plan, source_row)?,
                Utc::now(),
            )?;
            sql.push_str(
                "UPDATE $source SET deleted_at = time::now(), updated_at = time::now();\n",
            );
            append_event_sql(
                &mut sql,
                &mut bindings,
                &lifecycle_event(
                    space,
                    source,
                    &reservation.after,
                    &request.authorized.envelope,
                    "source.retracted",
                    &plan.event_records,
                ),
            )?;
        }
        if let Some(release) = erasure_release(reservation)? {
            bindings.insert(
                "erasure_release".into(),
                control_thing(RELEASE_TABLE, &reservation.after.operation_id).into(),
            );
            bindings.insert(
                "erasure_release_record".into(),
                control_value(space, source, &release)?,
            );
            sql.push_str("UPSERT $erasure_release CONTENT $erasure_release_record;\n");
        }
        sql.push_str("UPDATE $prior_operation CONTENT $prior_record;\nUPDATE $head CONTENT $head_record;\nUPSERT $authorization CONTENT $authorization_record;\nCREATE $operation CONTENT $operation_record;\nCOMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    /// The backend checkpoint consumes the complete original journal.
    ///
    /// Finish
    /// every logical purge before asking it to reclaim any native generation.
    /// This method runs only under the caller's existing exclusive barrier.
    async fn purge_all_reserved_sources(
        &self,
        target: Option<(&ErasureIntent, ErasureFault)>,
    ) -> StorageResult<()> {
        let journal = self.client.erasure_journal()?;
        let reservations = crate::reference_fence::reference_reservations(&self.client).await?;
        let prior_intents = journal.intents()?;
        // An interrupted admitted owner must already have its original intent.
        // Never mint a replacement intent while closing another head's gap.
        for (space, owner) in &reservations {
            if !prior_intents
                .iter()
                .any(|intent| intent.space_id == *space && intent.intent_id == *owner)
            {
                return Err(integrity("reserved erasure has no original durable intent"));
            }
        }
        // First close every reservation-to-journal gap. An owned live erasure
        // may already have reserved a different head while awaiting this gate.
        let heads: Vec<SourceHead> = self.list_controls(HEAD_TABLE, None).await?;
        for head in heads {
            if head.lifecycle == SourceVisibility::Erasing {
                journal.record_intent(&head.space_id, &head.source_id)?;
            }
        }
        let intents = journal.intents()?;
        if let Some((target, _)) = target {
            if !intents.iter().any(|intent| intent == target) {
                return Err(integrity("physical purge has no matching durable intent"));
            }
        }
        // A Space can have one interrupted admitted owner. Resume it before
        // the other original intents, without manufacturing or clearing custody.
        let mut ordered = Vec::with_capacity(intents.len());
        let mut selected = BTreeSet::new();
        for (space, intent_id) in reservations {
            let intent = intents
                .iter()
                .find(|intent| intent.space_id == space && intent.intent_id == intent_id)
                .ok_or_else(|| integrity("reserved erasure has no original durable intent"))?;
            if !selected.insert(intent.intent_id.clone()) {
                return Err(integrity("duplicate original erasure reservation"));
            }
            ordered.push(intent);
        }
        // Native purge may have released its reference reservation before an
        // archive rewrite was interrupted. Its durable archive denial remains
        // an original owner and must finish before unrelated replay intents.
        for entry in journal.operational_archive_entries()? {
            if let crate::erasure_journal::ArchiveGenerationState::Redacting { intent_id, .. } =
                &entry.state
            {
                let intent = intents
                    .iter()
                    .find(|i| &i.intent_id == intent_id)
                    .ok_or_else(|| integrity("archive reservation has no original intent"))?;
                if selected.insert(intent.intent_id.clone()) {
                    ordered.push(intent);
                }
            }
        }
        for intent in &intents {
            if selected.insert(intent.intent_id.clone()) {
                ordered.push(intent);
            }
        }
        let mut completions = Vec::new();
        for intent in ordered {
            let fault = target
                .filter(|(original, _)| *original == intent)
                .map_or(ErasureFault::None, |(_, fault)| fault);
            let affected = Box::pin(self.client.with_erasure_reservation(
                intent,
                self.purge_reserved_source_scoped(
                    &intent.space_id,
                    &intent.source_id,
                    intent,
                    fault,
                ),
            ))
            .await?;
            if let Some(affected) = affected {
                // Retain only original identities, never a payload-bearing plan.
                completions.push((intent, affected));
            }
        }
        if intents.is_empty() {
            return Ok(());
        }
        self.client.persist_restored_state().await?;
        if target.is_some_and(|(_, fault)| fault == ErasureFault::AfterPersistence) {
            return Err(injected_fault());
        }
        for (intent, affected) in completions {
            self.client
                .with_erasure_reservation(
                    intent,
                    self.complete_erasure(&intent.space_id, &intent.source_id, &affected),
                )
                .await?;
        }
        // The existing outer barrier persists these completion receipts before
        // reopening ordinary admission; no new maintenance clock is started.
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep the source purge and its publication fences in one ordered path."
    )]
    async fn purge_reserved_source_scoped(
        &self,
        space: &str,
        source: &RecordId,
        intent: &ErasureIntent,
        fault: ErasureFault,
    ) -> StorageResult<Option<Vec<RecordId>>> {
        let journal = self.client.erasure_journal()?;
        let intent_id = &intent.intent_id;
        // Shared admission closes ownership changes during inventory and the
        // external journal fsync. An interrupted owner remains resumable.
        crate::reference_fence::reserve_reference_guard(&self.client, space, intent).await?;
        if fault == ErasureFault::AfterAdmissionReservation {
            return Err(injected_fault());
        }
        // Ordinary backups omit the private projection. Rebuild the complete
        // original-journal union before inverse writes, including prior erasures
        // whose retained anchor count predates this reserved intent.
        self.replay_space_reference_memberships(space).await?;
        // Every payload writer advances this independent Space generation,
        // including staging rows excluded from the canonical graph epoch.
        let observed_reference_generation =
            crate::reference_fence::reference_guard_revision(&self.client, space).await?;
        let head = self.head(space, source).await?;
        let inventory = self.inventory(space, true).await?;
        let source_token = BTreeSet::from([source.id()]);
        let historical_membership = journal.reference_membership(intent)?;
        let mut has_payload = false;
        for row in &inventory {
            if !RETAINED_CONTROL_TABLES.contains(&row.table.as_str())
                && (row.contains(&source_token)
                    || row.intersects_membership(journal, space, &historical_membership)?)
            {
                has_payload = true;
                break;
            }
        }
        if head.is_none() && !has_payload && journal.operational_archive_entries()?.is_empty() {
            // A backup can predate this source entirely. Keep the independently
            // durable physical-incarnation fence even without a head or payload,
            // otherwise a delayed producer could reintroduce data after Ready.
            // No source, space, head, or schema is synthesized here.
            self.install_absent_source_fence(space, source, intent, &observed_reference_generation)
                .await?;
            return Ok(None);
        }
        let planned: StorageResult<LifecyclePlan> = async {
            if fault == ErasureFault::RefusedPlan {
                return Err(conflict(SHARED_SEMANTIC_REFERENCE));
            }
            let mut plan = self.prepare_lifecycle_plan(space, source, true).await?;
            // The durable original intent also identifies replay from backups that
            // predate the lifecycle reservation or the source itself.
            self.prepare_lifecycle_support_continuations(
                space,
                source,
                &intent.intent_id,
                &mut plan,
                true,
            )
            .await?;
            Ok(plan)
        }
        .await;
        // A clean planner refusal after the reservation releases it instead of
        // wedging the space (R-A16); integrity faults stay fail-closed.
        let plan = match planned {
            Err(crate::StorageError::Conflict(code))
                if refuses_before_reservation(&crate::StorageError::Conflict(code.clone()))
                    && head
                        .as_ref()
                        .is_some_and(|head| head.lifecycle == SourceVisibility::Erasing) =>
            {
                self.release_refused_erasure(space, source, intent, &code)
                    .await?;
                return Ok(None);
            }
            planned => planned?,
        };
        // Persist the exact identities before any destructive write. A backup
        // predating every deleted row still has an independent late-write fence.
        let memberships = self.persist_plan_reference_membership(intent, &plan)?;
        if fault == ErasureFault::AfterReferenceMembership {
            return Err(injected_fault());
        }
        if head
            .as_ref()
            .is_some_and(|head| head.lifecycle == SourceVisibility::Erased)
            && plan.deletes.is_empty()
            && plan.support_deletes.is_empty()
            && plan.invalidation_deletes.is_empty()
            && plan.support_updates.is_empty()
            && plan.replacements.is_empty()
            && plan.inverse_effects.is_empty()
            && plan.extension_effects.is_empty()
        {
            self.install_reference_membership(
                space,
                intent_id,
                &memberships,
                &observed_reference_generation,
            )
            .await?;
            operational_archive::redact_selected(&self.client, intent, &plan.archive_deletes)
                .await?;
            self.remove_managed_erasure_files(space, source).await?;
            return Ok(None);
        }
        self.commit_physical_purge(
            space,
            source,
            intent_id,
            &plan,
            head.as_ref(),
            &memberships,
            &observed_reference_generation,
            fault,
        )
        .await?;
        if fault == ErasureFault::AfterPurge {
            return Err(injected_fault());
        }
        operational_archive::redact_selected(&self.client, intent, &plan.archive_deletes).await?;
        self.remove_managed_erasure_files(space, source).await?;
        Ok(Some(plan.event_records))
    }

    async fn replay_space_reference_memberships(&self, space: &str) -> StorageResult<()> {
        let journal = self.client.erasure_journal()?;
        let mut memberships = BTreeSet::new();
        for intent in journal
            .intents()?
            .into_iter()
            .filter(|intent| intent.space_id == space)
        {
            memberships.extend(journal.reference_membership(&intent)?);
        }
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    crate::reference_fence::project_reference_membership_tx(
                        tx,
                        space,
                        journal.identity(),
                        journal.reference_key_fingerprint(),
                        &memberships,
                    )
                })
                .await;
        }
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        let mut bindings = BTreeMap::new();
        crate::reference_fence::append_reference_membership_sql(
            &mut sql,
            &mut bindings,
            space,
            journal.identity(),
            journal.reference_key_fingerprint(),
            &memberships,
        )?;
        sql.push_str("COMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    fn persist_plan_reference_membership(
        &self,
        intent: &ErasureIntent,
        plan: &LifecyclePlan,
    ) -> StorageResult<BTreeSet<String>> {
        let journal = self.client.erasure_journal()?;
        let mut identities = vec![crate::surreal::thing_from_record_id(&intent.source_id)];
        for row in plan
            .deletes
            .iter()
            .chain(&plan.support_deletes)
            .chain(&plan.invalidation_deletes)
        {
            identities.push(row.physical_identity()?);
        }
        for effect in &plan.inverse_effects {
            if effect.after.is_none() {
                if let Some(before) = &effect.before {
                    identities.push(crate::surreal::thing_from_record_id(&before.base().id));
                }
            }
        }
        for effect in &plan.extension_effects {
            if effect.after.is_none() {
                identities.push(effect.id.clone());
            }
        }
        identities.extend(plan.archive_deletes.identities());
        // Tokenize identities, never whole payloads: an erased row may cite a
        // surviving independently supported record that must remain writable.
        let memberships = identities
            .iter()
            .map(|identity| {
                crate::reference_fence::reference_identity_token(
                    journal.identity(),
                    &intent.space_id,
                    journal.reference_key_bytes(),
                    identity,
                )
            })
            .collect::<StorageResult<BTreeSet<_>>>()?;
        journal.record_reference_membership(intent, &memberships)?;
        journal.reference_membership(intent)
    }

    async fn install_reference_membership(
        &self,
        space: &str,
        intent_id: &str,
        memberships: &BTreeSet<String>,
        observed_generation: &crate::reference_fence::ReferenceGuardRevision,
    ) -> StorageResult<()> {
        let journal = self.client.erasure_journal()?;
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    crate::reference_fence::check_reference_guard_revision_tx(
                        tx,
                        observed_generation,
                    )?;
                    crate::reference_fence::project_reference_membership_tx(
                        tx,
                        space,
                        journal.identity(),
                        journal.reference_key_fingerprint(),
                        memberships,
                    )?;
                    crate::reference_fence::release_reference_guard_tx(tx, space, intent_id)
                })
                .await;
        }
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        let mut bindings = BTreeMap::new();
        crate::reference_fence::append_reference_guard_revision_sql(
            &mut sql,
            &mut bindings,
            observed_generation,
        )?;
        crate::reference_fence::append_reference_membership_sql(
            &mut sql,
            &mut bindings,
            space,
            journal.identity(),
            journal.reference_key_fingerprint(),
            memberships,
        )?;
        crate::reference_fence::append_release_reference_guard_sql(
            &mut sql,
            &mut bindings,
            space,
            intent_id,
        )?;
        sql.push_str("COMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    async fn install_absent_source_fence(
        &self,
        space: &str,
        source: &RecordId,
        intent: &ErasureIntent,
        observed_generation: &crate::reference_fence::ReferenceGuardRevision,
    ) -> StorageResult<()> {
        let journal = self.client.erasure_journal()?;
        let memberships =
            self.persist_plan_reference_membership(intent, &LifecyclePlan::default())?;
        let intent_id = &intent.intent_id;
        let key = stable_key(&[space, &source.to_string(), &source.id().to_string()]);
        let row = serde_json::json!({
            "id": format!("source_tombstone_ref:{key}"), "space_id": space,
            "source_id": source.to_string(), "token": source.id().to_string(), "intent_id": intent_id,
        });
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    crate::reference_fence::check_reference_guard_revision_tx(
                        tx,
                        observed_generation,
                    )?;
                    tx.upsert_extension_row("source_tombstone_ref", row.clone())?;
                    crate::reference_fence::project_reference_membership_tx(
                        tx,
                        space,
                        journal.identity(),
                        journal.reference_key_fingerprint(),
                        &memberships,
                    )?;
                    crate::reference_fence::release_reference_guard_tx(tx, space, intent_id)
                })
                .await;
        }
        let mut native = crate::surreal::json_to_surreal(row)?;
        if let Value::Object(object) = &mut native {
            object.remove("id");
        }
        let mut sql = String::from("BEGIN TRANSACTION; IF (SELECT VALUE version FROM ONLY publication_schema:canonical) != 1 { THROW 'publication:canonical_schema_missing'; };\n");
        let mut bindings = crate::bindings! { "id" => control_thing("source_tombstone_ref", &key), "row" => native };
        crate::reference_fence::append_reference_guard_revision_sql(
            &mut sql,
            &mut bindings,
            observed_generation,
        )?;
        sql.push_str("UPSERT $id CONTENT $row;\n");
        crate::reference_fence::append_reference_membership_sql(
            &mut sql,
            &mut bindings,
            space,
            journal.identity(),
            journal.reference_key_fingerprint(),
            &memberships,
        )?;
        crate::reference_fence::append_release_reference_guard_sql(
            &mut sql,
            &mut bindings,
            space,
            intent_id,
        )?;
        sql.push_str("COMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    #[allow(
        clippy::too_many_lines,
        reason = "Physical deletion and durable completion must remain inside the caller-held erasure reservation and each backend transaction; retain their complete ordered write phase."
    )]
    #[allow(
        clippy::too_many_arguments,
        reason = "The purge boundary separately binds source, journal intent, reservation, membership, and cancellation authority; preserve these typed inputs and their lifetimes."
    )]
    async fn commit_physical_purge(
        &self,
        space: &str,
        source: &RecordId,
        intent_id: &str,
        plan: &LifecyclePlan,
        old_head: Option<&SourceHead>,
        memberships: &BTreeSet<String>,
        observed_reference_generation: &crate::reference_fence::ReferenceGuardRevision,
        fault: ErasureFault,
    ) -> StorageResult<()> {
        let journal = self.client.erasure_journal()?;
        let mut head = old_head.cloned();
        if let Some(head) = &mut head {
            head.lifecycle = SourceVisibility::Erasing;
            head.published_revision = None;
            head.desired_revision = None;
            head.updated_at = Utc::now();
            // Journal replay can load an older Active generation; rotate it once.
            if old_head.is_some_and(|old| {
                old.lifecycle != SourceVisibility::Erasing
                    && old.lifecycle != SourceVisibility::Erased
            }) {
                head.generation = Uuid::new_v4().to_string();
            }
        }
        if let Some(store) = self.client.embedded_store() {
            return store.mutate(|tx| {
                crate::reference_fence::check_reference_guard_revision_tx(tx, observed_reference_generation)?;
                check_epoch(tx, space, &plan.observed_epoch)?;
                let current: Option<SourceHead> = read_control_tx(tx, HEAD_TABLE, &head_key(space, source), space)?;
                if current.as_ref() != old_head { return Err(conflict("conflict_generation")); }
                crate::event_sequence::preserve_tx(tx, space)?;
                apply_plan_tx(tx, space, plan, true, fault)?;
                for asset in &plan.media_assets {
                    write_control_tx(tx, "source_erasure_files", &stable_key(&[space, &source.to_string(), &asset.to_string()]), space, source, &ErasureFile { asset_id: asset.clone() })?;
                }
                if let Some(head) = &head {
                    write_control_tx(tx, HEAD_TABLE, &head_key(space, source), space, source, head)?;
                }
                sanitize_operations_tx(tx, space, source, false)?;
                // Permanent fences are inserted after reconciliation, so cleanup
                // writes cannot trip the exact guard they are installing.
                for token in &plan.removed {
                    tx.upsert_extension_row("source_tombstone_ref", serde_json::json!({
                        "id": format!("source_tombstone_ref:{}", stable_key(&[space, &source.to_string(), &token.to_string()])),
                        "space_id": space, "source_id": source.to_string(), "token": token.to_string(), "intent_id": intent_id,
                    }))?;
                }
                crate::reference_fence::project_reference_membership_tx(tx, space, journal.identity(), journal.reference_key_fingerprint(), memberships)?;
                crate::reference_fence::release_reference_guard_tx(tx, space, intent_id)
            }).await;
        }
        let mut bindings = crate::bindings! { "space" => space, "head" => control_thing(HEAD_TABLE, &head_key(space, source)), "old_head" => old_head.map_or(Ok(Value::None), |head| encode_payload(head).map(Value::from))? };
        let mut sql = String::from("BEGIN TRANSACTION;\nIF (SELECT VALUE payload FROM ONLY $head) != $old_head { THROW 'publication:conflict_generation'; };\n");
        crate::reference_fence::append_reference_guard_revision_sql(
            &mut sql,
            &mut bindings,
            observed_reference_generation,
        )?;
        append_epoch_guard(&mut sql, &mut bindings, space, &plan.observed_epoch);
        crate::event_sequence::append_preserve_sql(
            &mut sql,
            &mut bindings,
            space,
            "purge_retired_events",
        )?;
        // The reverse index holds the purged rows' own links and erased-identity
        // targets of earlier deletes; both go in this same transaction.
        let erased_targets = erased_reference_targets(journal, space, plan)?;
        crate::reference_targets::append_purge_prelude_sql(
            &mut sql,
            &mut bindings,
            &erased_targets,
        );
        append_plan_sql(&mut sql, &mut bindings, space, plan, true, fault)?;
        let purged = purged_native_ids(plan);
        crate::reference_targets::append_purge_sql(&mut sql, &mut bindings, &purged);
        for (index, asset) in plan.media_assets.iter().enumerate() {
            bindings.insert(
                format!("asset_id_{index}"),
                control_thing(
                    "source_erasure_files",
                    &stable_key(&[space, &source.to_string(), &asset.to_string()]),
                )
                .into(),
            );
            bindings.insert(
                format!("asset_row_{index}"),
                control_value(
                    space,
                    source,
                    &ErasureFile {
                        asset_id: asset.clone(),
                    },
                )?,
            );
            let _ = writeln!(sql, "UPSERT $asset_id_{index} CONTENT $asset_row_{index};");
        }
        if let Some(head) = &head {
            bindings.insert("head_record".into(), control_value(space, source, head)?);
            sql.push_str("UPDATE $head CONTENT $head_record;\n");
        }
        self.append_sanitized_operations(&mut sql, &mut bindings, space, source, false)
            .await?;
        for (index, token) in plan.removed.iter().enumerate() {
            bindings.insert(
                format!("tombstone_{index}"),
                control_thing(
                    "source_tombstone_ref",
                    &stable_key(&[space, &source.to_string(), &token.to_string()]),
                )
                .into(),
            );
            bindings.insert(format!("tombstone_record_{index}"), crate::surreal::json_to_surreal(serde_json::json!({"space_id":space,"source_id":source.to_string(),"token":token.to_string(),"intent_id":intent_id}))?);
            let _ = writeln!(
                sql,
                "UPSERT $tombstone_{index} CONTENT $tombstone_record_{index};"
            );
        }
        crate::reference_fence::append_reference_membership_sql(
            &mut sql,
            &mut bindings,
            space,
            journal.identity(),
            journal.reference_key_fingerprint(),
            memberships,
        )?;
        crate::reference_fence::append_release_reference_guard_sql(
            &mut sql,
            &mut bindings,
            space,
            intent_id,
        )?;
        sql.push_str("COMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }

    async fn append_sanitized_operations(
        &self,
        sql: &mut String,
        bindings: &mut BTreeMap<String, Value>,
        space: &str,
        source: &RecordId,
        complete: bool,
    ) -> StorageResult<()> {
        let operations: Vec<StoredOperation> =
            self.list_controls(OPERATION_TABLE, Some(space)).await?;
        for (index, mut operation) in operations
            .into_iter()
            .filter(|operation| operation.receipt.source_id == *source)
            .enumerate()
        {
            sanitize_operation(&mut operation, complete);
            bindings.insert(
                format!("sanitize_operation_id_{index}"),
                control_thing(OPERATION_TABLE, &operation.receipt.operation_id).into(),
            );
            bindings.insert(
                format!("sanitize_operation_row_{index}"),
                control_value(space, source, &operation)?,
            );
            let _ =
                writeln!(sql,
                "UPDATE $sanitize_operation_id_{index} CONTENT $sanitize_operation_row_{index};"
            );
        }
        Ok(())
    }

    async fn complete_erasure(
        &self,
        space: &str,
        source: &RecordId,
        affected: &[RecordId],
    ) -> StorageResult<()> {
        let Some(mut head) = self.head(space, source).await? else {
            return Ok(());
        };
        head.lifecycle = SourceVisibility::Erased;
        head.desired_revision = None;
        head.published_revision = None;
        head.updated_at = Utc::now();
        let envelope = self
            .authorization(space, source)
            .await?
            .filter(|envelope| envelope.space_id == space && envelope.source_id == *source)
            .ok_or_else(|| integrity("erased source missing retained authorization"))?;
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    sanitize_operations_tx(tx, space, source, true)?;
                    write_control_tx(
                        tx,
                        HEAD_TABLE,
                        &head_key(space, source),
                        space,
                        source,
                        &head,
                    )?;
                    append_event_tx(
                        tx,
                        lifecycle_event(space, source, &head, &envelope, "source.erased", affected),
                    )?;
                    Ok(())
                })
                .await;
        }
        let mut bindings = crate::bindings! { "space" => space, "head" => control_thing(HEAD_TABLE, &head_key(space, source)), "head_record" => control_value(space, source, &head)? };
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        self.append_sanitized_operations(&mut sql, &mut bindings, space, source, true)
            .await?;
        sql.push_str("UPDATE $head CONTENT $head_record;\n");
        append_event_sql(
            &mut sql,
            &mut bindings,
            &lifecycle_event(space, source, &head, &envelope, "source.erased", affected),
        )?;
        sql.push_str("COMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }
}

fn sanitize_operation(operation: &mut StoredOperation, complete: bool) {
    operation.has_review_record = false;
    operation.receipt.desired_revision = None;
    operation.receipt.published_revision = None;
    operation.receipt.error_code = None;
    if matches!(
        operation.receipt.state,
        OperationState::Erasing | OperationState::Erased
    ) {
        operation.receipt.state = if complete {
            OperationState::Erased
        } else {
            OperationState::Erasing
        };
        if complete {
            operation.receipt.completed_at.get_or_insert_with(Utc::now);
        } else if operation.receipt.state == OperationState::Erasing {
            operation.receipt.completed_at = None;
        }
    } else {
        operation.receipt.state = OperationState::Superseded;
        operation.receipt.completed_at.get_or_insert_with(Utc::now);
    }
}

fn sanitize_operations_tx(
    tx: &mut EmbeddedMutation<'_>,
    space: &str,
    source: &RecordId,
    complete: bool,
) -> StorageResult<()> {
    for (key, row) in tx.scan_extension_rows(OPERATION_TABLE)? {
        if row_space(&row) != Some(space)
            || row.get("source_id").and_then(serde_json::Value::as_str)
                != Some(source.to_string().as_str())
        {
            continue;
        }
        let mut operation: StoredOperation = decode_payload(
            row.get("payload")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| integrity("operation missing payload"))?,
        )?;
        sanitize_operation(&mut operation, complete);
        let key = key
            .strip_prefix("source_operation:")
            .ok_or_else(|| integrity("invalid source operation key"))?;
        write_control_tx(tx, OPERATION_TABLE, key, space, source, &operation)?;
    }
    Ok(())
}

fn check_epoch(tx: &EmbeddedMutation<'_>, space: &str, observed: &str) -> StorageResult<()> {
    if epoch_tx(tx, space)?.as_deref() != Some(observed) {
        return Err(conflict("canonical_epoch_changed"));
    }
    Ok(())
}

fn append_epoch_guard(
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
    space: &str,
    epoch: &str,
) {
    bindings.insert(
        "epoch_id".into(),
        control_thing("canonical_epoch", space).into(),
    );
    bindings.insert("observed_epoch".into(), epoch.into());
    sql.push_str("IF (SELECT VALUE epoch FROM ONLY $epoch_id) != $observed_epoch { THROW 'publication:canonical_epoch_changed'; };\nUPDATE $epoch_id SET epoch = <string>rand::uuid();\n");
}

fn apply_plan_tx(
    tx: &mut EmbeddedMutation<'_>,
    space: &str,
    plan: &LifecyclePlan,
    physical: bool,
    fault: ErasureFault,
) -> StorageResult<()> {
    if let Some(survival) = &plan.contact_survival {
        survival.check_tx(tx)?;
    }
    if let Some(continuations) = &plan.support_continuations {
        continuations.check_tx(tx)?;
    }
    crate::canonical_extension::apply_extension_effects_tx(tx, space, &plan.extension_effects)?;
    for effect in &plan.inverse_effects {
        match (&effect.before, &effect.after) {
            (_, Some(after)) => after.put(tx, effect.before.is_none())?,
            (Some(before), None) => before.delete(tx)?,
            (None, None) => return Err(integrity("empty source decision inverse")),
        }
    }
    for record in &plan.replacements {
        record.put(tx, false)?;
    }
    for support in &plan.support_updates {
        crate::canonical_commit::write_existing_support_tx(tx, support)?;
    }
    if let Some(continuations) = &plan.support_continuations {
        continuations.write_tx(tx)?;
    }
    let mut deleted = false;
    for row in plan
        .deletes
        .iter()
        .chain(&plan.support_deletes)
        .chain(&plan.invalidation_deletes)
    {
        if physical
            || row.table == "source_effect_support"
            || plan
                .invalidation_deletes
                .iter()
                .any(|invalid| invalid.physical_key() == row.physical_key())
        {
            if let Some(id) = &row.record_id {
                tx.hard_delete_raw_row(
                    TableName::from_str(&row.table)
                        .map_err(|error| integrity(&error.to_string()))?,
                    space,
                    id,
                )?;
            } else {
                tx.hard_delete_extension_row(&row.table, &row.key, space)?;
            }
            if !deleted && fault == ErasureFault::DuringPurge {
                return Err(injected_fault());
            }
            deleted = true;
        }
    }
    Ok(())
}

/// Native ids of every row a physical purge deletes: plan, support and
/// invalidation deletes, inverses and extension effects without a postimage.
/// Their own reverse-index rows go with them, even when a walk bound left a row
/// incomplete without its own target (the candidate clause cannot see it).
/// Surviving rows are excluded: a re-related edge's fresh target row stays.
fn purged_native_ids(plan: &LifecyclePlan) -> Vec<Thing> {
    let mut ids = plan
        .deletes
        .iter()
        .chain(&plan.support_deletes)
        .chain(&plan.invalidation_deletes)
        .filter_map(|row| row.native_id.clone())
        .collect::<Vec<_>>();
    ids.extend(
        plan.inverse_effects
            .iter()
            .filter(|effect| effect.after.is_none())
            .filter_map(|effect| effect.before.as_ref())
            .map(|row| crate::surreal::thing_from_record_id(&row.base().id)),
    );
    ids.extend(
        plan.extension_effects
            .iter()
            .filter(|effect| effect.after.is_none())
            .map(|effect| effect.id.clone()),
    );
    ids.sort_by_key(ToString::to_string);
    ids.dedup();
    ids
}

#[allow(
    clippy::too_many_lines,
    reason = "This transaction fragment emits lifecycle guards, inverse writes, and dependent cleanup in a fixed order using shared bindings; keep the complete fragment auditable."
)]
fn append_plan_sql(
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
    space: &str,
    plan: &LifecyclePlan,
    physical: bool,
    fault: ErasureFault,
) -> StorageResult<()> {
    if let Some(survival) = &plan.contact_survival {
        survival.append_guard_sql(sql, bindings)?;
    }
    if let Some(continuations) = &plan.support_continuations {
        continuations.append_guard_sql(sql, bindings)?;
    }
    crate::canonical_extension::append_extension_effects_sql(
        sql,
        bindings,
        space,
        &plan.extension_effects,
    )?;
    for (index, effect) in plan.inverse_effects.iter().enumerate() {
        let row = effect
            .after
            .as_ref()
            .or(effect.before.as_ref())
            .ok_or_else(|| integrity("empty source decision inverse"))?;
        bindings.insert(
            format!("inverse_id_{index}"),
            crate::surreal::thing_from_record_id(&row.base().id).into(),
        );
        if let Some(after) = &effect.after {
            bindings.insert(format!("inverse_record_{index}"), after.native()?);
            if let CanonicalRecord::Rel(rel) = after {
                // SurrealDB 2.6 rejects UPSERT on TYPE RELATION tables. An
                // unchanged edge can be updated; absent or moved edges need
                // RELATE so the native edge keys match the canonical endpoints.
                let moved_endpoints = matches!(
                    effect.before.as_ref(),
                    Some(CanonicalRecord::Rel(before))
                        if before.subject != rel.subject || before.object != rel.object
                );
                if effect.before.is_none() || moved_endpoints {
                    if moved_endpoints {
                        let _ = writeln!(sql, "DELETE $inverse_id_{index};");
                    }
                    bindings.insert(
                        format!("inverse_subject_{index}"),
                        crate::surreal::thing_from_record_id(rel.subject.id()).into(),
                    );
                    bindings.insert(
                        format!("inverse_object_{index}"),
                        crate::surreal::thing_from_record_id(rel.object.id()).into(),
                    );
                    let _ = writeln!(sql,
                        "RELATE $inverse_subject_{index}->$inverse_id_{index}->$inverse_object_{index} CONTENT $inverse_record_{index};"
                    );
                } else {
                    let _ = writeln!(
                        sql,
                        "UPDATE $inverse_id_{index} CONTENT $inverse_record_{index};"
                    );
                }
            } else {
                let _ = writeln!(
                    sql,
                    "UPSERT $inverse_id_{index} CONTENT $inverse_record_{index};"
                );
            }
        } else {
            let _ = writeln!(sql, "DELETE $inverse_id_{index} WHERE space_id = $space;");
        }
    }
    for (index, record) in plan.replacements.iter().enumerate() {
        bindings.insert(
            format!("replacement_id_{index}"),
            crate::surreal::thing_from_record_id(&record.base().id).into(),
        );
        bindings.insert(format!("replacement_row_{index}"), record.native()?);
        let _ = writeln!(
            sql,
            "UPDATE $replacement_id_{index} CONTENT $replacement_row_{index};"
        );
    }
    for (index, support) in plan.support_updates.iter().enumerate() {
        crate::canonical_commit::append_existing_support_sql(
            sql,
            bindings,
            &format!("surviving_support_{index}"),
            support,
        )?;
    }
    if let Some(continuations) = &plan.support_continuations {
        continuations.append_write_sql(sql, bindings)?;
    }
    let mut deleted = false;
    for (index, row) in plan
        .deletes
        .iter()
        .chain(&plan.support_deletes)
        .chain(&plan.invalidation_deletes)
        .enumerate()
    {
        if !physical
            && row.table != "source_effect_support"
            && !plan
                .invalidation_deletes
                .iter()
                .any(|invalid| invalid.physical_key() == row.physical_key())
        {
            continue;
        }
        let id = row
            .native_id
            .clone()
            .ok_or_else(|| integrity("Surreal erasure row missing native id"))?;
        bindings.insert(format!("delete_id_{index}"), id.into());
        let _ = writeln!(sql, "DELETE $delete_id_{index} WHERE space_id = $space;");
        if !deleted && fault == ErasureFault::DuringPurge {
            sql.push_str("THROW 'publication:injected_source_erasure_fault';\n");
        }
        deleted = true;
    }
    let _ = space;
    Ok(())
}

fn lifecycle_event(
    space: &str,
    source: &RecordId,
    head: &SourceHead,
    envelope: &SourceAuthorizationEnvelope,
    event_type: &str,
    affected: &[RecordId],
) -> SystemEvent {
    let id = RecordId::new(
        TableName::SystemEvent,
        Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("{}:{event_type}", head.operation_id).as_bytes(),
        ),
    );
    let records = std::iter::once(source).chain(affected).map(|id| serde_json::json!({"id":id,"table":id.table().as_str(),"op":if id == source {"delete"} else {"update"}})).collect::<Vec<_>>();
    let mut base = BaseFields::new(id, space.into(), "source-lifecycle".into());
    base.security = envelope.security.clone();
    base.subjects.clone_from(&envelope.subjects);
    base.subjects_state = envelope.subjects_state;
    SystemEvent {
        base,
        seq: 0,
        event_type: event_type.into(),
        payload: serde_json::json!({"space_id":space,"source_id":source,"operation_id":head.operation_id,"records":records}),
    }
}

fn append_event_tx(tx: &mut EmbeddedMutation<'_>, mut event: SystemEvent) -> StorageResult<()> {
    if tx
        .get::<SystemEvent>(&event.base.space_id, &event.base.id, true)?
        .is_some()
    {
        return Ok(());
    }
    event.seq = crate::event_sequence::reserve_tx(tx, &event.base.space_id, 0, 1)?
        .checked_add(1)
        .ok_or_else(|| integrity("outbox sequence exhausted"))?;
    tx.create(event)?;
    Ok(())
}

fn append_event_sql(
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
    event: &SystemEvent,
) -> StorageResult<()> {
    bindings.insert(
        "event_id".into(),
        crate::surreal::thing_from_record_id(&event.base.id).into(),
    );
    bindings.insert(
        "event_record".into(),
        crate::SystemEventRepository::system_event_to_value(event)?,
    );
    sql.push_str("IF (SELECT * FROM ONLY $event_id) = NONE {\n");
    let sequence = crate::event_sequence::append_reserve_sql(
        sql,
        bindings,
        &event.base.space_id,
        "lifecycle_event",
        0,
        1,
    )?;
    let _ = writeln!(sql,"CREATE $event_id CONTENT object::from_entries(array::concat(object::entries($event_record), [['seq', {sequence} + 1]])); }};");
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ErasureFile {
    asset_id: RecordId,
}

impl SourcePublicationRepository {
    async fn remove_managed_erasure_files(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<()> {
        let rows = self.inventory(space, false).await?;
        for row in rows.iter().filter(|row| {
            row.table == "source_erasure_files"
                && row
                    .value
                    .get("source_id")
                    .and_then(serde_json::Value::as_str)
                    == Some(source.to_string().as_str())
        }) {
            let file: ErasureFile = decode_payload(
                row.value
                    .get("payload")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| integrity("erasure file receipt missing payload"))?,
            )?;
            if file.asset_id.table() != TableName::MediaAsset {
                return Err(integrity("invalid erasure asset table"));
            }
            let path = elephant_types::records::media_asset::managed_asset_path(&file.asset_id);
            let parent = path
                .parent()
                .ok_or_else(|| integrity("managed asset parent missing"))?;
            if let Ok(metadata) = std::fs::symlink_metadata(parent) {
                if metadata.file_type().is_symlink() {
                    return Err(integrity("managed asset parent is a symlink"));
                }
            }
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) if !metadata.is_file() || metadata.file_type().is_symlink() => {
                    return Err(integrity("managed asset is not a regular file"))
                }
                Ok(_) => {
                    std::fs::remove_file(&path).map_err(crate::durability_io::io_error)?;
                    crate::durability_io::sync_directory(parent)?;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(crate::durability_io::io_error(error)),
            }
            if let Some(store) = self.client.embedded_store() {
                store
                    .mutate(|tx| {
                        tx.hard_delete_extension_row(&row.table, &row.key, space)?;
                        Ok(())
                    })
                    .await?;
            } else {
                self.client.query_bind_checked("DELETE $row WHERE space_id = $space", crate::bindings! { "row" => row.native_id.clone().ok_or_else(|| integrity("erasure file missing native id"))?, "space" => space }).await?;
            }
        }
        Ok(())
    }
}

fn canonical_row_json(record: &CanonicalRecord) -> StorageResult<serde_json::Value> {
    serde_json::to_value(record)
        .map_err(|error| integrity(&error.to_string()))?
        .get("record")
        .cloned()
        .ok_or_else(|| integrity("canonical inverse has no record"))
}

fn normalized_native_key(id: &Thing) -> String {
    let displayed = id.to_string();
    if crate::canonical_extension::validate_extension_table(&id.tb).is_ok() {
        // Arbitrary extension String/Number/Uuid keys retain their native type.
        // Core/control UUID identities keep their established RecordId spelling.
        return displayed;
    }
    // Private String UUID keys are displayed with SurrealQL quoting. Keeping
    // that quoting as key data would make a later control_thing reconstruction
    // delete a different physical record. Read the original typed identity;
    // extension and non-UUID keys retain their existing exact representation.
    let uuid = match &id.id {
        surrealdb::sql::Id::String(value) => Uuid::parse_str(value).ok(),
        surrealdb::sql::Id::Uuid(value) => Some(Uuid::from_bytes(*value.as_bytes())),
        _ => None,
    };
    uuid.map_or(displayed, |uuid| format!("{}:{uuid}", id.tb))
}

#[cfg(test)]
#[path = "source_lifecycle_tests.rs"]
mod tests;

// Shared exact row gate for administrative managed archive readers. Ordinary
// source/record ABAC remains the caller's responsibility.
pub(crate) fn verify_archive_erasure_access(
    journal: &crate::erasure_journal::ErasureJournal,
    archive: &crate::historical_operational_archive::VerifiedArchive,
) -> StorageResult<()> {
    operational_archive::verify_erasure_access(journal, archive)
}

#[cfg(test)]
#[path = "source_lifecycle_source_pair_tests.rs"]
mod source_pair_tests;

// Shared membership is not payload ownership. Only actual before/after changes
// enter this check. Explicit erased references are already selected by the
// existing closure; ambiguous unselected historical payload is never deleted
// merely because its current logical record is shared or was invalidated.
fn validate_source_pair_sanitization(
    rows: &[InventoryRow],
    plan: &LifecyclePlan,
    selected: &BTreeSet<(String, String)>,
) -> StorageResult<()> {
    let mut changed = plan
        .replacements
        .iter()
        .map(|record| record.base().id.clone())
        .collect::<BTreeSet<_>>();
    for effect in &plan.inverse_effects {
        if let (Some(before), Some(after)) = (&effect.before, &effect.after) {
            if before.fingerprint()? != after.fingerprint()? {
                changed.insert(after.base().id.clone());
            }
        }
    }
    for row in rows {
        if row.table != crate::historical_source_pair::TABLE
            || row.value.get("kind").and_then(serde_json::Value::as_str) != Some("version")
            || selected.contains(&row.physical_key())
        {
            continue;
        }
        let logical = source_pair_logical_record(row)?;
        if changed.contains(&logical) {
            return Err(conflict("source_pair_erasure_ownership_unresolved"));
        }
    }
    Ok(())
}

fn source_pair_logical_record(row: &InventoryRow) -> StorageResult<RecordId> {
    let logical = row
        .value
        .get("logical_record")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| integrity("source pair lacks logical erasure identity"))?;
    let native = surrealdb::sql::thing(logical)
        .map_err(|_| integrity("source pair has invalid native logical erasure identity"))?;
    crate::surreal::record_id_from_thing(&native)
        .map_err(|_| integrity("source pair has unsupported logical erasure identity"))
}
