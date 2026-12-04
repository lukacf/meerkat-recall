//! Reverse reference index for the indexed finalize closure.
//!
//! Every covered payload table carries a `reference_targets_index` event that
//! keeps one `reference_targets` row per payload row: the keyed HMAC targets of
//! everything the lifecycle closure can match that row against
//! (`recall::reference_targets`). A non-physical closure then reads only the rows
//! whose targets meet its removed set, instead of the whole space inventory.
//!
//! This module currently holds the mode, the index schema and its install and
//! remove path, the stored state and the purge statements of physical erasure.
//! The reader of the index (the indexed closure), its rebuild and the
//! collection of stale rows are a separate change; until then `shadow` and
//! `indexed` maintain the index and every plan still scans.
//!
//! `RECALL_FINALIZE_CLOSURE` selects the closure: `scan` (default, the original
//! whole-inventory closure; no index tables or events exist), `shadow` (both
//! closures run, the scan result is used and any difference is logged) or
//! `indexed`. SurrealDB only: the embedded backend always scans.
//!
//! Index currency lives in the database, never in a process: the
//! `reference_targets_state:current` row holds the format `version`, an index
//! `generation`, whether that generation is `ready`, and the `tables` whose
//! events are installed. Every action that can leave rows unindexed (a new
//! covered table, a restore, scan-mode removal, a rebuild start) moves the
//! generation and clears `ready`; a rebuild marks its own generation ready only
//! if nothing moved it meanwhile. An indexed plan captures the state before its
//! first read and requires the identical state after its last.
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use surrealdb::sql::{Thing, Value};

use crate::{StorageClient, StorageError, StorageResult};

/// Operator setting selecting the lifecycle closure (`scan`, `shadow`, `indexed`).
pub const MODE_ENV: &str = "RECALL_FINALIZE_CLOSURE";
const TABLE: &str = "erasure_reference_targets";
const STATE_TABLE: &str = "erasure_reference_targets_state";
/// Target format version. Bump whenever `recall::reference_targets` output for
/// the same row can change (the pinned target vectors in the core and storage
/// tests change with it): a stored state of another version is never used and
/// a rebuild recomputes every row.
const STATE_VERSION: i64 = 1;
const EVENT: &str = "reference_targets_index";

/// Which closure a non-physical lifecycle plan uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosureMode {
    /// The original whole-inventory closure; no index exists.
    Scan,
    /// Both closures; the scan plan is used and differences are logged.
    Shadow,
    /// Only rows whose reverse-index targets meet the removed set are read.
    Indexed,
}

fn parse_mode(value: Option<&str>) -> ClosureMode {
    match value.map(str::trim) {
        Some("shadow") => ClosureMode::Shadow,
        Some("indexed") => ClosureMode::Indexed,
        Some("scan" | "") | None => ClosureMode::Scan,
        Some(other) => {
            tracing::warn!(value = other, "unknown {MODE_ENV}; using scan");
            ClosureMode::Scan
        }
    }
}

/// The process-wide closure mode, read once.
#[must_use]
pub fn closure_mode() -> ClosureMode {
    static MODE: OnceLock<ClosureMode> = OnceLock::new();
    #[cfg(test)]
    if let Some(mode) = tests::mode_override() {
        return mode;
    }
    *MODE.get_or_init(|| parse_mode(std::env::var(MODE_ENV).ok().as_deref()))
}

/// Per-process helpers only; index currency is in the database.
#[derive(Debug, Default)]
pub struct State {
    disable_attempted: AtomicBool,
}

fn query_error(error: impl std::fmt::Display) -> StorageError {
    StorageError::DataIntegrityError(error.to_string())
}

/// Tables whose rows the non-physical closure can never select, or that are
/// the index itself. Everything else that the inventory can read is covered.
/// The index's own tables, never part of a lifecycle inventory.
pub(crate) fn index_table(table: &str) -> bool {
    table == TABLE || table == STATE_TABLE
}

pub(crate) fn exempt(table: &str) -> bool {
    index_table(table)
        || table == "source_effect_support"
        || crate::source_lifecycle::retained_control_table(table)
        || crate::source_lifecycle::physical_only_table(table)
}

fn valid_table(table: &str) -> StorageResult<()> {
    if table.is_empty()
        || !table
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(StorageError::DataIntegrityError(
            "invalid reference target table".into(),
        ));
    }
    Ok(())
}

fn event_sql(table: &str) -> String {
    format!(
        "DEFINE EVENT OVERWRITE {EVENT} ON TABLE {table} WHEN $event IN ['CREATE','UPDATE'] THEN {{ fn::recall_reference_targets_write($after, $event = 'CREATE'); }};\n"
    )
}

fn remove_event_sql(table: &str) -> String {
    format!("REMOVE EVENT IF EXISTS {EVENT} ON TABLE {table};\n")
}

/// Index definitions named by the target format version, so a format change
/// installs new indexes instead of hiding behind IF NOT EXISTS.
fn index_names() -> (String, String) {
    (
        format!("{TABLE}_targets_v{STATE_VERSION}"),
        format!("{TABLE}_incomplete_v{STATE_VERSION}"),
    )
}

fn schema_sql() -> String {
    let (targets, incomplete) = index_names();
    let mut sql = format!(
        "DEFINE TABLE IF NOT EXISTS {TABLE} SCHEMALESS;\n\
         DEFINE INDEX IF NOT EXISTS {targets} ON {TABLE} FIELDS targets;\n\
         DEFINE INDEX IF NOT EXISTS {incomplete} ON {TABLE} FIELDS complete, space_id;\n\
         DEFINE TABLE IF NOT EXISTS {STATE_TABLE} SCHEMALESS;\n"
    );
    let mut older = 1;
    while older < STATE_VERSION {
        let _ = writeln!(
            sql,
            "REMOVE INDEX IF EXISTS {TABLE}_targets_v{older} ON {TABLE};\nREMOVE INDEX IF EXISTS {TABLE}_incomplete_v{older} ON {TABLE};"
        );
        older += 1;
    }
    sql.push_str(include_str!(
        "../../migrations/sql/049_reference_targets.surql"
    ));
    sql
}

/// The stored index state, the database's tables and which covered tables
/// actually carry the index event, read together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexSnapshot {
    version: Option<i64>,
    generation: Option<String>,
    ready: bool,
    covered: BTreeSet<String>,
    tables: BTreeSet<String>,
    /// Covered tables whose `reference_targets_index` event exists now.
    with_event: BTreeSet<String>,
}

// The indexed closure is the reader of `usable`; until it exists only the
// tests of this module ask whether a state could be used.
#[cfg(test)]
impl IndexSnapshot {
    /// Non-exempt tables whose events the state does not record, or whose
    /// recorded event is gone (a removed and re-created table).
    fn uncovered(&self) -> Vec<String> {
        self.tables
            .iter()
            .filter(|table| {
                !exempt(table)
                    && (!self.covered.contains(*table) || !self.with_event.contains(*table))
            })
            .cloned()
            .collect()
    }

    fn usable(&self) -> bool {
        self.version == Some(STATE_VERSION)
            && self.generation.is_some()
            && self.ready
            && self.uncovered().is_empty()
    }
}

#[derive(serde::Deserialize)]
struct StoredState {
    version: Option<i64>,
    generation: Option<String>,
    ready: Option<bool>,
    tables: Option<Vec<String>>,
}

pub(crate) async fn snapshot(client: &StorageClient) -> StorageResult<IndexSnapshot> {
    let tables = client
        .list_tables()
        .await?
        .into_iter()
        .collect::<BTreeSet<_>>();
    let state = if tables.contains(STATE_TABLE) {
        let mut response = client
            .query_checked("SELECT version, generation, ready, tables FROM ONLY erasure_reference_targets_state:current")
            .await?;
        response
            .take::<Option<StoredState>>(0)
            .map_err(query_error)?
    } else {
        None
    };
    let covered = state
        .as_ref()
        .and_then(|state| state.tables.clone())
        .unwrap_or_default()
        .into_iter()
        .filter(|table| tables.contains(table))
        .collect::<Vec<_>>();
    let mut with_event = BTreeSet::new();
    if !covered.is_empty() {
        #[derive(serde::Deserialize)]
        struct TableInfo {
            events: std::collections::BTreeMap<String, serde_json::Value>,
        }
        let mut sql = String::new();
        for table in &covered {
            valid_table(table)?;
            let _ = writeln!(sql, "INFO FOR TABLE {table};");
        }
        let mut response = client.query_checked(&sql).await?;
        for (index, table) in covered.iter().enumerate() {
            let info: Option<TableInfo> = response.take(index).map_err(query_error)?;
            if info.is_some_and(|info| info.events.contains_key(EVENT)) {
                with_event.insert(table.clone());
            }
        }
    }
    Ok(IndexSnapshot {
        version: state.as_ref().and_then(|state| state.version),
        generation: state.as_ref().and_then(|state| state.generation.clone()),
        ready: state
            .as_ref()
            .and_then(|state| state.ready)
            .unwrap_or(false),
        covered: state
            .and_then(|state| state.tables)
            .unwrap_or_default()
            .into_iter()
            .collect(),
        tables,
        with_event,
    })
}

/// Shadow/indexed: install the index schema and the events of `tables`, and
/// record them. A newly covered table may hold unindexed rows, so recording it
/// moves the generation and clears `ready`; so does re-installing an event
/// that had disappeared. Scan mode changes nothing.
pub(crate) async fn sync_tables(client: &StorageClient, tables: &[String]) -> StorageResult<()> {
    if client.embedded_store().is_some() || closure_mode() == ClosureMode::Scan {
        return Ok(());
    }
    // Events lost since they were recorded count as new: their rows may be
    // unindexed. Checked before this install and again after it, so an event
    // removed around the install still moves the generation.
    let before = snapshot(client).await?;
    let mut covered = Vec::new();
    let mut moved = Vec::new();
    let mut sql = schema_sql();
    let tables = tables.iter().collect::<BTreeSet<_>>();
    for table in tables {
        if exempt(table) {
            // An earlier build may have covered it; its event must not write.
            if !index_table(table) {
                valid_table(table)?;
                sql.push_str(&remove_event_sql(table));
            }
            continue;
        }
        valid_table(table)?;
        sql.push_str(&event_sql(table));
        if !before.with_event.contains(table.as_str()) {
            moved.push(Value::from(table.clone()));
        }
        covered.push(Value::from(table.clone()));
    }
    client.query_checked(&sql).await?;
    let after = snapshot(client).await?;
    moved.extend(
        covered
            .iter()
            .filter(|table| match table {
                Value::Strand(table) => !after.with_event.contains(table.as_str()),
                _ => false,
            })
            .cloned(),
    );
    client
        .query_bind_checked(
            "LET $state = SELECT * FROM ONLY erasure_reference_targets_state:current;\n\
             IF $state = NONE {\n\
                 CREATE erasure_reference_targets_state:current CONTENT { space_id: '__recall_reference_targets__', version: $version, generation: <string>rand::uuid(), ready: false, tables: $covered, rebuild_owner: NONE, rebuild_lease_until: NONE };\n\
             } ELSE IF array::len($moved) > 0 {\n\
                 UPDATE erasure_reference_targets_state:current SET tables = array::union(IF tables = NONE THEN [] ELSE tables END, $covered), generation = <string>rand::uuid(), ready = false;\n\
             } ELSE IF array::len(array::complement($covered, IF $state.tables = NONE THEN [] ELSE $state.tables END)) > 0 {\n\
                 UPDATE erasure_reference_targets_state:current SET tables = array::union(IF tables = NONE THEN [] ELSE tables END, $covered);\n\
             };\n",
            crate::bindings! {
                "covered" => Value::Array(covered.into()),
                "moved" => Value::Array(moved.into()),
                "version" => STATE_VERSION,
            },
        )
        .await?;
    Ok(())
}

/// Move the generation: the index is unusable until a rebuild completes.
/// Applies in every mode whenever the state exists.
async fn bump(client: &StorageClient) -> StorageResult<()> {
    if !client
        .list_tables()
        .await?
        .iter()
        .any(|table| table == STATE_TABLE)
    {
        return Ok(());
    }
    client
        .query_checked(
            "UPDATE erasure_reference_targets_state:current SET generation = <string>rand::uuid(), ready = false;",
        )
        .await?;
    Ok(())
}

/// Scan mode: in one transaction, invalidate (so an indexed plan in flight
/// falls back) and remove every index event and the index itself, so writes
/// are exactly the original path and no derived rows outlive the mode.
pub(crate) async fn disable(client: &StorageClient) -> StorageResult<()> {
    if client.embedded_store().is_some() {
        return Ok(());
    }
    let tables = client.list_tables().await?;
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    if tables.iter().any(|table| table == STATE_TABLE) {
        sql.push_str("UPDATE erasure_reference_targets_state:current SET generation = <string>rand::uuid(), ready = false;\n");
    }
    for table in &tables {
        if !index_table(table) {
            valid_table(table)?;
            sql.push_str(&remove_event_sql(table));
        }
    }
    let _ = writeln!(
        sql,
        "REMOVE TABLE IF EXISTS {TABLE};\nREMOVE TABLE IF EXISTS {STATE_TABLE};"
    );
    sql.push_str(
        "REMOVE FUNCTION IF EXISTS fn::recall_reference_targets_write;\nCOMMIT TRANSACTION;\n",
    );
    client.query_checked(&sql).await?;
    Ok(())
}

/// Holds the per-process removal latch for one in-flight removal and releases
/// it when dropped, unless the removal (or the check that nothing is there to
/// remove) completed. A returned error and a cancelled future (dropped at any
/// await) both release it, so a later plan inspects the index again.
struct RemovalAttempt<'a> {
    latch: &'a AtomicBool,
    completed: bool,
}

impl Drop for RemovalAttempt<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.latch.store(false, Ordering::SeqCst);
        }
    }
}

/// Scan mode: if an earlier shadow/indexed run left the index behind, remove
/// it. Done once per process: after the removal succeeded (or nothing was
/// there to remove) later calls return at once. Until then the latch is held
/// only while one removal is in flight: a failure is logged and never fails
/// the caller's plan, and a failed or cancelled removal releases the latch, so
/// the next scan-mode plan tries again; one attempt runs at a time.
pub(crate) async fn disable_once(client: &StorageClient) {
    let state = &client.reference_targets;
    if client.embedded_store().is_some() || state.disable_attempted.swap(true, Ordering::SeqCst) {
        return;
    }
    let mut attempt = RemovalAttempt {
        latch: &state.disable_attempted,
        completed: false,
    };
    #[cfg(test)]
    removal_tests::cancel_point().await;
    let result = async {
        if client
            .list_tables()
            .await?
            .iter()
            .any(|table| index_table(table))
        {
            disable(client).await?;
        }
        Ok::<(), StorageError>(())
    }
    .await;
    match result {
        Ok(()) => attempt.completed = true,
        // Not done: dropping the attempt releases the latch, so a later plan
        // retries instead of leaving the index and its events in place for
        // the life of the process.
        Err(error) => {
            tracing::warn!(%error, "reference target index removal failed; scan closure unaffected, removal will be retried");
        }
    }
}

/// A restore or import replaced rows without their events firing: whatever
/// the mode, an existing index is stale until rebuilt.
pub(crate) async fn invalidate(client: &StorageClient) -> StorageResult<()> {
    if client.embedded_store().is_some() {
        return Ok(());
    }
    bump(client).await
}

/// Deletes the target rows of physically erased payload rows inside the purge
/// transaction, and every remaining target row that names an erased identity
/// but whose payload row is already gone. Appended to every native purge,
/// whatever the mode: decided inside the purge transaction, it deletes nothing
/// (and defines nothing) when no index exists, and never leaves an erased
/// row's link behind when one does.
/// Before the purge's own deletes, inside its transaction: the target rows
/// that name an erased identity. Read first because SurrealDB 2.6.5's
/// in-memory engine misses rows in index scans that follow deletes in the same
/// transaction (`surreal_delete_scan_tests`); RocksDB is unaffected.
// Relies on SurrealDB's default (non-strict) mode: in strict mode these
// statements would raise TbNotFound without the index and fail every
// scan-mode purge.
pub(crate) fn append_purge_prelude_sql(
    sql: &mut String,
    bindings: &mut std::collections::BTreeMap<String, Value>,
    erased_targets: &[String],
) {
    bindings.insert(
        "reference_target_erased".into(),
        Value::Array(
            erased_targets
                .iter()
                .cloned()
                .map(Value::from)
                .collect::<Vec<_>>()
                .into(),
        ),
    );
    sql.push_str("LET $reference_target_candidates = IF array::len($reference_target_erased) = 0 THEN [] ELSE (SELECT VALUE id FROM erasure_reference_targets WHERE targets CONTAINSANY $reference_target_erased) END;\n");
}

/// After the purge's deletes: the purged rows' own target rows, and every
/// candidate whose payload row is now gone (deleted by id, no index scan).
/// Appended to every native purge, whatever the mode: it deletes nothing (and
/// defines nothing) when no index exists, and never leaves an erased row's
/// link behind when one does.
pub(crate) fn append_purge_sql(
    sql: &mut String,
    bindings: &mut std::collections::BTreeMap<String, Value>,
    purged: &[Thing],
) {
    bindings.insert(
        "reference_target_ids".into(),
        Value::Array(
            purged
                .iter()
                .map(|id| Value::Thing(Thing::from((TABLE, id.to_string().as_str()))))
                .collect::<Vec<_>>()
                .into(),
        ),
    );
    sql.push_str("DELETE $reference_target_ids;\nDELETE $reference_target_candidates WHERE !record::exists(row);\n");
}

#[cfg(test)]
#[path = "reference_targets_tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "reference_targets_removal_tests.rs"]
mod removal_tests;
