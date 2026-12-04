//! Reverse reference index for the indexed finalize closure.
//!
//! Every covered payload table carries a `reference_targets_index` event that
//! keeps one `reference_targets` row per payload row: the keyed HMAC targets of
//! everything the lifecycle closure can match that row against
//! (`recall::reference_targets`). A non-physical closure then reads only the rows
//! whose targets meet its removed set, instead of the whole space inventory.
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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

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
const REBUILD_PAGE: usize = 500;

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
    rebuilding: AtomicBool,
    disable_attempted: AtomicBool,
    gc_cursor: Mutex<Option<Thing>>,
    stale_collected: AtomicU64,
}

fn poisoned() -> StorageError {
    StorageError::DataIntegrityError("reference target state poisoned".into())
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

/// The usable index state for an indexed plan, or `None` (the caller scans).
/// Installs missing events and starts a rebuild when the index is not ready
/// and no other rebuild holds a live claim.
pub(crate) async fn ready(client: &StorageClient) -> StorageResult<Option<IndexSnapshot>> {
    if client.embedded_store().is_some() || closure_mode() == ClosureMode::Scan {
        return Ok(None);
    }
    let current = snapshot(client).await?;
    if current.usable() {
        return Ok(Some(current));
    }
    if !current.uncovered().is_empty() || current.generation.is_none() {
        sync_tables(client, &current.tables.iter().cloned().collect::<Vec<_>>()).await?;
    }
    start_rebuild(client).await;
    // A rebuild that already finished (or ran inline) is usable at once.
    let after = snapshot(client).await?;
    Ok(after.usable().then_some(after))
}

/// How long a rebuild claim lasts without renewal; each page renews it.
const LEASE: &str = "10m";

/// Take the database rebuild claim with a fresh generation, unless another
/// rebuild holds a live one. Returns (owner, generation) when claimed.
async fn claim(client: &StorageClient) -> StorageResult<Option<(String, String)>> {
    let owner = uuid::Uuid::new_v4().to_string();
    let generation = uuid::Uuid::new_v4().to_string();
    let mut response = client
        .query_bind_checked(
            &format!(
                "RETURN array::len(UPDATE erasure_reference_targets_state:current MERGE {{ version: $version, generation: $generation, ready: false, rebuild_owner: $owner, rebuild_lease_until: time::now() + {LEASE} }} WHERE rebuild_owner = NONE OR rebuild_lease_until = NONE OR rebuild_lease_until < time::now());"
            ),
            crate::bindings! { "version" => STATE_VERSION, "generation" => generation.clone(), "owner" => owner.clone() },
        )
        .await?;
    let claimed: Option<i64> = response.take(0).map_err(query_error)?;
    Ok((claimed == Some(1)).then_some((owner, generation)))
}

/// Extend the claim; false once it was taken over or the generation moved,
/// which stops the rebuild at its next page.
async fn renew(client: &StorageClient, owner: &str, generation: &str) -> StorageResult<bool> {
    let mut response = client
        .query_bind_checked(
            &format!(
                "RETURN array::len(UPDATE erasure_reference_targets_state:current SET rebuild_lease_until = time::now() + {LEASE} WHERE rebuild_owner = $owner AND generation = $generation);"
            ),
            crate::bindings! { "owner" => owner, "generation" => generation },
        )
        .await?;
    let renewed: Option<i64> = response.take(0).map_err(query_error)?;
    Ok(renewed == Some(1))
}

async fn release(client: &StorageClient, owner: &str) {
    if let Err(error) = client
        .query_bind_checked(
            "UPDATE erasure_reference_targets_state:current SET rebuild_owner = NONE, rebuild_lease_until = NONE WHERE rebuild_owner = $owner;",
            crate::bindings! { "owner" => owner },
        )
        .await
    {
        tracing::warn!(%error, "reference target rebuild claim release failed; it expires");
    }
}

#[allow(
    clippy::unused_async,
    reason = "Tests rebuild inline (awaiting); production spawns the rebuild."
)]
async fn start_rebuild(client: &StorageClient) {
    if client
        .reference_targets
        .rebuilding
        .swap(true, Ordering::SeqCst)
    {
        return;
    }
    #[cfg(test)]
    if tests::inline_rebuild() {
        log_rebuild(rebuild(client).await);
        client
            .reference_targets
            .rebuilding
            .store(false, Ordering::SeqCst);
        return;
    }
    let client = client.clone();
    tokio::spawn(async move {
        log_rebuild(rebuild(&client).await);
        client
            .reference_targets
            .rebuilding
            .store(false, Ordering::SeqCst);
    });
}

fn log_rebuild(result: StorageResult<Option<u64>>) {
    match result {
        Ok(Some(rows)) => tracing::info!(rows, "reference targets rebuilt"),
        Ok(None) => tracing::info!("reference target rebuild not completed (claimed elsewhere or superseded); retrying on next use"),
        Err(error) => tracing::warn!(%error, "reference target rebuild failed"),
    }
}

/// Recompute every covered row's targets under the database rebuild claim.
///
/// The claim takes a fresh generation; rows are recomputed alongside the
/// existing ones (never emptying
/// the index), and mark that generation ready only if nothing moved it and the
/// claim is still ours. Events are installed before the claim, so a concurrent
/// write either commits its own targets or conflicts with the page that read
/// its row. Rows of deleted payload rows stay for the sweep. `None` when
/// another rebuild holds the claim, the claim was lost, or the generation moved.
pub async fn rebuild(client: &StorageClient) -> StorageResult<Option<u64>> {
    let tables = client.list_tables().await?;
    sync_tables(client, &tables).await?;
    let Some((owner, generation)) = claim(client).await? else {
        return Ok(None);
    };
    let result = rebuild_claimed(client, &tables, &owner, &generation).await;
    release(client, &owner).await;
    result
}

/// A long rebuild outlives the client's bounded conflict retries: keep
/// retrying a conflicting step with backoff before giving up on the rebuild.
async fn persist<T, F, Fut>(mut step: F) -> StorageResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = StorageResult<T>>,
{
    let mut attempt = 0u32;
    loop {
        match step().await {
            // After the client's own bounded retries a transaction conflict
            // surfaces as a query error carrying SurrealDB's retry text.
            Err(error)
                if attempt < 20
                    && (matches!(error, StorageError::Conflict(_))
                        || crate::client::is_retryable_conflict(&error.to_string())) =>
            {
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_millis(100 * u64::from(attempt)))
                    .await;
            }
            result => return result,
        }
    }
}

async fn rebuild_claimed(
    client: &StorageClient,
    tables: &[String],
    owner: &str,
    generation: &str,
) -> StorageResult<Option<u64>> {
    let mut rows = 0u64;
    for table in tables.iter().filter(|table| !exempt(table)) {
        let mut cursor: Option<Thing> = None;
        loop {
            if !persist(|| renew(client, owner, generation)).await? {
                return Ok(None);
            }
            let page = persist(|| {
                crate::table_keyset_page::page(
                    client,
                    table,
                    "id AS cursor",
                    cursor.as_ref(),
                    REBUILD_PAGE,
                )
            })
            .await?;
            let ids = page
                .0
                .iter()
                .filter_map(|row| match row {
                    Value::Object(fields) => match fields.get("cursor") {
                        Some(Value::Thing(id)) => Some(id.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .collect::<Vec<_>>();
            let Some(last) = ids.last().cloned() else {
                break;
            };
            rows += ids.len() as u64;
            let ids = Value::Array(ids.into_iter().map(Value::Thing).collect::<Vec<_>>().into());
            persist(|| {
                client.query_bind_checked(
                    "FOR $id IN $ids { LET $row = SELECT * FROM ONLY $id; IF $row != NONE { fn::recall_reference_targets_write($row, true); }; };",
                    crate::bindings! { "ids" => ids.clone() },
                )
            })
            .await?;
            if page.0.len() < REBUILD_PAGE {
                break;
            }
            cursor = Some(last);
        }
    }
    let mut response = client
        .query_bind_checked(
            "RETURN array::len(UPDATE erasure_reference_targets_state:current SET ready = true WHERE generation = $generation AND version = $version AND rebuild_owner = $owner);",
            crate::bindings! { "version" => STATE_VERSION, "generation" => generation, "owner" => owner },
        )
        .await?;
    let marked: Option<i64> = response.take(0).map_err(query_error)?;
    Ok((marked == Some(1)).then_some(rows))
}

/// Rows per maintenance pass of [`collect_stale`] (`RECALL_REFERENCE_TARGET_GC_BATCH`).
#[must_use]
pub fn gc_batch() -> usize {
    std::env::var("RECALL_REFERENCE_TARGET_GC_BATCH")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|batch| (1..=100_000).contains(batch))
        .unwrap_or(5000)
}

/// One bounded maintenance pass over the reverse index.
///
/// Target rows whose payload row no longer exists (ordinary deletes leave
/// them) are removed. Returns (scanned, removed)
/// and advances a process cursor so successive sweeps cover the whole index.
pub async fn collect_stale(client: &StorageClient, batch: usize) -> StorageResult<(u64, u64)> {
    if client.embedded_store().is_some() || closure_mode() == ClosureMode::Scan {
        return Ok((0, 0));
    }
    let state = &client.reference_targets;
    let after = state.gc_cursor.lock().map_err(|_| poisoned())?.clone();
    let page = crate::table_keyset_page::page(
        client,
        TABLE,
        "id AS cursor, row",
        after.as_ref(),
        batch.max(1),
    )
    .await?;
    let mut page_ids = Vec::new();
    let mut last = None;
    for row in &page.0 {
        let Value::Object(fields) = row else { continue };
        if let Some(Value::Thing(id)) = fields.get("cursor") {
            last = Some(id.clone());
            page_ids.push(Value::Thing(id.clone()));
        }
    }
    let scanned = page_ids.len() as u64;
    let mut response = client
        .query_bind_checked(
            "RETURN array::len(DELETE $ids WHERE !record::exists(row) RETURN BEFORE);",
            crate::bindings! { "ids" => Value::Array(page_ids.into()) },
        )
        .await?;
    let removed: Option<i64> = response
        .take(0)
        .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
    let removed = u64::try_from(removed.unwrap_or(0)).unwrap_or(0);
    *state.gc_cursor.lock().map_err(|_| poisoned())? = if page.0.len() < batch.max(1) {
        None
    } else {
        last
    };
    let total = state.stale_collected.fetch_add(removed, Ordering::SeqCst) + removed;
    tracing::info!(scanned, removed, total, "reference target sweep");
    Ok((scanned, removed))
}

/// Payload rows whose targets meet `targets`, plus (when `incomplete_space`)
/// every row of that space indexed as incomplete.
/// Targets per CONTAINSANY lookup. SurrealDB 2.6.5 unions an array-index
/// lookup per value superlinearly: one query over 10k targets took about
/// 9 s, the same targets in 50-target queries about 1 s in total (profiled).
const CANDIDATE_CHUNK: usize = 64;

pub(crate) async fn candidates(
    client: &StorageClient,
    targets: &[String],
    incomplete_space: Option<&str>,
) -> StorageResult<Vec<Thing>> {
    if targets.len() <= CANDIDATE_CHUNK {
        return Box::pin(candidates_chunk(client, targets, incomplete_space)).await;
    }
    let mut found = Vec::new();
    let mut incomplete_space = incomplete_space;
    for chunk in targets.chunks(CANDIDATE_CHUNK) {
        found.extend(Box::pin(candidates_chunk(client, chunk, incomplete_space.take())).await?);
    }
    found.sort_by_key(ToString::to_string);
    found.dedup();
    Ok(found)
}

async fn candidates_chunk(
    client: &StorageClient,
    targets: &[String],
    incomplete_space: Option<&str>,
) -> StorageResult<Vec<Thing>> {
    let mut sql = String::from(
        "LET $hits = IF array::len($targets) = 0 THEN [] ELSE (SELECT VALUE row FROM erasure_reference_targets WHERE targets CONTAINSANY $targets) END;\n",
    );
    if incomplete_space.is_some() {
        sql.push_str("LET $partial = SELECT VALUE row FROM erasure_reference_targets WHERE complete = false AND space_id = $space;\n");
    } else {
        sql.push_str("LET $partial = [];\n");
    }
    sql.push_str("RETURN array::union($hits, $partial);");
    let mut response = client
        .query_bind_checked(
            &sql,
            crate::bindings! {
                "targets" => Value::Array(targets.iter().cloned().map(Value::from).collect::<Vec<_>>().into()),
                "space" => incomplete_space.unwrap_or_default(),
            },
        )
        .await?;
    let value: surrealdb::Value = response
        .take(response.num_statements() - 1)
        .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
    let Value::Array(rows) = value.into_inner() else {
        return Err(StorageError::DataIntegrityError(
            "reference target lookup is not an array".into(),
        ));
    };
    Ok(rows
        .0
        .into_iter()
        .filter_map(|row| match row {
            Value::Thing(id) => Some(id),
            _ => None,
        })
        .collect())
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
