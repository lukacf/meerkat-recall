//! Reverse reference index: mode, schema, install and remove, privacy, purge.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use super::*;
use std::cell::Cell;

thread_local! {
    static MODE: Cell<Option<ClosureMode>> = const { Cell::new(None) };
}

/// Current-thread tests select the closure mode without touching the process
/// environment; the override ends when the guard drops.
pub fn mode_override() -> Option<ClosureMode> {
    MODE.with(Cell::get)
}

pub struct ModeGuard;

/// Select `mode` for the calling thread.
pub fn with_mode(mode: ClosureMode) -> ModeGuard {
    MODE.with(|cell| cell.set(Some(mode)));
    ModeGuard
}

impl Drop for ModeGuard {
    fn drop(&mut self) {
        MODE.with(|cell| cell.set(None));
    }
}

/// A SurrealDB (in-memory engine) store with the production reference fence.
pub async fn fenced_client() -> StorageClient {
    let client = StorageClient::new(crate::StorageConfig::default())
        .await
        .expect("native store");
    client
        .query_checked(concat!(
            include_str!("../../migrations/sql/031_source_publication.surql"),
            "\n",
            include_str!("../../migrations/sql/046_source_support_index_fence.surql")
        ))
        .await
        .expect("schema");
    crate::reference_fence::install_native_reference_guards(&client, &[])
        .await
        .expect("private reference schema");
    client
}

async fn target_rows(client: &StorageClient) -> Vec<serde_json::Value> {
    let mut response = client
        .query_checked("SELECT * FROM erasure_reference_targets")
        .await
        .unwrap();
    let rows: Vec<serde_json::Value> = match response
        .take::<surrealdb::Value>(0)
        .unwrap()
        .into_inner()
        .into_json()
    {
        serde_json::Value::Array(rows) => rows,
        other => vec![other],
    };
    rows
}

#[test]
fn mode_defaults_to_scan_and_parses_operator_values() {
    assert_eq!(parse_mode(None), ClosureMode::Scan);
    assert_eq!(parse_mode(Some("")), ClosureMode::Scan);
    assert_eq!(parse_mode(Some("scan")), ClosureMode::Scan);
    assert_eq!(parse_mode(Some(" shadow ")), ClosureMode::Shadow);
    assert_eq!(parse_mode(Some("indexed")), ClosureMode::Indexed);
    assert_eq!(parse_mode(Some("bogus")), ClosureMode::Scan);
}

#[test]
fn index_function_tokenizes_exactly_the_fence_typed_tables() {
    let sql = include_str!("../../migrations/sql/049_reference_targets.surql");
    let listed = sql
        .split_once("$__recall_reference_key, [")
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(list, _)| list)
        .expect("typed table list");
    let listed = listed
        .split(',')
        .map(|table| table.trim().trim_matches('"').to_owned())
        .collect::<Vec<_>>();
    let expected = crate::reference_fence::TYPED_UUID_TABLES
        .iter()
        .map(|table| (*table).to_owned())
        .collect::<Vec<_>>();
    assert_eq!(listed.len(), 41);
    assert_eq!(listed, expected);
    // The privacy statement required for this index is part of the installed file.
    assert!(sql.contains("keyed HMAC-SHA256"));
    assert!(sql.contains("No plaintext reference key, referenced UUID, record key"));
}

/// The target format version names the indexes; the pinned target vectors
/// live in `tests/native_reference_tokens.rs`.
#[test]
fn index_names_carry_the_target_format_version() {
    assert_eq!(STATE_VERSION, 1, "bump together with the pinned vectors");
    let (targets, incomplete) = index_names();
    assert_eq!(targets, "erasure_reference_targets_targets_v1");
    assert_eq!(incomplete, "erasure_reference_targets_incomplete_v1");
}

async fn index_tables(client: &StorageClient) -> Vec<String> {
    client
        .list_tables()
        .await
        .unwrap()
        .into_iter()
        .filter(|table| index_table(table))
        .collect()
}

/// Every covered table of the store, as the fence refresh passes them.
async fn all_tables(client: &StorageClient) -> Vec<String> {
    client.list_tables().await.unwrap()
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_installs_nothing() {
    let _mode = with_mode(ClosureMode::Scan);
    let client = fenced_client().await;
    sync_tables(&client, &["entity".to_owned()]).await.unwrap();
    assert!(index_tables(&client).await.is_empty());
    client
        .query_checked("CREATE entity:x CONTENT { space_id: 'targets-a', note: 'doc:y' };")
        .await
        .unwrap();
    assert!(index_tables(&client).await.is_empty());
}

/// Shadow mode installs the schema of 049 and one event per covered table,
/// records the covered tables and leaves the index not ready (rows written
/// before the events exist are unindexed). Every stored target is an opaque
/// keyed HMAC; no referenced UUID, record key or payload text is stored.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn shadow_mode_installs_the_index_and_writes_keyed_targets() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    client
        .query_checked("DEFINE TABLE IF NOT EXISTS entity SCHEMALESS;")
        .await
        .unwrap();
    let tables = all_tables(&client).await;
    sync_tables(&client, &tables).await.unwrap();
    let installed = snapshot(&client).await.unwrap();
    assert_eq!(installed.version, Some(STATE_VERSION));
    assert!(installed.generation.is_some());
    assert!(!installed.ready, "nothing rebuilt it yet");
    assert!(installed.covered.contains("entity"));
    assert!(installed.with_event.contains("entity"));
    assert!(!installed.usable());
    for table in &installed.covered {
        assert!(!exempt(table), "{table}");
    }
    let referenced = uuid::Uuid::new_v4();
    let entity = uuid::Uuid::new_v4();
    client
        .query_checked(&format!(
            "CREATE entity:⟨{entity}⟩ CONTENT {{ space_id: 'targets-a', note: 'doc:{referenced}', legacy: '{referenced}', payload: '{{\"tb\":\"rel\",\"id\":\"{referenced}\"}}', key: 'work_item:abc_1', text: 'PLAINTEXT-CANARY 77' }};"
        ))
        .await
        .unwrap();
    let rows = target_rows(&client).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row["space_id"], "targets-a");
    assert_eq!(row["complete"], true);
    let targets = row["targets"].as_array().unwrap();
    assert!(targets.len() >= 4, "{targets:?}");
    for target in targets {
        let target = target.as_str().unwrap();
        assert_eq!(target.len(), 64);
        assert!(target
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')));
    }
    let stored = serde_json::to_string(&rows).unwrap();
    for plaintext in [
        referenced.to_string(),
        referenced.simple().to_string(),
        "work_item:abc_1".to_owned(),
        "PLAINTEXT-CANARY".to_owned(),
    ] {
        assert!(!stored.contains(&plaintext), "{plaintext}");
    }
    // The only identity kept is the indexed row's own record link.
    let own = serde_json::to_string(&row["row"]).unwrap();
    assert!(own.contains(&entity.to_string()), "{own}");
    let journal = client.erasure_journal().unwrap();
    for expected in [
        surrealdb::recall_reference_uuid_target(
            journal.identity(),
            "targets-a",
            journal.reference_key_bytes(),
            &referenced,
        )
        .unwrap(),
        surrealdb::recall_reference_key_target(
            journal.identity(),
            "targets-a",
            journal.reference_key_bytes(),
            "work_item:abc_1",
        )
        .unwrap(),
    ] {
        assert!(targets.iter().any(|target| target == &expected));
    }
}

/// A table that appears after the install is uncovered until the next sync,
/// and covering it moves the generation.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_new_table_moves_the_generation() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let tables = all_tables(&client).await;
    sync_tables(&client, &tables).await.unwrap();
    let before = snapshot(&client).await.unwrap();
    client
        .query_checked("CREATE consumer_late:one CONTENT { space_id: 'targets-a', note: 'doc:x' };")
        .await
        .unwrap();
    let late = snapshot(&client).await.unwrap();
    assert!(late.uncovered().contains(&"consumer_late".to_owned()));
    let tables = all_tables(&client).await;
    sync_tables(&client, &tables).await.unwrap();
    let after = snapshot(&client).await.unwrap();
    assert!(after.covered.contains("consumer_late"));
    assert!(after.uncovered().is_empty(), "{:?}", after.uncovered());
    assert_ne!(after.generation, before.generation);
    assert!(!after.ready);
}

/// An event removed behind the state's back makes its table uncovered; the
/// next sync installs it again and moves the generation.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_lost_event_makes_its_table_uncovered() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    client
        .query_checked("DEFINE TABLE IF NOT EXISTS entity SCHEMALESS;")
        .await
        .unwrap();
    let tables = all_tables(&client).await;
    sync_tables(&client, &tables).await.unwrap();
    let built = snapshot(&client).await.unwrap();
    client
        .query_checked(&format!("REMOVE EVENT {EVENT} ON TABLE entity;"))
        .await
        .unwrap();
    let lost = snapshot(&client).await.unwrap();
    assert!(lost.uncovered().contains(&"entity".to_owned()));
    sync_tables(&client, &["entity".to_owned()]).await.unwrap();
    let synced = snapshot(&client).await.unwrap();
    assert_ne!(synced.generation, built.generation);
    assert!(!synced.ready);
    assert!(synced.with_event.contains("entity"));
}

/// Scan mode removes an index left by an earlier shadow or indexed run: the
/// tables, the function and every per-table event, once per process and
/// best-effort. Writes are then exactly the original path.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_removes_an_earlier_index_once_and_best_effort() {
    let client = {
        let _mode = with_mode(ClosureMode::Shadow);
        let client = fenced_client().await;
        client
            .query_checked("DEFINE TABLE IF NOT EXISTS entity SCHEMALESS;")
            .await
            .unwrap();
        let tables = all_tables(&client).await;
        sync_tables(&client, &tables).await.unwrap();
        client
            .query_checked("CREATE entity:x CONTENT { space_id: 'targets-a', note: 'doc:y' };")
            .await
            .unwrap();
        assert_eq!(target_rows(&client).await.len(), 1);
        client
    };
    let _mode = with_mode(ClosureMode::Scan);
    disable_once(&client).await;
    assert!(index_tables(&client).await.is_empty());
    client
        .query_checked("CREATE entity:z CONTENT { space_id: 'targets-a', note: 'doc:y' };")
        .await
        .unwrap();
    assert!(index_tables(&client).await.is_empty());
    let mut response = client
        .query_checked("INFO FOR TABLE entity;")
        .await
        .unwrap();
    let info: surrealdb::Value = response.take(0).unwrap();
    assert!(!info.into_inner().into_json().to_string().contains(EVENT));
    // Attempted once per process: a second call does nothing, even on failure.
    assert!(client
        .reference_targets
        .disable_attempted
        .load(Ordering::SeqCst));
    disable_once(&client).await;
}

/// A restore replaces rows without their events firing: whatever the mode,
/// an existing index is invalid afterwards.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_restore_still_invalidates_an_existing_index() {
    let client = {
        let _mode = with_mode(ClosureMode::Shadow);
        let client = fenced_client().await;
        let tables = all_tables(&client).await;
        sync_tables(&client, &tables).await.unwrap();
        client
    };
    let before = snapshot(&client).await.unwrap();
    let _mode = with_mode(ClosureMode::Scan);
    invalidate(&client).await.unwrap();
    let after = snapshot(&client).await.unwrap();
    assert_ne!(after.generation, before.generation);
    assert!(!after.ready);
}

/// The purge statements delete, inside the purge transaction, the target rows
/// of purged rows and every target row that names an erased identity and
/// whose payload row is gone. A live row naming the identity keeps its row.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn purge_sql_deletes_stale_rows_naming_erased_identities() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    client
        .query_checked("DEFINE TABLE IF NOT EXISTS entity SCHEMALESS;")
        .await
        .unwrap();
    let tables = all_tables(&client).await;
    sync_tables(&client, &tables).await.unwrap();
    let erased = uuid::Uuid::new_v4();
    for name in ["stale", "live"] {
        client
            .query_checked(&format!(
                "CREATE entity:{name} CONTENT {{ space_id: 'targets-a', note: 'source:{erased}' }};"
            ))
            .await
            .unwrap();
    }
    client.query_checked("DELETE entity:stale;").await.unwrap();
    let journal = client.erasure_journal().unwrap();
    let target = surrealdb::recall_reference_uuid_target(
        journal.identity(),
        "targets-a",
        journal.reference_key_bytes(),
        &erased,
    )
    .unwrap();
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    let mut bindings = std::collections::BTreeMap::new();
    append_purge_prelude_sql(&mut sql, &mut bindings, &[target]);
    append_purge_sql(&mut sql, &mut bindings, &[]);
    sql.push_str("COMMIT TRANSACTION;");
    client.query_bind_checked(&sql, bindings).await.unwrap();
    let rows = target_rows(&client).await;
    let links = rows
        .iter()
        .map(|row| row["row"].to_string())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "{links:?}");
    assert!(links[0].contains("live"), "{links:?}");
}
