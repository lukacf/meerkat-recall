//! Reverse reference index: mode, schema, privacy, currency, collection and rebuild.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use super::*;
use std::cell::Cell;

thread_local! {
    static MODE: Cell<Option<ClosureMode>> = const { Cell::new(None) };
    static INLINE: Cell<bool> = const { Cell::new(false) };
}

/// Current-thread tests select the closure mode without touching the process
/// environment; the override ends when the guard drops.
pub fn mode_override() -> Option<ClosureMode> {
    MODE.with(Cell::get)
}

/// Rebuild on the calling task instead of a spawned one. Production always
/// rebuilds in the background; `background_rebuild_*` tests that path.
pub fn inline_rebuild() -> bool {
    INLINE.with(Cell::get)
}

pub struct ModeGuard;

/// Select `mode` and rebuild inline, so the first plan already uses the index.
pub fn with_mode(mode: ClosureMode) -> ModeGuard {
    MODE.with(|cell| cell.set(Some(mode)));
    INLINE.with(|cell| cell.set(true));
    ModeGuard
}

/// Select `mode` with production background rebuilds.
pub fn with_background_mode(mode: ClosureMode) -> ModeGuard {
    MODE.with(|cell| cell.set(Some(mode)));
    INLINE.with(|cell| cell.set(false));
    ModeGuard
}

impl Drop for ModeGuard {
    fn drop(&mut self) {
        MODE.with(|cell| cell.set(None));
        INLINE.with(|cell| cell.set(false));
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

/// Make the index current (inline rebuild) and return its state.
pub async fn current(client: &StorageClient) -> IndexSnapshot {
    if let Some(index) = ready(client).await.unwrap() {
        return index;
    }
    ready(client)
        .await
        .unwrap()
        .expect("index current after inline rebuild")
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

/// Pinned target vectors (also checked by `vendor/verify_recall_surrealdb.py`).
/// If these change, the target format changed: bump `STATE_VERSION`.
#[test]
fn target_known_answer_vectors() {
    let journal = "00000000-0000-4000-8000-000000000000";
    let key: [u8; 32] = std::array::from_fn(|index| u8::try_from(index).unwrap());
    let id = uuid::Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();
    assert_eq!(
        surrealdb::recall_reference_uuid_target(journal, "probe", &key, &id).unwrap(),
        "ae182a47eb50f854468e0a45d80720f42042ba8be57a170608a91e546dc797b2"
    );
    assert_eq!(
        surrealdb::recall_reference_key_target(journal, "probe", &key, "entity:abc").unwrap(),
        "fb5fdcb6a6573309ce71daa10348b5f7941a46c705d93fa6e32768c29e48b1c0"
    );
    assert_eq!(STATE_VERSION, 1, "bump together with the vectors above");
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
    assert!(!client
        .list_tables()
        .await
        .unwrap()
        .iter()
        .any(|table| table == TABLE || table == STATE_TABLE));
    assert!(ready(&client).await.unwrap().is_none());
}

/// Every stored target is an opaque keyed HMAC; no referenced UUID, record
/// key or payload text appears anywhere in the index.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn targets_are_keyed_hmacs_without_plaintext() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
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
    let own = serde_json::to_string(&row["row"]).unwrap();
    for plaintext in [
        referenced.to_string(),
        referenced.simple().to_string(),
        "work_item:abc_1".to_owned(),
        "PLAINTEXT-CANARY".to_owned(),
    ] {
        assert!(!stored.contains(&plaintext), "{plaintext}");
    }
    // The only identity kept is the indexed row's own record link.
    assert!(own.contains(&entity.to_string()), "{own}");
    let journal = client.erasure_journal().unwrap();
    let uuid_target = surrealdb::recall_reference_uuid_target(
        journal.identity(),
        "targets-a",
        journal.reference_key_bytes(),
        &referenced,
    )
    .unwrap();
    let key_target = surrealdb::recall_reference_key_target(
        journal.identity(),
        "targets-a",
        journal.reference_key_bytes(),
        "work_item:abc_1",
    )
    .unwrap();
    for target in [&uuid_target, &key_target] {
        assert_eq!(
            candidates(&client, std::slice::from_ref(target), None)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    let foreign = surrealdb::recall_reference_uuid_target(
        journal.identity(),
        "targets-b",
        journal.reference_key_bytes(),
        &referenced,
    )
    .unwrap();
    assert_ne!(foreign, uuid_target);
    assert!(candidates(&client, &[foreign], None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn target_lookup_uses_the_targets_index() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    let mut response = client
        .query_checked("SELECT row FROM erasure_reference_targets WHERE targets CONTAINSANY ['a', 'b'] EXPLAIN;")
        .await
        .unwrap();
    let plan: serde_json::Value = response
        .take::<surrealdb::Value>(0)
        .unwrap()
        .into_inner()
        .into_json();
    let plan = plan.to_string();
    assert!(plan.contains(&index_names().0), "{plan}");
    assert!(index_names().0.ends_with(&format!("_v{STATE_VERSION}")));
    assert!(plan.contains("union"), "{plan}");
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn unchanged_references_do_not_rewrite_and_deletes_leave_rows_for_collection() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    let id = uuid::Uuid::new_v4();
    client
        .query_checked(&format!(
            "CREATE entity:⟨{id}⟩ CONTENT {{ space_id: 'targets-a', note: 'doc:{}' }};",
            uuid::Uuid::new_v4()
        ))
        .await
        .unwrap();
    let before = target_rows(&client).await;
    client
        .query_checked(&format!("UPDATE entity:⟨{id}⟩ SET attempts = 3;"))
        .await
        .unwrap();
    assert_eq!(target_rows(&client).await, before);
    client
        .query_checked(&format!("DELETE entity:⟨{id}⟩;"))
        .await
        .unwrap();
    assert_eq!(target_rows(&client).await.len(), 1, "lazy delete");
    assert_eq!(collect_stale(&client, 100).await.unwrap(), (1, 1));
    assert!(target_rows(&client).await.is_empty());
    assert_eq!(
        client
            .reference_targets
            .stale_collected
            .load(Ordering::SeqCst),
        1
    );
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn rows_outside_every_space_are_not_indexed() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    // An unfenced covered table: rows without a space have no inventory.
    client
        .query_checked("CREATE plain_note:spaced CONTENT { space_id: 'targets-a', note: 'doc:x' };")
        .await
        .unwrap();
    current(&client).await;
    client
        .query_checked("CREATE plain_note:spaceless CONTENT { note: 'doc:x' };")
        .await
        .unwrap();
    assert_eq!(target_rows(&client).await.len(), 1);
}

/// A restore replaces rows without their events: the generation moves, the
/// index is not usable, and a rebuild recomputes every row.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn restore_invalidates_and_rebuild_recomputes_every_row() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let before = current(&client).await;
    let id = uuid::Uuid::new_v4();
    client
        .query_checked(&format!(
            "REMOVE EVENT {EVENT} ON TABLE entity; CREATE entity:⟨{id}⟩ CONTENT {{ space_id: 'targets-a', note: 'doc:{}' }};",
            uuid::Uuid::new_v4()
        ))
        .await
        .unwrap();
    assert!(target_rows(&client).await.is_empty());
    client.refresh_native_reference_guards().await.unwrap();
    let invalid = snapshot(&client).await.unwrap();
    assert!(!invalid.usable());
    assert_ne!(invalid.generation, before.generation);
    let after = current(&client).await;
    assert_ne!(after.generation, before.generation);
    assert_eq!(target_rows(&client).await.len(), 1);
}

/// A fresh process trusts a current index recorded in the database and never
/// empties it to rebuild.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_new_process_trusts_the_recorded_current_index() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let first = current(&client).await;
    // A clone with fresh process state, as after a restart.
    let mut restarted = client.clone();
    restarted.reference_targets = std::sync::Arc::default();
    assert_eq!(ready(&restarted).await.unwrap(), Some(first));
}

/// Production path: the rebuild runs in the background; the index becomes
/// usable only when the rebuild marks its own generation ready.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn background_rebuild_becomes_usable_only_when_complete() {
    let _mode = with_background_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    client
        .query_checked("CREATE entity:early CONTENT { space_id: 'targets-a', note: 'doc:x' };")
        .await
        .unwrap();
    assert!(
        ready(&client).await.unwrap().is_none(),
        "first use starts a rebuild"
    );
    let mut usable = None;
    for _ in 0..500 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        if let Some(index) = ready(&client).await.unwrap() {
            usable = Some(index);
            break;
        }
    }
    assert!(usable.is_some(), "background rebuild completed");
    assert_eq!(target_rows(&client).await.len(), 1);
}

/// An invalidation during a rebuild is never lost: the rebuild cannot mark a
/// generation that moved after it started.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn invalidation_during_rebuild_keeps_the_index_unusable() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    // Start a rebuild's claim, then invalidate before it would finish.
    let tables = client.list_tables().await.unwrap();
    sync_tables(&client, &tables).await.unwrap();
    client
        .query_checked("UPDATE erasure_reference_targets_state:current SET generation = 'rebuild-claim', ready = false;")
        .await
        .unwrap();
    invalidate(&client).await.unwrap();
    let mut response = client
        .query_checked("RETURN array::len(UPDATE erasure_reference_targets_state:current SET ready = true WHERE generation = 'rebuild-claim');")
        .await
        .unwrap();
    let marked: Option<i64> = response.take(0).unwrap();
    assert_eq!(marked, Some(0));
    assert!(!snapshot(&client).await.unwrap().usable());
    // With nothing moving meanwhile, a rebuild marks its own generation ready.
    assert!(rebuild(&client).await.unwrap().is_some());
    assert!(snapshot(&client).await.unwrap().usable());
}

/// A table that appears after the index was built moves the generation, so a
/// plan holding the older state falls back instead of trusting it.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_new_table_moves_the_generation() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let before = current(&client).await;
    client
        .query_checked("CREATE consumer_late:one CONTENT { space_id: 'targets-a', note: 'doc:x' };")
        .await
        .unwrap();
    let after = snapshot(&client).await.unwrap();
    assert!(!after.usable(), "uncovered table");
    assert_ne!(after, before);
    let rebuilt = current(&client).await;
    assert!(rebuilt.covered.contains("consumer_late"));
    assert_ne!(rebuilt.generation, before.generation);
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_removes_an_earlier_index_once_and_best_effort() {
    let client = {
        let _mode = with_mode(ClosureMode::Shadow);
        let client = fenced_client().await;
        current(&client).await;
        client
            .query_checked("CREATE entity:x CONTENT { space_id: 'targets-a', note: 'doc:y' };")
            .await
            .unwrap();
        client
    };
    let _mode = with_mode(ClosureMode::Scan);
    disable_once(&client).await;
    let tables = client.list_tables().await.unwrap();
    assert!(!tables
        .iter()
        .any(|table| table == TABLE || table == STATE_TABLE));
    client
        .query_checked("CREATE entity:z CONTENT { space_id: 'targets-a', note: 'doc:y' };")
        .await
        .unwrap();
    assert!(!client
        .list_tables()
        .await
        .unwrap()
        .iter()
        .any(|table| table == TABLE));
    // Attempted once per process: a second call does nothing, even on failure.
    assert!(client
        .reference_targets
        .disable_attempted
        .load(Ordering::SeqCst));
    disable_once(&client).await;
}

async fn written_at(client: &StorageClient) -> Vec<serde_json::Value> {
    target_rows(client)
        .await
        .into_iter()
        .map(|row| row["written_at"].clone())
        .collect()
}

/// MEDIUM-1: a re-created row always writes its target row, even when the
/// targets are unchanged, so it conflicts with a concurrent maintenance delete
/// of the old row's "stale" target instead of being left unindexed.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_recreated_row_always_rewrites_its_target_row() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    let create = "CREATE entity:same CONTENT { space_id: 'targets-a', note: 'doc:x' };";
    client.query_checked(create).await.unwrap();
    let first = written_at(&client).await;
    client
        .query_checked("UPDATE entity:same SET attempts = 1;")
        .await
        .unwrap();
    assert_eq!(written_at(&client).await, first, "unchanged update skips");
    client.query_checked("DELETE entity:same;").await.unwrap();
    assert_eq!(written_at(&client).await, first, "delete leaves the row");
    client.query_checked(create).await.unwrap();
    let recreated = written_at(&client).await;
    assert_eq!(recreated.len(), 1);
    assert_ne!(recreated, first, "re-create writes the target key");
    // The sweep then sees a live row and keeps its target.
    assert_eq!(collect_stale(&client, 100).await.unwrap(), (1, 0));
}

/// MEDIUM-2: one database claim; a second rebuild neither starts nor moves the
/// generation while the claim is live; an expired claim is reclaimable.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn rebuilds_are_exclusive_through_a_database_claim() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let built = current(&client).await;
    let (owner, generation) = claim(&client).await.unwrap().expect("first claim");
    assert!(
        claim(&client).await.unwrap().is_none(),
        "live claim excludes"
    );
    assert_eq!(
        rebuild(&client).await.unwrap(),
        None,
        "a second rebuild yields"
    );
    let held = snapshot(&client).await.unwrap();
    assert_eq!(held.generation.as_deref(), Some(generation.as_str()));
    assert_ne!(held.generation, built.generation);
    client
        .query_checked("UPDATE erasure_reference_targets_state:current SET rebuild_lease_until = time::now() - 1s;")
        .await
        .unwrap();
    let (other, _) = claim(&client)
        .await
        .unwrap()
        .expect("expired claim is reclaimable");
    assert_ne!(other, owner);
    assert!(
        !renew(&client, &owner, &generation).await.unwrap(),
        "the old owner lost it"
    );
    release(&client, &other).await;
    assert!(rebuild(&client).await.unwrap().is_some());
    assert!(snapshot(&client).await.unwrap().usable());
}

/// A generation move stops a running rebuild at its next page.
#[tokio::test]
async fn a_bumped_generation_stops_the_claim_holder() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
    let (owner, generation) = claim(&client).await.unwrap().expect("claim");
    assert!(renew(&client, &owner, &generation).await.unwrap());
    invalidate(&client).await.unwrap();
    assert!(!renew(&client, &owner, &generation).await.unwrap());
    release(&client, &owner).await;
}

/// A covered table that lost its event (removed and re-created) is uncovered
/// again; recording it moves the generation.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_lost_event_makes_its_table_uncovered() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    let built = current(&client).await;
    client
        .query_checked(&format!("REMOVE EVENT {EVENT} ON TABLE entity;"))
        .await
        .unwrap();
    let lost = snapshot(&client).await.unwrap();
    assert!(!lost.usable());
    assert!(lost.uncovered().contains(&"entity".to_owned()));
    sync_tables(&client, &["entity".to_owned()]).await.unwrap();
    let synced = snapshot(&client).await.unwrap();
    assert_ne!(synced.generation, built.generation);
    assert!(!synced.ready);
}

/// A restore in scan mode still invalidates an index left by an earlier run.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_restore_still_invalidates_an_existing_index() {
    let client = {
        let _mode = with_mode(ClosureMode::Shadow);
        let client = fenced_client().await;
        current(&client).await;
        client
    };
    let before = snapshot(&client).await.unwrap();
    let _mode = with_mode(ClosureMode::Scan);
    invalidate(&client).await.unwrap();
    let after = snapshot(&client).await.unwrap();
    assert_ne!(after.generation, before.generation);
    assert!(!after.ready);
}

/// After the client's own retries a SurrealDB transaction conflict surfaces as
/// a query error with its retry text; a rebuild step keeps retrying it.
#[tokio::test]
async fn rebuild_steps_persist_through_transaction_conflicts() {
    let message = "Failed to commit transaction due to a read or write conflict. This transaction can be retried";
    let error = StorageError::classify_query_error(message.to_owned());
    assert!(!matches!(error, StorageError::Conflict(_)), "{error:?}");
    let attempts = std::cell::Cell::new(0);
    let result = persist(|| {
        attempts.set(attempts.get() + 1);
        let outcome = if attempts.get() < 3 {
            Err(StorageError::classify_query_error(message.to_owned()))
        } else {
            Ok(7)
        };
        async move { outcome }
    })
    .await;
    assert_eq!(result.unwrap(), 7);
    assert_eq!(attempts.get(), 3);
    let fatal = persist(|| async { Err::<(), _>(StorageError::QueryError("syntax".into())) }).await;
    assert!(fatal.is_err());
}

/// The purge statements alone: a target row whose payload row is gone and
/// that names an erased identity is deleted; a live row naming it is kept.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn purge_sql_deletes_stale_rows_naming_erased_identities() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    current(&client).await;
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
