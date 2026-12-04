//! Repro: does a SurrealDB 2.6.5 `DELETE <table> WHERE <predicate>` delete
//! every matching row? Covers the predicate shapes Recall's retention, event
//! retirement, knowledge-view and erasure-index paths use: an array index
//! union (CONTAINSANY), a single-field equality index with a range filter, a
//! compound equality index, and a plain table scan, on the in-memory engine
//! and (with the `rocksdb` feature) on RocksDB. Each case also deletes the
//! same rows select-then-delete-by-id as the control.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::print_stderr)]

use crate::{StorageClient, StorageConfig};

const ROUNDS: usize = 6;

struct Case {
    name: &'static str,
    schema: &'static str,
    /// `{i}` is the row number; every row matches the delete predicate.
    row: &'static str,
    delete: &'static str,
    control: &'static str,
}

const CASES: &[Case] = &[
    Case {
        name: "array index CONTAINSANY",
        schema: "DEFINE INDEX {t}_ix ON {t} FIELDS tags;",
        row: "CREATE {t}:{i} CONTENT { tags: ['erased', 'x{i}'], link: gone:{i} };",
        delete: "DELETE {t} WHERE tags CONTAINSANY ['erased'] AND !record::exists(link);",
        control: "LET $ids = (SELECT VALUE id FROM {t} WHERE tags CONTAINSANY ['erased'] AND !record::exists(link)); DELETE $ids;",
    },
    Case {
        name: "single-field equality index plus range",
        schema: "DEFINE INDEX {t}_ix ON {t} FIELDS space_id;",
        row: "CREATE {t}:{i} CONTENT { space_id: 's', created_at: d'2020-01-01T00:00:00Z' };",
        delete: "DELETE {t} WHERE space_id = 's' AND created_at < d'2021-01-01T00:00:00Z';",
        control: "LET $ids = (SELECT VALUE id FROM {t} WHERE space_id = 's' AND created_at < d'2021-01-01T00:00:00Z'); DELETE $ids;",
    },
    Case {
        name: "compound equality index",
        schema: "DEFINE INDEX {t}_ix ON {t} FIELDS space_id, view;",
        row: "CREATE {t}:{i} CONTENT { space_id: 's', view: 'v', dependency: 'd{i}' };",
        delete: "DELETE {t} WHERE space_id = 's' AND view = 'v';",
        control: "LET $ids = (SELECT VALUE id FROM {t} WHERE space_id = 's' AND view = 'v'); DELETE $ids;",
    },
    Case {
        name: "table scan range (no index)",
        schema: "",
        row: "CREATE {t}:{i} CONTENT { deleted_at: d'2020-01-01T00:00:00Z' };",
        delete: "DELETE {t} WHERE deleted_at IS NOT NONE AND deleted_at < d'2021-01-01T00:00:00Z';",
        control: "LET $ids = (SELECT VALUE id FROM {t} WHERE deleted_at IS NOT NONE AND deleted_at < d'2021-01-01T00:00:00Z'); DELETE $ids;",
    },
];

async fn remaining(client: &StorageClient, table: &str) -> i64 {
    let mut response = client
        .query_checked(&format!("RETURN count(SELECT id FROM {table});"))
        .await
        .unwrap();
    let count: Option<i64> = response.take(0).unwrap();
    count.unwrap_or(0)
}

/// Every case on its own tables in one store; returns the DELETEs that left
/// matching rows behind.
#[expect(
    clippy::literal_string_with_formatting_args,
    reason = "The fixture substitutes literal SQL template tokens, not Rust formatting arguments."
)]
async fn run(client: &StorageClient) -> Vec<String> {
    let mut leftovers = Vec::new();
    for (case_index, case) in CASES.iter().enumerate() {
        for rows in [10usize, 200, 2000] {
            for round in 0..ROUNDS {
                for control in [false, true] {
                    let table = format!("ds_{case_index}_{rows}_{round}_{}", u8::from(control));
                    if !case.schema.is_empty() {
                        client
                            .query_checked(&case.schema.replace("{t}", &table))
                            .await
                            .unwrap();
                    }
                    let mut sql = String::new();
                    for i in 0..rows {
                        // Interleave ids so index order and key order differ.
                        let key = (i * 7919 + round * 104_729) % 1_000_003;
                        sql.push_str(
                            &case
                                .row
                                .replace("{t}", &table)
                                .replace("{i}", &key.to_string()),
                        );
                        sql.push('\n');
                    }
                    client.query_checked(&sql).await.unwrap();
                    assert_eq!(
                        remaining(client, &table).await,
                        i64::try_from(rows).unwrap()
                    );
                    let statement = if control { case.control } else { case.delete };
                    client
                        .query_checked(&statement.replace("{t}", &table))
                        .await
                        .unwrap();
                    let left = remaining(client, &table).await;
                    eprintln!(
                        "delete-scan case={:?} rows={rows} round={round} control={control} left={left}",
                        case.name
                    );
                    if left != 0 {
                        leftovers.push(format!(
                            "{} rows={rows} round={round} control={control} left={left}",
                            case.name
                        ));
                    }
                }
            }
        }
    }
    leftovers
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_mem_delete_where_removes_every_match() {
    let client = StorageClient::new(StorageConfig::default())
        .await
        .expect("in-memory store");
    let leftovers = run(&client).await;
    assert!(leftovers.is_empty(), "{leftovers:#?}");
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_rocksdb_delete_where_removes_every_match() {
    let directory = tempfile::tempdir().unwrap();
    let client = StorageClient::new_with_durability(
        StorageConfig {
            url: format!("rocksdb://{}", directory.path().join("database").display()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .expect("rocksdb store");
    let leftovers = run(&client).await;
    client.close_owned_command_connection(60_000).await.unwrap();
    assert!(leftovers.is_empty(), "{leftovers:#?}");
}

/// Does an array-index CONTAINSANY lookup return every row for a frontier of
/// N values? Each row carries one distinct token (plus filler).
async fn union_misses(client: &StorageClient) -> Vec<String> {
    let mut misses = Vec::new();
    for (round, rows) in [(0usize, 50usize), (1, 500), (2, 3000)] {
        let table = format!("du_{round}");
        client
            .query_checked(&format!(
                "DEFINE INDEX {table}_ix ON {table} FIELDS targets;"
            ))
            .await
            .unwrap();
        let mut sql = String::new();
        for i in 0..rows {
            let key = (i * 7919 + 13) % 1_000_003;
            let _ = std::fmt::Write::write_fmt(
                &mut sql,
                format_args!(
                    "CREATE {table}:{key} CONTENT {{ targets: ['tok{i}', 'fill{}', 'fill{}'] }};\n",
                    i % 7,
                    i % 11
                ),
            );
        }
        client.query_checked(&sql).await.unwrap();
        for wanted in [1usize, 10, 100, 1000, rows] {
            let wanted = wanted.min(rows);
            let list = (0..wanted)
                .map(|i| format!("'tok{}'", (i * 31) % rows))
                .collect::<std::collections::BTreeSet<_>>();
            let expected = list.len();
            let query = format!(
                "RETURN count(SELECT id FROM {table} WHERE targets CONTAINSANY [{}]);",
                list.into_iter().collect::<Vec<_>>().join(",")
            );
            let mut response = client.query_checked(&query).await.unwrap();
            let found: Option<i64> = response.take(0).unwrap();
            let found = usize::try_from(found.unwrap_or(0)).unwrap();
            eprintln!("union rows={rows} frontier={expected} found={found}");
            if found != expected {
                misses.push(format!("rows={rows} frontier={expected} found={found}"));
            }
        }
    }
    misses
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_mem_containsany_index_returns_every_match() {
    let client = StorageClient::new(StorageConfig::default())
        .await
        .expect("in-memory store");
    let misses = union_misses(&client).await;
    assert!(misses.is_empty(), "{misses:#?}");
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_rocksdb_containsany_index_returns_every_match() {
    let directory = tempfile::tempdir().unwrap();
    let client = StorageClient::new_with_durability(
        StorageConfig {
            url: format!("rocksdb://{}", directory.path().join("database").display()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .expect("rocksdb store");
    let misses = union_misses(&client).await;
    client.close_owned_command_connection(60_000).await.unwrap();
    assert!(misses.is_empty(), "{misses:#?}");
}

/// Inside ONE transaction: delete some rows that carry a token, then look the
/// token up through the index. Every surviving row must still be found.
async fn in_transaction_misses(client: &StorageClient) -> Vec<String> {
    let mut misses = Vec::new();
    for (round, rows) in [(0usize, 20usize), (1, 300), (2, 3000)] {
        for (kind, index, lookup) in [
            (
                "array CONTAINSANY",
                "FIELDS targets",
                "targets CONTAINSANY ['shared', 'other']",
            ),
            (
                "array CONTAINS",
                "FIELDS targets",
                "targets CONTAINS 'shared'",
            ),
            ("scalar equality", "FIELDS tag", "tag = 'shared'"),
            ("scalar IN", "FIELDS tag", "tag IN ['shared', 'other']"),
            ("table scan", "", "tag = 'shared'"),
            ("table scan count", "", "true"),
        ] {
            let table = format!("dt_{round}_{}", kind.replace(' ', "_").to_lowercase());
            if !index.is_empty() {
                client
                    .query_checked(&format!("DEFINE INDEX {table}_ix ON {table} {index};"))
                    .await
                    .unwrap();
            }
            let mut sql = String::new();
            for i in 0..rows {
                let key = (i * 7919 + 17) % 1_000_003;
                let _ = std::fmt::Write::write_fmt(&mut sql, format_args!(
                    "CREATE {table}:{key} CONTENT {{ targets: ['shared', 'r{i}'], tag: 'shared', doomed: {} }};\n",
                    i % 3 == 0
                ));
            }
            client.query_checked(&sql).await.unwrap();
            let survivors = (0..rows).filter(|i| i % 3 != 0).count();
            let mut response = client
                .query_checked(&format!(
                    "BEGIN TRANSACTION;\n\
                     LET $doomed = (SELECT VALUE id FROM {table} WHERE doomed = true);\n\
                     DELETE $doomed;\n\
                     LET $found = (SELECT VALUE id FROM {table} WHERE {lookup});\n\
                     RETURN array::len($found);\n\
                     COMMIT TRANSACTION;"
                ))
                .await
                .unwrap();
            let found: Option<i64> = response.take(response.num_statements() - 1).unwrap();
            let found = usize::try_from(found.unwrap_or(0)).unwrap();
            eprintln!("in-tx kind={kind:?} rows={rows} survivors={survivors} found={found}");
            if found != survivors {
                misses.push(format!(
                    "{kind} rows={rows} survivors={survivors} found={found}"
                ));
            }
        }
    }
    misses
}

/// Pins the in-memory engine defect (see upstream-surreal-mem-delete draft):
/// scans after deletes in the same transaction miss rows on `mem://`. Code
/// that must hold on every engine reads before it deletes.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_mem_index_lookup_after_in_transaction_deletes() {
    let client = StorageClient::new(StorageConfig::default())
        .await
        .expect("in-memory store");
    let misses = in_transaction_misses(&client).await;
    assert!(
        !misses.is_empty(),
        "mem engine now returns every survivor: drop the read-before-delete notes"
    );
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn surreal_rocksdb_index_lookup_after_in_transaction_deletes() {
    let directory = tempfile::tempdir().unwrap();
    let client = StorageClient::new_with_durability(
        StorageConfig {
            url: format!("rocksdb://{}", directory.path().join("database").display()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .expect("rocksdb store");
    let misses = in_transaction_misses(&client).await;
    client.close_owned_command_connection(60_000).await.unwrap();
    assert!(misses.is_empty(), "{misses:#?}");
}

/// The exact SurrealQL of the upstream draft (upstream-surreal-mem-delete.md).
async fn upstream_draft_count(client: &StorageClient) -> i64 {
    client
        .query_checked("FOR $i IN 0..300 { CREATE type::thing('t_draft', $i) CONTENT { tag: 'shared', doomed: $i % 3 = 0 }; };")
        .await
        .unwrap();
    let mut response = client
        .query_checked("BEGIN TRANSACTION;\nLET $doomed = (SELECT VALUE id FROM t_draft WHERE doomed = true);\nDELETE $doomed;\nRETURN count(SELECT id FROM t_draft);\nCOMMIT TRANSACTION;")
        .await
        .unwrap();
    let count: Option<i64> = response.take(response.num_statements() - 1).unwrap();
    count.unwrap_or(-1)
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn upstream_draft_statements_on_both_engines() {
    let mem = StorageClient::new(StorageConfig::default()).await.unwrap();
    let mem_count = upstream_draft_count(&mem).await;
    eprintln!("upstream-draft engine=mem count={mem_count} expected=200");
    #[cfg(feature = "rocksdb")]
    {
        let directory = tempfile::tempdir().unwrap();
        let rocks = StorageClient::new_with_durability(
            StorageConfig {
                url: format!("rocksdb://{}", directory.path().join("database").display()),
                ..StorageConfig::default()
            },
            None,
            Some(directory.path().join("journal")),
        )
        .await
        .unwrap();
        let rocks_count = upstream_draft_count(&rocks).await;
        eprintln!("upstream-draft engine=rocksdb count={rocks_count} expected=200");
        rocks.close_owned_command_connection(60_000).await.unwrap();
        assert_eq!(rocks_count, 200);
    }
    // Documents the engine defect; the assertion pins today's behaviour.
    assert!(
        mem_count < 200,
        "mem engine now correct ({mem_count}): update the draft and the purge note"
    );
}
