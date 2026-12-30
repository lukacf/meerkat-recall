#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::data_migrate::source_spool::SourceSpool;
use crate::data_migrate::streaming::integration_tests::{planner_fixture, write_config};
use crate::data_migrate::streaming::TransferTuning;
use elephant_storage::StorageError;
use std::path::Path;

async fn schema_client() -> StorageClient {
    let client = StorageClient::new_memory().await.unwrap();
    client
        .with_transfer_barrier(&"c".repeat(64), |exclusive| async move {
            elephant_migrations::apply_transfer_schema(&exclusive)
                .await
                .map_err(StorageError::DataIntegrityError)?;
            elephant_storage::historical_source_pair::initialize_transfer_schema(&exclusive).await
        })
        .await
        .unwrap();
    client
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn reviewed_events_cover_every_table_a_transfer_writes() {
    let client = schema_client().await;
    let mut unknown = Vec::new();
    let mut tables: Vec<&str> = crate::data_migrate::SUPPORTED_TABLES.to_vec();
    tables.extend([
        "space_config",
        elephant_storage::historical_source_pair::TABLE,
    ]);
    for table in tables {
        let info = table_info(&client, table).await.unwrap();
        for (name, definition) in definitions(&info, "events").unwrap() {
            if classify(table, &name, &definition).is_err() {
                unknown.push(format!(
                    "{table} {name} {}",
                    template_sha256(table, &definition)
                ));
            }
        }
    }
    unknown.sort();
    unknown.dedup();
    // Conditional on the artifact type, so a native-disposition bulk load with
    // work artifacts is refused rather than replayed.
    assert_eq!(
        unknown,
        ["work_artifact reprocess_selection_predicate_fence dba75b297b072ce0e82741bcf204a4c4d6c6674adcf7ad0a4c6c1718dc88039b"],
        "unreviewed events"
    );
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn an_unreviewed_event_refuses_staging_before_any_removal() {
    let client = schema_client().await;
    client
        .query_checked("DEFINE EVENT extra_effect ON TABLE doc WHEN $event = 'CREATE' THEN { CREATE probe SET at = time::now() };")
        .await
        .unwrap();
    let before = table_info(&client, "doc").await.unwrap();
    assert!(
        BulkLoad::begin(&client, &BTreeSet::from(["doc".to_owned()]))
            .await
            .is_err()
    );
    assert_eq!(table_info(&client, "doc").await.unwrap(), before);
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn staging_removes_events_and_search_indexes_and_restore_is_exact() {
    let client = schema_client().await;
    let staged = BTreeSet::from([
        "doc".to_owned(),
        "entity".to_owned(),
        "space_config".to_owned(),
    ]);
    let before = table_info(&client, "doc").await.unwrap();
    let bulk = BulkLoad::begin(&client, &staged).await.unwrap();
    let during = table_info(&client, "doc").await.unwrap();
    assert!(definitions(&during, "events").unwrap().is_empty());
    assert!(definitions(&during, "indexes")
        .unwrap()
        .values()
        .all(|definition| !definition.contains(" SEARCH ")));
    assert!(
        definitions(&during, "indexes").unwrap().len()
            < definitions(&before, "indexes").unwrap().len()
    );
    // Replaying a census with an update is refused before any effect.
    let census = WriteCensus {
        other: 1,
        ..WriteCensus::default()
    };
    assert!(bulk
        .finish(
            &client,
            &census,
            &BTreeSet::new(),
            &BTreeSet::new(),
            ("household", 0)
        )
        .await
        .is_err());
    let mut restore = BulkLoad {
        search_started: BTreeSet::new(),
        search_worker: None,
        hooks: None,
        tables: BTreeMap::from([(
            "doc".to_owned(),
            StagedTable {
                info: before.clone(),
                events: definitions(&before, "events")
                    .unwrap()
                    .into_iter()
                    .map(|(name, definition)| {
                        let kind = classify("doc", &name, &definition).unwrap();
                        (name, (kind, definition))
                    })
                    .collect(),
                search_indexes: definitions(&before, "indexes")
                    .unwrap()
                    .into_iter()
                    .filter(|(_, definition)| definition.contains(" SEARCH "))
                    .collect(),
            },
        )]),
    };
    restore.restore(&client).await.unwrap();
    assert_eq!(table_info(&client, "doc").await.unwrap(), before);
}

struct Transfer {
    client: StorageClient,
    report: serde_json::Value,
}

async fn transfer(root: &Path, plan: &Path, tuning: TransferTuning) -> Transfer {
    let config = write_config(root);
    let scratch = root.join("checks.sqlite");
    let report = root.join("report.json");
    let receipts = root.join("adoption.jsonl");
    let spool = SourceSpool::open(plan, &scratch).unwrap();
    let adoption = crate::data_migrate::historical_adopt::prepare(
        &spool,
        plan,
        &config,
        &root.join("adoption.sqlite"),
    )
    .unwrap();
    let digest = spool.source_sha256.clone();
    let client = StorageClient::new_memory().await.unwrap();
    let saved = report.clone();
    client
        .with_transfer_barrier(&digest, move |exclusive| async move {
            Box::pin(crate::data_migrate::streaming::copy_with_proof(
                &spool, &exclusive, &scratch, &report, adoption, &receipts, None, tuning,
            ))
            .await
            .map_err(|e| StorageError::DataIntegrityError(format!("{e:#}")))
        })
        .await
        .unwrap();
    Transfer {
        client,
        report: serde_json::from_slice(&std::fs::read(saved).unwrap()).unwrap(),
    }
}

async fn values(client: &StorageClient, sql: &str) -> Native {
    let mut response = client.query_checked(sql).await.unwrap();
    let value: NativeQueryValue = response.take(0).unwrap();
    value.into_inner()
}

/// Rows of the tables written only by the copy: the copied tables except
/// those adoption rewrites, plus every vector partition.
async fn copied_fingerprints(
    client: &StorageClient,
    report: &serde_json::Value,
) -> BTreeMap<String, Native> {
    let mut tables: BTreeSet<String> = report["copied_tables"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(table, count)| {
            count.as_u64().unwrap() > 0
                && !["doc", "source", "chunk_embedding"].contains(&table.as_str())
        })
        .map(|(table, _)| table.clone())
        .collect();
    tables.extend(
        client
            .list_tables()
            .await
            .unwrap()
            .into_iter()
            .filter(|table| table.starts_with("emb__")),
    );
    assert!(tables.len() > 3);
    let mut out = BTreeMap::new();
    for table in tables {
        out.insert(
            table.clone(),
            values(
                client,
                &format!("SELECT type::string(id) AS id, crypto::sha256(type::string($this)) AS sha FROM {table} ORDER BY id"),
            )
            .await,
        );
    }
    out
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Both complete transfers are compared after their custody callbacks end."
)]
async fn bulk_load_matches_live_row_events_exactly() {
    let directory = tempfile::tempdir().unwrap();
    let plan = planner_fixture(directory.path());
    let live_root = directory.path().join("live");
    let bulk_root = directory.path().join("bulk");
    std::fs::create_dir(&live_root).unwrap();
    std::fs::create_dir(&bulk_root).unwrap();
    let live = transfer(
        &live_root,
        &plan,
        TransferTuning {
            bulk: false,
            parallelism: 1,
            ..TransferTuning::default()
        },
    )
    .await;
    let bulk = transfer(
        &bulk_root,
        &plan,
        TransferTuning {
            bulk: true,
            parallelism: 3,
            ..TransferTuning::default()
        },
    )
    .await;
    assert!(live.report.get("bulk_load").is_none());
    let summary = &bulk.report["bulk_load"];
    assert_eq!(summary["schema_restored_verified"], true);
    assert!(summary["physical_read_fence_buckets"].as_u64().unwrap() > 0);
    for key in [
        "state",
        "copied_tables",
        "source_lexical_rows_sha256",
        "entity_name_embedding",
        "historical_work_holds",
    ] {
        assert_eq!(live.report[key], bulk.report[key], "{key}");
    }
    // Every effect of the live events: guard revisions, index generation,
    // epochs and physical fences, for every space.
    for sql in [
        "SELECT space_id, revision, membership_count, version FROM source_erasure_guard ORDER BY space_id",
        "SELECT space_id, processing.index_generation AS generation, processing FROM space_config ORDER BY space_id",
        "SELECT type::string(id) AS id FROM canonical_epoch ORDER BY id",
        "SELECT type::string(id) AS id, version FROM native_read_fence ORDER BY id",
    ] {
        assert_eq!(
            values(&live.client, sql).await,
            values(&bulk.client, sql).await,
            "{sql}"
        );
    }
    assert_eq!(
        copied_fingerprints(&live.client, &live.report).await,
        copied_fingerprints(&bulk.client, &bulk.report).await
    );
    // Identical schema, except that bulk vector partitions defer their HNSW index.
    let partitions = summary["deferred_ann_partitions"].as_array().unwrap();
    assert!(!partitions.is_empty());
    for table in live.client.list_tables().await.unwrap() {
        let live_info = table_info(&live.client, &table).await.unwrap();
        let bulk_info = table_info(&bulk.client, &table).await.unwrap();
        if partitions
            .iter()
            .any(|partition| partition == table.as_str())
        {
            assert!(definitions(&live_info, "indexes")
                .unwrap()
                .contains_key(&format!("{table}_hnsw")));
            assert!(definitions(&bulk_info, "indexes").unwrap().is_empty());
            assert_eq!(
                definitions(&live_info, "events").unwrap(),
                definitions(&bulk_info, "events").unwrap()
            );
        } else {
            assert_eq!(live_info, bulk_info, "{table}");
        }
    }
    // Rebuilt SEARCH indexes answer, and score, as the live ones do.
    for term in ["original", "the", "text", "a"] {
        let search = format!("SELECT type::string(id) AS id, search::score(1) AS score FROM doc WHERE text @1@ '{term}' ORDER BY id");
        assert_eq!(
            values(&live.client, &search).await,
            values(&bulk.client, &search).await,
            "{term}"
        );
    }
    bulk.client.verify_journal_identity().await.unwrap();
    assert!(bulk.client.recovery_status().ready);
}

/// Run a transfer expected to fail; returns the target and the error.
async fn failing_transfer(
    root: &Path,
    plan: &Path,
    tuning: TransferTuning,
) -> (StorageClient, String) {
    let config = write_config(root);
    let scratch = root.join("checks.sqlite");
    let report = root.join("report.json");
    let receipts = root.join("adoption.jsonl");
    let spool = SourceSpool::open(plan, &scratch).unwrap();
    let adoption = crate::data_migrate::historical_adopt::prepare(
        &spool,
        plan,
        &config,
        &root.join("adoption.sqlite"),
    )
    .unwrap();
    let digest = spool.source_sha256.clone();
    let client = StorageClient::new_memory().await.unwrap();
    let error = client
        .with_transfer_barrier(&digest, move |exclusive| async move {
            Box::pin(crate::data_migrate::streaming::copy_with_proof(
                &spool, &exclusive, &scratch, &report, adoption, &receipts, None, tuning,
            ))
            .await
            .map_err(|e| StorageError::DataIntegrityError(format!("{e:#}")))
        })
        .await
        .unwrap_err();
    (client, error.to_string())
}

/// A failure at setup (after the archive producer starts), during the copy
/// (with the SEARCH worker running), while reading the document fence keys
/// for the finalization, or in the bulk finalization returns only after every
/// background worker has stopped, keeps the original error and leaves the
/// transfer marker and no report.
#[tokio::test]
async fn every_failure_returns_only_after_its_background_workers_stop() {
    use crate::data_migrate::streaming::TestHooks;
    use std::sync::atomic::Ordering::SeqCst;
    for point in ["setup", "copy", "fence", "finalize"] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let plan = planner_fixture(root);
        let hooks = std::sync::Arc::new(TestHooks {
            fail_at: Some(point),
            hold: std::time::Duration::from_millis(400),
            ..TestHooks::default()
        });
        let (client, error) = failing_transfer(
            root,
            &plan,
            TransferTuning {
                parallelism: 3,
                hooks: Some(hooks.clone()),
                ..TransferTuning::default()
            },
        )
        .await;
        assert!(
            error.contains(&format!("injected failure at {point}")),
            "{point}: {error}"
        );
        assert!(
            hooks.archive_stopped.load(SeqCst),
            "{point}: the archive producer outlived the transfer"
        );
        if point != "setup" {
            assert!(
                hooks.search_started.load(SeqCst),
                "{point}: no SEARCH worker"
            );
            assert!(
                hooks.search_stopped.load(SeqCst),
                "{point}: the SEARCH worker outlived the transfer"
            );
        }
        // The incomplete transfer marker remains: a new transfer is refused.
        let retry = client
            .with_transfer_barrier(&"d".repeat(64), |_| async { Ok(()) })
            .await
            .unwrap_err()
            .to_string();
        assert!(
            retry.contains("incomplete target maintenance"),
            "{point}: {retry}"
        );
        assert!(!root.join("report.json").exists(), "{point}");
    }
}
