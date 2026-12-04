//! R-O01 warm-up: every space is visited within the caps, a broken space does
//! not stop the others, a cap ends the warm-up as Capped, active partitions
//! are chosen by the space's own model, and nothing is written.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]
use super::*;
use elephant_storage::{Repository, SpaceConfigRepository};
use elephant_types::records::SpaceConfig;
use elephant_types::{RecordId, TableName};

async fn space(storage: &StorageClient, space_id: &str) {
    let config: SpaceConfig = serde_json::from_value(serde_json::json!({
        "id": RecordId::new_v4(TableName::SpaceConfig),
        "space_id": space_id,
        "created_at": chrono::Utc::now(), "updated_at": chrono::Utc::now(),
        "created_by": "test", "provenance": {},
        "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
        "subjects": [], "subjects_state": "complete",
        "embedding_provider": "fake", "embedding_model": "warm-model", "embedding_dims": 4
    }))
    .unwrap();
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .unwrap();
}

fn pending() -> Arc<Mutex<WarmupReport>> {
    Arc::new(Mutex::new(WarmupReport {
        state: WarmupState::Pending,
        warmup_capped: false,
        elapsed_ms: 0,
        spaces: Vec::new(),
    }))
}

fn outcomes(report: &Arc<Mutex<WarmupReport>>) -> (WarmupState, bool, Vec<SpaceOutcome>) {
    let report = report.lock().unwrap();
    (
        report.state,
        report.warmup_capped,
        report.spaces.iter().map(|space| space.outcome).collect(),
    )
}

#[tokio::test]
async fn every_space_is_warmed_and_the_warmup_ends_warm() {
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            StorageClient::new_memory().await.unwrap()
        };
        space(&storage, "alpha").await;
        space(&storage, "beta").await;
        let report = pending();
        warm(&storage, Duration::from_secs(30), &report).await;
        assert_eq!(
            outcomes(&report),
            (
                WarmupState::Warm,
                false,
                vec![SpaceOutcome::Ok, SpaceOutcome::Ok]
            ),
            "embedded={embedded}"
        );
    }
}

#[tokio::test]
async fn a_failing_space_does_not_stop_the_others() {
    let storage = StorageClient::new_embedded().await.unwrap();
    for name in ["alpha", "beta", "gamma"] {
        space(&storage, name).await;
    }
    let report = pending();
    warm_with(
        &storage,
        Duration::from_secs(30),
        Duration::from_secs(10),
        &report,
        &|position| {
            Box::pin(async move {
                if position == 0 {
                    Err("broken index".into())
                } else {
                    Ok(())
                }
            })
        },
    )
    .await;
    assert_eq!(
        outcomes(&report),
        (
            WarmupState::Warm,
            false,
            vec![SpaceOutcome::Errors, SpaceOutcome::Ok, SpaceOutcome::Ok]
        )
    );
}

#[tokio::test]
async fn a_hanging_space_times_out_and_the_cap_ends_the_warmup_capped() {
    let storage = StorageClient::new_embedded().await.unwrap();
    for name in ["alpha", "beta", "gamma"] {
        space(&storage, name).await;
    }
    let report = pending();
    let started = Instant::now();
    warm_with(
        &storage,
        Duration::from_millis(600),
        Duration::from_millis(400),
        &report,
        &|_| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            })
        },
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(5));
    let (state, capped, spaces) = outcomes(&report);
    assert_eq!((state, capped), (WarmupState::Capped, true));
    assert_eq!(spaces.len(), 3, "every space is reported: {spaces:?}");
    assert_eq!(spaces[0], SpaceOutcome::TimedOut);
    assert_eq!(spaces[2], SpaceOutcome::NotReached);
    assert!(report.lock().unwrap().allows_ready());
}

#[test]
fn only_the_query_policys_partitions_are_read() {
    let key = |model: &str, dims: usize| {
        elephant_embeddings::PartitionKey::new("default".into(), "L0".into(), model.into(), dims)
            .unwrap()
            .table_name()
    };
    let tables = vec![
        key("recall:warm", 4),
        key("recall:warm", 8),
        key("warm", 4),
        "doc".to_owned(),
        "emb__not_a_partition".to_owned(),
    ];
    let active = query_partitions(
        &tables,
        &elephant_embeddings::EmbeddingPolicy::new("openai", "recall:warm", 4),
    );
    assert_eq!(
        active
            .iter()
            .map(elephant_embeddings::PartitionKey::table_name)
            .collect::<Vec<_>>(),
        vec![key("recall:warm", 4)]
    );
}

/// Row count of every table, and the table set.
async fn snapshot(storage: &StorageClient) -> Vec<(String, i64)> {
    let mut tables = storage.list_tables().await.unwrap();
    tables.sort();
    let mut counts = Vec::new();
    for table in tables {
        let mut response = storage
            .query_bind(
                "SELECT count() AS rows FROM type::table($table) GROUP ALL",
                serde_json::json!({ "table": table }),
            )
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = response.take(0).unwrap();
        let count = rows
            .first()
            .and_then(|row| row["rows"].as_i64())
            .unwrap_or(0);
        counts.push((table, count));
    }
    counts
}

/// The warm-up only reads: no table is created and no row is written.
#[tokio::test]
async fn the_warmup_writes_nothing() {
    let storage = StorageClient::new_memory().await.unwrap();
    space(&storage, "alpha").await;
    space(&storage, "beta").await;
    // A bound space: its query binding is resolved and its partitions read.
    bound_space(&storage, "gamma", "text-embedding-3-large").await;
    let binding = SpaceConfigRepository::new(storage.clone())
        .authorize_model_operation(
            "gamma",
            elephant_types::provider_binding::ModelOperation::QueryEmbedding,
            None,
        )
        .await
        .unwrap();
    let serving = elephant_embeddings::governed::policy_for_binding(&binding)
        .unwrap()
        .model;
    partition(&storage, "default", "L0", &serving).await;
    let before = snapshot(&storage).await;
    let report = pending();
    warm(&storage, Duration::from_secs(30), &report).await;
    let report = report.lock().unwrap().clone();
    assert_eq!(report.state, WarmupState::Warm);
    let mut warmed: Vec<_> = report
        .spaces
        .iter()
        .map(|space| (space.query_bound, space.partitions))
        .collect();
    warmed.sort_unstable();
    assert_eq!(warmed, vec![(false, 0), (false, 0), (true, 1)]);
    assert_eq!(snapshot(&storage).await, before);
}

/// A space whose query embedding is bound to `model` (3 dimensions).
async fn bound_space(storage: &StorageClient, space_id: &str, model: &str) {
    use elephant_types::provider_binding::{
        ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
    };
    use std::collections::BTreeMap;
    let mut base = elephant_types::records::base::BaseFields::new(
        RecordId::new_v4(TableName::SpaceConfig),
        space_id.into(),
        "test".into(),
    );
    base.subjects_state = elephant_types::records::base::SubjectsState::Complete;
    let processing = SpaceProcessingConfig {
        generation: 1,
        index_generation: 0,
        policy_id: "default".into(),
        connections: BTreeMap::from([(
            "connection".into(),
            ProviderConnection {
                id: "connection".into(),
                provider: "openai".into(),
                account_id: "account".into(),
                endpoint: "https://provider.test/v1".into(),
                credential_ref: Some("WARMUP_TEST_ONLY".into()),
                credential_generation: 1,
                revoked: false,
            },
        )]),
        profiles: BTreeMap::from([(
            "profile".into(),
            ModelProfile {
                id: "profile".into(),
                connection_id: "connection".into(),
                model: model.into(),
                model_version: "1".into(),
                dimensions: Some(3),
                preprocessing: "text-v1".into(),
                summary: None,
            },
        )]),
        bindings: BTreeMap::from([(
            ModelOperation::QueryEmbedding,
            OperationBinding {
                id: "query".into(),
                profile_id: "profile".into(),
                revoked: false,
            },
        )]),
        active_embedding_profile_id: Some("profile".into()),
        pending_reindex: None,
        completed_embedding_reindex: None,
    };
    SpaceConfigRepository::new(storage.clone())
        .create(SpaceConfig {
            base,
            embedding_provider: "openai".into(),
            embedding_model: model.into(),
            embedding_dims: 3,
            processing: Some(processing),
            purpose: None,
            skill: None,
        })
        .await
        .unwrap();
}

async fn partition(storage: &StorageClient, policy: &str, level: &str, model: &str) {
    let key = elephant_embeddings::PartitionKey::new(policy.into(), level.into(), model.into(), 3)
        .unwrap();
    storage
        .query_checked(&elephant_embeddings::PartitionManager::create_partition_ddl(&key))
        .await
        .unwrap();
}

/// Semantic search reads the partitions named by the governed query policy
/// (`recall:{..}`), not those named by the space config's plain model name.
#[tokio::test]
async fn a_bound_space_warms_the_partitions_its_queries_read() {
    let storage = StorageClient::new_memory().await.unwrap();
    bound_space(&storage, "alpha", "text-embedding-3-large").await;
    let binding = SpaceConfigRepository::new(storage.clone())
        .authorize_model_operation(
            "alpha",
            elephant_types::provider_binding::ModelOperation::QueryEmbedding,
            None,
        )
        .await
        .unwrap();
    let serving = elephant_embeddings::governed::policy_for_binding(&binding)
        .unwrap()
        .model;
    assert!(serving.starts_with("recall:"));
    partition(&storage, "default", "L0", &serving).await;
    partition(&storage, "household-v1", "L1", &serving).await;
    // The plain-model twin a search never reads.
    partition(&storage, "default", "L0", "text-embedding-3-large").await;
    let report = pending();
    warm(&storage, Duration::from_secs(30), &report).await;
    let report = report.lock().unwrap().clone();
    assert_eq!(report.state, WarmupState::Warm);
    assert_eq!(
        (
            report.spaces[0].partitions,
            report.spaces[0].partition_errors
        ),
        (2, 0),
        "{report:?}"
    );
}

/// Discovery of the spaces and tables is inside the overall cap: a lookup
/// that never answers ends the warm-up as Capped at the cap, with no space
/// entry, and readiness may go ready.
#[tokio::test]
async fn a_stalled_discovery_ends_the_warmup_capped_at_the_cap() {
    let storage = StorageClient::new_embedded().await.unwrap();
    space(&storage, "alpha").await;
    let report = pending();
    let started = Instant::now();
    warm_discovered(
        &storage,
        Duration::from_millis(200),
        Duration::from_secs(30),
        &report,
        &|_| Box::pin(async { Ok(()) }),
        std::future::pending(),
    )
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the cap bounds discovery: {:?}",
        started.elapsed()
    );
    assert_eq!(outcomes(&report), (WarmupState::Capped, true, Vec::new()));
    assert!(report.lock().unwrap().allows_ready());
}

/// The summary carries the process-wide fields and no per-space entry.
#[tokio::test]
async fn the_summary_has_no_per_space_entry() {
    let storage = StorageClient::new_embedded().await.unwrap();
    space(&storage, "alpha").await;
    space(&storage, "beta").await;
    let report = pending();
    warm(&storage, Duration::from_secs(30), &report).await;
    let report = report.lock().unwrap().clone();
    assert_eq!(report.spaces.len(), 2);
    let summary = serde_json::to_value(report.summary()).unwrap();
    assert_eq!(
        summary
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(["elapsed_ms", "state", "warmup_capped"])
    );
    assert_eq!(summary["state"], "warm");
}
