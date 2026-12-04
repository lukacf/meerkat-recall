//! Build the HNSW indexes a bulk transfer deferred, from the stored vectors.
//!
//! The command reads the completed transfer report, defines each listed
//! partition's index exactly as a live transfer would and appends one receipt
//! line per partition. A definition is committed only after its build
//! completes, so an interrupted run is resumed by running the command again;
//! a finished partition is reported as already present only when its stored
//! definition equals the complete expected one (field, dimension, F32,
//! COSINE and every effective parameter). Any other existing definition is
//! refused and left unchanged. Rebuilding an index reads the preserved
//! vectors; nothing is re-embedded.

use anyhow::{ensure, Context};
use elephant_embeddings::PartitionKey;
use elephant_storage::StorageClient;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;

/// Deferred vector partitions built concurrently.
const PARALLELISM: usize = 4;

#[derive(clap::Args, Debug, Clone)]
pub struct DataMigrateAnnArgs {
    #[command(flatten)]
    pub target: super::TransferTarget,
    /// Completed bulk transfer report listing `bulk_load.deferred_ann_partitions`.
    #[arg(long)]
    pub report: PathBuf,
    /// New JSONL receipt file; existing paths are never overwritten.
    #[arg(long)]
    pub receipt: PathBuf,
}

fn deferred_partitions(report: &serde_json::Value) -> anyhow::Result<Vec<PartitionKey>> {
    ensure!(
        report["format"] == "recall-legacy-transfer-v2"
            && report["bulk_load"]["format"] == "recall-bulk-load-v1",
        "report is not a completed bulk transfer"
    );
    report["bulk_load"]["deferred_ann_partitions"]
        .as_array()
        .context("deferred partitions missing")?
        .iter()
        .map(|table| {
            let table = table.as_str().context("partition name")?;
            let key = PartitionKey::from_table_name(table)?;
            ensure!(key.table_name() == table, "partition name is not canonical");
            Ok(key)
        })
        .collect()
}

async fn build(dst: StorageClient, key: PartitionKey) -> anyhow::Result<serde_json::Value> {
    let table = key.table_name();
    let started = std::time::Instant::now();
    // An existing index must equal the complete expected definition (field,
    // dimension, F32, COSINE and every effective parameter); a different one
    // is refused and left in place.
    let (present, definition, _) =
        elephant_storage::historical_vector_adoption::ensure_partition_index(&dst, &key).await?;
    let mut response = dst
        .query_checked(&format!("RETURN count(SELECT id FROM {table})"))
        .await?;
    let rows: Option<u64> = response.take(0)?;
    Ok(serde_json::json!({
        "partition": table,
        "state": if present { "already_present" } else { "built" },
        "rows": rows.context("partition row count")?,
        "index_definition_sha256": hex::encode(Sha256::digest(definition.as_bytes())),
        "seconds": started.elapsed().as_secs_f64(),
    }))
}

pub async fn run(args: DataMigrateAnnArgs) -> anyhow::Result<()> {
    let report: serde_json::Value = serde_json::from_slice(&std::fs::read(&args.report)?)?;
    let partitions = deferred_partitions(&report)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut receipt = options.open(&args.receipt)?;
    let client = args.target.connect().await?;
    let result = async {
        let started = std::time::Instant::now();
        let mut results = BTreeMap::new();
        let mut pending = partitions.into_iter();
        let mut builds = tokio::task::JoinSet::new();
        loop {
            while builds.len() < PARALLELISM {
                let Some(key) = pending.next() else {
                    break;
                };
                builds.spawn(build(client.clone(), key));
            }
            let Some(done) = builds.join_next().await else {
                break;
            };
            let line = done.context("HNSW build task")??;
            serde_json::to_writer(&mut receipt, &line)?;
            receipt.write_all(b"\n")?;
            receipt.sync_all()?;
            results.insert(line["partition"].to_string(), line);
        }
        serde_json::to_writer(
            &mut receipt,
            &serde_json::json!({"format":"recall-ann-rebuild-v1","state":"complete",
                "partitions":results.len(),"seconds":started.elapsed().as_secs_f64(),
                "source_sha256":report["source_sha256"]}),
        )?;
        receipt.write_all(b"\n")?;
        receipt.sync_all()?;
        Ok(())
    }
    .await;
    super::finish_owned_connection(client, result).await
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use elephant_embeddings::PartitionManager;

    #[test]
    fn only_canonical_partitions_of_a_bulk_report_are_accepted() {
        let key = PartitionKey::new("policy".into(), "L0".into(), "model".into(), 3).unwrap();
        let report = |partitions: serde_json::Value| {
            serde_json::json!({"format":"recall-legacy-transfer-v2",
                "bulk_load":{"format":"recall-bulk-load-v1","deferred_ann_partitions":partitions}})
        };
        let keys = deferred_partitions(&report(serde_json::json!([key.table_name()]))).unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].table_name(), key.table_name());
        assert!(deferred_partitions(&report(serde_json::json!(["doc"]))).is_err());
        assert!(
            deferred_partitions(&serde_json::json!({"format":"recall-legacy-transfer-v2"}))
                .is_err()
        );
    }

    async fn partition(key: &PartitionKey) -> StorageClient {
        let client = StorageClient::new_memory().await.unwrap();
        let table = key.table_name();
        client
            .query_checked(&PartitionManager::create_partition_table_ddl(key))
            .await
            .unwrap();
        client
            .query_checked(&format!(
                "CREATE {table}:1 SET vector=[1,0,0], other=[1,0,0]; CREATE {table}:2 SET vector=[0,1,0], other=[0,1,0];"
            ))
            .await
            .unwrap();
        client
    }

    async fn definition(client: &StorageClient, table: &str) -> Option<String> {
        elephant_storage::historical_vector_adoption::partition_index_definition(client, table)
            .await
            .unwrap()
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
    )]
    async fn resume_accepts_only_the_complete_expected_index_definition() {
        let key = PartitionKey::new("policy".into(), "L0".into(), "model".into(), 3).unwrap();
        let table = key.table_name();
        let client = partition(&key).await;
        let built = build(client.clone(), key.clone()).await.unwrap();
        assert_eq!(built["state"], "built");
        let resumed = build(client.clone(), key.clone()).await.unwrap();
        assert_eq!(resumed["state"], "already_present");
        assert_eq!(
            resumed["index_definition_sha256"],
            built["index_definition_sha256"]
        );
        // Same dimension, but another field, distance, vector type or effective
        // parameter: refused, and the existing definition is left unchanged.
        for wrong in [
            "FIELDS other HNSW DIMENSION 3 TYPE F32 DIST COSINE",
            "FIELDS vector HNSW DIMENSION 3 TYPE F32 DIST EUCLIDEAN",
            "FIELDS vector HNSW DIMENSION 3 TYPE F64 DIST COSINE",
            "FIELDS vector HNSW DIMENSION 3 TYPE F32 DIST COSINE EFC 40 M 6",
        ] {
            let client = partition(&key).await;
            client
                .query_checked(&format!(
                    "DEFINE INDEX {table}_hnsw ON TABLE {table} {wrong};"
                ))
                .await
                .unwrap();
            let before = definition(&client, &table).await;
            assert!(before.is_some());
            assert!(build(client.clone(), key.clone()).await.is_err(), "{wrong}");
            assert_eq!(definition(&client, &table).await, before, "{wrong}");
        }
    }
}
