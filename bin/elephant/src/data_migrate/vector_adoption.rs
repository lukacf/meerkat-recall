//! Import finalization: adopt preserved chunk vectors into the active governed
//! `text-v1` partition, build its HNSW indexes and verify the stored result.
//! See `elephant_storage::historical_vector_adoption`. No provider is called.
//!
//! The indexes are built after the final reconcile and the catch-up bindings:
//! built beside them, a single-threaded HNSW build got a fraction of a core
//! next to the reconcile's row hashing and took about four times as long.

use anyhow::Context;
use elephant_storage::historical_vector_adoption::{
    self as adoption, AdoptionWrite, CorpusBinding, RecipeAttestation, Resolution,
};
use elephant_storage::StorageClient;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

/// An adoption in progress: serving rows written, indexes not yet built.
pub(super) enum Adoption {
    NotAdopted(String, Option<serde_json::Value>),
    Started(Box<AdoptionWrite>, Arc<RecipeAttestation>),
}

impl Adoption {
    /// Serving partitions and their written row counts.
    pub(super) fn serving_partitions(&self) -> BTreeMap<String, u64> {
        match self {
            Self::Started(write, _) => write.serving_partitions.clone(),
            Self::NotAdopted(..) => BTreeMap::new(),
        }
    }
}

/// Resolve the stored profile against the opt-in recipe attestation and the
/// import's actual corpus, then write the serving rows.
pub(super) async fn start(
    dst: &StorageClient,
    source_sha256: &str,
    space: &str,
    corpus: &CorpusBinding,
    legacy_partitions: &[String],
    attestation: Option<Arc<RecipeAttestation>>,
) -> anyhow::Result<Adoption> {
    let attested = attestation
        .as_ref()
        .map(|attestation| -> anyhow::Result<_> {
            Ok(serde_json::json!({"sha256": attestation.sha256()?, "statement": attestation}))
        })
        .transpose()?;
    let target = match adoption::resolve(dst, space, corpus, attestation.as_deref()).await? {
        Resolution::Adopt(target) => target,
        Resolution::NotAdopted(reason) => return Ok(Adoption::NotAdopted(reason, attested)),
    };
    let attestation = attestation.context("adoption resolved without an attestation")?;
    let write = adoption::adopt(dst, source_sha256, &target, legacy_partitions).await?;
    Ok(Adoption::Started(Box::new(write), attestation))
}

/// Build the serving partitions' indexes concurrently, verify the stored
/// serving rows, write the ledger next to the report and return the report
/// section.
pub(super) async fn finish(
    dst: &StorageClient,
    adoption: Adoption,
    report_path: &Path,
) -> anyhow::Result<serde_json::Value> {
    let (write, attestation) = match adoption {
        Adoption::NotAdopted(reason, attestation) => {
            return Ok(
                serde_json::json!({"format":adoption::FORMAT,"state":"not_adopted","reason":reason,"attestation":attestation,"provider_calls":0}),
            )
        }
        Adoption::Started(write, attestation) => (write, attestation),
    };
    let index_started = std::time::Instant::now();
    let mut indexes = tokio::task::JoinSet::new();
    for table in write.serving_partitions.keys() {
        let (dst, table) = (dst.clone(), table.clone());
        indexes.spawn(async move {
            let seconds = adoption::build_partition_index(&dst, &table)
                .await
                .with_context(|| format!("build serving index {table}"))?;
            Ok::<_, anyhow::Error>((table, seconds))
        });
    }
    let mut index_seconds = BTreeMap::new();
    while let Some(built) = indexes.join_next().await {
        match built.context("serving index task").and_then(|built| built) {
            Ok((table, seconds)) => {
                index_seconds.insert(table, seconds);
            }
            Err(error) => {
                // Cancel and await the other index builds before failing.
                indexes.shutdown().await;
                return Err(error);
            }
        }
    }
    let index_wall_seconds = index_started.elapsed().as_secs_f64();
    let verify_started = std::time::Instant::now();
    let verification = adoption::verify(dst, &write, &attestation).await?;
    let verify_seconds = verify_started.elapsed().as_secs_f64();
    let (ledger, ledger_sha256) = adoption::ledger_bytes(&write)?;
    let ledger_path = report_path.with_extension("vector-adoption.jsonl");
    let mut output = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&ledger_path)?;
    output.write_all(&ledger)?;
    output.sync_all()?;
    let cross_tab: Vec<serde_json::Value> = verification
        .cross_tab
        .iter()
        .map(|(key, count)| {
            let mut cell = serde_json::to_value(key)?;
            cell["count"] = (*count).into();
            Ok(cell)
        })
        .collect::<anyhow::Result<_>>()?;
    let cross_tab_sha256 = elephant_storage::digest::sha256_hex(serde_json::to_vec(&cross_tab)?);
    let vectors: u64 = write.legacy_partitions.values().sum();
    let tabulated: u64 = verification.cross_tab.iter().map(|(_, count)| count).sum();
    anyhow::ensure!(
        tabulated == vectors && write.ledger.len() as u64 == verification.index_verified,
        "vector adoption accounting differs"
    );
    Ok(serde_json::json!({
        "format": adoption::FORMAT,
        "state": "adopted_serving_vectors_verified",
        "provider_calls": 0,
        "coverage": "not certified: requires a completed reindex activation, the remaining node inputs and entity vectors",
        "adoption_id": write.target.adoption_id,
        "attestation": {"sha256": write.target.attestation_sha256, "statement": *attestation},
        "adopted_at": write.adopted_at,
        "stored_configuration_at_adoption": write.target,
        "stored_configuration_after_verification": verification.target,
        "preserved_vectors": vectors,
        "adopted_vectors": write.ledger.len(),
        "legacy_partitions": write.legacy_partitions,
        "serving_partitions": write.serving_partitions,
        "cross_tab": cross_tab,
        "cross_tab_sha256": cross_tab_sha256,
        "remainder": verification.remainder,
        "ledger": {
            "file": ledger_path.file_name().map(|name| name.to_string_lossy().into_owned()),
            "entries": write.ledger.len(),
            "sha256": ledger_sha256,
        },
        "verification": verification,
        "seconds": {
            "adopt": write.seconds,
            "index_build": index_seconds,
            "index_wall": index_wall_seconds,
            "verify": verify_seconds,
        },
    }))
}

#[cfg(test)]
#[path = "vector_adoption_tests.rs"]
mod tests;
