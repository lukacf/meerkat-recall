//! Bounded, read-only population and physical-key planning. No provider is resolved.
//! This is an observation, never a dispatch grant, reservation, or coverage certificate.
use crate::{PipelineError, PipelineResult};
use elephant_storage::read_eligibility::ReadAuthorization;
use elephant_storage::{SpaceConfigRepository, StorageClient};
use elephant_types::provider_binding::VectorPartition;
use elephant_types::records::{BaseFields, SpaceConfig};
use elephant_types::RecordId;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

#[derive(Debug, Clone, Serialize)]
/// One private planned input and its prospective physical destination.
pub struct PrivateInputKey {
    /// Original eligible node or entity ID; keep this inventory private.
    pub record_id: String,
    /// SHA-256 of the exact UTF-8 input produced by the shared reindex path.
    pub input_sha256: String,
    /// Byte length of that exact UTF-8 input.
    pub input_bytes: usize,
    /// Read-only observation of the actual writer destination and occupancy.
    pub destination: elephant_storage::reindex_key_plan::PlannedKey,
}
#[derive(Debug, Clone, Serialize)]
/// Complete authorized observation; counts remain subject to caller authorization.
pub struct PlanSummary {
    /// Versioned complete-plan summary format.
    pub format: &'static str,
    /// Exact observed configuration identity.
    pub configuration_id: RecordId,
    /// Observed provider configuration generation.
    pub processing_generation: u64,
    /// Observed content/index generation.
    pub content_generation: u64,
    /// Canonical epoch rechecked after both complete scans.
    pub canonical_epoch: Option<String>,
    /// Configured embedding profile whose input and keys were planned.
    pub profile_id: String,
    /// SHA-256 of the serialized prospective vector partition.
    pub partition_sha256: String,
    /// Rows examined in one complete scan, including ineligible rows.
    pub scanned: u64,
    /// Eligible node inputs in the complete inventory.
    pub eligible_nodes: u64,
    /// Eligible entity inputs in the complete inventory.
    pub eligible_entities: u64,
    /// Planned destination keys observed as already occupied.
    pub occupied_keys: u64,
    /// Total UTF-8 bytes across all eligible inputs.
    pub input_bytes: u64,
    /// Digest of the complete private input/key inventory.
    pub private_inventory_sha256: String,
    /// Always false: planning grants no provider dispatch or activation authority.
    pub dispatch_authorized: bool,
}
/// Finite selected scan budgets. Counts are not a request to truncate a result.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanLimits {
    /// Maximum examined rows per complete scan.
    pub rows: u64,
    /// Maximum total eligible input bytes per complete scan.
    pub input_bytes: u64,
    /// Maximum serialized private inventory bytes per complete scan.
    pub inventory_bytes: u64,
    /// Shared eligibility page size, from 1 through 256.
    pub page_rows: usize,
}
impl PlanLimits {
    fn validate(&self) -> PipelineResult<()> {
        if self.rows == 0
            || self.input_bytes == 0
            || self.inventory_bytes == 0
            || !(1..=256).contains(&self.page_rows)
        {
            return Err(invalid("invalid finite reindex plan limits"));
        }
        Ok(())
    }
}
fn invalid(message: &str) -> PipelineError {
    PipelineError::InvalidInput(message.into())
}
fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn json<T: Serialize>(value: &T) -> PipelineResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| invalid("reindex plan encoding failed"))
}

/// Stream a complete private input/key inventory, then repeat the read-only scan.
/// The caller owns a private sink; no public adapter returns its IDs or text hashes.
/// A sink is incomplete until this function returns success. No provider, queue,
/// configuration or index initializer is called. Both scans share one deadline.
/// # Errors
/// Refuses denied dependencies, changed inputs/occupancy, malformed profiles or bounds.
pub async fn plan_until(
    storage: &StorageClient,
    observed: &SpaceConfig,
    profile_id: &str,
    authorize: &ReadAuthorization<'_>,
    limits: &PlanLimits,
    deadline: Instant,
    sink: &mut (dyn FnMut(&PrivateInputKey) -> PipelineResult<()> + Send),
) -> PipelineResult<PlanSummary> {
    limits.validate()?;
    tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        inner(
            storage, observed, profile_id, authorize, limits, deadline, sink,
        ),
    )
    .await
    .map_err(|_| invalid("reindex plan original deadline exhausted"))?
}
async fn inner(
    storage: &StorageClient,
    observed: &SpaceConfig,
    profile_id: &str,
    authorize: &ReadAuthorization<'_>,
    limits: &PlanLimits,
    deadline: Instant,
    sink: &mut (dyn FnMut(&PrivateInputKey) -> PipelineResult<()> + Send),
) -> PipelineResult<PlanSummary> {
    if !authorize(&observed.base) {
        return Err(invalid("reindex configuration is not authorized"));
    }
    let processing = observed
        .processing
        .as_ref()
        .ok_or_else(|| invalid("processing configuration missing"))?;
    processing
        .validate()
        .map_err(|_| invalid("processing configuration invalid"))?;
    let profile = processing
        .profiles
        .get(profile_id)
        .ok_or_else(|| invalid("configured profile missing"))?;
    let connection = processing
        .connections
        .get(&profile.connection_id)
        .ok_or_else(|| invalid("configured connection missing"))?;
    if connection.revoked {
        return Err(invalid("configured connection revoked"));
    }
    let identity = VectorPartition {
        space_id: observed.base.space_id.clone(),
        provider: connection.provider.clone(),
        account_id: connection.account_id.clone(),
        endpoint: connection.endpoint.clone(),
        profile_id: profile.id.clone(),
        model: profile.model.clone(),
        model_version: profile.model_version.clone(),
        dimensions: profile
            .dimensions
            .ok_or_else(|| invalid("embedding dimensions missing"))?,
        preprocessing: profile.preprocessing.clone(),
    };
    let partition = json(&identity)?;
    let model = elephant_embeddings::governed::policy_for_partition(&identity)
        .map_err(|_| invalid("partition encoding"))?
        .model;
    let canonical = elephant_storage::canonical_commit::CanonicalRepository::new(storage.clone());
    let epoch = canonical.observe_epoch(&observed.base.space_id).await?;
    let denied = AtomicBool::new(false);
    let check = |base: &BaseFields| {
        let allowed = base.space_id == observed.base.space_id && authorize(base);
        if !allowed {
            denied.store(true, Ordering::Relaxed);
        }
        allowed
    };
    let first = scan(
        storage,
        &observed.base.space_id,
        &model,
        identity.dimensions,
        &check,
        limits,
        deadline,
        sink,
    )
    .await?;
    let second = scan(
        storage,
        &observed.base.space_id,
        &model,
        identity.dimensions,
        &check,
        limits,
        deadline,
        &mut |_| Ok(()),
    )
    .await?;
    let current = SpaceConfigRepository::new(storage.clone())
        .get_by_space_id(&observed.base.space_id)
        .await?
        .ok_or_else(|| invalid("configuration disappeared"))?;
    if denied.load(Ordering::Relaxed)
        || first != second
        || json(&current)? != json(observed)?
        || canonical.observe_epoch(&observed.base.space_id).await? != epoch
    {
        return Err(invalid("reindex plan incomplete, unauthorized or changed"));
    }
    Ok(PlanSummary {
        format: "recall-readonly-reindex-plan-v1",
        configuration_id: observed.base.id.clone(),
        processing_generation: processing.generation,
        content_generation: processing.index_generation,
        canonical_epoch: epoch,
        profile_id: profile.id.clone(),
        partition_sha256: hash(&partition),
        scanned: first.scanned,
        eligible_nodes: first.nodes,
        eligible_entities: first.entities,
        occupied_keys: first.occupied,
        input_bytes: first.input_bytes,
        private_inventory_sha256: first.digest,
        dispatch_authorized: false,
    })
}
#[derive(Debug, PartialEq, Eq)]
struct Totals {
    scanned: u64,
    nodes: u64,
    entities: u64,
    occupied: u64,
    input_bytes: u64,
    inventory_bytes: u64,
    digest: String,
}
#[expect(
    clippy::too_many_arguments,
    reason = "Keep authorization, target identity, budgets and the private output sink explicit."
)]
async fn scan(
    storage: &StorageClient,
    space: &str,
    model: &str,
    dims: usize,
    authorize: &ReadAuthorization<'_>,
    limits: &PlanLimits,
    deadline: Instant,
    sink: &mut (dyn FnMut(&PrivateInputKey) -> PipelineResult<()> + Send),
) -> PipelineResult<Totals> {
    let mut totals = Totals {
        scanned: 0,
        nodes: 0,
        entities: 0,
        occupied: 0,
        input_bytes: 0,
        inventory_bytes: 0,
        digest: String::new(),
    };
    let mut digest = Sha256::new();
    for entities in [false, true] {
        let mut cursor: Option<RecordId> = None;
        loop {
            if Instant::now() >= deadline {
                return Err(invalid("reindex plan original deadline exhausted"));
            }
            let (last, complete, count) = if entities {
                let page = crate::embedding_reindex_inputs::entities(
                    storage,
                    space,
                    cursor.as_ref(),
                    limits.page_rows,
                    authorize,
                )
                .await?;
                for (record, text) in page.records.into_iter().zip(page.texts) {
                    let destination =
                        elephant_storage::reindex_key_plan::entity(storage, &record, model).await?;
                    add(
                        &mut totals,
                        &mut digest,
                        limits,
                        &record.base.id,
                        &text,
                        destination,
                        sink,
                    )?;
                    totals.entities += 1;
                }
                page.reader.verify_current().await?;
                (page.last, page.complete, page.scanned)
            } else {
                let page = crate::embedding_reindex_inputs::nodes(
                    storage,
                    space,
                    cursor.as_ref(),
                    limits.page_rows,
                    authorize,
                )
                .await?;
                for (record, text) in page.records.into_iter().zip(page.texts) {
                    let destination =
                        elephant_storage::reindex_key_plan::node(storage, &record, model, dims)
                            .await?;
                    add(
                        &mut totals,
                        &mut digest,
                        limits,
                        &record.base.id,
                        &text,
                        destination,
                        sink,
                    )?;
                    totals.nodes += 1;
                }
                page.reader.verify_current().await?;
                (page.last, page.complete, page.scanned)
            };
            totals.scanned = totals
                .scanned
                .checked_add(count as u64)
                .ok_or_else(|| invalid("reindex count overflow"))?;
            if totals.scanned > limits.rows {
                return Err(invalid("reindex population exceeds selected bound"));
            }
            if complete {
                break;
            }
            let next: RecordId = last
                .ok_or_else(|| invalid("reindex page cursor absent"))?
                .parse()
                .map_err(|_| invalid("reindex cursor invalid"))?;
            if cursor.as_ref() == Some(&next) {
                return Err(invalid("reindex cursor did not advance"));
            }
            cursor = Some(next);
        }
    }
    totals.digest = hex::encode(digest.finalize());
    Ok(totals)
}
fn add(
    totals: &mut Totals,
    digest: &mut Sha256,
    limits: &PlanLimits,
    id: &RecordId,
    text: &str,
    destination: elephant_storage::reindex_key_plan::PlannedKey,
    sink: &mut (dyn FnMut(&PrivateInputKey) -> PipelineResult<()> + Send),
) -> PipelineResult<()> {
    totals.input_bytes = totals
        .input_bytes
        .checked_add(text.len() as u64)
        .ok_or_else(|| invalid("input size overflow"))?;
    if totals.input_bytes > limits.input_bytes {
        return Err(invalid("reindex input bound exceeded"));
    }
    totals.occupied += u64::from(destination.occupied);
    let entry = PrivateInputKey {
        record_id: id.to_string(),
        input_sha256: hash(text.as_bytes()),
        input_bytes: text.len(),
        destination,
    };
    let bytes = json(&entry)?;
    totals.inventory_bytes = totals
        .inventory_bytes
        .checked_add(bytes.len() as u64 + 1)
        .ok_or_else(|| invalid("inventory size overflow"))?;
    if totals.inventory_bytes > limits.inventory_bytes {
        return Err(invalid("reindex inventory bound exceeded"));
    }
    digest.update(&bytes);
    digest.update(b"\n");
    sink(&entry)
}
