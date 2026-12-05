//! Governed whole-proposal re-extraction. Existing run/artifact records retain
//! inputs and history; queue attempts, provider receipts and source fences remain
//! authoritative. This module grants no publication or provider permission.
use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use elephant_storage::{
    Repository, StorageClient, WorkArtifactRepository, WorkItemRepository, WorkRunRepository,
};
use elephant_types::publication::AttemptFence;
use elephant_types::records::work::{ArtifactStatus, WorkArtifact, WorkItem, WorkRun};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::execution_contract::{AttemptUsage, UsageBasis};
use super::extraction_work_kinds::{
    ExtractionArtifactData, WithheldAssertions, WithheldReason, KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE,
};
use super::grounding::{same_authorization_partition, GroundingLineage};
use super::source_stage::SourceStageContext;
use super::staged_commit::{validate_artifacts, StagedCommit};
use crate::extraction::{ExtractionBudget, ExtractionContext, ExtractionRepairContext, Extractor};
use crate::PipelineError;

/// Frozen execution input retained in the existing WorkRun metrics.
pub const EXTRACTION_BUDGET_KEY: &str = "grounded_extraction_budget_v1";
pub(crate) const REJECTION_KEY: &str = "grounded_extraction_rejection_v1";
/// Execution time of the work's earlier runs, recorded on each run at prepare.
/// Older releases ignore it and keep reading the anchored deadline.
const EXECUTION_KEY: &str = "grounded_extraction_execution_v1";

/// The wall time a run has to account for: its earlier runs' recorded
/// execution and its own start. Queue and hold time between runs is not
/// execution and never spends the allowance.
#[derive(Debug, Clone, Copy)]
struct Execution {
    consumed_ms: u64,
    started_at: DateTime<Utc>,
}

/// The run's recorded execution basis, or `None` for a run prepared by an
/// older release (which then keeps the anchored deadline).
fn execution(run: &WorkRun) -> Option<Execution> {
    let consumed_ms = run
        .metrics
        .custom
        .get(EXECUTION_KEY)?
        .get("consumed_ms")?
        .as_u64()?;
    Some(Execution {
        consumed_ms,
        started_at: run.started_at,
    })
}

/// Total execution time of earlier runs, from the run records Recall wrote.
/// A run without a completion or with an impossible duration makes the total
/// unknown: the caller treats that as the whole allowance spent.
fn earlier_execution_ms(prior: &[WorkRun]) -> Option<u64> {
    prior.iter().try_fold(0_u64, |total, run| {
        let completed = run.completed_at?;
        let millis = completed
            .signed_duration_since(run.started_at)
            .num_milliseconds();
        total.checked_add(u64::try_from(millis).ok()?)
    })
}

/// The typed cause of a node extraction that failed deterministically.
const NODE_FAILURE_KEY: &str = "grounded_extraction_node_failure_v1";

/// Whether a typed extraction cause belongs to the node's own content: the
/// provider refused the request or its size, filtered the content, or the
/// output could not be made valid within the turn and output limits. Retrying
/// the same node cannot change it. Credentials, overloads, deadlines and spent
/// budgets are environmental and never in this set.
#[must_use]
pub fn deterministic_node_failure(code: &str) -> bool {
    matches!(
        code,
        "provider_request_invalid"
            | "provider_request_too_large"
            | "provider_context_limit"
            | "content_filtered"
            | "structured_output_invalid"
            | "output_token_limit"
            | "turn_limit"
    )
}

/// Record on the run the deterministic failure its withheld node stands on.
///
/// # Errors
/// Returns storage failures, or `GroundingRepairExhausted` for an unknown run
/// or a cause outside the deterministic set.
pub(crate) async fn record_node_failure(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
    code: &str,
) -> Result<(), PipelineError> {
    if !deterministic_node_failure(code) {
        return Err(exhausted());
    }
    let repository = WorkRunRepository::new(storage.clone());
    let mut run = repository.get(space, run_id).await?.ok_or_else(exhausted)?;
    run.metrics
        .custom
        .insert(NODE_FAILURE_KEY.into(), json!({"code": code}));
    repository.update(space, run_id, run).await?;
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RejectedProposal {
    artifact_id: RecordId,
    fingerprint: String,
}

fn rejection_fingerprint(artifact: &WorkArtifact) -> Result<String, PipelineError> {
    let data = serde_json::to_string(&(
        &artifact.base.id,
        &artifact.work_run,
        &artifact.data,
        &artifact.validation_errors,
    ))
    .map_err(|_| exhausted())?;
    Ok(crate::extraction::AssertionValidator::hash_quote(&data))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OriginalBudget {
    input: Value,
    original_run: RecordId,
    started_at: DateTime<Utc>,
    deadline: Option<DateTime<Utc>>,
    budget: Option<ExtractionBudget>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunBudget {
    original: OriginalBudget,
    attempt: AttemptFence,
}

fn exhausted() -> PipelineError {
    PipelineError::GroundingRepairExhausted
}

fn frozen(run: &WorkRun) -> Result<Option<RunBudget>, PipelineError> {
    run.metrics
        .custom
        .get(EXTRACTION_BUDGET_KEY)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| exhausted())
}

fn run_fence(run: &WorkRun, item: &WorkItem) -> Result<AttemptFence, PipelineError> {
    let fence: AttemptFence = serde_json::from_value(
        run.metrics
            .custom
            .get("attempt_fence")
            .cloned()
            .ok_or_else(exhausted)?,
    )
    .map_err(|_| exhausted())?;
    if run.base.space_id != item.base.space_id
        || run.base.is_deleted()
        || run.work_item.id() != &item.base.id
        || run.attempt == 0
        || fence.space_id != item.base.space_id
        || fence.work_item_id != item.base.id
        || fence.generation == 0
        || fence.lease_token.is_empty()
    {
        return Err(exhausted());
    }
    Ok(fence)
}

pub(crate) async fn current_run(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
) -> Result<(WorkRun, WorkItem, AttemptFence), PipelineError> {
    let run = WorkRunRepository::new(storage.clone())
        .get(space, run_id)
        .await?
        .ok_or_else(exhausted)?;
    let item = WorkItemRepository::new(storage.clone())
        .get(space, run.work_item.id())
        .await?
        .ok_or_else(exhausted)?;
    let original = run_fence(&run, &item)?;
    let current = elephant_storage::work_attempt_repository::fence_from_claim(&item)?;
    if original != current
        || run.attempt != item.attempts
        || run.completed_at.is_some()
        || item
            .lease_expires_at
            .is_none_or(|deadline| deadline <= Utc::now())
    {
        return Err(PipelineError::LeaseConflict(
            "Original extraction attempt is no longer live".into(),
        ));
    }
    Ok((run, item, original))
}

async fn history(storage: &StorageClient, item: &WorkItem) -> Result<Vec<WorkRun>, PipelineError> {
    let mut runs = WorkRunRepository::new(storage.clone())
        .find_by_work_item(&item.base.id)
        .await?;
    let mut generations = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for run in &runs {
        let fence = run_fence(run, item)?;
        if !generations.insert(fence.generation) || !ids.insert(run.base.id.clone()) {
            return Err(exhausted());
        }
    }
    runs.sort_by_key(|run| (run.started_at, run.base.id.clone()));
    Ok(runs)
}

fn check_artifact(
    artifact: &WorkArtifact,
    run: &WorkRun,
    lineage: &GroundingLineage,
    window: [usize; 2],
) -> Result<ExtractionArtifactData, PipelineError> {
    let data: ExtractionArtifactData =
        serde_json::from_value(artifact.data.clone()).map_err(|_| exhausted())?;
    if artifact.base.is_deleted()
        || artifact.work_run.id() != &run.base.id
        || artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
        || !same_authorization_partition(&artifact.base, &lineage.source.base)
        || artifact.data.get("_source_window") != Some(&json!(window))
        || data.source_id.as_deref() != Some(lineage.source.base.id.to_string().as_str())
        || data.node_id != lineage.node.base.id.to_string()
        || data.revision_id != lineage.revision.base.id.to_string()
        || usize::try_from(data.revision_text_len).ok() != Some(lineage.revision.text.len())
        || data.assertions.iter().any(|claim| {
            (claim.evidence_start as usize) < window[0] || (claim.evidence_end as usize) > window[1]
        })
    {
        return Err(exhausted());
    }
    Ok(data)
}

// Strict conservative admission: incomplete usage cannot release another call.
// Reservations remain held by normal settlement; none are presented as usage.
async fn complete_usage(
    storage: &StorageClient,
    item: &WorkItem,
    runs: &[WorkRun],
) -> Result<u64, PipelineError> {
    let repository =
        elephant_storage::provider_usage_repository::ProviderUsageRepository::new(storage.clone());
    let mut total = 0_u64;
    let mut calls = BTreeSet::new();
    for run in runs {
        if run.completed_at.is_none() {
            return Err(exhausted());
        }
        let fence = run_fence(run, item)?;
        let usage = AttemptUsage::from_metrics(&run.metrics)
            .map_err(|_| exhausted())?
            .ok_or_else(exhausted)?;
        let snapshot = frozen(run)?.ok_or_else(exhausted)?;
        let original_config = snapshot
            .original
            .input
            .get("_source_configuration")
            .ok_or_else(exhausted)?;
        let completed = run.completed_at.ok_or_else(exhausted)?;
        if completed < run.started_at {
            return Err(exhausted());
        }
        let receipts = repository
            .for_scope(&item.base.space_id, &run.base.id.to_string())
            .await?;
        let mut measured = 0_u64;
        for receipt in &receipts {
            if receipt.attempt.as_ref() != Some(&fence)
                || !receipt.usage_complete
                || receipt.space_id != item.base.space_id
                || receipt.scope_id != run.base.id.to_string()
                || serde_json::to_value(&receipt.provenance.config).map_err(|_| exhausted())?
                    != *original_config
                || receipt.started_at < run.started_at
                || receipt.updated_at < receipt.started_at
                || receipt.updated_at > completed
                || !calls.insert(receipt.call_id.clone())
            {
                return Err(exhausted());
            }
            measured = measured
                .checked_add(receipt.input_tokens.ok_or_else(exhausted)?)
                .and_then(|n| n.checked_add(receipt.output_tokens?))
                .ok_or_else(exhausted)?;
        }
        let valid = match usage.basis {
            UsageBasis::NotStarted => {
                receipts.is_empty()
                    && usage.measured_tokens.is_none()
                    && usage.estimated_tokens.is_none()
            }
            UsageBasis::Measured => {
                !receipts.is_empty()
                    && usage.measured_tokens == Some(measured)
                    && usage.estimated_tokens.is_none()
            }
            UsageBasis::Unknown | UsageBasis::Estimated => false,
        };
        if !valid {
            return Err(exhausted());
        }
        total = total.checked_add(measured).ok_or_else(exhausted)?;
    }
    Ok(total)
}

fn elapsed_budget(
    original: &OriginalBudget,
    current: &ExtractionBudget,
    used: u64,
    execution: Option<Execution>,
) -> Result<ExtractionBudget, PipelineError> {
    remaining_budget(original, current, used, execution)?.ok_or_else(exhausted)
}

/// The original allowance still left, or `None` when its wall time or tokens
/// are spent. Wall time is execution time when the run records it, else the
/// anchored deadline. A missing, moved or future original limit is an error.
fn remaining_budget(
    original: &OriginalBudget,
    current: &ExtractionBudget,
    used: u64,
    execution: Option<Execution>,
) -> Result<Option<ExtractionBudget>, PipelineError> {
    let now = Utc::now();
    let hard = original.budget.as_ref().ok_or_else(exhausted)?;
    let expected = original
        .started_at
        .checked_add_signed(chrono::Duration::seconds(i64::from(
            hard.max_wall_time_secs,
        )))
        .ok_or_else(exhausted)?;
    if original.started_at > now || original.deadline != Some(expected) {
        return Err(exhausted());
    }
    let millis = match execution {
        Some(execution) => {
            let this_run = now
                .signed_duration_since(execution.started_at)
                .num_milliseconds();
            if this_run < 0 {
                return Err(exhausted());
            }
            i64::from(hard.max_wall_time_secs)
                .saturating_mul(1000)
                .saturating_sub(i64::try_from(execution.consumed_ms).unwrap_or(i64::MAX))
                .saturating_sub(this_run)
        }
        None => expected.signed_duration_since(now).num_milliseconds(),
    };
    // Round down: an integer-second context cannot extend the original deadline.
    let Some(seconds) = u32::try_from(millis / 1000).ok().filter(|n| *n > 0) else {
        return Ok(None);
    };
    let Some(tokens) = u64::from(hard.max_tokens)
        .checked_sub(used)
        .filter(|n| *n > 0)
    else {
        return Ok(None);
    };
    let remaining = ExtractionBudget {
        max_tokens: u32::try_from(tokens)
            .map_err(|_| exhausted())?
            .min(current.max_tokens),
        max_wall_time_secs: seconds.min(current.max_wall_time_secs),
    };
    if remaining.max_tokens == 0 || remaining.max_wall_time_secs == 0 {
        return Err(exhausted());
    }
    Ok(Some(remaining))
}

/// Whether a prepared extraction may call its model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepairAdmission {
    /// An original extraction, or a repair within its original allowance.
    Ready,
    /// A repair of a rejected proposal whose original deadline or tokens are
    /// already spent: no model call, and the node's grounding has ended.
    AllowanceSpent,
}

/// Bind the actual original budget before dispatch and admit at most one complete
/// re-extraction. Prior proposals are never copied into a successful artifact.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn prepare<E: Extractor + ?Sized>(
    storage: &StorageClient,
    extractor: &E,
    context: &SourceStageContext,
    lineage: &GroundingLineage,
    run_id: &RecordId,
    window: [usize; 2],
    configured_max_attempts: u32,
    ctx: &mut ExtractionContext,
) -> Result<RepairAdmission, PipelineError> {
    let (mut run, item, fence) = current_run(storage, &ctx.space_id, run_id).await?;
    ctx.work_run_id = Some(run_id.clone());
    let mut input = json!({"work_item": item.base.id, "revision": ctx.revision_id,
        "node": ctx.node_id, "window": window, "source_hash": lineage.source.hash,
        "revision_hash": lineage.revision.text_hash, "security": lineage.source.base.security,
        "subjects": lineage.source.base.subjects, "subjects_state": lineage.source.base.subjects_state});
    context.tag(&mut input)?;
    let _ = has_prior_rejection(storage, &item, Some(run_id)).await?;
    if consumed_semantic_repair(storage, &item).await? {
        return Err(exhausted());
    }
    let all = history(storage, &item).await?;
    let prior: Vec<_> = all
        .into_iter()
        .filter(|old| old.base.id != *run_id)
        .collect();
    let mut original: Option<OriginalBudget> = None;
    let mut repair = None;
    let staged = StagedCommit::new(storage.clone());
    for old in &prior {
        let old_fence = run_fence(old, &item)?;
        if old_fence.generation >= fence.generation || old.started_at > run.started_at {
            return Err(exhausted());
        }
        if let Some(snapshot) = frozen(old)? {
            if snapshot.attempt != old_fence
                || snapshot.original.input != input
                || original
                    .as_ref()
                    .is_some_and(|expected| expected != &snapshot.original)
            {
                return Err(exhausted());
            }
            original = Some(snapshot.original);
        }
        let id = context.artifact_id(
            KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE,
            &ctx.revision_id,
            Some(&ctx.node_id),
            &old.base.id,
        )?;
        if let Some(artifact) = context
            .replay(
                storage,
                &id,
                KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE,
                &old.base.id,
            )
            .await?
        {
            let _ = check_artifact(&artifact, old, lineage, window)?;
            if artifact.status == ArtifactStatus::Rejected {
                let indices = validate_artifacts::unsupported_proposal_indices(
                    &staged,
                    &ctx.space_id,
                    &artifact,
                )
                .await?
                .ok_or_else(exhausted)?;
                if repair.is_some() {
                    return Err(exhausted());
                }
                let mut proposal = artifact.data["assertions"].clone();
                for claim in proposal.as_array_mut().ok_or_else(exhausted)? {
                    let object = claim.as_object_mut().ok_or_else(exhausted)?;
                    object.remove("support_verification");
                    object.remove("occurrence_verification");
                    for field in ["evidence_start", "evidence_end"] {
                        let value = object
                            .get(field)
                            .and_then(Value::as_u64)
                            .ok_or_else(exhausted)?;
                        object.insert(
                            field.into(),
                            json!(value.checked_sub(window[0] as u64).ok_or_else(exhausted)?),
                        );
                    }
                }
                if serde_json::to_vec(&proposal)
                    .map_err(|_| exhausted())?
                    .len()
                    > 250_000
                {
                    return Err(exhausted());
                }
                repair = Some(ExtractionRepairContext {
                    proposal,
                    unsupported_indices: indices,
                });
            }
        }
    }
    let effective = extractor.effective_budget(&ctx.budget);
    let original = original.unwrap_or_else(|| OriginalBudget {
        input: input.clone(),
        original_run: run_id.clone(),
        started_at: run.started_at,
        deadline: effective.as_ref().and_then(|hard| {
            run.started_at
                .checked_add_signed(chrono::Duration::seconds(i64::from(
                    hard.max_wall_time_secs,
                )))
        }),
        budget: effective.clone(),
    });
    if repair.is_some() {
        if item.attempts > configured_max_attempts.min(2)
            || item.attempts < 2
            || prior.iter().any(|old| frozen(old).ok().flatten().is_none())
            || !prior.iter().any(|old| {
                old.base.id == original.original_run && old.started_at == original.started_at
            })
        {
            return Err(exhausted());
        }
        let used = complete_usage(storage, &item, &prior).await?;
        let hard = effective.as_ref().ok_or_else(exhausted)?;
        // Unknown earlier execution counts as the whole allowance spent.
        let Some(consumed_ms) = earlier_execution_ms(&prior) else {
            return Ok(RepairAdmission::AllowanceSpent);
        };
        let execution = Execution {
            consumed_ms,
            started_at: run.started_at,
        };
        let Some(remaining) = remaining_budget(&original, hard, used, Some(execution))? else {
            return Ok(RepairAdmission::AllowanceSpent);
        };
        ctx.budget = remaining;
        ctx.repair = repair;
    }
    let snapshot = RunBudget {
        original,
        attempt: fence,
    };
    if frozen(&run)?.is_some_and(|prior| prior != snapshot) {
        return Err(exhausted());
    }
    run.metrics.custom.insert(
        EXTRACTION_BUDGET_KEY.into(),
        serde_json::to_value(snapshot).map_err(|_| exhausted())?,
    );
    if let Some(consumed_ms) = earlier_execution_ms(&prior) {
        run.metrics
            .custom
            .insert(EXECUTION_KEY.into(), json!({"consumed_ms": consumed_ms}));
    }
    context.ensure_current(storage).await?;
    WorkRunRepository::new(storage.clone())
        .update(&ctx.space_id, run_id, run)
        .await?;
    Ok(RepairAdmission::Ready)
}

/// Validate the exact complete producer batch durably before producer success.
/// Unsupported interpretations remain rejected and use a typed charged failure.
/// A source producer's validated outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProducerOutcome {
    /// The candidate is validated for publication.
    Validated,
    /// Grounding failed terminally for the node: its assertions are withheld
    /// and the document still publishes.
    Withhold(WithheldReason),
}

pub(crate) async fn validate_producer(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
    artifact_id: &RecordId,
    configured_max_attempts: u32,
) -> Result<ProducerOutcome, PipelineError> {
    let (run, item, _) = current_run(storage, space, run_id).await?;
    let staged = StagedCommit::new(storage.clone());
    let artifacts = validate_artifacts::execute(&staged, space, run_id).await?;
    if artifacts.len() != 1
        || artifacts[0].base.id != *artifact_id
        || artifacts[0].work_run.id() != run_id
        || artifacts[0].artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
    {
        return Err(exhausted());
    }
    let artifact = &artifacts[0];
    let snapshot = frozen(&run)?.ok_or_else(exhausted)?;
    if snapshot.attempt != run_fence(&run, &item)? {
        return Err(exhausted());
    }
    let repairing = has_prior_rejection(storage, &item, Some(run_id)).await?;
    if repairing {
        let hard = snapshot.original.budget.as_ref().ok_or_else(exhausted)?;
        let _ = elapsed_budget(&snapshot.original, hard, 0, execution(&run))?;
    }
    if artifact.status == ArtifactStatus::Validated {
        let data: ExtractionArtifactData =
            serde_json::from_value(artifact.data.clone()).map_err(|_| exhausted())?;
        if data.assertions.is_empty() && repairing {
            // Never accepted as "nothing to extract": the node is withheld.
            return Ok(ProducerOutcome::Withhold(
                WithheldReason::GroundingRepairEmpty,
            ));
        }
        return Ok(ProducerOutcome::Validated);
    }
    if validate_artifacts::unsupported_proposal_indices(&staged, space, artifact)
        .await?
        .is_none()
    {
        return Err(exhausted());
    }
    // Persist an exact derived rejection reference as the failed run outcome.
    // It is not a retry counter or alternate artifact authority: a missing or
    // changed referenced artifact is terminal, never a restored ordinary cap.
    let rejected = serde_json::to_value(RejectedProposal {
        artifact_id: artifact.base.id.clone(),
        fingerprint: rejection_fingerprint(artifact)?,
    })
    .map_err(|_| exhausted())?;
    if run
        .metrics
        .custom
        .get(REJECTION_KEY)
        .is_some_and(|old| old != &rejected)
    {
        return Err(exhausted());
    }
    let mut rejected_run = run.clone();
    rejected_run
        .metrics
        .custom
        .insert(REJECTION_KEY.into(), rejected);
    WorkRunRepository::new(storage.clone())
        .update(space, run_id, rejected_run)
        .await?;
    if item.attempts >= configured_max_attempts.min(2) {
        // The recorded rejection is the last proposal this node gets. Its
        // claims stay unpromoted and the node is withheld.
        return Ok(ProducerOutcome::Withhold(
            WithheldReason::GroundingRepairExhausted,
        ));
    }
    let hard = snapshot.original.budget.as_ref().ok_or_else(exhausted)?;
    let _ = elapsed_budget(&snapshot.original, hard, 0, execution(&run))?;
    Err(PipelineError::GroundingRepairRequired)
}

/// Whether a withheld candidate records an actual terminal grounding failure
/// of its own run: the run's recorded rejected proposal for the same node and
/// window (exhausted), or the run's empty repair of a rejected proposal
/// (empty). Any other empty candidate carrying the marker is refused.
///
/// # Errors
/// Returns storage failures; malformed or foreign history is `false`.
pub(crate) async fn withheld_failure_recorded(
    storage: &StorageClient,
    space: &str,
    candidate: &WorkArtifact,
    marker: &WithheldAssertions,
) -> Result<bool, PipelineError> {
    let data: ExtractionArtifactData = match serde_json::from_value(candidate.data.clone()) {
        Ok(data) => data,
        Err(_) => return Ok(false),
    };
    if !data.assertions.is_empty()
        || candidate.data.get("_publication").is_none()
        || marker.rejected_run != candidate.work_run.id().to_string()
    {
        return Ok(false);
    }
    let run_id = candidate.work_run.id();
    let Some(run) = WorkRunRepository::new(storage.clone())
        .get(space, run_id)
        .await?
    else {
        return Ok(false);
    };
    let Some(item) = WorkItemRepository::new(storage.clone())
        .get(space, run.work_item.id())
        .await?
    else {
        return Ok(false);
    };
    if run_fence(&run, &item).is_err() {
        return Ok(false);
    }
    let same_input = |artifact: &WorkArtifact| {
        artifact.base.id != candidate.base.id
            && !artifact.base.is_deleted()
            && artifact.work_run.id() == run_id
            && artifact.artifact_type == KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
            && artifact.data.get("_source_window") == candidate.data.get("_source_window")
            && artifact.data.get("_source_plan") == candidate.data.get("_source_plan")
            && artifact.data.get("node_id") == candidate.data.get("node_id")
            && artifact.data.get("revision_id") == candidate.data.get("revision_id")
            && artifact.data.get("withheld").is_none()
    };
    let artifacts = WorkArtifactRepository::new(storage.clone())
        .find_by_work_run(run_id)
        .await?;
    match marker.reason {
        WithheldReason::GroundingRepairExhausted => {
            let Some(reference) = run.metrics.custom.get(REJECTION_KEY) else {
                // A run that produced no candidate of its own: a repair that
                // could not run or finish (an earlier run recorded the rejected
                // proposal), or an original extraction whose recorded failure
                // was the node's own content.
                if artifacts.iter().any(same_input) {
                    return Ok(false);
                }
                let recorded = run
                    .metrics
                    .custom
                    .get(NODE_FAILURE_KEY)
                    .and_then(|failure| failure.get("code"))
                    .and_then(Value::as_str);
                if let Some(code) = recorded {
                    return Ok(deterministic_node_failure(code)
                        && candidate.data["withheld_cause"]["code"].as_str() == Some(code));
                }
                return prior_rejection_recorded(storage, space, run_id).await;
            };
            let Ok(reference) = serde_json::from_value::<RejectedProposal>(reference.clone())
            else {
                return Ok(false);
            };
            Ok(artifacts.iter().any(|artifact| {
                artifact.base.id == reference.artifact_id
                    && same_input(artifact)
                    && artifact.status == ArtifactStatus::Rejected
                    && rejection_fingerprint(artifact).ok().as_ref() == Some(&reference.fingerprint)
            }))
        }
        WithheldReason::GroundingRepairEmpty => {
            let empty_repair = artifacts.iter().any(|artifact| {
                same_input(artifact)
                    && artifact.status == ArtifactStatus::Validated
                    && artifact
                        .data
                        .get("assertions")
                        .and_then(Value::as_array)
                        .is_some_and(Vec::is_empty)
            });
            if !empty_repair {
                return Ok(false);
            }
            match has_prior_rejection(storage, &item, Some(run_id)).await {
                Ok(prior) => Ok(prior),
                Err(PipelineError::GroundingRepairExhausted) => Ok(false),
                Err(error) => Err(error),
            }
        }
    }
}

/// Whether an earlier run of this run's work item recorded a rejected
/// proposal. Unreadable or inexact history is `false`, never a withholding.
///
/// # Errors
/// Returns storage failures.
/// Whether this work still owes the repair of a recorded rejected proposal.
/// Unreadable or inexact history is `false`.
///
/// # Errors
/// Returns storage failures.
pub async fn repair_owed(storage: &StorageClient, item: &WorkItem) -> Result<bool, PipelineError> {
    match has_prior_rejection(storage, item, None).await {
        Ok(prior) => Ok(prior
            && !consumed_semantic_repair(storage, item)
                .await
                .unwrap_or(true)),
        Err(PipelineError::GroundingRepairExhausted) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Whether an earlier run of this run's work item recorded `code` as its
/// node's own failure. Unreadable history is `true`: the one fresh attempt a
/// sampling failure gets is never granted twice.
///
/// # Errors
/// Returns storage failures.
pub(crate) async fn prior_node_failure(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
    code: &str,
) -> Result<bool, PipelineError> {
    let Some(run) = WorkRunRepository::new(storage.clone())
        .get(space, run_id)
        .await?
    else {
        return Ok(true);
    };
    let Some(item) = WorkItemRepository::new(storage.clone())
        .get(space, run.work_item.id())
        .await?
    else {
        return Ok(true);
    };
    let Ok(runs) = history(storage, &item).await else {
        return Ok(true);
    };
    Ok(runs.iter().any(|old| {
        old.base.id != *run_id
            && old
                .metrics
                .custom
                .get(NODE_FAILURE_KEY)
                .and_then(|failure| failure.get("code"))
                .and_then(Value::as_str)
                == Some(code)
    }))
}

pub(crate) async fn prior_rejection_recorded(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
) -> Result<bool, PipelineError> {
    let Some(run) = WorkRunRepository::new(storage.clone())
        .get(space, run_id)
        .await?
    else {
        return Ok(false);
    };
    let Some(item) = WorkItemRepository::new(storage.clone())
        .get(space, run.work_item.id())
        .await?
    else {
        return Ok(false);
    };
    match has_prior_rejection(storage, &item, Some(run_id)).await {
        Ok(prior) => Ok(prior),
        Err(PipelineError::GroundingRepairExhausted) => Ok(false),
        Err(error) => Err(error),
    }
}

async fn has_prior_rejection(
    storage: &StorageClient,
    item: &WorkItem,
    exclude: Option<&RecordId>,
) -> Result<bool, PipelineError> {
    if item.kind != super::extraction_work_kinds::EXTRACT_ASSERTIONS_KIND
        || item.payload.get("_source_plan").is_none()
    {
        return Ok(false);
    }
    let mut selected = false;
    for run in history(storage, item).await? {
        if exclude == Some(&run.base.id) {
            continue;
        }
        let artifacts = WorkArtifactRepository::new(storage.clone())
            .find_by_work_run(&run.base.id)
            .await?;
        if let Some(reference) = run.metrics.custom.get(REJECTION_KEY) {
            let reference: RejectedProposal =
                serde_json::from_value(reference.clone()).map_err(|_| exhausted())?;
            let artifact = artifacts
                .iter()
                .find(|artifact| artifact.base.id == reference.artifact_id)
                .ok_or_else(exhausted)?;
            if artifact.status != ArtifactStatus::Rejected
                || artifact.base.is_deleted()
                || rejection_fingerprint(artifact)? != reference.fingerprint
            {
                return Err(exhausted());
            }
            selected = true;
        }
        for artifact in artifacts {
            if artifact.base.space_id != item.base.space_id
                || artifact.work_run.id() != &run.base.id
            {
                return Err(exhausted());
            }
            if artifact.artifact_type == KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
                && artifact.status == ArtifactStatus::Rejected
            {
                // Malformed history must not restore a larger ordinary retry cap.
                if artifact.data.get("_source_plan") != item.payload.get("_source_plan")
                    || artifact.data.get("_source_configuration")
                        != item.payload.get("_source_configuration")
                    || artifact.data.get("_publication") != item.payload.get("_publication")
                {
                    return Err(exhausted());
                }
                selected = true;
            }
        }
    }
    Ok(selected)
}

/// Limit only a selected semantic repair sequence. Ordinary transport retries
/// retain their configured policy. Callers use the same result for queue and
/// source-operation disposition, including preflight and timeout failures.
///
/// # Errors
/// Refuses malformed or missing retained rejection history and storage failures.
pub async fn semantic_retry_limit(
    storage: &StorageClient,
    item: &WorkItem,
    configured: u32,
) -> Result<u32, PipelineError> {
    Ok(if has_prior_rejection(storage, item, None).await? {
        configured.min(2)
    } else {
        configured
    })
}

/// Read complete current physical usage for the active extractor's support and
/// fallback budgets. SDK totals alone cannot turn missing usage into capacity.
pub(crate) async fn measured_current_usage(
    storage: &StorageClient,
    space: &str,
    run_id: &RecordId,
) -> Result<u64, PipelineError> {
    let (run, item, fence) = current_run(storage, space, run_id).await?;
    let snapshot = frozen(&run)?.ok_or_else(exhausted)?;
    let config = snapshot
        .original
        .input
        .get("_source_configuration")
        .ok_or_else(exhausted)?;
    let receipts =
        elephant_storage::provider_usage_repository::ProviderUsageRepository::new(storage.clone())
            .for_scope(space, &run_id.to_string())
            .await?;
    let mut total = 0_u64;
    let mut ids = BTreeSet::new();
    for receipt in receipts {
        if receipt.space_id != item.base.space_id
            || receipt.scope_id != run_id.to_string()
            || receipt.attempt.as_ref() != Some(&fence)
            || !receipt.usage_complete
            || serde_json::to_value(&receipt.provenance.config).map_err(|_| exhausted())? != *config
            || receipt.started_at < run.started_at
            || receipt.updated_at < receipt.started_at
            || !ids.insert(receipt.call_id)
        {
            return Err(exhausted());
        }
        total = total
            .checked_add(receipt.input_tokens.ok_or_else(exhausted)?)
            .and_then(|n| n.checked_add(receipt.output_tokens?))
            .ok_or_else(exhausted)?;
    }
    Ok(total)
}

/// Additional budget guard inside the existing durable dispatch observer. It
/// runs before recording/issuing each physical request, including SDK retries.
/// It does not resolve credentials, change bindings or grant source authority.
pub(crate) async fn guard_physical_dispatch(
    storage: &StorageClient,
    item: &WorkItem,
    run_id: &RecordId,
) -> Result<(), PipelineError> {
    if item.kind != super::extraction_work_kinds::EXTRACT_ASSERTIONS_KIND
        || item.payload.get("_source_plan").is_none()
    {
        return Ok(());
    }
    let run = WorkRunRepository::new(storage.clone())
        .get(&item.base.space_id, run_id)
        .await?
        .ok_or_else(exhausted)?;
    let Some(snapshot) = frozen(&run)? else {
        return Ok(());
    };
    let Some(hard) = snapshot.original.budget.as_ref() else {
        return Ok(());
    };
    if !has_prior_rejection(storage, item, Some(run_id)).await? {
        // Original SDK generation/auxiliary dispatch is unchanged. Incomplete
        // historical auxiliary usage disables automatic repair, not this path.
        return Ok(());
    }
    // A call of this repair whose spend is unknown (it failed after output
    // began) forbids another call. Deliberately Terminal, with its own code:
    // the document is re-sent as a fresh operation rather than held forever.
    if elephant_storage::provider_usage_repository::ProviderUsageRepository::new(storage.clone())
        .for_scope(&item.base.space_id, &run_id.to_string())
        .await?
        .iter()
        .any(|receipt| !receipt.usage_complete)
    {
        return Err(PipelineError::InvalidState(
            "repair_spend_unknown: a repair call's spend is unknown".into(),
        ));
    }
    let current = measured_current_usage(storage, &item.base.space_id, run_id).await?;
    {
        let prior: Vec<_> = history(storage, item)
            .await?
            .into_iter()
            .filter(|old| old.base.id != *run_id)
            .collect();
        let used = complete_usage(storage, item, &prior)
            .await?
            .checked_add(current)
            .ok_or_else(exhausted)?;
        let _ = elapsed_budget(&snapshot.original, hard, used, execution(&run))?;
    }
    Ok(())
}

/// Whether an exact generation after the original rejected proposal already
/// issued a physical request. Refundable prerequisite counters cannot lend that
/// consumed repair generation to another call. This derives from existing runs,
/// artifacts and provider receipts; it does not maintain a second attempt ledger.
///
/// # Errors
/// Refuses ambiguous history, changed rejection references and foreign receipts.
pub async fn consumed_semantic_repair(
    storage: &StorageClient,
    item: &WorkItem,
) -> Result<bool, PipelineError> {
    if !has_prior_rejection(storage, item, None).await? {
        return Ok(false);
    }
    let runs = history(storage, item).await?;
    let mut rejected_generations = BTreeSet::new();
    for run in &runs {
        if WorkArtifactRepository::new(storage.clone())
            .find_by_work_run(&run.base.id)
            .await?
            .iter()
            .any(|artifact| {
                artifact.artifact_type == KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
                    && artifact.status == ArtifactStatus::Rejected
            })
        {
            rejected_generations.insert(run_fence(run, item)?.generation);
        }
    }
    let first = *rejected_generations.first().ok_or_else(exhausted)?;
    let repository =
        elephant_storage::provider_usage_repository::ProviderUsageRepository::new(storage.clone());
    for run in runs {
        let fence = run_fence(&run, item)?;
        if fence.generation <= first {
            continue;
        }
        let receipts = repository
            .for_scope(&item.base.space_id, &run.base.id.to_string())
            .await?;
        for receipt in &receipts {
            if receipt.attempt.as_ref() != Some(&fence)
                || receipt.space_id != item.base.space_id
                || receipt.scope_id != run.base.id.to_string()
            {
                return Err(exhausted());
            }
        }
        // A call the provider refused before any output (complete, zero
        // usage) never reached the model: it does not use up the repair.
        if receipts.iter().any(|receipt| {
            !(receipt.usage_complete
                && receipt.input_tokens == Some(0)
                && receipt.output_tokens == Some(0))
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use elephant_storage::Repository;
    use elephant_types::records::base::BaseFields;
    use elephant_types::records::work::WorkItemStatus;
    use elephant_types::{Link, TableName};

    fn original(started_at: DateTime<Utc>, max_tokens: u32, secs: u32) -> OriginalBudget {
        OriginalBudget {
            input: json!({}),
            original_run: RecordId::new_v4(TableName::WorkRun),
            started_at,
            deadline: started_at.checked_add_signed(chrono::Duration::seconds(i64::from(secs))),
            budget: Some(ExtractionBudget {
                max_tokens,
                max_wall_time_secs: secs,
            }),
        }
    }

    fn current() -> ExtractionBudget {
        ExtractionBudget {
            max_tokens: 4_000,
            max_wall_time_secs: 120,
        }
    }

    #[test]
    fn remaining_budget_reports_a_spent_allowance_and_refuses_moved_limits() {
        let now = Utc::now();
        // Within the allowance: the remainder, never more than the original.
        let left = remaining_budget(&original(now, 450, 120), &current(), 300, None)
            .unwrap()
            .expect("allowance left");
        assert_eq!(left.max_tokens, 150);
        assert!(left.max_wall_time_secs <= 120);
        // Deadline passed or tokens used up: spent, not an error.
        let late = now - chrono::Duration::seconds(130);
        assert_eq!(
            remaining_budget(&original(late, 450, 120), &current(), 0, None).unwrap(),
            None
        );
        assert_eq!(
            remaining_budget(&original(now, 300, 120), &current(), 300, None).unwrap(),
            None
        );
        assert_eq!(
            remaining_budget(&original(now, 300, 120), &current(), 301, None).unwrap(),
            None
        );
        // A moved deadline or a missing or future original limit is an error.
        let mut moved = original(now, 450, 120);
        moved.deadline = moved.deadline.map(|at| at + chrono::Duration::seconds(60));
        assert!(remaining_budget(&moved, &current(), 0, None).is_err());
        let mut absent = original(now, 450, 120);
        absent.budget = None;
        assert!(remaining_budget(&absent, &current(), 0, None).is_err());
        let future = original(now + chrono::Duration::seconds(60), 450, 120);
        assert!(remaining_budget(&future, &current(), 0, None).is_err());
    }

    #[test]
    fn execution_time_ignores_waits_between_runs_and_fails_closed() {
        let now = Utc::now();
        // Anchored 130 s ago, so the anchor alone is spent; but only 30 s of
        // earlier execution plus a fresh run: 90 s remain.
        let anchor = original(now - chrono::Duration::seconds(130), 450, 120);
        assert_eq!(
            remaining_budget(&anchor, &current(), 0, None).unwrap(),
            None
        );
        let execution = Execution {
            consumed_ms: 30_000,
            started_at: now,
        };
        let left = remaining_budget(&anchor, &current(), 0, Some(execution))
            .unwrap()
            .expect("execution allowance left");
        assert!((89..=90).contains(&left.max_wall_time_secs));
        // Earlier execution that used the whole allowance is spent.
        let spent = Execution {
            consumed_ms: 120_000,
            started_at: now,
        };
        assert_eq!(
            remaining_budget(&anchor, &current(), 0, Some(spent)).unwrap(),
            None
        );
        // A run that started in the future is an error, never extra time.
        let future = Execution {
            consumed_ms: 0,
            started_at: now + chrono::Duration::seconds(60),
        };
        assert!(remaining_budget(&anchor, &current(), 0, Some(future)).is_err());
        // Durations come from the run records; an unfinished run is unknown.
        let run = |started: DateTime<Utc>, completed: Option<DateTime<Utc>>| WorkRun {
            base: BaseFields::new(RecordId::new_v4(TableName::WorkRun), "s".into(), "t".into()),
            work_item: Link::new(RecordId::new_v4(TableName::WorkItem)),
            attempt: 1,
            started_at: started,
            completed_at: completed,
            success: false,
            error: None,
            metrics: elephant_types::records::work::WorkRunMetrics::default(),
            worker_id: "t".into(),
            worker_version: "1".into(),
            model_version: None,
            prompt_id: None,
            config_hash: None,
        };
        let a = run(now, Some(now + chrono::Duration::seconds(2)));
        let b = run(now, Some(now + chrono::Duration::seconds(3)));
        assert_eq!(earlier_execution_ms(&[a.clone(), b]), Some(5_000));
        assert_eq!(earlier_execution_ms(&[a.clone(), run(now, None)]), None);
        assert_eq!(
            earlier_execution_ms(&[a, run(now, Some(now - chrono::Duration::seconds(1)))]),
            None
        );
        assert_eq!(earlier_execution_ms(&[]), Some(0));
    }

    #[tokio::test]
    async fn prior_rejection_is_false_for_unreadable_history_on_both_backends() {
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                StorageClient::new_memory().await.unwrap()
            };
            let space = "repair-history";
            let base =
                |table| BaseFields::new(RecordId::new_v4(table), space.into(), "test".into());
            let item = WorkItem {
                base: base(TableName::WorkItem),
                kind: super::super::extraction_work_kinds::EXTRACT_ASSERTIONS_KIND.into(),
                payload: json!({"_source_plan": "plan"}),
                status: WorkItemStatus::Running,
                priority: 0,
                idempotency_key: "repair-history".into(),
                attempts: 2,
                lease_expires_at: None,
                leased_by: None,
                run_after: None,
                last_error: None,
            };
            WorkItemRepository::new(storage.clone())
                .create(item.clone())
                .await
                .unwrap();
            // A run with no attempt fence: its history cannot be read exactly.
            let run = WorkRun {
                base: base(TableName::WorkRun),
                work_item: Link::new(item.base.id.clone()),
                attempt: 1,
                started_at: Utc::now(),
                completed_at: None,
                success: false,
                error: None,
                metrics: elephant_types::records::work::WorkRunMetrics::default(),
                worker_id: "test".into(),
                worker_version: "1".into(),
                model_version: None,
                prompt_id: None,
                config_hash: None,
            };
            let run_id = run.base.id.clone();
            WorkRunRepository::new(storage.clone())
                .create(run)
                .await
                .unwrap();
            let other = RecordId::new_v4(TableName::WorkRun);
            assert!(!prior_rejection_recorded(&storage, space, &other)
                .await
                .unwrap());
            assert!(!prior_rejection_recorded(&storage, space, &run_id)
                .await
                .unwrap());
        }
    }
}
