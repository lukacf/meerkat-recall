//! Bounded warm-up before readiness (R-O01).
//!
//! A fresh process answers its first semantic and lexical reads from cold
//! vector indexes and full-text indexes: on prod those reads ran past the
//! read deadline after every restart. The warm-up reads, once per space, the
//! embedding partitions its semantic searches read (those of the approved
//! query embedding policy) and its lexical indexes, before readiness reports
//! ready, within one overall cap. It only reads: no row is written, no
//! provider is called and no query content is logged.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;

use elephant_embeddings::{
    discover_accessible_partition_keys, governed::policy_for_binding, EmbeddingPolicy,
    PartitionKey, PartitionManager,
};
use elephant_storage::{
    AssertionRepository, DocRepository, EntityRepository, NodeEmbeddingRepository, SearchCriteria,
    SearchRepository, SpaceConfigRepository, StorageClient,
};
use elephant_types::provider_binding::ModelOperation;
use elephant_types::records::SpaceConfig;

/// Overall bound of one warm-up. Past it readiness goes ready anyway, so a
/// broken index cannot keep the service out of rotation.
pub const WARMUP_CAP: Duration = Duration::from_secs(120);

/// Bound of one space's warm-up within the overall cap.
pub const SPACE_WARMUP_CAP: Duration = Duration::from_secs(30);

/// Where the warm-up stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WarmupState {
    /// This runtime does not warm up (no managed server started it).
    NotRequired,
    /// Required, not started yet.
    Pending,
    /// Running.
    Warming,
    /// Every space was warmed (some steps may have failed; see the spaces).
    Warm,
    /// The overall cap ended the warm-up first.
    Capped,
}

/// What warming one space did: counts and kinds only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpaceOutcome {
    /// Every step succeeded.
    Ok,
    /// At least one step failed.
    Errors,
    /// The space's own cap ended it.
    TimedOut,
    /// The overall cap ended the warm-up before this space.
    NotReached,
}

/// One space's warm-up, without its name or any content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SpaceWarmup {
    /// Whether the space has an approved query embedding binding; without
    /// one its searches are lexical and only lexical indexes are warmed.
    pub query_bound: bool,
    /// Query embedding partitions read.
    pub partitions: usize,
    /// Partition reads that failed.
    pub partition_errors: usize,
    /// Lexical index reads that failed.
    pub lexical_errors: usize,
    /// Time spent on this space.
    pub elapsed_ms: u64,
    /// How it ended.
    pub outcome: SpaceOutcome,
}

/// The warm-up's state and per-space outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WarmupReport {
    /// Where the warm-up stands.
    pub state: WarmupState,
    /// Whether the overall cap ended it.
    pub warmup_capped: bool,
    /// Time spent so far.
    pub elapsed_ms: u64,
    /// One entry per space, in space-config order.
    pub spaces: Vec<SpaceWarmup>,
}

/// The process-wide part of a [`WarmupReport`]: no per-space entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct WarmupSummary {
    /// Where the warm-up stands.
    pub state: WarmupState,
    /// Whether the overall cap ended it.
    pub warmup_capped: bool,
    /// Time spent so far.
    pub elapsed_ms: u64,
}

impl WarmupReport {
    /// The readiness fields that describe the process as a whole.
    #[must_use]
    pub const fn summary(&self) -> WarmupSummary {
        WarmupSummary {
            state: self.state,
            warmup_capped: self.warmup_capped,
            elapsed_ms: self.elapsed_ms,
        }
    }

    /// A report for a runtime that does not warm up.
    #[must_use]
    pub const fn not_required() -> Self {
        Self {
            state: WarmupState::NotRequired,
            warmup_capped: false,
            elapsed_ms: 0,
            spaces: Vec::new(),
        }
    }

    /// Whether readiness may report ready as far as the warm-up goes.
    #[must_use]
    pub const fn allows_ready(&self) -> bool {
        matches!(
            self.state,
            WarmupState::NotRequired | WarmupState::Warm | WarmupState::Capped
        )
    }
}

/// A test hook run before each space's warm-up, given the space's position;
/// an error fails that space's steps.
pub type BeforeSpace =
    dyn Fn(usize) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync;

/// Warms every space of `storage` within `cap`, publishing progress to
/// `report` as each space finishes.
pub async fn warm(storage: &StorageClient, cap: Duration, report: &Arc<Mutex<WarmupReport>>) {
    warm_with(storage, cap, SPACE_WARMUP_CAP, report, &|_| {
        Box::pin(async { Ok(()) })
    })
    .await;
}

/// [`warm`] with an explicit per-space cap and a hook before each space.
pub async fn warm_with(
    storage: &StorageClient,
    cap: Duration,
    space_cap: Duration,
    report: &Arc<Mutex<WarmupReport>>,
    before_space: &BeforeSpace,
) {
    let discovery = async {
        let configs = match SpaceConfigRepository::new(storage.clone())
            .list_all(MAX_SPACES, None)
            .await
        {
            Ok(configs) => configs,
            Err(error) => {
                tracing::warn!(kind = %error_kind(&error), "Read warm-up could not list spaces");
                Vec::new()
            }
        };
        let tables = storage.list_tables().await.unwrap_or_default();
        (configs, tables)
    };
    warm_discovered(storage, cap, space_cap, report, before_space, discovery).await;
}

/// [`warm_with`] over the spaces and tables `discovery` yields. Discovery and
/// the walk over the spaces share the one overall `cap`: when it expires in
/// either, the warm-up ends as [`WarmupState::Capped`].
async fn warm_discovered<D>(
    storage: &StorageClient,
    cap: Duration,
    space_cap: Duration,
    report: &Arc<Mutex<WarmupReport>>,
    before_space: &BeforeSpace,
    discovery: D,
) where
    D: Future<Output = (Vec<SpaceConfig>, Vec<String>)>,
{
    let started = Instant::now();
    let elapsed_ms = || u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let update = |change: &dyn Fn(&mut WarmupReport)| {
        if let Ok(mut report) = report.lock() {
            change(&mut report);
        }
    };
    update(&|report| {
        report.state = WarmupState::Warming;
        report.warmup_capped = false;
        report.spaces.clear();
    });
    // Spaces discovered so far; stays 0 when the cap expires during discovery.
    let discovered = std::sync::atomic::AtomicUsize::new(0);
    let walk = async {
        let (configs, tables) = discovery.await;
        discovered.store(configs.len(), std::sync::atomic::Ordering::SeqCst);
        for (position, config) in configs.iter().enumerate() {
            let space_started = Instant::now();
            let mut space = SpaceWarmup {
                query_bound: false,
                partitions: 0,
                partition_errors: 0,
                lexical_errors: 0,
                elapsed_ms: 0,
                outcome: SpaceOutcome::Ok,
            };
            let steps = async {
                if before_space(position).await.is_err() {
                    space.lexical_errors += 1;
                }
                warm_space(storage, config, position, &tables, &mut space).await;
            };
            if tokio::time::timeout(space_cap, steps).await.is_err() {
                space.outcome = SpaceOutcome::TimedOut;
            } else if space.partition_errors + space.lexical_errors > 0 {
                space.outcome = SpaceOutcome::Errors;
            }
            space.elapsed_ms =
                u64::try_from(space_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            update(&|report| report.spaces.push(space.clone()));
        }
    };
    let capped = tokio::time::timeout(cap, walk).await.is_err();
    let spaces = discovered.load(std::sync::atomic::Ordering::SeqCst);
    update(&|report| {
        if capped {
            // A space cut off mid-way by the overall cap timed out; the rest
            // were never reached.
            if report.spaces.len() < spaces {
                report.spaces.push(SpaceWarmup {
                    query_bound: false,
                    partitions: 0,
                    partition_errors: 0,
                    lexical_errors: 0,
                    elapsed_ms: 0,
                    outcome: SpaceOutcome::TimedOut,
                });
            }
            while report.spaces.len() < spaces {
                report.spaces.push(SpaceWarmup {
                    query_bound: false,
                    partitions: 0,
                    partition_errors: 0,
                    lexical_errors: 0,
                    elapsed_ms: 0,
                    outcome: SpaceOutcome::NotReached,
                });
            }
        }
        report.state = if capped {
            WarmupState::Capped
        } else {
            WarmupState::Warm
        };
        report.warmup_capped = capped;
        report.elapsed_ms = elapsed_ms();
    });
    if capped {
        tracing::warn!(
            cap_ms = u64::try_from(cap.as_millis()).unwrap_or(u64::MAX),
            "Read warm-up reached its cap; readiness goes ready without it"
        );
    }
}

/// Most spaces one warm-up visits.
const MAX_SPACES: usize = 1000;

/// A query that matches nothing in particular; its results are discarded.
const WARMUP_QUERY: &str = "warmup";

/// Reads the partitions `config`'s semantic searches read, and its lexical
/// indexes, once.
async fn warm_space(
    storage: &StorageClient,
    config: &SpaceConfig,
    position: usize,
    tables: &[String],
    space: &mut SpaceWarmup,
) {
    let space_id = config.base.space_id.as_str();
    // The search's own selection: the approved query policy's partitions
    // (resolution reads the space config only; no provider, no write).
    let policy = SpaceConfigRepository::new(storage.clone())
        .authorize_model_operation(space_id, ModelOperation::QueryEmbedding, None)
        .await
        .ok()
        .and_then(|binding| policy_for_binding(&binding).ok());
    if let Some(policy) = policy {
        space.query_bound = true;
        let partitions = query_partitions(tables, &policy);
        warm_partitions(storage, space_id, &partitions, policy.dims, space).await;
    } else {
        tracing::warn!(
            space_position = position,
            "Read warm-up: a space has no approved query embedding binding; only its lexical indexes are warmed"
        );
    }
    let criteria = SearchCriteria::new()
        .with_space_id(space_id)
        .with_query(WARMUP_QUERY)
        .with_limit(1)
        .without_total();
    if DocRepository::new(storage.clone())
        .search(&criteria)
        .await
        .is_err()
    {
        space.lexical_errors += 1;
    }
    if AssertionRepository::new(storage.clone())
        .search(&criteria)
        .await
        .is_err()
    {
        space.lexical_errors += 1;
    }
    if EntityRepository::new(storage.clone())
        .search(&criteria)
        .await
        .is_err()
    {
        space.lexical_errors += 1;
    }
}

/// A payload-free name for a storage error.
const fn error_kind(error: &elephant_storage::StorageError) -> &'static str {
    match error {
        elephant_storage::StorageError::Conflict(_) => "conflict",
        elephant_storage::StorageError::NotFound(_) => "not_found",
        elephant_storage::StorageError::QueryError(_) => "query",
        _ => "other",
    }
}

/// The partitions semantic search reads for `policy`.
///
/// Selected by the search's own [`discover_accessible_partition_keys`] at
/// full clearance (every policy, every level): the union of what any caller
/// reads.
#[must_use]
pub fn query_partitions(tables: &[String], policy: &EmbeddingPolicy) -> Vec<PartitionKey> {
    let clearances: Vec<(String, i32)> = tables
        .iter()
        .filter_map(|table| PartitionKey::from_table_name(table).ok())
        .map(|key| (key.policy_id, i32::MAX))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    discover_accessible_partition_keys(tables, policy, &clearances, "default", -1)
}

/// One nearest-neighbour read of each of `partitions`, which loads its vector
/// index pages.
pub async fn warm_partitions(
    storage: &StorageClient,
    space_id: &str,
    partitions: &[PartitionKey],
    dims: usize,
    space: &mut SpaceWarmup,
) {
    let embeddings = NodeEmbeddingRepository::new(storage.clone(), PartitionManager::new());
    let mut vector = vec![0.0_f32; dims];
    if let Some(first) = vector.first_mut() {
        *first = 1.0;
    }
    for key in partitions {
        space.partitions += 1;
        if embeddings
            .search_partition_window(key, space_id, &vector, 1, None, false)
            .await
            .is_err()
        {
            space.partition_errors += 1;
        }
    }
}

#[cfg(test)]
#[path = "warmup_tests.rs"]
mod tests;
