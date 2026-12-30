//! Current publication and source lifecycle checks shared by public read paths.
//!
//! This module owns no state. SourcePublicationRepository remains the authority
//! for published revisions and independent support. Callers supply current ABAC
//! evaluation; every contributing envelope is evaluated before content escapes.

use async_trait::async_trait;
use elephant_types::publication::{SourceHead, SourceVisibility};
use elephant_types::records::assertion::EvidenceSpan;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_revision::RevisionStatus;
use elephant_types::records::{
    Assertion, Attribute, Doc, DocNode, DocRevision, Entity, Event, Rel, Source,
};
use elephant_types::{RecordId, TableName};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::canonical_commit::{source_support_fingerprint, SourceEffectSupport};
use crate::source_publication::SourcePublicationRepository;
use crate::source_publication_manifest::SourcePublicationManifestRepository;
use crate::{
    AssertionRepository, DocNodeRepository, DocRepository, DocRevisionRepository, Repository,
    SourceRepository, StorageClient, StorageResult,
};

/// Adapter-provided authorization against the current principal and read scope.
pub type ReadAuthorization<'a> = dyn Fn(&BaseFields) -> bool + Send + Sync + 'a;

#[path = "read_action_disposition.rs"]
mod action_disposition;
#[path = "read_definition.rs"]
mod definition;
#[path = "read_fence_recheck.rs"]
mod fence_recheck;
#[path = "read_historical_transition.rs"]
mod historical_transition;
mod household_rows;
pub(crate) mod review_cache;
#[path = "read_snapshot_graph.rs"]
mod snapshot_graph;
pub(crate) use household_rows::HouseholdRows;

type SourceKey = (String, String);
type ObservedSnapshotEpochs = Arc<Mutex<BTreeMap<String, Option<String>>>>;
type ObservedHeads = Arc<Mutex<BTreeMap<SourceKey, Option<SourceHead>>>>;
type ObservedSources = Arc<Mutex<BTreeMap<SourceKey, BaseFields>>>;
type ObservedSourceRows = Arc<Mutex<BTreeMap<SourceKey, Option<Source>>>>;
type ObservedDefinitions =
    Arc<Mutex<BTreeMap<SourceKey, elephant_types::records::KnowledgeViewDefinition>>>;

/// Read-only access to canonical publication and immutable lineage.
pub struct ReadEligibility {
    household_rows: Option<Arc<HouseholdRows>>,
    storage: StorageClient,
    observed_snapshot_epochs: ObservedSnapshotEpochs,
    observed_heads: ObservedHeads,
    observed_sources: ObservedSources,
    observed_definitions: ObservedDefinitions,
    /// Pure decode/validation reuse for this request; never an observation.
    pure_memo: Arc<crate::read_pure_memo::PureMemo>,
    /// Full source rows first served through the epoch cache; final fences
    /// recheck them so a cached row adds no unfenced dependency.
    observed_source_rows: ObservedSourceRows,
    /// What this request observed that a moved epoch makes the final fence
    /// re-read (see [`fence_recheck`]).
    observations: Arc<fence_recheck::Observations>,
    /// Epoch-bound head and source-row reuse for this request.
    epoch_cache: Arc<crate::read_epoch_cache::EpochCache>,
    /// Verified snapshot-closure nodes of this request.
    closure_memo: Arc<crate::read_closure_memo::ClosureMemo>,
    /// Caller scope of this reader handle; the closure memo is consulted only
    /// when it is set. Never inherited from the request.
    closure_scope: Option<Arc<str>>,
    /// Current source support per record for this request; retains nothing
    /// outside a fenced read request.
    support_memo: Arc<crate::read_support_memo::SupportMemo>,
    cancellations: Option<Arc<crate::assertion_review::CancellationCandidates>>,
}

tokio::task_local! {
    static REQUEST_READER: ReadEligibility;
}

/// Scope all independently constructed read adapters to one response fence.
///
/// Source changes after an early page cannot produce mixed-revision output.
/// Use only for read requests; mutations own their own transaction fences.
pub async fn with_read_fence<F: std::future::Future>(
    storage: StorageClient,
    future: F,
) -> StorageResult<F::Output> {
    let control = crate::read_control_cache::ControlCache::request(storage.incarnation_id());
    let fenced = fenced_read(storage, future, Arc::new(control));
    #[cfg(any(test, feature = "test-utils"))]
    let fenced = FINAL_FENCE_TEST_DELAY.scope(Arc::default(), fenced);
    fenced.await
}

/// [`with_read_fence`] whose control-payload cache retains nothing (it still
/// counts the payloads it reads): every receipt and manifest use reads the
/// store, and the final fence has no payloads to recheck.
#[cfg(test)]
pub(crate) async fn with_read_fence_without_control_cache<F: std::future::Future>(
    storage: StorageClient,
    future: F,
) -> StorageResult<F::Output> {
    let fenced = fenced_read(storage, future, Arc::default());
    FINAL_FENCE_TEST_DELAY.scope(Arc::default(), fenced).await
}

tokio::task_local! {
    static REQUEST_CONTROL_CACHE: Arc<crate::read_control_cache::ControlCache>;
}

/// The payload of one control row for a read: the request's first read of it
/// inside a fenced read request (see [`crate::read_control_cache`]), otherwise
/// `fetch`'s.
pub(crate) async fn request_control_payload<F>(
    incarnation: usize,
    table: &str,
    space: &str,
    row: &str,
    fetch: F,
) -> StorageResult<Option<String>>
where
    F: std::future::Future<Output = StorageResult<Option<String>>>,
{
    crate::identity_review::household::changes::control(table, row);
    match REQUEST_CONTROL_CACHE.try_with(Arc::clone) {
        Ok(cache) => {
            let payload = cache.payload(incarnation, table, space, row, fetch).await?;
            if table == "source_commit_receipt" && payload.is_none() {
                cache
                    .missing_receipt
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(payload)
        }
        Err(_) => fetch.await,
    }
}

// Only for one optional evidence or review proof. Canonical replay, writes
// and the final request fence must still report conflicts to their callers.
pub(crate) fn optional_proof<T>(result: StorageResult<Option<T>>) -> StorageResult<Option<T>> {
    match result {
        Err(
            crate::StorageError::Conflict(_)
            | crate::StorageError::NotFound(_)
            | crate::StorageError::ErasureInProgress,
        ) => Ok(None),
        other => other,
    }
}

// A newly inserted review receipt must never fill a previously missing
// input to a carried proof. Outside the request fence always recompute.
pub(crate) fn all_receipts_present() -> bool {
    REQUEST_CONTROL_CACHE
        .try_with(|cache| {
            !cache
                .missing_receipt
                .load(std::sync::atomic::Ordering::Relaxed)
        })
        .unwrap_or(false)
}

/// Inside a fenced read request, read every not yet retained row of `rows`
/// into the request's control cache with one batched store read; outside one,
/// or for a table the cache does not serve, nothing. The caller's later reads
/// of those rows are then served from the cache and rechecked by the final
/// fence like any first read. A failed prefetch is ignored: the later reads
/// read the rows themselves and return their own errors.
pub(crate) async fn prefetch_control_rows(
    storage: &StorageClient,
    table: &str,
    space: &str,
    rows: &[String],
) {
    let _ = prefetch_payloads(storage, table, space, rows).await;
}

async fn prefetch_payloads(
    storage: &StorageClient,
    table: &str,
    space: &str,
    rows: &[String],
) -> Option<Vec<Option<String>>> {
    let cache = REQUEST_CONTROL_CACHE.try_with(Arc::clone).ok()?;
    let publication = SourcePublicationRepository::new(storage.clone());
    cache
        .prefetch(
            storage.incarnation_id(),
            table,
            space,
            rows,
            |missing| async move {
                publication
                    .read_control_payloads_fresh(table, space, &missing)
                    .await
            },
        )
        .await?
        .ok()
}

/// Control-payload counters of the request in progress on this task.
#[cfg(test)]
pub(crate) fn control_cache_stats() -> Option<crate::read_control_cache::Stats> {
    REQUEST_CONTROL_CACHE.try_with(|cache| cache.stats()).ok()
}

/// The (table, space) of a group of kept control rows.
type ControlGroup = (&'static str, String);
/// Kept control rows of one group with their first-read payloads.
type ControlRows = Vec<(String, Option<String>)>;

/// The control rows one final fence rechecks, with their first reads.
#[cfg(any(test, feature = "test-utils"))]
pub type FenceControlRows = Vec<(crate::read_control_cache::Key, Option<String>)>;

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    static FENCE_CONTROL_LOG: Arc<Mutex<Vec<FenceControlRows>>>;
}

/// Run `future`, recording the control rows each final fence inside it
/// rechecks, one entry per fence in completion order.
#[cfg(any(test, feature = "test-utils"))]
pub async fn with_fence_control_log<F: std::future::Future>(
    log: Arc<Mutex<Vec<FenceControlRows>>>,
    future: F,
) -> F::Output {
    FENCE_CONTROL_LOG.scope(log, future).await
}

/// Refuse the response if a control payload the request retained changed
/// after its first read (absence included).
async fn verify_control_payloads(
    storage: &StorageClient,
    cache: &crate::read_control_cache::ControlCache,
) -> StorageResult<()> {
    let retained = cache.take_retained()?;
    #[cfg(any(test, feature = "test-utils"))]
    let _ = FENCE_CONTROL_LOG.try_with(|log| {
        if let Ok(mut log) = log.lock() {
            log.push(retained.clone());
        }
    });
    // Retained rows come in (table, space, row) order: read each group at once.
    let mut groups: Vec<(ControlGroup, ControlRows)> = Vec::new();
    for (key, first) in retained {
        match groups.last_mut() {
            Some(((table, space), rows)) if *table == key.table && *space == key.space => {
                rows.push((key.row, first));
            }
            _ => groups.push(((key.table, key.space), vec![(key.row, first)])),
        }
    }
    // Keep at most two bounded store queries in flight on the request task.
    // Every row, including a missing first read, still has to compare equal.
    let mut batches = Vec::new();
    for (group, rows) in &groups {
        for chunk in rows.chunks(crate::source_publication::CONTROL_READ_BATCH) {
            batches.push((group, chunk));
        }
    }
    let mut batches = batches.into_iter();
    while let Some((group, chunk)) = batches.next() {
        let first = verify_control_batch(storage, group, chunk);
        if let Some((other, rows)) = batches.next() {
            tokio::try_join!(first, verify_control_batch(storage, other, rows))?;
        } else {
            first.await?;
        }
    }
    Ok(())
}

async fn verify_control_batch(
    storage: &StorageClient,
    (table, space): &ControlGroup,
    rows: &[(String, Option<String>)],
) -> StorageResult<()> {
    let keys: Vec<String> = rows.iter().map(|(row, _)| row.clone()).collect();
    let current = SourcePublicationRepository::new(storage.clone())
        .read_control_payloads_fresh(table, space, &keys)
        .await?;
    if current.len() != rows.len()
        || rows
            .iter()
            .zip(current)
            .any(|((_, first), current)| current != *first)
    {
        return Err(crate::StorageError::Conflict(
            "Publication control row changed during read; retry".into(),
        ));
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
async fn fenced_read<F: std::future::Future>(
    storage: StorageClient,
    future: F,
    control: Arc<crate::read_control_cache::ControlCache>,
) -> StorageResult<F::Output> {
    let reader = ReadEligibility {
        support_memo: Arc::new(crate::read_support_memo::SupportMemo::request()),
        cancellations: Some(Arc::default()),
        ..ReadEligibility::new(storage)
    };
    let request_control = Arc::clone(&control);
    let read = REQUEST_READER.scope(reader, async {
        let started = std::time::Instant::now();
        let output = future.await;
        let assembled = std::time::Instant::now();
        let reader = REQUEST_READER.with(|reader| ReadEligibility {
            household_rows: None,
            storage: reader.storage.clone(),
            observed_snapshot_epochs: reader.observed_snapshot_epochs.clone(),
            observed_heads: reader.observed_heads.clone(),
            observed_sources: reader.observed_sources.clone(),
            observed_definitions: reader.observed_definitions.clone(),
            pure_memo: reader.pure_memo.clone(),
            observed_source_rows: reader.observed_source_rows.clone(),
            observations: reader.observations.clone(),
            epoch_cache: reader.epoch_cache.clone(),
            closure_memo: reader.closure_memo.clone(),
            closure_scope: None,
            support_memo: reader.support_memo.clone(),
            cancellations: reader.cancellations.clone(),
        });
        final_fence_test_delay().await;
        let current_start = std::time::Instant::now();
        let current = reader.verify_current().await;
        let controls_start = std::time::Instant::now();
        let verified = match current {
            Ok(()) => verify_control_payloads(&reader.storage, &request_control).await,
            failed => failed,
        };
        let control_us = controls_start.elapsed().as_micros();
        let verified = match verified {
            Ok(()) => {
                reader
                    .observations
                    .review_proofs
                    .finish(&reader.storage)
                    .await
            }
            failed => failed,
        };
        let stats = reader.epoch_cache.stats();
        if stats != crate::read_epoch_cache::Stats::default() {
            tracing::info!(
                target: "recall_read_epoch_cache",
                assemble_ms = assembled.duration_since(started).as_millis(),
                fence_ms = assembled.elapsed().as_millis(),
                hits = stats.hits,
                fills = stats.fills,
                revalidations = stats.revalidations,
                nested_skips = stats.nested_skips,
                nested_full = stats.nested_full,
                fence_ok = verified.is_ok(),
                "read request epoch cache"
            );
        }
        let closure = reader.closure_memo.stats();
        if closure != crate::read_closure_memo::Stats::default() {
            tracing::info!(
                target: "recall_read_closure_memo",
                verified = closure.verified,
                reused = closure.reused,
                replay_misses = closure.replay_misses,
                fence_ok = verified.is_ok(),
                "read request closure memo"
            );
        }
        let support = reader.support_memo.stats();
        if support != crate::read_support_memo::Stats::default() {
            tracing::info!(
                target: "recall_read_support_memo",
                computed = support.computed,
                reused = support.reused,
                fence_ok = verified.is_ok(),
                "read request support memo"
            );
        }
        let payloads = request_control.stats();
        if payloads != crate::read_control_cache::Stats::default() {
            tracing::info!(
                target: "recall_read_control_cache",
                verify_current_us = controls_start.duration_since(current_start).as_micros(),
                control_us,
                fetched = payloads.fetched,
                reused = payloads.reused,
                fence_ok = verified.is_ok(),
                "read request control payloads"
            );
        }
        verified?;
        drop(reader);
        Ok(output)
    });
    REQUEST_CONTROL_CACHE.scope(control, read).await
}

/// One space's observations with parsed source ids.
type SpaceGroup<V> = (String, Vec<(RecordId, V)>);

/// Observations grouped by space in key order, with parsed source ids.
fn by_space<V>(observed: BTreeMap<SourceKey, V>) -> StorageResult<Vec<SpaceGroup<V>>> {
    use std::str::FromStr;
    let mut grouped: Vec<SpaceGroup<V>> = Vec::new();
    for ((space, id), value) in observed {
        let id = RecordId::from_str(&id).map_err(|_| {
            crate::StorageError::Conflict("Invalid observed source identity".into())
        })?;
        match grouped.last_mut() {
            Some((last, entries)) if *last == space => entries.push((id, value)),
            _ => grouped.push((space, vec![(id, value)])),
        }
    }
    Ok(grouped)
}

/// The trailing check of one record projection.
#[derive(Clone, Copy)]
enum Tail {
    /// Recheck everything observed so far.
    Full,
    /// Nested inside a projection that ends in a full check.
    Nested,
    /// The batch owner runs the full check after the batch.
    Batch,
}

/// The read deadline elapsed before the read and its final fence completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("read deadline exceeded")]
pub struct ReadDeadlineExceeded;

/// [`with_read_fence`] under one deadline covering the read and its fence.
///
/// The budget starts when this future is first polled, covers the read AND
/// its final fence verification, and is never renewed (not per page,
/// dependency or fence step).
///
/// On expiry the fenced future is dropped and nothing it assembled is
/// returned. The bound is cooperative: Tokio polls the read before the timer,
/// so a read that completes on the poll where the deadline elapses is
/// returned, and a poll that does not yield can overrun the deadline.
/// Dropping the future does not cancel detached tasks, blocking work already
/// started, or database or provider work already in flight.
///
/// # Errors
/// [`ReadDeadlineExceeded`] on expiry; otherwise the fence result.
pub async fn with_bounded_read_fence<F: std::future::Future>(
    storage: StorageClient,
    deadline: std::time::Duration,
    future: F,
) -> Result<StorageResult<F::Output>, ReadDeadlineExceeded> {
    let ends = tokio::time::Instant::now() + deadline;
    tokio::time::timeout(
        deadline,
        READ_FENCE_DEADLINE.scope(ends, with_read_fence(storage, future)),
    )
    .await
    .map_err(|_| {
        READ_DEADLINE_EXPIRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ReadDeadlineExceeded
    })
}

tokio::task_local! {
    /// When the bounded read around this fence runs out.
    static READ_FENCE_DEADLINE: tokio::time::Instant;
}

/// Time left before the bounded read around this fence runs out, if any.
fn read_fence_remaining() -> Option<std::time::Duration> {
    READ_FENCE_DEADLINE
        .try_with(|ends| ends.saturating_duration_since(tokio::time::Instant::now()))
        .ok()
}

/// Complete attempts a read refused by its final fence gets in total (the
/// first and up to two fresh re-reads).
pub const READ_FENCE_ATTEMPTS: usize = 3;

static READ_FENCE_RETRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Fresh re-reads started after a fence refusal since process start.
#[must_use]
pub fn read_fence_retries() -> u64 {
    READ_FENCE_RETRIES.load(std::sync::atomic::Ordering::Relaxed)
}

static READ_FENCE_EXHAUSTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Reads whose final fence refused every attempt since process start.
#[must_use]
pub fn read_fence_exhausted() -> u64 {
    READ_FENCE_EXHAUSTED.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    static FENCE_BACKOFF_FRACTION: f64;
}

/// Run `future` with every fence retry backoff at `fraction` of its bound
/// instead of a random point in it.
#[cfg(any(test, feature = "test-utils"))]
pub async fn with_fixed_fence_backoff<F: std::future::Future>(
    fraction: f64,
    future: F,
) -> F::Output {
    FENCE_BACKOFF_FRACTION.scope(fraction, future).await
}

/// Upper bound of the wait after the first refused attempt; each later
/// refusal triples it.
const FENCE_BACKOFF_BASE: std::time::Duration = std::time::Duration::from_millis(100);

/// A random point in the backoff bound after refused attempt `attempt`, so
/// a burst of writes does not refuse every attempt within milliseconds and
/// concurrent re-reads do not line up.
fn fence_backoff(attempt: usize) -> std::time::Duration {
    let bound =
        FENCE_BACKOFF_BASE * 3_u32.saturating_pow(u32::try_from(attempt).unwrap_or(u32::MAX));
    #[cfg(any(test, feature = "test-utils"))]
    if let Ok(fraction) = FENCE_BACKOFF_FRACTION.try_with(|fraction| *fraction) {
        return bound.mul_f64(fraction);
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "Jitter needs a fraction, not the exact random value."
    )]
    let fraction = uuid::Uuid::new_v4().as_u64_pair().0 as f64 / u64::MAX as f64;
    bound.mul_f64(fraction)
}

// REST and MCP translate a failed household verification into a surface
// error inside the fenced future. Signal the outer retry loop as well, so
// the last fresh attempt can still return independently authorized people.
#[derive(Clone, Copy, PartialEq)]
enum HouseholdRead {
    Full,
    Final,
    Changed,
    WithoutLinks,
}

tokio::task_local! {
    static HOUSEHOLD_READ: std::cell::Cell<HouseholdRead>;
}

pub(crate) fn household_changed() -> crate::StorageError {
    let _ = HOUSEHOLD_READ.try_with(|state| state.set(HouseholdRead::Changed));
    crate::StorageError::Conflict("Household identity changed during read".into())
}

pub(crate) fn omit_household_links() -> bool {
    HOUSEHOLD_READ
        .try_with(|state| state.get() == HouseholdRead::WithoutLinks)
        .unwrap_or(false)
}

/// [`with_read_fence`] that re-runs a read its final fence refused.
///
/// A refusal means a source publication or envelope changed while the read
/// was assembled. Each re-read first waits a random part of a backoff
/// bound (100 ms, tripled per refusal). Up to `attempts` complete reads run in total. `read(attempt)` builds each attempt from scratch
/// (attempt 0 is the original), so nothing an earlier attempt assembled is
/// reused or returned; reads are idempotent. Any other outcome, and the last
/// refusal, is returned unchanged.
///
/// # Errors
/// The last attempt's fence result.
pub async fn with_read_fence_retry<F, Fut>(
    storage: StorageClient,
    attempts: usize,
    mut read: F,
) -> StorageResult<Fut::Output>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future,
{
    let mut attempt = 0;
    let mut changed = false;
    loop {
        let mode = if changed && attempt + 1 == attempts {
            HouseholdRead::WithoutLinks
        } else if attempt > 0 && attempt + 1 == attempts {
            HouseholdRead::Final
        } else {
            HouseholdRead::Full
        };
        let fenced = Box::pin(with_read_fence(storage.clone(), read(attempt)));
        let result = HOUSEHOLD_READ
            .scope(std::cell::Cell::new(mode), async {
                let result = fenced.await;
                if HOUSEHOLD_READ.with(std::cell::Cell::get) == HouseholdRead::Changed {
                    changed = true;
                    return result.and(Err(household_changed()));
                }
                result
            })
            .await;
        match result {
            Err(crate::StorageError::Conflict(reason)) if attempt + 1 < attempts => {
                READ_FENCE_RETRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let backoff = fence_backoff(attempt);
                tracing::info!(
                    attempt,
                    reason = %reason,
                    backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                    "Read fence refused a complete read; re-reading fresh"
                );
                // A bounded read's deadline still covers this wait.
                tokio::time::sleep(backoff).await;
                attempt += 1;
            }
            Err(crate::StorageError::Conflict(reason)) => {
                READ_FENCE_EXHAUSTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(
                    attempts,
                    reason = %reason,
                    exhausted_total = read_fence_exhausted(),
                    "Read fence refused every attempt; returning the refusal"
                );
                return Err(crate::StorageError::Conflict(reason));
            }
            outcome => return outcome,
        }
    }
}

/// [`with_read_fence_retry`] under ONE deadline covering every attempt and
/// its final fence (never renewed per attempt); see [`with_bounded_read_fence`].
///
/// # Errors
/// [`ReadDeadlineExceeded`] on expiry; otherwise the last attempt's fence result.
pub async fn with_bounded_read_fence_retry<F, Fut>(
    storage: StorageClient,
    deadline: std::time::Duration,
    attempts: usize,
    read: F,
) -> Result<StorageResult<Fut::Output>, ReadDeadlineExceeded>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future,
{
    let ends = tokio::time::Instant::now() + deadline;
    tokio::time::timeout(
        deadline,
        READ_FENCE_DEADLINE.scope(ends, with_read_fence_retry(storage, attempts, read)),
    )
    .await
    .map_err(|_| {
        READ_DEADLINE_EXPIRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ReadDeadlineExceeded
    })
}

/// Internal reason code of a read-deadline expiry in logs; the public error
/// stays the shared retryable `unavailable`.
pub const READ_DEADLINE_REASON: &str = "read_deadline_exceeded";

static READ_DEADLINE_EXPIRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Reads expired by [`with_bounded_read_fence`] since process start.
#[must_use]
pub fn read_deadline_expiries() -> u64 {
    READ_DEADLINE_EXPIRIES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Internal reason code of a record withheld from a list read on its own
/// integrity verdict.
pub const INTEGRITY_WITHHELD_REASON: &str = "record_integrity_withheld";

static INTEGRITY_WITHHELD_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

tokio::task_local! {
    /// Records the response being assembled has withheld on an integrity verdict.
    static INTEGRITY_WITHHELD: Arc<std::sync::atomic::AtomicUsize>;
}

/// Run `read` counting the records it withholds in `counter`.
///
/// Records are withheld through [`withhold_on_integrity`]; the response
/// owner reports the count. A plain task-local scope, not an `async fn`
/// around one: deep reads run close to the default thread stack.
pub fn count_integrity_withheld<F: std::future::Future>(
    counter: Arc<std::sync::atomic::AtomicUsize>,
    read: F,
) -> tokio::task::futures::TaskLocalFuture<Arc<std::sync::atomic::AtomicUsize>, F> {
    INTEGRITY_WITHHELD.scope(counter, read)
}

/// The integrity verdicts about one record's own support population.
///
/// `compute_current_support` raises them. Every other
/// [`crate::StorageError::DataIntegrityError`] can be store-wide (a missing
/// fence migration fails every support read) and keeps failing the read.
pub const RECORD_INTEGRITY_VERDICTS: [&str; 3] = [
    "retired support lacks current historical replacement",
    "historical replacement support authority differs",
    "historical support population has no current authority",
];

/// Classify a failure projecting one record of a list read.
///
/// A per-record integrity verdict (one of [`RECORD_INTEGRITY_VERDICTS`])
/// withholds that record, fail-closed, and the rest of the page is returned:
/// the record is counted for the response and logged at ERROR with its id.
/// Every other error (store, fence, query, other integrity) still fails the
/// whole read.
///
/// # Errors
/// Returns `error` unless it is a per-record integrity verdict.
pub fn withhold_on_integrity(
    error: crate::StorageError,
    surface: &str,
    record: &BaseFields,
) -> StorageResult<()> {
    let crate::StorageError::DataIntegrityError(detail) = &error else {
        return Err(error);
    };
    if !RECORD_INTEGRITY_VERDICTS.contains(&detail.as_str()) {
        return Err(error);
    }
    let _ = INTEGRITY_WITHHELD.try_with(|counter| {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
    let withheld_total =
        INTEGRITY_WITHHELD_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    tracing::error!(
        reason = INTEGRITY_WITHHELD_REASON,
        surface,
        space_id = %record.space_id,
        record_id = %record.id,
        detail = %detail,
        withheld_total,
        "Record withheld from a list read on its integrity verdict; the rest of the page is returned"
    );
    Ok(())
}

/// Records withheld by [`withhold_on_integrity`] since process start.
#[must_use]
pub fn integrity_withheld_total() -> u64 {
    INTEGRITY_WITHHELD_TOTAL.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    static FINAL_FENCE_TEST_DELAY: Arc<Mutex<Option<std::time::Duration>>>;
}

/// Test hook: delay the final fence verification of the read in progress on
/// this task (a slow fence after an in-time handler).
#[cfg(any(test, feature = "test-utils"))]
pub fn delay_final_fence_for_test(delay: std::time::Duration) {
    let _ = FINAL_FENCE_TEST_DELAY.try_with(|slot| {
        if let Ok(mut slot) = slot.lock() {
            *slot = Some(delay);
        }
    });
}

#[cfg(any(test, feature = "test-utils"))]
async fn final_fence_test_delay() {
    let delay = FINAL_FENCE_TEST_DELAY
        .try_with(|slot| slot.lock().ok().and_then(|slot| *slot))
        .ok()
        .flatten();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
async fn final_fence_test_delay() {}

#[cfg(test)]
type SupportEpochTestHook =
    Arc<Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>>;

#[cfg(test)]
tokio::task_local! {
    /// Run once between a current-support lookup's epoch read and its
    /// computation (a write the sample cannot see).
    static SUPPORT_EPOCH_TEST_HOOK: SupportEpochTestHook;
}

#[cfg(test)]
async fn support_epoch_test_hook() {
    let hook = SUPPORT_EPOCH_TEST_HOOK
        .try_with(|slot| slot.lock().ok().and_then(|mut slot| slot.take()))
        .ok()
        .flatten();
    if let Some(hook) = hook {
        hook.await;
    }
}

#[cfg(not(test))]
#[expect(
    clippy::unused_async,
    reason = "Keep the same await point as the test build's synchronization hook."
)]
async fn support_epoch_test_hook() {}

/// A complete immutable evidence chain. No reference-only partial success.
pub struct CurrentEvidence {
    /// Exact immutable revision.
    pub revision: DocRevision,
    /// Parent document.
    pub doc: Doc,
    /// Current source envelope, if the document is source-backed.
    pub source: Option<Source>,
    /// Cited node.
    pub node: Option<DocNode>,
    /// Validated quote.
    pub quote: String,
}

/// The purpose of discovery determines which reviewed events belong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadView {
    /// Search, including verified evidence of a change.
    Current,
    /// Explicit historical reads, including obsolete listings.
    History,
    /// Scheduled commitments, excluding verified cancellation notices.
    Upcoming,
}

impl From<bool> for ReadView {
    fn from(include_lapsed: bool) -> Self {
        if include_lapsed {
            Self::History
        } else {
            Self::Current
        }
    }
}

/// A record whose returned projection can remove obsolete support references.
#[async_trait]
pub trait CurrentRead: Clone + Serialize + Send + Sync {
    /// Root envelope for authorization and source support.
    fn read_base(&self) -> &BaseFields;

    /// Evidence IDs worth reading with this assertion's support index entry.
    fn assertion_evidence(&self) -> Option<&EvidenceSpan> {
        None
    }

    /// Whether an authorized assessment advises omitting this row from current discovery.
    fn likely_lapsed(&self) -> bool {
        false
    }

    /// Whether a verified decision removes this row from the reader's default current view.
    fn exclude_from_current_discovery(&self) -> bool {
        self.likely_lapsed()
    }

    /// Optional action-state response projection. Adapters supply per-table
    /// evidence scopes separately from the ordinary root-read authorization.
    async fn project_action_state(
        &mut self,
        _reader: &ReadEligibility,
        _authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<()> {
        Ok(())
    }

    /// Apply authorized action projections and decide whether to include the
    /// record in discovery. Direct reads include lapsed records for history.
    async fn project_for_view(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
        include_lapsed: bool,
    ) -> StorageResult<bool> {
        self.project_action_state(reader, authorize).await?;
        Ok(include_lapsed || !self.exclude_from_current_discovery())
    }

    /// Project this row before pagination for the requested discovery surface.
    async fn project_for_read(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
        view: ReadView,
    ) -> StorageResult<bool> {
        self.project_for_view(reader, authorize, view == ReadView::History)
            .await
    }

    /// Check current support and remove references that no longer contribute.
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool>;
}

impl ReadEligibility {
    /// Project the reviews of already eligible assertions in one page window.
    /// Callers admit at most as many as could still fit in the result. Poll
    /// within the calling task so every read shares its original authorization,
    /// control cache, retry mode and final fence. A slow receipt must not hold
    /// up admission of the next proof once another slot is free.
    pub async fn project_reviews<T: CurrentRead>(
        &self,
        rows: Vec<T>,
        authorize: &ReadAuthorization<'_>,
        view: ReadView,
    ) -> Vec<(T, StorageResult<bool>)> {
        use futures::{stream, StreamExt};

        let mut results = stream::iter(rows.into_iter().enumerate())
            .map(|(index, mut row)| async move {
                let result = row.project_for_read(self, authorize, view).await;
                (index, row, result)
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        // Surface errors and withheld records in the same order as serial reads.
        results.sort_unstable_by_key(|(index, _, _)| *index);
        results
            .into_iter()
            .map(|(_, row, result)| (row, result))
            .collect()
    }

    /// Capture only one review input's sources, independently of the other
    /// results already evaluated in this request. The outer response fences a
    /// positive review against the space epoch before returning it.
    pub(crate) fn review_input(storage: StorageClient) -> Self {
        Self {
            household_rows: None,
            storage,
            observed_snapshot_epochs: Arc::default(),
            observed_heads: Arc::default(),
            observed_sources: Arc::default(),
            observed_definitions: Arc::default(),
            // Share only raw inputs and pure decoding. Source observations belong
            // to this claim and are part of its exact evidence digest.
            pure_memo: REQUEST_READER
                .try_with(|r| r.pure_memo.clone())
                .unwrap_or_default(),
            observed_source_rows: Arc::default(),
            observations: Arc::default(),
            epoch_cache: Arc::default(),
            closure_memo: Arc::default(),
            closure_scope: None,
            support_memo: Arc::new(
                REQUEST_READER
                    .try_with(|r| r.support_memo.review_input())
                    .unwrap_or_else(|_| crate::read_support_memo::SupportMemo::request()),
            ),
            cancellations: None,
        }
    }
    /// A reader whose pure memo and epoch cache retain nothing: the pre-memo
    /// behavior.
    #[cfg(test)]
    pub(crate) fn without_memo(storage: StorageClient) -> Self {
        Self {
            pure_memo: Arc::new(crate::read_pure_memo::PureMemo::disabled()),
            epoch_cache: Arc::new(crate::read_epoch_cache::EpochCache::disabled()),
            closure_memo: Arc::new(crate::read_closure_memo::ClosureMemo::disabled()),
            support_memo: Arc::default(),
            ..Self::new(storage)
        }
    }

    /// A reader whose current-support memo retains nothing, inside a request
    /// or not (it still counts the answers it computes).
    #[cfg(test)]
    pub(crate) fn without_support_memo(storage: StorageClient) -> Self {
        Self {
            support_memo: Arc::default(),
            ..Self::new(storage)
        }
    }

    /// Historical retirement receipt decodes in this reader's request.
    #[cfg(test)]
    pub(crate) fn retirement_decodes(&self) -> usize {
        self.pure_memo.retirement_decodes()
    }

    /// Current-support memo counters of this reader's request.
    #[cfg(test)]
    pub(crate) fn support_memo_stats(&self) -> crate::read_support_memo::Stats {
        self.support_memo.stats()
    }

    /// A reader whose closure memo retains nothing (it still counts the node
    /// verifications it runs under a caller scope).
    #[cfg(test)]
    pub(crate) fn without_closure_memo(storage: StorageClient) -> Self {
        Self {
            closure_memo: Arc::new(crate::read_closure_memo::ClosureMemo::disabled()),
            ..Self::new(storage)
        }
    }

    /// A reader whose epoch cache serves and retains nothing.
    #[cfg(test)]
    pub(crate) fn without_epoch_cache(storage: StorageClient) -> Self {
        Self {
            epoch_cache: Arc::new(crate::read_epoch_cache::EpochCache::disabled()),
            ..Self::new(storage)
        }
    }

    /// Use the same storage snapshot authority as the consuming adapter.
    #[must_use]
    pub fn new(storage: StorageClient) -> Self {
        Self {
            household_rows: None,
            storage,
            observed_snapshot_epochs: REQUEST_READER
                .try_with(|reader| reader.observed_snapshot_epochs.clone())
                .unwrap_or_default(),
            observed_heads: REQUEST_READER
                .try_with(|reader| reader.observed_heads.clone())
                .unwrap_or_default(),
            observed_sources: REQUEST_READER
                .try_with(|reader| reader.observed_sources.clone())
                .unwrap_or_default(),
            observed_definitions: REQUEST_READER
                .try_with(|reader| reader.observed_definitions.clone())
                .unwrap_or_default(),
            pure_memo: REQUEST_READER
                .try_with(|reader| reader.pure_memo.clone())
                .unwrap_or_default(),
            observed_source_rows: REQUEST_READER
                .try_with(|reader| reader.observed_source_rows.clone())
                .unwrap_or_default(),
            observations: REQUEST_READER
                .try_with(|reader| reader.observations.clone())
                .unwrap_or_default(),
            epoch_cache: REQUEST_READER
                .try_with(|reader| reader.epoch_cache.clone())
                .unwrap_or_default(),
            closure_memo: REQUEST_READER
                .try_with(|reader| reader.closure_memo.clone())
                .unwrap_or_default(),
            closure_scope: None,
            cancellations: REQUEST_READER
                .try_with(|reader| reader.cancellations.clone())
                .unwrap_or_default(),
            support_memo: REQUEST_READER
                .try_with(|reader| reader.support_memo.clone())
                .unwrap_or_default(),
        }
    }

    /// This reader, sharing every request observation and memo, with snapshot
    /// closure nodes memoized under `scope`.
    ///
    /// `scope` must identify the read scope and caller class whose
    /// authorization this handle is used with. Verdicts are reused only under
    /// the same scope and only when the authorization passed with a read makes
    /// the same decisions again.
    #[must_use]
    pub fn with_closure_scope(&self, scope: &str) -> Self {
        Self {
            household_rows: self.household_rows.clone(),
            storage: self.storage.clone(),
            observed_snapshot_epochs: self.observed_snapshot_epochs.clone(),
            observed_heads: self.observed_heads.clone(),
            observed_sources: self.observed_sources.clone(),
            observed_definitions: self.observed_definitions.clone(),
            pure_memo: self.pure_memo.clone(),
            observed_source_rows: self.observed_source_rows.clone(),
            observations: self.observations.clone(),
            epoch_cache: self.epoch_cache.clone(),
            closure_memo: self.closure_memo.clone(),
            closure_scope: Some(Arc::from(scope)),
            support_memo: self.support_memo.clone(),
            cancellations: self.cancellations.clone(),
        }
    }

    /// Closure-memo counters of this request.
    #[must_use]
    pub fn closure_memo_stats(&self) -> crate::read_closure_memo::Stats {
        self.closure_memo.stats()
    }

    pub(crate) async fn head(
        &self,
        space: &str,
        source: &elephant_types::RecordId,
    ) -> StorageResult<Option<SourceHead>> {
        crate::identity_review::household::changes::record(source);
        crate::identity_review::household::changes::control(
            "source_head",
            &crate::source_publication::head_key(space, source),
        );
        let cache_key = source.to_string();
        let current = if let Some(hit) = self.epoch_cache.head(space, &cache_key) {
            hit
        } else {
            let before = self.cache_token_before(space).await;
            let current = SourcePublicationRepository::new(self.storage.clone())
                .head(space, source)
                .await?;
            if let Some(before) = before {
                let after = self.cache_token_now(space).await;
                self.epoch_cache.fill_head(
                    space,
                    cache_key,
                    &before,
                    after.as_deref(),
                    current.clone(),
                );
            }
            current
        };
        let mut observed = self.observed_heads.lock().map_err(|_| {
            crate::StorageError::Conflict("Read publication fence unavailable".into())
        })?;
        let key = (space.to_owned(), source.to_string());
        if let Some(previous) = observed.get(&key) {
            if previous != &current {
                return Err(crate::StorageError::Conflict(
                    "Source publication changed during read; retry".into(),
                ));
            }
        } else {
            observed.insert(key, current.clone());
        }
        drop(observed);
        Ok(current)
    }

    /// The current source row. Inside a record projection it may be served
    /// from the epoch cache; such a row is fenced in full by
    /// [`Self::verify_current`]. No authorization or visibility is implied.
    pub(crate) async fn source_row(
        &self,
        space: &str,
        id: &elephant_types::RecordId,
    ) -> StorageResult<Option<Source>> {
        crate::identity_review::household::changes::record(id);
        if !self.epoch_cache.active() {
            return SourceRepository::new(self.storage.clone())
                .get(space, id)
                .await;
        }
        let cache_key = id.to_string();
        let current = if let Some(hit) = self.epoch_cache.source(space, &cache_key) {
            hit
        } else {
            let before = self.cache_token_before(space).await;
            let current = SourceRepository::new(self.storage.clone())
                .get(space, id)
                .await?;
            if let Some(before) = before {
                let after = self.cache_token_now(space).await;
                self.epoch_cache.fill_source(
                    space,
                    cache_key.clone(),
                    &before,
                    after.as_deref(),
                    current.clone(),
                );
            }
            current
        };
        self.observed_source_rows
            .lock()
            .map_err(|_| crate::StorageError::Conflict("Read source fence unavailable".into()))?
            .entry((space.to_owned(), cache_key))
            .or_insert_with(|| current.clone());
        Ok(current)
    }

    /// A token a value read after this call may be bound to: the space's
    /// confirmed token, or a fresh epoch read. `None` keeps the read fresh.
    async fn cache_token_before(&self, space: &str) -> Option<String> {
        if !self.epoch_cache.active() {
            return None;
        }
        if let Some(token) = self.epoch_cache.token(space) {
            return Some(token);
        }
        self.cache_token_now(space).await
    }

    /// A fresh epoch read for the cache. An absent, malformed or unreadable
    /// epoch is never evidence of stability; it keeps reads on the fresh path.
    async fn cache_token_now(&self, space: &str) -> Option<String> {
        crate::canonical_commit::CanonicalRepository::new(self.storage.clone())
            .observe_epoch(space)
            .await
            .ok()
            .flatten()
    }

    /// Record boundary: keep cached entries only for spaces whose epoch is
    /// still the one they are bound to.
    async fn confirm_cache_tokens(&self) {
        for space in self.epoch_cache.spaces() {
            let current = self.cache_token_now(&space).await;
            self.epoch_cache.confirm(&space, current.as_deref());
        }
    }

    /// Mark the start of candidate discovery before a read defers projection.
    /// Inside a fenced request all readers share this first observation, so
    /// intervening writes trigger revalidation even for rows scanned early.
    ///
    /// # Errors
    /// Returns storage or observation errors if the epoch cannot be recorded.
    pub async fn observe_snapshot_epoch(&self, space: &str) -> StorageResult<()> {
        // A later different value is not refused here: the final fence
        // compares the first observation and, when it moved, rechecks every
        // closure node and support answer this read relied on.
        self.observe_support_epoch(space).await.map(|_| ())
    }

    /// The space's canonical read epoch for a current-support lookup, with its
    /// first observation in this request kept for the final fence. Unlike a
    /// snapshot observation, a later different value is not an error here: the
    /// lookup proceeds and the final fence, which compares against the first
    /// observation, refuses the response.
    async fn observe_support_epoch(&self, space: &str) -> StorageResult<Option<String>> {
        let current = crate::canonical_commit::CanonicalRepository::new(self.storage.clone())
            .observe_epoch(space)
            .await?;
        self.observed_snapshot_epochs
            .lock()
            .map_err(|_| crate::StorageError::Conflict("Read snapshot fence unavailable".into()))?
            .entry(space.to_owned())
            .or_insert_with(|| current.clone());
        Ok(current)
    }

    /// Recheck observed publications immediately before returning assembled content.
    ///
    /// Heads, then source envelopes, then full source rows, each class in
    /// observation order; the rows of one space are read in batches.
    pub async fn verify_current(&self) -> StorageResult<()> {
        let observed = self
            .observed_heads
            .lock()
            .map_err(|_| {
                crate::StorageError::Conflict("Read publication fence unavailable".into())
            })?
            .clone();
        for (space, heads) in by_space(observed)? {
            let keys: Vec<String> = heads
                .iter()
                .map(|(id, _)| crate::source_publication::head_key(&space, id))
                .collect();
            let current = SourcePublicationRepository::new(self.storage.clone())
                .read_control_payloads_fresh(crate::source_publication::HEAD_TABLE, &space, &keys)
                .await?;
            for ((_, previous), current) in heads.iter().zip(current) {
                let current: Option<SourceHead> = current
                    .as_deref()
                    .map(crate::source_publication::decode_payload)
                    .transpose()?;
                if current != *previous {
                    return Err(crate::StorageError::Conflict(
                        "Source publication changed during read; retry".into(),
                    ));
                }
            }
        }
        let sources = by_space(
            self.observed_sources
                .lock()
                .map_err(|_| crate::StorageError::Conflict("Read source fence unavailable".into()))?
                .clone(),
        )?;
        let rows = by_space(
            self.observed_source_rows
                .lock()
                .map_err(|_| crate::StorageError::Conflict("Read source fence unavailable".into()))?
                .clone(),
        )?;
        // One read per observed source, shared by the envelope and row checks.
        let mut wanted: BTreeMap<&String, Vec<RecordId>> = BTreeMap::new();
        for (space, id) in sources
            .iter()
            .flat_map(|(space, entries)| entries.iter().map(move |(id, _)| (space, id)))
            .chain(
                rows.iter()
                    .flat_map(|(space, entries)| entries.iter().map(move |(id, _)| (space, id))),
            )
        {
            let ids = wanted.entry(space).or_default();
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
        let mut current = BTreeMap::new();
        for (space, ids) in wanted {
            let read = SourceRepository::new(self.storage.clone())
                .get_many_fresh(space, &ids)
                .await?;
            for (id, source) in ids.into_iter().zip(read) {
                current.insert((space.clone(), id), source);
            }
        }
        let mut current_source = |space: &String, id: &RecordId| {
            current
                .remove(&(space.clone(), id.clone()))
                .map_or(Ok(None), |source| source)
        };
        let mut row_sources = BTreeMap::new();
        for (space, entries) in &sources {
            for (id, base) in entries {
                let source = current_source(space, id)?;
                if source.as_ref().map(|source| &source.base) != Some(base) {
                    return Err(crate::StorageError::Conflict(
                        "Source envelope changed during read; retry".into(),
                    ));
                }
                row_sources.insert((space.clone(), id.clone()), source);
            }
        }
        for (space, entries) in &rows {
            for (id, previous) in entries {
                let source = match row_sources.remove(&(space.clone(), id.clone())) {
                    Some(source) => source,
                    None => current_source(space, id)?,
                };
                if source != *previous {
                    return Err(crate::StorageError::Conflict(
                        "Source changed during read; retry".into(),
                    ));
                }
            }
        }
        self.verify_unkeyed().await
    }

    /// The observation classes outside the epoch-bound watermark: definition
    /// decision inputs and snapshot epochs, always read fresh.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    async fn verify_unkeyed(&self) -> StorageResult<()> {
        let definitions = self
            .observed_definitions
            .lock()
            .map_err(|_| crate::StorageError::Conflict("Read definition fence unavailable".into()))?
            .clone();
        let canonical = crate::canonical_commit::CanonicalRepository::new(self.storage.clone());
        for definition in definitions.values() {
            if canonical
                .definition_decision_inputs(definition)
                .await?
                .is_none()
            {
                return Err(crate::StorageError::Conflict(
                    "Definition decision or original input changed during read; retry".into(),
                ));
            }
        }
        let epochs = self
            .observed_snapshot_epochs
            .lock()
            .map_err(|_| crate::StorageError::Conflict("Read snapshot fence unavailable".into()))?
            .clone();
        let mut moved = Vec::new();
        for (space, previous) in epochs {
            let current = canonical.observe_epoch(&space).await?;
            if current != previous {
                moved.push((space, current));
            }
        }
        if !moved.is_empty() {
            // Read before the recheck: a write during it moves the epoch
            // again, and the next check rechecks again.
            let spaces: Vec<String> = moved.iter().map(|(space, _)| space.clone()).collect();
            self.recheck_observations(&spaces).await?;
            let mut observed = self.observed_snapshot_epochs.lock().map_err(|_| {
                crate::StorageError::Conflict("Read snapshot fence unavailable".into())
            })?;
            for (space, current) in moved {
                observed.insert(space, current);
            }
        }
        Ok(())
    }

    /// Trailing check of a nested projection. Every outer projection still ends
    /// in a full [`Self::verify_current`] (its own tail or its batch owner's),
    /// so a nested tail may skip re-reading heads and source rows when every
    /// observed space still has the epochs of the last full verification
    /// whose bracket did not move: every covered write since would have
    /// rotated one of them. Definition inputs and snapshot epochs are always
    /// rechecked. Otherwise this is the full check, and it sets the watermark.
    async fn verify_nested(&self) -> StorageResult<()> {
        if !self.epoch_cache.active() {
            // Not inside a projection: nothing guarantees a later full fence.
            return self.verify_current().await;
        }
        let spaces = self.observed_spaces()?;
        let before = self.cache_epochs(&spaces).await;
        if before.is_some() && self.epoch_cache.watermark() == before {
            self.epoch_cache.count_nested(true);
            return self.verify_unkeyed().await;
        }
        self.epoch_cache.count_nested(false);
        let verified = self.verify_current().await;
        if verified.is_err() {
            self.epoch_cache.set_watermark(None);
            return verified;
        }
        let after = self.cache_epochs(&spaces).await;
        self.epoch_cache
            .set_watermark(if before == after { before } else { None });
        Ok(())
    }

    fn observed_spaces(&self) -> StorageResult<std::collections::BTreeSet<String>> {
        let unavailable =
            || crate::StorageError::Conflict("Read publication fence unavailable".into());
        let mut spaces = std::collections::BTreeSet::new();
        spaces.extend(
            self.observed_heads
                .lock()
                .map_err(|_| unavailable())?
                .keys()
                .map(|(space, _)| space.clone()),
        );
        spaces.extend(
            self.observed_sources
                .lock()
                .map_err(|_| unavailable())?
                .keys()
                .map(|(space, _)| space.clone()),
        );
        spaces.extend(
            self.observed_source_rows
                .lock()
                .map_err(|_| unavailable())?
                .keys()
                .map(|(space, _)| space.clone()),
        );
        Ok(spaces)
    }

    /// Fresh epochs of every space, or `None` if any is unusable.
    async fn cache_epochs(
        &self,
        spaces: &std::collections::BTreeSet<String>,
    ) -> Option<BTreeMap<String, String>> {
        let mut epochs = BTreeMap::new();
        for space in spaces {
            epochs.insert(space.clone(), self.cache_token_now(space).await?);
        }
        Some(epochs)
    }

    /// Project and authorize one record. A denied record discloses no content.
    ///
    /// Keep composed read futures on the heap: TruthSlot -> Event -> Assertion
    /// traversals otherwise retain several large debug construction frames at
    /// once. The non-inlined constructor returns before dependency polling;
    /// source, authorization and snapshot guards run in their original order.
    #[inline(never)]
    pub fn project<'a, T: CurrentRead + 'a>(
        &'a self,
        record: T,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<Option<T>>> + Send + 'a>>
    {
        self.project_with_tail(record, authorize, Tail::Full)
    }

    /// [`Self::project`] for a record nested inside another record's
    /// projection (its `retain_current`), whose enclosing projection ends in a
    /// full fence. Its own trailing check is [`Self::verify_nested`].
    #[inline(never)]
    pub(crate) fn project_nested<'a, T: CurrentRead + 'a>(
        &'a self,
        record: T,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<Option<T>>> + Send + 'a>>
    {
        self.project_with_tail(record, authorize, Tail::Nested)
    }

    /// Batch-internal [`Self::project`] for one top-level record of a closed
    /// batch: the same projection, with every record check, nested
    /// projection, evidence and definition check, but without the trailing
    /// recheck of everything observed so far (which made a batch quadratic in
    /// the sources it observed). The batch owner must call
    /// [`Self::verify_current`] on the same reader after every record of the
    /// batch and before any of its output is used; that check covers every
    /// observation the batch made. Nested projections keep their own trailing
    /// check.
    #[inline(never)]
    pub fn project_in_batch<'a, T: CurrentRead + 'a>(
        &'a self,
        record: T,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<Option<T>>> + Send + 'a>>
    {
        self.project_with_tail(record, authorize, Tail::Batch)
    }

    // A newly accepted revision changes the generation before publication.
    // A retained import receipt can then be genuine but no longer authorize
    // this row. Withhold the row, including a rewritten snapshot descendant.
    async fn current_import_receipt(
        &self,
        space: &str,
        commit: &str,
    ) -> StorageResult<Option<Arc<crate::read_pure_memo::ReceiptEntry>>> {
        optional_proof(
            crate::canonical_commit::CanonicalRepository::new(self.storage.clone())
                .receipt_read_only_memo(space, commit, self, &self.pure_memo)
                .await,
        )
    }

    async fn begin_projection<T: CurrentRead>(
        &self,
        record: &T,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<crate::read_epoch_cache::Projection>> {
        if record.read_base().deleted_at.is_some() || !authorize(record.read_base()) {
            return Ok(None);
        }
        self.observe_projected_row(record.read_base(), record);
        // Record boundary: cached heads and source rows are served only
        // inside a projection, under tokens reconfirmed here.
        let projection = crate::read_epoch_cache::EpochCache::enter(&self.epoch_cache);
        self.confirm_cache_tokens().await;
        // Verify the exact stored domain row before projection removes evidence
        // or rewrites text. A source head and a record ID alone cannot certify
        // a row that was changed outside the canonical transaction.
        if record.read_base().id.table() != TableName::Source
            && !self
                .matches_content_support(record.read_base(), record)
                .await?
        {
            return Ok(None);
        }
        if crate::canonical_commit::is_derived_graph_table(record.read_base().id.table())
            && record.read_base().id.table() != TableName::KnowledgeViewDefinition
            && !self.base_support(record.read_base(), authorize).await?
        {
            return Ok(None);
        }
        if crate::canonical_commit::is_derived_graph_table(record.read_base().id.table()) {
            for support in self
                .current_support(&record.read_base().space_id, &record.read_base().id)
                .await?
            {
                // A snapshot-graph record is read through its snapshot
                // closure, which authorizes and checks every dependency it
                // reaches (endpoints, subjects, participants, transitively)
                // and registers the canonical epoch the final fence
                // rechecks. A native rewrite retires the support to
                // `historical_origin`; the closure obligation stays.
                if let Some(history) = support
                    .historical_unknown
                    .as_ref()
                    .or(support.historical_origin.as_ref())
                {
                    let Some(receipt) = self
                        .current_import_receipt(&support.space_id, &history.commit_id)
                        .await?
                    else {
                        return Ok(None);
                    };
                    if let Some(publication) = receipt.receipt().publication_authority.as_ref() {
                        if let Some(manifest) =
                            SourcePublicationManifestRepository::new(self.storage.clone())
                                .get_memo(&support.space_id, publication, &self.pure_memo)
                                .await?
                        {
                            if manifest
                                .manifest()
                                .historical_adoption
                                .as_ref()
                                .is_some_and(|proof| proof.snapshot_graph.is_some())
                                && !self
                                    .snapshot_graph_evidence(record.read_base(), authorize)
                                    .await?
                            {
                                return Ok(None);
                            }
                        }
                    }
                }
            }
        }
        Ok(Some(projection))
    }

    /// A review needs the exact quotation admitted by assertion projection.
    /// Keep its observations on this input's own reader through the full fence.
    pub(crate) async fn project_review_evidence(
        &self,
        row: &Assertion,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<CurrentEvidence>> {
        let Some(_projection) = self.begin_projection(row, authorize).await? else {
            return Ok(None);
        };
        let evidence = self
            .evidence_nested(&row.base.space_id, &row.evidence, authorize)
            .await?;
        let retained = self
            .assertion_is_current(row, evidence.as_ref(), authorize)
            .await?;
        self.verify_current().await?;
        Ok(if retained { evidence } else { None })
    }

    fn project_with_tail<'a, T: CurrentRead + 'a>(
        &'a self,
        mut record: T,
        authorize: &'a ReadAuthorization<'a>,
        tail: Tail,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<Option<T>>> + Send + 'a>>
    {
        Box::pin(async move {
            let Some(_projection) = self.begin_projection(&record, authorize).await? else {
                return Ok(None);
            };
            let retained = record.retain_current(self, authorize).await?;
            match tail {
                Tail::Full => self.verify_current().await?,
                Tail::Nested => self.verify_nested().await?,
                Tail::Batch => {}
            }
            Ok(retained.then_some(record))
        })
    }

    /// Classify an endpoint refusal without logging row contents or identifiers.
    pub(crate) async fn identity_endpoint_refusal(
        &self,
        row: &Entity,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<&'static str> {
        if row.base.is_deleted() || !authorize(&row.base) {
            return Ok("authorization");
        }
        if !self.matches_content_support(&row.base, row).await? {
            return Ok("fingerprint");
        }
        if !self.base_support(&row.base, authorize).await? {
            return Ok("support");
        }
        Ok("snapshot_closure")
    }

    /// Check only the intrinsic fields of an explicitly delegated snapshot
    /// anchor. The caller omits all handles, aliases and identity keys. With
    /// no subjects or provenance links, handle evidence is the only outgoing
    /// entity reference. Ordinary entity reads still require the full graph.
    pub(crate) async fn identity_anchor_in_batch(
        &self,
        row: &Entity,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let base = &row.base;
        if !base.subjects.is_empty()
            || !base.provenance.sources.is_empty()
            || base.is_deleted()
            || !authorize(base)
        {
            return Ok(false);
        }
        self.observe_snapshot_epoch(&base.space_id).await?;
        self.observe_projected_row(base, row);
        let _projection = crate::read_epoch_cache::EpochCache::enter(&self.epoch_cache);
        self.confirm_cache_tokens().await;
        let support = self.current_support(&base.space_id, &base.id).await?;
        if !support_matches_record(base, row, &support)?
            || !self.base_support(base, authorize).await?
        {
            return Ok(false);
        }
        // Require the original snapshot membership as well as current row
        // support, including after a canonical edit of the anchor summary.
        for entry in support {
            let Some(origin) = entry
                .historical_unknown
                .as_ref()
                .or(entry.historical_origin.as_ref())
            else {
                continue;
            };
            let receipt = self
                .current_import_receipt(&base.space_id, &origin.commit_id)
                .await?;
            let Some(publication) = receipt
                .as_deref()
                .and_then(|r| r.receipt().publication_authority.as_ref())
            else {
                continue;
            };
            let Some(manifest) = SourcePublicationManifestRepository::new(self.storage.clone())
                .get_memo(&base.space_id, publication, &self.pure_memo)
                .await?
            else {
                continue;
            };
            manifest.validate()?;
            if manifest
                .manifest()
                .historical_adoption
                .as_ref()
                .and_then(|proof| proof.snapshot_graph.as_ref())
                .is_some_and(|graph| graph.original_rows_sha256.contains_key(&base.id))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Filter a candidate page, preserving ranking among eligible records.
    pub async fn filter<T: CurrentRead>(
        &self,
        records: Vec<T>,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Vec<T>> {
        let mut result = Vec::with_capacity(records.len());
        for record in records {
            if let Some(record) = self.project(record, authorize).await? {
                result.push(record);
            }
        }
        self.verify_current().await?;
        Ok(result)
    }

    async fn matches_content_support<T: Serialize + Sync>(
        &self,
        base: &BaseFields,
        record: &T,
    ) -> StorageResult<bool> {
        let support = self.current_support(&base.space_id, &base.id).await?;
        support_matches_record(base, record, &support)
    }

    /// Current source visibility, including the fence before physical cleanup.
    pub async fn source(
        &self,
        source: &Source,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        if source.base.deleted_at.is_some() || !authorize(&source.base) {
            return Ok(false);
        }
        {
            let mut observed = self.observed_sources.lock().map_err(|_| {
                crate::StorageError::Conflict("Read source fence unavailable".into())
            })?;
            let key = (source.base.space_id.clone(), source.base.id.to_string());
            if let Some(previous) = observed.get(&key) {
                if previous != &source.base {
                    return Err(crate::StorageError::Conflict(
                        "Source envelope changed during read; retry".into(),
                    ));
                }
            } else {
                observed.insert(key, source.base.clone());
            }
        }
        let head = self.head(&source.base.space_id, &source.base.id).await?;
        Ok(head.is_none_or(|head| head.lifecycle == SourceVisibility::Active))
    }

    /// Read the current parent and enforce source publication on raw documents.
    pub async fn document(
        &self,
        doc: &Doc,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        if doc.base.deleted_at.is_some()
            || !authorize(&doc.base)
            || !self.matches_content_support(&doc.base, doc).await?
        {
            return Ok(false);
        }
        let Some(link) = &doc.source else {
            return self.base_support(&doc.base, authorize).await;
        };
        let Some(source) = self.source_row(&doc.base.space_id, link.id()).await? else {
            return Ok(false);
        };
        if !self.source(&source, authorize).await? {
            return Ok(false);
        }
        let Some(head) = self.head(&doc.base.space_id, &source.base.id).await? else {
            // Existing source-first input has no preview head. Its live Source
            // and document remain authoritative; never invent a generation.
            return Ok(true);
        };
        if head.published_revision.is_none() {
            return Ok(false);
        }
        // Completion requires this exact document mapping in both directions.
        // Resolve its only possible revision by ID instead of reading every
        // revision of the document. revision() still proves the reverse link,
        // accepted source, text hash and full completion.
        let space = &doc.base.space_id;
        let Some(mapping) = SourcePublicationManifestRepository::new(self.storage.clone())
            .source_revision_for_document(space, &doc.base.id)
            .await?
        else {
            return Ok(false);
        };
        if mapping.space_id != *space
            || mapping.doc_id != doc.base.id
            || mapping.doc_revision_id.table() != TableName::DocRevision
            || mapping.publication.source_id != source.base.id
            || Some(&mapping.publication.revision_id) != head.published_revision.as_ref()
        {
            return Ok(false);
        }
        let Some(revision) = DocRevisionRepository::new(self.storage.clone())
            .get(space, &mapping.doc_revision_id)
            .await?
        else {
            return Ok(false);
        };
        Ok(revision.base.id == mapping.doc_revision_id
            && revision.doc.id() == &doc.base.id
            && self
                .revision(&revision, authorize)
                .await?
                .is_some_and(|(published_doc, _)| published_doc == *doc))
    }

    /// Exact immutable revision eligibility, independent of pending doc renders.
    pub async fn revision(
        &self,
        revision: &DocRevision,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<(Doc, Option<Source>)>> {
        let space = &revision.base.space_id;
        // A stored label that does not digest the bytes refuses on every path
        // except a mapped historical publication whose proof says so (below).
        let label_matches = hash_matches(&revision.text, &revision.text_hash);
        if revision.base.deleted_at.is_some()
            || !authorize(&revision.base)
            || !self
                .matches_content_support(&revision.base, revision)
                .await?
        {
            return Ok(None);
        }
        let Some(doc) = (match self
            .household_rows(space)
            .and_then(|rows| rows.docs.get(revision.doc.id()))
        {
            Some(row) => Some(row.clone()),
            None => {
                DocRepository::new(self.storage.clone())
                    .get(space, revision.doc.id())
                    .await?
            }
        }) else {
            return Ok(None);
        };
        if doc.base.deleted_at.is_some()
            || !authorize(&doc.base)
            || !self.matches_content_support(&doc.base, &doc).await?
        {
            return Ok(None);
        }
        let Some(link) = &doc.source else {
            // Retained source-less documents use their explicit current render.
            return Ok((label_matches
                && revision.status == RevisionStatus::Active
                && revision.text == doc.text)
                .then_some((doc, None)));
        };
        let Some(source) = self.source_row(space, link.id()).await? else {
            return Ok(None);
        };
        if !self.source(&source, authorize).await? {
            return Ok(None);
        }
        if let Some(head) = self.head(space, &source.base.id).await? {
            let mapped = SourcePublicationManifestRepository::new(self.storage.clone())
                .source_revision_for_document_revision(space, &revision.base.id)
                .await?;
            let Some(mapping) = mapped.filter(|mapping| {
                mapping.space_id == *space
                    && mapping.doc_id == doc.base.id
                    && mapping.doc_revision_id == revision.base.id
                    && mapping.publication.source_id == source.base.id
                    && Some(&mapping.publication.revision_id) == head.published_revision.as_ref()
            }) else {
                return Ok(None);
            };
            let Some(published) = head.published_revision else {
                return Ok(None);
            };
            let Some(accepted) = SourcePublicationRepository::new(self.storage.clone())
                .revision(space, &source.base.id, &published)
                .await?
            else {
                return Ok(None);
            };
            if !authorize(&accepted.source.base) {
                return Ok(None);
            }
            if !label_matches && !self.historical_label_excused(&mapping, revision).await? {
                return Ok(None);
            }
            if !SourcePublicationManifestRepository::new(self.storage.clone())
                .completed_document_revision_with_memo(
                    &mapping,
                    &doc,
                    revision,
                    &accepted,
                    &self.pure_memo,
                )
                .await?
            {
                return Ok(None);
            }
        } else if !label_matches
            || revision.status != RevisionStatus::Active
            || revision.text != doc.text
        {
            return Ok(None);
        }
        Ok(Some((doc, Some(source))))
    }

    /// Whether the mapped publication's historical proof excuses this
    /// revision's stored `text_hash` label (see [`label_excused_by_proof`]).
    /// The completion check that follows still binds the exact rows.
    async fn historical_label_excused(
        &self,
        mapping: &crate::source_publication_manifest::SourceDocumentMapping,
        revision: &DocRevision,
    ) -> StorageResult<bool> {
        let Some(entry) = SourcePublicationManifestRepository::new(self.storage.clone())
            .get_memo(&mapping.space_id, &mapping.publication, &self.pure_memo)
            .await?
        else {
            return Ok(false);
        };
        let proof = entry
            .manifest()
            .historical_adoption
            .as_ref()
            .and_then(|adoption| adoption.documents.get(&mapping.doc_id));
        Ok(label_excused_by_proof(proof, revision))
    }

    /// Whether `revision` is published by a historical adoption: its mapped
    /// publication's manifest carries an adoption proof. Imported-evidence
    /// allowances apply only there.
    async fn historical_revision(&self, revision: &DocRevision) -> StorageResult<bool> {
        let space = &revision.base.space_id;
        let manifests = SourcePublicationManifestRepository::new(self.storage.clone());
        let Some(mapping) = manifests
            .source_revision_for_document_revision(space, &revision.base.id)
            .await?
        else {
            return Ok(false);
        };
        if mapping.doc_revision_id != revision.base.id || mapping.space_id != *space {
            return Ok(false);
        }
        Ok(manifests
            .get_memo(space, &mapping.publication, &self.pure_memo)
            .await?
            .is_some_and(|entry| entry.manifest().historical_adoption.is_some()))
    }

    /// An empty span (`start == end`) of an imported, non-snapshot record:
    /// it quotes nothing, so it is bounded exactly like `0..0` evidence
    /// ([`Self::empty_span_evidence`]: the current cited revision and a live
    /// cited node of it), and its authority is the record's current
    /// historical support from the adoption that published that revision,
    /// the same membership the nonempty imported path requires.
    pub(crate) async fn historical_group_empty_span(
        &self,
        assertion: &Assertion,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let (space, span) = (&assertion.base.space_id, &assertion.evidence);
        if span.start != span.end || !assertion.base.provenance.sources.is_empty() {
            return Ok(false);
        }
        if !self.empty_span_evidence(assertion, authorize).await? {
            return Ok(false);
        }
        let Some(revision) = DocRevisionRepository::new(self.storage.clone())
            .get(space, span.revision.id())
            .await?
        else {
            return Ok(false);
        };
        if !self.historical_revision(&revision).await? {
            return Ok(false);
        }
        let Some((_, Some(source))) = self.revision(&revision, authorize).await? else {
            return Ok(false);
        };
        for entry in self.current_support(space, &assertion.base.id).await? {
            if entry.source_id == source.base.id
                && entry.historical_unknown.is_some()
                && self.historical_support_is_current(&entry).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Validate exact nonempty UTF-8 bytes, digest, node and all current parents.
    pub async fn evidence(
        &self,
        space: &str,
        span: &EvidenceSpan,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<CurrentEvidence>> {
        self.evidence_with_tail(space, span, authorize, Tail::Full)
            .await
    }

    /// [`Self::evidence`] inside a record projection, whose enclosing
    /// projection ends in a full fence: its trailing check is
    /// [`Self::verify_nested`].
    pub(crate) async fn evidence_nested(
        &self,
        space: &str,
        span: &EvidenceSpan,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<Option<CurrentEvidence>> {
        self.evidence_with_tail(space, span, authorize, Tail::Nested)
            .await
    }

    /// Evidence admission for an empty (0..0) span, shared by the direct and
    /// the snapshot-closure assertion paths. The span quotes nothing, yet what
    /// was derived from a cited revision stays bounded by it: the current
    /// revision and its document pass exactly the nonempty-evidence checks
    /// ([`Self::revision`]), and a cited node must be live, of that revision,
    /// authorized and supported. A cited revision that does not exist refuses:
    /// absence cannot tell a placeholder from a removed real revision, so it
    /// certifies nothing. Denied, missing or ineligible evidence refuses, and
    /// no fallback re-admits it.
    pub(crate) async fn empty_span_evidence(
        &self,
        assertion: &Assertion,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        #[cfg(test)]
        EMPTY_SPAN_CHECKS.with(|checks| checks.set(checks.get() + 1));
        let (space, span) = (&assertion.base.space_id, &assertion.evidence);
        // A deleted row is still a citation and is refused by revision().
        let Some(revision) = DocRevisionRepository::new(self.storage.clone())
            .get_including_deleted(space, span.revision.id())
            .await?
        else {
            return Ok(false);
        };
        if self.revision(&revision, authorize).await?.is_none() {
            return Ok(false);
        }
        let Some(link) = &span.node else {
            return Ok(true);
        };
        let Some(node) = DocNodeRepository::new(self.storage.clone())
            .get_including_deleted(space, link.id())
            .await?
        else {
            return Ok(false);
        };
        Ok(node.base.deleted_at.is_none()
            && node.revision.id() == &revision.base.id
            && authorize(&node.base)
            && self.matches_content_support(&node.base, &node).await?)
    }

    async fn evidence_with_tail(
        &self,
        space: &str,
        span: &EvidenceSpan,
        authorize: &ReadAuthorization<'_>,
        tail: Tail,
    ) -> StorageResult<Option<CurrentEvidence>> {
        if span.start >= span.end {
            return Ok(None);
        }
        let Some(revision) = (match self
            .household_rows(space)
            .and_then(|rows| rows.revisions.get(span.revision.id()))
        {
            Some(row) => Some(row.clone()),
            None => {
                DocRevisionRepository::new(self.storage.clone())
                    .get(space, span.revision.id())
                    .await?
            }
        }) else {
            return Ok(None);
        };
        let Some((doc, source)) = self.revision(&revision, authorize).await? else {
            return Ok(None);
        };
        let exact = revision
            .text
            .get(span.start as usize..span.end as usize)
            .filter(|text| !text.trim().is_empty());
        let located = match exact {
            Some(quote) if hash_matches(quote, &span.quote_hash) => Some((span.start, span.end)),
            // Imported evidence may carry the legacy writer's quote hash or
            // character offsets. Either is accepted only on a historical
            // publication and only when it recomputes over these exact bytes.
            _ if self.historical_revision(&revision).await? => {
                legacy_quote_location(&revision.text, span)
            }
            _ => None,
        };
        let Some((start, end)) = located else {
            return Ok(None);
        };
        let quote = revision.text[start as usize..end as usize].to_owned();
        let located_span = EvidenceSpan {
            start,
            end,
            ..span.clone()
        };
        let span = &located_span;
        let node = if let Some(link) = &span.node {
            let Some(node) = DocNodeRepository::new(self.storage.clone())
                .get(space, link.id())
                .await?
            else {
                return Ok(None);
            };
            if node.base.deleted_at.is_some()
                || !authorize(&node.base)
                || !self.matches_content_support(&node.base, &node).await?
                || !evidence_within_accepted_window(&self.storage, space, &revision, &node, span)
                    .await?
            {
                return Ok(None);
            }
            let mut node = node;
            node.text = revision
                .text
                .get(node.span.start as usize..node.span.end as usize)
                .map(str::to_owned);
            Some(node)
        } else {
            None
        };
        match tail {
            Tail::Nested => self.verify_nested().await?,
            Tail::Full | Tail::Batch => self.verify_current().await?,
        }
        Ok(Some(CurrentEvidence {
            revision,
            doc,
            source,
            node,
            quote,
        }))
    }

    /// Envelope prerequisite; this alone does not certify semantic row content.
    ///
    /// Intrinsic/independent records survive source replacement and erasure
    /// after canonical reconciliation removes any obsolete enrichment.
    /// Source-derived records require an eligible ledger entry or verified
    /// pre-preview lineage; missing publication is never silently treated as
    /// independent authority.
    #[inline(never)]
    pub fn base_support<'a>(
        &'a self,
        base: &'a BaseFields,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            if base.deleted_at.is_some() || !authorize(base) {
                return Ok(false);
            }
            let support = self.current_support(&base.space_id, &base.id).await?;
            // Structural filtering must not erase authorization dependencies on
            // intermediate retired sources which contributed original graph bytes.
            let originals = self
                .projection_support(&base.space_id, &base.id, None)
                .await?;
            for original in &originals {
                if original.historical_unknown.is_some()
                    && self
                        .head(&base.space_id, &original.source_id)
                        .await?
                        .is_some_and(|head| head.lifecycle == SourceVisibility::Retracted)
                    && !self
                        .historical_regrouped_support(original, &originals, Some(authorize))
                        .await?
                {
                    return Ok(false);
                }
            }
            // Aggregate semantic fields cannot be reconstructed from record-level
            // support alone. Until authoritative reconciliation removes a retired
            // provenance edge, preserve no possibly enriched historical payload.
            for id in &base.provenance.sources {
                if id.table() != TableName::Source {
                    return Ok(false);
                }
                let Some(source) = self.source_row(&base.space_id, id).await? else {
                    return Ok(false);
                };
                if !self.source(&source, authorize).await? {
                    if source.base.deleted_at.is_some() || !authorize(&source.base) {
                        return Ok(false);
                    }
                    let original = self.original_support(&base.space_id, &base.id).await?;
                    let mut replaced = false;
                    for entry in original.iter().filter(|entry| entry.source_id == *id) {
                        if self
                            .historical_regrouped_support(entry, &original, Some(authorize))
                            .await?
                        {
                            replaced = true;
                            break;
                        }
                    }
                    if !replaced {
                        return Ok(false);
                    }
                    continue;
                }
                if let Some(head) = self.head(&base.space_id, id).await? {
                    if !support.iter().any(|entry| {
                        entry.source_id == *id
                            && Some(entry.source_revision.as_str())
                                == head.published_revision.as_deref()
                    }) {
                        return Ok(false);
                    }
                }
            }
            if !support.is_empty() {
                for entry in support {
                    if entry.historical_unknown.is_some()
                        && !self.historical_support_is_current(&entry).await?
                    {
                        return Ok(false);
                    }
                    let Some(source) = self.source_row(&base.space_id, &entry.source_id).await?
                    else {
                        return Ok(false);
                    };
                    if !self.source(&source, authorize).await? {
                        return Ok(false);
                    }
                    let Some(head) = self.head(&base.space_id, &entry.source_id).await? else {
                        return Ok(false);
                    };
                    if head.published_revision.as_deref() != Some(entry.source_revision.as_str()) {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
            if base.provenance.sources.is_empty() {
                return Ok(base.provenance.extractor.is_none()
                    && base.provenance.work_run_id.is_none()
                    && base.provenance.chain.is_empty());
            }
            self.legacy_source_support(base, authorize).await
        })
    }

    async fn legacy_source_support(
        &self,
        base: &BaseFields,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        // Prior source-first rows have no manifest/ledger. Require live
        // same-space sources, and refuse a preview source whose exact support
        // generation was not recorded.
        for id in &base.provenance.sources {
            if id.table() != TableName::Source {
                return Ok(false);
            }
            let Some(source) = self.source_row(&base.space_id, id).await? else {
                continue;
            };
            if self.source(&source, authorize).await?
                && self.head(&base.space_id, id).await?.is_none()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Warm one bounded window of raw support rows for an assertion search.
    /// On a busy index or invalid batch the normal individual checks decide
    /// each record. Native storage already has a direct support lookup.
    pub async fn prefetch_assertion_support<T: CurrentRead>(&self, records: &[T]) {
        if self.storage.embedded_store().is_some()
            || REQUEST_READER.try_with(|_| ()).is_err()
            || records.len() < 2
        {
            return;
        }
        let space = &records[0].read_base().space_id;
        let mut ids = std::collections::BTreeSet::new();
        let mut revisions = std::collections::BTreeSet::new();
        for row in records.iter().take(32) {
            let Some(span) = row.assertion_evidence() else {
                return;
            };
            if row.read_base().space_id != *space {
                return;
            }
            ids.insert(row.read_base().id.clone());
            ids.insert(span.revision.id().clone());
            revisions.insert(span.revision.id().clone());
            if let Some(node) = &span.node {
                ids.insert(node.id().clone());
            }
        }
        let Ok(Some(epoch)) = self.observe_support_epoch(space).await else {
            return;
        };
        self.prefetch_review_controls(space, &revisions).await;
        let ids: Vec<_> = ids.into_iter().collect();
        if let Ok(rows) = SourcePublicationRepository::new(self.storage.clone())
            .household_support(space, &ids)
            .await
        {
            self.support_memo
                .seed_originals(self.storage.incarnation_id(), space, &epoch, rows);
        }
    }

    /// Follow the bounded window's revision bindings to the raw rows needed
    /// by both the evidence check and its independent review proof. A mapping
    /// is only a read hint. Neither a verdict nor a source head is prefetched.
    async fn prefetch_review_controls(
        &self,
        space: &str,
        revisions: &std::collections::BTreeSet<RecordId>,
    ) {
        use crate::source_publication as source;
        use crate::source_publication_manifest as manifest;
        use crate::source_revision_decisions::{history_key, latest_key};

        let keys: Vec<_> = revisions
            .iter()
            .map(|id| manifest::mapping_key(space, id))
            .collect();
        let Some(rows) =
            prefetch_payloads(&self.storage, manifest::REVISION_TABLE, space, &keys).await
        else {
            return;
        };
        let mut documents = Vec::new();
        let mut publications = Vec::new();
        let mut decisions = Vec::new();
        let mut operations = Vec::new();
        for (id, raw) in revisions.iter().zip(rows) {
            let Some(payload) = raw else { continue };
            let Ok(mapping) = source::decode_payload::<manifest::SourceDocumentMapping>(&payload)
            else {
                continue;
            };
            let p = &mapping.publication;
            if mapping.space_id != space
                || mapping.doc_revision_id != *id
                || id.table() != TableName::DocRevision
                || mapping.doc_id.table() != TableName::Doc
                || p.source_id.table() != TableName::Source
            {
                continue;
            }
            documents.push(manifest::mapping_key(space, &mapping.doc_id));
            publications.push(manifest::manifest_key(space, p));
            decisions.push(source::revision_key(space, &p.source_id, &p.revision_id));
            decisions.push(latest_key(space, &p.source_id, &p.revision_id));
            decisions.push(history_key(space, &p.source_id, &p.operation_id));
            operations.push(p.operation_id.clone());
        }
        // Keep reads sequential: docs and assertions may share the same store.
        for (table, keys) in [
            (manifest::DOCUMENT_TABLE, documents),
            (manifest::MANIFEST_TABLE, publications.clone()),
            (manifest::COMPLETION_TABLE, publications),
            (source::REVISION_TABLE, decisions),
            (source::OPERATION_TABLE, operations),
        ] {
            prefetch_control_rows(&self.storage, table, space, &keys).await;
        }
    }

    async fn projection_support(
        &self,
        space: &str,
        id: &RecordId,
        observed: Option<&str>,
    ) -> StorageResult<Vec<SourceEffectSupport>> {
        if let Some((epoch, rows)) =
            self.support_memo
                .original(self.storage.incarnation_id(), space, id)
        {
            let unchanged = match observed {
                Some(token) => token == epoch,
                None => self.observe_support_epoch(space).await?.as_deref() == Some(&epoch),
            };
            if unchanged {
                return Ok(rows);
            }
        }
        self.original_support(space, id).await
    }

    /// Retained historical evidence may be superseded only by an actual current
    /// historical certificate for this same source and physical graph record.
    /// Ordinary stale supports and missing/corrupt history still refuse reads.
    ///
    /// Answered once per record and request (see [`crate::read_support_memo`]).
    #[inline(never)]
    fn current_support<'a>(
        &'a self,
        space: &'a str,
        record: &'a elephant_types::RecordId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = StorageResult<Vec<SourceEffectSupport>>> + Send + 'a>,
    > {
        Box::pin(async move {
            crate::identity_review::household::changes::record(record);
            // An empty set has no structural filtering or source observations.
            // The batch validated its index nonce, and Household::verify
            // rejects any intervening change to this space's canonical epoch.
            if self
                .household_rows(space)
                .and_then(|rows| rows.supports.get(record))
                .is_some_and(Vec::is_empty)
            {
                return Ok(Vec::new());
            }
            if REQUEST_READER.try_with(|_| ()).is_err() {
                // Outside a fenced request: counted, never retained, and no
                // epoch read.
                let answer = self
                    .support_memo
                    .current(
                        self.storage.incarnation_id(),
                        space,
                        record,
                        None,
                        self.compute_current_support(space, record, None),
                    )
                    .await?;
                self.observe_support_answer(space, record, &answer);
                return Ok(answer);
            }
            // Read before the lookup: a write during the computation leaves
            // the answer bound to the older epoch, so it is never reused, and
            // the request's final fence refuses publication once the epoch has
            // moved past its first observation, whether this answer is reused
            // or computed, empty or not.
            let epoch = self.observe_support_epoch(space).await?;
            support_epoch_test_hook().await;
            let answer = self
                .support_memo
                .current(
                    self.storage.incarnation_id(),
                    space,
                    record,
                    epoch.clone(),
                    self.compute_current_support(space, record, epoch.as_deref()),
                )
                .await?;
            self.observe_support_answer(space, record, &answer);
            Ok(answer)
        })
    }

    #[inline(never)]
    fn compute_current_support<'a>(
        &'a self,
        space: &'a str,
        record: &'a elephant_types::RecordId,
        epoch: Option<&'a str>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = StorageResult<Vec<SourceEffectSupport>>> + Send + 'a>,
    > {
        Box::pin(async move {
            let all = match epoch {
                Some(token) => self.projection_support(space, record, Some(token)).await?,
                None => self.original_support(space, record).await?,
            };
            self.prefetch_historical_controls(&all).await;
            let mut current = Vec::new();
            for entry in &all {
                let head = self.head(space, &entry.source_id).await?;
                let retired = entry.historical_unknown.is_some()
                    && head.as_ref().is_some_and(|head| {
                        head.published_revision
                            .as_deref()
                            .is_some_and(|revision| revision != entry.source_revision)
                    });
                if !retired {
                    if self.historical_regrouped_support(entry, &all, None).await? {
                        continue;
                    }
                    current.push(entry.clone());
                    continue;
                }
                let replacement = all.iter().find(|candidate| {
                    candidate.source_id == entry.source_id
                        && candidate.record_id == entry.record_id
                        && candidate.historical_unknown.is_some()
                        && head
                            .as_ref()
                            .and_then(|head| head.published_revision.as_deref())
                            == Some(candidate.source_revision.as_str())
                });
                let Some(replacement) = replacement else {
                    return Err(crate::StorageError::DataIntegrityError(
                        RECORD_INTEGRITY_VERDICTS[0].into(),
                    ));
                };
                if !self.historical_support_is_current(replacement).await?
                    || !self.historical_support_receipt_is_retained(entry).await?
                {
                    return Err(crate::StorageError::DataIntegrityError(
                        RECORD_INTEGRITY_VERDICTS[1].into(),
                    ));
                }
            }
            if !all.is_empty() && current.is_empty() {
                return Err(crate::StorageError::DataIntegrityError(
                    RECORD_INTEGRITY_VERDICTS[2].into(),
                ));
            }
            Ok(current)
        })
    }

    /// The commit receipts of `supports`' historical provenance, and the
    /// manifests those receipts name, read into the request's control cache in
    /// two batched reads per space: every later proof of these supports reads
    /// them from there. Reads nothing outside a fenced request.
    async fn prefetch_historical_controls(&self, supports: &[SourceEffectSupport]) {
        if REQUEST_CONTROL_CACHE.try_with(|_| ()).is_err() {
            return;
        }
        let mut receipts: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for support in supports {
            if let Some(history) = &support.historical_unknown {
                receipts.entry(&support.space_id).or_default().push(
                    crate::source_publication::stable_key(&[&support.space_id, &history.commit_id]),
                );
            }
        }
        for (space, rows) in receipts {
            prefetch_control_rows(&self.storage, "source_commit_receipt", space, &rows).await;
            let mut manifests = Vec::new();
            for row in &rows {
                let Ok(Some(payload)) = SourcePublicationRepository::new(self.storage.clone())
                    .read_control_payload("source_commit_receipt", row, space)
                    .await
                else {
                    continue;
                };
                let Ok(entry) =
                    self.pure_memo
                        .receipt(self.storage.incarnation_id(), space, row, payload)
                else {
                    continue;
                };
                if let Some(publication) = &entry.receipt().publication_authority {
                    manifests.push(crate::source_publication_manifest::manifest_key(
                        space,
                        publication,
                    ));
                }
            }
            prefetch_control_rows(
                &self.storage,
                "source_publication_manifest",
                space,
                &manifests,
            )
            .await;
        }
    }

    async fn historical_support_receipt_is_retained(
        &self,
        support: &SourceEffectSupport,
    ) -> StorageResult<bool> {
        let Some(history) = &support.historical_unknown else {
            return Ok(false);
        };
        if support.independent
            || support.last_commit_id.as_deref() != Some(history.commit_id.as_str())
        {
            return Ok(false);
        }
        let row = crate::source_publication::stable_key(&[&support.space_id, &history.commit_id]);
        let Some(receipt) = SourcePublicationRepository::new(self.storage.clone())
            .read_control_payload("source_commit_receipt", &row, &support.space_id)
            .await?
            .map(|payload| {
                self.pure_memo.receipt(
                    self.storage.incarnation_id(),
                    &support.space_id,
                    &row,
                    payload,
                )
            })
            .transpose()?
        else {
            return Ok(false);
        };
        let receipt = receipt.receipt();
        let Some(publication) = &receipt.publication_authority else {
            return Ok(false);
        };
        let publication_revision_matches = publication.revision_id == support.source_revision;
        if receipt.space_id != support.space_id
            || receipt.commit_id != history.commit_id
            || publication.source_id != support.source_id
            || !publication_revision_matches
        {
            return Ok(false);
        }
        let Some(entry) = SourcePublicationManifestRepository::new(self.storage.clone())
            .get_memo(&support.space_id, publication, &self.pure_memo)
            .await?
        else {
            return Ok(false);
        };
        entry.validate()?;
        let manifest = entry.manifest();
        let Some(proof) = &manifest.historical_adoption else {
            return Ok(false);
        };
        Ok(proof.commit_id(manifest) == history.commit_id
            && proof.snapshot_sha256 == history.snapshot_sha256
            && proof.plan_id == history.plan_id
            && proof.graph_fingerprints.get(&support.record_id)
                == Some(&support.record_fingerprint)
            && receipt.historical_import.as_ref() == Some(&entry.provenance()?))
    }

    async fn historical_support_is_current(
        &self,
        support: &SourceEffectSupport,
    ) -> StorageResult<bool> {
        let Some(history) = &support.historical_unknown else {
            return Ok(true);
        };
        if support.independent
            || support.last_commit_id.as_deref() != Some(history.commit_id.as_str())
        {
            return Ok(false);
        }
        let Some(head) = self.head(&support.space_id, &support.source_id).await? else {
            return Ok(false);
        };
        if head.published_revision.as_deref() != Some(support.source_revision.as_str()) {
            return Ok(false);
        }
        let publication = elephant_types::publication::PublicationFence {
            source_id: support.source_id.clone(),
            generation: head.generation,
            revision_id: support.source_revision.clone(),
            operation_id: head.operation_id,
        };
        let Some(entry) = SourcePublicationManifestRepository::new(self.storage.clone())
            .get_memo(&support.space_id, &publication, &self.pure_memo)
            .await?
        else {
            return Ok(false);
        };
        entry.validate()?;
        let manifest = entry.manifest();
        let Some(proof) = &manifest.historical_adoption else {
            return Ok(false);
        };
        if proof.snapshot_sha256 != history.snapshot_sha256
            || proof.plan_id != history.plan_id
            || proof.commit_id(manifest) != history.commit_id
            || proof.graph_fingerprints.get(&support.record_id) != Some(&support.record_fingerprint)
        {
            return Ok(false);
        }
        let Some(receipt) = self
            .current_import_receipt(&support.space_id, &history.commit_id)
            .await?
        else {
            return Ok(false);
        };
        let receipt = receipt.receipt();
        Ok(receipt.publication_authority.as_ref() == Some(&publication)
            && receipt.historical_import.as_ref() == Some(&entry.provenance()?))
    }

    async fn retain_evidence(
        &self,
        space: &str,
        evidence: &mut Vec<elephant_types::records::rel::EvidenceRef>,
        snapshot_certified: bool,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<()> {
        let mut current = Vec::new();
        for link in evidence.drain(..) {
            let Some(assertion) = AssertionRepository::new(self.storage.clone())
                .get(space, link.assertion.id())
                .await?
            else {
                continue;
            };
            if assertion.evidence != link.span
                || self.project_nested(assertion, authorize).await?.is_none()
            {
                continue;
            }
            if (snapshot_certified && link.span.start == 0 && link.span.end == 0)
                || self
                    .evidence_nested(space, &link.span, authorize)
                    .await?
                    .is_some()
            {
                // A snapshot-certified root may retain an ungrounded reference
                // only after its exact linked assertion passed authorization.
                // The public evidence endpoint still returns no empty quote.
                current.push(link);
            }
        }
        *evidence = current;
        Ok(())
    }
}

/// A ledger entry binds the entire domain row. `independent` records the
/// existence of baseline authority; it cannot certify different/enriched bytes.
#[expect(
    clippy::suspicious_operation_groupings,
    reason = "The support ledger record_id binds BaseFields.id; both space and the complete record fingerprint must still match."
)]
fn support_matches_record<T: Serialize>(
    base: &BaseFields,
    record: &T,
    support: &[SourceEffectSupport],
) -> StorageResult<bool> {
    if support.is_empty() {
        return Ok(true);
    } // Eligibility still requires lineage below.
    let fingerprint = source_support_fingerprint(record)?;
    Ok(support.iter().all(|entry| {
        entry.space_id == base.space_id
            && entry.record_id == base.id
            && entry.record_fingerprint == fingerprint
    }))
}

/// Check a physical node or its exact persisted coalesced extraction window.
///
/// This is a range check, not authorization or a semantic content certificate.
/// Callers still validate the quote digest, full row proof and source envelope.
pub async fn evidence_within_accepted_window(
    storage: &StorageClient,
    space: &str,
    revision: &DocRevision,
    node: &DocNode,
    span: &EvidenceSpan,
) -> StorageResult<bool> {
    Ok(
        evidence_window_refusal(storage, space, revision, node, span)
            .await?
            .is_none(),
    )
}

/// Which step of [`evidence_within_accepted_window`] refused a span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceWindowRefusal {
    /// The span, node or revision does not address this exact revision text.
    InexactSpan,
    /// The span lies outside its node.
    OutsideNode,
    /// The revision's publication mapping names another space, doc or revision.
    MappingMismatch,
    /// The source has no publication head.
    HeadMissing,
    /// The source is no longer active (retracted, erasing or erased).
    SourceNotActive,
    /// The source's published revision is no longer this publication's.
    PublishedRevisionMoved,
    /// The publication manifest does not hold this mapping.
    ManifestMismatch,
    /// The publication has no completion.
    CompletionMissing,
    /// The completion is not this manifest's.
    CompletionMismatch,
    /// The historical import proof or receipt does not match.
    HistoricalProofMismatch,
    /// An imported span lies inside no live node of the revision.
    OutsideLiveNode,
    /// The span lies outside the sealed range of its node's extraction bundle.
    OutsideBundleRange,
}

/// The step of [`evidence_within_accepted_window`] that refuses `span`, or
/// `None` when the span is accepted.
///
/// # Errors
/// Returns storage failures.
pub async fn evidence_window_refusal(
    storage: &StorageClient,
    space: &str,
    revision: &DocRevision,
    node: &DocNode,
    span: &EvidenceSpan,
) -> StorageResult<Option<EvidenceWindowRefusal>> {
    if !evidence_has_exact_physical_span(space, revision, node, span) {
        return Ok(Some(EvidenceWindowRefusal::InexactSpan));
    }
    let outside_node = |within: bool| (!within).then_some(EvidenceWindowRefusal::OutsideNode);
    let within_node = node.span.start <= span.start && span.end <= node.span.end;
    let repository = SourcePublicationManifestRepository::new(storage.clone());
    let Some(mapping) = repository
        .source_revision_for_document_revision(space, &revision.base.id)
        .await?
    else {
        return Ok(outside_node(within_node));
    };
    if mapping.space_id != space
        || mapping.doc_id != *revision.doc.id()
        || mapping.doc_revision_id != revision.base.id
    {
        return Ok(Some(EvidenceWindowRefusal::MappingMismatch));
    }
    let Some(head) = SourcePublicationRepository::new(storage.clone())
        .head(space, &mapping.publication.source_id)
        .await?
    else {
        return Ok(Some(EvidenceWindowRefusal::HeadMissing));
    };
    if head.lifecycle != SourceVisibility::Active {
        return Ok(Some(EvidenceWindowRefusal::SourceNotActive));
    }
    if head.published_revision.as_deref() != Some(mapping.publication.revision_id.as_str()) {
        return Ok(Some(EvidenceWindowRefusal::PublishedRevisionMoved));
    }
    let Some(manifest) = repository.get(space, &mapping.publication).await? else {
        return Ok(outside_node(within_node));
    };
    if manifest.space_id != space
        || manifest.publication != mapping.publication
        || !manifest.documents.contains(&mapping)
    {
        return Ok(Some(EvidenceWindowRefusal::ManifestMismatch));
    }
    // Published windows belong to the current completed manifest, never a
    // historical expectation set replaced by an explicit configuration replan.
    let Some(completion) = repository.completion(space, &mapping.publication).await? else {
        return Ok(Some(EvidenceWindowRefusal::CompletionMissing));
    };
    if completion.space_id != space
        || completion.publication != mapping.publication
        || completion.manifest_digest != manifest.digest()?
    {
        return Ok(Some(EvidenceWindowRefusal::CompletionMismatch));
    }
    if let Some(proof) = &manifest.historical_adoption {
        manifest.validate()?;
        let Some(receipt) = SourcePublicationRepository::new(storage.clone())
            .read_control::<crate::canonical_commit::CanonicalCommitReceipt>(
                "source_commit_receipt",
                &crate::source_publication::stable_key(&[space, &completion.commit_id]),
                space,
            )
            .await?
        else {
            return Ok(Some(EvidenceWindowRefusal::HistoricalProofMismatch));
        };
        // An imported evidence node is a locator, not the authority: legacy
        // writers linked the extraction anchor, not the containing node. The
        // quote is bound by its hash to these revision bytes; the span must
        // still lie inside some live node of this exact revision.
        let accepted = completion.commit_id == proof.commit_id(&manifest)
            && receipt.commit_id == completion.commit_id
            && receipt.publication_authority.as_ref() == Some(&mapping.publication)
            && receipt.historical_import.as_ref()
                == Some(
                    &crate::historical_adoption::HistoricalCommitProvenance::for_manifest(
                        &manifest,
                    )?,
                )
            && proof.node_matches(&mapping, node)?;
        if !accepted {
            return Ok(Some(EvidenceWindowRefusal::HistoricalProofMismatch));
        }
        return Ok((!(within_node
            || span_within_live_node(storage, space, revision, span).await?))
            .then_some(EvidenceWindowRefusal::OutsideLiveNode));
    }
    drop(repository);
    let selected = manifest
        .bundles
        .iter()
        .filter(|bundle| bundle.node_id == node.base.id && bundle.revision_id == revision.base.id)
        .collect::<Vec<_>>();
    // Retrieval-only rendered nodes have no extraction bundle and retain their
    // physical bounds. An extraction anchor uses only its sealed selected range.
    if selected.is_empty() {
        return Ok(outside_node(within_node));
    }
    let within_bundle = selected.into_iter().any(|bundle| {
        accepted_bundle_contains(bundle, &revision.base.id, &node.base.id, span)
            && revision
                .text
                .get(bundle.span_start as usize..bundle.span_end as usize)
                .is_some()
    });
    Ok((!within_bundle).then_some(EvidenceWindowRefusal::OutsideBundleRange))
}

/// Whether `span` lies inside some live node of exactly this revision whose
/// own range addresses the revision text.
async fn span_within_live_node(
    storage: &StorageClient,
    space: &str,
    revision: &DocRevision,
    span: &EvidenceSpan,
) -> StorageResult<bool> {
    Ok(DocNodeRepository::new(storage.clone())
        .find_by_revision(&revision.base.id)
        .await?
        .iter()
        .any(|node| {
            node.base.space_id == space
                && node.base.deleted_at.is_none()
                && node.revision.id() == &revision.base.id
                && node.span.start < node.span.end
                && node.span.start <= span.start
                && span.end <= node.span.end
                && revision
                    .text
                    .get(node.span.start as usize..node.span.end as usize)
                    .is_some()
        }))
}

fn evidence_has_exact_physical_span(
    space: &str,
    revision: &DocRevision,
    node: &DocNode,
    span: &EvidenceSpan,
) -> bool {
    !(revision.base.space_id != space
        || node.base.space_id != space
        || node.revision.id() != &revision.base.id
        || span.revision.id() != &revision.base.id
        || span.node.as_ref().map(elephant_types::Link::id) != Some(&node.base.id)
        || span.start >= span.end
        || node.span.start >= node.span.end
        || revision
            .text
            .get(span.start as usize..span.end as usize)
            .is_none()
        || revision
            .text
            .get(node.span.start as usize..node.span.end as usize)
            .is_none())
}

fn accepted_bundle_contains(
    bundle: &crate::source_publication_manifest::ExpectedSourceBundle,
    revision_id: &elephant_types::RecordId,
    anchor_id: &elephant_types::RecordId,
    span: &EvidenceSpan,
) -> bool {
    // A persisted manifest stores `node_ids` sorted by id (`normalize`), so
    // the anchor is a member, not necessarily the first entry.
    bundle.revision_id == *revision_id
        && bundle.node_id == *anchor_id
        && bundle.node_ids.contains(anchor_id)
        && span.revision.id() == revision_id
        && span.node.as_ref().map(elephant_types::Link::id) == Some(anchor_id)
        && bundle.span_start < bundle.span_end
        && span.start < span.end
        && bundle.span_start <= span.start
        && span.end <= bundle.span_end
}

/// Exact SHA-256 encodings already used by renderers and evidence producers.
#[must_use]
pub fn hash_matches(text: &str, expected: &str) -> bool {
    let expected = expected.strip_prefix("sha256:").unwrap_or(expected);
    expected.len() == 64
        && expected.eq_ignore_ascii_case(&hex::encode(Sha256::digest(text.as_bytes())))
}

/// Byte range of imported evidence whose stored quote hash or offsets use the
/// legacy writer's forms: its quote hash
/// ([`crate::historical_quote_conversion::legacy_quote_hash`]) over the byte
/// range, or either hash over the range read as character offsets. Every
/// form must recompute over the exact revision bytes; nothing is guessed.
fn legacy_quote_location(text: &str, span: &EvidenceSpan) -> Option<(u32, u32)> {
    let matches = |quote: &str| {
        !quote.trim().is_empty()
            && (hash_matches(quote, &span.quote_hash)
                || crate::historical_quote_conversion::legacy_quote_hash(quote) == span.quote_hash)
    };
    if text
        .get(span.start as usize..span.end as usize)
        .is_some_and(matches)
    {
        return Some((span.start, span.end));
    }
    let mut boundaries = text
        .char_indices()
        .map(|(index, _)| index)
        .chain(std::iter::once(text.len()));
    let start = boundaries.nth(span.start as usize)?;
    let end = if span.end == span.start {
        start
    } else {
        boundaries.nth((span.end - span.start - 1) as usize)?
    };
    let quote = text.get(start..end)?;
    if !matches(quote) {
        return None;
    }
    Some((u32::try_from(start).ok()?, u32::try_from(end).ok()?))
}

/// A historical adoption may publish an original revision whose stored
/// `text_hash` label does not digest its bytes
/// ([`crate::historical_adoption::HistoricalRevisionSelection::stored_hash_differs`]).
/// Only that recorded decision excuses the label, and only while the bytes are
/// still the ones the proof certified.
fn label_excused_by_proof(
    proof: Option<&crate::historical_adoption::HistoricalDocumentProof>,
    revision: &DocRevision,
) -> bool {
    proof.is_some_and(|proof| {
        proof
            .revision_selection
            .as_ref()
            .is_some_and(|selection| selection.stored_hash_differs)
            && hex::encode(Sha256::digest(revision.text.as_bytes())) == proof.original_text_sha256
    })
}

macro_rules! intrinsic_record {
    ($($record:ty),* $(,)?) => {$(
        #[async_trait]
        impl CurrentRead for $record {
            fn read_base(&self) -> &BaseFields { &self.base }
            async fn retain_current(&mut self, reader: &ReadEligibility, authorize: &ReadAuthorization<'_>) -> StorageResult<bool> {
                reader.base_support(&self.base, authorize).await
            }
        }
    )*};
}
intrinsic_record!(Entity, elephant_types::records::SystemEvent);

#[async_trait]
impl CurrentRead for Source {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        if !reader.source(self, authorize).await? {
            return Ok(false);
        }
        if let Some(head) = reader.head(&self.base.space_id, &self.base.id).await? {
            let Some(revision) = &head.published_revision else {
                return Ok(false);
            };
            let Some(published) = SourcePublicationRepository::new(reader.storage.clone())
                .revision(&self.base.space_id, &self.base.id, revision)
                .await?
            else {
                return Ok(false);
            };
            if !authorize(&published.source.base) {
                return Ok(false);
            }
            let Some(projected) = SourcePublicationManifestRepository::new(reader.storage.clone())
                .project_published_source(&head, &published)
                .await?
            else {
                return Ok(false);
            };
            *self = projected;
        }
        Ok(true)
    }
}
#[async_trait]
impl CurrentRead for Doc {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        reader.document(self, authorize).await
    }
}
#[async_trait]
impl CurrentRead for DocRevision {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        Ok(reader.revision(self, authorize).await?.is_some())
    }
}
#[async_trait]
impl CurrentRead for DocNode {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let Some(revision) = DocRevisionRepository::new(reader.storage.clone())
            .get(&self.base.space_id, self.revision.id())
            .await?
        else {
            return Ok(false);
        };
        if reader.revision(&revision, authorize).await?.is_none()
            || self.span.start >= self.span.end
        {
            return Ok(false);
        }
        let Some(text) = revision
            .text
            .get(self.span.start as usize..self.span.end as usize)
        else {
            return Ok(false);
        };
        if self.text.is_some() && self.role != elephant_types::records::doc_node::NodeRole::Summary
        {
            self.text = Some(text.to_owned());
        }
        // Generated summaries remain explicitly typed summaries; provenance
        // evidence always returns the underlying immutable passage instead.
        Ok(true)
    }
}
#[cfg(test)]
thread_local! {
    /// Empty-span evidence checks run on this thread (projection cost guard).
    pub(crate) static EMPTY_SPAN_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// No extractor, work run or chain: intrinsic manual authority.
const fn manual_authority(base: &BaseFields) -> bool {
    base.provenance.extractor.is_none()
        && base.provenance.work_run_id.is_none()
        && base.provenance.chain.is_empty()
}

#[async_trait]
impl CurrentRead for Assertion {
    fn assertion_evidence(&self) -> Option<&EvidenceSpan> {
        Some(&self.evidence)
    }
    fn likely_lapsed(&self) -> bool {
        self.currentness.as_ref().is_some_and(|a| {
            a.state == Some(elephant_types::records::assertion::Currentness::LikelyLapsed)
        })
    }
    fn exclude_from_current_discovery(&self) -> bool {
        self.likely_lapsed()
            || self
                .currentness
                .as_ref()
                .is_some_and(|assessment| assessment.state.is_none())
    }
    async fn project_action_state(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<()> {
        self.project_for_view(reader, authorize, true).await?;
        Ok(())
    }
    async fn project_for_view(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
        include_lapsed: bool,
    ) -> StorageResult<bool> {
        self.currentness = None;
        let space = &self.base.space_id;
        reader.observe_snapshot_epoch(space).await?;
        let Some(review) =
            Box::pin(reader.observed_review(space, &self.base.id, authorize)).await?
        else {
            return Ok(true);
        };
        reader.observe_snapshot_epoch(space).await?;
        let occurrence = crate::assertion_review::occurrence_target(self)
            || review.assessment.statement_class
                == Some(elephant_types::publication::StatementClass::DatedOccurrence);
        self.currentness = Some(Box::new(review.assessment));
        if occurrence {
            // Disagreement and older single-pass decisions remain inspectable
            // without suppressing a listing that its event still exposes.
            return Ok(include_lapsed || review.changed_start.is_none());
        }
        Ok(include_lapsed || !self.exclude_from_current_discovery())
    }
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let evidence = reader
            .evidence_nested(&self.base.space_id, &self.evidence, authorize)
            .await?;
        reader
            .assertion_is_current(self, evidence.as_ref(), authorize)
            .await
    }
}

impl ReadEligibility {
    async fn assertion_is_current(
        &self,
        row: &Assertion,
        evidence: Option<&CurrentEvidence>,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        let Some(evidence) = evidence else {
            // Manual source-less assertions retain separate intrinsic authority;
            // an empty placeholder never produces a grounded evidence quote.
            // Empty-span evidence admission is conjunctive with either authority:
            // checked here for manual authority, and by the snapshot closure's
            // own verification of this root otherwise (memoized per request).
            if !(row.evidence.start == row.evidence.end && row.base.provenance.sources.is_empty()) {
                return Ok(false);
            }
            let zero = row.evidence.start == 0;
            if zero
                && (if manual_authority(&row.base) {
                    self.empty_span_evidence(row, authorize).await?
                } else {
                    self.snapshot_graph_evidence(&row.base, authorize).await?
                })
            {
                return Ok(true);
            }
            // An imported record's empty span (at any offset) may instead rest
            // on its current historical document-group support.
            return self.historical_group_empty_span(row, authorize).await;
        };
        if let Some(source) = &evidence.source {
            let sources: std::collections::BTreeSet<_> =
                row.base.provenance.sources.iter().collect();
            if sources != std::collections::BTreeSet::from([&source.base.id]) {
                // A snapshot root may cite an independently adopted document.
                // The original assertion stays source-less: its own import
                // authority and exact current document evidence are conjunctive.
                if sources.is_empty() && self.snapshot_graph_evidence(&row.base, authorize).await? {
                    return Ok(true);
                }
                // Imported source-less evidence retains its original provenance.
                // Exact membership comes from the actual historical commit,
                // never from a fabricated source edge on the assertion itself.
                let support = self
                    .current_support(&row.base.space_id, &row.base.id)
                    .await?;
                let mut certified = false;
                for entry in support.iter().filter(|entry| {
                    entry.source_id == source.base.id && entry.historical_unknown.is_some()
                }) {
                    if !self.historical_support_is_current(entry).await? {
                        continue;
                    }
                    let Some(head) = self.head(&entry.space_id, &entry.source_id).await? else {
                        continue;
                    };
                    let publication = elephant_types::publication::PublicationFence {
                        source_id: entry.source_id.clone(),
                        generation: head.generation,
                        revision_id: entry.source_revision.clone(),
                        operation_id: head.operation_id,
                    };
                    let Some(manifest) =
                        SourcePublicationManifestRepository::new(self.storage.clone())
                            .get_memo(&entry.space_id, &publication, &self.pure_memo)
                            .await?
                    else {
                        continue;
                    };
                    let Some(proof) = manifest.manifest().historical_adoption.as_ref() else {
                        continue;
                    };
                    // Original source rows are retained intact. The grouped
                    // identity is a declared association, not a rewrite of
                    // assertion provenance or a union of security envelopes.
                    certified |= sources
                        .iter()
                        .all(|id| proof.original_sources.contains_key(*id));
                }
                if !certified {
                    return Ok(false);
                }
            }
            if let Some(head) = self.head(&row.base.space_id, &source.base.id).await? {
                let support = self
                    .current_support(&row.base.space_id, &row.base.id)
                    .await?;
                if !support.iter().any(|entry| {
                    entry.source_id == source.base.id
                        && Some(entry.source_revision.as_str())
                            == head.published_revision.as_deref()
                }) {
                    return Ok(false);
                }
            }
        } else if !row.base.provenance.sources.is_empty() {
            return Ok(false);
        }
        Ok(true)
    }
}
macro_rules! claim_record {
    ($($record:ty),* $(,)?) => {$(
        #[async_trait]
        impl CurrentRead for $record {
            fn read_base(&self) -> &BaseFields { &self.base }
            async fn retain_current(&mut self, reader: &ReadEligibility, authorize: &ReadAuthorization<'_>) -> StorageResult<bool> {
                let original_len = self.evidence.len();
                let snapshot_certified = self.evidence.iter().any(|link| link.span.start == 0 && link.span.end == 0)
                    && reader.snapshot_graph_evidence(&self.base, authorize).await?;
                reader.retain_evidence(&self.base.space_id, &mut self.evidence, snapshot_certified, authorize).await?;
                if self.evidence.len() != original_len { return Ok(false); }
                if !self.evidence.is_empty() { return Ok(true); }
                reader.base_support(&self.base, authorize).await
            }
        }
    )*};
}
claim_record!(Rel, Attribute);

#[async_trait]
impl CurrentRead for Event {
    async fn project_action_state(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<()> {
        Box::pin(reader.project_action_dispositions(self, authorize)).await
    }
    async fn project_for_view(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
        include_lapsed: bool,
    ) -> StorageResult<bool> {
        self.project_for_read(reader, authorize, include_lapsed.into())
            .await
    }

    async fn project_for_read(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
        view: ReadView,
    ) -> StorageResult<bool> {
        if let Some(metadata) = self.metadata.as_object_mut() {
            metadata.remove("recall_occurrence_role");
        }
        self.project_action_state(reader, authorize).await?;
        let Some(start) = self.time_start else {
            return Ok(true);
        };
        if view == ReadView::History || self.assertion_refs.is_empty() {
            return Ok(true);
        }
        // A reader outside a fenced request must not reuse a stale nomination.
        let candidates = reader.cancellations.clone().unwrap_or_default();
        let mut has_notice = false;
        for link in &self.assertion_refs {
            let review = Box::pin(crate::assertion_review::visible_review(
                &reader.storage,
                &self.base.space_id,
                link.id(),
                authorize,
            ))
            .await?;
            if review.and_then(|review| review.changed_start) == Some(start) {
                continue;
            }
            if !Box::pin(candidates.verified_notice(
                &reader.storage,
                &self.base.space_id,
                link.id(),
                start,
                authorize,
            ))
            .await?
            {
                // Independent support keeps the event discoverable without a role.
                reader.observe_snapshot_epoch(&self.base.space_id).await?;
                return Ok(true);
            }
            has_notice = true;
        }
        reader.observe_snapshot_epoch(&self.base.space_id).await?;
        // All surviving support is cancellation evidence. If none survived,
        // the entire listing lapsed and belongs only in history.
        if !has_notice || view == ReadView::Upcoming {
            return Ok(false);
        }
        if !self.metadata.is_object() {
            let original = self.metadata.take();
            self.metadata = serde_json::json!({"recall_original_metadata": original});
        }
        self.metadata["recall_occurrence_role"] = serde_json::json!("cancellation_evidence");
        Ok(true)
    }
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        // A user-provided metadata field cannot impersonate the verified
        // adapter projection, including callers that do not request it.
        if let Some(metadata) = self.metadata.as_object_mut() {
            metadata.remove("recall_action_dispositions");
            metadata.remove("recall_occurrence_role");
        }
        let assertion_count = self.assertion_refs.len();
        let source_count = self.source_refs.len();
        let mut assertions = Vec::new();
        for link in &self.assertion_refs {
            if let Some(assertion) = AssertionRepository::new(reader.storage.clone())
                .get(&self.base.space_id, link.id())
                .await?
            {
                if reader.project_nested(assertion, authorize).await?.is_some() {
                    assertions.push(link.clone());
                }
            }
        }
        self.assertion_refs = assertions;
        let mut sources = Vec::new();
        for link in &self.source_refs {
            if let Some(source) = reader.source_row(&self.base.space_id, link.id()).await? {
                if reader.source(&source, authorize).await? {
                    sources.push(link.clone());
                }
            }
        }
        self.source_refs = sources;
        if self.assertion_refs.len() != assertion_count || self.source_refs.len() != source_count {
            return Ok(false);
        }
        if !self.assertion_refs.is_empty() {
            return Ok(true);
        }
        reader.base_support(&self.base, authorize).await
    }
}

/// Descriptive compiler inputs never grant evidence or record authority.
fn wiki_descriptor(dependency: &elephant_types::records::KnowledgeDependency) -> bool {
    if dependency.record_type == "selector_trigger" {
        // Membership invalidation markers describe a selector, never a record
        // or an evidence snapshot. Accept only the compiler's exact grammar.
        return dependency.role == "potential_membership_change"
            && dependency.observed_updated_at.is_none()
            && matches!(
                dependency.record_id.as_str(),
                "trigger:table:entity" | "trigger:table:attribute" | "trigger:table:rel"
            );
    }
    let (prefix, allowed) = match dependency.record_type.as_str() {
        "model" => ("model:", ["article_writer", "article_verifier"]),
        "prompt" => (
            "prompt:",
            ["article_writer_prompt", "article_verifier_prompt"],
        ),
        _ => return false,
    };
    // Editorial deduplication joins roles when writer and verifier share a
    // model or prompt version. Every component must remain explicitly known.
    dependency
        .role
        .split('+')
        .all(|role| allowed.contains(&role))
        && dependency.observed_updated_at.is_none()
        && dependency
            .record_id
            .strip_prefix(prefix)
            .is_some_and(|value| {
                !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
            })
}

/// A typed graph dependency has implicit subjects (entity self, relationship
/// endpoints) that are part of its domain authorization view.
///
/// Apply that view
/// only to the exact captured root; supporting parents keep their own envelope.
pub(crate) async fn project_wiki_input<T: CurrentRead + elephant_types::records::HasSecurity>(
    reader: &ReadEligibility,
    record: T,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<Option<T>> {
    let original = record.read_base().clone();
    let mut effective = original.clone();
    effective.subjects = record.subjects();
    effective.subjects_state = record.subjects_state();
    let root_allowed = authorize(&effective);
    reader
        .project(record, &|base| {
            if base.id == original.id && base.space_id == original.space_id {
                *base == original && root_allowed
            } else {
                authorize(base)
            }
        })
        .await
}

fn wiki_path_allows(path: &[elephant_types::RecordId], id: &elephant_types::RecordId) -> bool {
    path.len() < 32 && !path.contains(id)
}

fn wiki_source_dependency_matches(
    observed: Option<chrono::DateTime<chrono::Utc>>,
    stored: &Source,
    published: &Source,
) -> bool {
    if observed == Some(published.base.updated_at) {
        return true;
    }
    let mut semantic = stored.clone();
    semantic.base.updated_at = published.base.updated_at;
    semantic.lifecycle_status = published.lifecycle_status;
    semantic.current_ingest_mode = published.current_ingest_mode;
    semantic
        .latest_ingest_decision
        .clone_from(&published.latest_ingest_decision);
    semantic == *published && observed.is_none_or(|time| time == stored.base.updated_at)
}

fn wiki_citation_dependency(
    citation: &elephant_types::records::KnowledgeCitation,
    id: &elephant_types::RecordId,
    captured: &[elephant_types::records::KnowledgeDependency],
) -> elephant_types::records::KnowledgeDependency {
    // A Source citation addresses the same captured published snapshot as its
    // explicit dependency. Losing that observation would compare the live
    // source's normalized metadata or pending input with the accepted snapshot.
    // Without one unambiguous captured timestamp, retain the unbound check.
    let observed_updated_at = if id.table() == TableName::Source {
        let mut matching = captured.iter().filter(|dependency| {
            dependency.record_id == citation.record_id && dependency.record_type == "source"
        });
        matching.next().and_then(|first| {
            first.observed_updated_at.filter(|time| {
                matching.all(|dependency| dependency.observed_updated_at == Some(*time))
            })
        })
    } else {
        None
    };
    elephant_types::records::KnowledgeDependency {
        record_id: citation.record_id.clone(),
        record_type: id.table().as_str().to_owned(),
        role: "citation".into(),
        observed_updated_at,
    }
}

// Each typed equality check occupies its own poll frame rather than duplicating
// all record/projection temporaries inside the complete revision traversal.
async fn wiki_typed_dependency_is_current<T>(
    reader: &ReadEligibility,
    dependency: &elephant_types::records::KnowledgeDependency,
    record: T,
    authorize: &ReadAuthorization<'_>,
) -> StorageResult<bool>
where
    T: CurrentRead + elephant_types::records::HasSecurity + PartialEq,
{
    if dependency
        .observed_updated_at
        .is_some_and(|observed| observed != record.read_base().updated_at)
        || Box::pin(project_wiki_input(reader, record.clone(), authorize))
            .await?
            .is_none_or(|current| current != record)
    {
        return Ok(false);
    }
    Ok(true)
}

#[async_trait]
impl CurrentRead for elephant_types::records::KnowledgeViewRevision {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    #[allow(
        clippy::too_many_lines,
        reason = "The bounded visited-set traversal keeps each revision dependency, authorization and current-source check in one response fence."
    )]
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        use std::str::FromStr;
        let mut pending = vec![(self.clone(), vec![self.base.id.clone()])];
        let mut visited = std::collections::BTreeSet::new();
        let mut remaining = 2048_usize;
        while let Some((revision, path)) = pending.pop() {
            if revision.base.space_id != self.base.space_id
                || revision.base.deleted_at.is_some()
                || !authorize(&revision.base)
                || !Box::pin(reader.matches_content_support(&revision.base, &revision)).await?
            {
                return Ok(false);
            }
            if !visited.insert(revision.base.id.clone()) {
                continue;
            }
            // Prose is inseparable from its local citations. Do not remove a
            // citation and leave the claim-bearing prose behind.
            for citation in &revision.citations {
                if let Some(span) = &citation.evidence_span {
                    let Some(evidence) =
                        Box::pin(reader.evidence_nested(&revision.base.space_id, span, authorize))
                            .await?
                    else {
                        return Ok(false);
                    };
                    if citation.source_id.as_ref().is_some_and(|source_id| {
                        evidence
                            .source
                            .as_ref()
                            .map(|source| source.base.id.to_string())
                            .as_ref()
                            != Some(source_id)
                    }) {
                        return Ok(false);
                    }
                    if let Some(id) = &citation.assertion_id {
                        let Ok(id) = elephant_types::RecordId::from_str(id) else {
                            return Ok(false);
                        };
                        let Some(assertion) = Box::pin(
                            AssertionRepository::new(reader.storage.clone())
                                .get(&revision.base.space_id, &id),
                        )
                        .await?
                        else {
                            return Ok(false);
                        };
                        if assertion.evidence != *span
                            || Box::pin(project_wiki_input(reader, assertion, authorize))
                                .await?
                                .is_none()
                        {
                            return Ok(false);
                        }
                    }
                }
            }
            let mut dependencies = revision.dependencies.clone();
            // Record-only citations also carry semantic input; descriptive model
            // receipts must never substitute for a referenced graph record.
            for citation in &revision.citations {
                let Ok(id) = elephant_types::RecordId::from_str(&citation.record_id) else {
                    return Ok(false);
                };
                dependencies.push(wiki_citation_dependency(
                    citation,
                    &id,
                    &revision.dependencies,
                ));
            }
            for dependency in &dependencies {
                remaining = match remaining.checked_sub(1) {
                    Some(value) => value,
                    None => return Ok(false),
                };
                if wiki_descriptor(dependency) {
                    continue;
                }
                let Ok(id) = elephant_types::RecordId::from_str(&dependency.record_id) else {
                    return Ok(false);
                };
                if dependency.record_type != id.table().as_str() {
                    return Ok(false);
                }
                macro_rules! validate {
                    ($repo:ident) => {{
                        let Some(record) = Box::pin(
                            crate::$repo::new(reader.storage.clone())
                                .get(&revision.base.space_id, &id),
                        )
                        .await?
                        else {
                            return Ok(false);
                        };
                        if !Box::pin(wiki_typed_dependency_is_current(
                            reader, dependency, record, authorize,
                        ))
                        .await?
                        {
                            return Ok(false);
                        }
                    }};
                }
                match id.table() {
                    TableName::Source => {
                        let Some(record) =
                            Box::pin(reader.source_row(&revision.base.space_id, &id)).await?
                        else {
                            return Ok(false);
                        };
                        let Some(published) =
                            Box::pin(reader.project_nested(record.clone(), authorize)).await?
                        else {
                            return Ok(false);
                        };
                        if !wiki_source_dependency_matches(
                            dependency.observed_updated_at,
                            &record,
                            &published,
                        ) {
                            return Ok(false);
                        }
                    }
                    TableName::Doc => validate!(DocRepository),
                    TableName::DocRevision => validate!(DocRevisionRepository),
                    TableName::DocNode => {
                        let Some(record) = Box::pin(
                            crate::DocNodeRepository::new(reader.storage.clone())
                                .get(&revision.base.space_id, &id),
                        )
                        .await?
                        else {
                            return Ok(false);
                        };
                        if dependency
                            .observed_updated_at
                            .is_some_and(|time| time != record.base.updated_at)
                            || Box::pin(reader.project_nested(record, authorize))
                                .await?
                                .is_none()
                        {
                            return Ok(false);
                        }
                        // Safe text adornment comes from the verified immutable
                        // revision; project already checked the stored row proof.
                    }
                    TableName::Entity => validate!(EntityRepository),
                    TableName::Assertion => validate!(AssertionRepository),
                    TableName::Rel => validate!(RelRepository),
                    TableName::Attribute => validate!(AttributeRepository),
                    TableName::Event => validate!(EventRepository),
                    TableName::TruthSlot => validate!(TruthSlotRepository),
                    TableName::Freshness => validate!(FreshnessRepository),
                    TableName::SourceWatch => validate!(SourceWatchRepository),
                    TableName::SourceWatchCheck => {
                        let Some(record) = Box::pin(
                            crate::SourceWatchRepository::new(reader.storage.clone())
                                .get_check(&revision.base.space_id, &id),
                        )
                        .await?
                        else {
                            return Ok(false);
                        };
                        if dependency
                            .observed_updated_at
                            .is_some_and(|observed| observed != record.base.updated_at)
                            || Box::pin(reader.project_nested(record, authorize))
                                .await?
                                .is_none()
                        {
                            return Ok(false);
                        }
                    }
                    TableName::KnowledgeViewDefinition => {
                        validate!(KnowledgeViewDefinitionRepository);
                    }
                    TableName::KnowledgeView | TableName::KnowledgeViewRevision => {
                        let repository =
                            crate::KnowledgeViewRepository::new(reader.storage.clone());
                        let nested = if id.table() == TableName::KnowledgeView {
                            let Some(view) =
                                Box::pin(repository.get_view(&revision.base.space_id, &id)).await?
                            else {
                                return Ok(false);
                            };
                            if view.base.deleted_at.is_some()
                                || !authorize(&view.base)
                                || !Box::pin(reader.matches_content_support(&view.base, &view))
                                    .await?
                                || dependency
                                    .observed_updated_at
                                    .is_some_and(|time| time != view.base.updated_at)
                            {
                                return Ok(false);
                            }
                            let Some(nested) =
                                Box::pin(repository.get_current_revision(&view)).await?
                            else {
                                return Ok(false);
                            };
                            if nested.view_id != view.base.id.to_string() {
                                return Ok(false);
                            }
                            nested
                        } else {
                            let Some(nested) =
                                Box::pin(repository.get_revision(&revision.base.space_id, &id))
                                    .await?
                            else {
                                return Ok(false);
                            };
                            if dependency
                                .observed_updated_at
                                .is_some_and(|time| time != nested.base.updated_at)
                            {
                                return Ok(false);
                            }
                            nested
                        };
                        if !wiki_path_allows(&path, &nested.base.id) {
                            return Ok(false);
                        }
                        let mut nested_path = path.clone();
                        nested_path.push(nested.base.id.clone());
                        drop(repository);
                        pending.push((nested, nested_path));
                    }
                    _ => return Ok(false),
                }
            }
        }
        Ok(true)
    }
}

#[async_trait]
impl CurrentRead for elephant_types::records::TruthSlot {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        use std::str::FromStr;
        let old_len = self.current_values.len();
        let snapshot_certified = self
            .current_values
            .iter()
            .flat_map(|value| &value.evidence)
            .any(|link| link.span.start == 0 && link.span.end == 0)
            && reader
                .snapshot_graph_evidence(&self.base, authorize)
                .await?;
        let mut evidence_changed = false;
        let mut current = Vec::new();
        for mut value in self.current_values.drain(..) {
            let Ok(id) = elephant_types::RecordId::from_str(&value.claim_id) else {
                continue;
            };
            macro_rules! current_claim {
                ($repo:ident) => {
                    match crate::$repo::new(reader.storage.clone())
                        .get(&self.base.space_id, &id)
                        .await?
                    {
                        Some(claim) => reader.project_nested(claim, authorize).await?.is_some(),
                        None => false,
                    }
                };
            }
            let eligible = match id.table() {
                TableName::Rel => current_claim!(RelRepository),
                TableName::Attribute => current_claim!(AttributeRepository),
                TableName::Event => current_claim!(EventRepository),
                _ => false,
            };
            if eligible {
                let before = value.evidence.len();
                reader
                    .retain_evidence(
                        &self.base.space_id,
                        &mut value.evidence,
                        snapshot_certified,
                        authorize,
                    )
                    .await?;
                evidence_changed |= before != value.evidence.len();
                current.push(value);
            }
        }
        if current.len() != old_len || evidence_changed {
            // The old rationale may quote a withdrawn alternative.
            self.rationale = None;
            self.conflict_group = None;
            self.stale = true;
            self.stale_reason = Some("Source support changed".into());
        }
        self.current_values = current;
        Ok(!self.current_values.is_empty())
    }
}

macro_rules! watched_source_record {
    ($($record:ty),* $(,)?) => {$(
        #[async_trait]
        impl CurrentRead for $record {
            fn read_base(&self) -> &BaseFields { &self.base }
            async fn retain_current(&mut self, reader: &ReadEligibility, authorize: &ReadAuthorization<'_>) -> StorageResult<bool> {
                let Some(source) = reader.source_row(&self.base.space_id,self.source.id()).await? else {return Ok(false);};
                reader.source(&source,authorize).await
            }
        }
    )*};
}
watched_source_record!(
    elephant_types::records::SourceWatch,
    elephant_types::records::SourceWatchCheck
);

#[async_trait]
impl CurrentRead for elephant_types::records::Freshness {
    fn read_base(&self) -> &BaseFields {
        &self.base
    }
    async fn retain_current(
        &mut self,
        reader: &ReadEligibility,
        authorize: &ReadAuthorization<'_>,
    ) -> StorageResult<bool> {
        use std::str::FromStr;
        let Ok(id) = elephant_types::RecordId::from_str(&self.target) else {
            return Ok(false);
        };
        macro_rules! target {
            ($repo:ident) => {{
                let Some(record) = crate::$repo::new(reader.storage.clone())
                    .get(&self.base.space_id, &id)
                    .await?
                else {
                    return Ok(false);
                };
                let Some(current) = reader.project_nested(record.clone(), authorize).await? else {
                    return Ok(false);
                };
                if current != record {
                    self.rationale = None;
                }
                true
            }};
        }
        Ok(match id.table() {
            TableName::Entity => target!(EntityRepository),
            TableName::Rel => target!(RelRepository),
            TableName::Attribute => target!(AttributeRepository),
            TableName::Event => target!(EventRepository),
            TableName::Assertion => target!(AssertionRepository),
            _ => false,
        })
    }
}

#[cfg(test)]
#[path = "read_eligibility_label_tests.rs"]
mod label_tests;
#[cfg(test)]
#[path = "read_eligibility_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "historical_support_read_tests.rs"]
mod historical_support_tests;

#[cfg(test)]
#[path = "read_epoch_cache_tests.rs"]
mod epoch_cache_tests;

#[cfg(test)]
#[path = "read_closure_memo_tests.rs"]
mod closure_memo_tests;

#[cfg(test)]
#[path = "read_control_cache_tests.rs"]
mod control_cache_tests;
#[cfg(test)]
#[path = "read_historical_retirement_auth_tests.rs"]
mod historical_retirement_auth_tests;
#[cfg(test)]
#[path = "historical_write_tests.rs"]
mod historical_write_tests;

#[cfg(test)]
#[path = "read_batch_fence_tests.rs"]
mod batch_fence_tests;

#[cfg(test)]
#[path = "read_support_memo_tests.rs"]
mod support_memo_tests;

#[cfg(test)]
#[path = "read_pure_memo_tests.rs"]
mod pure_memo_tests;

#[cfg(test)]
#[path = "read_fence_recheck_tests.rs"]
mod fence_recheck_tests;
