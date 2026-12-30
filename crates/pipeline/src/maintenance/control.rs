//! Shutdown and idle control for one maintenance worker's sweeps.
//!
//! A sweep's semantic phases run in a planning overlay and write nothing until
//! the single canonical store transaction at the end, so a sweep may be
//! abandoned anywhere except inside that transaction. [`MaintenanceCancel`]
//! carries the shutdown request into the sweep (checked between phases) and
//! tells the worker whether the canonical commit is in flight. A worker drops
//! an abandoned sweep only when it is not.
//!
//! [`EvidenceBlockMemo`] remembers that a space's semantic transaction failed
//! deterministically on evidence authorization at a canonical epoch, so the
//! worker idles those phases until the space's canonical state moves instead
//! of repeating the whole (long) preparation every poll.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::{PipelineError, PipelineResult};

/// The semantic-transaction refusal an imported or legacy envelope causes on
/// every sweep until its evidence is repaired.
pub const EVIDENCE_AUTHORIZATION_CHANGED: &str = "maintenance evidence authorization changed";

/// Whether `error` is the deterministic evidence-authorization refusal.
#[must_use]
pub fn is_evidence_authorization_failure(error: &PipelineError) -> bool {
    matches!(error, PipelineError::InvalidState(message) if message == EVIDENCE_AUTHORIZATION_CHANGED)
}

#[derive(Debug, Default)]
struct CancelState {
    cancelled: AtomicBool,
    in_commit: AtomicBool,
}

/// Shutdown request shared by a maintenance worker and the sweep it runs.
#[derive(Clone, Debug, Default)]
pub struct MaintenanceCancel {
    state: Arc<CancelState>,
}

impl MaintenanceCancel {
    /// A handle that has not been cancelled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Request a stop: every later checkpoint refuses, and no canonical commit
    /// may start.
    pub fn cancel(&self) {
        self.state.cancelled.store(true, Ordering::SeqCst);
    }

    /// Whether a stop was requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::SeqCst)
    }

    /// Refuse with [`PipelineError::Cancelled`] once a stop was requested.
    ///
    /// # Errors
    /// [`PipelineError::Cancelled`] naming `phase`.
    pub fn checkpoint(&self, phase: &'static str) -> PipelineResult<()> {
        if self.is_cancelled() {
            return Err(PipelineError::Cancelled(phase));
        }
        Ok(())
    }

    /// Whether the sweep is inside its canonical store transaction. A worker
    /// that saw a stop request must let such a sweep finish.
    #[must_use]
    pub fn commit_in_flight(&self) -> bool {
        self.state.in_commit.load(Ordering::SeqCst)
    }

    /// Enter the canonical commit unless a stop was already requested.
    ///
    /// The flag is raised before the stop is checked and the worker raises
    /// the stop before it reads the flag (both sequentially consistent), so
    /// either the commit refuses here or the worker sees it in flight.
    pub(crate) fn enter_commit(&self) -> PipelineResult<CommitGuard> {
        self.state.in_commit.store(true, Ordering::SeqCst);
        if self.is_cancelled() {
            self.state.in_commit.store(false, Ordering::SeqCst);
            return Err(PipelineError::Cancelled("maintenance.commit.canonical"));
        }
        Ok(CommitGuard {
            cancel: self.clone(),
        })
    }
}

/// Lowers the in-commit flag when the canonical commit ends, however it ends.
#[derive(Debug)]
pub(crate) struct CommitGuard {
    cancel: MaintenanceCancel,
}

impl Drop for CommitGuard {
    fn drop(&mut self) {
        self.cancel.state.in_commit.store(false, Ordering::SeqCst);
    }
}

/// Per space, the canonical epoch at which the semantic transaction failed on
/// evidence authorization. Process-local: a restart re-checks once.
#[derive(Clone, Debug, Default)]
pub struct EvidenceBlockMemo {
    blocked: Arc<Mutex<HashMap<String, String>>>,
}

impl EvidenceBlockMemo {
    /// An empty memo.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The epoch at which `space` was last refused, if any.
    #[must_use]
    pub fn blocked_at(&self, space: &str) -> Option<String> {
        self.blocked
            .lock()
            .ok()
            .and_then(|blocked| blocked.get(space).cloned())
    }

    /// Remember a refusal at `epoch`; true when this (space, epoch) is new.
    pub(crate) fn record(&self, space: &str, epoch: &str) -> bool {
        let Ok(mut blocked) = self.blocked.lock() else {
            return false;
        };
        blocked
            .insert(space.to_owned(), epoch.to_owned())
            .as_deref()
            != Some(epoch)
    }

    /// Forget a refusal once the space's canonical state moved.
    pub(crate) fn clear(&self, space: &str) {
        if let Ok(mut blocked) = self.blocked.lock() {
            blocked.remove(space);
        }
    }
}

/// In-memory scheduling hints. A restart simply begins revalidation at the first ID.
#[derive(Clone, Debug, Default)]
pub struct ReviewCursor(Arc<Mutex<HashMap<String, ReviewPosition>>>);

#[derive(Debug, Default)]
pub(super) struct ReviewPosition {
    pub unchanged: Option<elephant_types::RecordId>,
    pub neighbors: usize,
    pub invalid: Option<elephant_types::RecordId>,
    // Per-target retry hints contain no evidence or model output.
    pub invalid_attempts:
        HashMap<elephant_types::RecordId, (String, chrono::DateTime<chrono::Utc>)>,
}

impl ReviewCursor {
    pub(super) fn update<T>(&self, space: &str, f: impl FnOnce(&mut ReviewPosition) -> T) -> T {
        let mut spaces = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(spaces.entry(space.to_owned()).or_default())
    }
}

/// Everything a maintenance worker hands to one sweep.
#[derive(Clone, Debug, Default)]
pub struct MaintenanceControl {
    /// Periodic sweeps let due or active source publications run first.
    pub yield_to_publications: bool,
    /// The worker's shutdown request.
    pub cancel: MaintenanceCancel,
    /// Deterministic evidence refusals to idle on; `None` re-runs every sweep.
    pub evidence_memo: Option<EvidenceBlockMemo>,
    /// Tracks the next cold review to revalidate across periodic sweeps.
    pub review_cursor: ReviewCursor,
    /// Test seam: runs before each sweep phase's commit (a concurrent writer).
    #[cfg(test)]
    pub(crate) before_phase_commit: Option<PhaseCommitHook>,
}

#[cfg(test)]
type PhaseCommitCallback = dyn Fn(&'static str) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
    + Send
    + Sync;

/// An async callback given the phase name, run before its commit.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct PhaseCommitHook(pub(crate) std::sync::Arc<PhaseCommitCallback>);

#[cfg(test)]
impl std::fmt::Debug for PhaseCommitHook {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PhaseCommitHook")
    }
}

/// How a sweep raced against a stop request ended.
#[derive(Debug)]
pub enum Raced<T> {
    /// The sweep finished before any stop request.
    Finished(T),
    /// A stop request won. `finished` holds the sweep's own outcome when its
    /// canonical commit was in flight and it was driven to completion; `None`
    /// when it was dropped before that commit started.
    Stopped {
        /// Outcome of a sweep that was inside its canonical commit.
        finished: Option<T>,
    },
}

/// Run `sweep` until it finishes or `stop` resolves, whichever is first (the
/// stop wins a tie). On a stop, `cancel` is raised; a sweep inside its
/// canonical commit is driven to completion (its later checkpoints refuse),
/// any other sweep is dropped, which abandons only its planning overlay.
pub async fn race_with_stop<T, F, S>(sweep: F, stop: S, cancel: &MaintenanceCancel) -> Raced<T>
where
    F: std::future::Future<Output = T>,
    S: std::future::Future<Output = ()>,
{
    tokio::pin!(sweep);
    tokio::pin!(stop);
    tokio::select! {
        biased;
        () = &mut stop => {
            cancel.cancel();
            if cancel.commit_in_flight() {
                Raced::Stopped { finished: Some(sweep.await) }
            } else {
                Raced::Stopped { finished: None }
            }
        }
        outcome = &mut sweep => Raced::Finished(outcome),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_checkpoint_refuses_only_after_cancel() {
        let cancel = MaintenanceCancel::new();
        assert!(cancel.checkpoint("phase").is_ok());
        cancel.cancel();
        assert!(matches!(
            cancel.checkpoint("phase"),
            Err(PipelineError::Cancelled("phase"))
        ));
    }

    #[test]
    fn a_commit_never_starts_after_cancel_and_its_flag_follows_the_guard() {
        let cancel = MaintenanceCancel::new();
        let guard = cancel.enter_commit().expect("not cancelled");
        assert!(cancel.commit_in_flight());
        drop(guard);
        assert!(!cancel.commit_in_flight());
        cancel.cancel();
        assert!(matches!(
            cancel.enter_commit(),
            Err(PipelineError::Cancelled("maintenance.commit.canonical"))
        ));
        assert!(
            !cancel.commit_in_flight(),
            "a refused commit lowers its flag"
        );
    }

    #[test]
    fn the_memo_reports_a_new_space_epoch_once() {
        let memo = EvidenceBlockMemo::new();
        assert!(memo.record("household", "e1"));
        assert!(!memo.record("household", "e1"));
        assert_eq!(memo.blocked_at("household").as_deref(), Some("e1"));
        assert!(memo.record("household", "e2"));
        memo.clear("household");
        assert_eq!(memo.blocked_at("household"), None);
    }

    use std::time::Duration;
    use tokio::time::{sleep, Instant};

    #[tokio::test(start_paused = true)]
    async fn a_stop_abandons_a_sweep_that_never_finishes_at_once() {
        let cancel = MaintenanceCancel::new();
        let started = Instant::now();
        let raced = race_with_stop(
            std::future::pending::<u32>(),
            sleep(Duration::from_secs(1)),
            &cancel,
        )
        .await;
        assert!(
            matches!(raced, Raced::Stopped { finished: None }),
            "{raced:?}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(cancel.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_commit_waits_for_it_then_the_sweep_refuses() {
        let cancel = MaintenanceCancel::new();
        let sweep_cancel = cancel.clone();
        let sweep = async move {
            {
                let _commit = sweep_cancel.enter_commit().expect("commit starts");
                sleep(Duration::from_secs(30)).await;
            }
            // The sweep's next checkpoint after its commit sees the stop.
            sweep_cancel.checkpoint("after_commit")
        };
        let started = Instant::now();
        let raced = race_with_stop(sweep, sleep(Duration::from_secs(1)), &cancel).await;
        match raced {
            Raced::Stopped {
                finished: Some(Err(PipelineError::Cancelled("after_commit"))),
            } => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(30),
            "the commit completed"
        );
        assert!(!cancel.commit_in_flight());
    }

    #[tokio::test(start_paused = true)]
    async fn a_sweep_that_finishes_first_is_not_stopped() {
        let cancel = MaintenanceCancel::new();
        let raced = race_with_stop(
            async {
                sleep(Duration::from_secs(1)).await;
                7_u32
            },
            sleep(Duration::from_secs(5)),
            &cancel,
        )
        .await;
        assert!(matches!(raced, Raced::Finished(7)), "{raced:?}");
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn a_ready_stop_wins_a_tie() {
        let cancel = MaintenanceCancel::new();
        let raced = race_with_stop(async { 7_u32 }, async {}, &cancel).await;
        assert!(
            matches!(raced, Raced::Stopped { finished: None }),
            "{raced:?}"
        );
    }

    #[test]
    fn only_the_evidence_refusal_is_deterministic() {
        assert!(is_evidence_authorization_failure(
            &PipelineError::InvalidState(EVIDENCE_AUTHORIZATION_CHANGED.into())
        ));
        assert!(!is_evidence_authorization_failure(
            &PipelineError::InvalidState("maintenance evidence document is missing".into())
        ));
        assert!(!is_evidence_authorization_failure(
            &PipelineError::Cancelled("phase")
        ));
    }
}
