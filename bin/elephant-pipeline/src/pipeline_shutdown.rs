//! Classify worker completion against the actual requested shutdown state, then
//! drain all workers while preserving failures from the cleanup phase.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinSet};

/// How long the workers may take to finish after the stop request, unless the
/// serving process configured a longer shutdown (see
/// [`configure_shutdown_timeout`]). Workers see the request only between
/// iterations, so one long iteration can outlast any grace period; after this
/// the rest are aborted and the stop is unclean. Below the 30 s the serving
/// runtime waits for this thread by default.
pub(super) const DRAIN_DEADLINE: Duration = Duration::from_secs(20);

/// What a serving process keeps of its total shutdown deadline after the
/// worker drain: the bound on waiting for the pipeline thread beyond the drain
/// (its runtime teardown and abort joins), then the API drain and the
/// shutdown snapshot. With the default 60 s shutdown the drain stays 20 s.
const OUTER_RESERVE: Duration = Duration::from_secs(40);

/// Configured worker drain bound in whole seconds; 0 means [`DRAIN_DEADLINE`].
static CONFIGURED_DRAIN_SECS: AtomicU64 = AtomicU64::new(0);

/// The worker drain bound for a serving process whose total shutdown deadline
/// is `shutdown_timeout`: what is left after [`OUTER_RESERVE`], never below
/// [`DRAIN_DEADLINE`].
#[must_use]
pub fn drain_deadline_for(shutdown_timeout: Duration) -> Duration {
    shutdown_timeout
        .saturating_sub(OUTER_RESERVE)
        .max(DRAIN_DEADLINE)
}

/// Derive the worker drain bound of every later managed pipeline stop in this
/// process from its total shutdown deadline. Without this call the drain is
/// [`DRAIN_DEADLINE`].
pub fn configure_shutdown_timeout(shutdown_timeout: Duration) {
    CONFIGURED_DRAIN_SECS.store(
        drain_deadline_for(shutdown_timeout).as_secs(),
        Ordering::Relaxed,
    );
}

/// The worker drain bound in effect for this process.
#[must_use]
pub fn worker_drain_deadline() -> Duration {
    match CONFIGURED_DRAIN_SECS.load(Ordering::Relaxed) {
        0 => DRAIN_DEADLINE,
        seconds => Duration::from_secs(seconds),
    }
}

/// One shared bound on joining aborted workers, from the moment of the abort.
/// A worker blocked outside an await cannot be cancelled; it is detached and
/// the stop stays unclean.
const ABORT_JOIN_BOUND: Duration = Duration::from_secs(2);

type WorkerExit = Option<Result<anyhow::Result<()>, JoinError>>;

fn classify_exit(result: WorkerExit, requested: bool) -> anyhow::Result<()> {
    match result {
        Some(Ok(Ok(()))) if requested => Ok(()),
        Some(Ok(Ok(()))) => anyhow::bail!("pipeline worker exited unexpectedly"),
        Some(Ok(Err(error))) => Err(error.context("pipeline worker stopped with error")),
        Some(Err(error)) => anyhow::bail!("pipeline worker task failed: {error}"),
        None => anyhow::bail!("all pipeline workers exited unexpectedly"),
    }
}

pub(super) async fn wait(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    shutdown: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    wait_with_deadline(tasks, shutdown, worker_drain_deadline()).await
}

/// [`wait`] with an explicit drain deadline. Every outcome other than all
/// workers finishing cleanly in time is an error, so it can never be taken
/// for a clean drain.
pub(super) async fn wait_with_deadline(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    shutdown: &mut watch::Receiver<bool>,
    deadline: Duration,
) -> anyhow::Result<()> {
    let initial = loop {
        if *shutdown.borrow() {
            break Ok(());
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if let Err(error) = changed {
                    break Err(anyhow::Error::new(error).context("pipeline shutdown channel closed"));
                }
                // A false notification is not a request to stop the runtime.
            }
            result = tasks.join_next(), if !tasks.is_empty() => {
                // The task and notification may both be ready. Read the actual
                // shared state here rather than interpreting select's winner.
                break classify_exit(result, *shutdown.borrow());
            }
        }
    };
    let mut failures: Vec<String> = Vec::new();
    // One absolute end for joining aborted workers, captured once when the
    // abort starts and never renewed by a completed join.
    let mut abort_until = match initial {
        Ok(()) => None,
        Err(error) => {
            failures.push(format!("{error:#}"));
            // Remaining workers cannot be left running after a failed supervisor.
            tasks.abort_all();
            Some(tokio::time::Instant::now() + ABORT_JOIN_BOUND)
        }
    };
    let drain_until = tokio::time::Instant::now() + deadline;
    loop {
        let aborting = abort_until.is_some();
        match tokio::time::timeout_at(abort_until.unwrap_or(drain_until), tasks.join_next()).await {
            Ok(None) => break,
            Ok(Some(result)) => match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failures.push(format!("pipeline worker cleanup: {error:#}")),
                Err(error) if aborting && error.is_cancelled() => {}
                Err(error) => {
                    failures.push(format!("pipeline worker cleanup task failed: {error}"));
                }
            },
            Err(_) if !aborting => {
                failures.push(format!(
                    "{} pipeline worker(s) did not stop within {deadline:?} and were aborted",
                    tasks.len()
                ));
                tasks.abort_all();
                abort_until = Some(tokio::time::Instant::now() + ABORT_JOIN_BOUND);
            }
            Err(_) => {
                failures.push(format!(
                    "{} aborted pipeline worker(s) did not finish and were detached",
                    tasks.len()
                ));
                tasks.detach_all();
                break;
            }
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        anyhow::bail!("{}", failures.join("; "))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::panic)]
    use super::*;

    #[tokio::test]
    async fn both_ready_join_winner_observes_actual_shutdown_request() {
        let (send, mut shutdown) = watch::channel(false);
        send.send(true).expect("actual requested shutdown");
        let completed = std::future::ready(Some(Ok(Ok(()))));
        // Deterministically select the completed-worker branch while BOTH it
        // and the actual watch notification are ready, matching the race.
        let result = tokio::select! {
            biased;
            result = completed => classify_exit(result, *shutdown.borrow()),
            _ = shutdown.changed() => panic!("join branch must win this deterministic oracle"),
        };
        result.expect("requested clean completion is successful");
        assert!(classify_exit(Some(Ok(Ok(()))), false).is_err());
        assert!(classify_exit(Some(Ok(Err(anyhow::anyhow!("real failure")))), true).is_err());
    }

    #[tokio::test]
    async fn requested_shutdown_retains_every_cleanup_error_and_panic() {
        let (_send, mut shutdown) = watch::channel(true);
        let mut tasks = JoinSet::new();
        tasks.spawn(async { Err(anyhow::anyhow!("first worker error")) });
        tasks.spawn(async { Err(anyhow::anyhow!("second worker error")) });
        tasks.spawn(async { panic!("actual worker panic") });
        let error = wait(&mut tasks, &mut shutdown)
            .await
            .expect_err("cleanup failure")
            .to_string();
        assert!(error.contains("first worker error"));
        assert!(error.contains("second worker error"));
        assert!(error.contains("actual worker panic"));
        assert!(tasks.is_empty(), "every worker was joined");
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_that_never_stops_is_aborted_at_the_deadline_and_the_stop_is_unclean() {
        let (_send, mut shutdown) = watch::channel(true);
        let mut tasks = JoinSet::new();
        tasks.spawn(async { Ok(()) });
        tasks.spawn(std::future::pending::<anyhow::Result<()>>());
        let started = tokio::time::Instant::now();
        let error = wait_with_deadline(&mut tasks, &mut shutdown, Duration::from_secs(5))
            .await
            .expect_err("unclean stop")
            .to_string();
        assert!(
            error.contains("1 pipeline worker(s) did not stop within 5s"),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(6));
        assert!(tasks.is_empty(), "the aborted worker was joined");
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_finishing_after_the_deadline_still_makes_the_stop_unclean() {
        let (_send, mut shutdown) = watch::channel(true);
        let mut tasks = JoinSet::new();
        tasks.spawn(async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        });
        let error = wait_with_deadline(&mut tasks, &mut shutdown, Duration::from_secs(5))
            .await
            .expect_err("late completion is not a clean drain")
            .to_string();
        assert!(error.contains("did not stop within"), "{error}");
        assert!(tasks.is_empty());
    }

    #[test]
    fn the_drain_bound_follows_the_configured_shutdown_timeout() {
        // The default 60 s shutdown, and anything shorter, keeps 20 s.
        for seconds in [31, 45, 60] {
            assert_eq!(
                drain_deadline_for(Duration::from_secs(seconds)),
                DRAIN_DEADLINE
            );
        }
        assert_eq!(
            drain_deadline_for(Duration::from_secs(120)),
            Duration::from_secs(80)
        );
        // Never beyond the outer bound minus its reserve.
        assert_eq!(
            drain_deadline_for(Duration::from_secs(300)),
            Duration::from_secs(260)
        );
    }

    /// A worker that finishes its current iteration in 2 minutes drains
    /// cleanly under a 300 s shutdown; under the default bound it is aborted
    /// and the stop is unclean.
    #[tokio::test(start_paused = true)]
    async fn a_slow_but_finishing_worker_drains_cleanly_under_the_configured_bound() {
        for (shutdown_timeout, clean) in [(300, true), (60, false)] {
            let (_send, mut shutdown) = watch::channel(true);
            let mut tasks = JoinSet::new();
            tasks.spawn(async move {
                tokio::time::sleep(Duration::from_secs(120)).await;
                Ok(())
            });
            let outcome = wait_with_deadline(
                &mut tasks,
                &mut shutdown,
                drain_deadline_for(Duration::from_secs(shutdown_timeout)),
            )
            .await;
            assert_eq!(
                outcome.is_ok(),
                clean,
                "shutdown {shutdown_timeout}s: {outcome:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn workers_finishing_within_the_deadline_drain_cleanly() {
        let (_send, mut shutdown) = watch::channel(true);
        let mut tasks = JoinSet::new();
        for seconds in [1, 3] {
            tasks.spawn(async move {
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                Ok(())
            });
        }
        wait_with_deadline(&mut tasks, &mut shutdown, Duration::from_secs(5))
            .await
            .expect("clean drain");
        assert!(tasks.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_blocked_outside_an_await_is_detached_and_the_stop_is_unclean() {
        let (_send, mut shutdown) = watch::channel(true);
        let mut tasks = JoinSet::new();
        tasks.spawn(async {
            std::thread::sleep(Duration::from_secs(4));
            Ok(())
        });
        let started = std::time::Instant::now();
        let error = wait_with_deadline(&mut tasks, &mut shutdown, Duration::from_millis(100))
            .await
            .expect_err("unclean stop")
            .to_string();
        assert!(error.contains("did not stop within"), "{error}");
        assert!(error.contains("were detached"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(tasks.is_empty());
    }

    /// Holds a worker blocked outside an await until dropped, so a failed
    /// assertion still lets the test runtime shut down.
    struct Release(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn spawn_blocked_until_released(tasks: &mut JoinSet<anyhow::Result<()>>) -> Release {
        let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&released);
        tasks.spawn(async move {
            while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        });
        Release(released)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_failed_supervisor_gets_the_abort_bound_not_the_drain_allowance() {
        let (_send, mut shutdown) = watch::channel(false);
        let mut tasks = JoinSet::new();
        let _release = spawn_blocked_until_released(&mut tasks);
        tasks.spawn(async { Ok(()) });
        let started = std::time::Instant::now();
        let error = wait(&mut tasks, &mut shutdown)
            .await
            .expect_err("unexpected exit")
            .to_string();
        let elapsed = started.elapsed();
        assert!(
            error.contains("pipeline worker exited unexpectedly"),
            "{error}"
        );
        assert!(
            error.contains("1 aborted pipeline worker(s) did not finish and were detached"),
            "{error}"
        );
        assert!(elapsed >= ABORT_JOIN_BOUND, "{elapsed:?}");
        assert!(
            elapsed < ABORT_JOIN_BOUND + Duration::from_secs(1),
            "the {DRAIN_DEADLINE:?} drain allowance must not apply after a failed supervisor: {elapsed:?}"
        );
        assert!(tasks.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn joins_completing_after_drain_expiry_do_not_renew_the_shared_abort_bound() {
        let (_send, mut shutdown) = watch::channel(true);
        let deadline = Duration::from_millis(300);
        let mut tasks = JoinSet::new();
        // Blocked outside an await, so the abort cannot cancel them; each
        // completes within the abort bound, 0.4 s apart.
        for offset in [400, 800, 1200] {
            tasks.spawn(async move {
                std::thread::sleep(deadline + Duration::from_millis(offset));
                Ok(())
            });
        }
        let _release = spawn_blocked_until_released(&mut tasks);
        let started = std::time::Instant::now();
        let error = wait_with_deadline(&mut tasks, &mut shutdown, deadline)
            .await
            .expect_err("unclean stop")
            .to_string();
        let elapsed = started.elapsed();
        assert!(
            error.contains("4 pipeline worker(s) did not stop within 300ms"),
            "{error}"
        );
        // Three joins completed; only the never-yielding worker was detached.
        assert!(
            error.contains("1 aborted pipeline worker(s) did not finish and were detached"),
            "{error}"
        );
        assert!(elapsed >= deadline + ABORT_JOIN_BOUND, "{elapsed:?}");
        assert!(
            elapsed < deadline + ABORT_JOIN_BOUND + Duration::from_millis(900),
            "completed joins must not renew the abort bound: {elapsed:?}"
        );
        assert!(tasks.is_empty());
    }

    #[tokio::test]
    async fn unexpected_clean_exit_aborts_and_joins_remaining_workers() {
        let (_send, mut shutdown) = watch::channel(false);
        let mut tasks = JoinSet::new();
        tasks.spawn(async { Ok(()) });
        tasks.spawn(std::future::pending::<anyhow::Result<()>>());
        let error = wait(&mut tasks, &mut shutdown)
            .await
            .expect_err("unexpected exit")
            .to_string();
        assert!(error.contains("pipeline worker exited unexpectedly"));
        assert!(
            tasks.is_empty(),
            "failed supervisor retains no orphan tasks"
        );
    }
}
