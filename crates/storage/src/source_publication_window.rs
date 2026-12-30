//! Fair, store-local scheduling for source staging and final publication.
//! The canonical transaction and its original fences still decide every write.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tokio::time::{timeout_at, Instant};

use crate::StorageClient;

const IDLE: Duration = Duration::from_secs(60);
const MAX_HOLD: Duration = Duration::from_secs(240);

#[derive(Debug)]
struct Progress {
    deadline: Mutex<Instant>,
    limit: Instant,
}

impl Progress {
    fn new() -> Self {
        let start = Instant::now();
        Self {
            deadline: Mutex::new(start + IDLE),
            limit: start + MAX_HOLD,
        }
    }

    fn advance(&self) {
        let mut deadline = self
            .deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        // Once a waiter can pass, later progress cannot close the window again.
        if now < *deadline {
            *deadline = self.limit.min(now + IDLE);
        }
    }
}

tokio::task_local! {
    static PUBLISHER: Option<Arc<Progress>>;
}

/// A completed phase in the current finalizer. Other tasks, including
/// concurrent lifecycle scans of this space, cannot renew its window.
pub fn publication_progress() {
    let _ = PUBLISHER.try_with(|owner| {
        if let Some(owner) = owner {
            owner.advance();
        }
    });
}

#[derive(Debug)]
struct Space {
    lock: Weak<RwLock<()>>,
    publisher: Weak<Progress>,
}

#[derive(Debug, Default)]
pub struct PublicationWindows {
    spaces: Mutex<HashMap<String, Space>>,
}

impl PublicationWindows {
    fn for_space(&self, space: &str) -> Arc<RwLock<()>> {
        let mut spaces = self
            .spaces
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(lock) = spaces.get(space).and_then(|entry| entry.lock.upgrade()) {
            return lock;
        }
        spaces.retain(|_, entry| entry.lock.strong_count() != 0);
        let lock = Arc::new(RwLock::new(()));
        spaces.insert(
            space.to_owned(),
            Space {
                lock: Arc::downgrade(&lock),
                publisher: Weak::new(),
            },
        );
        lock
    }

    fn deadline(&self, space: &str) -> Option<Instant> {
        let spaces = self
            .spaces
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let publisher = spaces.get(space)?.publisher.upgrade()?;
        drop(spaces);
        let deadline = *publisher
            .deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Some(deadline)
    }

    async fn acquire<F: Future>(&self, space: &str, acquire: F) -> Option<F::Output> {
        // Pin the original acquisition across deadline extensions. Rejoining
        // the queue here would let later publishers overtake a waiting bundle.
        tokio::pin!(acquire);
        let start = Instant::now();
        let limit = start + MAX_HOLD;
        let mut deadline = self.deadline(space).unwrap_or(start + IDLE);
        loop {
            if let Ok(guard) = timeout_at(deadline.min(limit), &mut acquire).await {
                return Some(guard);
            }
            let now = Instant::now();
            let next = self.deadline(space)?;
            if next <= now || now >= limit {
                return None;
            }
            deadline = next;
        }
    }
}

impl StorageClient {
    /// Acquire the fair per-space writer guard. Outside a progress scope
    /// callers get the original bounded queue wait.
    pub async fn source_publication_window(
        &self,
        space: &str,
    ) -> Option<OwnedRwLockWriteGuard<()>> {
        let windows = &self.publication_windows;
        windows
            .acquire(space, windows.for_space(space).write_owned())
            .await
    }

    /// Protect preparation through commit while the publisher makes progress.
    /// A stalled holder loses priority after one idle minute. A late waiter
    /// shares the original four-minute cutoff. Cancellation drops both guards.
    pub async fn with_source_publication_window<F: Future>(
        &self,
        space: &str,
        publish: F,
    ) -> F::Output {
        let guard = self.source_publication_window(space).await;
        let owner = guard.as_ref().map(|_| {
            let progress = Arc::new(Progress::new());
            let mut spaces = self
                .publication_windows
                .spaces
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // The owned writer guard keeps this exact registry entry alive.
            if let Some(entry) = spaces.get_mut(space) {
                entry.publisher = Arc::downgrade(&progress);
            }
            drop(spaces);
            progress
        });
        let result = PUBLISHER.scope(owner, publish).await;
        drop(guard);
        result
    }

    pub(crate) async fn source_staging_window(
        &self,
        space: &str,
    ) -> Option<OwnedRwLockReadGuard<()>> {
        let windows = &self.publication_windows;
        windows
            .acquire(space, windows.for_space(space).read_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Waker};

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn queued_publisher_precedes_later_staging_and_cancellation_releases_space(
    ) -> crate::StorageResult<()> {
        let client = StorageClient::new_embedded().await?;
        let sibling = client.clone();
        let mut cx = Context::from_waker(Waker::noop());
        let first = client.source_staging_window("a").await;
        let mut publish = Box::pin(sibling.source_publication_window("a"));
        assert!(publish.as_mut().poll(&mut cx).is_pending());
        let mut later = Box::pin(client.source_staging_window("a"));
        assert!(later.as_mut().poll(&mut cx).is_pending());
        let other = client.source_staging_window("b").await;
        assert!(other.is_some());
        drop(first);
        let publishing = publish.await;
        assert!(publishing.is_some());
        assert!(later.as_mut().poll(&mut cx).is_pending());
        drop(publishing);
        let staged = later.await;
        assert!(staged.is_some());

        let mut cancelled = Box::pin(sibling.source_publication_window("a"));
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        assert!(client.source_staging_window("a").await.is_some());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn progress_keeps_both_waiters_queued_until_release() -> crate::StorageResult<()> {
        let client = StorageClient::new_embedded().await?;
        let mut cx = Context::from_waker(Waker::noop());
        let mut holder = Box::pin(client.with_source_publication_window("a", async {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(40)).await;
                publication_progress();
            }
        }));
        assert!(holder.as_mut().poll(&mut cx).is_pending());
        let mut bundle = Box::pin(client.source_staging_window("a"));
        let mut publisher = Box::pin(client.source_publication_window("a"));
        assert!(bundle.as_mut().poll(&mut cx).is_pending());
        assert!(publisher.as_mut().poll(&mut cx).is_pending());
        for _ in 0..2 {
            tokio::time::advance(Duration::from_secs(40)).await;
            assert!(holder.as_mut().poll(&mut cx).is_pending());
            assert!(bundle.as_mut().poll(&mut cx).is_pending());
            assert!(publisher.as_mut().poll(&mut cx).is_pending());
        }
        tokio::time::advance(Duration::from_secs(40)).await;
        assert!(holder.as_mut().poll(&mut cx).is_ready());
        let staged = bundle.await;
        assert!(staged.is_some());
        assert!(publisher.as_mut().poll(&mut cx).is_pending());
        drop(staged);
        assert!(publisher.await.is_some());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn late_staging_shares_the_original_four_minute_limit() -> crate::StorageResult<()> {
        let client = StorageClient::new_embedded().await?;
        let mut cx = Context::from_waker(Waker::noop());
        let mut holder = Box::pin(client.with_source_publication_window("a", async {
            loop {
                tokio::time::sleep(Duration::from_secs(45)).await;
                publication_progress();
            }
        }));
        assert!(holder.as_mut().poll(&mut cx).is_pending());
        let mut first = Box::pin(client.source_staging_window("a"));
        assert!(first.as_mut().poll(&mut cx).is_pending());
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(45)).await;
            assert!(holder.as_mut().poll(&mut cx).is_pending());
            assert!(first.as_mut().poll(&mut cx).is_pending());
        }
        let mut late = Box::pin(client.source_staging_window("a"));
        assert!(late.as_mut().poll(&mut cx).is_pending());
        tokio::time::advance(Duration::from_secs(15)).await;
        assert!(matches!(
            first.as_mut().poll(&mut cx),
            std::task::Poll::Ready(None)
        ));
        assert!(matches!(
            late.as_mut().poll(&mut cx),
            std::task::Poll::Ready(None)
        ));
        drop(holder);
        assert!(client.source_staging_window("a").await.is_some());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn unrelated_progress_cannot_renew_a_stalled_publisher() -> crate::StorageResult<()> {
        let client = StorageClient::new_embedded().await?;
        let mut cx = Context::from_waker(Waker::noop());
        let mut holder = Box::pin(client.with_source_publication_window("a", async {
            tokio::time::sleep(Duration::from_secs(61)).await;
            publication_progress();
            std::future::pending::<()>().await;
        }));
        assert!(holder.as_mut().poll(&mut cx).is_pending());
        let start = Instant::now();
        tokio::time::advance(Duration::from_secs(45)).await;
        client
            .with_source_publication_window("b", async {
                publication_progress();
            })
            .await;
        assert!(client.source_staging_window("a").await.is_none());
        assert_eq!(start.elapsed(), IDLE);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(holder.as_mut().poll(&mut cx).is_pending());
        assert!(client.source_staging_window("a").await.is_none());
        assert_eq!(start.elapsed(), IDLE + Duration::from_secs(1));
        Ok(())
    }
}
