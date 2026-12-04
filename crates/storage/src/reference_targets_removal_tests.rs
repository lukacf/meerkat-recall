//! Scan-mode removal of an index left by an earlier run: a failed removal is
//! retried by the next call instead of being latched for the process.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use super::tests::{fenced_client, with_mode};
use super::*;
use std::cell::Cell;

thread_local! {
    static HOLD: Cell<bool> = const { Cell::new(false) };
}

/// While armed on this thread, a removal that reached its first await never
/// proceeds: the test then drops it there, as a cancelled caller would.
pub(super) async fn cancel_point() {
    if HOLD.with(Cell::get) {
        std::future::pending::<()>().await;
    }
}

/// One poll of `future` with a waker that does nothing.
fn poll_once<F: std::future::Future>(future: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    future.poll(&mut context)
}

async fn shadow_store_with_index() -> StorageClient {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = fenced_client().await;
    client
        .query_checked("DEFINE TABLE IF NOT EXISTS entity SCHEMALESS;")
        .await
        .unwrap();
    let tables = client.list_tables().await.unwrap();
    sync_tables(&client, &tables).await.unwrap();
    client
}

async fn index_present(client: &StorageClient) -> bool {
    client
        .list_tables()
        .await
        .unwrap()
        .iter()
        .any(|table| index_table(table))
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_failed_scan_mode_removal_is_retried_by_the_next_call() {
    let client = shadow_store_with_index().await;
    assert!(index_present(&client).await);
    // A table whose name the removal refuses to interpolate makes it fail
    // before it changes anything.
    client
        .query_checked("DEFINE TABLE `odd-name` SCHEMALESS;")
        .await
        .unwrap();
    let _mode = with_mode(ClosureMode::Scan);
    disable_once(&client).await;
    assert!(
        index_present(&client).await,
        "the failed removal changed nothing"
    );
    assert!(
        !client
            .reference_targets
            .disable_attempted
            .load(Ordering::SeqCst),
        "a failed removal must not be latched"
    );
    // Once the obstacle is gone the next call removes the index and latches.
    client
        .query_checked("REMOVE TABLE `odd-name`;")
        .await
        .unwrap();
    disable_once(&client).await;
    assert!(!index_present(&client).await);
    assert!(client
        .reference_targets
        .disable_attempted
        .load(Ordering::SeqCst));
    // Latched: a later call returns at once.
    disable_once(&client).await;
    assert!(!index_present(&client).await);
}

/// A removal whose future is dropped at its first await (a cancelled caller)
/// must not stay latched: the next call inspects the index again and removes
/// it. A second caller during the in-flight removal returns at once.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_cancelled_scan_mode_removal_is_retried_by_the_next_call() {
    let client = shadow_store_with_index().await;
    assert!(index_present(&client).await);
    let _mode = with_mode(ClosureMode::Scan);
    let latched = || {
        client
            .reference_targets
            .disable_attempted
            .load(Ordering::SeqCst)
    };

    HOLD.with(|hold| hold.set(true));
    {
        let mut removal = std::pin::pin!(disable_once(&client));
        // Polled once: it holds the latch and waits at its first await.
        assert!(poll_once(removal.as_mut()).is_pending());
        assert!(latched(), "one removal is in flight");
        // A second caller does not start another removal while it is.
        let mut second = std::pin::pin!(disable_once(&client));
        assert!(poll_once(second.as_mut()).is_ready());
        assert!(latched());
        assert!(index_present(&client).await);
        // The caller is cancelled: its future is dropped here, unfinished.
    }
    HOLD.with(|hold| hold.set(false));
    assert!(!latched(), "a cancelled removal must release the latch");
    assert!(index_present(&client).await, "nothing was removed");

    disable_once(&client).await;
    assert!(!index_present(&client).await);
    assert!(latched(), "a completed removal stays latched");
}
