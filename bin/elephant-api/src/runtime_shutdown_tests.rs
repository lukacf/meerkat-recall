use super::*;

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain runtime and original storage owners through write completion, clone rejection and repeated explicit close; implicit drop must not satisfy the regression."
)]
async fn managed_finish_waits_for_entered_database_write_and_closes_all_clones() -> Result<()> {
    let storage = StorageClient::new_memory().await?;
    let runtime = RuntimeManager::new_with_storage_for_tests(storage.clone());
    let (release, finished) =
        elephant_storage::test_utils::enter_local_close_write(&storage).await?;
    runtime.shutdown().await?;
    let mut close = std::pin::pin!(runtime.finish_shutdown(10_000));
    tokio_test::assert_pending!(tokio_test::task::spawn(close.as_mut()).poll());
    assert!(storage.query_checked("RETURN true").await.is_err());
    release
        .send(())
        .map_err(|()| anyhow!("write already ended"))?;
    close.await?;
    finished.await??;
    assert!(storage.query_checked("RETURN true").await.is_err());
    runtime.finish_shutdown(10_000).await?;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain both owners while checking premature refusal and final explicit close, without substituting implicit client teardown."
)]
async fn managed_finish_rejects_undrained_workers_without_closing_storage() -> Result<()> {
    let storage = StorageClient::new_memory().await?;
    let runtime = RuntimeManager::new_with_storage_for_tests(storage.clone());
    assert!(runtime.finish_shutdown(10_000).await.is_err());
    runtime.begin_shutdown().await;
    assert!(runtime.finish_shutdown(10_000).await.is_err());
    storage.query_checked("RETURN true").await?;
    runtime.shutdown().await?;
    assert!(runtime.finish_shutdown(0).await.is_err());
    storage.query_checked("RETURN true").await?;
    runtime.finish_shutdown(10_000).await?;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain both owners after a timed-out waiter until explicit close and the admitted write have completed."
)]
async fn managed_finish_timeout_preserves_database_owner_for_later_wait() -> Result<()> {
    let storage = StorageClient::new_memory().await?;
    let runtime = RuntimeManager::new_with_storage_for_tests(storage.clone());
    let (release, finished) =
        elephant_storage::test_utils::enter_local_close_write(&storage).await?;
    runtime.shutdown().await?;
    let error = runtime
        .finish_shutdown(1)
        .await
        .err()
        .context("expected timeout")?;
    assert!(format!("{error:#}").contains("shutdown remains incomplete"));
    assert!(!runtime.get_readiness().await.storage_ready);
    assert!(storage.query_checked("RETURN true").await.is_err());
    release
        .send(())
        .map_err(|()| anyhow!("write already ended"))?;
    runtime.finish_shutdown(10_000).await?;
    finished.await??;
    Ok(())
}
