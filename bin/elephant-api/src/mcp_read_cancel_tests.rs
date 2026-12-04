//! R-O01a: a read whose client cancels it stops at once instead of running to
//! the read deadline (rmcp cancels the request's token on
//! notifications/cancelled; the server must honour it).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]
use super::*;
use elephant_mcp::{McpResult, ToolHandler};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// A read tool that sleeps for `work`, recording whether its future was
/// dropped before it finished.
#[derive(Clone, Debug)]
pub(super) struct SlowReadProbe {
    work: Duration,
    finished: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl SlowReadProbe {
    fn new(work: Duration) -> Self {
        Self {
            work,
            finished: Arc::new(AtomicBool::new(false)),
            dropped: Arc::new(AtomicBool::new(false)),
        }
    }

    fn abandoned(&self) -> bool {
        self.dropped.load(Ordering::SeqCst) && !self.finished.load(Ordering::SeqCst)
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl ToolHandler for SlowReadProbe {
    fn name(&self) -> &'static str {
        "search_slow_probe"
    }
    fn description(&self) -> &'static str {
        "slow read probe"
    }
    fn input_schema(&self) -> Value {
        serde_json::json!({"type": "object"})
    }
    async fn execute(&self, _ctx: &ToolContext, _params: Value) -> McpResult<Value> {
        let _dropped = DropFlag(self.dropped.clone());
        tokio::time::sleep(self.work).await;
        self.finished.store(true, Ordering::SeqCst);
        Ok(serde_json::json!({"items": [], "total": 0}))
    }
}

/// R-O01a: a client that gives up on a slow read and closes its connection
/// gets the read's work dropped, instead of it running on to the read
/// deadline. The server runs MCP stateless, so each request's handler is a
/// detached task: the closed connection is all it can see.
#[tokio::test]
async fn a_read_whose_client_disconnected_stops_its_work() -> Result<(), Box<dyn std::error::Error>>
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let storage = StorageClient::new_embedded().await?;
    let runtime = Arc::new(RuntimeManager::new_preconfigured(storage));
    runtime.set_read_deadline_for_tests(60).await;
    let auth = AuthConfig {
        skip_auth: true,
        ..AuthConfig::default()
    };
    let probe = SlowReadProbe::new(Duration::from_secs(60));
    let mut state = McpState::new_managed(runtime, auth);
    state.slow_read_probe = Some(probe.clone());
    let router = mcp_routes(Arc::new(state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_slow_probe","arguments":{}}}"#;
    let mut connection = tokio::net::TcpStream::connect(addr).await?;
    connection
        .write_all(
            format!(
                "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    let mut head = [0_u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(5), connection.read(&mut head)).await??;
    assert!(
        String::from_utf8_lossy(&head[..read]).starts_with("HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&head[..read])
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !probe.abandoned(),
        "the read is still running before the disconnect"
    );
    let disconnected = std::time::Instant::now();
    drop(connection);
    let stopped = tokio::time::timeout(Duration::from_secs(25), async {
        while !probe.abandoned() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    println!(
        "R-O01a: work dropped {:?} after the disconnect",
        disconnected.elapsed()
    );
    let _ = shutdown_tx.send(());
    let _ = server.await;
    assert!(
        stopped.is_ok(),
        "the read kept running toward its deadline after its client disconnected"
    );
    Ok(())
}
