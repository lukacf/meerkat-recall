//! The read deadline on MCP dispatcher read tools, through the real typed
//! tool-error serialization.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]
use super::*;
use elephant_mcp::{McpResult, ToolDispatcher, ToolHandler};
use std::time::{Duration, Instant};

struct Tool {
    name: &'static str,
    work: Duration,
    slow_fence: bool,
}

#[async_trait::async_trait]
impl ToolHandler for Tool {
    fn name(&self) -> &'static str {
        self.name
    }
    fn description(&self) -> &'static str {
        "read deadline fixture"
    }
    fn input_schema(&self) -> Value {
        serde_json::json!({"type": "object"})
    }
    async fn execute(&self, _ctx: &ToolContext, _params: Value) -> McpResult<Value> {
        if self.slow_fence {
            elephant_storage::read_eligibility::delay_final_fence_for_test(Duration::from_secs(10));
        }
        tokio::time::sleep(self.work).await;
        Ok(serde_json::json!({"items": ["content"], "total": 1, "next_cursor": "c"}))
    }
}

fn tool_error_json(result: &CallToolResult) -> Value {
    assert_eq!(result.is_error, Some(true));
    let text = serde_json::to_value(&result.content[0]).unwrap()["text"]
        .as_str()
        .unwrap()
        .to_owned();
    serde_json::from_str(&text).unwrap()
}

/// The managed runtime's configured deadline reaches every dispatcher the MCP
/// server builds.
#[tokio::test]
async fn the_runtime_read_deadline_reaches_the_dispatcher() {
    let storage = StorageClient::new_embedded().await.unwrap();
    let runtime = Arc::new(RuntimeManager::new_preconfigured(storage));
    runtime.set_read_deadline_for_tests(7).await;
    let state = McpState::new_managed(runtime, AuthConfig::default());
    for profile in [
        DispatcherProfile::Full,
        DispatcherProfile::Default,
        DispatcherProfile::Agent,
        DispatcherProfile::Maintenance,
    ] {
        let caller = McpRequestPrincipal {
            principal: default_principal(&state),
            verified: None,
        };
        let dispatcher = dispatcher_for(&state, caller, profile).await.unwrap();
        assert_eq!(
            dispatcher.context().read_deadline(),
            Some(Duration::from_secs(7))
        );
    }
}

/// Read tools past the deadline (slow handler, or in-time handler with a slow
/// final fence) become a typed retryable `unavailable` tool error with no
/// items, totals or cursors; an in-time read and a non-read tool past the
/// deadline keep their results.
#[tokio::test]
async fn dispatcher_reads_past_the_deadline_are_typed_unavailable_tool_errors() {
    let storage = StorageClient::new_embedded().await.unwrap();
    let state = McpState::new(storage.clone(), AuthConfig::default());
    let context = ToolContext::new(storage, default_principal(&state))
        .with_read_deadline(Duration::from_secs(1));
    let mut dispatcher = ToolDispatcher::new(context);
    for tool in [
        Tool {
            name: "search_slow",
            work: Duration::from_secs(10),
            slow_fence: false,
        },
        Tool {
            name: "get_slow_fence",
            work: Duration::ZERO,
            slow_fence: true,
        },
        Tool {
            name: "list_in_time",
            work: Duration::ZERO,
            slow_fence: false,
        },
        Tool {
            name: "create_slow",
            work: Duration::from_millis(1500),
            slow_fence: false,
        },
    ] {
        dispatcher.register(tool);
    }
    let captured = crate::read_deadline_tests::Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    for name in ["search_slow", "get_slow_fence"] {
        let started = Instant::now();
        let error = dispatcher
            .execute(name, serde_json::json!({}))
            .await
            .expect_err(name);
        assert!(started.elapsed() < Duration::from_secs(5), "{name}");
        let body = tool_error_json(&public_tool_error(classify_mcp_error(error)));
        assert_eq!(body["error_code"], "unavailable", "{name}");
        assert_eq!(body["retryable"], true, "{name}");
        assert!(
            body["message"]
                .as_str()
                .unwrap()
                .contains("Read deadline exceeded"),
            "{body}"
        );
        for key in ["items", "total", "next_cursor"] {
            assert!(body.get(key).is_none(), "{name} {key}");
        }
    }
    // Each expiry is logged under its own reason code, with surface and tool.
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    for name in ["search_slow", "get_slow_fence"] {
        assert!(
            logs.lines()
                .any(|line| line.contains("read_deadline_exceeded")
                    && line.contains("surface=\"mcp\"")
                    && line.contains(&format!("tool=\"{name}\""))
                    && line.contains("deadline_ms=1000")),
            "{name}: {logs}"
        );
    }
    let result = dispatcher
        .execute("list_in_time", serde_json::json!({}))
        .await
        .unwrap();
    assert_eq!(result["items"], serde_json::json!(["content"]));
    let started = Instant::now();
    let result = dispatcher
        .execute("create_slow", serde_json::json!({}))
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(1500));
    assert_eq!(result["total"], 1);
}
