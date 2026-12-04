//! The configurable read deadline on the REST path and in the runtime
//! configuration.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::significant_drop_tightening
)]
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    middleware,
    response::Response,
    routing::{get, post},
    Json, Router,
};
use elephant_storage::StorageClient;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::runtime::{ElephantConfig, ReadDeadlineSecs, RuntimeManager};

async fn slow_read() -> Json<Value> {
    tokio::time::sleep(Duration::from_secs(10)).await;
    Json(json!({"results": ["partial"], "total": 1, "next_cursor": "c"}))
}

async fn slow_fence() -> Json<Value> {
    elephant_storage::read_eligibility::delay_final_fence_for_test(Duration::from_secs(10));
    Json(json!({"results": ["assembled in time"], "total": 1, "next_cursor": "c"}))
}

async fn in_time() -> Json<Value> {
    Json(json!({"results": ["complete"], "total": 1}))
}

async fn slow_write() -> StatusCode {
    tokio::time::sleep(Duration::from_millis(1500)).await;
    StatusCode::CREATED
}

async fn router(deadline_secs: u64) -> Router {
    let storage = StorageClient::new_embedded().await.unwrap();
    let runtime = Arc::new(RuntimeManager::new_preconfigured(storage));
    runtime.set_read_deadline_for_tests(deadline_secs).await;
    Router::new()
        .route("/v1/test/slow-read", get(slow_read))
        .route("/v1/test/slow-fence", get(slow_fence))
        .route("/v1/test/in-time", get(in_time))
        .route("/v1/assertions/search", post(slow_read))
        .route("/v1/test/slow-write", post(slow_write))
        // A barrier owner: returns before the ordinary fenced path.
        .route("/v1/system/snapshot/export", post(slow_write))
        .layer(middleware::from_fn_with_state(
            runtime,
            crate::runtime_access::enforce_runtime_access,
        ))
}

async fn call(app: Router, method: &str, path: &str) -> (Response, Duration) {
    let started = Instant::now();
    let response = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    (response, started.elapsed())
}

async fn json_body(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 1_000_000).await.unwrap()).unwrap()
}

/// Covered reads that miss the deadline answer a typed, retryable 503 with no
/// content, totals or cursors: a slow handler (GET and a classified POST
/// search) and a slow final fence after an in-time handler.
#[tokio::test]
async fn a_covered_read_past_its_deadline_is_a_typed_unavailable_without_content() {
    let app = router(1).await;
    for (method, path) in [
        ("GET", "/v1/test/slow-read"),
        ("POST", "/v1/assertions/search"),
        ("GET", "/v1/test/slow-fence"),
    ] {
        let expiries = elephant_storage::read_eligibility::read_deadline_expiries();
        let (response, elapsed) = call(app.clone(), method, path).await;
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {path}"
        );
        // Counted under its own internal reason, apart from other unavailables.
        assert!(
            elephant_storage::read_eligibility::read_deadline_expiries() > expiries,
            "{method} {path}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "{method} {path} {elapsed:?}"
        );
        let body = json_body(response).await;
        assert_eq!(body["error_code"], "unavailable", "{method} {path}");
        assert_eq!(body["retryable"], true, "{method} {path}");
        assert!(
            body["message"]
                .as_str()
                .unwrap()
                .contains("Read deadline exceeded"),
            "{body}"
        );
        for key in ["results", "total", "next_cursor"] {
            assert!(body.get(key).is_none(), "{method} {path} {key}");
        }
    }
}

/// An in-time read is unchanged; a mutation and a barrier owner that run past
/// the read deadline are not timed by it.
#[tokio::test]
async fn in_time_reads_mutations_and_barrier_owners_keep_their_outcomes() {
    let app = router(1).await;
    let (response, _) = call(app.clone(), "GET", "/v1/test/in-time").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["results"], json!(["complete"]));
    for path in ["/v1/test/slow-write", "/v1/system/snapshot/export"] {
        let (response, elapsed) = call(app.clone(), "POST", path).await;
        assert_eq!(response.status(), StatusCode::CREATED, "{path}");
        assert!(elapsed >= Duration::from_millis(1500), "{path}");
    }
}

/// The deadline is whole seconds in 1..=300; zero, larger, negative,
/// fractional and non-numeric values are refused by the config parser, and
/// an absent value is the 30 s default.
#[test]
fn read_deadline_configuration_is_validated() {
    let config = |runtime: &str| {
        toml::from_str::<ElephantConfig>(&format!(
            "[runtime]\nmode = \"local_memory\"\ningest_enabled = false\n{runtime}\n\n\
             [storage]\nbackend = \"elephant-db\"\n\n\
             [extractor]\nprovider = \"none\"\nrequired = false\nmcp_url = \"http://127.0.0.1:1/mcp\"\n\
             model = \"m\"\ntimeout_secs = 30\n"
        ))
    };
    let default = config("").unwrap();
    assert_eq!(
        default.runtime.read_deadline_secs.duration(),
        Duration::from_secs(30)
    );
    for (value, secs) in [("1", 1), ("45", 45), ("300", 300)] {
        let parsed = config(&format!("read_deadline_secs = {value}")).unwrap();
        assert_eq!(
            parsed.runtime.read_deadline_secs.duration(),
            Duration::from_secs(secs)
        );
        let saved = toml::to_string(&parsed).unwrap();
        assert!(
            saved.contains(&format!("read_deadline_secs = {secs}")),
            "{saved}"
        );
    }
    for value in [
        "0",
        "301",
        "18446744073709551615",
        "-1",
        "1.5",
        "\"30\"",
        "true",
    ] {
        let error = config(&format!("read_deadline_secs = {value}"))
            .expect_err(value)
            .to_string();
        assert!(error.contains("read_deadline_secs"), "{value}: {error}");
    }
    assert!(ReadDeadlineSecs::try_from(0).is_err());
    assert!(ReadDeadlineSecs::try_from(301).is_err());
    assert_eq!(
        ReadDeadlineSecs::try_from(300).unwrap().duration(),
        Duration::from_secs(300)
    );
}

#[derive(Clone, Default)]
pub struct Captured(pub Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Self;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// An expiry is logged under its own internal reason code (and surface and
/// route), distinguishable from every other `unavailable` outcome.
#[tokio::test]
async fn a_read_deadline_expiry_is_logged_under_its_own_reason() {
    let captured = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let (response, _) = call(router(1).await, "GET", "/v1/test/slow-read").await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let line = logs
        .lines()
        .find(|line| line.contains("read_deadline_exceeded"))
        .unwrap_or_else(|| panic!("no expiry event in {logs}"));
    for field in [
        "surface=\"rest\"",
        "method=GET",
        "route=/v1/test/slow-read",
        "deadline_ms=1000",
        "expiries_total=",
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
}

/// A covered read its final fence refused (a source changed while it was
/// assembled) is re-read fresh with the same request, body included, within
/// the same deadline; after the last attempt the refusal stays the typed
/// retryable `NotReady` without content.
#[tokio::test]
async fn a_fence_refused_read_is_reread_with_its_request() {
    use elephant_storage::Repository;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let storage = StorageClient::new_embedded().await.unwrap();
    let source = elephant_storage::SourceRepository::new(storage.clone())
        .create(elephant_types::records::Source::new(
            elephant_types::records::base::BaseFields::new(
                elephant_types::RecordId::new_v4(elephant_types::TableName::Source),
                "default".into(),
                "test".into(),
            ),
            elephant_types::records::SourceType::Manual,
            "observed".into(),
        ))
        .await
        .unwrap();
    let attempts = elephant_storage::read_eligibility::READ_FENCE_ATTEMPTS;
    for refuse in [1, attempts] {
        let runtime = Arc::new(RuntimeManager::new_preconfigured(storage.clone()));
        runtime.set_read_deadline_for_tests(30).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let (handler_storage, handler_source, handler_calls) =
            (storage.clone(), source.clone(), calls.clone());
        let app = Router::new()
            .route(
                "/v1/assertions/search",
                post(move |body: String| {
                    let (storage, source, calls) = (
                        handler_storage.clone(),
                        handler_source.clone(),
                        handler_calls.clone(),
                    );
                    async move {
                        let attempt = calls.fetch_add(1, Ordering::SeqCst);
                        let sources = elephant_storage::SourceRepository::new(storage.clone());
                        let current = sources
                            .get("default", &source.base.id)
                            .await
                            .unwrap()
                            .unwrap();
                        let reader =
                            elephant_storage::read_eligibility::ReadEligibility::new(storage);
                        assert!(reader.source(&current, &|_| true).await.unwrap());
                        if attempt < refuse {
                            let mut changed = current;
                            changed.uri = Some(format!("changed during read {attempt}"));
                            changed.base.updated_at += chrono::Duration::seconds(5);
                            sources
                                .update("default", &source.base.id, changed)
                                .await
                                .unwrap();
                        }
                        Json(json!({"attempt": attempt, "body": body}))
                    }
                }),
            )
            .layer(middleware::from_fn_with_state(
                runtime,
                crate::runtime_access::enforce_runtime_access,
            ));
        let body = r#"{"query":"school","limit":10}"#;
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .header("content-length", body.len())
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        if refuse == 1 {
            assert_eq!(response.status(), StatusCode::OK);
            let json = json_body(response).await;
            assert_eq!(json["attempt"], 1);
            assert_eq!(json["body"], body, "the re-read gets the original body");
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        } else {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let json = json_body(response).await;
            assert_eq!(json["error_code"], "not_ready");
            assert!(json.get("attempt").is_none());
            assert_eq!(calls.load(Ordering::SeqCst), attempts);
        }
    }
}
