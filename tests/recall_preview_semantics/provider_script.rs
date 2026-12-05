//! Scripted loopback provider for offline end-to-end extraction tests.
//!
//! A local HTTP stand-in for the generation endpoint that the extractor and
//! the independent support verifier call. Production binding resolution,
//! credentials, HTTP clients, response parsing, receipts and usage accounting
//! stay active; only the provider's answers are fixed in advance. The answers
//! are test input, never evidence of model quality.
//!
//! Two roles are told apart by the model name of the physical request: a
//! model ending in [`SUPPORT_MODEL_SUFFIX`] is the support verifier, every
//! other model is the extractor (see `grounded_stage_tests::Fixture`, which
//! approves exactly these two profiles on one connection). Each role answers
//! from its own queue, one reply per physical call, in order. A call beyond
//! the end of its queue is refused and recorded as a failure, so an unplanned
//! retry can never pass unnoticed.
//!
//! A support request that carries a `request_id` is a correlated request:
//! the answer of [`Reply::Output`] then echoes that id, as a real verifier
//! does, unless the scripted answer names a `request_id` itself.
//! [`Reply::Verbatim`] is never completed, so a test can answer without an
//! id or with the id of another request.
//!
//! Both wire formats of the governed clients are served: Anthropic
//! (`POST .../messages`) and `OpenAI` (`POST .../responses`), as server-sent
//! events.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use axum::extract::{rejection::JsonRejection, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

/// Model-name suffix of the support verifier profile.
pub const SUPPORT_MODEL_SUFFIX: &str = "-independent-support";
/// Input tokens reported for every answered call.
pub const INPUT_TOKENS_PER_CALL: u64 = 100;
/// Output tokens reported for every answered call.
pub const OUTPUT_TOKENS_PER_CALL: u64 = 50;
/// Tokens charged for every answered call.
pub const TOKENS_PER_CALL: u64 = INPUT_TOKENS_PER_CALL + OUTPUT_TOKENS_PER_CALL;

/// Which model role a physical call belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The extractor proposing claims.
    Extraction,
    /// The independent support verifier.
    Support,
}

/// One scripted provider answer.
#[derive(Debug, Clone)]
pub enum Reply {
    /// The model's final structured output, sent as its text.
    Output(Value),
    /// An HTTP error with this status and JSON body.
    Status(u16, Value),
    /// The model's final text, sent as written; an empty text is a call
    /// that produced no output.
    Text(String),
    /// A final structured output sent exactly as written: the request id of
    /// a correlated support request is not added to it.
    Verbatim(Value),
}

impl Reply {
    /// A verifier answer with exactly these `(index, supported)` decisions,
    /// in this order. Nothing is checked or completed: a duplicate, missing
    /// or foreign index is sent as written.
    #[must_use]
    pub fn decisions(decisions: &[(usize, bool)]) -> Self {
        Self::Output(
            json!({"decisions": decisions.iter().map(|(index, supported)| {
            json!({"index": index, "supported": supported})
        }).collect::<Vec<_>>()}),
        )
    }

    /// As [`Reply::decisions`], each decision also carrying `occurrence`
    /// (the verifier schema when the occurrence rule is on).
    #[must_use]
    pub fn occurrence_decisions(decisions: &[(usize, bool, bool)]) -> Self {
        Self::Output(
            json!({"decisions": decisions.iter().map(|(index, supported, occurrence)| {
                json!({"index": index, "supported": supported, "occurrence": occurrence})
            }).collect::<Vec<_>>()}),
        )
    }
}

/// One physical request as the provider received it.
#[derive(Debug, Clone)]
pub struct Call {
    /// Role derived from the model name; `None` when the request was refused
    /// before a role could be read.
    pub role: Option<Role>,
    /// HTTP method.
    pub method: String,
    /// Request path.
    pub path: String,
    /// The `authorization` or `x-api-key` header.
    pub credential: String,
    /// Parsed JSON body (`Null` when it was not JSON).
    pub body: Value,
    /// The verifier candidates found in a support request: the bare array of
    /// the quote-only contract or the `candidates` of the document contract.
    pub candidates: Option<Vec<Value>>,
    /// The object enclosing the candidates of a support request, if any:
    /// the document contract, or the correlated quote-only request.
    pub support_input: Option<Value>,
    /// The `request_id` of a correlated support request.
    pub request_id: Option<String>,
}

/// A support call held open until the test releases it.
#[derive(Debug, Clone)]
pub struct Hold {
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

impl Hold {
    /// Wait until the held support request has reached the provider.
    pub async fn entered(&self) {
        if let Ok(permit) = self.entered.acquire().await {
            permit.forget();
        }
    }

    /// Let the held support request receive its scripted answer.
    pub fn release(&self) {
        self.release.add_permits(1);
    }
}

#[derive(Debug, Default)]
struct State_ {
    extraction: VecDeque<Reply>,
    support: VecDeque<Reply>,
    hold: Option<Hold>,
    calls: Vec<Call>,
    failures: Vec<String>,
}

/// The running loopback provider.
#[derive(Debug)]
pub struct ScriptedProvider {
    /// Versioned base URL (`http://127.0.0.1:<port>/v1`).
    pub endpoint: String,
    state: Arc<Mutex<State_>>,
    task: JoinHandle<()>,
}

impl Drop for ScriptedProvider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl ScriptedProvider {
    /// Bind a private loopback port and serve the two scripts.
    ///
    /// # Panics
    /// When no loopback port can be bound.
    pub async fn start(extraction: Vec<Reply>, support: Vec<Reply>) -> Self {
        let state = Arc::new(Mutex::new(State_ {
            extraction: extraction.into(),
            support: support.into(),
            ..State_::default()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("private loopback provider port");
        let endpoint = format!(
            "http://{}/v1",
            listener.local_addr().expect("bound loopback address")
        );
        let router = Router::new().fallback(dispatch).with_state(state.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Self {
            endpoint,
            state,
            task,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State_> {
        self.state.lock().expect("scripted provider lock")
    }

    /// Append answers for later extraction calls.
    pub fn push_extraction(&self, replies: Vec<Reply>) {
        self.state().extraction.extend(replies);
    }

    /// Append answers for later support calls.
    pub fn push_support(&self, replies: Vec<Reply>) {
        self.state().support.extend(replies);
    }

    /// Hold the next support call open after it arrives, before it is
    /// answered. The request is recorded when it arrives.
    #[must_use]
    pub fn hold_next_support(&self) -> Hold {
        let hold = Hold {
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
        };
        self.state().hold = Some(hold.clone());
        hold
    }

    /// Every physical request so far, in arrival order.
    #[must_use]
    pub fn calls(&self) -> Vec<Call> {
        self.state().calls.clone()
    }

    /// Requests of one role, in arrival order.
    #[must_use]
    pub fn calls_of(&self, role: Role) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|call| call.role == Some(role))
            .collect()
    }

    /// `(extraction calls, support calls)` so far.
    ///
    /// # Panics
    /// When any request was unexpected: wrong method, path, body or
    /// credential, or a call beyond the end of its script.
    #[must_use]
    pub fn counts(&self) -> (usize, usize) {
        let failures = self.failures();
        assert!(
            failures.is_empty(),
            "unexpected provider traffic: {failures:?}"
        );
        (
            self.calls_of(Role::Extraction).len(),
            self.calls_of(Role::Support).len(),
        )
    }

    /// Unanswered scripted replies `(extraction, support)`.
    #[must_use]
    pub fn remaining(&self) -> (usize, usize) {
        let extraction = self.state().extraction.len();
        let support = self.state().support.len();
        (extraction, support)
    }

    /// Unexpected requests recorded so far (empty in a clean run).
    #[must_use]
    pub fn failures(&self) -> Vec<String> {
        self.state().failures.clone()
    }
}

/// The verifier candidates inside a support request body, with the enclosing
/// document-contract object when there is one. The candidates travel as JSON
/// text inside the user message of either wire format.
#[must_use]
pub fn find_support_candidates(value: &Value) -> Option<(Vec<Value>, Option<Value>)> {
    fn rows(value: &Value) -> Option<Vec<Value>> {
        let rows = value.as_array()?;
        (!rows.is_empty()
            && rows.iter().all(|row| {
                row["index"].as_u64().is_some()
                    && row["claim"].is_object()
                    && row["quote"].is_string()
            }))
        .then(|| rows.clone())
    }
    match value {
        Value::String(text) => {
            let parsed: Value = serde_json::from_str(text).ok()?;
            if let Some(found) = rows(&parsed) {
                return Some((found, None));
            }
            let found = rows(parsed.get("candidates")?)?;
            Some((found, Some(parsed)))
        }
        Value::Array(values) => values.iter().find_map(find_support_candidates),
        Value::Object(values) => values.values().find_map(find_support_candidates),
        _ => None,
    }
}

/// Whether any string inside `value` contains `needle`.
#[must_use]
pub fn contains_text(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(text) => text.contains(needle),
        Value::Array(values) => values.iter().any(|value| contains_text(value, needle)),
        Value::Object(values) => values.values().any(|value| contains_text(value, needle)),
        _ => false,
    }
}

/// Whether the request names `field` as a quoted JSON field anywhere,
/// including inside a schema or prompt that travels as text.
#[must_use]
pub fn names_field(value: &Value, field: &str) -> bool {
    let text = value.to_string();
    text.contains(&format!("\"{field}\"")) || text.contains(&format!("\\\"{field}\\\""))
}

fn refused(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"type":"error","error":{"type":"invalid_request_error","message":message}})),
    )
        .into_response()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "One lock scope records the request and takes its scripted answer together"
)]
async fn dispatch(
    State(state): State<Arc<Mutex<State_>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let body = body.map_or(Value::Null, |Json(value)| value);
    let credential = headers
        .get("authorization")
        .or_else(|| headers.get("x-api-key"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let model = body.get("model").and_then(Value::as_str).map(str::to_owned);
    let well_formed = method == Method::POST
        && (uri.path().ends_with("/messages") || uri.path().ends_with("/responses"))
        && body.is_object()
        && !credential.is_empty();
    let role = model.as_deref().filter(|_| well_formed).map(|model| {
        if model.ends_with(SUPPORT_MODEL_SUFFIX) {
            Role::Support
        } else {
            Role::Extraction
        }
    });
    let found = (role == Some(Role::Support))
        .then(|| find_support_candidates(&body))
        .flatten();
    let request_id = found
        .as_ref()
        .and_then(|(_, input)| input.as_ref())
        .and_then(|input| input.get("request_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    // Record every request before answering it: a refused or malformed
    // request still counts as outbound traffic.
    let (reply, hold) = {
        let mut state = state.lock().expect("scripted provider lock");
        state.calls.push(Call {
            role,
            method: method.to_string(),
            path: uri.path().to_owned(),
            credential,
            body: body.clone(),
            candidates: found.as_ref().map(|(rows, _)| rows.clone()),
            support_input: found.as_ref().and_then(|(_, input)| input.clone()),
            request_id: request_id.clone(),
        });
        let Some(role) = role else {
            state
                .failures
                .push(format!("unexpected request: {method} {}", uri.path()));
            return refused("scripted provider refused the request");
        };
        if role == Role::Support && found.is_none() {
            state
                .failures
                .push("support request carried no candidates".into());
            return refused("candidate input missing");
        }
        let queue = match role {
            Role::Extraction => &mut state.extraction,
            Role::Support => &mut state.support,
        };
        let Some(reply) = queue.pop_front() else {
            state.failures.push(format!("unscripted {role:?} call"));
            return refused("scripted provider has no further answer");
        };
        let hold = (role == Role::Support).then(|| state.hold.take()).flatten();
        (reply, hold)
    };
    if let Some(hold) = hold {
        hold.entered.add_permits(1);
        if let Ok(permit) = hold.release.acquire().await {
            permit.forget();
        }
    }
    match reply {
        Reply::Output(mut output) => {
            if let (Some(id), Some(answer)) = (request_id, output.as_object_mut()) {
                answer.entry("request_id").or_insert_with(|| json!(id));
            }
            text_response(
                &uri,
                model.as_deref().unwrap_or_default(),
                &output.to_string(),
            )
        }
        Reply::Text(text) => text_response(&uri, model.as_deref().unwrap_or_default(), &text),
        Reply::Verbatim(output) => text_response(
            &uri,
            model.as_deref().unwrap_or_default(),
            &output.to_string(),
        ),
        Reply::Status(status, body) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(body),
        )
            .into_response(),
    }
}

/// The provider stream answering one call with `text`.
fn text_response(uri: &Uri, model: &str, text: &str) -> Response {
    let events = if uri.path().ends_with("/messages") {
        vec![
            json!({"type":"message_start","message":{"id":"scripted-message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":INPUT_TOKENS_PER_CALL,"output_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":OUTPUT_TOKENS_PER_CALL}}),
            json!({"type":"message_stop"}),
        ]
    } else {
        vec![
            json!({"type":"response.output_text.delta","delta":text}),
            json!({"type":"response.completed","response":{"id":"scripted-response","status":"completed","output":[{"id":"scripted-message","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}],"usage":{"input_tokens":INPUT_TOKENS_PER_CALL,"output_tokens":OUTPUT_TOKENS_PER_CALL}}}),
        ]
    };
    let mut stream = String::new();
    for event in &events {
        let _ = std::fmt::Write::write_fmt(&mut stream, format_args!("data: {event}\n\n"));
    }
    ([("content-type", "text/event-stream")], stream).into_response()
}
