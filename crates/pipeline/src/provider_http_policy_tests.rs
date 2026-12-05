//! The transport retry policy of the HTTP clients the pinned SDK builds for
//! provider calls.
//!
//! A governed provider call must be one physical request per authorized
//! send. `reqwest` resends a request transparently when an HTTP/2 peer says
//! it did not process it (a refused stream, a graceful GOAWAY); that resend
//! happens below the SDK's retry policy, its events and Recall's
//! authorization callback. These tests drive the SDK's own client builders,
//! the functions its provider adapters call, against a local cleartext
//! HTTP/2 peer that refuses the first stream and would answer a second one,
//! and count the streams that arrive. They show the transport policy of
//! each builder on the locked `reqwest`; that an adapter reaches a given
//! builder is a property of the SDK source and is not shown here.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A cleartext HTTP/2 peer on the loopback interface. It turns the first
/// stream away with RST_STREAM(REFUSED_STREAM), which tells the client the
/// request was not processed, and answers every later stream with 200.
/// Returns its base URL and the count of streams it received.
async fn refusing_peer() -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let streams = Arc::new(AtomicUsize::new(0));
    let received = streams.clone();
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let received = received.clone();
            tokio::spawn(async move {
                let Ok(mut connection) = h2::server::handshake(socket).await else {
                    return;
                };
                while let Some(Ok((_request, mut respond))) = connection.accept().await {
                    if received.fetch_add(1, Ordering::SeqCst) == 0 {
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                        continue;
                    }
                    let response = http::Response::builder().status(200).body(()).unwrap();
                    if let Ok(mut body) = respond.send_response(response, false) {
                        let _ = body.send_data(bytes::Bytes::from_static(b"{}"), true);
                    }
                }
            });
        }
    });
    (base_url, streams)
}

/// Which of the SDK's provider client builders builds the client.
#[derive(Clone, Copy, Debug)]
enum Builder {
    /// `build_http_client_for_base_url`: the client every adapter uses for
    /// a request without a prepared operation check, which is every request
    /// Recall's governed client sends.
    Ordinary,
    /// `build_checked_http_client_for_base_url`.
    Checked,
}

/// Send one POST through a client from `builder` and report whether it
/// succeeded and how many streams the peer received.
async fn send_once(builder: Builder) -> (bool, usize) {
    let (base_url, streams) = refusing_peer().await;
    // The adapters hand the SDK builder a plain `reqwest::Client::builder()`.
    // Prior knowledge only makes the loopback peer speak HTTP/2 without TLS.
    let configured = reqwest::Client::builder()
        .http2_prior_knowledge()
        .timeout(Duration::from_secs(10));
    let client = match builder {
        Builder::Ordinary => {
            meerkat_llm_core::http::build_http_client_for_base_url(configured, &base_url)
        }
        Builder::Checked => {
            meerkat_llm_core::http::build_checked_http_client_for_base_url(configured, &base_url)
        }
    }
    .expect("a provider HTTP client");
    let outcome = client
        .post(format!("{base_url}/v1/responses"))
        .body("{}")
        .send()
        .await;
    // Give a resend, if any, time to arrive before counting.
    tokio::time::sleep(Duration::from_millis(200)).await;
    (
        outcome.is_ok_and(|response| response.status().is_success()),
        streams.load(Ordering::SeqCst),
    )
}

/// Whether the SDK's ORDINARY provider client resends a refused request.
///
/// Upstream it does: the pinned SDK turns `reqwest`'s transparent retries
/// off only on its checked client, and the ordinary one keeps the default
/// policy, which resends an HTTP/2 request the peer refused, so one
/// authorized provider call could be two physical requests. Recall builds
/// against a copy of `meerkat-llm-core` whose ordinary builder disables
/// them too (`vendor/meerkat-llm-core-0.9.18-backport.md`), and the test
/// below holds both clients to a single request. With the unmodified
/// registry crate this constant would have to be `true`.
const ORDINARY_CLIENT_RESENDS_A_REFUSED_REQUEST: bool = false;

#[tokio::test]
async fn a_refused_http2_request_is_sent_once_by_the_checked_sdk_client() {
    // The checked client never resends: one stream, and the refusal is the
    // caller's error.
    let (succeeded, streams) = send_once(Builder::Checked).await;
    assert_eq!(streams, 1, "the checked client must not resend");
    assert!(!succeeded);
}

#[tokio::test]
async fn the_ordinary_sdk_client_and_a_refused_http2_request() {
    let (succeeded, streams) = send_once(Builder::Ordinary).await;
    if ORDINARY_CLIENT_RESENDS_A_REFUSED_REQUEST {
        // Today: the request is resent below the SDK and below Recall, and
        // the caller sees one successful call.
        assert_eq!(streams, 2, "the documented transparent resend");
        assert!(succeeded);
    } else {
        assert_eq!(streams, 1, "the ordinary client must not resend");
        assert!(!succeeded);
    }
}
