//! R-O04 measurement, run by hand only: what one embedding call pays for a
//! fresh provider client (client build, TCP and TLS handshake) against a
//! reused one, on a local TLS server. Loopback has no network round trip, so
//! this is the CPU part; a real provider adds about two round trips (TCP and
//! TLS 1.3) per fresh call.
//!
//! ```text
//! openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
//!     -addext subjectAltName=DNS:localhost -keyout DIR/key.pem -out DIR/cert.pem
//! TRANSPORT_PROBE_CERT_DIR=DIR cargo test -p elephant-embeddings --lib -- --ignored \
//!     --nocapture --exact provider_transport::probe::fresh_against_reused_transport
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::cast_precision_loss)]

use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

const CALLS: usize = 200;

/// A keep-alive TLS server answering every POST with one small embedding;
/// counts accepted connections.
fn tls_server(dir: &std::path::Path) -> (u16, Arc<AtomicUsize>) {
    let identity = native_tls::Identity::from_pkcs8(
        &std::fs::read(dir.join("cert.pem")).unwrap(),
        &std::fs::read(dir.join("key.pem")).unwrap(),
    )
    .unwrap();
    let acceptor = Arc::new(native_tls::TlsAcceptor::new(identity).unwrap());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            accepted.fetch_add(1, Ordering::SeqCst);
            let acceptor = acceptor.clone();
            std::thread::spawn(move || {
                let Ok(mut tls) = acceptor.accept(stream) else {
                    return;
                };
                let mut bytes = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let count = match tls.read(&mut chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(count) => count,
                    };
                    bytes.extend_from_slice(&chunk[..count]);
                    let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
                        continue;
                    };
                    let length: usize = String::from_utf8_lossy(&bytes[..end])
                        .lines()
                        .find_map(|line| {
                            line.split_once(':')
                                .filter(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                                .map(|(_, value)| value.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if bytes.len() < end + 4 + length {
                        continue;
                    }
                    bytes.drain(..end + 4 + length);
                    let body = r#"{"data":[{"index":0,"embedding":[0.5,0.5,0.5]}],"model":"m","usage":{"prompt_tokens":7,"total_tokens":7}}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if tls.write_all(response.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, connections)
}

/// The client the governed path builds: redirect-free, here trusting the
/// probe's own certificate.
fn client(certificate: &reqwest::Certificate) -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .add_root_certificate(certificate.clone())
        .build()
        .unwrap()
}

async fn call(client: &reqwest::Client, url: &str) {
    let response = client
        .post(url)
        .header("Authorization", "Bearer probe")
        .json(&serde_json::json!({"model": "m", "input": ["probe"]}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    response.bytes().await.unwrap();
}

fn stats(mut samples: Vec<f64>) -> (f64, f64, f64) {
    samples.sort_by(f64::total_cmp);
    (
        samples[samples.len() / 2],
        samples[samples.len() * 95 / 100],
        samples.iter().sum::<f64>() / samples.len() as f64,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs TRANSPORT_PROBE_CERT_DIR with cert.pem/key.pem; run by hand"]
async fn fresh_against_reused_transport() {
    let dir = std::path::PathBuf::from(
        std::env::var("TRANSPORT_PROBE_CERT_DIR").expect("TRANSPORT_PROBE_CERT_DIR=<dir>"),
    );
    let certificate =
        reqwest::Certificate::from_pem(&std::fs::read(dir.join("cert.pem")).unwrap()).unwrap();
    let (port, connections) = tls_server(&dir);
    let url = format!("https://localhost:{port}/v1/embeddings");
    // Warm the process (TLS library start, DNS) before either arm.
    call(&client(&certificate), &url).await;
    let base = connections.load(Ordering::SeqCst);

    let mut fresh = Vec::new();
    let mut build = Vec::new();
    for _ in 0..CALLS {
        let started = Instant::now();
        let client = client(&certificate);
        build.push(started.elapsed().as_secs_f64() * 1000.0);
        call(&client, &url).await;
        fresh.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    let fresh_connections = connections.load(Ordering::SeqCst) - base;

    let shared = client(&certificate);
    let mut reused = Vec::new();
    for _ in 0..CALLS {
        let started = Instant::now();
        call(&shared, &url).await;
        reused.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    let reused_connections = connections.load(Ordering::SeqCst) - base - fresh_connections;

    let (fresh_p50, fresh_p95, fresh_mean) = stats(fresh);
    let (build_p50, _, build_mean) = stats(build);
    let (reused_p50, reused_p95, reused_mean) = stats(reused);
    eprintln!(
        "transport probe: calls={CALLS} fresh_p50_ms={fresh_p50:.3} fresh_p95_ms={fresh_p95:.3} \
         fresh_mean_ms={fresh_mean:.3} build_p50_ms={build_p50:.3} build_mean_ms={build_mean:.3} \
         reused_p50_ms={reused_p50:.3} reused_p95_ms={reused_p95:.3} reused_mean_ms={reused_mean:.3} \
         saved_p50_ms={:.3} fresh_connections={fresh_connections} reused_connections={reused_connections}",
        fresh_p50 - reused_p50
    );
    assert_eq!(fresh_connections, CALLS);
    assert_eq!(reused_connections, 1);
}
