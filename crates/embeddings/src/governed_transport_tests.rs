// Included in governed::tests. R-O04: provider calls reuse one transport, so
// a run of embeddings pays one connection setup, not one per call.

/// A keep-alive loopback provider: counts accepted connections and requests
/// and answers every request with one 3-dimension embedding.
fn keep_alive_provider(
    listener: tokio::net::TcpListener,
) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let connections = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let (accepted, served) = (connections.clone(), requests.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let served = served.clone();
            tokio::spawn(async move {
                let mut bytes = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let Ok(count) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if count == 0 {
                        return;
                    }
                    bytes.extend_from_slice(&chunk[..count]);
                    assert!(bytes.len() <= 64 * 1024);
                    let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    let length: usize = headers
                        .lines()
                        .find_map(|line| {
                            line.split_once(':')
                                .filter(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                                .map(|(_, value)| value.trim().parse().unwrap())
                        })
                        .unwrap();
                    if bytes.len() < end + 4 + length {
                        continue;
                    }
                    assert!(bytes.starts_with(b"POST /v1/embeddings"));
                    bytes.drain(..end + 4 + length);
                    served.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"data":[{"index":0,"embedding":[0.5,0.5,0.5]}],"model":"test-embed","usage":{"prompt_tokens":7,"total_tokens":7}}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if socket.write_all(response.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (connections, requests)
}

#[tokio::test]
async fn a_run_of_embeddings_reuses_one_provider_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let approval = Arc::new(approval(format!(
        "http://{}/v1",
        listener.local_addr().unwrap()
    )));
    let (connections, requests) = keep_alive_provider(listener);
    let provider = provider(&approval);
    for _ in 0..5 {
        provider
            .embed(&["loopback fixture".into()])
            .await
            .unwrap();
    }
    drop(provider);
    assert_eq!(requests.load(Ordering::SeqCst), 5);
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "five embeddings in a row opened one connection each"
    );
}

#[tokio::test]
async fn fresh_handles_of_one_service_share_its_provider_client() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let approval = Arc::new(approval(format!(
        "http://{}/v1",
        listener.local_addr().unwrap()
    )));
    let (connections, requests) = keep_alive_provider(listener);
    let transports = Arc::new(crate::provider_transport::ProviderTransports::default());
    // A fresh governed handle per read, as the pipeline dispatch builds one.
    for _ in 0..5 {
        provider(&approval)
            .with_transports(transports.clone())
            .embed(&["loopback fixture".into()])
            .await
            .unwrap();
    }
    assert_eq!(requests.load(Ordering::SeqCst), 5);
    assert_eq!(transports.constructions(), 1);
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_credential_change_gets_a_new_client_and_a_revocation_none() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (connections, requests) = keep_alive_provider(listener);
    let transports = Arc::new(crate::provider_transport::ProviderTransports::default());
    let embed = |approval: Arc<Approval>| {
        let transports = transports.clone();
        async move {
            provider(&approval)
                .with_transports(transports)
                .embed(&["loopback fixture".into()])
                .await
        }
    };
    let first = Arc::new(approval(endpoint.clone()));
    embed(first.clone()).await.unwrap();
    embed(first.clone()).await.unwrap();
    assert_eq!(transports.constructions(), 1);

    let mut rotated = approval(endpoint);
    rotated
        .space
        .processing
        .connections
        .get_mut("c")
        .unwrap()
        .credential_generation = 2;
    let rotated = Arc::new(rotated);
    embed(rotated.clone()).await.unwrap();
    assert_eq!(transports.constructions(), 2, "a rotated credential reuses nothing");
    assert_eq!(connections.load(Ordering::SeqCst), 2);
    embed(rotated.clone()).await.unwrap();
    assert_eq!(transports.constructions(), 2);

    // Revoked: authority fails first; no client is built and nothing is sent.
    let handle = provider(&rotated).with_transports(transports.clone());
    rotated.revoked.store(true, Ordering::SeqCst);
    assert!(handle.embed(&["loopback fixture".into()]).await.is_err());
    drop(handle);
    assert_eq!(transports.constructions(), 2);
    assert_eq!(requests.load(Ordering::SeqCst), 4);
}

/// One request through `client`, read to the end so its connection returns
/// to the pool.
async fn post(client: &reqwest::Client, endpoint: &str) {
    let response = client
        .post(format!("{endpoint}/embeddings"))
        .json(&serde_json::json!({"model": "test-embed", "input": ["loopback fixture"]}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    response.bytes().await.unwrap();
}

#[tokio::test]
async fn a_concurrent_first_caller_shares_the_kept_client() {
    use crate::provider_transport::{ProviderTransports, TransportKey};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (connections, requests) = keep_alive_provider(listener);
    let binding = approval(endpoint.clone())
        .space
        .authorize("a", ModelOperation::QueryEmbedding, None)
        .unwrap();
    let transports = ProviderTransports::default();
    // Both first calls missed the cache and built a client; the second to
    // keep gets the first one's.
    let first = transports
        .keep(TransportKey::of(&binding), ProviderTransports::build().unwrap())
        .unwrap();
    let second = transports
        .keep(TransportKey::of(&binding), ProviderTransports::build().unwrap())
        .unwrap();
    let later = transports.client(&binding).unwrap();
    assert_eq!(transports.constructions(), 1);
    for client in [&first, &second, &later] {
        post(client, &endpoint).await;
    }
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "the racing callers got separate connection pools"
    );
}

#[tokio::test]
async fn first_callers_on_many_threads_share_one_client() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (connections, requests) = keep_alive_provider(listener);
    let binding = approval(endpoint.clone())
        .space
        .authorize("a", ModelOperation::QueryEmbedding, None)
        .unwrap();
    let transports = crate::provider_transport::ProviderTransports::default();
    let start = std::sync::Barrier::new(8);
    let clients: Vec<reqwest::Client> = std::thread::scope(|scope| {
        let callers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    transports.client(&binding).unwrap()
                })
            })
            .collect();
        callers
            .into_iter()
            .map(|caller| caller.join().unwrap())
            .collect()
    });
    assert_eq!(transports.constructions(), 1);
    for client in &clients {
        post(client, &endpoint).await;
    }
    assert_eq!(requests.load(Ordering::SeqCst), 8);
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}
