/// Every tool error result through the real MCP call path leaves one WARN
/// line with tool, code, retryable and (for an oversize response) its size;
/// a successful call leaves none, and no line carries record content.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the log capture guard alive through every call and assertion."
)]
async fn mcp_tool_errors_are_logged_once_at_warn_without_content(
) -> Result<(), Box<dyn std::error::Error>> {
    use elephant_storage::Repository;
    let captured = crate::read_deadline_tests::Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let storage = StorageClient::new_embedded().await?;
    let entities = elephant_storage::EntityRepository::new(storage.clone());
    let small = entities
        .create(Entity::new(
            base_fields(TableName::Entity, "default", "fixture"),
            EntityType::new("person"),
            "SMALL ENTITY CANARY".into(),
        ))
        .await?;
    let oversize = entities
        .create(Entity::new(
            base_fields(TableName::Entity, "default", "fixture"),
            EntityType::new("person"),
            format!(
                "OVERSIZE CANARY {}",
                "z".repeat(crate::mcp_output::MAX_TOOL_RESPONSE_BYTES)
            ),
        ))
        .await?;
    let signing_key = "test-tool-error-key-0123456789012345";
    let state = Arc::new(McpState::new_with_defaults(
        storage,
        AuthConfig {
            secret: signing_key.into(),
            ..AuthConfig::default()
        },
        "default".into(),
        vec!["default".into()],
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, mcp_routes(state)).await });
    let token = encode(
        &Header::default(),
        &make_claims(Some("default"), &["read:entity"]),
        &EncodingKey::from_secret(signing_key.as_bytes()),
    )?;
    let config =
        StreamableHttpClientTransportConfig::with_uri(format!("http://{addr}/mcp")).auth_header(token);
    let client = ().serve(StreamableHttpClientTransport::from_config(config)).await?;
    let missing = RecordId::new_v4(TableName::Entity);
    let mut outcomes = Vec::new();
    for id in [&small.base.id, &missing, &oversize.base.id] {
        let response = client
            .call_tool(
                CallToolRequestParams::new("get_entity").with_arguments(
                    serde_json::json!({"id": id.to_string()})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await?;
        outcomes.push(response.is_error.unwrap_or(false));
    }
    client.cancel().await?;
    server.abort();
    let _ = server.await;
    assert_eq!(outcomes, vec![false, true, true]);
    let logs = String::from_utf8(captured.0.lock().unwrap().clone())?;
    let lines: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("mcp_tool_error"))
        .collect();
    assert_eq!(lines.len(), 2, "{logs}");
    for line in &lines {
        assert!(line.contains("WARN"), "{line}");
        assert!(line.contains("tool=get_entity"), "{line}");
    }
    assert!(lines[0].contains("error_code=not_found"), "{}", lines[0]);
    assert!(lines[0].contains("retryable=Some(false)"), "{}", lines[0]);
    assert!(lines[0].contains("response_bytes=None"), "{}", lines[0]);
    assert!(lines[1].contains("error_code=payload_too_large"), "{}", lines[1]);
    let bytes: usize = lines[1]
        .split("response_bytes=Some(")
        .nth(1)
        .and_then(|rest| rest.split(')').next())
        .ok_or("no response_bytes")?
        .parse()?;
    assert!(bytes > crate::mcp_output::MAX_TOOL_RESPONSE_BYTES, "{bytes}");
    assert!(!logs.contains("CANARY"), "{logs}");
    assert!(!logs.contains(&missing.to_string()), "{logs}");
    Ok(())
}

/// Legacy `ok:false` envelopes, runtime-tool text refusals and protocol
/// errors are logged too, by code only.
#[test]
fn legacy_runtime_and_protocol_tool_errors_are_logged_by_code_only() {
    let captured = crate::read_deadline_tests::Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let legacy = legacy_response_error(&serde_json::json!({
            "ok": false, "error": "LEGACY CANARY details", "error_code": "forbidden_space"
        }))
        .unwrap();
        log_tool_error("legacy_tool", &Ok(public_tool_error(legacy)), None);
        log_tool_error(
            "configure_runtime",
            &Ok(CallToolResult::error(vec![Content::text(
                "RUNTIME CANARY refusal",
            )])),
            None,
        );
        log_tool_error(
            "initialize_runtime",
            &Err(rmcp::ErrorData::invalid_params("PROTOCOL CANARY", None)),
            None,
        );
        log_tool_error(
            "get_entity",
            &Ok(CallToolResult::success(vec![Content::text("ok")])),
            None,
        );
    });
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("mcp_tool_error"))
        .collect();
    assert_eq!(lines.len(), 3, "{logs}");
    assert!(lines[0].contains("tool=legacy_tool"), "{}", lines[0]);
    assert!(lines[0].contains("error_code=forbidden_space"), "{}", lines[0]);
    assert!(lines[0].contains("retryable=Some(false)"), "{}", lines[0]);
    assert!(lines[1].contains("tool=configure_runtime"), "{}", lines[1]);
    assert!(lines[1].contains("error_code=unclassified"), "{}", lines[1]);
    assert!(lines[2].contains("tool=initialize_runtime"), "{}", lines[2]);
    assert!(lines[2].contains("error_code=protocol"), "{}", lines[2]);
    assert!(lines[2].contains("rpc_code=-32602"), "{}", lines[2]);
    assert!(!logs.contains("CANARY"), "{logs}");
}

/// The dispatcher's typed oversize refusal keeps the exact public error the
/// client saw before it carried a size.
#[test]
fn an_oversize_dispatcher_response_keeps_its_public_refusal() {
    let error = classify_mcp_error(elephant_mcp::McpError::ResponseTooLarge { bytes: 300_000 });
    assert_eq!(
        error,
        elephant_types::public_error::PublicError::new(
            elephant_types::public_error::ErrorCode::PayloadTooLarge,
            "Tool response exceeds 262144 bytes; request a smaller page",
        )
    );
}
