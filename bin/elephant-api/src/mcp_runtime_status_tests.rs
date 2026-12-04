//! Runtime status and the warm-up report: a status reader bound to one space
//! receives the process-wide readiness fields; the per-space entries go only
//! to a caller whose authority is process-wide: no space, no subject allowlist.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::significant_drop_tightening
)]
use super::*;
use elephant_storage::{Repository, SpaceConfigRepository};
use elephant_types::records::SpaceConfig;
use elephant_types::{RecordId, TableName};

async fn space(storage: &StorageClient, space_id: &str) {
    let config: SpaceConfig = serde_json::from_value(serde_json::json!({
        "id": RecordId::new_v4(TableName::SpaceConfig),
        "space_id": space_id,
        "created_at": chrono::Utc::now(), "updated_at": chrono::Utc::now(),
        "created_by": "test", "provenance": {},
        "security": {"policy_id": "default", "level": 0, "labels": [], "handling": []},
        "subjects": [], "subjects_state": "complete",
        "embedding_provider": "fake", "embedding_model": "warm-model", "embedding_dims": 4
    }))
    .unwrap();
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .unwrap();
}

fn caller(space_id: &str, scopes: &[&str]) -> AbacPrincipal {
    AbacPrincipal {
        space_id: space_id.into(),
        scopes: scopes.iter().map(|scope| (*scope).to_owned()).collect(),
        clearances: Vec::new(),
        subject_allowlist: None,
        purpose: HashSet::new(),
    }
}

async fn status(state: &McpState, principal: Option<&AbacPrincipal>) -> Value {
    let result = handle_runtime_tool(
        state,
        TOOL_GET_RUNTIME_STATUS,
        Value::Object(serde_json::Map::new()),
        principal,
    )
    .await
    .unwrap();
    assert_ne!(result.is_error, Some(true), "{result:?}");
    let text = result
        .content
        .first()
        .and_then(|content| content.as_text())
        .expect("status is text");
    serde_json::from_str(&text.text).unwrap()
}

#[tokio::test]
async fn a_status_reader_bound_to_one_space_gets_process_wide_warmup_fields_only() {
    let storage = StorageClient::new_embedded().await.unwrap();
    space(&storage, "alpha").await;
    space(&storage, "beta").await;
    let runtime = Arc::new(RuntimeManager::new_preconfigured(storage));
    runtime.require_warmup();
    runtime.start_warmup().await.unwrap();
    assert_eq!(runtime.warmup_report().spaces.len(), 2);
    let state = McpState::new_managed(runtime, AuthConfig::default());

    // Bound to one of the two spaces, with each scope that admits status.
    for scopes in [
        &["read:status"][..],
        &["read:space_config"][..],
        &["read:system"][..],
        &["*"][..],
    ] {
        let confined = status(&state, Some(&caller("alpha", scopes))).await;
        let warmup = confined["warmup"].as_object().expect("warm-up fields");
        assert_eq!(
            warmup
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from(["elapsed_ms", "state", "warmup_capped"]),
            "{scopes:?}"
        );
        assert_eq!(warmup["state"], "warm", "{scopes:?}");
        assert_eq!(warmup["warmup_capped"], false, "{scopes:?}");
    }

    // A status reader bound to no space, without system authority: the same.
    let plain = status(&state, Some(&caller("", &["read:status"]))).await;
    assert!(plain["warmup"].get("spaces").is_none());

    // System scopes with no space but with a subject allowlist, empty or
    // not: the process-wide fields only.
    let listed = RecordId::new_v4(TableName::Entity);
    for scopes in [&["read:system"][..], &["*"][..]] {
        for allowlist in [HashSet::new(), HashSet::from([listed.clone()])] {
            let mut restricted = caller("", scopes);
            restricted.subject_allowlist = Some(allowlist.clone());
            let seen = status(&state, Some(&restricted)).await;
            let warmup = seen["warmup"].as_object().expect("warm-up fields");
            assert!(
                warmup.get("spaces").is_none(),
                "{scopes:?} with {} listed subjects",
                allowlist.len()
            );
            assert_eq!(warmup["state"], "warm", "{scopes:?}");
        }
    }

    // Process-wide system authority (no space, no allowlist) receives the
    // per-space entries.
    for scopes in [&["read:system"][..], &["*"][..]] {
        let operator = status(&state, Some(&caller("", scopes))).await;
        assert_eq!(
            operator["warmup"]["spaces"].as_array().map(Vec::len),
            Some(2),
            "{scopes:?}"
        );
    }
}
