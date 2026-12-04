//! Public adapter authorization and summary privacy over real embedded planning.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_storage::{
    DocNodeRepository, DocRepository, DocRevisionRepository, EntityRepository, Repository,
};
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{BaseFields, Doc, DocNode, DocRevision, Entity, SpaceConfig};
use elephant_types::Link;
use elephant_types::{RecordId, TableName};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
fn principal(scopes: &[&str], clearance: bool) -> elephant_policy::Principal {
    elephant_policy::Principal {
        space_id: "plan-auth".into(),
        scopes: scopes.iter().map(|s| (*s).into()).collect(),
        clearances: if clearance {
            vec![elephant_policy::Clearance {
                policy_id: "default".into(),
                max_level: 0,
                labels: HashSet::new(),
                handling_allow: HashSet::new(),
            }]
        } else {
            vec![]
        },
        subject_allowlist: None,
        purpose: HashSet::new(),
    }
}
fn base(table: TableName) -> BaseFields {
    BaseFields::new(
        RecordId::new_v4(table),
        "plan-auth".into(),
        "fixture".into(),
    )
}
fn request() -> Value {
    json!({"space_id":"plan-auth","expected_processing_generation":1,"target_profile_id":"proposed","plan_seconds":5,"plan_limits":{"rows":100,"input_bytes":100_000,"inventory_bytes":100_000,"page_rows":1}})
}
async fn stored_snapshot(storage: &StorageClient) -> Value {
    let bytes = storage
        .embedded_store()
        .unwrap()
        .export_snapshot_bytes()
        .await
        .unwrap();
    let mut snapshot: Value = serde_json::from_slice(&bytes).unwrap();
    // Ignore only this export's timestamp; retain every stored field, complete
    // table declarations, row ordering and all other envelope fields.
    let exported_at = snapshot
        .as_object_mut()
        .unwrap()
        .remove("exported_at")
        .unwrap();
    assert!(chrono::DateTime::parse_from_rfc3339(exported_at.as_str().unwrap()).is_ok());
    snapshot
}
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    clippy::too_many_lines,
    reason = "Keep the complete clearance matrix and final no-write assertion in one fixture scope."
)]
async fn planning_requires_admin_config_record_clearance_and_emits_no_private_inventory() {
    let storage = StorageClient::new_embedded().await.unwrap();
    let config=SpaceConfig{base:base(TableName::SpaceConfig),embedding_provider:"openai".into(),embedding_model:"synthetic".into(),embedding_dims:2,purpose:None,skill:None,processing:Some(serde_json::from_value(json!({"generation":1,"index_generation":0,"policy_id":"fixture-policy","connections":{"declared":{"id":"declared","provider":"openai","account_id":"synthetic-only","endpoint":"https://example.test/v1","credential_ref":"UNRESOLVED","credential_generation":1,"revoked":false}},"profiles":{"proposed":{"id":"proposed","connection_id":"declared","model":"synthetic","model_version":"1","dimensions":2,"preprocessing":"text-full-v2"}},"bindings":{},"active_embedding_profile_id":null,"pending_reindex":null})).unwrap())};
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .unwrap();
    let entity = Entity::new(
        base(TableName::Entity),
        "person".into(),
        "PRIVATE_SYNTHETIC_NAME".into(),
    );
    let id = entity.base.id.to_string();
    EntityRepository::new(storage.clone())
        .create(entity)
        .await
        .unwrap();
    let text = "PRIVATE_SYNTHETIC_DOCUMENT".to_string();
    let doc = Doc {
        base: base(TableName::Doc),
        title: "private doc".into(),
        text: text.clone(),
        sidecar_text: None,
        source: None,
        media_attachments: vec![],
        rendition_key: "fixture".into(),
        metadata: Value::Null,
    };
    let revision = DocRevision {
        base: base(TableName::DocRevision),
        doc: Link::new(doc.base.id.clone()),
        text: text.clone(),
        text_hash: hex::encode(Sha256::digest(text.as_bytes())),
        renderer: RendererMetadata {
            name: "fixture".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: doc.base.created_at,
    };
    let node = DocNode {
        base: base(TableName::DocNode),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Chunk,
        span: TextSpan::new(0, u32::try_from(text.len()).unwrap()),
        node_key: "fixture-node".into(),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    };
    DocRepository::new(storage.clone())
        .create(doc)
        .await
        .unwrap();
    DocRevisionRepository::new(storage.clone())
        .create(revision)
        .await
        .unwrap();
    DocNodeRepository::new(storage.clone())
        .create(node)
        .await
        .unwrap();
    let observed = SpaceConfigRepository::new(storage.clone())
        .get_by_space_id("plan-auth")
        .await
        .unwrap()
        .unwrap();
    let mut params = request();
    params["expected_processing_generation"] =
        json!(observed.processing.as_ref().unwrap().generation);
    let handler = ReindexHandler::new(storage.clone(), ReindexAction::Plan);
    let before = stored_snapshot(&storage).await;
    for p in [
        principal(&["*"], true),
        principal(&["manage:provider"], true),
        principal(&["read:space_config", "manage:provider"], true),
        principal(&["*", "manage:provider"], false),
        principal(
            &[
                "read:space_config",
                "manage:provider",
                "read:entity",
                "read:doc:metadata",
                "read:doc_node",
                "read:doc_revision",
            ],
            true,
        ),
    ] {
        let denied = handler
            .execute(&ToolContext::new(storage.clone(), p), params.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            &denied,
            McpError::Public(PublicError {
                error_code: ErrorCode::ForbiddenSpace,
                ..
            })
        ));
        assert!(!denied.to_string().contains(&id));
        assert!(!denied.to_string().contains("PRIVATE_SYNTHETIC_NAME"));
    }
    let mut foreign = principal(&["*", "manage:provider"], true);
    foreign.space_id = "other".into();
    assert!(handler
        .execute(&ToolContext::new(storage.clone(), foreign), params.clone())
        .await
        .is_err());
    let response = handler
        .execute(
            &ToolContext::new(
                storage.clone(),
                principal(
                    &[
                        "read:space_config",
                        "manage:provider",
                        "read:entity",
                        "read:doc:raw",
                    ],
                    true,
                ),
            ),
            params,
        )
        .await
        .unwrap();
    assert_eq!(response["data"]["eligible_entities"], 1);
    assert_eq!(response["data"]["eligible_nodes"], 1);
    assert_eq!(response["data"]["dispatch_authorized"], false);
    let serialized = response.to_string();
    for forbidden in [
        &id,
        "PRIVATE_SYNTHETIC_NAME",
        "PRIVATE_SYNTHETIC_DOCUMENT",
        "record_id",
        "destination",
        "UNRESOLVED",
        "example.test",
    ] {
        assert!(!serialized.contains(forbidden));
    }
    assert_eq!(stored_snapshot(&storage).await, before);
}
