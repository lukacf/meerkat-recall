//! R-D05 (review, RED by design): one record whose support check raises a
//! per-record integrity verdict must not fail a whole list page. The record
//! stays hidden; every other eligible record on the page is returned.
//! Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]

use super::*;
use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::historical_adoption::{
    snapshot_graph_row, HistoricalAdoptionInput, HistoricalAdoptionRepository,
    HistoricalSnapshotGraphGroup,
};
use elephant_storage::source_publication::SourcePublicationRepository;
use elephant_storage::{EntityRepository, Repository, StorageClient};
use elephant_types::provider_binding::{
    ModelOperation, ModelProfile, OperationBinding, ProviderConnection, SpaceProcessingConfig,
};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{Entity, SpaceConfig};
use elephant_types::{RecordId, TableName};
use std::collections::BTreeMap;

const SPACE: &str = "review-d05";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn config() -> SpaceConfig {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::SpaceConfig),
        SPACE.into(),
        "fixture".into(),
    );
    base.security.policy_id = "default".into();
    SpaceConfig {
        base,
        embedding_provider: "openai".into(),
        embedding_model: "fixture".into(),
        embedding_dims: 3,
        purpose: None,
        skill: None,
        processing: Some(SpaceProcessingConfig {
            generation: 1,
            index_generation: 0,
            policy_id: "default".into(),
            connections: BTreeMap::from([(
                "fixture".into(),
                ProviderConnection {
                    id: "fixture".into(),
                    provider: "openai".into(),
                    account_id: "unused".into(),
                    endpoint: "https://example.test/v1".into(),
                    credential_ref: Some("UNUSED".into()),
                    credential_generation: 1,
                    revoked: false,
                },
            )]),
            profiles: BTreeMap::from([(
                "embedding".into(),
                ModelProfile {
                    id: "embedding".into(),
                    connection_id: "fixture".into(),
                    model: "fixture".into(),
                    model_version: "fixture-v1".into(),
                    dimensions: Some(3),
                    preprocessing: "text-full-v2".into(),
                    summary: None,
                },
            )]),
            bindings: [
                ModelOperation::DocumentEmbedding,
                ModelOperation::QueryEmbedding,
                ModelOperation::ReindexEmbedding,
            ]
            .into_iter()
            .map(|op| {
                (
                    op,
                    OperationBinding {
                        id: format!("{op:?}"),
                        profile_id: "embedding".into(),
                        revoked: false,
                    },
                )
            })
            .collect(),
            active_embedding_profile_id: Some("embedding".into()),
            pending_reindex: None,
            completed_embedding_reindex: None,
        }),
    }
}

fn context(storage: &StorageClient) -> ToolContext {
    ToolContext::new(
        storage.clone(),
        elephant_policy::Principal {
            space_id: SPACE.into(),
            scopes: std::collections::HashSet::from(["read:entity".into()]),
            clearances: vec![elephant_policy::Clearance {
                policy_id: "default".into(),
                max_level: 0,
                labels: std::collections::HashSet::new(),
                handling_allow: std::collections::HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: std::collections::HashSet::new(),
        },
    )
}

/// `source_publication::head_key`: the control key of a source's head.
fn head_key(space: &str, source: &RecordId) -> String {
    let source = source.to_string();
    let encoded = format!("{}:{space}{}:{source}", space.len(), source.len());
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, encoded.as_bytes()).to_string()
}

/// One backend's verdict: `None` when the page survives the record.
async fn d05_case(embedded: bool) -> Option<String> {
    let journal = std::env::temp_dir().join(format!("review-d05-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&journal).unwrap();
    let storage = StorageClient::new_with_durability(
        elephant_storage::StorageConfig {
            backend: if embedded {
                elephant_storage::StorageBackendKind::ElephantDb
            } else {
                elephant_storage::StorageBackendKind::SurrealDb
            },
            url: "mem://".into(),
            ..Default::default()
        },
        None,
        Some(journal.join("journal")),
    )
    .await
    .expect("storage");
    let snapshot = "b".repeat(64);
    let (native, imported, anchor) = storage
        .with_transfer_barrier(&snapshot.clone(), move |exclusive| async move {
            if !embedded {
                elephant_migrations::apply_schema(&exclusive)
                    .await
                    .map_err(elephant_storage::StorageError::DataIntegrityError)?;
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&snapshot, config())
                .await?;
            let entities = EntityRepository::new(exclusive.clone());
            let entity = |name: &str| {
                Entity::new(
                    BaseFields::new(
                        RecordId::new_v4(TableName::Entity),
                        SPACE.into(),
                        "fixture".into(),
                    ),
                    EntityType::new("person"),
                    name.into(),
                )
            };
            let native = entities.create(entity("Native person")).await?;
            let imported = entities.create(entity("Imported person")).await?;
            let row = snapshot_graph_row(
                CanonicalRecord::Entity(Box::new(imported.clone())),
                "default",
            )?;
            let group = HistoricalSnapshotGraphGroup::from_rows(BTreeMap::from([(
                imported.base.id.clone(),
                row.original_row_sha256.clone(),
            )]))?;
            let authority = HistoricalAdoptionRepository::new(exclusive.clone())
                .prepare_authority(HistoricalAdoptionInput {
                    source_space_id: "default".into(),
                    space_id: SPACE.into(),
                    snapshot_sha256: snapshot,
                    idmap_sha256: "c".repeat(64),
                    documents_sha256: EMPTY_SHA256.into(),
                    groups_sha256: EMPTY_SHA256.into(),
                    plan_id: "d".repeat(64),
                    groups: vec![],
                    snapshot_groups: vec![group],
                    quote_conversion: None,
                })?;
            let committed = Box::pin(authority.adopt_snapshot_graph(vec![row])).await?;
            Ok((native, imported, committed.receipt.source_id))
        })
        .await
        .expect("snapshot import");
    let ctx = context(&storage);
    let page = filter(&ctx, vec![native.clone(), imported.clone()], "read:entity")
        .await
        .expect("precondition: the page reads");
    assert_eq!(page.len(), 2, "precondition: both entities are visible");

    // The anchor's head now publishes a later native revision while the
    // imported support still names the adopted one, with no historical
    // replacement: compute_current_support raises "retired support lacks
    // current historical replacement" for this one record.
    let mut head = SourcePublicationRepository::new(storage.clone())
        .head(SPACE, &anchor)
        .await
        .unwrap()
        .unwrap();
    head.published_revision = Some("native-r2".into());
    let payload = serde_json::to_string(&head).unwrap();
    let key = head_key(SPACE, &anchor);
    if let Some(store) = storage.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row(
                    "source_head",
                    serde_json::json!({"id": format!("source_head:{key}"), "space_id": SPACE, "payload": payload}),
                )?;
                Ok(())
            })
            .await
            .unwrap();
    } else {
        storage
            .query_bind_checked(
                "UPSERT $id SET space_id=$space,payload=$payload;",
                elephant_storage::bindings! {
                    "id" => surrealdb::sql::Thing::from(("source_head".to_owned(), key)),
                    "space" => SPACE,
                    "payload" => payload
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        SourcePublicationRepository::new(storage.clone())
            .head(SPACE, &anchor)
            .await
            .unwrap()
            .unwrap()
            .published_revision
            .as_deref(),
        Some("native-r2"),
        "fixture: the forged head is the one read"
    );

    let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let page = elephant_storage::read_eligibility::count_integrity_withheld(
        counter.clone(),
        filter(
            &context(&storage),
            vec![native.clone(), imported.clone()],
            "read:entity",
        ),
    )
    .await;
    let withheld = counter.load(std::sync::atomic::Ordering::Relaxed);
    let verdict = match page {
        Err(error) => Some(format!(
            "embedded={embedded}: one record's integrity verdict failed the whole page: {error:?}"
        )),
        Ok(page) => {
            let ids = page.iter().map(|e| e.base.id.clone()).collect::<Vec<_>>();
            (ids != vec![native.base.id.clone()] || withheld != 1).then(|| {
                format!("embedded={embedded}: expected only the native record and 1 withheld, got {ids:?} withheld={withheld}")
            })
        }
    };
    if verdict.is_some() {
        return verdict;
    }
    // The tool result carries the count.
    let mut dispatcher = crate::handlers::ToolDispatcher::new(context(&storage));
    dispatcher.register(PageProbe {
        page: vec![native.clone(), imported.clone()],
    });
    match dispatcher
        .execute("list_review_page", serde_json::json!({}))
        .await
    {
        Ok(result)
            if result["visible"] == 1
                && result[crate::handlers::INTEGRITY_WITHHELD_FIELD] == 1 => {}
        other => {
            return Some(format!(
                "embedded={embedded}: the tool result must carry visible=1 and integrity_withheld=1, got {other:?}"
            ))
        }
    }
    // Two concurrent calls through one dispatcher keep their own counts: B
    // starts (and resets its count) after A withheld its record, and A
    // reports only after B started.
    let a_counted = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let b_started = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut dispatcher = crate::handlers::ToolDispatcher::new(context(&storage));
    dispatcher.register(GatedProbe {
        name: "list_review_a",
        page: vec![native.clone(), imported],
        after: Some((a_counted.clone(), b_started.clone())),
        before: None,
    });
    dispatcher.register(GatedProbe {
        name: "list_review_b",
        page: vec![native],
        after: None,
        before: Some(b_started),
    });
    let dispatcher = std::sync::Arc::new(dispatcher);
    let a = tokio::spawn({
        let dispatcher = dispatcher.clone();
        async move {
            dispatcher
                .execute("list_review_a", serde_json::json!({}))
                .await
        }
    });
    a_counted.wait().await;
    let b = tokio::spawn({
        let dispatcher = dispatcher.clone();
        async move {
            dispatcher
                .execute("list_review_b", serde_json::json!({}))
                .await
        }
    });
    let (a, b) = (a.await.unwrap(), b.await.unwrap());
    match (&a, &b) {
        (Ok(a), Ok(b))
            if a[crate::handlers::INTEGRITY_WITHHELD_FIELD] == 1
                && b.get(crate::handlers::INTEGRITY_WITHHELD_FIELD).is_none() =>
        {
            None
        }
        _ => Some(format!(
            "embedded={embedded}: concurrent calls must keep their own withheld counts, got a={a:?} b={b:?}"
        )),
    }
}

/// A list tool over a fixed page that can wait on barriers before or after
/// its read, to interleave two calls deterministically.
struct GatedProbe {
    name: &'static str,
    page: Vec<Entity>,
    after: Option<(
        std::sync::Arc<tokio::sync::Barrier>,
        std::sync::Arc<tokio::sync::Barrier>,
    )>,
    before: Option<std::sync::Arc<tokio::sync::Barrier>>,
}

#[async_trait::async_trait]
impl crate::handlers::ToolHandler for GatedProbe {
    fn name(&self) -> &'static str {
        self.name
    }
    fn description(&self) -> &'static str {
        "test list"
    }
    fn input_schema(&self) -> serde_json::Value {
        serde_json::json!({"type": "object"})
    }
    async fn execute(
        &self,
        ctx: &ToolContext,
        _params: serde_json::Value,
    ) -> McpResult<serde_json::Value> {
        if let Some(before) = &self.before {
            before.wait().await;
        }
        let visible = filter(ctx, self.page.clone(), "read:entity").await?;
        if let Some((counted, started)) = &self.after {
            counted.wait().await;
            started.wait().await;
        }
        Ok(serde_json::json!({ "visible": visible.len() }))
    }
}

/// A list tool over a fixed page.
struct PageProbe {
    page: Vec<Entity>,
}

#[async_trait::async_trait]
impl crate::handlers::ToolHandler for PageProbe {
    fn name(&self) -> &'static str {
        "list_review_page"
    }
    fn description(&self) -> &'static str {
        "test list"
    }
    fn input_schema(&self) -> serde_json::Value {
        serde_json::json!({"type": "object"})
    }
    async fn execute(
        &self,
        ctx: &ToolContext,
        _params: serde_json::Value,
    ) -> McpResult<serde_json::Value> {
        let visible = filter(ctx, self.page.clone(), "read:entity").await?;
        Ok(serde_json::json!({ "visible": visible.len() }))
    }
}

#[tokio::test]
async fn review_d05_one_integrity_verdict_does_not_fail_the_page() {
    // Both backends run before the verdict, so the report names each one.
    let mut failures = Vec::new();
    for embedded in [true, false] {
        failures.extend(Box::pin(d05_case(embedded)).await);
    }
    assert!(failures.is_empty(), "R-D05: {failures:#?}");
}
