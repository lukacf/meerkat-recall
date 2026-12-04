//! Ownership regressions exercise the same guards as the active vector transaction.
#![allow(clippy::expect_used, clippy::unwrap_used)]
use super::*;
use crate::{NodeEmbeddingRepository, StorageConfig};
use chrono::{Duration, Utc};
use elephant_embeddings::PartitionManager;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::NodeEmbedding;
use elephant_types::{Link, TableName};

const SPACE: &str = "named-embedding-space";
const MODEL: &str = "ownership-test";

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new(StorageConfig {
            database: format!("embedding_ownership_{}", uuid::Uuid::new_v4().simple()),
            ..StorageConfig::default()
        })
        .await
    }
    .expect("backend");
    if !embedded {
        client
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .expect("explicit publication migration");
    }
    client
}

async fn fixture(
    client: &StorageClient,
    source: Option<RecordId>,
    position: i32,
) -> (Doc, DocRevision, DocNode) {
    let doc = Doc {
        base: BaseFields::new(
            RecordId::new_v4(TableName::Doc),
            SPACE.into(),
            "test".into(),
        ),
        title: "Standalone or managed".into(),
        text: "hello".into(),
        sidecar_text: None,
        source: source.map(Link::new),
        media_attachments: vec![],
        rendition_key: format!("fixture-{position}"),
        metadata: serde_json::json!({}),
    };
    let revision = DocRevision {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocRevision),
            SPACE.into(),
            "test".into(),
        ),
        doc: Link::new(doc.base.id.clone()),
        text: "hello".into(),
        text_hash: "hash".into(),
        renderer: RendererMetadata {
            name: "test".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    let mut node = DocNode {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocNode),
            SPACE.into(),
            "test".into(),
        ),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Chunk,
        span: TextSpan::new(0, 5),
        node_key: format!("node-{position}"),
        text: Some("hello".into()),
        parent: None,
        position,
        depth: 0,
        embedding_model: None,
        collection: None,
    };
    // Stable ordering without clocks/sleeps deciding which row consumes a page.
    node.base.created_at = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap()
        + Duration::seconds(i64::from(position));
    DocRepository::new(client.clone())
        .create(doc.clone())
        .await
        .expect("doc");
    DocRevisionRepository::new(client.clone())
        .create(revision.clone())
        .await
        .expect("revision");
    DocNodeRepository::new(client.clone())
        .create(node.clone())
        .await
        .expect("node");
    (doc, revision, node)
}

async fn insert_head(client: &StorageClient, source: &RecordId, stored_space: &str) {
    let key = crate::source_publication::head_key(SPACE, source);
    // Deliberately not a decodable publication: physical ownership cannot fall
    // through to standalone merely because the payload or stored space is bad.
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                tx.upsert_extension_row(
                    "source_head",
                    serde_json::json!({
                        "id": format!("source_head:{key}"), "space_id": stored_space,
                        "source_id": source.to_string(), "payload": "malformed"
                    }),
                )?;
                Ok(())
            })
            .await
            .expect("physical head");
    } else {
        client
            .query_bind_checked(
                "UPSERT $id SET space_id=$space, source_id=$source, payload='malformed';",
                crate::bindings! {
                    "id" => crate::source_publication::control_thing("source_head", &key),
                    "space" => stored_space, "source" => source.to_string(),
                },
            )
            .await
            .expect("physical head");
    }
}

async fn write(client: &StorageClient, node: &DocNode) -> StorageResult<()> {
    let vector = NodeEmbedding {
        base: node.base.clone(),
        node: Link::new(node.base.id.clone()),
        model: MODEL.into(),
        dims: 3,
        vector: vec![1.0, 0.0, 0.0],
    };
    NodeEmbeddingRepository::new(client.clone(), PartitionManager::new())
        .store_embeddings_and_mark_nodes(
            SPACE,
            std::slice::from_ref(&node.base.id),
            MODEL,
            Utc::now(),
            vec![vector],
        )
        .await
}

async fn marker(client: &StorageClient, id: &RecordId) -> Option<String> {
    DocNodeRepository::new(client.clone())
        .get(SPACE, id)
        .await
        .unwrap()
        .unwrap()
        .embedding_model
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep repo in the original fixture scope through assertions and cleanup."
)]
async fn pending_embedding_pages_past_managed_heads_on_both_backends() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        for position in 0..3 {
            let source = RecordId::new_v4(TableName::Source);
            fixture(&client, Some(source.clone()), position).await;
            insert_head(
                &client,
                &source,
                if position == 1 { "foreign" } else { SPACE },
            )
            .await;
        }
        let (deleted, _, _) = fixture(&client, None, 3).await;
        DocRepository::new(client.clone())
            .delete(SPACE, &deleted.base.id)
            .await
            .unwrap();
        let (_, _, standalone) = fixture(&client, None, 4).await;
        let repo = DocNodeRepository::new(client.clone());
        assert!(repo
            .find_pending_embedding(SPACE, 0)
            .await
            .unwrap()
            .is_empty());
        let pending = repo.find_pending_embedding(SPACE, 1).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].base.id, standalone.base.id);
        assert!(repo
            .find_pending_embedding("quiet-other-space", 1)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn generic_embedding_refuses_managed_heads_but_keeps_standalone_writes() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        let source = RecordId::new_v4(TableName::Source);
        let (_, _, managed) = fixture(&client, Some(source.clone()), 0).await;
        insert_head(&client, &source, SPACE).await;
        assert!(write(&client, &managed).await.is_err());
        assert!(DocNodeRepository::new(client.clone())
            .mark_unmanaged_embedding_failed(
                SPACE,
                std::slice::from_ref(&managed.base.id),
                "dead-letter"
            )
            .await
            .is_err());
        assert_eq!(marker(&client, &managed.base.id).await, None);
        for (position, source) in [(1, None), (2, Some(RecordId::new_v4(TableName::Source)))] {
            let (_, _, standalone) = fixture(&client, source, position).await;
            write(&client, &standalone)
                .await
                .expect("unmanaged vector transaction");
            assert_eq!(
                marker(&client, &standalone.base.id).await.as_deref(),
                Some(MODEL)
            );
        }
    }
}

async fn guarded_marker_write(
    client: &StorageClient,
    node: &DocNode,
    guards: &[Ownership],
) -> StorageResult<()> {
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                // Change a row first: a subsequent guard refusal must roll it back.
                let mut row = tx.get_by_id::<DocNode>(&node.base.id, true)?.unwrap();
                row.embedding_model = Some("must-rollback".into());
                tx.replace(row)?;
                check_tx(tx, SPACE, guards)
            })
            .await
    } else {
        let mut sql = String::from(
            "BEGIN TRANSACTION; UPDATE $test_node SET embedding_model='must-rollback';\n",
        );
        let mut bindings = BTreeMap::new();
        bindings.insert(
            "test_node".into(),
            crate::surreal::thing_from_record_id(&node.base.id).into(),
        );
        append_sql(&mut sql, &mut bindings, SPACE, guards);
        sql.push_str("COMMIT TRANSACTION;");
        client.query_bind_checked(&sql, bindings).await.map(|_| ())
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep client in the original fixture scope through assertions and cleanup."
)]
async fn ownership_guard_rejects_head_arrival_after_preparation_atomically() {
    for embedded in [true, false] {
        for stored_space in [SPACE, "foreign"] {
            let client = client(embedded).await;
            let source = RecordId::new_v4(TableName::Source);
            let (_, _, node) = fixture(&client, Some(source.clone()), 0).await;
            let guards = prepare(&client, SPACE, std::slice::from_ref(&node.base.id))
                .await
                .unwrap();
            insert_head(&client, &source, stored_space).await;
            assert!(guarded_marker_write(&client, &node, &guards).await.is_err());
            assert_eq!(marker(&client, &node.base.id).await, None);
        }
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep client in the original fixture scope through assertions and cleanup."
)]
async fn ownership_guard_rejects_changed_document_revision_or_deletion() {
    for embedded in [true, false] {
        for change in ["source", "document", "deleted"] {
            let client = client(embedded).await;
            let (mut doc, mut revision, node) = fixture(&client, None, 0).await;
            let guards = prepare(&client, SPACE, std::slice::from_ref(&node.base.id))
                .await
                .unwrap();
            if change == "document" {
                revision.doc = Link::new(RecordId::new_v4(TableName::Doc));
                DocRevisionRepository::new(client.clone())
                    .update(SPACE, &revision.base.id.clone(), revision)
                    .await
                    .unwrap();
            } else if change == "source" {
                doc.source = Some(Link::new(RecordId::new_v4(TableName::Source)));
                DocRepository::new(client.clone())
                    .update(SPACE, &doc.base.id.clone(), doc)
                    .await
                    .unwrap();
            } else {
                DocRepository::new(client.clone())
                    .delete(SPACE, &doc.base.id)
                    .await
                    .unwrap();
            }
            assert!(
                guarded_marker_write(&client, &node, &guards).await.is_err(),
                "{change}"
            );
            assert_eq!(marker(&client, &node.base.id).await, None);
        }
    }
}

/// A standalone-looking node whose document a live source head claims.
async fn managed(client: &StorageClient, position: i32) -> DocNode {
    let source = RecordId::new_v4(TableName::Source);
    let (_, _, node) = fixture(client, Some(source.clone()), position).await;
    insert_head(client, &source, SPACE).await;
    node
}

/// Stores `node` with `created_at` set to `at`.
async fn set_created_at(client: &StorageClient, node: &DocNode, at: chrono::DateTime<Utc>) {
    if let Some(store) = client.embedded_store() {
        let mut row = node.clone();
        row.base.created_at = at;
        store
            .mutate(move |tx| {
                tx.replace(row)?;
                Ok(())
            })
            .await
            .unwrap();
    } else {
        client
            .query_bind_checked(
                "UPDATE $id SET created_at=$at;",
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(&node.base.id),
                    "at" => crate::surreal::datetime_from_chrono(at),
                },
            )
            .await
            .unwrap();
    }
}

fn pages_read() -> usize {
    crate::doc_node_repository::PENDING_EMBEDDING_PAGES.with(std::cell::Cell::get)
}

/// Every R-O02 pass in turn: `passes` passes, each the ids it returned.
async fn passes(
    repo: &DocNodeRepository,
    walk: &mut crate::PendingEmbeddingWalk,
    limit: usize,
    passes: usize,
) -> Vec<Vec<RecordId>> {
    let mut seen = Vec::new();
    for _ in 0..passes {
        let before = pages_read();
        let found = repo
            .next_pending_embedding(SPACE, limit, walk)
            .await
            .unwrap();
        assert_eq!(pages_read() - before, 1, "one page a pass");
        seen.push(found.into_iter().map(|node| node.base.id).collect());
    }
    seen
}

/// R-O02: the background walk reads one page per pass however many
/// source-managed nodes are pending, steps past them to the unmanaged ones,
/// and starts over after a short page. Passes alternate with the fresh
/// cursor, which finds nothing here: every node predates the walk.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the client and repository through every pass."
)]
async fn pending_walk_reads_one_page_per_pass_past_managed_nodes() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        let mut unmanaged = Vec::new();
        for position in 0..25 {
            if position == 12 {
                unmanaged.push(fixture(&client, None, position).await.2.base.id);
            } else {
                managed(&client, position).await;
            }
        }
        unmanaged.push(fixture(&client, None, 30).await.2.base.id);
        let repo = DocNodeRepository::new(client.clone());

        let before = pages_read();
        let all = repo.find_pending_embedding(SPACE, 10).await.unwrap();
        assert_eq!(
            all.iter().map(|node| &node.base.id).collect::<Vec<_>>(),
            unmanaged.iter().collect::<Vec<_>>(),
            "embedded={embedded}"
        );
        assert_eq!(
            pages_read() - before,
            3,
            "embedded={embedded}: the full walk"
        );

        let mut walk = crate::PendingEmbeddingWalk::starting_now();
        let seen = passes(&repo, &mut walk, 10, 8).await;
        assert_eq!(
            seen,
            vec![
                vec![],
                vec![],
                vec![unmanaged[0].clone()],
                vec![],
                vec![unmanaged[1].clone()],
                vec![],
                vec![],
                vec![],
            ],
            "embedded={embedded}: walk, fresh, walk, ... and the walk starts over"
        );
    }
}

/// R-O02: a node created after the walk began is examined within two passes
/// however long the walk's lap is, and the walk still moves in between.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the client and repository through every pass."
)]
async fn pending_walk_finds_a_new_node_within_two_passes() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        for position in 0..30 {
            managed(&client, position).await;
        }
        let repo = DocNodeRepository::new(client.clone());
        let mut walk = crate::PendingEmbeddingWalk::starting_now();
        assert_eq!(passes(&repo, &mut walk, 10, 2).await, vec![vec![], vec![]]);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let (_, _, new) = fixture(&client, None, 30).await;
        set_created_at(&client, &new, Utc::now()).await;
        let seen = passes(&repo, &mut walk, 10, 2).await;
        assert_eq!(
            seen,
            vec![vec![], vec![new.base.id.clone()]],
            "embedded={embedded}: the walk pass, then the fresh pass finds it"
        );
    }
}

/// R-O02: nodes created in the same instant are each examined once, in id
/// order, across page boundaries.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the client and repository through every pass."
)]
async fn pending_walk_breaks_created_at_ties_by_id() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        let instant = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let mut ids = Vec::new();
        for position in 0..5 {
            let (_, _, node) = fixture(&client, None, position).await;
            set_created_at(&client, &node, instant).await;
            ids.push(node.base.id);
        }
        ids.sort();
        let repo = DocNodeRepository::new(client.clone());
        let mut walk = crate::PendingEmbeddingWalk::starting_now();
        // Walk pages of 2, 2 and 1, with a fresh pass after each.
        let seen: Vec<RecordId> = passes(&repo, &mut walk, 2, 6)
            .await
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(seen.len(), 5, "embedded={embedded}: each node once");
        if embedded {
            assert_eq!(seen, ids, "embedded={embedded}: id order breaks the tie");
        } else {
            let mut sorted = seen.clone();
            sorted.sort();
            assert_eq!(sorted, ids, "embedded={embedded}: every node, none twice");
        }
    }
}

/// R-O02: a row whose creation time is not a datetime (a string, a value no
/// datetime cast accepts, or none) neither fails the page nor stalls the
/// walk: it is ordered as the epoch, ahead of every datetime. The keyset
/// compares the stored value, which such a row never passes, so these rows
/// are examined on a lap's first page only; the page limit here (5) is above
/// their count (3), as production's (100) is above any real count.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn pending_walk_orders_rows_without_a_datetime_first() {
    let client = client(false).await;
    let mut typed = Vec::new();
    let mut untyped = Vec::new();
    for (position, stored) in [
        (0, None),
        (1, Some("<string>created_at")),
        (2, None),
        (3, Some("'not a time'")),
        (4, Some("NONE")),
    ] {
        let (_, _, node) = fixture(&client, None, position).await;
        if let Some(stored) = stored {
            client
                .query_bind_checked(
                    &format!("UPDATE $id SET created_at = {stored};"),
                    crate::bindings! {"id" => crate::surreal::thing_from_record_id(&node.base.id)},
                )
                .await
                .unwrap();
            untyped.push(node.base.id);
        } else {
            typed.push(node.base.id);
        }
    }
    let repo = DocNodeRepository::new(client.clone());
    let mut walk = crate::PendingEmbeddingWalk::starting_now();
    let laps = passes(&repo, &mut walk, 5, 6).await;
    // walk (a full page), fresh, walk (nothing after it: the lap ends),
    // fresh, walk (the next lap from the start), fresh
    for lap in [&laps[0], &laps[4]] {
        assert_eq!(lap.len(), 5, "each node once a lap: {lap:?}");
        let mut first: Vec<_> = lap[..3].to_vec();
        first.sort();
        let mut expected = untyped.clone();
        expected.sort();
        assert_eq!(first, expected, "rows without a datetime come first");
        assert_eq!(lap[3..], typed[..], "then creation order");
    }
    assert!(
        [1, 2, 3, 5].iter().all(|pass| laps[*pass].is_empty()),
        "{laps:?}"
    );
    let pending = repo.find_pending_embedding(SPACE, 5).await.unwrap();
    assert_eq!(pending.len(), 5);
}

/// R-O02 (b): the two AND-only page parts, concatenated, page exactly as
/// the single lexicographic OR keyset did: the same nodes in the same order,
/// no duplicate and no gap, across a full lap with many created_at ties, for
/// the walk (after a node) and the fresh cursor (after an instant).
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn split_keyset_pages_equal_the_or_keyset() {
    use crate::doc_node_repository::PendingEmbeddingCursor;
    let client = client(false).await;
    let base = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let mut later_than_two = 0;
    for position in 0..47 {
        let (_, _, node) = fixture(&client, None, position).await;
        // Seven instants, uneven runs of ties, in a scrambled creation order.
        let instant = (position * 5 + position / 3) % 7;
        if instant > 2 {
            later_than_two += 1;
        }
        set_created_at(&client, &node, base + Duration::seconds(i64::from(instant))).await;
    }
    let repo = DocNodeRepository::new(client.clone());
    let or_page = |after: Option<PendingEmbeddingCursor>, limit: usize| {
        let client = client.clone();
        async move {
            let mut bindings = crate::bindings! { "space_id" => SPACE };
            let keyset = after.as_ref().map_or("", |after| {
                    bindings.insert(
                        "after_created_at".into(),
                        crate::surreal::datetime_from_chrono(after.created_at).into(),
                    );
                    after.id.as_ref().map_or("AND created_at > $after_created_at", |id| {
                            bindings.insert(
                                "after_id".into(),
                                crate::surreal::thing_from_record_id(id).into(),
                            );
                            "AND (created_at > $after_created_at OR (created_at = $after_created_at AND id > $after_id))"
                    })
            });
            let mut response = client
                .query_bind(
                    &crate::doc_node_repository::pending_page_sql(
                        "",
                        keyset,
                        "created_at, id",
                        limit,
                    ),
                    bindings,
                )
                .await
                .unwrap();
            let rows: Vec<crate::doc_node_repository::DocNodeDb> = response.take(0).unwrap();
            rows.into_iter()
                .map(|row| DocNode::try_from(row).unwrap())
                .collect::<Vec<_>>()
        }
    };
    for (start, limit) in [
        (None, 4),
        (None, 7),
        (
            Some(PendingEmbeddingCursor {
                created_at: base + Duration::seconds(2),
                id: None,
            }),
            3,
        ),
    ] {
        let (mut old_after, mut new_after) = (start.clone(), start.clone());
        let (mut old, mut new) = (Vec::new(), Vec::new());
        loop {
            let old_page = or_page(old_after.clone(), limit).await;
            let new_page = repo
                .pending_embedding_page(SPACE, limit, new_after.as_ref())
                .await
                .unwrap();
            let ids = |page: &[DocNode]| {
                page.iter()
                    .map(|node| node.base.id.clone())
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                ids(&new_page),
                ids(&old_page),
                "page after {new_after:?} (limit {limit})"
            );
            old.extend(ids(&old_page));
            new.extend(ids(&new_page));
            if new_page.len() < limit {
                break;
            }
            old_after = old_page.last().map(PendingEmbeddingCursor::after);
            new_after = new_page.last().map(PendingEmbeddingCursor::after);
        }
        assert_eq!(new, old);
        let unique: std::collections::BTreeSet<_> = new.iter().collect();
        assert_eq!(unique.len(), new.len(), "no duplicate");
        let expected = if start.is_none() { 47 } else { later_than_two };
        assert_eq!(new.len(), expected, "no gap");
    }
}

/// R-O02 cost probe (not a gate): wall time of one background pass with
/// `RO02_MANAGED` (default 2000) source-managed nodes pending among
/// `RO02_EMBEDDED` (default 0) already embedded ones, the old full walk
/// against the new single page. `SurrealDB` only, the production backend:
/// the embedded store syncs its WAL per write, so a large fixture there
/// takes minutes to build.
#[tokio::test]
#[ignore = "cost probe; run with --ignored --nocapture"]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn r_o02_idle_pass_cost_probe() {
    let count = |name: &str, default: i32| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let (managed_nodes, embedded_nodes) = (count("RO02_MANAGED", 2000), count("RO02_EMBEDDED", 0));
    for embedded in [false] {
        let client = client(embedded).await;
        for position in 0..managed_nodes {
            managed(&client, position).await;
        }
        let (_, _, template) = fixture(&client, None, managed_nodes).await;
        let nodes = DocNodeRepository::new(client.clone());
        for position in 0..embedded_nodes {
            let mut node = template.clone();
            node.base.id = RecordId::new_v4(TableName::DocNode);
            node.node_key = format!("embedded-{position}");
            node.embedding_model = Some(MODEL.into());
            nodes.create(node).await.unwrap();
        }
        write(&client, &template).await.unwrap();
        let repo = DocNodeRepository::new(client.clone());
        let started = std::time::Instant::now();
        let before = pages_read();
        assert!(repo
            .find_pending_embedding(SPACE, 100)
            .await
            .unwrap()
            .is_empty());
        let (full, full_pages) = (started.elapsed(), pages_read() - before);
        let mut walk = crate::PendingEmbeddingWalk::starting_now();
        let started = std::time::Instant::now();
        let before = pages_read();
        assert!(repo
            .next_pending_embedding(SPACE, 100, &mut walk)
            .await
            .unwrap()
            .is_empty());
        let (page, page_pages) = (started.elapsed(), pages_read() - before);
        println!(
            "R-O02 embedded={embedded} managed={managed_nodes} already_embedded={embedded_nodes}: full walk {full:?} ({full_pages} pages), one pass {page:?} ({page_pages} page)"
        );
    }
}

/// R-O02 (b): the pending page is served by the pending-embedding index, in
/// its first-page and both keyset forms, and installing it is idempotent.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn pending_page_plan_uses_the_pending_index() {
    use crate::doc_node_repository::{
        ensure_pending_embedding_index, pending_page_sql, PendingIndexAction,
        PENDING_EMBEDDING_INDEX,
    };
    let client = client(false).await;
    for position in 0..3 {
        fixture(&client, None, position).await;
    }
    assert_eq!(
        ensure_pending_embedding_index(&client).await.unwrap(),
        PendingIndexAction::Defined
    );
    assert_eq!(
        ensure_pending_embedding_index(&client).await.unwrap(),
        PendingIndexAction::Present
    );
    assert!(crate::doc_node_repository::pending_index_verified(&client));
    let at = crate::surreal::datetime_from_chrono(Utc::now());
    let id = crate::surreal::thing_from_record_id(&RecordId::new_v4(TableName::DocNode));
    // The page's parts: first page, Q1 (the cursor's instant after its id),
    // Q2 (strictly later; alone for the fresh cursor).
    for (keyset, order) in [
        ("", "created_at, id"),
        (
            "AND created_at = $after_created_at AND id > $after_id",
            "id",
        ),
        ("AND created_at > $after_created_at", "created_at, id"),
    ] {
        let mut response = client
            .query_bind(
                &format!("{} EXPLAIN FULL", pending_page_sql("", keyset, order, 100)),
                crate::bindings! {
                    "space_id" => SPACE,
                    "after_created_at" => at.clone(),
                    "after_id" => id.clone(),
                },
            )
            .await
            .unwrap();
        let plan = response
            .take::<crate::canonical_extension::NativeQueryValue>(0)
            .unwrap()
            .into_inner()
            .to_string();
        assert!(
            plan.contains("Iterate Index") && plan.contains(PENDING_EMBEDDING_INDEX),
            "keyset {keyset:?}: {plan}"
        );
        assert!(!plan.contains("Iterate Table"), "keyset {keyset:?}: {plan}");
    }
}

/// R-O02 (b): with the index in place the walk returns exactly the pending
/// unmanaged nodes it returns without it.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn pending_walk_finds_the_same_nodes_with_the_pending_index() {
    let client = client(false).await;
    let mut unmanaged = Vec::new();
    for position in 0..12 {
        if position % 4 == 0 {
            unmanaged.push(fixture(&client, None, position).await.2.base.id);
        } else {
            managed(&client, position).await;
        }
    }
    let (_, _, embedded) = fixture(&client, None, 20).await;
    write(&client, &embedded).await.unwrap();
    let repo = DocNodeRepository::new(client.clone());
    let before = repo.find_pending_embedding(SPACE, 100).await.unwrap();
    assert_eq!(
        crate::doc_node_repository::ensure_pending_embedding_index(&client)
            .await
            .unwrap(),
        crate::doc_node_repository::PendingIndexAction::Defined
    );
    let after = repo.find_pending_embedding(SPACE, 100).await.unwrap();
    let ids = |nodes: Vec<DocNode>| {
        nodes
            .into_iter()
            .map(|node| node.base.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(before), unmanaged);
    assert_eq!(ids(after), unmanaged);
}

/// R-O02b-2: an index that misses pending rows is rebuilt. A build still in
/// progress looks exactly like one a stop interrupted (the index holds only
/// the rows built so far), so a large table and an immediate check make the
/// missing rows deterministic enough to observe; the check retries a fresh
/// build if one ever finished first.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn an_index_missing_pending_rows_is_rebuilt() {
    use crate::doc_node_repository::{
        ensure_pending_embedding_index, pending_index_verified, pending_page_sql,
        pending_row_counts, set_pending_index_verified, PendingIndexAction,
        PENDING_EMBEDDING_INDEX,
    };
    let client = client(false).await;
    // Incarnations are keyed by address; a dropped client of an earlier test
    // could have left this one marked verified.
    set_pending_index_verified(&client, false);
    // array::range takes (start, count), not (start, end). Whole rows with
    // UUID keys, as production writes them: the pending page decodes every
    // row it returns. The revisions are absent, which leaves the nodes
    // unmanaged.
    for from in (0..120_000).step_by(2_000) {
        client
            .query_checked(&format!(
                "FOR $i IN array::range({from}, 2000) {{
                    CREATE type::thing('doc_node', string::concat('00000000-0000-4000-8000-', <string>(100000000000 + $i)))
                    SET space_id = 'build', role = 'chunk',
                        embedding_model = IF $i % 97 = 0 THEN NONE ELSE 'model' END,
                        revision = type::thing('doc_revision', string::concat('00000000-0000-4000-9000-', <string>(100000000000 + $i))),
                        span = {{ start: 0, end: 1200 }}, node_key = string::concat('node-', <string>$i),
                        position = 0, depth = 1, parent = NONE, text = NONE, collection = NONE,
                        created_at = time::now(), updated_at = time::now(), created_by = 'test', deleted_at = NONE,
                        security = {{ policy_id: 'household-v1', level: 2, labels: ['audience:owner'], handling: [] }},
                        provenance = {{ sources: [], chain: [] }}, subjects = [], subjects_state = 'complete';
                }};"
            ))
            .await
            .unwrap();
    }
    let mut observed_partial = false;
    for _ in 0..5 {
        client
            .query_checked(&format!(
                "REMOVE INDEX IF EXISTS {PENDING_EMBEDDING_INDEX} ON doc_node;
                 DEFINE INDEX {PENDING_EMBEDDING_INDEX} ON doc_node FIELDS embedding_model CONCURRENTLY;"
            ))
            .await
            .unwrap();
        let (indexed, scanned) = pending_row_counts(&client).await.unwrap();
        if indexed < scanned {
            observed_partial = true;
            break;
        }
    }
    assert!(
        observed_partial,
        "no partial index observed in 5 builds of 120,000 rows"
    );
    let (_, scanned) = pending_row_counts(&client).await.unwrap();
    // While the index is unverified (partial, or rebuilding after REMOVE) the
    // pending page scans, so it still returns every pending row.
    assert!(!pending_index_verified(&client));
    let mut plan = client
        .query_bind(
            &format!(
                "{} EXPLAIN FULL",
                pending_page_sql("WITH NOINDEX", "", "created_at, id", 100)
            ),
            crate::bindings! {"space_id" => "build"},
        )
        .await
        .unwrap();
    let plan = plan
        .take::<crate::canonical_extension::NativeQueryValue>(0)
        .unwrap()
        .into_inner()
        .to_string();
    assert!(plan.contains("Iterate Table"), "{plan}");
    let repo = DocNodeRepository::new(client.clone());
    let all = usize::try_from(scanned).unwrap();
    assert_eq!(
        repo.find_pending_embedding("build", 5_000)
            .await
            .unwrap()
            .len(),
        all
    );
    assert_eq!(
        ensure_pending_embedding_index(&client).await.unwrap(),
        PendingIndexAction::Rebuilt
    );
    assert!(pending_index_verified(&client));
    assert_eq!(
        pending_row_counts(&client).await.unwrap(),
        (scanned, scanned)
    );
    assert_eq!(
        repo.find_pending_embedding("build", 5_000)
            .await
            .unwrap()
            .len(),
        all
    );
    assert_eq!(
        ensure_pending_embedding_index(&client).await.unwrap(),
        PendingIndexAction::Present
    );
}

/// R-O02b-2 premise probe, not a gate: on RocksDB, close the store while a
/// CONCURRENTLY build is still running, reopen it, and report what the index
/// reports and holds; then show that the start check rebuilds it.
#[cfg(feature = "rocksdb")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "R-O02b-2 premise probe; run with --features rocksdb --ignored --nocapture"]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn r_o02b2_interrupted_build_probe() {
    use crate::doc_node_repository::{
        ensure_pending_embedding_index, pending_row_counts, PENDING_EMBEDDING_INDEX,
    };
    let directory = tempfile::tempdir().unwrap();
    let open = |timeout: u64| {
        let path = directory.path().to_owned();
        async move {
            StorageClient::new_with_durability(
                StorageConfig {
                    url: format!("rocksdb://{}", path.join("database").display()),
                    query_timeout: std::time::Duration::from_secs(timeout),
                    transaction_timeout: std::time::Duration::from_secs(timeout),
                    ..StorageConfig::default()
                },
                None,
                Some(path.join("journal")),
            )
            .await
            .expect("rocksdb store")
        }
    };
    let client = open(600).await;
    // array::range takes (start, count), not (start, end).
    for from in (0..200_000).step_by(2_000) {
        client
            .query_checked(&format!(
                "FOR $i IN array::range({from}, 2000) {{
                    CREATE doc_node SET space_id = 'build', role = 'chunk',
                        embedding_model = IF $i % 97 = 0 THEN NONE ELSE 'model' END;
                }};"
            ))
            .await
            .unwrap();
    }
    client
        .query_checked(&format!(
            "DEFINE INDEX {PENDING_EMBEDDING_INDEX} ON doc_node FIELDS embedding_model CONCURRENTLY;"
        ))
        .await
        .unwrap();
    client.close_owned_command_connection(60_000).await.unwrap();
    let client = open(30).await;
    let mut status = client
        .query_checked(&format!(
            "INFO FOR INDEX {PENDING_EMBEDDING_INDEX} ON doc_node"
        ))
        .await
        .unwrap();
    let status = status
        .take::<crate::canonical_extension::NativeQueryValue>(0)
        .unwrap()
        .into_inner()
        .to_string();
    let (indexed, scanned) = pending_row_counts(&client).await.unwrap();
    println!("RO02B2 after reopen: status={status} indexed={indexed} scanned={scanned}");
    let action = ensure_pending_embedding_index(&client).await.unwrap();
    let (indexed, _) = pending_row_counts(&client).await.unwrap();
    println!("RO02B2 start check: action={action:?} indexed={indexed} scanned={scanned}");
    client.close_owned_command_connection(60_000).await.unwrap();
}

/// One stored doc_node whose provenance lacks `chain` (rows written before the
/// field existed, or by another writer) must not fail the whole pending page:
/// the projection defaults it to an empty chain (R-C18).
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep original client and guard lifetimes through the full fixture and assertions."
)]
async fn a_pending_row_without_a_provenance_chain_still_reads() {
    let client = client(false).await;
    client
        .query_checked(
            "CREATE type::thing('doc_node', '00000000-0000-4000-8000-000000000001') SET
                space_id = 'chainless', role = 'chunk', embedding_model = NONE,
                revision = type::thing('doc_revision', '00000000-0000-4000-9000-000000000001'),
                span = { start: 0, end: 1200 }, node_key = 'node-1',
                position = 0, depth = 1, parent = NONE, text = NONE, collection = NONE,
                created_at = time::now(), updated_at = time::now(), created_by = 'test', deleted_at = NONE,
                security = { policy_id: 'household-v1', level: 2, labels: ['audience:owner'], handling: [] },
                provenance = { sources: [] }, subjects = [], subjects_state = 'complete';",
        )
        .await
        .expect("chainless row");
    let pending = DocNodeRepository::new(client.clone())
        .find_pending_embedding("chainless", 10)
        .await
        .expect("the pending page decodes a row without a chain");
    assert_eq!(pending.len(), 1);
    assert!(pending[0].base.provenance.chain.is_empty());
}
