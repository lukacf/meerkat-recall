//! A pending revision invalidates source-bound reviews, but leaves the published
//! import readable. Check the exact surviving claims on both APIs.
use super::*;
use elephant_mcp::handlers::{
    assertions::SearchAssertionsHandler, GetEntityHandler, GetEntityWithRelationsHandler,
    SearchEntitiesHandler, ToolDispatcher, UnifiedSearchHandler,
};
use elephant_storage::RelRepository;
use elephant_storage::{
    source_publication_manifest::metadata_fixture::publish_metadata_revision, AcceptSourceRevision,
    SourceMutation, SourcePublicationRepository, SourceRepository,
};
use elephant_types::{
    publication::SourcePrecondition,
    records::{
        predicate::{Cardinality, PredicateSemantics, SemanticsStatus},
        rel::{ClaimStatus, Rel},
        SourceType,
    },
};

const SCOPES: &[&str] = &[
    "read:entity",
    "read:assertion",
    "read:doc",
    "read:doc:metadata",
    "read:doc:raw",
    "read:source",
    "read:relationship",
];

async fn tool(storage: &StorageClient, name: &'static str, params: Value) -> Value {
    Box::pin(tool_without(storage, name, params, "")).await
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn tool_without(
    storage: &StorageClient,
    name: &'static str,
    params: Value,
    missing: &str,
) -> Value {
    let mut ctx = household_tool_context(storage);
    ctx.principal.scopes = SCOPES
        .iter()
        .filter(|s| **s != missing)
        .map(|s| (*s).to_owned())
        .collect();
    let mut tools = ToolDispatcher::new(ctx);
    tools.register(SearchEntitiesHandler::new(storage.clone()));
    tools.register(UnifiedSearchHandler::new(storage.clone()));
    tools.register(GetEntityHandler::new(storage.clone()));
    tools.register(GetEntityWithRelationsHandler::new(storage.clone()));
    tools.register(SearchAssertionsHandler::new(storage.clone()));
    tokio::spawn(async move { Box::pin(tools.execute(name, params)).await })
        .await
        .unwrap()
        .unwrap()
}

async fn check_surfaces(
    storage: &StorageClient,
    app: &Router,
    anchor: &RecordId,
    copies: &[(RecordId, RecordId)],
    phase: &str,
    expected_links: usize,
    hidden_claims: &[usize],
) {
    let owner = caller("owner", PrincipalKind::Human, SCOPES, 5);
    let query = json!({"query":"Jordan","limit":20,"use_vector":false});
    let search = timed_search(app, &owner, "Jordan", phase).await;
    let (status, get) = send(
        app,
        "GET",
        &format!("/v1/entities/{anchor}"),
        &owner,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{phase}: {get}");
    let entities = tool(storage, "search_entities", query.clone()).await;
    let all = tool(
        storage,
        "search_all",
        json!({"query":"Jordan","limit":20,"include":["entities"],"use_vector":false}),
    )
    .await;
    let by_id = tool(storage, "get_entity", json!({"id":anchor})).await;
    for row in [
        &search["results"][0],
        &get,
        &entities["data"]["items"][0],
        &all["data"]["entities"]["items"][0],
        &by_id["data"],
    ] {
        assert_eq!(row["id"], json!(anchor), "{phase}: {row}");
        let links = row["linked_records"].as_array().unwrap();
        assert_eq!(links.len(), expected_links, "{phase}: {row}");
        assert!(links
            .iter()
            .any(|link| link["id"] == json!(copies.last().unwrap().0)));
    }
    let (status, claims) = send(
        app,
        "POST",
        "/v1/assertions/search",
        &owner,
        json!({"query":"Jordan","limit":20}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{phase}: {claims}");
    let tool = tool(storage, "search_assertions", query).await;
    for results in [&claims["results"], &tool["data"]["items"]] {
        let rows = results.as_array().unwrap();
        assert_eq!(rows.len(), copies.len() - hidden_claims.len(), "{phase}");
        for (index, (_, claim)) in copies.iter().enumerate() {
            assert_eq!(
                rows.iter().any(|row| row["id"] == json!(claim)),
                !hidden_claims.contains(&index),
                "{phase}: claim {index}"
            );
        }
    }
}

/// Opening a joined record shows what every readable original relates to.
async fn check_connections(
    storage: &StorageClient,
    anchor: &RecordId,
    copies: &[(RecordId, RecordId)],
    expected: usize,
) {
    // Two documents say the same thing about two copies. The joined record
    // says it once, and names the other end. Several schools do not
    // contradict each other, so neither statement shows as disputed.
    elephant_storage::PredicateRegistryRepository::new(storage.clone())
        .upsert_semantics(
            SPACE,
            "attends",
            PredicateSemantics {
                cardinality: Cardinality::Many,
                ..PredicateSemantics::default()
            },
            SemanticsStatus::Configured,
            "",
        )
        .await
        .unwrap();
    for from in [anchor, &copies.last().unwrap().0] {
        let base = |table| BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into());
        let school = EntityRepository::new(storage.clone())
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("org"),
                "Elm School".into(),
            ))
            .await
            .unwrap();
        RelRepository::new(storage.clone())
            .create(Rel {
                base: base(TableName::Rel),
                subject: Link::new(from.clone()),
                object: Link::new(school.base.id),
                rel_type: "attends".into(),
                status: ClaimStatus::Disputed,
                confidence: 0.9,
                validity_window: None,
                evidence: Vec::new(),
                temporal_audit: None,
            })
            .await
            .unwrap();
    }
    let open = tool(storage, "get_entity_with_relations", json!({"id":anchor})).await;
    assert_eq!(
        open["data"]["entity"]["linked_records"]
            .as_array()
            .unwrap()
            .len(),
        expected,
        "{open}"
    );
    // Listing sources is a right of its own. Opening the two records is enough
    // to see that they are one, and the passages behind it still need theirs.
    for (missing, linked) in [
        ("read:source", expected),
        ("read:doc:raw", 0),
        ("read:assertion", 0),
    ] {
        let view = tool_without(storage, "get_entity", json!({"id":anchor}), missing).await;
        assert_eq!(view["data"]["id"], json!(anchor), "{view}");
        let shown = view["data"]["linked_records"]
            .as_array()
            .map_or(0, Vec::len);
        assert_eq!(shown, linked, "without {missing}: {view}");
    }
    let no_edges = tool_without(
        storage,
        "get_entity_with_relations",
        json!({"id":anchor}),
        "read:relationship",
    )
    .await;
    assert_eq!(
        no_edges["data"]["outgoing_relations"],
        json!([]),
        "{no_edges}"
    );
    assert_eq!(
        no_edges["data"]["incoming_relations"],
        json!([]),
        "{no_edges}"
    );
    let outgoing = open["data"]["outgoing_relations"].as_array().unwrap();
    assert_eq!(outgoing.len(), 1, "{open}");
    assert_eq!(outgoing[0]["out_name"], "Elm School", "{open}");
    assert_eq!(outgoing[0]["status"], "candidate", "{open}");
    // Filter by the readable endpoint or predicate and resume by visible offset.
    for (ask, count) in [
        (json!({"relation":"Attend"}), 1),
        (json!({"relation":"owns"}), 0),
        (json!({"about":"elm"}), 1),
        (json!({"about":"oak"}), 0),
        (json!({"offset":1}), 0),
    ] {
        let mut params = ask.clone();
        params["id"] = json!(anchor);
        let view = tool(storage, "get_entity_with_relations", params).await;
        let rows = view["data"]["outgoing_relations"].as_array().unwrap();
        assert_eq!(rows.len(), count, "{ask}: {view}");
    }
    let raw = tool(
        storage,
        "get_entity_with_relations",
        json!({"id":anchor,"original":true}),
    )
    .await;
    assert!(raw["data"]["entity"].get("linked_records").is_none());

    // The edge is independently readable. The other endpoint has a public
    // row but its name is backed by a source above this reader's clearance.
    let base = |table| BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into());
    let mut parent = base(TableName::Source);
    parent.security.level = 8;
    let source = SourceRepository::new(storage.clone())
        .create(elephant_types::records::Source::new(
            parent,
            SourceType::Manual,
            "private-school-source".into(),
        ))
        .await
        .unwrap();
    let mut endpoint = base(TableName::Entity);
    endpoint.provenance.sources.push(source.base.id);
    let school = EntityRepository::new(storage.clone())
        .create(Entity::new(
            endpoint,
            EntityType::new("org"),
            "Restricted school".into(),
        ))
        .await
        .unwrap();
    RelRepository::new(storage.clone())
        .create(Rel {
            base: base(TableName::Rel),
            subject: Link::new(copies.last().unwrap().0.clone()),
            object: Link::new(school.base.id),
            rel_type: "visits".into(),
            status: ClaimStatus::Approved,
            confidence: 1.0,
            validity_window: None,
            evidence: Vec::new(),
            temporal_audit: None,
        })
        .await
        .unwrap();
    let restricted = tool_without(
        storage,
        "get_entity_with_relations",
        json!({"id":anchor}),
        "read:source",
    )
    .await;
    let edges = restricted["data"]["outgoing_relations"].as_array().unwrap();
    assert_eq!(edges.len(), 2, "{restricted}");
    let visits = edges
        .iter()
        .find(|rel| rel["rel_type"] == "visits")
        .unwrap();
    assert!(visits.get("out_name").is_none(), "{restricted}");
    assert!(!restricted.to_string().contains("Restricted school"));
    let by_hidden_name = tool_without(
        storage,
        "get_entity_with_relations",
        json!({"id":anchor,"about":"restricted"}),
        "read:source",
    )
    .await;
    assert_eq!(by_hidden_name["data"]["outgoing_relations"], json!([]));
    assert!(by_hidden_name["data"].get("relation_kinds").is_none());
}

async fn mutation(
    repo: &SourcePublicationRepository,
    source_id: &RecordId,
    op: &str,
) -> SourceMutation {
    let head = repo.head(SPACE, source_id).await.unwrap().unwrap();
    SourceMutation {
        space_id: SPACE.into(),
        source_id: source_id.clone(),
        expected: SourcePrecondition::Generation(head.generation),
        idempotency_key: op.into(),
        request_fingerprint: op.into(),
        actor: "owner".into(),
        authorized: repo
            .authorization_snapshot(SPACE, source_id)
            .await
            .unwrap()
            .unwrap(),
        authorized_document: None,
    }
}

// A native edit retains historical_origin. An untouched import alone takes
// the earlier historical_unknown path and misses the projection regression.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn rewrite(
    storage: &StorageClient,
    row: CanonicalRecord,
    changed: CanonicalRecord,
    id: &str,
) {
    let canonical = CanonicalRepository::new(storage.clone());
    let mut plan = CanonicalPlan {
        observed_epoch: canonical.epoch(SPACE).await.unwrap(),
        ..CanonicalPlan::default()
    };
    plan.push(Some(row), Some(changed)).unwrap();
    canonical
        .commit(CanonicalCommit {
            space_id: SPACE.into(),
            commit_id: id.into(),
            input_fingerprint: id.into(),
            replay_output: None,
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources: vec![],
            }),
            plan,
        })
        .await
        .unwrap();
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn replace_source(
    storage: &StorageClient,
    n: usize,
) -> elephant_types::publication::OperationReceipt {
    let repo = SourcePublicationRepository::new(storage.clone());
    let head = repo
        .external_head(SPACE, SourceType::Manual, &format!("fixture-{n:04}"))
        .await
        .unwrap()
        .unwrap();
    let source = SourceRepository::new(storage.clone())
        .get(SPACE, &head.source_id)
        .await
        .unwrap()
        .unwrap();
    let key = format!("replacement-{n}");
    let accepted = repo
        .accept(AcceptSourceRevision {
            source,
            revision_id: key.clone(),
            expected: SourcePrecondition::Generation(head.generation),
            idempotency_key: key.clone(),
            request_fingerprint: key,
            reactivate: false,
            recreate_after_erasure: false,
            authorized: repo
                .authorization_snapshot(SPACE, &head.source_id)
                .await
                .unwrap(),
            authorized_document: None,
        })
        .await
        .unwrap();
    let next = repo.head(SPACE, &head.source_id).await.unwrap().unwrap();
    assert_eq!(next.published_revision, head.published_revision);
    assert_ne!(next.desired_revision, next.published_revision);
    accepted
}

// Force a cited source to change between resolution and verification on
// both full attempts. The last attempt must rebuild an unjoined response.
async fn race_publication(storage: &StorageClient, anchor: &RecordId) {
    use elephant_storage::{
        identity_review::household::Household, read_eligibility::with_read_fence_retry,
    };
    let result = Box::pin(with_read_fence_retry(
        storage.clone(),
        3,
        |attempt| async move {
            let mut people = Household::open(Some(storage), SPACE, &|_| true, None)
                .await
                .unwrap();
            let person = EntityRepository::new(storage.clone())
                .get(SPACE, anchor)
                .await
                .unwrap()
                .unwrap();
            let view = Box::pin(people.resolve_search(person)).await.unwrap();
            if attempt < 2 {
                assert!(!view.linked_records.is_empty());
                // The writer owns a separate request, outside the reader's caches.
                let writer = storage.clone();
                tokio::spawn(async move { replace_source(&writer, 10 + attempt).await })
                    .await
                    .unwrap();
            }
            people.verify().await.map(|()| (attempt, view))
        },
    ))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.0, 2);
    assert_eq!(&result.1.entity.base.id, anchor);
    assert!(result.1.linked_records.is_empty());
}

async fn update_during_search(
    storage: &StorageClient,
    app: &Router,
    owner: &VerifiedCallerContext,
    anchor: &RecordId,
) -> elephant_types::publication::OperationReceipt {
    let mut writers = Vec::new();
    for n in 0..10 {
        let writer = storage.clone();
        writers.push(tokio::spawn(
            async move { replace_source(&writer, n).await },
        ));
    }
    let (rest, mcp) = tokio::join!(
        Box::pin(timed_search(app, owner, "Jordan", "during updates")),
        Box::pin(tool(
            storage,
            "search_entities",
            json!({"query":"Jordan","use_vector":false})
        )),
    );
    assert_eq!(rest["results"][0]["id"], json!(anchor));
    assert_eq!(mcp["data"]["items"][0]["id"], json!(anchor));
    let mut writers = writers.into_iter();
    let accepted = writers.next().unwrap().await.unwrap();
    for writer in writers {
        writer.await.unwrap();
    }
    accepted
}

#[tokio::test]
async fn household_search_survives_cited_source_lifecycle() {
    Box::pin(lifecycle()).await;
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn lifecycle() {
    let storage = StorageClient::new_memory().await.unwrap();
    let (anchor, copies) = storage
        .with_transfer_barrier(&"b".repeat(64), |exclusive| async move {
            Box::pin(published_fixture::<13>(&exclusive)).await
        })
        .await
        .unwrap();
    let before = EntityRepository::new(storage.clone())
        .get(SPACE, &copies[0].0)
        .await
        .unwrap()
        .unwrap();
    let mut after = before.clone();
    after.summary = Some("Updated name summary".into());
    Box::pin(rewrite(
        &storage,
        CanonicalRecord::Entity(Box::new(before)),
        CanonicalRecord::Entity(Box::new(after)),
        "rewrite-person",
    ))
    .await;
    grant(&storage, "owner", SCOPES).await;
    let app = signed_routes(&storage);
    let owner = caller("owner", PrincipalKind::Human, SCOPES, 5);
    Box::pin(seed(&storage, &anchor, &copies, &app, &owner)).await;
    // Bind one review directly to its source. This exercises the strict
    // receipt check before the batch even projects that pair's endpoints.
    let repo = SourcePublicationRepository::new(storage.clone());
    let head = repo
        .external_head(SPACE, SourceType::Manual, "fixture-0002")
        .await
        .unwrap()
        .unwrap();
    let bound = EntityPair::new(anchor.clone(), copies[2].0.clone()).unwrap();
    let mut review = identity_review::stored(&storage, SPACE, &bound)
        .await
        .unwrap()
        .unwrap();
    review.receipt = "source-bound".into();
    let mut plan = CanonicalPlan::default();
    plan.identity_reviews.push(identity_review::PairWrite {
        pair: bound.clone(),
        grant: identity_review::grant(&storage, SPACE)
            .await
            .unwrap()
            .unwrap(),
        review,
    });
    let canonical = CanonicalRepository::new(storage.clone());
    Box::pin(commit_reviews(
        &canonical,
        "source-bound".into(),
        plan,
        vec![
            elephant_storage::canonical_commit::PublishedSourceFence::Head {
                source_id: head.source_id,
                generation: head.generation,
                published_revision: head.published_revision.unwrap(),
            },
        ],
    ))
    .await;
    Box::pin(check_surfaces(
        &storage,
        &app,
        &anchor,
        &copies,
        "published",
        13,
        &[],
    ))
    .await;

    // HTTP and MCP must agree when reading a published join without source access.
    let scopes: Vec<_> = SCOPES
        .iter()
        .copied()
        .filter(|scope| *scope != "read:source")
        .collect();
    let reader = caller("owner", PrincipalKind::Human, &scopes, 5);
    let (status, row) = send(
        &app,
        "GET",
        &format!("/v1/entities/{anchor}"),
        &reader,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert_eq!(
        row["linked_records"].as_array().unwrap().len(),
        copies.len()
    );
    let view = tool_without(&storage, "get_entity", json!({"id":anchor}), "read:source").await;
    assert_eq!(view["data"]["linked_records"], row["linked_records"]);

    let before = AssertionRepository::new(storage.clone())
        .get(SPACE, &copies[1].1)
        .await
        .unwrap()
        .unwrap();
    let mut after = before.clone();
    after.confidence = 0.9;
    Box::pin(rewrite(
        &storage,
        CanonicalRecord::Assertion(Box::new(before)),
        CanonicalRecord::Assertion(Box::new(after.clone())),
        "rewrite-claim",
    ))
    .await;
    Box::pin(race_publication(&storage, &anchor)).await;
    let accepted = Box::pin(update_during_search(&storage, &app, &owner, &anchor)).await;
    // The native rewrite of claim 1 has its own authority. All untouched
    // claims still refer to published imports, including the pending ones.
    Box::pin(check_surfaces(
        &storage,
        &app,
        &anchor,
        &copies,
        "accepted",
        1,
        &[1],
    ))
    .await;
    assert!(
        elephant_storage::assertion_review::review_evidence(&storage, &after, &|_| true)
            .await
            .unwrap()
            .is_none()
    );
    let pair = EntityPair::new(anchor.clone(), copies[0].0.clone()).unwrap();
    assert!(
        Box::pin(identity_review::decision(&storage, SPACE, &pair, &|_| true))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Box::pin(identity_review::decision(&storage, SPACE, &bound, &|_| {
            true
        }))
        .await
        .unwrap()
        .is_none()
    );
    assert!(matches!(
        canonical.receipt(SPACE, "source-bound").await,
        Err(elephant_storage::StorageError::Conflict(code)) if code == "receipt_source_not_current"
    ));
    Box::pin(publish_metadata_revision(&storage, &accepted)).await;
    let source = &accepted.source_id;
    let head = repo.head(SPACE, source).await.unwrap().unwrap();
    assert_eq!(head.published_revision, accepted.desired_revision);
    Box::pin(check_surfaces(
        &storage,
        &app,
        &anchor,
        &copies,
        "replaced",
        1,
        &[0, 1],
    ))
    .await;
    Box::pin(repo.retract(mutation(&repo, source, "delete").await))
        .await
        .unwrap();
    Box::pin(check_surfaces(
        &storage,
        &app,
        &anchor,
        &copies,
        "deleted",
        1,
        &[0, 1],
    ))
    .await;
    Box::pin(repo.erase_live(mutation(&repo, source, "erase").await))
        .await
        .unwrap();
    Box::pin(check_surfaces(
        &storage,
        &app,
        &anchor,
        &copies,
        "erased",
        1,
        &[0, 1],
    ))
    .await;
    Box::pin(check_connections(&storage, &anchor, &copies, 1)).await;
}
