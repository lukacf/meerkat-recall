//! Signed human/service identities, current space grants, both stores, and the HTTP entry.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]
use super::*;
use axum::{body::Body, http::Request, Router};
use elephant_auth::{
    Claims, ExactId, IssuerMapping, IssuerMappings, LegacyVerifier, PrincipalKind,
};
use elephant_storage::{EntityRepository, SpaceConfigRepository, StorageClient};
use elephant_types::records::{
    base::{BaseFields, SubjectsState},
    Entity, EntityType, SpaceConfig,
};
use serde_json::{json, Value};
use tower::ServiceExt;

const SPACE: &str = "pair-authority";
const KEY: &str = "independent-test-secret-for-signed-human-caller";
const ISSUER: &str = "identity-facility";
const AUD: &str = "recall";

fn caller(
    subject: &str,
    kind: PrincipalKind,
    scopes: &[&str],
    level: i32,
) -> VerifiedCallerContext {
    let now = Utc::now().timestamp();
    let claims: Claims = serde_json::from_value(json!({"sub":subject,"exp":now+300,"iat":now,
        "iss":ISSUER,"aud":[AUD],"space_id":SPACE,"scopes":scopes,"security_level":level}))
    .unwrap();
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(KEY.as_bytes()),
    )
    .unwrap();
    let id = |s: &str| ExactId::new(s).unwrap();
    let mappings = IssuerMappings::new([IssuerMapping {
        issuer: id(ISSUER),
        audience: id(AUD),
        trust_domain: id("qualified-domain"),
        legacy_kind: kind,
    }])
    .unwrap();
    LegacyVerifier {
        secret: KEY,
        algorithm: jsonwebtoken::Algorithm::HS256,
        issuer: Some(ISSUER),
        audience: Some(AUD),
        mappings: Some(&mappings),
    }
    .verify(&token)
    .unwrap()
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    caller: &VerifiedCallerContext,
    body: Value,
) -> (StatusCode, Value) {
    let bearer = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        caller.claims(),
        &jsonwebtoken::EncodingKey::from_secret(KEY.as_bytes()),
    )
    .unwrap();
    let body = body.to_string();
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header("content-length", body.len())
        .header("X-Space-Id", SPACE)
        .header("Authorization", format!("Bearer {bearer}"))
        .body(Body::from(body))
        .unwrap();
    // Run the signed service on its own task, as on the HTTP server.
    let response = tokio::spawn(app.clone().oneshot(request))
        .await
        .unwrap()
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

fn pre(view: &Value, body: Value) -> Value {
    let mut body = body;
    body["expected_version"] = view["pair_version"].clone();
    body["endpoint_snapshot"] = view["endpoint_snapshot"].clone();
    body
}

async fn grant(storage: &StorageClient, subject: &str, scopes: &[&str]) -> SpaceGrant {
    SpaceGrantRepository::new(storage.clone())
        .replace(
            SpaceGrant {
                space_id: SPACE.into(),
                subject: subject.into(),
                active: true,
                generation: String::new(),
                scopes: scopes.iter().map(|s| (*s).into()).collect(),
                updated_by: "test admin".into(),
                updated_at: Utc::now(),
            },
            None,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn protected_identity_pairs_authenticate_reauthorize_and_restore_an_exact_answer() {
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            StorageClient::new_memory().await.unwrap()
        };
        elephant_migrations::apply_schema(&storage).await.unwrap();
        Box::pin(check(&storage)).await;
    }
}

async fn check(storage: &StorageClient) {
    let privileged = ["read:entity", WRITE_SCOPE];
    let alice = caller("alice", PrincipalKind::Human, &privileged, 3);
    let bob = caller("bob", PrincipalKind::Human, &privileged, 3);
    let bot = caller("machine", PrincipalKind::ServiceAccount, &privileged, 3);
    let scoped = caller("scoped", PrincipalKind::Human, &["read:entity", "*"], 3);
    let low = caller("low", PrincipalKind::Human, &privileged, 0);
    let reader = caller("reader", PrincipalKind::Human, &privileged, 3);
    let config:SpaceConfig=serde_json::from_value(json!({"id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,"created_by":"admin",
        "created_at":Utc::now(),"updated_at":Utc::now(),"embedding_provider":"fake","embedding_model":"fixture","embedding_dims":3,"security":{"policy_id":"default","level":0,"labels":[],"handling":[]},"provenance":{}})).unwrap();
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .unwrap();
    let alice_grant = grant(storage, "alice", &privileged).await;
    for subject in ["bob", "machine", "low", "scoped"] {
        grant(storage, subject, &privileged).await;
    }
    grant(storage, "reader", &["read:entity", "*"]).await;
    let entities = EntityRepository::new(storage.clone());
    let mut rows = Vec::new();
    for (name, level) in [
        ("First source-local record", 0),
        ("Second source-local record", 2),
    ] {
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            SPACE.into(),
            "source".into(),
        );
        base.security.level = level;
        base.subjects_state = SubjectsState::Complete;
        rows.push(
            entities
                .create(Entity::new(base, EntityType::new("person"), name.into()))
                .await
                .unwrap(),
        );
    }
    let app = super::super::identity_routes().with_state(Arc::new(IdentityState::new(
        storage.clone(),
        Arc::new(crate::authz::AuthzService::new()),
    )));
    let auth = Arc::new(crate::AuthConfig {
        secret: KEY.into(),
        issuer: Some(ISSUER.into()),
        audience: Some(AUD.into()),
        ..crate::AuthConfig::default()
    });
    let trust: crate::decision_trust::HumanDecisionTrust = serde_json::from_value(json!({
        "issuer":ISSUER,"audience":AUD,"trust_domain":"qualified-domain",
        "human_subjects":["alice","bob","low","scoped","reader"]
    }))
    .unwrap();
    trust.validate(&auth).unwrap();
    let app = crate::authenticated_data_routes(
        app,
        auth,
        Arc::new(crate::runtime::RuntimeManager::new_with_storage_for_tests(
            storage.clone(),
        )),
    )
    .unwrap()
    .layer(Extension(Arc::new(trust)));
    let path = format!(
        "/v1/identity/decisions/{}/{}",
        rows[0].base.id, rows[1].base.id
    );
    let reverse = format!(
        "/v1/identity/decisions/{}/{}",
        rows[1].base.id, rows[0].base.id
    );
    let withdraw = format!("{path}/withdraw");
    let decisions = PairDecisionRepository::new(storage.clone());
    let original_epoch = decisions.observe(SPACE).await.unwrap();
    let (status, initial) = send(&app, "GET", &path, &alice, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    assert_eq!(initial["pair_version"], 0);
    assert!(initial["standing"].is_null());
    let (status, unchanged) = send(&app, "POST", &withdraw, &alice, pre(&initial, json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{unchanged}");
    assert_eq!(unchanged["history"], json!([]));
    assert_eq!(decisions.observe(SPACE).await.unwrap(), original_epoch);
    let item = pre(&initial, json!({"answer":"same"}));
    for caller in [&bot, &scoped, &reader] {
        assert_eq!(
            send(&app, "PUT", &path, caller, item.clone()).await.0,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        send(&app, "GET", &path, &low, Value::Null).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&app, "PUT", &path, &bob, item.clone()).await.1["error_code"],
        "identity_decision_stale"
    );
    let mut changed = rows[0].clone();
    changed.display_name = "Materially different identity".into();
    entities
        .update(SPACE, &changed.base.id, changed.clone())
        .await
        .unwrap();
    assert_eq!(
        send(&app, "PUT", &path, &alice, item).await.1["error_code"],
        "identity_decision_stale"
    );
    // Simulate an endpoint edit landing after the server authorized the pair
    // but before the storage transaction starts. Pair version is still zero.
    let pair = EntityPair::new(rows[0].base.id.clone(), rows[1].base.id.clone()).unwrap();
    let conflict = decisions
        .record(PairWrite {
            space: SPACE,
            pair: &pair,
            epoch: original_epoch.as_deref(),
            grant: &alice_grant,
            caller: &alice,
            expected_version: 0,
            action: PairAction::Answer {
                answer: Answer::Same,
            },
        })
        .await
        .unwrap_err();
    assert!(matches!(conflict, StorageError::Conflict(reason) if reason==STALE));
    assert_eq!(decisions.read(SPACE, &pair).await.unwrap().version(), 0);
    drop(decisions);
    let (status, initial) = send(&app, "GET", &reverse, &alice, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    let yes = pre(&initial, json!({"answer":"same"}));
    let no = pre(&initial, json!({"answer":"different"}));
    let (first, second) = tokio::join!(
        send(&app, "PUT", &path, &alice, yes),
        send(&app, "PUT", &path, &alice, no)
    );
    let (success, refused) = if first.0 == StatusCode::OK {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(success.0, StatusCode::OK, "{success:?}");
    assert_eq!(
        refused.1["error_code"], "identity_decision_stale",
        "{refused:?}"
    );
    assert_eq!(
        success.1["standing"]["actor"],
        json!({"domain":"qualified-domain","id":"alice"})
    );
    assert_eq!(success.1["pair_version"], 1);
    let (status, queue) = send(
        &app,
        "GET",
        "/v1/identity/reviews?limit=5",
        &alice,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{queue}");
    assert_eq!(queue[0]["standing"], success.1["standing"]);
    let (status, hidden) = send(&app, "GET", "/v1/identity/reviews", &low, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(hidden, json!([]));
    let direct = elephant_storage::identity_review::decision(storage, SPACE, &pair, &|_| true)
        .await
        .unwrap()
        .unwrap();
    assert!(!direct.machine);
    assert!(direct.answer.is_some());
    let (_, bview) = send(&app, "GET", &path, &bob, Value::Null).await;
    assert_eq!(
        send(
            &app,
            "POST",
            &withdraw,
            &bob,
            pre(&bview, json!({"decision_version":1}))
        )
        .await
        .1["error_code"],
        "identity_decision_not_owned"
    );
    let (status, banswer) = send(
        &app,
        "PUT",
        &path,
        &bob,
        pre(&bview, json!({"answer":"different"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{banswer}");
    assert_eq!(banswer["pair_version"], 2);
    let (status, bnew) = send(
        &app,
        "PUT",
        &path,
        &bob,
        pre(&banswer, json!({"answer":"same"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bnew}");
    assert_eq!(
        send(
            &app,
            "POST",
            &withdraw,
            &bob,
            pre(&bnew, json!({"decision_version":2}))
        )
        .await
        .1["error_code"],
        "identity_decision_not_owned"
    );
    let (status, restored) = send(
        &app,
        "POST",
        &withdraw,
        &bob,
        pre(&bnew, json!({"decision_version":3})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{restored}");
    assert_eq!(restored["standing"], success.1["standing"]);
    assert_eq!(restored["pair_version"], 4);
    assert_eq!(restored["history"].as_array().unwrap().len(), 4);
    let dispositions = restored["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["state"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        dispositions,
        ["in_force", "superseded", "withdrawn", "withdrawal"]
    );
    assert_eq!(
        entities
            .get(SPACE, &rows[0].base.id)
            .await
            .unwrap()
            .unwrap()
            .display_name,
        changed.display_name
    );
    let (status, visible) = send(&app, "GET", &path, &reader, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{visible}");
    assert_eq!(visible["standing"], restored["standing"]);
    assert!(visible["my_decision_version"].is_null());
    let (_, own) = send(&app, "GET", &path, &alice, Value::Null).await;
    let (status, empty) = send(
        &app,
        "POST",
        &withdraw,
        &alice,
        pre(&own, json!({"decision_version":1})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert!(empty["standing"].is_null());
    assert!(empty["my_decision_version"].is_null());
    assert_eq!(empty["pair_version"], 5);
    let withdrawn = elephant_storage::identity_review::decision(storage, SPACE, &pair, &|_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(withdrawn.answer, None);
    assert_ne!(withdrawn.version, direct.version);
    let (status, before) = send(
        &app,
        "PUT",
        &path,
        &alice,
        pre(&empty, json!({"answer":"different"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{before}");
    let mut revoked = alice_grant.clone();
    revoked.active = false;
    SpaceGrantRepository::new(storage.clone())
        .replace(revoked, Some(&alice_grant.generation))
        .await
        .unwrap();
    assert_eq!(
        send(
            &app,
            "POST",
            &withdraw,
            &alice,
            pre(&before, json!({"decision_version":1}))
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&app, "GET", &path, &alice, Value::Null).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(
            &app,
            "GET",
            &format!(
                "/v1/identity/decisions/{}/{}",
                rows[0].base.id,
                RecordId::new_v4(TableName::Assertion)
            ),
            &bob,
            Value::Null
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    let mut hidden = rows[1].clone();
    hidden.base.security.level = 8;
    entities
        .update(SPACE, &hidden.base.id, hidden.clone())
        .await
        .unwrap();
    drop(entities);
    let response = send(&app, "GET", &path, &bob, Value::Null).await;
    assert_eq!(response.0, StatusCode::NOT_FOUND);
    assert!(response.1.get("history").is_none());
    Box::pin(check_source_lifecycle(storage, changed, &pair, 6)).await;
}

async fn check_source_lifecycle(
    storage: &StorageClient,
    mut endpoint: Entity,
    pair: &EntityPair,
    version: u64,
) {
    use elephant_storage::source_publication::{
        AcceptSourceRevision, SourceMutation, SourcePublicationRepository,
    };
    use elephant_types::publication::SourcePrecondition;
    use elephant_types::records::{Source, SourceType};

    let repo = SourcePublicationRepository::new(storage.clone());
    let mut source = Source::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Source),
            SPACE.into(),
            "test".into(),
        ),
        SourceType::Manual,
        "source-content".into(),
    );
    source.external_id = Some("decision-source".into());
    let accepted = repo
        .accept(AcceptSourceRevision {
            source,
            revision_id: "r1".into(),
            expected: SourcePrecondition::Absent,
            idempotency_key: "accept-decision-source".into(),
            request_fingerprint: "decision-source-r1".into(),
            reactivate: false,
            recreate_after_erasure: false,
            authorized: None,
            authorized_document: None,
        })
        .await
        .unwrap();
    let source_id = accepted.source_id;
    endpoint.base.provenance.sources = vec![source_id.clone()];
    let entities = EntityRepository::new(storage.clone());
    entities
        .update(SPACE, &endpoint.base.id, endpoint.clone())
        .await
        .unwrap();
    let mutation = |generation: String, key: &'static str| {
        let repo = &repo;
        let source_id = &source_id;
        async move {
            SourceMutation {
                space_id: SPACE.into(),
                source_id: source_id.clone(),
                expected: SourcePrecondition::Generation(generation),
                actor: "fixture".into(),
                idempotency_key: key.into(),
                request_fingerprint: key.into(),
                authorized_document: None,
                authorized: repo
                    .authorization_snapshot(SPACE, source_id)
                    .await
                    .unwrap()
                    .unwrap(),
            }
        }
    };
    let retract = repo
        .retract(mutation(accepted.source_generation, "retract-decision-source").await)
        .await
        .unwrap();
    assert!(entities
        .get(SPACE, &endpoint.base.id)
        .await
        .unwrap()
        .is_none());
    drop(entities);
    assert_eq!(
        PairDecisionRepository::new(storage.clone())
            .read(SPACE, pair)
            .await
            .unwrap()
            .version(),
        version
    );
    repo.erase_live(mutation(retract.source_generation, "erase-decision-source").await)
        .await
        .unwrap();
    drop(repo);
    assert!(
        elephant_storage::identity_review::decision(storage, SPACE, pair, &|_| true)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!elephant_storage::identity_review::pairs(storage, SPACE)
        .await
        .unwrap()
        .contains(pair));
    assert_eq!(
        PairDecisionRepository::new(storage.clone())
            .read(SPACE, pair)
            .await
            .unwrap()
            .version(),
        0
    );
}

#[tokio::test]
async fn household_search_reads_and_facts_split_on_withdrawal_and_hide_the_unreadable_side() {
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            StorageClient::new_memory().await.unwrap()
        };
        elephant_migrations::apply_schema(&storage).await.unwrap();
        Box::pin(household_read_case(&storage)).await;
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_read_case(storage: &StorageClient) {
    use crate::routes::spaces;
    use elephant_storage::identity_review::REVIEWER;
    household_space(storage).await;
    let scopes = [
        "read:entity",
        "read:assertion",
        "read:relationship",
        WRITE_SCOPE,
    ];
    let owner = caller("alice", PrincipalKind::Human, &scopes, 5);
    let child = caller("child", PrincipalKind::Human, &scopes[..3], 0);
    let human = grant(storage, "alice", &scopes).await;
    grant(storage, "child", &scopes[..3]).await;
    let service = Arc::new(crate::authz::AuthzService::new());
    let state = Arc::new(spaces::SpaceApiState::new(storage.clone(), service));
    let mut ids = Vec::new();
    for (index, name, level) in [
        (1, "Case Alias", 0),
        (2, "Case Homonym", 0),
        (3, "Case Person", 2),
    ] {
        let id = RecordId::new(TableName::Entity, uuid::Uuid::from_u128(index));
        let mut base = BaseFields::new(id.clone(), SPACE.into(), "fixture".into());
        base.security.level = level;
        base.subjects_state = SubjectsState::Complete;
        state
            .entity_repo
            .create(Entity::new(base, EntityType::new("person"), name.into()))
            .await
            .unwrap();
        ids.push(id);
    }
    let alias = &ids[0];
    let anchor = &ids[2];
    grant(
        storage,
        REVIEWER,
        &["review:identity", &format!("anchor:identity:{anchor}")],
    )
    .await;
    for (id, predicate, level) in [
        (alias, "school", 0),
        (anchor, "address", 2),
        (alias, "hidden", 7),
    ] {
        spaces::entity_facts_tests::attribute_slot(
            SPACE, &state, id, predicate, predicate, level, 0,
        )
        .await;
    }
    let decisions = PairDecisionRepository::new(storage.clone());
    let pair = EntityPair::new(alias.clone(), anchor.clone()).unwrap();
    let record = async |action, expected_version| {
        decisions
            .record(PairWrite {
                space: SPACE,
                pair: &pair,
                epoch: decisions.observe(SPACE).await.unwrap().as_deref(),
                grant: &human,
                caller: &owner,
                expected_version,
                action,
            })
            .await
            .unwrap()
    };
    record(
        PairAction::Answer {
            answer: Answer::Same,
        },
        0,
    )
    .await;
    let app = household_routes(storage, state);
    let search = "/v1/entities/search";
    let path = format!("/v1/entities/{alias}");
    let facts = |id: &RecordId| format!("/api/v1/spaces/{SPACE}/entities/{id}/facts");
    let (status, first) = send(
        &app,
        "POST",
        search,
        &owner,
        json!({"query":"Case","limit":1}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["total"], 2, "{first}");
    assert_eq!(first["results"][0]["id"], json!(anchor));
    assert_eq!(first["results"][0]["linked_records"][0]["id"], json!(alias));
    let (_, next) = send(
        &app,
        "POST",
        search,
        &owner,
        json!({"query":"Case","limit":1,"cursor":first["cursor"]}),
    )
    .await;
    assert_eq!(next["results"][0]["id"], json!(ids[1]), "{next}");
    assert_eq!(next["has_more"], false);
    let (_, one) = send(
        &app,
        "POST",
        search,
        &owner,
        json!({"query":"Alias","include_total":false}),
    )
    .await;
    assert_eq!(one["results"][0]["id"], json!(anchor));
    let (_, joined) = send(&app, "GET", &path, &owner, Value::Null).await;
    assert_eq!(joined["id"], json!(anchor));
    let (_, raw) = send(
        &app,
        "GET",
        &format!("{path}?original=true"),
        &owner,
        Value::Null,
    )
    .await;
    assert_eq!(raw["id"], json!(alias));
    assert!(raw.get("linked_records").is_none());
    for id in [alias, anchor] {
        let (status, combined) = send(&app, "GET", &facts(id), &owner, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{combined}");
        assert_eq!(combined["facts"].as_array().unwrap().len(), 2, "{combined}");
        assert!(!combined.to_string().contains("hidden"));
    }
    let (_, limited) = send(&app, "GET", &path, &child, Value::Null).await;
    assert_eq!(limited, raw);
    let (_, page) = send(&app, "POST", search, &child, json!({"query":"Case"})).await;
    assert_eq!(page["total"], 2, "{page}");
    assert!(!page.to_string().contains(&anchor.to_string()));
    assert!(!page.to_string().contains("linked_records"));
    let (_, own) = send(&app, "GET", &facts(alias), &child, Value::Null).await;
    assert_eq!(own["facts"].as_array().unwrap().len(), 1);
    assert_eq!(own["facts"][0]["predicate_id"], "school");
    Box::pin(household_mcp_case(storage, alias, anchor, &ids[1])).await;
    record(
        PairAction::Withdraw {
            decision_version: 1,
        },
        1,
    )
    .await;
    let (_, split) = send(&app, "POST", search, &owner, json!({"query":"Case"})).await;
    assert_eq!(split["total"], 3, "{split}");
    assert!(!split.to_string().contains("linked_records"));
    assert_eq!(send(&app, "GET", &path, &owner, Value::Null).await.1, raw);
    assert_eq!(
        send(&app, "GET", &facts(alias), &owner, Value::Null)
            .await
            .1,
        own
    );
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_mcp_case(
    storage: &StorageClient,
    alias: &RecordId,
    anchor: &RecordId,
    homonym: &RecordId,
) {
    use elephant_mcp::handlers::{GetEntityHandler, SearchEntitiesHandler, ToolHandler};
    let mut ctx = household_tool_context(storage);
    let search = SearchEntitiesHandler::new(storage.clone());
    let first = search
        .execute(&ctx, json!({"query":"Case","limit":1,"use_vector":false}))
        .await
        .unwrap();
    assert_eq!(first["data"]["items"][0]["id"], json!(anchor), "{first}");
    let next=search.execute(&ctx,json!({"query":"Case","limit":1,"use_vector":false,"cursor":first["data"]["next_cursor"]})).await.unwrap();
    assert_eq!(next["data"]["items"][0]["id"], json!(homonym), "{next}");
    assert_eq!(next["data"]["has_more"], false);
    let get = GetEntityHandler::new(storage.clone());
    let joined = get.execute(&ctx, json!({"id":alias})).await.unwrap();
    assert_eq!(joined["data"]["id"], json!(anchor), "{joined}");
    let raw = get
        .execute(&ctx, json!({"id":alias,"original":true}))
        .await
        .unwrap();
    assert_eq!(raw["data"]["id"], json!(alias));
    ctx.principal.subject_allowlist = Some([alias.clone()].into());
    let restricted = get.execute(&ctx, json!({"id":alias})).await.unwrap();
    assert_eq!(restricted, raw);
}

fn household_tool_context(storage: &StorageClient) -> elephant_mcp::handlers::ToolContext {
    elephant_mcp::handlers::ToolContext::new(
        storage.clone(),
        elephant_policy::Principal {
            space_id: SPACE.into(),
            scopes: ["read:entity".to_owned()].into(),
            clearances: vec![elephant_policy::Clearance {
                policy_id: "default".into(),
                max_level: 5,
                labels: std::collections::HashSet::new(),
                handling_allow: std::collections::HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: std::collections::HashSet::new(),
        },
    )
}

async fn household_space(storage: &StorageClient) {
    let config:SpaceConfig=serde_json::from_value(json!({"id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,"created_by":"admin",
        "created_at":Utc::now(),"updated_at":Utc::now(),"embedding_provider":"fake","embedding_model":"fixture","embedding_dims":3,"security":{"policy_id":"default","level":0,"labels":[],"handling":[]},"provenance":{}})).unwrap();
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .unwrap();
}

fn household_routes(
    storage: &StorageClient,
    state: Arc<crate::routes::spaces::SpaceApiState>,
) -> Router {
    use crate::routes::{entities, spaces};
    let service = state.authz.clone();
    let app = entities::entity_routes()
        .with_state(Arc::new(entities::AppState::new(
            storage.clone(),
            service.clone(),
        )))
        .merge(
            crate::routes::assertions::assertion_routes().with_state(Arc::new(
                crate::routes::assertions::AssertionsState::new(storage.clone(), service),
            )),
        )
        .merge(spaces::space_routes().with_state(state));
    crate::authenticated_data_routes(
        app,
        Arc::new(crate::AuthConfig {
            secret: KEY.into(),
            issuer: Some(ISSUER.into()),
            audience: Some(AUD.into()),
            ..crate::AuthConfig::default()
        }),
        Arc::new(crate::runtime::RuntimeManager::new_with_storage_for_tests(
            storage.clone(),
        )),
    )
    .unwrap()
}

#[tokio::test]
async fn household_same_name_ties_prefer_visible_anchor_and_preserve_restricted_order() {
    for embedded in [true, false] {
        let storage = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            StorageClient::new_memory().await.unwrap()
        };
        elephant_migrations::apply_schema(&storage).await.unwrap();
        Box::pin(household_tie_case(&storage)).await;
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_tie_case(storage: &StorageClient) {
    use elephant_mcp::handlers::{SearchEntitiesHandler, ToolHandler, UnifiedSearchHandler};
    use elephant_storage::identity_review::REVIEWER;
    household_space(storage).await;
    let state = Arc::new(crate::routes::spaces::SpaceApiState::new(
        storage.clone(),
        Arc::new(crate::authz::AuthzService::new()),
    ));
    let app = household_routes(storage, state.clone());
    let scopes = ["read:entity", WRITE_SCOPE];
    let owner = caller("owner", PrincipalKind::Human, &scopes, 5);
    let child = caller("restricted", PrincipalKind::Human, &["read:entity"], 0);
    let human = grant(storage, "owner", &scopes).await;
    grant(storage, "restricted", &["read:entity"]).await;
    let id = |n| RecordId::new(TableName::Entity, uuid::Uuid::from_u128(n));
    let anchor = id(14);
    for n in 1..=14 {
        let mut base = BaseFields::new(id(n), SPACE.into(), "fixture".into());
        base.security.level = if n == 14 { 2 } else { 0 };
        base.subjects_state = SubjectsState::Complete;
        let mut row = Entity::new(base, EntityType::new("person"), "Mika Field".into());
        // Keep an actual lexical tie on embedded. Surreal must ignore the
        // extra weight of the household record's aliases and summary.
        if n == 14 && !storage.is_embedded() {
            row.aliases = vec!["M. Field".into(), "Mika F".into()];
            row.summary = Some("Mika is the household contact".into());
        }
        state.entity_repo.create(row).await.unwrap();
    }
    let search = "/v1/entities/search";
    let request = json!({"query":"Mika","limit":10,"include_total":false});
    let (status, original) = send(&app, "POST", search, &child, request.clone()).await;
    assert_eq!(status, StatusCode::OK, "{original}");
    assert_eq!(original["results"][0]["id"], json!(id(1)));
    let mut restricted_next = request.clone();
    restricted_next["cursor"] = original["cursor"].clone();
    let (_, original_tail) = send(&app, "POST", search, &child, restricted_next.clone()).await;
    grant(
        storage,
        REVIEWER,
        &["review:identity", &format!("anchor:identity:{anchor}")],
    )
    .await;
    let (_, named) = send(&app, "POST", search, &owner, request.clone()).await;
    assert_eq!(named["results"][0]["id"], json!(anchor), "{named}");
    assert!(named["results"][0].get("linked_records").is_none());

    // Both the named record and its first matching member are past page one.
    let decisions = PairDecisionRepository::new(storage.clone());
    decisions
        .record(PairWrite {
            space: SPACE,
            pair: &EntityPair::new(id(13), anchor.clone()).unwrap(),
            epoch: decisions.observe(SPACE).await.unwrap().as_deref(),
            grant: &human,
            caller: &owner,
            expected_version: 0,
            action: PairAction::Answer {
                answer: Answer::Same,
            },
        })
        .await
        .unwrap();
    let (_, limited) = send(&app, "POST", search, &child, request.clone()).await;
    assert_eq!(limited, original);
    let (_, limited_tail) = send(&app, "POST", search, &child, restricted_next).await;
    assert_eq!(limited_tail, original_tail);
    assert_eq!(limited_tail["results"][2]["id"], json!(id(13)));
    let (_, first) = send(&app, "POST", search, &owner, request.clone()).await;
    assert_eq!(
        first["results"][0]["linked_records"][0]["id"],
        json!(id(13)),
        "{first}"
    );
    let mut next = request.clone();
    next["cursor"] = first["cursor"].clone();
    let (_, second) = send(&app, "POST", search, &owner, next).await;
    assert_eq!(second["has_more"], false);
    let all: Vec<_> = [first, second]
        .iter()
        .flat_map(|page| page["results"].as_array().unwrap())
        .map(|row| row["id"].clone())
        .collect();
    let expected: Vec<_> = std::iter::once(14)
        .chain(1..=12)
        .map(|n| json!(id(n)))
        .collect();
    assert_eq!(all, expected);

    let mut ctx = household_tool_context(storage);
    let entities = SearchEntitiesHandler::new(storage.clone());
    let unified = UnifiedSearchHandler::new(storage.clone());
    for (level, expected_first) in [(5, 14), (0, 1)] {
        ctx.principal.clearances[0].max_level = level;
        let args = json!({"query":"Mika","limit":1,"use_vector":false,"include":["entities"]});
        let result = entities.execute(&ctx, args.clone()).await.unwrap();
        assert_eq!(
            result["data"]["items"][0]["id"],
            json!(id(expected_first)),
            "{result}"
        );
        let result = unified.execute(&ctx, args).await.unwrap();
        assert_eq!(
            result["data"]["entities"]["items"][0]["id"],
            json!(id(expected_first)),
            "{result}"
        );
    }

    // The embedded lexical scorer gives an exact alias more weight.
    if storage.is_embedded() {
        let mut base = BaseFields::new(id(15), SPACE.into(), "fixture".into());
        base.subjects_state = SubjectsState::Complete;
        let mut stronger = Entity::new(base, EntityType::new("person"), "Mika Field".into());
        stronger.aliases.push("Mika".into());
        state.entity_repo.create(stronger).await.unwrap();
        let (_, ranked) = send(&app, "POST", search, &owner, request).await;
        assert_eq!(ranked["results"][0]["id"], json!(id(15)), "{ranked}");
        assert_eq!(ranked["results"][1]["id"], json!(anchor), "{ranked}");
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_surreal_short_names_and_exact_aliases_lead_across_types_and_pages() {
    use elephant_mcp::handlers::{SearchEntitiesHandler, ToolHandler, UnifiedSearchHandler};
    use elephant_storage::identity_review::REVIEWER;

    let storage = StorageClient::new_memory().await.unwrap();
    elephant_migrations::apply_schema(&storage).await.unwrap();
    household_space(&storage).await;
    let state = Arc::new(crate::routes::spaces::SpaceApiState::new(
        storage.clone(),
        Arc::new(crate::authz::AuthzService::new()),
    ));
    let app = household_routes(&storage, state.clone());
    let scopes = ["read:entity"];
    let owner = caller("owner", PrincipalKind::Human, &scopes, 5);
    let restricted = caller("restricted", PrincipalKind::Human, &scopes, 0);
    grant(&storage, "owner", &scopes).await;
    grant(&storage, "restricted", &scopes).await;
    let id = |n| RecordId::new(TableName::Entity, uuid::Uuid::from_u128(n));
    for (n, kind, name, alias) in [
        (1, "person", "Ria", None),
        (2, "school", "Ria", None),
        (3, "person", "Ria Vale", Some("R. Vale")),
        (4, "school", "North College", Some("Ria")),
        (5, "group", "Ria Family", Some("Vale family")),
        (6, "school", "South College", Some("Ria South")),
    ] {
        let mut base = BaseFields::new(id(n), SPACE.into(), "fixture".into());
        base.subjects_state = SubjectsState::Complete;
        base.security.level = if n > 2 { 2 } else { 0 };
        let mut row = Entity::new(base, EntityType::new(kind), name.into());
        if let Some(alias) = alias {
            row.aliases.push(alias.into());
            row.summary = Some("Household directory".into());
        }
        state.entity_repo.create(row).await.unwrap();
    }

    let search = "/v1/entities/search";
    let request = json!({"query":"Ria","limit":10});
    let (status, before) = send(&app, "POST", search, &restricted, request.clone()).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(before["total"], 2);
    grant(
        &storage,
        REVIEWER,
        &[
            "review:identity",
            &format!("anchor:identity:{}", id(3)),
            &format!("anchor:identity:{}", id(4)),
            &format!("anchor:identity:{}", id(5)),
            &format!("anchor:identity:{}", id(6)),
        ],
    )
    .await;
    let (_, after) = send(&app, "POST", search, &restricted, request).await;
    assert_eq!(after, before);
    let (_, schools) = send(
        &app,
        "POST",
        search,
        &owner,
        json!({"query":"Ria","entity_type":"school"}),
    )
    .await;
    assert_eq!(schools["total"], 2, "{schools}");
    assert_eq!(schools["results"][0]["id"], json!(id(4)));
    assert_eq!(schools["results"][1]["id"], json!(id(2)));

    // Cross both sides of the last promoted ID with a one-row cursor.
    let ctx = household_tool_context(&storage);
    let handler = SearchEntitiesHandler::new(storage.clone());
    let mut http = json!({"query":"Ria","limit":1,"include_total":false});
    let mut mcp = json!({"query":"Ria","limit":1,"use_vector":false});
    for n in [3, 4, 5, 1, 2] {
        let (status, page) = send(&app, "POST", search, &owner, http.clone()).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(page["results"][0]["id"], json!(id(n)), "{page}");
        assert_eq!(page["has_more"], n != 2, "{page}");
        http["cursor"] = page["cursor"].clone();
        let tool = handler.execute(&ctx, mcp.clone()).await.unwrap();
        assert_eq!(tool["data"]["items"][0]["id"], json!(id(n)), "{tool}");
        assert_eq!(tool["data"]["has_more"], n != 2, "{tool}");
        mcp["cursor"] = tool["data"]["next_cursor"].clone();
    }
    let all = UnifiedSearchHandler::new(storage.clone())
        .execute(
            &ctx,
            json!({"query":"Ria","limit":1,"include":["entities"],"use_vector":false}),
        )
        .await
        .unwrap();
    assert_eq!(
        all["data"]["entities"]["items"][0]["id"],
        json!(id(3)),
        "{all}"
    );
}

#[path = "household_scale_tests.rs"]
mod scale;
