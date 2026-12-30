#![allow(
    clippy::unwrap_used,
    clippy::mixed_attributes_style,
    clippy::similar_names,
    clippy::type_complexity,
    clippy::float_cmp,
    clippy::const_is_empty,
    clippy::expect_used,
    clippy::panic,
    unused_imports,
    dead_code,
    clippy::too_many_lines,
    clippy::cognitive_complexity
)]
//! Integration tests for assertion endpoints.
//! Tests written FIRST (TDD) to verify endpoints work end-to-end.

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::mixed_attributes_style,
        clippy::similar_names,
        clippy::type_complexity,
        clippy::float_cmp,
        clippy::const_is_empty,
        clippy::expect_used,
        clippy::panic,
        clippy::unused_async,
        unused_imports,
        dead_code,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    use std::sync::Arc;

    use axum::{
        body::Body,
        http::{Request, StatusCode},
        middleware::{self, Next},
        response::IntoResponse,
        Router,
    };
    use chrono::Utc;
    use tower::ServiceExt;

    use elephant_storage::{
        AssertionRepository, DocRepository, DocRevisionRepository, MockAssertionRepository,
        Repository, SourceRepository, StorageClient,
    };
    use elephant_types::ids::TableName;
    use elephant_types::records::assertion::{
        Assertion, AssertionRetryState, EvidenceSpan, ResolutionStatus,
    };
    use elephant_types::records::base::{BaseFields, Provenance, Security, SubjectsState};
    use elephant_types::records::doc_revision::{DocRevision, RendererMetadata, RevisionStatus};
    use elephant_types::records::{Doc, Source, SourceType};
    use elephant_types::{Link, RecordId};
    use sha2::{Digest, Sha256};

    use crate::auth::Principal as AuthPrincipal;
    use crate::authz::AuthzService;
    use crate::routes::assertions::{assertion_routes, AssertionSearchResponse, AssertionsState};

    async fn setup_test_app() -> Router {
        let authz = Arc::new(AuthzService::new());
        let assertion_repo = Arc::new(MockAssertionRepository::empty());
        let state = Arc::new(AssertionsState::new_with_repo(assertion_repo, authz));
        assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(state)
    }

    async fn mock_auth(req: Request<Body>, next: Next) -> impl IntoResponse {
        let mut req = req;
        req.extensions_mut().insert(AuthPrincipal {
            subject: "test-user".to_string(),
            space_id: Some("test_space".to_string()),
            scopes: vec!["read:assertion".to_string(), "write:assertion".to_string()],
            security_level: 10,
            security_labels: vec![],
            ..AuthPrincipal::default()
        });
        next.run(req).await
    }

    fn create_test_assertion(subject_text: &str, predicate: &str) -> Assertion {
        let id = RecordId::new_v4(TableName::Assertion);
        let mut base = BaseFields::new(id, "test_space".to_string(), "test_agent".to_string());
        base.security = Security {
            policy_id: "default".to_string(),
            level: 0,
            labels: vec![],
            handling: vec![],
        };
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;

        let revision_id = RecordId::new_v4(TableName::DocRevision);

        Assertion {
            base,
            subject_text: subject_text.to_string(),
            predicate_raw: predicate.to_string(),
            predicate_id: None,
            object_text: Some("Test Object".to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(revision_id),
                node: None,
                start: 0,
                end: 50,
                quote_hash: "hash123".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: format!("assertion-{}", uuid::Uuid::new_v4()),
            resolution_status: ResolutionStatus::Pending,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 0.9,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            temporal_scope: None,
            currentness: None,
            lifecycle_tier: "active".to_string(),
        }
    }

    async fn inventory_page(
        app: &Router,
        principal: AuthPrincipal,
        query: &str,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::get(format!("/v1/assertions/export?{query}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(principal);
        let response = app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn inventory_reader() -> AuthPrincipal {
        AuthPrincipal {
            subject: "viewer".to_owned(),
            space_id: Some("test_space".to_owned()),
            scopes: vec!["read:assertion".to_owned()],
            security_level: 1,
            ..Default::default()
        }
    }

    async fn viewer_post(
        app: &Router,
        principal: AuthPrincipal,
        path: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(principal);
        let response = app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn viewer_storage(embedded: bool) -> StorageClient {
        if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            let storage = StorageClient::new_memory().await.unwrap();
            storage
                .query_checked(concat!(
                    include_str!("../../../../crates/migrations/sql/031_source_publication.surql"),
                    "\n",
                    include_str!(
                        "../../../../crates/migrations/sql/046_source_support_index_fence.surql"
                    ),
                ))
                .await
                .unwrap();
            storage
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage and its repository owners alive throughout the HTTP read checks."
    )]
    async fn viewer_disclosure_rechecks_only_the_projected_page_on_both_backends() {
        for embedded in [true, false] {
            let storage = viewer_storage(embedded).await;
            let secret: Arc<[u8]> = Arc::from(&b"synthetic disclosure secret"[..]);
            let authz = Arc::new(AuthzService::new());
            let app = assertion_routes()
                .with_state(Arc::new(AssertionsState::with_inventory_cursor_secret(
                    storage.clone(),
                    authz.clone(),
                    secret.clone(),
                )))
                .merge(crate::routes::viewer_disclosure::router(
                    storage.clone(),
                    authz.clone(),
                ));
            let repo = AssertionRepository::new(storage.clone());
            let (source, evidence) =
                create_source_evidence(&storage, "viewer recheck evidence", &[]).await;
            let mut shown = create_test_assertion("shown", "knows");
            shown.base.id = RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(1));
            let mut hidden = create_test_assertion("restricted", "knows");
            hidden.base.id = RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(2));
            hidden.assertion_key = "hidden-key".into();
            hidden.base.security.level = 9;
            shown.base.provenance.sources = vec![source.clone()];
            shown.evidence = evidence.clone();
            hidden.base.provenance.sources = vec![source.clone()];
            hidden.evidence = evidence;
            repo.create(shown.clone()).await.unwrap();
            repo.create(hidden.clone()).await.unwrap();
            let (ok, page) = inventory_page(
                &app,
                inventory_reader(),
                "limit=2&predicate=knows&include_disclosure=true",
            )
            .await;
            assert_eq!(ok, StatusCode::OK, "{page}");
            assert_eq!(page["results"].as_array().unwrap().len(), 1);
            let original = page["disclosure"].as_str().unwrap();
            let path = "/v1/viewer/assertions/recheck";
            let check = |reader, token: &str| {
                viewer_post(&app, reader, path, serde_json::json!({"receipt":token}))
            };
            let mut offered = Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"receipt":original,"ids":[hidden.base.id]}).to_string(),
                ))
                .unwrap();
            offered.extensions_mut().insert(inventory_reader());
            assert_eq!(
                app.clone().oneshot(offered).await.unwrap().status(),
                StatusCode::UNPROCESSABLE_ENTITY
            );
            let quiet = check(inventory_reader(), original).await;
            assert_eq!(quiet.0, StatusCode::OK, "{quiet:?}");
            assert_eq!(
                quiet.1,
                serde_json::json!({"records":[],"receipt":original})
            );
            let mut newcomer = shown.clone();
            newcomer.base.id = RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(3));
            newcomer.assertion_key = "newly-visible-assertion".into();
            repo.create(newcomer.clone()).await.unwrap();
            assert_eq!(check(inventory_reader(), original).await.1, quiet.1);
            let (_, fresh) = inventory_page(
                &app,
                inventory_reader(),
                "limit=2&predicate=knows&include_disclosure=true",
            )
            .await;
            assert_eq!(fresh["results"][1]["id"], newcomer.base.id.to_string());
            repo.delete("test_space", &hidden.base.id).await.unwrap();
            assert_eq!(check(inventory_reader(), original).await.1, quiet.1);
            let mut another = inventory_reader();
            another.subject.push('2');
            assert_eq!(check(another, original).await.1["code"], "RESYNC_REQUIRED");
            let mut changed_grant = inventory_reader();
            changed_grant.security_level = 0;
            assert_eq!(
                check(changed_grant, original).await.1["code"],
                "RESYNC_REQUIRED"
            );
            assert_eq!(
                viewer_post(
                    &app,
                    inventory_reader(),
                    "/v1/viewer/entities/recheck",
                    serde_json::json!({"receipt":original})
                )
                .await
                .1["code"],
                "RESYNC_REQUIRED"
            );
            assert_eq!(
                check(inventory_reader(), "garbage").await.1["code"],
                "CURSOR_EXPIRED"
            );

            // Changes to the evidence envelope alone must remove and restore the
            // previously delivered assertion, without disclosing the source ID.
            let sources = SourceRepository::new(storage.clone());
            let mut owner = sources.get("test_space", &source).await.unwrap().unwrap();
            owner.base.security.level = 9;
            sources
                .update("test_space", &source, owner.clone())
                .await
                .unwrap();
            let blocked = check(inventory_reader(), original).await.1;
            let gone = serde_json::json!([{"kind":"gone","id":shown.base.id}]);
            assert_eq!(blocked["records"], gone, "{blocked}");
            owner.base.security.level = 0;
            sources.update("test_space", &source, owner).await.unwrap();
            let regained = check(inventory_reader(), blocked["receipt"].as_str().unwrap())
                .await
                .1;
            assert_eq!(regained["records"][0]["kind"], "upsert", "{regained}");
            assert_eq!(regained["records"][0]["id"], shown.base.id.to_string());

            let mut revised = shown.clone();
            revised.subject_text = "updated".into();
            repo.update("test_space", &shown.base.id, revised.clone())
                .await
                .unwrap();
            let updated = check(inventory_reader(), original).await.1;
            assert_eq!(updated["records"][0]["kind"], "upsert", "{updated}");
            assert_eq!(updated["records"][0]["row"]["subject_text"], "updated");
            let updated_token = updated["receipt"].as_str().unwrap();
            assert_eq!(
                check(inventory_reader(), original).await.1["records"],
                updated["records"]
            );

            revised.predicate_raw = "different".into();
            repo.update("test_space", &shown.base.id, revised)
                .await
                .unwrap();
            let filtered = check(inventory_reader(), updated_token).await.1;
            let expected = serde_json::json!([{"kind":"gone","id":shown.base.id}]);
            assert_eq!(filtered["records"], expected);
            repo.delete("test_space", &shown.base.id).await.unwrap();
            assert_eq!(
                check(inventory_reader(), updated_token).await.1["records"],
                filtered["records"]
            );
            assert_eq!(
                check(inventory_reader(), filtered["receipt"].as_str().unwrap())
                    .await
                    .1["records"],
                serde_json::json!([])
            );
            let mut restored = repo.restore("test_space", &shown.base.id).await.unwrap();
            restored.predicate_raw = "knows".into();
            repo.update("test_space", &shown.base.id, restored)
                .await
                .unwrap();
            let restored = check(inventory_reader(), filtered["receipt"].as_str().unwrap())
                .await
                .1;
            assert_eq!(restored["records"][0]["kind"], "upsert", "{restored}");
            assert_eq!(restored["records"][0]["id"], shown.base.id.to_string());
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage and its repository owners alive throughout the HTTP read checks."
    )]
    async fn viewer_disclosure_entity_directory_emits_only_disclosed_merge_or_permission_removals()
    {
        use elephant_storage::EntityRepository;
        use elephant_types::records::entity::{Entity, EntityStatus, EntityType};
        for embedded in [true, false] {
            let storage = viewer_storage(embedded).await;
            let authz = Arc::new(AuthzService::new());
            let state = crate::routes::entities::AppState::new(storage.clone(), authz.clone());
            let app = crate::routes::entity_routes()
                .with_state(Arc::new(state))
                .merge(crate::routes::viewer_disclosure::router(
                    storage.clone(),
                    authz,
                ));
            let repo = EntityRepository::new(storage.clone());
            let mut rows = Vec::new();
            for n in 1..=4 {
                let mut base = BaseFields::new(
                    RecordId::new(TableName::Entity, uuid::Uuid::from_u128(n)),
                    "test_space".into(),
                    "test".into(),
                );
                base.subjects_state = SubjectsState::Complete;
                if n == 2 {
                    base.security.level = 9;
                }
                rows.push(
                    repo.create(Entity::new(
                        base,
                        EntityType::new("person"),
                        format!("name-{n}"),
                    ))
                    .await
                    .unwrap(),
                );
            }
            if !embedded {
                let id = &rows[2].base.id;
                let native = elephant_storage::surreal::thing_from_record_id(id);
                let legacy = ("entity", format!("u'{}'", id.id().simple()).as_str()).into();
                storage.query_bind_checked("LET $body = (SELECT * OMIT id FROM ONLY $modern); CREATE $old CONTENT $body; DELETE $modern;", std::collections::BTreeMap::from([("modern",native),("old",legacy)])).await.unwrap();
            }
            let mut grant = inventory_reader();
            grant.scopes = vec!["read:entity".into()];
            let body = serde_json::json!({"limit":2,"entity_type":"person","include_disclosure":true,"include_total":false});
            let (status, page) =
                viewer_post(&app, grant.clone(), "/v1/entities/search", body.clone()).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            assert_eq!(page["results"][0]["id"], rows[0].base.id.to_string());
            assert_eq!(page["results"][1]["id"], rows[2].base.id.to_string());
            let mut next = body;
            next["cursor"] = page["cursor"].clone();
            assert_eq!(
                viewer_post(&app, grant.clone(), "/v1/entities/search", next.clone())
                    .await
                    .1["results"][0]["id"],
                rows[3].base.id.to_string()
            );
            next["entity_type"] = "organization".into();
            assert_eq!(
                viewer_post(&app, grant.clone(), "/v1/entities/search", next)
                    .await
                    .1["code"],
                "RESYNC_REQUIRED"
            );
            let path = "/v1/viewer/entities/recheck";
            let request = serde_json::json!({"receipt":page["disclosure"]});
            let quiet = viewer_post(&app, grant.clone(), path, request.clone()).await;
            assert_eq!(quiet.1["records"], serde_json::json!([]), "{quiet:?}");
            let mut redirected = rows[0].clone();
            redirected.status = EntityStatus::Merged;
            redirected.redirect_to = Some(Link::new(rows[3].base.id.clone()));
            repo.update("test_space", &rows[0].base.id, redirected)
                .await
                .unwrap();
            repo.delete("test_space", &rows[1].base.id).await.unwrap();
            let (_, reply) = viewer_post(&app, grant, path, request).await;
            assert_eq!(
                reply["records"],
                serde_json::json!([{"kind":"gone","id":rows[0].base.id}])
            );
        }
    }

    #[tokio::test]
    async fn assertion_inventory_rechecks_grant_selection_and_evidence_on_each_page() {
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let storage = StorageClient::new_memory().await.unwrap();
                storage.query_checked(concat!(
                    include_str!("../../../../crates/migrations/sql/031_source_publication.surql"),
                    "\n",
                    include_str!("../../../../crates/migrations/sql/046_source_support_index_fence.surql")
                )).await.unwrap();
                storage
            };
            let repo = AssertionRepository::new(storage.clone());
            let (source, evidence) =
                create_source_evidence(&storage, "reader inventory", &[]).await;
            let (restricted, restricted_evidence) =
                create_source_evidence(&storage, "restricted inventory", &[]).await;
            let source_repo = SourceRepository::new(storage.clone());
            let mut hidden_source = source_repo
                .get("test_space", &restricted)
                .await
                .unwrap()
                .unwrap();
            hidden_source.base.security.level = 8;
            source_repo
                .update("test_space", &restricted, hidden_source)
                .await
                .unwrap();
            drop(source_repo);
            let mut ids = Vec::new();
            for ix in [7, 6, 5, 4, 3, 2, 1] {
                let mut a = create_test_assertion(
                    "viewer page",
                    if ix == 1 { "unrelated" } else { "knows" },
                );
                a.base.id = RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(ix));
                if ix == 2 {
                    a.base.security.level = 8;
                }
                let (owner, span) = if ix == 4 {
                    (&restricted, &restricted_evidence)
                } else {
                    (&source, &evidence)
                };
                a.base.provenance.sources = vec![owner.clone()];
                a.evidence = span.clone();
                ids.push(repo.create(a).await.unwrap().base.id);
            }
            let app = assertion_routes().with_state(Arc::new(AssertionsState::new(
                storage,
                Arc::new(AuthzService::new()),
            )));
            let (status, first) =
                inventory_page(&app, inventory_reader(), "limit=2&predicate=knows").await;
            assert_eq!(status, StatusCode::OK, "embedded={embedded} {first}");
            assert_eq!(
                first["results"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                [ids[4].to_string(), ids[2].to_string()]
            );
            assert_eq!(first["has_more"], true);
            assert!(first.get("total").is_none());
            let token = first["cursor"].as_str().unwrap();
            let next = format!("predicate=knows&limit=1&cursor={token}");
            let mut other = inventory_reader();
            other.subject = "another viewer".to_owned();
            assert_eq!(
                inventory_page(&app, other, &next).await.0,
                StatusCode::BAD_REQUEST
            );
            let mut narrowed = inventory_reader();
            narrowed.subject_allowlist = Some(vec![]);
            assert_eq!(
                inventory_page(&app, narrowed, &next).await.0,
                StatusCode::BAD_REQUEST
            );
            let mut forbidden = inventory_reader();
            forbidden.scopes.clear();
            assert_eq!(
                inventory_page(&app, forbidden, &next).await.0,
                StatusCode::FORBIDDEN
            );
            assert_eq!(
                inventory_page(&app, inventory_reader(), &next.replace("knows", "other"))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
            assert_eq!(
                inventory_page(&app, inventory_reader(), &format!("{next}x"))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
            // The grant is unchanged but row 6 was withdrawn after page one.
            repo.delete("test_space", &ids[1]).await.unwrap();
            drop(repo);
            let (status, last) = inventory_page(&app, inventory_reader(), &next).await;
            assert_eq!(status, StatusCode::OK, "{last}");
            assert_eq!(last["results"][0]["id"], ids[0].to_string());
            assert_eq!(last["results"].as_array().unwrap().len(), 1);
            assert_eq!(last["has_more"], false);
            assert!(last["cursor"].is_null());
            assert_eq!(
                inventory_page(&app, inventory_reader(), &next).await.1,
                last
            );
        }
    }

    #[tokio::test]
    async fn assertion_inventory_orders_mixed_native_uuid_and_legacy_string_keys() {
        let storage = StorageClient::new_memory().await.unwrap();
        let repo = AssertionRepository::new(storage.clone());
        for ix in [5, 1, 4, 2, 3] {
            let predicate = if ix == 3 { "hidden" } else { "visible" };
            let mut assertion = create_test_assertion("legacy", predicate);
            let id = uuid::Uuid::from_u128(ix);
            assertion.base.id = RecordId::new(TableName::Assertion, id);
            repo.create(assertion).await.unwrap();
            if ix == 2 || ix == 4 {
                let key = if ix == 2 {
                    format!("u'{id}'")
                } else {
                    id.simple().to_string()
                };
                let modern = elephant_storage::surreal::thing_from_record_id(&RecordId::new(
                    TableName::Assertion,
                    id,
                ));
                let old = ("assertion", key.as_str()).into();
                storage.query_bind_checked(
                    "LET $body = (SELECT * OMIT id FROM ONLY $modern); CREATE $old CONTENT $body; DELETE $modern;",
                    std::collections::BTreeMap::from([("modern", modern), ("old", old)]),
                ).await.unwrap();
            }
        }
        let mut after = None;
        let mut seen = Vec::new();
        loop {
            let rows = repo.list("test_space", 2, after.as_ref()).await.unwrap();
            if rows.is_empty() {
                break;
            }
            after = rows.last().map(|row| row.base.id.clone());
            seen.extend(rows.into_iter().map(|row| row.base.id.id().as_u128()));
            assert!(seen.len() <= 5, "cursor repeated a row");
        }
        // Exercise both legacy spellings across the predicate page boundary.
        let first = repo
            .list_page("test_space", 2, None, Some("sib"))
            .await
            .unwrap();
        assert_eq!(first.len(), 2);
        let next = repo
            .list_page("test_space", 2, Some(&first[1].base.id), Some("sib"))
            .await
            .unwrap();
        assert_eq!(
            first
                .iter()
                .chain(&next)
                .map(|row| row.base.id.id().as_u128())
                .collect::<Vec<_>>(),
            [1, 2, 4, 5]
        );
        drop(repo);
        assert_eq!(seen, [1, 2, 3, 4, 5]);
        let wanted =
            [1, 2, 4].map(|n| RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(n)));
        let mut read = elephant_storage::viewer_rows::assertions(&storage, "test_space", &wanted)
            .await
            .unwrap()
            .into_iter()
            .map(|a| a.base.id)
            .collect::<Vec<_>>();
        drop(storage);
        read.sort();
        assert_eq!(read, wanted);
    }

    #[tokio::test]
    async fn predicate_cannot_mask_duplicate_logical_assertion_ids() {
        let storage = StorageClient::new_memory().await.unwrap();
        let repo = AssertionRepository::new(storage.clone());
        let row = repo
            .create(create_test_assertion("mixed", "native"))
            .await
            .unwrap();
        let modern = elephant_storage::surreal::thing_from_record_id(&row.base.id);
        let key = row.base.id.id().simple().to_string();
        let legacy = ("assertion", key.as_str()).into();
        storage
            .query_bind_checked(
                "LET $body = (SELECT * OMIT id FROM ONLY $modern);
             CREATE $legacy CONTENT $body;
             UPDATE $legacy SET predicate_raw = 'legacy';",
                std::collections::BTreeMap::from([("modern", modern), ("legacy", legacy)]),
            )
            .await
            .unwrap();
        drop(storage);
        for needle in ["native", "legacy"] {
            let result = repo.list_page("test_space", 1, None, Some(needle)).await;
            assert!(matches!(
                result,
                Err(elephant_storage::StorageError::DataIntegrityError(_))
            ));
        }
        drop(repo);
    }

    #[tokio::test]
    #[ignore = "household-scale synthetic assertion export qualification"]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage and its repository owners alive throughout the HTTP read checks."
    )]
    async fn assertion_inventory_walks_a_restored_household_size_fixture() {
        const SIZE: usize = 13_790;
        let storage = StorageClient::new_embedded().await.unwrap();
        let (source, evidence) =
            create_source_evidence(&storage, "shared synthetic source", &[]).await;
        let mut a = create_test_assertion("same evidence", "knows");
        a.base.provenance.sources = vec![source];
        a.evidence = evidence;
        storage
            .embedded_store()
            .unwrap()
            .mutate(|tx| {
                for n in (1..=SIZE).rev() {
                    let mut row = a.clone();
                    row.base.id =
                        RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(n as u128));
                    row.assertion_key = format!("fixture-{n}");
                    tx.create(row)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let path = std::env::temp_dir().join(format!(
            "recall-export-fixture-{}.snapshot",
            uuid::Uuid::new_v4()
        ));
        storage.export_snapshot(&path).await.unwrap();
        let restored = storage.import_snapshot(&path).await;
        let authz = Arc::new(AuthzService::new());
        let app = assertion_routes()
            .with_state(Arc::new(AssertionsState::new(
                storage.clone(),
                authz.clone(),
            )))
            .merge(crate::routes::viewer_disclosure::router(storage, authz));
        tokio::fs::remove_file(path).await.unwrap();
        restored.unwrap();
        let started = std::time::Instant::now();
        let mut receipts = Vec::new();
        let mut query = "limit=100&include_disclosure=true".to_owned();
        let mut seen = 0usize;
        let mut pages = 0usize;
        loop {
            let (status, page) = inventory_page(&app, inventory_reader(), &query).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            receipts.push(page["disclosure"].as_str().unwrap().to_owned());
            for row in page["results"].as_array().unwrap() {
                seen += 1;
                let id = RecordId::new(TableName::Assertion, uuid::Uuid::from_u128(seen as u128));
                assert_eq!(row["id"], id.to_string());
            }
            pages += 1;
            if !page["has_more"].as_bool().unwrap() {
                break;
            }
            query = format!(
                "limit=100&include_disclosure=true&cursor={}",
                page["cursor"].as_str().unwrap()
            );
        }
        assert_eq!(seen, SIZE);
        assert_eq!(pages, SIZE.div_ceil(100));
        let walked = started.elapsed();
        let started = std::time::Instant::now();
        let recheck = "/v1/viewer/assertions/recheck";
        for receipt in receipts {
            let (status, body) = viewer_post(
                &app,
                inventory_reader(),
                recheck,
                serde_json::json!({"receipt":receipt}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["records"], serde_json::json!([]));
            assert_eq!(body["receipt"], receipt);
        }
        eprintln!("{seen} visible assertions, {pages} pages. Bootstrap {walked:?}, quiet recheck of all {pages} receipts {:?}", started.elapsed());
    }

    // Source-filtered searches use the real current-source reader. Supply its
    // immutable evidence and live parents, including their subject envelopes.
    async fn create_source_evidence(
        storage: &StorageClient,
        name: &str,
        subjects: &[RecordId],
    ) -> (RecordId, EvidenceSpan) {
        let fields = |table| {
            let mut base = BaseFields::new(
                RecordId::new_v4(table),
                "test_space".into(),
                "test_agent".into(),
            );
            base.subjects_state = SubjectsState::Complete;
            base.subjects = subjects.iter().cloned().map(Link::new).collect();
            base
        };
        let source = SourceRepository::new(storage.clone())
            .create(Source::new(
                fields(TableName::Source),
                SourceType::Manual,
                name.into(),
            ))
            .await
            .unwrap();
        let text = format!("{name} knows Test Object");
        let hash = format!("sha256:{}", hex::encode(Sha256::digest(text.as_bytes())));
        let end = u32::try_from(text.len()).unwrap();
        let doc = DocRepository::new(storage.clone())
            .create(Doc {
                base: fields(TableName::Doc),
                title: name.into(),
                text: text.clone(),
                sidecar_text: None,
                source: Some(Link::new(source.base.id.clone())),
                media_attachments: vec![],
                rendition_key: name.into(),
                metadata: serde_json::json!({}),
            })
            .await
            .unwrap();
        let revision = DocRevisionRepository::new(storage.clone())
            .create(DocRevision {
                base: fields(TableName::DocRevision),
                doc: Link::new(doc.base.id),
                text,
                text_hash: hash.clone(),
                renderer: RendererMetadata {
                    name: "fixture".into(),
                    version: "1".into(),
                    config_hash: None,
                },
                manifest: None,
                supersedes: None,
                status: RevisionStatus::Active,
                rendered_at: Utc::now(),
            })
            .await
            .unwrap();
        (
            source.base.id,
            EvidenceSpan {
                revision: Link::new(revision.base.id),
                node: None,
                start: 0,
                end,
                quote_hash: hash,
            },
        )
    }

    #[tokio::test]
    async fn test_create_assertion_returns_201() {
        let app = setup_test_app().await;
        let assertion = create_test_assertion("John Doe", "works_at");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn test_get_assertion_returns_assertion() {
        let app = setup_test_app().await;
        let assertion = create_test_assertion("Jane Smith", "lives_in");
        let assertion_id = assertion.base.id.to_string();

        // Create
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Get
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/v1/assertions/{assertion_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_get_nonexistent_assertion_returns_404() {
        let app = setup_test_app().await;

        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/assertions/assertion:00000000-0000-0000-0000-000000000000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_update_resolution_status() {
        let app = setup_test_app().await;
        let assertion = create_test_assertion("Bob Wilson", "member_of");
        let assertion_id = assertion.base.id.to_string();

        // Create
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Update resolution
        let update_req = serde_json::json!({
            "status": "resolved",
            "rationale": "Manually resolved by operator"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri(format!("/v1/assertions/{assertion_id}/resolution"))
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&update_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_delete_then_restore_assertion() {
        let app = setup_test_app().await;
        let assertion = create_test_assertion("Test Fixture", "mentions");
        let assertion_id = assertion.base.id.to_string();
        let send = |method: &str, uri: String, body: Body| {
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(body)
                .unwrap()
        };

        let created = app
            .clone()
            .oneshot(send(
                "POST",
                "/v1/assertions".to_string(),
                Body::from(serde_json::to_string(&assertion).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);

        let deleted = app
            .clone()
            .oneshot(send(
                "DELETE",
                format!("/v1/assertions/{assertion_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

        let after_delete = app
            .clone()
            .oneshot(send(
                "GET",
                format!("/v1/assertions/{assertion_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(after_delete.status(), StatusCode::NOT_FOUND);

        let deleted_again = app
            .clone()
            .oneshot(send(
                "DELETE",
                format!("/v1/assertions/{assertion_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(deleted_again.status(), StatusCode::NOT_FOUND);

        let restored = app
            .clone()
            .oneshot(send(
                "POST",
                format!("/v1/assertions/{assertion_id}/restore"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(restored.status(), StatusCode::OK);

        let after_restore = app
            .oneshot(send(
                "GET",
                format!("/v1/assertions/{assertion_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(after_restore.status(), StatusCode::OK);
    }

    async fn mock_write_only_auth(req: Request<Body>, next: Next) -> impl IntoResponse {
        let mut req = req;
        req.extensions_mut().insert(AuthPrincipal {
            subject: "write-only".to_string(),
            space_id: Some("test_space".to_string()),
            scopes: vec!["write:assertion".to_string()],
            security_level: 10,
            security_labels: vec![],
            ..AuthPrincipal::default()
        });
        next.run(req).await
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_restore_requires_read_authorization() {
        let authz = Arc::new(AuthzService::new());
        let repo = Arc::new(MockAssertionRepository::empty());
        let state = Arc::new(AssertionsState::new_with_repo(repo, authz));
        let full = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(state.clone());
        let write_only = assertion_routes()
            .layer(middleware::from_fn(mock_write_only_auth))
            .with_state(state);
        let send = |method: &str, uri: String, body: Body| {
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(body)
                .unwrap()
        };

        let deleted = create_test_assertion("Deleted Row", "mentions");
        let deleted_id = deleted.base.id.to_string();
        let active = create_test_assertion("Active Row", "mentions");
        let active_id = active.base.id.to_string();
        for assertion in [&deleted, &active] {
            let created = full
                .clone()
                .oneshot(send(
                    "POST",
                    "/v1/assertions".to_string(),
                    Body::from(serde_json::to_string(assertion).unwrap()),
                ))
                .await
                .unwrap();
            assert_eq!(created.status(), StatusCode::CREATED);
        }
        let removed = full
            .clone()
            .oneshot(send(
                "DELETE",
                format!("/v1/assertions/{deleted_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(removed.status(), StatusCode::NO_CONTENT);

        // Write scope alone must neither restore nor disclose, deleted or active.
        for id in [&deleted_id, &active_id] {
            let response = write_only
                .clone()
                .oneshot(send(
                    "POST",
                    format!("/v1/assertions/{id}/restore"),
                    Body::empty(),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(!text.contains("Deleted Row") && !text.contains("Active Row"));
        }

        // No side effect: the deleted row is still deleted.
        let still_deleted = full
            .oneshot(send(
                "GET",
                format!("/v1/assertions/{deleted_id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(still_deleted.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_update_resolution_requires_read_authorization() {
        let authz = Arc::new(AuthzService::new());
        let repo = Arc::new(MockAssertionRepository::empty());
        let state = Arc::new(AssertionsState::new_with_repo(repo, authz));
        let full = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(state.clone());
        let write_only = assertion_routes()
            .layer(middleware::from_fn(mock_write_only_auth))
            .with_state(state);
        let assertion = create_test_assertion("Private Row", "mentions");
        let id = assertion.base.id.to_string();
        let created = full
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);

        let update = serde_json::json!({"status": "resolved", "rationale": "write-only"});
        let response = write_only
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri(format!("/v1/assertions/{id}/resolution"))
                    .header("content-type", "application/json")
                    .body(Body::from(update.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("Private Row"));

        // No side effect: the stored status is unchanged.
        let stored = full
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/v1/assertions/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stored.status(), StatusCode::OK);
        let body = axum::body::to_bytes(stored.into_body(), usize::MAX)
            .await
            .unwrap();
        let stored: Assertion = serde_json::from_slice(&body).unwrap();
        assert_eq!(stored.resolution_status, ResolutionStatus::Pending);
    }

    #[tokio::test]
    async fn test_search_assertions() {
        let app = setup_test_app().await;

        // Create assertions
        for (subject, predicate) in [("Alice", "knows"), ("Bob", "works_at")] {
            let assertion = create_test_assertion(subject, predicate);
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        // Search
        let search_req = serde_json::json!({
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_search_assertions_filters_by_query() {
        let app = setup_test_app().await;

        for (subject, predicate) in [("Alice", "knows"), ("Bob", "works_at")] {
            let assertion = create_test_assertion(subject, predicate);
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let search_req = serde_json::json!({
            "query": "Bob works_at",
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.total, 1);
        assert_eq!(decoded.results.len(), 1);
        assert_eq!(decoded.results[0].subject_text, "Bob");
        assert_eq!(decoded.results[0].predicate_raw, "works_at");
    }

    #[tokio::test]
    async fn test_search_assertions_uses_ranked_term_retrieval() {
        let app = setup_test_app().await;

        for (subject, predicate) in [("Acme Corp", "vendor_of"), ("Bob", "works_at")] {
            let assertion = create_test_assertion(subject, predicate);
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let search_req = serde_json::json!({
            "query": "vendor supplier contract procurement account relationship alias role",
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.total, 1);
        assert_eq!(decoded.results[0].subject_text, "Acme Corp");
        assert_eq!(decoded.results[0].predicate_raw, "vendor_of");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_search_assertions_filters_by_source_id() {
        let storage = StorageClient::new_embedded().await.unwrap();
        let repo = AssertionRepository::new(storage.clone());
        let (source_id, evidence) = create_source_evidence(&storage, "Alice", &[]).await;
        let (unrelated_source, unrelated_evidence) =
            create_source_evidence(&storage, "Bob", &[]).await;
        let app = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(Arc::new(AssertionsState::new(
                storage,
                Arc::new(AuthzService::new()),
            )));

        let mut matching = create_test_assertion("Alice", "knows");
        matching.base.provenance.sources.push(source_id.clone());
        matching.evidence = evidence;
        let mut unrelated = create_test_assertion("Bob", "knows");
        unrelated.base.provenance.sources.push(unrelated_source);
        unrelated.evidence = unrelated_evidence;

        for assertion in [matching, unrelated] {
            repo.create(assertion).await.unwrap();
        }

        let search_req = serde_json::json!({
            "source_id": source_id.to_string(),
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.total, 1);
        assert_eq!(decoded.results[0].subject_text, "Alice");
    }

    #[tokio::test]
    async fn test_search_assertions_filters_by_resolved_entity_id() {
        let app = setup_test_app().await;
        let person_id = RecordId::new_v4(TableName::Entity);
        let platform_id = RecordId::new_v4(TableName::Entity);
        let unrelated_id = RecordId::new_v4(TableName::Entity);

        let mut runs_on = create_test_assertion("Discovered service", "runs_on");
        runs_on.subject_entity = Some(Link::new(person_id.clone()));
        runs_on.object_entity = Some(Link::new(platform_id.clone()));
        let mut unrelated = create_test_assertion("Unrelated person", "works_at");
        unrelated.subject_entity = Some(Link::new(unrelated_id));

        for assertion in [runs_on, unrelated] {
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let search_req = serde_json::json!({
            "entity_id": platform_id.to_string(),
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.total, 1);
        assert_eq!(decoded.results[0].subject_text, "Discovered service");
        assert_eq!(
            decoded.results[0].object_entity.as_ref().unwrap().id(),
            &platform_id
        );
    }

    #[tokio::test]
    async fn test_search_assertions_filters_by_subject_and_object_entity() {
        let app = setup_test_app().await;
        let person_id = RecordId::new_v4(TableName::Entity);
        let platform_id = RecordId::new_v4(TableName::Entity);

        let mut runs_on = create_test_assertion("Discovered service", "runs_on");
        runs_on.subject_entity = Some(Link::new(person_id.clone()));
        runs_on.object_entity = Some(Link::new(platform_id.clone()));
        let mut inverse = create_test_assertion("Discovered platform", "hosts");
        inverse.subject_entity = Some(Link::new(platform_id.clone()));
        inverse.object_entity = Some(Link::new(person_id.clone()));

        for assertion in [runs_on, inverse] {
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let search_req = serde_json::json!({
            "subject_entity": person_id.to_string(),
            "object_entity": platform_id.to_string(),
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.total, 1);
        assert_eq!(decoded.results[0].subject_text, "Discovered service");
        assert_eq!(decoded.results[0].predicate_raw, "runs_on");
    }

    #[tokio::test]
    async fn test_search_assertions_preserves_total_beyond_page_size() {
        let app = setup_test_app().await;

        for (subject, predicate) in [("Alice", "knows"), ("Bob", "works_at")] {
            let assertion = create_test_assertion(subject, predicate);
            let _ = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let search_req = serde_json::json!({
            "limit": 1
        });

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let decoded: AssertionSearchResponse =
            serde_json::from_slice(&body).expect("decode response");
        assert_eq!(decoded.results.len(), 1);
        assert_eq!(decoded.total, 2);
        assert!(decoded.has_more);
        assert!(decoded.cursor.is_some());
        let mut query = serde_json::json!({"limit":1, "include_total":false});
        let mut seen = std::collections::BTreeSet::new();
        for index in 0..2 {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions/search")
                        .header("content-type", "application/json")
                        .body(Body::from(query.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let page: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert!(page.get("total").is_none());
            assert_eq!(page["results"].as_array().unwrap().len(), 1);
            assert!(seen.insert(page["results"][0]["id"].as_str().unwrap().to_owned()));
            assert_eq!(page["has_more"], index == 0);
            query["cursor"] = page["cursor"].clone();
        }
    }

    #[tokio::test]
    async fn test_search_assertions_rejects_invalid_cursor() {
        let app = setup_test_app().await;

        let search_req = serde_json::json!({
            "limit": 1,
            "cursor": "not-an-assertion-id"
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_search_assertions_with_status_filter() {
        let app = setup_test_app().await;

        // Create an assertion
        let assertion = create_test_assertion("Charlie", "lives_in");
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&assertion).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Search with status filter
        let search_req = serde_json::json!({
            "status": "pending",
            "limit": 50
        });

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&search_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    async fn mock_attenuated_auth(req: Request<Body>, next: Next) -> impl IntoResponse {
        let mut req = req;
        req.extensions_mut().insert(AuthPrincipal {
            subject: "attenuated".to_string(),
            space_id: Some("test_space".to_string()),
            scopes: vec!["read:assertion".to_string(), "write:assertion".to_string()],
            security_level: 10,
            security_labels: vec![],
            subject_allowlist: Some(vec![]),
            ..AuthPrincipal::default()
        });
        next.run(req).await
    }

    async fn entity_search(
        app: &Router,
        entity_id: &str,
        limit: usize,
    ) -> (StatusCode, Option<AssertionSearchResponse>) {
        let body = serde_json::json!({ "entity_id": entity_id, "limit": limit });
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).ok())
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_entity_filter_search_counts_only_authorized_rows() {
        use elephant_storage::Repository;

        let authz = Arc::new(AuthzService::new());
        let repo = Arc::new(MockAssertionRepository::empty());
        let state = Arc::new(AssertionsState::new_with_repo(repo.clone(), authz));
        let full = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(state.clone());
        let write_only = assertion_routes()
            .layer(middleware::from_fn(mock_write_only_auth))
            .with_state(state.clone());
        let attenuated = assertion_routes()
            .layer(middleware::from_fn(mock_attenuated_auth))
            .with_state(state);

        // Five rows above the caller's clearance stored AHEAD of two visible
        // ones (more hidden rows than limit + 1), all linked to one entity.
        let entity = RecordId::new_v4(TableName::Entity);
        for index in 0..7 {
            let mut assertion = create_test_assertion(&format!("Linked {index}"), "mentions");
            // Ordered ids: the scanner reads in id order, so the hidden rows
            // really come first.
            assertion.base.id = ordered_assertion_id(index);
            assertion.subject_entity = Some(Link::new(entity.clone()));
            if index < 5 {
                assertion.base.security.level = 99;
            }
            repo.create(assertion).await.unwrap();
        }
        let entity_id = entity.to_string();

        // Counts and has_more come from authorized rows only.
        let (status, page) = entity_search(&full, &entity_id, 10).await;
        assert_eq!(status, StatusCode::OK);
        let page = page.expect("search response");
        assert_eq!(page.results.len(), 2);
        assert_eq!(page.total, 2);
        assert!(!page.has_more);

        let (_, page) = entity_search(&full, &entity_id, 1).await;
        let page = page.expect("search response");
        assert_eq!(page.results.len(), 1);
        assert_eq!(page.total, 2);
        assert!(page.has_more);

        // Without read:assertion: refused before any lookup.
        let (status, _) = entity_search(&write_only, &entity_id, 10).await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Subject-attenuated reader: no row passes, and nothing is counted.
        let (status, page) = entity_search(&attenuated, &entity_id, 10).await;
        assert_eq!(status, StatusCode::OK);
        let page = page.expect("search response");
        assert!(page.results.is_empty());
        assert_eq!(page.total, 0);
        assert!(!page.has_more);
    }

    #[tokio::test]
    async fn ranked_text_preserves_literals_substrings_and_current_visibility() {
        use serde_json::json;
        let storage = StorageClient::new_embedded().await.unwrap();
        let repo = AssertionRepository::new(storage.clone());
        let app = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(Arc::new(AssertionsState::new(
                storage.clone(),
                Arc::new(AuthzService::new()),
            )));
        // An older phrase wins, then two partial terms, then single terms
        // in creation order with an ID tie break. The last three phrase
        // matches are above clearance, unsupported, and pending respectively.
        for (id, subject, literal, time) in [
            (1, "Renew invoice", json!(false), 1),
            (2, "Renewal", json!("invoiced"), 2),
            (3, "Letter", json!("reinvoice"), 3),
            (4, "Renewable", json!(217_890), 3),
            (5, "Note", json!({"title": "invoice"}), 4),
            (6, "Renew_invoice hidden", json!(false), 5),
            (7, "Renew_invoice unsupported", json!(false), 6),
            (8, "Renew_invoice pending", json!(false), 7),
        ] {
            let (source, evidence) = create_source_evidence(&storage, subject, &[]).await;
            let mut row = create_test_assertion(subject, "knows");
            row.base.id = ordered_assertion_id(id);
            row.base.created_at =
                chrono::DateTime::from_timestamp(1_700_000_000 + time, 0).unwrap();
            row.object_text = None;
            row.object_literal = Some(literal);
            row.base.provenance.sources.push(source);
            if id != 7 {
                row.evidence = evidence;
            }
            if id != 8 {
                row.resolution_status = ResolutionStatus::Resolved;
            }
            if id == 6 {
                row.base.security.level = 99;
            }
            repo.create(row).await.unwrap();
        }
        drop(repo);
        for (query, expected) in [
            ("RENEW_invoice", vec![1, 2, 5, 3, 4]),
            ("178", vec![4]),
            ("reinv", vec![3]),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions/search")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({"query": query, "status": "resolved"}).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let page: AssertionSearchResponse = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(page.total, expected.len(), "{query}");
            let ids: Vec<_> = page.results.into_iter().map(|row| row.base.id).collect();
            assert_eq!(
                ids,
                expected
                    .into_iter()
                    .map(ordered_assertion_id)
                    .collect::<Vec<_>>(),
                "{query}"
            );
        }

        // The two leading resolved hits cannot be returned. Neither can
        // consume a cursor position or prove that another page exists.
        let captured = crate::read_deadline_tests::Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        for (offset, limit, expected, next, examined) in [
            (0, 1, vec![1], Some("1"), 4),
            (1, 2, vec![2, 5], Some("3"), 6),
            (3, 2, vec![3, 4], None, 7),
            (usize::MAX, 2, vec![], None, 7),
        ] {
            captured.0.lock().unwrap().clear();
            let mut input = json!({
                "query": "RENEW_invoice", "status": "resolved",
                "limit": limit, "include_total": false,
            });
            if offset != 0 {
                input["cursor"] = json!(offset.to_string());
            }
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/assertions/search")
                        .header("content-type", "application/json")
                        .body(Body::from(input.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let page: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let ids: Vec<_> = page["results"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].clone())
                .collect();
            assert_eq!(
                ids,
                expected
                    .into_iter()
                    .map(|id| json!(ordered_assertion_id(id)))
                    .collect::<Vec<_>>()
            );
            assert_eq!(page["cursor"], json!(next));
            assert_eq!(page["has_more"], next.is_some());
            assert!(page.get("total").is_none());
            let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
            assert!(
                logs.lines()
                    .any(|line| line.contains("assertion projection")
                        && line.contains(&format!("examined={examined} "))),
                "{logs}"
            );
        }
    }

    // Expand the nonmatching passage through a managed snapshot so the
    // embedded indexes are rebuilt once, outside the timed reads.
    #[cfg(feature = "e2e")]
    async fn seed_embedded_nonmatches(storage: &StorageClient, size: usize, stride: usize) {
        use serde_json::{json, Value};

        let path = std::env::temp_dir().join(format!("selective-{}.json", uuid::Uuid::new_v4()));
        storage.export_snapshot(&path).await.unwrap();
        let mut live: Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        let mut snapshot: Value = serde_json::from_str(live["data"].as_str().unwrap()).unwrap();
        for table in ["assertion", "doc", "doc_revision"] {
            let rows = snapshot["tables"][table].as_array_mut().unwrap();
            let template = rows
                .iter()
                .find(|row| {
                    row["subject_text"] == "Amber" || row["text"] == "Amber knows Test Object"
                })
                .unwrap()
                .clone();
            for i in (2..size).filter(|i| i % stride != 0) {
                let mut row = template.clone();
                let id = ordered_assertion_id(i).id();
                row["id"] = json!(format!("{table}:{id}"));
                match table {
                    "assertion" => {
                        row["assertion_key"] = json!(format!("fixture-{i}"));
                        row["evidence"]["revision"] = json!(format!("doc_revision:{id}"));
                    }
                    "doc" => row["rendition_key"] = json!(format!("doc-{i}")),
                    _ => row["doc"] = json!(format!("doc:{id}")),
                }
                rows.push(row);
            }
            assert_eq!(rows.len(), size);
        }
        let data = serde_json::to_string(&snapshot).unwrap();
        drop(snapshot);
        live["sha256"] = json!(hex::encode(Sha256::digest(data.as_bytes())));
        live["data"] = Value::String(data);
        tokio::fs::write(&path, serde_json::to_vec(&live).unwrap())
            .await
            .unwrap();
        drop(live);
        let imported = storage.import_snapshot(&path).await;
        tokio::fs::remove_file(path).await.unwrap();
        imported.unwrap();
    }

    // One selective word, 40 lexical hits, one pending and one above clearance.
    #[cfg(feature = "e2e")]
    async fn selective_text_fixture(size: usize, embedded: bool) -> (StorageClient, Vec<String>) {
        use elephant_storage::surreal::thing_from_record_id;
        use surrealdb::sql::Value as Sql;
        assert!(size >= 80 && size.is_multiple_of(40));
        let storage = viewer_storage(embedded).await;
        let repo = AssertionRepository::new(storage.clone());
        let create = |index: usize, name: String| {
            let storage = &storage;
            let repo = &repo;
            async move {
                let (source, evidence) = create_source_evidence(storage, &name, &[]).await;
                let mut row = create_test_assertion(&name, "knows");
                row.base.id = ordered_assertion_id(index);
                row.base.created_at = chrono::DateTime::from_timestamp(
                    1_700_000_000 + i64::try_from(index).unwrap(),
                    0,
                )
                .unwrap();
                row.base.provenance.sources.push(source);
                row.evidence = evidence;
                if index != size {
                    row.resolution_status = ResolutionStatus::Resolved;
                }
                if index == size - size / 40 {
                    row.base.security.level = 99;
                }
                repo.create(row).await.unwrap();
            }
        };
        create(1, "Amber".into()).await;
        let mut templates = Vec::new();
        if !embedded {
            for table in [TableName::Doc, TableName::DocRevision, TableName::Assertion] {
                let mut response = storage
                    .query_checked(&format!("SELECT * FROM {table}"))
                    .await
                    .unwrap();
                let raw: surrealdb::Value = response.take(0).unwrap();
                let Sql::Array(rows) = raw.into_inner() else {
                    panic!("missing templates");
                };
                assert_eq!(rows.len(), 1);
                let Sql::Object(template) = rows[0].clone() else {
                    panic!("missing row");
                };
                templates.push((table, template));
            }
        }
        let stride = size / 40;
        for index in (stride..=size).step_by(stride) {
            create(index, format!("Cobalt {index}")).await;
        }
        let expected = (1..=38)
            .rev()
            .map(|i| ordered_assertion_id(i * stride).to_string())
            .collect();
        if embedded {
            seed_embedded_nonmatches(&storage, size, stride).await;
            return (storage, expected);
        }
        // Batch the nonmatches, retaining distinct document and revision links
        // so a validation scan still has to read each supporting record.
        let record = |table, i| RecordId::new(table, ordered_assertion_id(i).id());
        for (table, template) in templates {
            let mut rows = Vec::new();
            for i in 2..size {
                if i % stride == 0 {
                    continue;
                }
                let mut row = template.clone();
                row.insert("id".into(), thing_from_record_id(&record(table, i)).into());
                match table {
                    TableName::Doc => {
                        row.insert("rendition_key".into(), format!("doc-{i}").into());
                    }
                    TableName::DocRevision => {
                        row.insert(
                            "doc".into(),
                            thing_from_record_id(&record(TableName::Doc, i)).into(),
                        );
                    }
                    _ => {
                        row.insert("assertion_key".into(), format!("fixture-{i}").into());
                        let Some(Sql::Object(evidence)) = row.get_mut("evidence") else {
                            panic!("missing evidence");
                        };
                        evidence.insert(
                            "revision".into(),
                            record(TableName::DocRevision, i).to_string().into(),
                        );
                    }
                }
                rows.push(Sql::Object(row));
                if rows.len() == 256 || i == size - 1 {
                    let batch = Sql::Array(std::mem::take(&mut rows).into());
                    storage
                        .query_bind_checked(
                            &format!("INSERT INTO {table} $rows RETURN NONE"),
                            elephant_storage::bindings! {"rows" => batch},
                        )
                        .await
                        .unwrap();
                }
            }
        }
        storage
            .query_checked(concat!(
                "DEFINE ANALYZER simple TOKENIZERS blank, class FILTERS lowercase, ascii;\n",
                include_str!("../../../../crates/migrations/sql/012_assertion_search.surql")
            ))
            .await
            .unwrap();
        (storage, expected)
    }

    #[cfg(feature = "e2e")]
    #[tokio::test]
    #[ignore = "synthetic selective text read qualification with 40-second deadlines"]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "The dispatcher takes ownership of the context and the router takes ownership of its runtime."
    )]
    async fn selective_resolved_text_scale() {
        use crate::runtime::RuntimeManager;
        use elephant_mcp::handlers::{create_agent_dispatcher_with_context, ToolContext};
        use serde_json::{json, Value};
        use std::time::{Duration, Instant};
        for (embedded, size) in [(true, 80), (false, 80), (true, 14_000), (false, 14_000)] {
            eprintln!("seeding embedded={embedded} size={size}");
            let (storage, expected) = selective_text_fixture(size, embedded).await;
            let authz = Arc::new(AuthzService::new());
            let principal = AuthPrincipal {
                subject: "synthetic".into(),
                space_id: Some("test_space".into()),
                scopes: vec!["read:assertion".into()],
                security_level: 10,
                ..Default::default()
            };
            let context = ToolContext::new(storage.clone(), authz.to_abac_principal(&principal))
                .with_read_deadline(Duration::from_secs(40));
            let dispatcher = create_agent_dispatcher_with_context(context);
            let runtime = Arc::new(RuntimeManager::new_preconfigured(storage.clone()));
            runtime.set_read_deadline_for_tests(40).await;
            let app = assertion_routes()
                .layer(axum::Extension(principal))
                .layer(middleware::from_fn_with_state(
                    runtime,
                    crate::runtime_access::enforce_runtime_access,
                ))
                .with_state(Arc::new(AssertionsState::new(storage, authz)));
            let params = json!({"query":"cobalt","status":"resolved","limit":20});
            let ids = |rows: &Value| {
                rows.as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["id"].as_str().unwrap().to_owned())
                    .collect::<Vec<_>>()
            };
            for partial in [false, true] {
                let mut input = params.clone();
                input["use_vector"] = json!(false);
                if partial {
                    input["partial_validation"] = json!(true);
                }
                let start = Instant::now();
                let result = Box::pin(dispatcher.execute("search_assertions", input))
                    .await
                    .unwrap();
                let elapsed = start.elapsed();
                let data = &result["data"];
                eprintln!(
                    "embedded={embedded} size={size} MCP partial={partial} elapsed={elapsed:?} returned={:?} \
                     total={} exact={} partial_marker={} exhausted={}",
                    data["items"].as_array().map(Vec::len),
                    data["total"],
                    data["total_exact"],
                    data["partial_validation"],
                    data["validation_budget_exhausted"]
                );
                assert_eq!(ids(&data["items"]), expected[..20]);
                assert_eq!(data["total"], if partial { 20 } else { 38 });
                assert_eq!(
                    data.get("partial_validation"),
                    partial.then_some(&json!(true))
                );
                assert_eq!(data.get("total_exact"), partial.then_some(&json!(false)));
                assert!(data.get("validation_budget_exhausted").is_none());
            }
            drop(dispatcher);
            for mode in [
                "default",
                "omit_total",
                "unknown_flag",
                "next_page",
                "next_page_omit_total",
            ] {
                if size > 80 && mode == "unknown_flag" {
                    continue;
                }
                let mut input = params.clone();
                let omit_total = matches!(mode, "omit_total" | "next_page_omit_total");
                let first = !matches!(mode, "next_page" | "next_page_omit_total");
                if omit_total {
                    input["include_total"] = json!(false);
                }
                if mode == "unknown_flag" {
                    input["partial_validation"] = json!(true);
                }
                if !first {
                    input["cursor"] = json!("20");
                }
                let body = input.to_string();
                let request = Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .header("content-length", body.len())
                    .body(Body::from(body))
                    .unwrap();
                let start = Instant::now();
                let response = app.clone().oneshot(request).await.unwrap();
                let status = response.status();
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let elapsed = start.elapsed();
                let data: Value = serde_json::from_slice(&bytes).unwrap();
                eprintln!(
                    "embedded={embedded} size={size} REST mode={mode} status={status} elapsed={elapsed:?} \
                     bytes={} returned={:?} total={} cursor={} has_more={} error={}",
                    bytes.len(),
                    data["results"].as_array().map(Vec::len),
                    data["total"],
                    data["cursor"],
                    data["has_more"],
                    data["error_code"]
                );
                assert_eq!(status, StatusCode::OK);
                assert_eq!(
                    ids(&data["results"]),
                    if first {
                        &expected[..20]
                    } else {
                        &expected[20..]
                    }
                );
                assert_eq!(data["has_more"], first);
                assert_eq!(
                    data["cursor"],
                    if first { json!("20") } else { Value::Null }
                );
                assert_eq!(data.get("total"), (!omit_total).then_some(&json!(38)));
                assert!(data.get("partial_validation").is_none());
            }
        }
    }

    fn ordered_assertion_id(index: usize) -> RecordId {
        use std::str::FromStr;
        RecordId::from_str(&format!("assertion:00000000-0000-0000-0000-{index:012x}"))
            .expect("ordered id")
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_entity_filter_search_pages_past_the_scan_batch() {
        use elephant_storage::Repository;

        let authz = Arc::new(AuthzService::new());
        let repo = Arc::new(MockAssertionRepository::empty());
        let state = Arc::new(AssertionsState::new_with_repo(repo.clone(), authz));
        let app = assertion_routes()
            .layer(middleware::from_fn(mock_auth))
            .with_state(state);

        // 2,050 hidden rows first (past the scanner's 2,000-row batch), then
        // 120 visible ones, all linked to one entity.
        let entity = RecordId::new_v4(TableName::Entity);
        let mut visible = std::collections::BTreeSet::new();
        for index in 0..2_170 {
            let mut assertion = create_test_assertion(&format!("Row {index}"), "mentions");
            assertion.base.id = ordered_assertion_id(index);
            assertion.subject_entity = Some(Link::new(entity.clone()));
            if index < 2_050 {
                assertion.base.security.level = 99;
            } else {
                visible.insert(assertion.base.id.to_string());
            }
            repo.create(assertion).await.unwrap();
        }

        // Walk every page: each visible row exactly once, no hidden row,
        // first-page total counts only authorized matches.
        for include_total in [true, false] {
            let mut seen = Vec::new();
            let mut cursor: Option<String> = None;
            for page_number in 0..10 {
                let mut body = serde_json::json!({ "entity_id": entity.to_string(), "limit": 50 });
                if !include_total {
                    body["include_total"] = serde_json::json!(false);
                }
                if let Some(cursor) = &cursor {
                    body["cursor"] = serde_json::json!(cursor);
                }
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri("/v1/assertions/search")
                            .header("content-type", "application/json")
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let page: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                if include_total {
                    assert_eq!(page["total"], 120 - page_number * 50);
                } else {
                    assert!(page.get("total").is_none());
                }
                let rows = page["results"].as_array().unwrap();
                assert_eq!(rows.len(), if page_number == 2 { 20 } else { 50 });
                seen.extend(rows.iter().map(|a| a["id"].as_str().unwrap().to_owned()));
                if page["has_more"] == false {
                    assert!(page["cursor"].is_null());
                    break;
                }
                cursor = page["cursor"].as_str().map(str::to_owned);
                assert!(cursor.is_some(), "has_more without a cursor");
            }
            assert_eq!(seen.len(), 120);
            let unique: std::collections::BTreeSet<String> = seen.into_iter().collect();
            assert_eq!(unique, visible);
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture ownership, future layout, and oracle sequence."
    )]
    async fn test_combined_filters_with_subject_allowlist() {
        let entity_a = RecordId::new_v4(TableName::Entity);
        let entity_b = RecordId::new_v4(TableName::Entity);
        let storage = StorageClient::new_embedded().await.unwrap();
        let (source, evidence) =
            create_source_evidence(&storage, "Combined", std::slice::from_ref(&entity_a)).await;
        let allowed = entity_a.clone();
        let authz = Arc::new(AuthzService::new());
        let repo = AssertionRepository::new(storage.clone());
        let state = Arc::new(AssertionsState::new(storage, authz));
        let app = assertion_routes()
            .layer(middleware::from_fn(
                move |mut req: Request<Body>, next: Next| {
                    let allowed = allowed.clone();
                    async move {
                        req.extensions_mut().insert(AuthPrincipal {
                            subject: "attenuated".to_string(),
                            space_id: Some("test_space".to_string()),
                            scopes: vec!["read:assertion".to_string()],
                            security_level: 10,
                            security_labels: vec![],
                            subject_allowlist: Some(vec![allowed]),
                            ..AuthPrincipal::default()
                        });
                        next.run(req).await
                    }
                },
            ))
            .with_state(state);

        let make =
            |index: usize, predicate: &str, status: ResolutionStatus, object: Option<&RecordId>| {
                let mut assertion = create_test_assertion(&format!("Combined {index}"), predicate);
                assertion.base.id = ordered_assertion_id(10_000 + index);
                assertion.subject_entity = Some(Link::new(entity_a.clone()));
                assertion.object_entity = object.map(|id| Link::new(id.clone()));
                assertion.resolution_status = status;
                assertion.base.provenance.sources = vec![source.clone()];
                assertion.evidence = evidence.clone();
                // Endpoint subjects remain part of the actual HasSecurity
                // view even when the stored explicit subjects array is empty.
                assert!(assertion.base.subjects.is_empty());
                assertion
            };
        // Matching and allowed; then one each failing predicate, status, and
        // the allowlist (object B is outside it).
        repo.create(make(0, "mentions", ResolutionStatus::Pending, None))
            .await
            .unwrap();
        repo.create(make(1, "owns", ResolutionStatus::Pending, None))
            .await
            .unwrap();
        repo.create(make(2, "mentions", ResolutionStatus::Resolved, None))
            .await
            .unwrap();
        repo.create(make(
            3,
            "mentions",
            ResolutionStatus::Pending,
            Some(&entity_b),
        ))
        .await
        .unwrap();

        let body = serde_json::json!({
            "subject_entity": entity_a.to_string(),
            "predicate": "mentions",
            "status": "pending",
            "source_id": source.to_string(),
            "limit": 10
        });
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/assertions/search")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: AssertionSearchResponse = serde_json::from_slice(&bytes).unwrap();
        let subjects: Vec<&str> = page
            .results
            .iter()
            .map(|a| a.subject_text.as_str())
            .collect();
        assert_eq!(subjects, vec!["Combined 0"]);
        assert_eq!(page.total, 1);
        assert!(!page.has_more);
    }

    /// The resolution fingerprint is for writers, a stale one is refused with
    /// nothing written, and the rationale reaches the audit row. Both backends.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage alive through every request and read-back."
    )]
    async fn test_resolution_fingerprint_fences_stale_writes_on_both_backends() {
        use elephant_storage::{AuditLogRepository, SpaceConfigRepository};
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let storage = StorageClient::new_memory().await.unwrap();
                storage
                    .query_checked(concat!(
                        include_str!(
                            "../../../../crates/migrations/sql/031_source_publication.surql"
                        ),
                        "\n",
                        include_str!(
                            "../../../../crates/migrations/sql/046_source_support_index_fence.surql"
                        )
                    ))
                    .await
                    .unwrap();
                storage
            };
            let config: elephant_types::records::SpaceConfig =
                serde_json::from_value(serde_json::json!({
                    "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":"test_space",
                    "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test",
                    "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
                    "provenance":{},"subjects":[],"subjects_state":"complete",
                    "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
                }))
                .unwrap();
            SpaceConfigRepository::new(storage.clone())
                .create(config)
                .await
                .unwrap();
            let (source_id, evidence) = create_source_evidence(&storage, "Alice", &[]).await;
            let mut assertion = create_test_assertion("Alice", "knows");
            assertion.base.provenance.sources.push(source_id);
            assertion.evidence = evidence;
            let assertion = AssertionRepository::new(storage.clone())
                .create(assertion)
                .await
                .unwrap();
            let id = assertion.base.id.to_string();
            let app = assertion_routes()
                .layer(middleware::from_fn(mock_auth))
                .with_state(Arc::new(AssertionsState::new(
                    storage.clone(),
                    Arc::new(AuthzService::new()),
                )));
            let call = |method: &str, body: Option<serde_json::Value>| {
                let app = app.clone();
                let request = Request::builder()
                    .method(method)
                    .uri(format!("/v1/assertions/{id}/resolution"))
                    .header("content-type", "application/json")
                    .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
                    .unwrap();
                async move {
                    let response = app.oneshot(request).await.unwrap();
                    let status = response.status();
                    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap();
                    (
                        status,
                        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                    )
                }
            };
            let (status, read) = call("GET", None).await;
            assert_eq!(status, StatusCode::OK, "{embedded}: {read}");
            assert_eq!(read["status"], "pending", "{embedded}");
            let fingerprint = read["fingerprint"].as_str().unwrap().to_owned();

            let (status, refused) = call(
                "PATCH",
                Some(serde_json::json!({
                    "status": "superseded",
                    "expected_fingerprint": "not-the-fingerprint"
                })),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{embedded}: {refused}");
            let audits = AuditLogRepository::new(storage.clone());
            assert!(audits
                .list("test_space", 10, None)
                .await
                .unwrap()
                .is_empty());

            for rationale in [String::from("   "), "x".repeat(1025)] {
                let (status, refused) = call(
                    "PATCH",
                    Some(serde_json::json!({
                        "status": "superseded",
                        "rationale": rationale,
                        "expected_fingerprint": fingerprint
                    })),
                )
                .await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{embedded}: {refused}");
            }

            let (status, written) = call(
                "PATCH",
                Some(serde_json::json!({
                    "status": "superseded",
                    "rationale": "Replaced by a later confirmation",
                    "expected_fingerprint": fingerprint
                })),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{embedded}: {written}");
            assert_eq!(written["resolution_status"], "superseded", "{embedded}");
            assert_eq!(
                written["security"],
                serde_json::json!(assertion.base.security)
            );
            let rows = audits.list("test_space", 10, None).await.unwrap();
            assert_eq!(rows.len(), 1, "{embedded}");
            assert!(rows[0].reason.as_deref().is_some_and(
                |reason| reason.ends_with(": resolution: Replaced by a later confirmation")
            ));

            // The fingerprint the writer read is now stale.
            let (status, _) = call(
                "PATCH",
                Some(serde_json::json!({
                    "status": "resolved",
                    "expected_fingerprint": fingerprint
                })),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{embedded}");
            assert_eq!(
                AssertionRepository::new(storage.clone())
                    .get("test_space", &assertion.base.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .resolution_status,
                ResolutionStatus::Superseded,
                "{embedded}"
            );
        }
    }

    /// An assertion the current read refuses (its source is stricter than the
    /// caller's clearance) is not found for resolution reads or writes, even
    /// though its own row envelope allows the caller.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture storage alive through every request and read-back."
    )]
    async fn test_resolution_routes_answer_not_found_when_the_current_read_refuses() {
        use elephant_storage::SpaceConfigRepository;
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await.unwrap()
            } else {
                let storage = StorageClient::new_memory().await.unwrap();
                storage
                    .query_checked(concat!(
                        include_str!(
                            "../../../../crates/migrations/sql/031_source_publication.surql"
                        ),
                        "\n",
                        include_str!(
                            "../../../../crates/migrations/sql/046_source_support_index_fence.surql"
                        )
                    ))
                    .await
                    .unwrap();
                storage
            };
            let config: elephant_types::records::SpaceConfig =
                serde_json::from_value(serde_json::json!({
                    "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":"test_space",
                    "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test",
                    "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
                    "provenance":{},"subjects":[],"subjects_state":"complete",
                    "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
                }))
                .unwrap();
            SpaceConfigRepository::new(storage.clone())
                .create(config)
                .await
                .unwrap();
            let (source_id, evidence) = create_source_evidence(&storage, "Dana", &[]).await;
            let sources = SourceRepository::new(storage.clone());
            let mut source = sources
                .get("test_space", &source_id)
                .await
                .unwrap()
                .unwrap();
            source.base.security.level = 11;
            sources
                .update("test_space", &source_id, source)
                .await
                .unwrap();
            let mut assertion = create_test_assertion("Dana", "knows");
            assertion.base.provenance.sources.push(source_id);
            assertion.evidence = evidence;
            let assertion = AssertionRepository::new(storage.clone())
                .create(assertion)
                .await
                .unwrap();
            let app = assertion_routes()
                .layer(middleware::from_fn(mock_auth))
                .with_state(Arc::new(AssertionsState::new(
                    storage.clone(),
                    Arc::new(AuthzService::new()),
                )));
            for (method, body) in [
                ("GET", Body::empty()),
                (
                    "PATCH",
                    Body::from(serde_json::json!({ "status": "superseded" }).to_string()),
                ),
            ] {
                let response = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(format!("/v1/assertions/{}/resolution", assertion.base.id))
                            .header("content-type", "application/json")
                            .body(body)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::NOT_FOUND,
                    "{embedded} {method}"
                );
            }
            assert_eq!(
                AssertionRepository::new(storage)
                    .get("test_space", &assertion.base.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .resolution_status,
                ResolutionStatus::Pending,
                "{embedded}"
            );
        }
    }

    /// A reader without write scope gets no resolution fingerprint.
    #[tokio::test]
    async fn test_resolution_fingerprint_requires_write_authorization() {
        let assertion_repo = Arc::new(MockAssertionRepository::empty());
        let assertion = create_test_assertion("Carol", "knows");
        let id = assertion.base.id.to_string();
        assertion_repo.create(assertion).await.unwrap();
        let app = assertion_routes()
            .layer(middleware::from_fn(mock_read_only_auth))
            .with_state(Arc::new(AssertionsState::new_with_repo(
                assertion_repo,
                Arc::new(AuthzService::new()),
            )));
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/v1/assertions/{id}/resolution"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    async fn mock_read_only_auth(req: Request<Body>, next: Next) -> impl IntoResponse {
        let mut req = req;
        req.extensions_mut().insert(AuthPrincipal {
            subject: "reader".to_string(),
            space_id: Some("test_space".to_string()),
            scopes: vec!["read:assertion".to_string()],
            security_level: 10,
            security_labels: vec![],
            ..AuthPrincipal::default()
        });
        next.run(req).await
    }
}
