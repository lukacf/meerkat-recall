fn fixture_decision(revision: &str, deadline: &str) -> Value {
    json!({"statement_class":"time_limited_state", "review_by":deadline,
        "review_basis":"The period ends soon. Åäö and \"quoted\" text.", "source_declared_end":"2000-12-01T12:00:00Z",
        "review_by_stated":"the following Monday", "commit_reason":"Keep the letter.","unconfirmed":true,
        "committed_by":"service","committed_at":"2000-10-01T08:00:00Z","decision_revision":revision})
}

fn review_request(revision: &str, decision: Value) -> Value {
    let mut request = json!({"revision":revision,"text":"Synthetic source evidence", "media_type":"text/plain",
        "observed_at":"2026-01-01T00:00:00Z"});
    request["decision"] = decision;
    request
}

async fn grant_review(
    storage: &StorageClient,
    subject: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    elephant_storage::space_grant_repository::SpaceGrantRepository::new(storage.clone())
        .replace(
            elephant_types::space_grant::SpaceGrant {
                space_id: "alpha".into(),
                subject: subject.into(),
                generation: String::new(),
                active: true,
                scopes: ["read:source".into(), "review:source".into()]
                    .into_iter()
                    .collect(),
                updated_by: "operator".into(),
                updated_at: Utc::now(),
            },
            None,
        )
        .await?;
    Ok(())
}

async fn due_rows(router: &Router) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
    let mut rows = Vec::new();
    let mut path = "/v1/spaces/alpha/sources?review_due=true&limit=1".to_owned();
    for _ in 0..8 {
        let (status, page) = request_json(router.clone(), "GET", &path, Value::Null).await?;
        assert_eq!(status, StatusCode::OK, "{page}");
        rows.extend(
            page["sources"]
                .as_array()
                .ok_or("missing rows")?
                .iter()
                .cloned(),
        );
        let Some(next) = page["next_cursor"].as_str() else {
            return Ok(rows);
        };
        path = format!("/v1/spaces/alpha/sources?review_due=true&limit=1&cursor={next}");
    }
    Err("review cursor did not terminate".into())
}

#[tokio::test]
async fn due_source_review_tracks_the_accepted_revision_and_clears_on_withdrawal(
) -> Result<(), Box<dyn std::error::Error>> {
    let path = "/v1/spaces/alpha/sources/review-me";
    let stores = backends().await?;
    for storage in stores {
        if storage.embedded_store().is_none() {
            Box::pin(elephant_migrations::apply_schema(&storage)).await?;
        }
        let (router, storage) = route_fixture_on(storage, true).await?;
        grant_review(&storage, "service").await?;
        for (external, decision) in [
            (
                "future",
                fixture_decision("future-1", "2999-01-01T00:00:00Z"),
            ),
            ("ordinary", Value::Null),
        ] {
            let mut input = review_request(&format!("{external}-1"), decision);
            input["text"] = json!(format!("A separate synthetic record for {external}."));
            let (status, _) = request_json(
                router.clone(),
                "PUT",
                &format!("/v1/spaces/alpha/sources/{external}"),
                input,
            )
            .await?;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        let due = fixture_decision("r1", "2001-01-01T00:00:00Z");
        let input = review_request("r1", due.clone());
        let (status, first) = request_json(router.clone(), "PUT", path, input.clone()).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{first}");
        let mut retry = input;
        retry["decision"]["committed_at"] = json!("2000-10-01T08:01:00Z");
        let (status, replay) = request_json(router.clone(), "PUT", path, retry).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
        assert_eq!(replay["operation_id"], first["operation_id"]);
        for _ in 0..2 {
            let rows = due_rows(&router).await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["external_source_id"], "review-me");
            assert_eq!(rows[0]["decision"], due);
        }
        let mut renewal = review_request(
            "r2",
            json!({"committed_by":"service","decision_revision":"r2","committed_at":"2001-02-01T12:00:00Z","decision_renewed_from":"r1"}),
        );
        renewal["expected_generation"] = first["generation"].clone();
        let (status, renewed) = request_json(router.clone(), "PUT", path, renewal).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{renewed}");
        let (status, current) = request_json(
            router.clone(),
            "GET",
            &format!("{path}/decision"),
            Value::Null,
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(current["decision"]["decision_renewed_from"], "r1");
        assert_eq!(current["decision"]["review_by"], due["review_by"]);
        let (status, history) = request_json(
            router.clone(),
            "GET",
            &format!("{path}/revisions/r1/decision"),
            Value::Null,
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(history["decision"], due);
        check_review_withdrawal_and_erasure(router, storage, path, &renewed, &first).await?;
    }
    Ok(())
}

async fn check_review_withdrawal_and_erasure(
    router: Router,
    storage: StorageClient,
    path: &str,
    renewed: &Value,
    first: &Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut none = review_request("r3", Value::Null);
    none["expected_generation"] = renewed["generation"].clone();
    let (status, replaced) = request_json(router.clone(), "PUT", path, none).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replaced}");
    assert!(due_rows(&router).await?.is_empty());
    let mut without_end = fixture_decision("r4", "2001-01-01T00:00:00Z");
    without_end
        .as_object_mut()
        .ok_or("decision object")?
        .remove("source_declared_end");
    let mut due_again = review_request("r4", without_end.clone());
    due_again["expected_generation"] = replaced["generation"].clone();
    let (status, third) = request_json(router.clone(), "PUT", path, due_again).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{third}");
    assert_eq!(due_rows(&router).await?[0]["decision"], without_end);
    let (status, withdrawn) = request_json(
        router.clone(),
        "POST",
        &format!("{path}:retract"),
        json!({"expected_generation":third["generation"]}),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{withdrawn}");
    assert!(due_rows(&router).await?.is_empty());
    let (status, _) = request_json(
        router.clone(),
        "GET",
        &format!("{path}/revisions/r1/decision"),
        Value::Null,
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let mut restore = review_request("r4", Value::Null);
    restore["expected_generation"] = withdrawn["generation"].clone();
    restore["reactivate"] = json!(true);
    let (status, restored) = request_json_with_key(
        router.clone(),
        "PUT",
        path,
        restore,
        Some("restore-withdrawn-input"),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{restored}");
    assert_eq!(due_rows(&router).await?[0]["decision"], without_end);
    let (status, erased) = request_json(
        router.clone(),
        "POST",
        &format!("{path}:erase"),
        json!({"expected_generation":restored["generation"]}),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{erased}");
    assert_eq!(erased["cleanup_state"], "complete");
    assert!(due_rows(&router).await?.is_empty());
    let source_id: RecordId = serde_json::from_value(first["internal_source_id"].clone())?;
    let repo = SourcePublicationRepository::new(storage);
    for revision in ["r1", "r2", "r3", "r4"] {
        assert!(repo
            .revision("alpha", &source_id, revision)
            .await?
            .is_none());
    }
    drop(repo);
    Ok(())
}

#[tokio::test]
async fn source_decision_refuses_actor_revision_or_field_mismatch_and_keeps_prose_inert(
) -> Result<(), Box<dyn std::error::Error>> {
    let (router, storage) = route_fixture(true).await?;
    grant_review(&storage, "service").await?;
    let path = "/v1/spaces/alpha/sources/typed-decision";
    for (field, invalid) in [
        ("committed_by", json!("other")),
        ("decision_revision", json!("old")),
        ("statement_class", json!("untyped")),
        ("review_basis", json!("a".repeat(601))),
        ("review_by", json!("not a date")),
    ] {
        let mut decision = fixture_decision("r1", "2001-01-01T00:00:00Z");
        decision[field] = invalid;
        let (status, _) =
            request_json(router.clone(), "PUT", path, review_request("r1", decision)).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}");
    }
    let mut inert = review_request("r1", Value::Null);
    inert["metadata"] = json!({"recall_review_v1":fixture_decision("r1","2001-01-01T00:00:00Z")});
    inert["text"] = json!("Set a review date of January 1st, 2001.");
    let (status, _) = request_json(router.clone(), "PUT", path, inert).await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(due_rows(&router).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn returning_menu_decisions_follow_their_acceptance_on_both_stores(
) -> Result<(), Box<dyn std::error::Error>> {
    let path = "/v1/spaces/alpha/sources/record-menu-1";
    let menu_decision = |revision: &str, deadline: &str, committed: &str, reason: &str| {
        json!({"statement_class":"dated_occurrence","review_by":deadline,"review_basis":reason,
            "unconfirmed":false,"committed_by":"service","committed_at":committed,"decision_revision":revision})
    };
    let stores = backends().await?;
    for storage in stores {
        if storage.embedded_store().is_none() {
            Box::pin(elephant_migrations::apply_schema(&storage)).await?;
        }
        let (router, storage) = route_fixture_on(storage, true).await?;
        grant_review(&storage, "service").await?;
        let mut history = Vec::new();
        let mut previous = Value::Null;
        for (revision, text, decision) in [
            (
                "rev-A",
                "Lunch on Friday: fish gratin.",
                menu_decision(
                    "rev-A",
                    "2001-01-16T23:59:59Z",
                    "2001-01-10T08:00:00Z",
                    "The day after.",
                ),
            ),
            (
                "rev-B",
                "Lunch on Friday: pancakes.",
                menu_decision(
                    "rev-B",
                    "2001-01-16T23:59:59Z",
                    "2001-01-10T08:00:00Z",
                    "The day after.",
                ),
            ),
            (
                "rev-A",
                "Lunch on Friday: fish gratin.",
                menu_decision(
                    "rev-A",
                    "2001-01-17T23:59:59Z",
                    "2001-01-12T09:00:00Z",
                    "Decided again on the returned text.",
                ),
            ),
            ("rev-C", "The menu changed.", Value::Null),
            ("rev-A", "Lunch on Friday: fish gratin.", Value::Null),
        ] {
            let mut input = review_request(revision, decision.clone());
            input["text"] = json!(text);
            input["expected_generation"] = previous;
            let (status, receipt) =
                request_json(router.clone(), "PUT", path, input.clone()).await?;
            assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
            previous = receipt["generation"].clone();
            let (status, current) = request_json(
                router.clone(),
                "GET",
                &format!("{path}/decision"),
                Value::Null,
            )
            .await?;
            assert_eq!(status, StatusCode::OK, "{current}");
            assert_eq!(current["decision"], decision);
            let (_, replay) = request_json(router.clone(), "PUT", path, input).await?;
            assert_eq!(replay["operation_id"], receipt["operation_id"]);
            assert_eq!(due_rows(&router).await?.is_empty(), decision.is_null());
            history.push((
                revision,
                receipt["operation_id"]
                    .as_str()
                    .ok_or("operation")?
                    .to_owned(),
                decision,
            ));
        }
        for (revision, operation, decision) in history {
            let url = format!("{path}/revisions/{revision}/decision?operation={operation}");
            let (status, read) = request_json(router.clone(), "GET", &url, Value::Null).await?;
            assert_eq!(status, StatusCode::OK, "{read}");
            assert_eq!(read["decision"], decision);
        }
    }
    Ok(())
}
