//! Signed HTTP scale check on Surreal. Enable elephant-storage/rocksdb and
//! set `RECALL_HOUSEHOLD_ROCKS=1` to run on a fresh temporary `RocksDB` store.
use super::*;

#[path = "household_lifecycle_tests.rs"]
mod lifecycle;
use elephant_storage::{
    canonical_commit::{
        source_support_fingerprint, CanonicalCommit, CanonicalMaintenanceContext,
        CanonicalMaintenanceOrigin, CanonicalPlan, CanonicalRecord,
    },
    historical_adoption::*,
    identity_review::{self, REVIEWER},
    AssertionRepository, StorageBackendKind, StorageConfig,
};
use elephant_types::{
    records::{
        assertion::{Assertion, EvidenceSpan, ResolutionStatus},
        base::Provenance,
    },
    Link,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Instant};

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_cached_preview_rechecks_permissions_and_evidence() {
    let storage = StorageClient::new_memory().await.unwrap();
    Box::pin(measure::<21>(storage, None)).await;
}

#[tokio::test]
#[ignore = "creates 450 independently grounded machine reviews on Surreal"]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn household_scale() {
    let _logs = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_env_filter("recall_household_cache=debug,recall_read_control_cache=debug")
            .with_ansi(false)
            .without_time()
            .finish(),
    );
    let root = std::env::temp_dir().join(format!("household-scale-{}", uuid::Uuid::new_v4()));
    let rocks = std::env::var_os("RECALL_HOUSEHOLD_ROCKS").is_some();
    let storage = if rocks {
        std::fs::create_dir(&root).unwrap();
        open_rocks(&root).await
    } else {
        StorageClient::new_memory().await.unwrap()
    };
    Box::pin(measure::<450>(storage, rocks.then_some(root.as_path()))).await;
    if rocks {
        std::fs::remove_dir_all(root).unwrap();
    }
}

async fn open_rocks(root: &std::path::Path) -> StorageClient {
    StorageClient::new_with_durability(
        StorageConfig {
            backend: StorageBackendKind::SurrealDb,
            url: format!("rocksdb://{}", root.join("database").display()),
            ..StorageConfig::default()
        },
        None,
        Some(root.join("journal")),
    )
    .await
    .unwrap()
}

fn signed_routes(storage: &StorageClient) -> Router {
    let state = Arc::new(crate::routes::spaces::SpaceApiState::new(
        storage.clone(),
        Arc::new(crate::authz::AuthzService::new()),
    ));
    household_routes(storage, state)
}

fn person(name: &str) -> Entity {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Entity),
        SPACE.into(),
        "fixture".into(),
    );
    base.security.policy_id = "default".into();
    base.subjects_state = SubjectsState::Complete;
    Entity::new(base, EntityType::new("person"), name.into())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn measure<const LINKS: usize>(mut store: StorageClient, root: Option<&std::path::Path>) {
    let storage = &store;
    let (anchor, copies) = storage
        .with_transfer_barrier(&"b".repeat(64), |exclusive| async move {
            Box::pin(published_fixture::<LINKS>(&exclusive)).await
        })
        .await
        .unwrap();
    let scopes = [
        "read:entity",
        "read:assertion",
        "read:doc",
        "read:doc:metadata",
        "read:doc:raw",
        "read:source",
        "read:relationship",
    ];
    grant(storage, "owner", &scopes).await;
    grant(storage, "restricted", &["read:entity"]).await;
    let app = signed_routes(storage);
    let owner = caller("owner", PrincipalKind::Human, &scopes, 5);
    let control = Box::pin(seed(storage, &anchor, &copies, &app, &owner)).await;
    assert_eq!(control["results"].as_array().unwrap().len(), 1);
    let owner = caller("owner", PrincipalKind::Human, &scopes, 5);
    let path = format!("/v1/entities/{anchor}");
    for round in ["after round", "warm", "repeat"] {
        let hits = timed_search(&app, &owner, "Jordan", round).await;
        assert_eq!(hits["results"].as_array().unwrap().len(), 1);
        assert_eq!(hits["results"][0]["id"], json!(anchor));
        assert_eq!(hits["results"][0]["linked_record_count"], LINKS);
        assert_eq!(
            hits["results"][0]["linked_records"]
                .as_array()
                .unwrap()
                .len(),
            20
        );
        assert_eq!(hits["has_more"], false);
        let start = Instant::now();
        let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
        eprintln!("{round} GET {LINKS} links {:?}", start.elapsed());
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["linked_records"].as_array().unwrap().len(), LINKS);
        assert_eq!(timed_search(&app, &owner, "Freya", round).await, control);
    }
    // An existing agreement must disappear and reappear on the very first
    // GET after each private decision change. No intervening search.
    let copy = &copies[0].0;
    for (answer, id, expected) in [
        (Some(Answer::Different), "different", LINKS - 1),
        (None, "open", LINKS - 1),
        (Some(Answer::Same), "same", LINKS),
    ] {
        Box::pin(revise(storage, &anchor, copy, answer, id)).await;
        let start = Instant::now();
        let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
        eprintln!("after {id} GET {expected} links {:?}", start.elapsed());
        assert_eq!(status, StatusCode::OK, "{body}");
        let members = body["linked_records"].as_array().unwrap();
        assert_eq!(members.len(), expected);
        assert_eq!(
            members.iter().any(|row| row["id"] == json!(copy)),
            answer == Some(Answer::Same)
        );
        if expected < LINKS {
            original_evidence(
                storage,
                "A calendar update unrelated to the open or different pair.",
            )
            .await;
            let hits = timed_search(&app, &owner, "Jordan", id).await;
            assert_eq!(hits["results"].as_array().unwrap().len(), 2);
            assert_eq!(hits["results"][1]["id"], json!(copy));
            assert!(hits["results"][0].get("linked_records_partial").is_none());
        }
    }
    // Rotate the canonical epoch without changing the person's links.
    original_evidence(storage, "Unrelated document before search.").await;
    let changed = timed_search(&app, &owner, "Jordan", "after document").await;
    assert_eq!(changed["results"][0]["linked_record_count"], LINKS);
    original_evidence(storage, "Unrelated document before GET.").await;
    let start = Instant::now();
    let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
    eprintln!("after write GET {LINKS} links {:?}", start.elapsed());
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["linked_records"].as_array().unwrap().len(), LINKS);
    let (hits, _) = tokio::join!(
        timed_search(&app, &owner, "Jordan", "during ingest"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            original_evidence(storage, "Document ingested during search.").await
        }
    );
    assert_eq!(hits["results"][0]["linked_record_count"], LINKS);
    let citation: RecordId =
        serde_json::from_value(body["linked_records"][0]["assertion_ids"][0].clone()).unwrap();
    drop(app);
    if let Some(root) = root {
        for search in [true, false] {
            store.close_owned_command_connection(60_000).await.unwrap();
            store = open_rocks(root).await;
            let app = signed_routes(&store);
            if search {
                let hit = timed_search(&app, &owner, "Jordan", "restart").await;
                let person = &hit["results"][0];
                assert_eq!(person["id"], json!(anchor));
                if person["linked_records_partial"] != true {
                    assert_eq!(person["linked_record_count"], LINKS);
                }
            } else {
                let start = Instant::now();
                let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
                eprintln!("restart GET {LINKS} links {:?}", start.elapsed());
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["linked_records"].as_array().unwrap().len(), LINKS);
            }
        }
    }
    let storage = &store;
    let app = signed_routes(storage);
    let restricted = caller("restricted", PrincipalKind::Human, &["read:entity"], 0);
    let (status, body) = send(&app, "GET", &path, &restricted, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("linked_records").is_none());
    assert!(body.get("linked_record_count").is_none());

    // Cached affirmative answers must disappear as soon as their evidence does.
    AssertionRepository::new(storage.clone())
        .delete(SPACE, &citation)
        .await
        .unwrap();
    let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let remaining = body["linked_records"].as_array().unwrap();
    assert_eq!(remaining.len(), LINKS - 1);
    assert!(remaining
        .iter()
        .all(|row| row["assertion_ids"][0] != json!(citation)));

    if LINKS == 21 {
        // Simulate a missing private receipt between the cached read and
        // the next round. This moves only the writer revision. Of the first
        // twenty, only the independently revised copy can still be linked.
        let canonical = CanonicalRepository::new(storage.clone());
        let epoch = canonical.epoch(SPACE).await.unwrap();
        storage.query_checked(
            "DELETE FROM source_commit_receipt WHERE string::contains(payload,'household-scale-0');",
        ).await.unwrap();
        assert_eq!(canonical.epoch(SPACE).await.unwrap(), epoch);
        Box::pin(revise(
            storage,
            &anchor,
            &copies[20].0,
            Some(Answer::Different),
            "changed-end",
        ))
        .await;
        let (status, body) = send(&app, "GET", &path, &owner, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if citation == copies[0].1 {
            assert!(body.get("linked_records").is_none());
        } else {
            assert_eq!(body["linked_records"].as_array().unwrap().len(), 1);
            assert_eq!(body["linked_records"][0]["id"], json!(copy));
        }
    }
    drop(app);
    store.close_owned_command_connection(60_000).await.unwrap();
}

async fn timed_search(app: &Router, who: &VerifiedCallerContext, name: &str, round: &str) -> Value {
    let start = Instant::now();
    let (status, body) = send(
        app,
        "POST",
        "/v1/entities/search",
        who,
        json!({"query":name,"limit":10,"include_total":false,"use_vector":false}),
    )
    .await;
    eprintln!("{round} search {name} {:?}", start.elapsed());
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn seed(
    storage: &StorageClient,
    anchor: &RecordId,
    copies: &[(RecordId, RecordId)],
    app: &Router,
    owner: &VerifiedCallerContext,
) -> Value {
    let config = elephant_storage::SpaceConfigRepository::new(storage.clone());
    let binding = config
        .authorize_model_operation(
            SPACE,
            elephant_types::provider_binding::ModelOperation::IdentityDisambiguation,
            None,
        )
        .await
        .unwrap()
        .provenance;
    let grant = grant(
        storage,
        REVIEWER,
        &["review:identity", &format!("anchor:identity:{anchor}")],
    )
    .await;
    let canonical = CanonicalRepository::new(storage.clone());
    let control = timed_search(app, owner, "Freya", "before").await;
    // Prime the group, then add the last link with a real review-only
    // canonical commit. Measure the next signed search before any other read.
    let (last, prior) = copies.split_last().unwrap();
    let batches = prior.chunks(25);
    let final_round = batches.len();
    for (first, batch) in batches
        .chain(std::iter::once(std::slice::from_ref(last)))
        .enumerate()
    {
        let mut plan = CanonicalPlan::default();
        let commit_id = format!("household-scale-{first}");
        for (copy, claim) in batch {
            let pair = EntityPair::new(anchor.clone(), copy.clone()).unwrap();
            let claims = vec![claim.clone()];
            let material = Box::pin(identity_review::material(
                storage,
                SPACE,
                &pair,
                &claims,
                &grant,
                &|_| true,
            ))
            .await
            .unwrap()
            .unwrap();
            assert!(material.sufficient);
            let review = identity_review::MachineReview {
                named: false,
                receipt: commit_id.clone(),
                generation: grant.generation.clone(),
                binding: binding.clone(),
                input: material.digest,
                limited_anchor: material.limited_anchor,
                claims,
                votes: vec![
                    identity_review::Vote {
                        answer: Some(Answer::Same),
                        reasoning: "Elm school and Alex match".into()
                    };
                    2
                ],
            };
            plan.identity_reviews.push(identity_review::PairWrite {
                pair,
                grant: grant.clone(),
                review,
            });
        }
        if first == final_round {
            let hit = timed_search(app, owner, "Jordan", "cold before round").await;
            let person = &hit["results"][0];
            assert_eq!(person["id"], json!(anchor));
            if person["linked_records_partial"] == true {
                assert!(person.get("linked_record_count").is_none());
                assert_eq!(hit["has_more"], true);
                assert!(hit["cursor"].is_string());
            } else {
                assert_eq!(
                    person["linked_records"].as_array().unwrap().len(),
                    prior.len().min(20)
                );
                if prior.len() > 20 {
                    assert_eq!(person["linked_record_count"], prior.len());
                }
            }
            let path = format!("/v1/entities/{anchor}");
            let start = Instant::now();
            let (status, body) = send(app, "GET", &path, owner, Value::Null).await;
            eprintln!("before round complete GET {:?}", start.elapsed());
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(body.get("linked_records_partial").is_none());
            assert_eq!(
                body["linked_records"].as_array().unwrap().len(),
                prior.len()
            );
        }
        Box::pin(commit_reviews(&canonical, commit_id, plan, Vec::new())).await;
    }
    control
}

async fn commit_reviews(
    canonical: &CanonicalRepository,
    commit_id: String,
    mut plan: CanonicalPlan,
    sources: Vec<elephant_storage::canonical_commit::PublishedSourceFence>,
) {
    let versions: BTreeMap<_, _> = plan
        .identity_reviews
        .iter()
        .map(|write| {
            (
                identity_review::key(SPACE, &write.pair),
                source_support_fingerprint(&write.review).unwrap(),
            )
        })
        .collect();
    plan.observed_epoch = canonical.epoch(SPACE).await.unwrap();
    canonical
        .commit(CanonicalCommit {
            space_id: SPACE.into(),
            commit_id,
            input_fingerprint: source_support_fingerprint(&versions).unwrap(),
            replay_output: Some(json!({"value":{"pair_reviews":versions}})),
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources,
            }),
            plan,
        })
        .await
        .unwrap();
}

async fn revise(
    storage: &StorageClient,
    anchor: &RecordId,
    copy: &RecordId,
    answer: Option<Answer>,
    id: &str,
) {
    let pair = EntityPair::new(anchor.clone(), copy.clone()).unwrap();
    let mut review = identity_review::stored(storage, SPACE, &pair)
        .await
        .unwrap()
        .unwrap();
    review.receipt = id.to_owned();
    for vote in &mut review.votes {
        vote.answer = answer;
        vote.reasoning = format!("Second comparison: {answer:?}");
    }
    let mut plan = CanonicalPlan::default();
    plan.identity_reviews.push(identity_review::PairWrite {
        pair,
        grant: identity_review::grant(storage, SPACE)
            .await
            .unwrap()
            .unwrap(),
        review,
    });
    Box::pin(commit_reviews(
        &CanonicalRepository::new(storage.clone()),
        id.to_owned(),
        plan,
        Vec::new(),
    ))
    .await;
}

async fn original_evidence(
    storage: &StorageClient,
    text: &str,
) -> (EvidenceSpan, HistoricalOriginalDocument) {
    use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
    use elephant_types::records::{Doc, DocRevision};
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Doc),
        SPACE.into(),
        "identity-fixture".into(),
    );
    base.security.policy_id = "default".into();
    base.subjects_state = SubjectsState::Complete;
    let doc = elephant_storage::DocRepository::new(storage.clone())
        .create(Doc {
            base: base.clone(),
            title: "Independent assertion evidence".into(),
            text: text.into(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![],
            rendition_key: format!("identity-assertion-fixture-{}", base.id),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
    base.id = RecordId::new_v4(TableName::DocRevision);
    let hash = format!("{:x}", Sha256::digest(text.as_bytes()));
    let revision = elephant_storage::DocRevisionRepository::new(storage.clone())
        .create(DocRevision {
            base,
            doc: Link::new(doc.base.id.clone()),
            text: text.into(),
            text_hash: hash.clone(),
            renderer: RendererMetadata {
                name: "identity-fixture".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: chrono::Utc::now(),
        })
        .await
        .unwrap();
    let span = EvidenceSpan {
        revision: Link::new(revision.base.id.clone()),
        node: None,
        start: 0,
        end: u32::try_from(text.len()).unwrap(),
        quote_hash: hash,
    };
    (
        span,
        HistoricalOriginalDocument {
            original_document: serde_json::to_value(&doc).unwrap(),
            document: doc,
            revision,
            nodes: vec![],
            selection: None,
            retained: vec![],
        },
    )
}

fn make_assertion(
    space_id: &str,
    subject_id: &RecordId,
    object_id: &RecordId,
    evidence: EvidenceSpan,
) -> Assertion {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Assertion),
        space_id.to_string(),
        "test".to_string(),
    );
    base.security.policy_id = "default".into();
    base.provenance = Provenance::default();
    base.subjects = vec![Link::new(subject_id.clone())];
    base.subjects_state = SubjectsState::Complete;
    Assertion {
        base,
        subject_text: "Jordan".to_string(),
        predicate_raw: "is parent of".to_string(),
        predicate_id: Some("is parent of".to_string()),
        object_text: Some("Alex".to_string()),
        object_literal: None,
        evidence,
        source_event_time: None,
        observed_at: chrono::Utc::now(),
        asserted_at: chrono::Utc::now(),
        assertion_key: format!("{subject_id}:is_parent_of:{object_id}"),
        resolution_status: ResolutionStatus::Resolved,
        resolution_method: Some("test".to_string()),
        resolution_confidence: Some(0.95),
        retry_state: elephant_types::records::AssertionRetryState::default(),
        subject_entity: Some(Link::new(subject_id.clone())),
        object_entity: None,
        confidence: 0.95,
        subject_entity_type: Some("person".to_string()),
        object_entity_type: None,
        significance: Some("high".to_string()),
        temporal_scope: None,
        currentness: None,
        lifecycle_tier: "active".to_string(),
    }
}

fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn canonical(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| (k, canonical(v)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonical).collect()),
        value => value,
    }
}
fn digest<T: serde::Serialize>(value: &T) -> String {
    sha(&serde_json::to_vec(&canonical(serde_json::to_value(value).unwrap())).unwrap())
}
fn jsonl<T: serde::Serialize>(values: impl IntoIterator<Item = T>) -> String {
    let mut hash = Sha256::new();
    for value in values {
        hash.update(serde_json::to_vec(&canonical(serde_json::to_value(value).unwrap())).unwrap());
        hash.update(b"\n");
    }
    hex::encode(hash.finalize())
}

/// Adopt the same historical document, graph, source head, support, manifest,
/// receipt and mapping rows the production transfer path creates. Only the
/// reviewer votes are synthetic. The anchor has a separate snapshot proof.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn published_fixture<const LINKS: usize>(
    storage: &StorageClient,
) -> elephant_storage::StorageResult<(RecordId, Vec<(RecordId, RecordId)>)> {
    elephant_migrations::apply_schema(storage).await.unwrap();
    household_space(storage).await;
    let config = SpaceConfigRepository::new(storage.clone());
    let old = config.get_by_space_id(SPACE).await.unwrap().unwrap();
    let mut next = old.clone();
    next.processing=Some(serde_json::from_value(serde_json::json!({
                "generation":1,"index_generation":0,"policy_id":"fixture-policy",
                "connections":{"acct":{"id":"acct","provider":"openai","account_id":"test","endpoint":"https://example.test/v1","credential_ref":"test","credential_generation":1,"revoked":false}},
                "profiles":{"model":{"id":"model","connection_id":"acct","model":"gpt-4o","model_version":"fixture","dimensions":null,"preprocessing":"text-v1"}},
                "bindings":{"identity_disambiguation":{"id":"review","profile_id":"model","revoked":false}},
                "active_embedding_profile_id":null,"pending_reindex":null
            })).unwrap());
    config.replace_authorized(&old, next).await.unwrap();

    let repo = EntityRepository::new(storage.clone());
    let mut row = person("Jordan Example");
    row.summary = Some("Parent of Alex at Elm school".into());
    row.aliases.push("J. Example".into());
    let household = repo.create(row).await?;
    let anchor = household.base.id.clone();
    repo.create(person("Freya Example")).await.unwrap();

    let snapshot = snapshot_graph_row(CanonicalRecord::Entity(Box::new(household)), SPACE)?;
    let anchor_group = HistoricalSnapshotGraphGroup::from_rows(BTreeMap::from([(
        anchor.clone(),
        snapshot.original_row_sha256.clone(),
    )]))?;
    let mut copies = Vec::new();
    let mut groups = Vec::new();
    let mut originals = Vec::new();
    for n in 0..LINKS {
        let copy = repo.create(person("Jordan")).await?;
        let (span, original) =
            original_evidence(storage, "Jordan Example is Alex's parent at Elm school.").await;
        let claim = AssertionRepository::new(storage.clone())
            .create(make_assertion(SPACE, &copy.base.id, &anchor, span))
            .await?;
        copies.push((copy.base.id.clone(), claim.base.id.clone()));
        let external_source_id = format!("fixture-{n:04}");
        let doc = &original.document;
        let raw = &original.original_document;
        let declaration = HistoricalDocumentInput {
            legacy_doc_id: doc.base.id.clone(),
            external_source_id: external_source_id.clone(),
            original_row_sha256: digest(raw),
            doc_content_sha256: original_document_content_sha256(doc)?,
            original_text_sha256: sha(doc.text.as_bytes()),
            original_text_utf8_bytes: doc.text.len(),
            title_sha256: sha(doc.title.as_bytes()),
            security_sha256: digest(&raw["security"]),
            provenance_sha256: digest(&raw["provenance"]),
            accepted_request_fingerprint: None,
            accepted_revision: None,
        };
        groups.push(HistoricalSourceGroup {
            external_source_id: external_source_id.clone(),
            document_mapping_sha256: document_mapping_sha256(std::iter::once((
                &declaration.legacy_doc_id,
                declaration.original_row_sha256.as_str(),
            )))?,
            documents: vec![declaration],
        });
        originals.push((
            external_source_id,
            HistoricalGroupRows {
                documents: vec![original],
                original_sources: vec![],
                graph: vec![
                    CanonicalRecord::Entity(Box::new(copy)),
                    CanonicalRecord::Assertion(Box::new(claim)),
                ],
            },
        ));
    }
    let input=HistoricalAdoptionInput{
        source_space_id:SPACE.into(),space_id:SPACE.into(),snapshot_sha256:"b".repeat(64),
        idmap_sha256:"c".repeat(64),plan_id:"d".repeat(64),
        documents_sha256:jsonl(groups.iter().flat_map(|group|group.documents.iter())),
        groups_sha256:jsonl(groups.iter().map(|group|json!({"external_source_id":group.external_source_id,"documents":group.documents.len(),"document_mapping_sha256":group.document_mapping_sha256}))),
        groups,snapshot_groups:vec![anchor_group],quote_conversion:None,
    };
    let authority = HistoricalAdoptionRepository::new(storage.clone()).prepare_authority(input)?;
    for (external, rows) in originals {
        Box::pin(authority.adopt_group(&external, rows)).await?;
    }
    Box::pin(authority.adopt_snapshot_graph(vec![snapshot])).await?;
    Ok((anchor, copies))
}
