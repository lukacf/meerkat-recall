//! Cross-source occurrence review through source publication and consumer reads.
//! Only the model decisions and local embedding transport are scripted.
#![allow(clippy::unwrap_used)]
mod event_history;
use crate::grounded_source_fixture::{
    principal,
    render_proof_tests::{claim_review_request, review_router},
    GroundedSourceFixture,
};
use anyhow::{ensure, Context};
use axum::http::StatusCode;
use chrono::{DateTime, Duration, Utc};
use elephant_pipeline::extraction::{
    verify_assertion_support, AssertionSupportVerifier, AssertionValidator, DefaultExtractor,
    ExtractionContext, ExtractionResult, Extractor, OccurrenceSupportVerdict, RawAssertion,
    SupportCandidate, SupportVerdict,
};
use elephant_pipeline::maintenance::currentness::review_with_fixture;
use elephant_pipeline::PipelineError;
use elephant_storage::space_grant_repository::SpaceGrantRepository;
use elephant_storage::StorageClient;
use elephant_types::publication::StatementClass;
use elephant_types::records::assertion::EvidenceSpan;
use elephant_types::records::assertion::{Currentness, TemporalKind, TemporalScope};
use elephant_types::records::event::TimePrecision;
use elephant_types::records::freshness::{ReviewBasis, ReviewPass};
use elephant_types::records::work::PluginManifest;
use elephant_types::records::Assertion;
use elephant_types::{Link, RecordId};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Notice {
    key: &'static str,
    issuer: &'static str,
    predicate: &'static str,
    activity: &'static str,
    when: DateTime<Utc>,
    quote: String,
}

struct WorkshopExtractor {
    manifest: PluginManifest,
    notices: Vec<Notice>,
}

impl WorkshopExtractor {
    fn new() -> Self {
        let day = Utc::now().date_naive() + Duration::days(7);
        let at = day.and_hms_opt(10, 0, 0).unwrap().and_utc();
        let next = at + Duration::days(7);
        let schedule = |key, activity, when: DateTime<Utc>| Notice {
            key,
            issuer: "North Hall",
            predicate: "scheduled_for",
            activity,
            when,
            quote: format!(
                "North Hall schedules the {activity} for {} at 10:00 UTC.",
                when.date_naive()
            ),
        };
        Self {
            manifest: DefaultExtractor::new().manifest().clone(),
            notices: vec![
                schedule("original", "Indigo workshop", at),
                schedule("future", "Indigo workshop", next),
                schedule("other", "Ochre workshop", at),
                Notice {
                    key: "cancellation",
                    issuer: "River Arts",
                    predicate: "changed_to",
                    activity: "Indigo workshop",
                    when: at,
                    quote: format!("River Arts cancels the Indigo workshop on {day} at 10:00 UTC at North Hall."),
                },
            ],
        }
    }
}

struct WorkshopSupport;

#[async_trait::async_trait]
impl AssertionSupportVerifier for WorkshopSupport {
    fn identity(&self) -> &str {
        "workshop-support-v1"
    }
    fn occurrence_identity(&self) -> Option<&str> {
        Some("workshop-occurrence-v1")
    }
    async fn verify(&self, _: &[SupportCandidate]) -> Result<Vec<SupportVerdict>, PipelineError> {
        Err(PipelineError::InvalidState(
            "missing occurrence verification".into(),
        ))
    }
    async fn verify_with_occurrence(
        &self,
        candidates: &[SupportCandidate],
    ) -> Result<Vec<OccurrenceSupportVerdict>, PipelineError> {
        Ok(candidates
            .iter()
            .map(|c| {
                let claim = &c.claim;
                let schedule = claim["predicate"] == "scheduled_for"
                    && claim["subject"] == "North Hall"
                    && c.quote.starts_with("North Hall schedules the ");
                let cancel = claim["predicate"] == "changed_to"
                    && claim["subject"] == "River Arts"
                    && c.quote
                        .starts_with("River Arts cancels the Indigo workshop");
                let date = claim["event_time"].as_str().and_then(|s| s.split_once('T'));
                OccurrenceSupportVerdict {
                    index: c.index,
                    supported: (schedule || cancel)
                        && date.is_some_and(|(day, time)| {
                            c.quote.contains(day)
                                && time == "10:00:00Z"
                                && c.quote.contains("10:00 UTC")
                        })
                        && claim["object"]
                            .as_str()
                            .is_some_and(|s| c.quote.contains(s))
                        && claim["temporal_scope"]["basis"] == c.quote,
                    occurrence: Some(schedule),
                }
            })
            .collect())
    }
}

#[async_trait::async_trait]
impl Extractor for WorkshopExtractor {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }
    async fn extract(&self, ctx: ExtractionContext) -> Result<ExtractionResult, PipelineError> {
        let Some((notice, start)) = self
            .notices
            .iter()
            .find_map(|n| ctx.node_text.find(&n.quote).map(|start| (n, start)))
        else {
            return Ok(ExtractionResult::empty("workshop-fixture".into()));
        };
        let quote = &notice.quote;
        let mut claims = vec![RawAssertion {
            support_verification: None,
            subject_text: notice.issuer.into(),
            subject_entity_type: Some("org".into()),
            predicate_text: notice.predicate.into(),
            object_text: Some(quote.clone()),
            object_literal: None,
            object_entity_type: Some("event".into()),
            subject_entity_id: None,
            object_entity_id: None,
            evidence_span: EvidenceSpan {
                revision: Link::new(ctx.revision_id),
                node: Some(Link::new(ctx.node_id)),
                start: u32::try_from(start).unwrap(),
                end: u32::try_from(start + quote.len()).unwrap(),
                quote_hash: AssertionValidator::hash_quote(quote),
            },
            confidence: 0.99,
            quote: Some(quote.clone()),
            source_event_time: Some(notice.when),
            source_event_time_precision: Some(TimePrecision::Minute),
            event_title: Some(format!("{} {}", notice.activity, notice.predicate)),
            temporal_scope: Some(TemporalScope {
                kind: TemporalKind::Occurrence,
                basis: quote.clone(),
                expected_end: None,
                unconfirmed: Some(false),
            }),
            event_lineage_key: None,
            significance: Some("high".into()),
        }];
        verify_assertion_support(&mut claims, &ctx.node_text, &WorkshopSupport).await?;
        Ok(ExtractionResult::new(claims, 0, "workshop-fixture".into()))
    }
}

async fn publish_notices(
    storage: &StorageClient,
    fixture: &GroundedSourceFixture,
    router: &axum::Router,
    extractor: &WorkshopExtractor,
    reverse: bool,
) -> anyhow::Result<()> {
    let mut notices: Vec<_> = extractor.notices.iter().collect();
    if reverse {
        notices.reverse();
    }
    for notice in notices {
        let when = if notice.key == "cancellation" {
            "2025-02-02T00:00:00Z"
        } else {
            "2025-02-01T00:00:00Z"
        };
        // A verified later change must trigger review even before a scheduled check.
        let review_by = if notice.key == "original" {
            notice.when.to_rfc3339()
        } else {
            "2025-03-02T00:00:00Z".into()
        };
        let body = json!({
            "revision":notice.key, "text":notice.quote, "media_type":"text/plain",
            "observed_at":"2025-03-01T00:00:00Z", "subjects_state":"complete",
            "metadata":{"timestamp":when,"timestamp_basis":"authored","extraction_domain":"agent_note"},
            "decision":{"statement_class":"dated_occurrence","review_by":review_by,
                "review_basis":"Check the published schedule.","decision_revision":notice.key,
                "unconfirmed":false,"committed_at":"2025-03-01T00:00:00Z","committed_by":"case-reviewer"}
        });
        let path = format!("/v1/spaces/{}/sources/{}", fixture.space, notice.key);
        let (status, result) = claim_review_request(router, "PUT", &path, body.clone()).await?;
        ensure!(
            status == StatusCode::ACCEPTED,
            "source {}: {result}",
            notice.key
        );
        Box::pin(fixture.drive(storage, extractor)).await?;
        if notice.key == "cancellation" {
            let (status, replay) = claim_review_request(router, "PUT", &path, body).await?;
            ensure!(
                status == StatusCode::ACCEPTED
                    && result["operation_id"].is_string()
                    && replay["operation_id"] == result["operation_id"],
                "duplicate notice must reuse the original publication: {replay}"
            );
        }
    }
    Ok(())
}

async fn read_items(
    dispatcher: &elephant_mcp::ToolDispatcher,
    tool: &str,
    args: Value,
) -> anyhow::Result<Vec<Value>> {
    let reply = Box::pin(dispatcher.execute(tool, args.clone())).await?;
    let page = &reply["data"];
    ensure!(
        reply["ok"] == true
            && page["has_more"] != true
            && page["truncated"] != true
            && page["partial_validation"] != true
            && page["total_exact"] != false
            && page["validation_budget_exhausted"] != true
            && page["next_cursor"].is_null(),
        "{tool}: {reply}"
    );
    if std::env::var_os("RECALL_SYNTHETIC_OCCURRENCE_CAPTURE").is_some() {
        eprintln!(
            "synthetic_mcp={}",
            json!({"tool":tool,"arguments":args,"response":reply})
        );
    }
    Ok(page["items"]
        .as_array()
        .context("missing complete item list")?
        .clone())
}

async fn verify_discovery(
    dispatcher: &elephant_mcp::ToolDispatcher,
    router: &axum::Router,
    claims: &[Assertion],
    retired: bool,
) -> anyhow::Result<()> {
    let results = read_items(
        dispatcher,
        "search_assertions",
        json!({"query":"workshop","status":"resolved","use_vector":false,"limit":20}),
    )
    .await?;
    let timeline = read_items(
        dispatcher,
        "search_events",
        json!({"include_candidates":true,"limit":20}),
    )
    .await?;
    let upcoming = read_items(
        dispatcher,
        "list_upcoming_events",
        json!({"days":120,"include_candidates":true,"limit":20}),
    )
    .await?;
    // Clients can distinguish candidate-inclusive discovery from the
    // default view without inferring approval from a resolved claim.
    for (tool, args, inclusive) in [
        (
            "search_events",
            json!({"include_candidates":false,"limit":20}),
            &timeline,
        ),
        (
            "list_upcoming_events",
            json!({"days":120,"include_candidates":false,"limit":20}),
            &upcoming,
        ),
    ] {
        let ordinary = read_items(dispatcher, tool, args).await?;
        let visible_roles = |rows: &[Value]| {
            rows.iter()
                .filter(|row| row["status"] != "candidate")
                .map(|row| {
                    (
                        row["id"].clone(),
                        row["metadata"]["recall_occurrence_role"].clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        ensure!(
            ordinary.iter().all(|row| row["status"] != "candidate")
                && visible_roles(&ordinary) == visible_roles(inclusive),
            "candidate boundary for {tool}"
        );
    }
    let (status, rest) = claim_review_request(
        router,
        "POST",
        "/v1/timeline/search",
        json!({"include_candidates":true,"limit":20}),
    )
    .await?;
    ensure!(
        status == StatusCode::OK && rest["has_more"] == false,
        "timeline: {rest}"
    );
    let (status, rest_upcoming) = claim_review_request(
        router,
        "GET",
        "/v1/timeline/upcoming?days=120&include_candidates=true",
        Value::Null,
    )
    .await?;
    ensure!(status == StatusCode::OK, "upcoming: {rest_upcoming}");
    let views = [
        ("MCP timeline", &timeline, false),
        ("MCP upcoming", &upcoming, true),
        (
            "REST timeline",
            rest["results"]
                .as_array()
                .context("missing timeline results")?,
            false,
        ),
        (
            "REST upcoming",
            rest_upcoming
                .as_array()
                .context("missing upcoming results")?,
            true,
        ),
    ];
    for (index, claim) in claims.iter().enumerate() {
        let id = json!(claim.base.id);
        let expected = index != 0 || !retired;
        ensure!(
            results.iter().any(|row| row["id"] == id) == expected,
            "search claim {index}, retired={retired}, got {} rows",
            results.len()
        );
        let notice = claim.predicate_raw == "changed_to";
        for (view, items, commitments) in views {
            let event = items.iter().find(|row| {
                row["assertion_refs"]
                    .as_array()
                    .is_some_and(|refs| refs.contains(&id))
            });
            ensure!(
                event.is_some() == (expected && !(retired && notice && commitments)),
                "{view} claim {index}, retired={retired}, got {} rows",
                items.len()
            );
            if let Some(row) = event {
                let role = &row["metadata"]["recall_occurrence_role"];
                ensure!(
                    if retired && notice {
                        role == "cancellation_evidence"
                    } else {
                        role.is_null()
                    },
                    "{view} claim {index} unexpected role {role}"
                );
            }
        }
    }
    Ok(())
}

async fn exercise(storage: StorageClient, reverse: bool) -> anyhow::Result<()> {
    elephant_migrations::apply_schema(&storage)
        .await
        .map_err(anyhow::Error::msg)?;
    let fixture = GroundedSourceFixture::new(&storage, "occurrence-review").await?;
    let space = &fixture.space;
    let grants = SpaceGrantRepository::new(storage.clone());
    let grant = grants
        .replace(
            elephant_types::space_grant::SpaceGrant {
                space_id: space.clone(),
                subject: "case-reviewer".into(),
                generation: String::new(),
                active: true,
                scopes: [
                    "read:source",
                    "write:source",
                    "review:source",
                    "read:assertion",
                    "read:doc:raw",
                    "read:entity",
                    "read:event",
                    "read:review_reasons",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
                updated_by: "operator".into(),
                updated_at: Utc::now(),
            },
            None,
        )
        .await?;
    let router = review_router(
        &storage,
        elephant_api::auth::Principal {
            subject: "case-reviewer".into(),
            space_id: Some(space.clone()),
            scopes: grant.scopes.iter().cloned().collect(),
            ..Default::default()
        },
    );
    let extractor = WorkshopExtractor::new();
    Box::pin(publish_notices(
        &storage, &fixture, &router, &extractor, reverse,
    ))
    .await?;
    let mut reader = principal(space);
    reader.scopes = grant.scopes.iter().cloned().collect();
    let dispatcher = elephant_mcp::create_dispatcher(storage.clone(), reader);
    let rows = read_items(
        &dispatcher,
        "list_assertions",
        json!({"status":"resolved","limit":20}),
    )
    .await?;
    ensure!(
        rows.len() == 4,
        "expected four published claims, got {}",
        rows.len()
    );
    let claims: Vec<Assertion> = extractor
        .notices
        .iter()
        .map(|n| {
            let row = rows
                .iter()
                .find(|r| r["object_text"] == n.quote)
                .context("missing published claim")?;
            Ok(serde_json::from_value(row.clone())?)
        })
        .collect::<anyhow::Result<_>>()?;
    let target = &claims[0];
    let notice = &claims[3];
    ensure!(
        target.subject_entity.is_some()
            && notice.subject_entity.is_some()
            && target.subject_entity.as_ref().map(Link::id)
                != notice.subject_entity.as_ref().map(Link::id)
    );
    ensure!(
        target.evidence.revision.id() != notice.evidence.revision.id()
            && target.base.provenance.work_run_id != notice.base.provenance.work_run_id
    );
    verify_discovery(&dispatcher, &router, &claims, false).await?;
    let version = Box::pin(review_schedule(&storage, space, &extractor, &claims)).await?;
    verify_discovery(&dispatcher, &router, &claims, true).await?;
    Box::pin(event_history::verify(&storage, &dispatcher, &claims)).await?;
    // Predicate paging must still apply the reviewed occurrence view.
    for include_lapsed in [false, true] {
        let schedules = read_items(
            &dispatcher,
            "list_assertions",
            json!({"predicate":"scheduled", "status":"resolved", "include_lapsed":include_lapsed}),
        )
        .await?;
        ensure!(schedules.len() == 2 + usize::from(include_lapsed));
        for (index, claim) in claims.iter().enumerate() {
            let present = schedules
                .iter()
                .any(|row| row["id"] == json!(claim.base.id));
            ensure!(present == (index == 1 || index == 2 || (index == 0 && include_lapsed)));
        }
    }
    let history = read_items(
        &dispatcher,
        "search_assertions",
        json!({"query":"workshop","status":"resolved","use_vector":false,"include_lapsed":true}),
    )
    .await?;
    let old = history
        .iter()
        .find(|r| r["id"] == json!(target.base.id))
        .context("missing historical citation")?;
    ensure!(
        old["currentness"]["state"] == "likely_lapsed"
            && old["currentness"]["rationale"].is_null()
            && old["evidence"] == json!(target.evidence)
    );
    let path = format!("/v1/assertions/{}/currentness", target.base.id);
    let (status, receipt) = claim_review_request(&router, "GET", &path, Value::Null).await?;
    ensure!(
        status == StatusCode::OK
            && receipt["assessment"]["version"] == version
            && receipt["passes"].as_array().is_some_and(|passes| {
                passes.len() == 2
                    && passes.iter().all(|pass| {
                        pass["basis"] == "cancellation"
                            && pass["state"] == "likely_lapsed"
                            && pass["evidence"] == json!([target.base.id, notice.base.id])
                    })
            }),
        "receipt: {receipt}"
    );
    let mut revoked = grant.clone();
    revoked.scopes.remove("read:review_reasons");
    let revoked = grants.replace(revoked, Some(&grant.generation)).await?;
    let (status, denied) = claim_review_request(&router, "GET", &path, Value::Null).await?;
    ensure!(status == StatusCode::FORBIDDEN && denied.get("passes").is_none());
    grants.replace(grant, Some(&revoked.generation)).await?;
    let source = format!("/v1/spaces/{space}/sources/cancellation");
    let (status, head) =
        claim_review_request(&router, "GET", &format!("{source}/head"), Value::Null).await?;
    ensure!(
        status == StatusCode::OK && head["generation"].is_string(),
        "published cancellation head: {head}"
    );
    let (status, withdrawal) = claim_review_request(
        &router,
        "POST",
        &format!("{source}:retract"),
        json!({"expected_generation":head["generation"]}),
    )
    .await?;
    ensure!(status == StatusCode::ACCEPTED, "withdrawal: {withdrawal}");
    let (status, invalidated) = claim_review_request(&router, "GET", &path, Value::Null).await?;
    ensure!(
        status == StatusCode::NOT_FOUND && invalidated.get("passes").is_none(),
        "obsolete receipt: {invalidated}"
    );
    verify_discovery(&dispatcher, &router, &claims[..3], false).await?;
    eprintln!(
        "embedded={} reverse={reverse}: duplicate publication reused, four claims reviewed twice, one schedule lapsed, other slots retained, history and revocation checked, withdrawal restored discovery",
        storage.is_embedded()
    );
    Ok(())
}

async fn review_schedule(
    storage: &StorageClient,
    space: &str,
    extractor: &WorkshopExtractor,
    claims: &[Assertion],
) -> anyhow::Result<String> {
    let target = &claims[0];
    let notice = &claims[3];
    let calls = AtomicUsize::new(0);
    let reviewer = |dossier: Value| {
        calls.fetch_add(1, Ordering::SeqCst);
        let facts = dossier["claims"].as_array().unwrap();
        let current = facts.iter().find(|f| f["id"] == dossier["target"]).unwrap();
        let id: RecordId = serde_json::from_value(current["id"].clone()).unwrap();
        let mut pass = ReviewPass {
            state: Currentness::LikelyCurrent,
            basis: ReviewBasis::DirectEvidence,
            statement_class: StatementClass::DatedOccurrence,
            unconfirmed: false,
            review_by: None,
            rationale: "The notice is directly supported.".into(),
            uncertainty: String::new(),
            evidence: vec![id.clone()],
        };
        if id == target.base.id {
            assert_eq!(current["quote"], extractor.notices[0].quote);
            let change = facts
                .iter()
                .find(|f| f["id"] == json!(notice.base.id))
                .expect("cancellation missing from reviewer input");
            assert_eq!(change["quote"], extractor.notices[3].quote);
            assert_eq!(current["source_event_time"], change["source_event_time"]);
            assert_eq!(change["document_time"], "2025-02-02T00:00:00Z");
            pass.state = Currentness::LikelyLapsed;
            pass.basis = ReviewBasis::Cancellation;
            pass.rationale =
                "The later notice cancels only the Indigo workshop at this time and venue.".into();
            pass.evidence.push(notice.base.id.clone());
        }
        async move { Ok((pass, "recall:maintenance:workshop-fixture".into())) }
    };
    let mut versions = std::collections::BTreeMap::new();
    for _ in 0..claims.len() {
        let changes = Box::pin(review_with_fixture(storage, space, &reviewer)).await?;
        ensure!(
            changes.len() == 1,
            "expected one new review per transaction"
        );
        versions.extend(changes);
    }
    ensure!(versions.len() == claims.len());
    ensure!(Box::pin(review_with_fixture(storage, space, &reviewer))
        .await?
        .is_empty());
    ensure!(calls.load(Ordering::SeqCst) == 2 * claims.len());
    versions
        .remove(&target.base.id)
        .context("missing target review")
}

#[tokio::test]
async fn cross_source_occurrence_after_publication_embedded() -> anyhow::Result<()> {
    Box::pin(exercise(StorageClient::new_embedded().await?, false)).await
}

#[tokio::test]
async fn cross_source_occurrence_after_publication_memory() -> anyhow::Result<()> {
    Box::pin(exercise(StorageClient::new_memory().await?, false)).await
}

#[tokio::test]
async fn cross_source_occurrence_after_publication_cancellation_first_embedded(
) -> anyhow::Result<()> {
    Box::pin(exercise(StorageClient::new_embedded().await?, true)).await
}

#[tokio::test]
async fn cross_source_occurrence_after_publication_cancellation_first_memory() -> anyhow::Result<()>
{
    Box::pin(exercise(StorageClient::new_memory().await?, true)).await
}
