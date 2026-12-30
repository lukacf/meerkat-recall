//! Native end-to-end extraction conformance through a scripted loopback
//! provider: a five-claim proposal over one quoted sentence and the
//! verifier's mixed verdicts, run through the real stages.
//!
//! The provider is `tests/recall_preview_semantics/provider_script.rs`. The
//! extractor, the support verifier, provider binding, credentials, HTTP,
//! parsing, receipts, usage, staging, validation, promotion and publication
//! are the production code. The answers are fixed test input and say nothing
//! about model quality.
//!
//! The opt-in extraction settings are process environment variables, read
//! by the production code where it freezes them. No test of this module
//! changes the environment of the process it is started in: every test
//! runs its case in a child process of its own ([`isolated`]), and only
//! there are the settings applied and switched ([`Settings`]). A test of
//! another module that runs in the same process at the same time, as the
//! threads of a `cargo test` run do, therefore always reads the settings
//! the process was started with.
#![expect(
    clippy::significant_drop_tightening,
    reason = "Each scenario keeps its attempt and fixture alive through its assertions"
)]
use super::governed_extraction_repair_tests::{operation, GovernedExtractor, StageAttempt};
use super::grounded_stage_tests::Fixture;
use super::*;
use elephant_pipeline::extraction::{AssertionValidator, ExtractionBudget};
use elephant_storage::provider_usage_repository::ProviderUsageRepository;
use elephant_types::publication::OperationState;
use elephant_types::records::work::WorkArtifact;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "../../../../tests/recall_preview_semantics/provider_script.rs"]
mod provider_script;
use provider_script::{Reply, Role, ScriptedProvider};

/// The process settings these tests manage: the four opt-in settings of the
/// extraction change, all off by default, and the size from which a text is
/// extracted with the direct prompt.
const GATES: [&str; 5] = [
    "PIPELINE_SUPPORT_EVIDENCE_CONTEXT",
    "PIPELINE_UNSUPPORTED_CLAIMS",
    "EVENT_PROJECTION_REQUIRE_EVIDENCE",
    "PIPELINE_SOURCE_LOCAL_TIMEZONE",
    DIRECT_THRESHOLD,
];
const DIRECT_THRESHOLD: &str = "PIPELINE_AGENTIC_DIRECT_EXTRACTION_THRESHOLD_TOKENS";
/// The opt-in set: document evidence context, dropping, the occurrence rule
/// and a declared zone.
const OPT_IN: [(&str, &str); 4] = [
    ("PIPELINE_SUPPORT_EVIDENCE_CONTEXT", "document"),
    ("PIPELINE_UNSUPPORTED_CLAIMS", "drop"),
    ("EVENT_PROJECTION_REQUIRE_EVIDENCE", "1"),
    ("PIPELINE_SOURCE_LOCAL_TIMEZONE", "Europe/Stockholm"),
];
/// Every setting unset: the behaviour of main.
const GATES_OFF: [(&str, &str); 0] = [];

/// Names the case a child process runs; set only for that child.
const CASE_ENV: &str = "RECALL_GAUGE_CASE";

/// Run the case `name` in a child process of its own: this test binary
/// again, restricted to [`gauge_case_in_child_process`], with the case
/// named in [`CASE_ENV`] and none of the managed settings inherited. The
/// calling process changes nothing of its own environment.
///
/// # Panics
/// With the child's output when the case fails there, so that a test
/// expecting a panic message finds it.
fn isolated(name: &str) {
    assert!(
        CASES.iter().any(|(case, _)| *case == name),
        "gauge case {name} is not registered in CASES"
    );
    assert!(
        std::env::var_os(CASE_ENV).is_none(),
        "a gauge case never starts another case"
    );
    let dispatcher = format!(
        "{}::gauge_case_in_child_process",
        module_path!()
            .split_once("::")
            .expect("module inside the crate")
            .1
    );
    let mut child = std::process::Command::new(std::env::current_exe().expect("this test binary"));
    child
        .args(["--exact", &dispatcher, "--nocapture", "--test-threads", "1"])
        .env(CASE_ENV, name);
    for setting in GATES {
        child.env_remove(setting);
    }
    let output = child.output().expect("gauge case process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "gauge case {name} failed in its own process:\n{stdout}\n{stderr}"
    );
    assert!(
        stdout.contains("test result: ok. 1 passed"),
        "gauge case {name} did not run in its own process:\n{stdout}\n{stderr}"
    );
}

/// The one test a child process runs: the case named in [`CASE_ENV`]. In a
/// process that was not started for a case it does nothing.
#[test]
fn gauge_case_in_child_process() {
    let Ok(name) = std::env::var(CASE_ENV) else {
        return;
    };
    let (_, case) = CASES
        .iter()
        .find(|(case, _)| *case == name)
        .unwrap_or_else(|| panic!("unknown gauge case {name}"));
    case();
}

/// The settings of the case this child process runs.
struct Settings {
    previous: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

impl Settings {
    fn apply(values: &[(&'static str, &str)]) -> Self {
        let previous = GATES
            .iter()
            .map(|name| (*name, std::env::var_os(name)))
            .collect();
        Self::switch(values);
        Self { previous }
    }

    /// Replace the whole setting set, as a restart with other settings does.
    ///
    /// # Panics
    /// Outside the child process of a case: the settings of a process that
    /// other tests share are never changed.
    fn switch(values: &[(&'static str, &str)]) {
        assert!(
            std::env::var_os(CASE_ENV).is_some(),
            "settings are changed only in the child process of a gauge case"
        );
        for name in GATES {
            std::env::remove_var(name);
        }
        for (name, value) in values {
            assert!(GATES.contains(name), "only the opt-in settings are set");
            std::env::set_var(name, value);
        }
    }
}

impl Drop for Settings {
    fn drop(&mut self) {
        for (name, value) in &self.previous {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

/// Run a scenario on the stack the unoptimized agent factory needs.
fn scenario<F, Fut>(test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .name("gauge-conformance".to_owned())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("gauge conformance runtime")
                .block_on(test());
        })
        .expect("gauge conformance thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// A source text, the extractor's proposal over it and the independent
/// verdict on each proposed claim.
#[derive(Debug, Clone)]
struct Gauge {
    text: String,
    proposal: Value,
    decisions: Vec<(usize, bool)>,
}

// Synthetic: two readings the quoted sentence states and three relations it
// does not. Every claim cites the same sentence.
const KILN_TEXT: &str = "Kiln log. During the evening firing, the upper shelf reached 1040 degrees and the lower shelf reached 980 degrees. No glaze test was fired.";
const KILN_QUOTE: &str = "During the evening firing, the upper shelf reached 1040 degrees and the lower shelf reached 980 degrees.";

impl Gauge {
    fn synthetic() -> Self {
        let start = KILN_TEXT.find(KILN_QUOTE).expect("quote in text");
        let claim = |subject: &str,
                     predicate: &str,
                     object: Option<&str>,
                     literal: Option<&str>| {
            json!({
                "subject_text": subject,
                "predicate_text": predicate,
                "object_text": object,
                "object_literal": literal.map(|value| json!({"type": "string", "value": value})),
                "subject_entity_type": if subject == "kiln log" { "record" } else { "equipment" },
                "object_entity_type": object.map(|_| "equipment"),
                "confidence": 1.0,
                "evidence": {"start": start, "end": start + KILN_QUOTE.len(), "quote": KILN_QUOTE},
                "source_event_time": null,
                "source_event_time_precision": null,
                "event_title": null,
                "subject_entity_id": null,
                "object_entity_id": null,
                "temporal_scope": null,
                "significance": null
            })
        };
        Self {
            text: KILN_TEXT.into(),
            proposal: json!({
                "action_disposition_proposals": [],
                "assertions": [
                    claim("upper shelf", "built_by", Some("lower shelf"), None),
                    claim("upper shelf", "reached_during_the_evening_firing", None, Some("1040 degrees")),
                    claim("lower shelf", "heats", Some("upper shelf"), None),
                    claim("lower shelf", "reached_during_the_evening_firing", None, Some("980 degrees")),
                    claim("kiln log", "established_glaze_durability", None, Some("ten years")),
                ]
            }),
            decisions: vec![(0, false), (1, true), (2, false), (3, true), (4, false)],
        }
    }

    /// The synthetic fixture, or the conformance fixture file named by
    /// `RECALL_CONFORMANCE_FIXTURE` (format
    /// `recall-source-support-conformance-v1`), which is never part of this
    /// repository.
    fn load() -> Self {
        let Some(path) = std::env::var_os("RECALL_CONFORMANCE_FIXTURE") else {
            return Self::synthetic();
        };
        let fixture: Value =
            serde_json::from_slice(&std::fs::read(path).expect("conformance fixture file"))
                .expect("conformance fixture JSON");
        assert_eq!(fixture["format"], "recall-source-support-conformance-v1");
        Self {
            text: fixture["source"]["text"]
                .as_str()
                .expect("fixture source text")
                .into(),
            proposal: fixture["extractor"].clone(),
            decisions: fixture["expected_decisions"]
                .as_array()
                .expect("fixture decisions")
                .iter()
                .map(|decision| {
                    (
                        usize::try_from(decision["index"].as_u64().expect("decision index"))
                            .expect("index"),
                        decision["supported"].as_bool().expect("decision"),
                    )
                })
                .collect(),
        }
    }

    fn claims(&self) -> &Vec<Value> {
        self.proposal["assertions"].as_array().expect("proposal")
    }

    fn supported(&self) -> Vec<usize> {
        self.decisions
            .iter()
            .filter_map(|(index, supported)| supported.then_some(*index))
            .collect()
    }

    /// The extractor's proposal reduced to the claims at `indices`.
    fn proposal_of(&self, indices: &[usize]) -> Value {
        json!({
            "action_disposition_proposals": [],
            "assertions": indices.iter().map(|index| self.claims()[*index].clone()).collect::<Vec<_>>()
        })
    }
}

/// A verifier answer for `decisions`; with the occurrence rule on, each
/// decision also says the claim is no occurrence (a reading is not an event).
fn verdicts(decisions: &[(usize, bool)], occurrence_rule: bool) -> Reply {
    if occurrence_rule {
        Reply::occurrence_decisions(
            &decisions
                .iter()
                .map(|(index, supported)| (*index, *supported, false))
                .collect::<Vec<_>>(),
        )
    } else {
        Reply::decisions(decisions)
    }
}

fn occurrence_rule(settings: &[(&str, &str)]) -> bool {
    settings
        .iter()
        .any(|(name, value)| *name == "EVENT_PROJECTION_REQUIRE_EVIDENCE" && *value == "1")
}

const fn names(embedded: bool) -> (&'static str, &'static str) {
    if embedded {
        ("semantics-business", "gpt-spy-b")
    } else {
        ("semantics-household", "claude-spy-a")
    }
}

fn budget() -> ExtractionBudget {
    ExtractionBudget {
        max_tokens: 4_000,
        max_wall_time_secs: 120,
    }
}

struct Run {
    fixture: Fixture,
    provider: ScriptedProvider,
    extractor: GovernedExtractor,
    item: RecordId,
}

async fn start(
    storage: StorageClient,
    embedded: bool,
    gauge: &Gauge,
    extraction: Vec<Reply>,
    support: Vec<Reply>,
) -> Run {
    Box::pin(start_at(
        storage, embedded, gauge, extraction, support, None,
    ))
    .await
}

/// As [`start`], for a source that declares the time of its content.
async fn start_at(
    storage: StorageClient,
    embedded: bool,
    gauge: &Gauge,
    extraction: Vec<Reply>,
    support: Vec<Reply>,
    source_timestamp: Option<chrono::DateTime<Utc>>,
) -> Run {
    let (space, model) = names(embedded);
    let provider = ScriptedProvider::start(extraction, support).await;
    let mut fixture = Box::pin(Fixture::new_on_storage_at(
        storage,
        space,
        &gauge.text,
        Some(&provider.endpoint),
        source_timestamp,
    ))
    .await;
    fixture.config.transient_retry_base_delay_secs = 1;
    fixture.config.transient_retry_max_delay_secs = 1;
    fixture.config.transient_retry_max_attempts = 3;
    let item = Box::pin(fixture.advance_to(EXTRACT_ASSERTIONS_KIND)).await;
    Run {
        fixture,
        provider,
        extractor: GovernedExtractor::new(model, budget()),
        item: item.base.id,
    }
}

async fn memory(embedded: bool) -> StorageClient {
    if embedded {
        StorageClient::new_embedded()
            .await
            .expect("embedded storage")
    } else {
        StorageClient::new_memory().await.expect("native storage")
    }
}

async fn published(fixture: &Fixture) -> Vec<elephant_types::records::Assertion> {
    AssertionRepository::new(fixture.storage.clone())
        .list(fixture.space(), 100, None)
        .await
        .expect("published assertions")
}

fn verdict_records(candidate: &WorkArtifact) -> Vec<Value> {
    candidate
        .data
        .get("_claim_verdicts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

async fn durable(root: &std::path::Path) -> StorageClient {
    StorageClient::new_with_durability(
        elephant_storage::StorageConfig {
            backend: elephant_storage::StorageBackendKind::ElephantDb,
            ..elephant_storage::StorageConfig::default()
        },
        Some(root.join("live.snapshot")),
        Some(root.join("journal")),
    )
    .await
    .expect("durable embedded store")
}

async fn runnable(fixture: &Fixture) -> Vec<WorkItem> {
    WorkItemRepository::new(fixture.storage.clone())
        .find_by_status(fixture.space(), WorkItemStatus::Runnable)
        .await
        .expect("runnable work")
}

async fn entities(fixture: &Fixture) -> usize {
    EntityRepository::new(fixture.storage.clone())
        .list(fixture.space(), 100, None)
        .await
        .expect("entity inventory")
        .len()
}

async fn receipts(fixture: &Fixture, run: &RecordId) -> usize {
    ProviderUsageRepository::new(fixture.storage.clone())
        .for_scope(fixture.space(), &run.to_string())
        .await
        .expect("provider call receipts")
        .len()
}

fn sorted_ids(facts: &[elephant_types::records::Assertion]) -> Vec<String> {
    let mut ids: Vec<_> = facts.iter().map(|fact| fact.base.id.to_string()).collect();
    ids.sort();
    ids
}

/// The evidence span a proposed claim cites, as offsets into the text.
fn span(claim: &Value) -> (usize, usize) {
    let offset = |key: &str| {
        usize::try_from(claim["evidence"][key].as_u64().expect("evidence offset")).expect("offset")
    };
    (offset("start"), offset("end"))
}

/// The reader sees exactly the claims at `indices` of the proposal: each
/// once, with its subject, predicate, literal value, exact quote and offsets,
/// and nothing of any other proposed claim.
fn assert_published(
    gauge: &Gauge,
    indices: &[usize],
    facts: &[elephant_types::records::Assertion],
) {
    assert_eq!(facts.len(), indices.len(), "{facts:?}");
    for index in indices {
        let claim = &gauge.claims()[*index];
        let (start, end) = span(claim);
        let quote = &gauge.text[start..end];
        assert_eq!(claim["evidence"]["quote"], quote, "fixture quote is exact");
        let found: Vec<_> = facts
            .iter()
            .filter(|fact| {
                claim["subject_text"] == fact.subject_text.as_str()
                    && claim["predicate_text"] == fact.predicate_raw.as_str()
                    && Some(&claim["object_literal"]["value"]) == fact.object_literal.as_ref()
            })
            .collect();
        assert_eq!(found.len(), 1, "claim {index} is published exactly once");
        let fact = found[0];
        assert_eq!(usize::try_from(fact.evidence.start).expect("offset"), start);
        assert_eq!(usize::try_from(fact.evidence.end).expect("offset"), end);
        assert_eq!(
            fact.evidence.quote_hash,
            AssertionValidator::hash_quote(quote)
        );
    }
    for (index, claim) in gauge.claims().iter().enumerate() {
        if !indices.contains(&index) {
            assert!(
                !facts
                    .iter()
                    .any(|fact| claim["predicate_text"] == fact.predicate_raw.as_str()),
                "refused claim {index} is not readable"
            );
        }
    }
}

/// The staged verdict records are one per proposed claim, in proposal order,
/// each bound to its original index, claim, span and quote, with the
/// verifier's decision and the same verification identity for a refusal as
/// for an acceptance.
fn assert_verdict_records(gauge: &Gauge, candidate: &WorkArtifact) {
    let records = verdict_records(candidate);
    assert_eq!(records.len(), gauge.claims().len(), "{records:?}");
    for (index, record) in records.iter().enumerate() {
        let claim = &gauge.claims()[index];
        let supported = gauge.decisions[index].1;
        let (start, end) = span(claim);
        assert_eq!(record["contract"], "claim-verdict-v1");
        assert_eq!(record["proposal_index"], index);
        assert_eq!(record["claim"]["subject"], claim["subject_text"]);
        assert_eq!(record["claim"]["predicate"], claim["predicate_text"]);
        assert_eq!(record["claim"]["literal"], claim["object_literal"]);
        assert_eq!(record["evidence_start"], start);
        assert_eq!(record["evidence_end"], end);
        assert_eq!(
            record["quote_sha256"],
            AssertionValidator::hash_quote(&gauge.text[start..end])
        );
        assert_eq!(record["evidence_valid"], true);
        assert_eq!(record["supported"], supported);
        assert_eq!(
            record["disposition"],
            if supported {
                "accepted"
            } else {
                "refused_by_verifier"
            }
        );
        assert!(record["verifier"].is_string());
        assert_eq!(record["verifier"], records[0]["verifier"]);
    }
}

/// Write what the verifier was actually asked to
/// `RECALL_CONFORMANCE_CAPTURE`, for an oracle outside this repository.
fn capture(provider: &ScriptedProvider) {
    let Some(path) = std::env::var_os("RECALL_CONFORMANCE_CAPTURE") else {
        return;
    };
    let calls: Vec<_> = provider
        .calls_of(Role::Support)
        .iter()
        .map(|call| json!({"candidates": call.candidates, "input": call.support_input}))
        .collect();
    std::fs::write(
        path,
        serde_json::to_vec_pretty(&json!({"support_calls": calls})).expect("capture"),
    )
    .expect("capture file");
}

async fn replay_same_operation(fixture: &Fixture) {
    use elephant_storage::source_intake::PreparedSourceIntake;
    let (source, control) = fixture.submitted.clone();
    let prepared = Box::pin(PreparedSourceIntake::prepare(
        &fixture.storage,
        source,
        control,
    ))
    .await
    .expect("replayed source operation");
    let replayed = Box::pin(prepared.accept(&fixture.storage))
        .await
        .expect("replayed acceptance");
    assert_eq!(
        replayed.operation.operation_id,
        fixture.accepted.operation.operation_id
    );
    assert_eq!(replayed.publication, fixture.accepted.publication);
    assert_eq!(replayed.operation.state, OperationState::Completed);
    assert!(!replayed.needs_processing(), "a replay schedules nothing");
}

async fn withdraw(fixture: &Fixture, key: &str) -> elephant_types::publication::OperationReceipt {
    use elephant_storage::source_intake::{retract_authorized_source, IntakeControl};
    let head = elephant_storage::source_publication::SourcePublicationRepository::new(
        fixture.storage.clone(),
    )
    .head(fixture.space(), &fixture.accepted.source.base.id)
    .await
    .expect("source head")
    .expect("accepted head");
    let current = SourceRepository::new(fixture.storage.clone())
        .get_with_deleted(fixture.space(), &fixture.accepted.source.base.id)
        .await
        .expect("source row")
        .expect("current source");
    Box::pin(retract_authorized_source(
        &fixture.storage,
        &current,
        IntakeControl {
            revision_id: None,
            idempotency_key: Some(key.into()),
            expected_generation: Some(head.generation),
            decision: None,
        },
        "gauge-oracle",
    ))
    .await
    .expect("source withdrawal")
}

/// The opt-in mixed case: two of five proposed claims are supported.
async fn mixed_opt_in(restart: bool) {
    let gauge = Gauge::load();
    let kept = gauge.supported();
    let root = tempfile::tempdir().expect("store directory");
    let path = root.path().to_owned();
    let storage = if restart {
        durable(&path).await
    } else {
        memory(false).await
    };
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        storage,
        restart,
        &gauge,
        vec![Reply::Output(gauge.proposal.clone())],
        vec![verdicts(&gauge.decisions, true)],
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "mixed proposal stages: {result:?}");
    assert_eq!(provider.counts(), (1, 1));

    // The verifier was asked about every proposed claim, in proposal order,
    // with the document as context.
    let support = provider.calls_of(Role::Support);
    capture(&provider);
    let candidates = support[0].candidates.as_ref().expect("candidates");
    assert_eq!(candidates.len(), gauge.claims().len());
    for (index, candidate) in candidates.iter().enumerate() {
        assert_eq!(candidate["index"], index);
        let (start, end) = span(&gauge.claims()[index]);
        assert_eq!(candidate["quote"], &gauge.text[start..end]);
    }
    let input = support[0].support_input.as_ref().expect("document input");
    assert!(input["document"]["text"]
        .as_str()
        .is_some_and(|text| text.contains(&gauge.text)));
    assert_eq!(input["document"]["local_timezone"], "Europe/Stockholm");
    // The request is correlated: it carries an id the answer must echo.
    assert_eq!(
        input["request_id"].as_str(),
        support[0].request_id.as_deref()
    );
    assert!(support[0].request_id.is_some());
    assert!(provider_script::names_field(&support[0].body, "request_id"));
    // The occurrence rule is on: the verifier is asked for it.
    assert!(provider_script::contains_text(
        &support[0].body,
        "Also decide occurrence"
    ));
    assert!(provider_script::names_field(&support[0].body, "occurrence"));

    // Staged: the accepted claims only, and all five decisions.
    let candidate = attempt.candidate(&fixture).await;
    assert_eq!(candidate.status, ArtifactStatus::Validated);
    assert_eq!(
        candidate.data["assertions"]
            .as_array()
            .expect("staged")
            .len(),
        kept.len()
    );
    assert_verdict_records(&gauge, &candidate);
    // What was staged is sealed in the run that owns it.
    assert!(attempt
        .run(&fixture)
        .await
        .metrics
        .custom
        .contains_key("extraction_verdict_seals"));
    assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
    assert!(published(&fixture).await.is_empty());

    // Published: exactly the supported claims at their original indices.
    Box::pin(fixture.finish_publication()).await;
    let facts = published(&fixture).await;
    assert_published(&gauge, &kept, &facts);
    let ids = sorted_ids(&facts);
    let run_id = attempt.run_id.clone();
    let call_receipts = receipts(&fixture, &run_id).await;
    assert_eq!(call_receipts, 2, "one extraction and one verification call");
    assert_eq!(operation(&fixture).await.state, OperationState::Completed);

    // Replaying the same source operation returns it and does nothing.
    Box::pin(replay_same_operation(&fixture)).await;
    assert!(runnable(&fixture).await.is_empty());
    assert_eq!(sorted_ids(&published(&fixture).await), ids);
    assert_eq!(provider.counts(), (1, 1));

    // A restart keeps the facts, their ids, the decisions and the receipt
    // count, and replays nothing.
    let fixture = if restart {
        drop(attempt);
        let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
        assert!(fixture.storage.recovery_status().ready);
        let facts = published(&fixture).await;
        assert_published(&gauge, &kept, &facts);
        assert_eq!(sorted_ids(&facts), ids);
        assert_eq!(receipts(&fixture, &run_id).await, call_receipts);
        let staged: Vec<_> = WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&run_id)
            .await
            .expect("staged artifacts")
            .into_iter()
            .filter(|artifact| artifact.artifact_type == KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE)
            .collect();
        assert_eq!(staged.len(), 1);
        assert_verdict_records(&gauge, &staged[0]);
        assert!(runnable(&fixture).await.is_empty());
        assert_eq!(operation(&fixture).await.state, OperationState::Completed);
        assert_eq!(provider.counts(), (1, 1));
        fixture
    } else {
        fixture
    };

    // Withdrawing the source removes both facts and their entities.
    let withdrawn = Box::pin(withdraw(&fixture, "gauge-withdrawal")).await;
    assert_eq!(withdrawn.state, OperationState::Retracted);
    assert!(published(&fixture).await.is_empty());
    assert_eq!(entities(&fixture).await, 0);
    assert!(runnable(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (1, 1));
    assert_eq!(provider.remaining(), (0, 0));
}

#[test]
fn mixed_gauge_publishes_exactly_the_two_supported_claims_and_keeps_them_across_replay_restart_and_withdrawal(
) {
    isolated("mixed_gauge_publishes_exactly_the_two_supported_claims_and_keeps_them_across_replay_restart_and_withdrawal");
}

fn case_mixed_gauge_publishes_exactly_the_two_supported_claims_and_keeps_them_across_replay_restart_and_withdrawal(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(mixed_opt_in(true)));
}

#[test]
fn mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store() {
    isolated("mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store");
}

fn case_mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(mixed_opt_in(false)));
}

/// Main's behaviour, every setting off: one unsupported claim rejects the
/// whole proposal, the extractor is asked once more, and the verifier sees
/// the bare candidate list and is not asked about occurrences.
#[test]
fn mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main() {
    isolated("mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main");
}

fn case_mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        let kept = gauge.supported();
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![
                Reply::Output(gauge.proposal.clone()),
                Reply::Output(gauge.proposal_of(&kept)),
            ],
            vec![
                verdicts(&gauge.decisions, false),
                verdicts(&[(0, true), (1, true)], false),
            ],
        ))
        .await;
        let first = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(first.execute(&fixture, &extractor)).await;
        assert_eq!(
            classify_failure(result.as_ref().expect_err("whole proposal rejected")),
            FailureClass::Transient
        );
        let rejected = first.candidate(&fixture).await;
        assert_eq!(rejected.status, ArtifactStatus::Rejected);
        assert_eq!(
            rejected.data["assertions"].as_array().expect("whole").len(),
            gauge.claims().len(),
            "nothing is dropped from the proposal"
        );
        assert!(
            verdict_records(&rejected).is_empty(),
            "every setting off: the staged artifact has main's shape"
        );
        assert!(
            !first
                .run(&fixture)
                .await
                .metrics
                .custom
                .contains_key("extraction_verdict_seals"),
            "every setting off: no seal, validation as on main"
        );
        let support = provider.calls_of(Role::Support);
        assert!(
            support[0].support_input.is_none(),
            "quote-only: the bare candidate list"
        );
        assert!(support[0].request_id.is_none());
        assert!(
            !provider_script::names_field(&support[0].body, "request_id"),
            "every setting off: no request id in the request, prompt or schema"
        );
        assert!(!provider_script::contains_text(
            &support[0].body,
            "Also decide occurrence"
        ));
        assert!(!provider_script::names_field(
            &support[0].body,
            "occurrence"
        ));
        assert!(!provider_script::contains_text(
            &support[0].body,
            "Europe/Stockholm"
        ));
        assert!(support[0]
            .candidates
            .as_ref()
            .expect("candidates")
            .iter()
            .all(|candidate| candidate.get("event_time_reading").is_none()));
        assert_eq!(
            Box::pin(first.settle(&fixture, result)).await,
            Err(FailureClass::Transient)
        );
        assert!(published(&fixture).await.is_empty());

        let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(second.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "repaired proposal stages: {result:?}");
        assert_eq!(
            second.candidate(&fixture).await.status,
            ArtifactStatus::Validated
        );
        assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));
        Box::pin(fixture.finish_publication()).await;
        assert_published(&gauge, &kept, &published(&fixture).await);
        assert_eq!(provider.counts(), (2, 2));
        assert_eq!(provider.remaining(), (0, 0));
    });
}

// A replacement revision that no longer states the readings. Every claim the
// extractor still proposes over it is refused.
const EMPTY_TEXT: &str = "Kiln log, corrected. During the evening firing, both shelves were left empty. No glaze test was fired.";
const EMPTY_QUOTE: &str = "During the evening firing, both shelves were left empty.";

/// An all-negative proposal for a replacement revision, with a published
/// earlier revision. Returns the reason the node was withheld for.
async fn all_negative(values: &'static [(&'static str, &'static str)]) -> String {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    let kept = gauge.supported();
    let Run {
        mut fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal_of(&kept))],
        vec![verdicts(&[(0, true), (1, true)], rule)],
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
    Box::pin(fixture.finish_publication()).await;
    let prior = published(&fixture).await;
    assert_published(&gauge, &kept, &prior);
    let prior_ids = sorted_ids(&prior);
    let prior_revision = operation(&fixture).await.published_revision;
    assert!(prior_revision.is_some());
    assert_eq!(provider.counts(), (1, 1));

    Box::pin(fixture.replace_text(EMPTY_TEXT, "kiln-v2")).await;
    let start = EMPTY_TEXT.find(EMPTY_QUOTE).expect("quote in text");
    let mut refused = gauge.proposal_of(&kept);
    for claim in refused["assertions"].as_array_mut().expect("claims") {
        claim["evidence"] =
            json!({"start": start, "end": start + EMPTY_QUOTE.len(), "quote": EMPTY_QUOTE});
    }
    let negative = [(0, false), (1, false)];
    provider.push_extraction(vec![
        Reply::Output(refused.clone()),
        Reply::Output(refused.clone()),
    ]);
    provider.push_support(vec![verdicts(&negative, rule), verdicts(&negative, rule)]);
    let item = Box::pin(fixture.advance_replacement_to(EXTRACT_ASSERTIONS_KIND))
        .await
        .base
        .id;

    // First proposal: rejected whole, never turned into an empty success.
    let first = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(first.execute(&fixture, &extractor)).await;
    assert_eq!(
        classify_failure(result.as_ref().expect_err("all-negative proposal rejected")),
        FailureClass::Transient
    );
    let rejected = first.candidate(&fixture).await;
    assert_eq!(rejected.status, ArtifactStatus::Rejected);
    assert_eq!(
        rejected.data["assertions"].as_array().expect("whole").len(),
        2,
        "the proposal reaches the repair intact"
    );
    let records = verdict_records(&rejected);
    if values.is_empty() {
        // Every setting off: the staged artifact has main's shape.
        assert!(records.is_empty(), "{records:?}");
    } else {
        assert_eq!(records.len(), 2);
        assert!(records
            .iter()
            .all(|record| record["supported"] == false
                && record["disposition"] == "refused_by_verifier"));
    }
    assert_eq!(
        Box::pin(first.settle(&fixture, result)).await,
        Err(FailureClass::Transient)
    );
    // The earlier revision's facts stay readable while the repair is owed.
    let owed = operation(&fixture).await;
    assert_eq!(owed.state, OperationState::FailedRetryable);
    assert_eq!(owed.desired_revision.as_deref(), Some("kiln-v2"));
    assert_eq!(
        owed.published_revision, prior_revision,
        "the earlier revision still serves"
    );
    let serving = published(&fixture).await;
    assert_eq!(sorted_ids(&serving), prior_ids);
    assert_published(&gauge, &kept, &serving);
    assert_eq!(provider.counts(), (2, 2));

    // The one bounded repair: asked once, refused again, node withheld.
    let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(second.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "exhausted repair withholds: {result:?}");
    let withheld = second.withheld(&fixture).await;
    assert_eq!(
        withheld.data["assertions"].as_array().expect("none").len(),
        0
    );
    let reason = withheld.data["withheld"]["reason"]
        .as_str()
        .expect("withheld reason")
        .to_owned();
    assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));
    assert_eq!(provider.counts(), (3, 3), "no third proposal is requested");
    assert_eq!(sorted_ids(&published(&fixture).await), prior_ids);
    assert_eq!(
        operation(&fixture).await.published_revision,
        prior_revision,
        "withheld, not yet finalized: the earlier revision still serves"
    );

    // The replacement completes with nothing from the withheld node: the
    // facts of the text it replaced go, and no refused claim appears.
    Box::pin(fixture.finish_publication()).await;
    let completed = operation(&fixture).await;
    assert_eq!(completed.state, OperationState::Completed);
    assert_eq!(
        completed.published_revision.as_deref(),
        Some("kiln-v2"),
        "the new revision is current"
    );
    assert!(
        published(&fixture).await.is_empty(),
        "support held only by the earlier revision retires"
    );
    assert_eq!(entities(&fixture).await, 0);
    assert!(events(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (3, 3));
    assert_eq!(provider.remaining(), (0, 0));
    reason
}

#[test]
fn all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends() {
    isolated(
        "all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends",
    );
}

fn case_all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // Under the dropping policy the refused repair proposal is emptied,
        // so the node is withheld as an empty repair.
        assert_eq!(
            Box::pin(all_negative(&OPT_IN)).await,
            "grounding_repair_empty"
        );
    });
}

#[test]
fn all_negative_gauge_with_every_setting_off_is_repaired_once_and_withheld_as_on_main() {
    isolated("all_negative_gauge_with_every_setting_off_is_repaired_once_and_withheld_as_on_main");
}

fn case_all_negative_gauge_with_every_setting_off_is_repaired_once_and_withheld_as_on_main() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        assert_eq!(
            Box::pin(all_negative(&GATES_OFF)).await,
            "grounding_repair_exhausted"
        );
    });
}

/// A verifier answer whose indices are not exactly the asked ones can never
/// publish, whatever it marks as supported: the extraction fails as a whole,
/// with one fresh queue attempt before terminal failure.
async fn inconsistent_indices(values: &'static [(&'static str, &'static str)]) {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    for (name, decisions) in [
        (
            "duplicate index",
            vec![(0, false), (0, true), (2, false), (3, true), (4, false)],
        ),
        (
            "foreign index",
            vec![(0, false), (1, true), (2, false), (3, true), (7, true)],
        ),
        (
            "missing index",
            vec![(0, false), (1, true), (2, false), (3, true)],
        ),
    ] {
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![
                Reply::Output(gauge.proposal.clone()),
                Reply::Output(gauge.proposal.clone()),
            ],
            vec![verdicts(&decisions, rule), verdicts(&decisions, rule)],
        ))
        .await;
        for (class, state, status, calls) in [
            (
                FailureClass::Transient,
                OperationState::FailedRetryable,
                WorkItemStatus::Runnable,
                1,
            ),
            (
                FailureClass::Terminal,
                OperationState::FailedTerminal,
                WorkItemStatus::Failed,
                2,
            ),
        ] {
            let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
            let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
            assert_eq!(
                classify_failure(result.as_ref().expect_err("inconsistent answer refused")),
                class,
                "{name}"
            );
            assert!(
                WorkArtifactRepository::new(fixture.storage.clone())
                    .find_by_work_run(&attempt.run_id)
                    .await
                    .expect("run artifacts")
                    .iter()
                    .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
                "{name}: nothing is staged, not even the claims marked supported"
            );
            assert_eq!(
                Box::pin(attempt.settle(&fixture, result)).await,
                Err(class),
                "{name}"
            );
            assert_eq!(operation(&fixture).await.state, state, "{name}");
            assert!(published(&fixture).await.is_empty(), "{name}");
            assert_eq!(entities(&fixture).await, 0, "{name}");
            assert_eq!(
                WorkItemRepository::new(fixture.storage.clone())
                    .get(fixture.space(), &item)
                    .await
                    .expect("queue lookup")
                    .expect("extraction work retained")
                    .status,
                status,
                "{name}: attempt {calls}"
            );
            assert_eq!(provider.counts(), (calls, calls), "{name}");
        }
    }
}

#[test]
fn duplicate_foreign_or_missing_verifier_index_publishes_nothing() {
    isolated("duplicate_foreign_or_missing_verifier_index_publishes_nothing");
}

fn case_duplicate_foreign_or_missing_verifier_index_publishes_nothing() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(inconsistent_indices(&OPT_IN)));
}

#[test]
fn duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off() {
    isolated(
        "duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off",
    );
}

fn case_duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(inconsistent_indices(&GATES_OFF)));
}

// Request identity. Under the opt-in settings every verifier request
// carries a fresh `request_id` and the response must echo exactly that id.
// A well-formed response with the same valid indices and every claim
// supported is still refused when it was not made for this request.

const BOTH_SUPPORTED: [(usize, bool); 2] = [(0, true), (1, true)];

/// The decisions of [`BOTH_SUPPORTED`] as the verifier's answer, sent as
/// written: without a request id, or with `request_id` as given.
fn uncorrelated_answer(request_id: Option<Value>) -> Reply {
    let Reply::Output(mut answer) = verdicts(&BOTH_SUPPORTED, true) else {
        unreachable!("verdicts are an output");
    };
    if let Some(id) = request_id {
        answer["request_id"] = id;
    }
    Reply::Verbatim(answer)
}

/// Nothing of a refused verifier response is kept by its run: no staged
/// claims, no rejected proposal to repair, no seal, no fact, no entity.
async fn assert_nothing_applied(fixture: &Fixture, attempt: &StageAttempt) {
    assert!(
        WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&attempt.run_id)
            .await
            .expect("run artifacts")
            .iter()
            .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
        "nothing is staged"
    );
    let custom = attempt.run(fixture).await.metrics.custom;
    assert!(
        !custom.contains_key("grounded_extraction_rejection_v1"),
        "no rejected proposal: no grounding repair is owed"
    );
    assert!(!custom.contains_key("extraction_verdict_seals"));
    assert!(
        !custom.contains_key("grounded_extraction_node_failure_v1"),
        "no node failure: no fresh extraction is granted"
    );
    assert!(published(fixture).await.is_empty());
    assert_eq!(entities(fixture).await, 0);
}

/// A response that carries the id issued for ANOTHER request is a protocol
/// failure. The extraction fails terminally after its one verification
/// call; nothing is staged or published and nothing is retried or repaired.
#[test]
fn a_verifier_response_with_the_id_of_another_request_is_refused_and_publishes_nothing() {
    isolated("a_verifier_response_with_the_id_of_another_request_is_refused_and_publishes_nothing");
}

fn case_a_verifier_response_with_the_id_of_another_request_is_refused_and_publishes_nothing() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        let kept = gauge.supported();
        // A real request, answered for itself: its id was issued and used.
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![Reply::Output(gauge.proposal_of(&kept))],
            vec![verdicts(&BOTH_SUPPORTED, true)],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "the echoed id is accepted: {result:?}");
        let other = provider.calls_of(Role::Support)[0]
            .request_id
            .clone()
            .expect("a correlated request");

        // The same document and proposal again; the verifier answers with
        // the id of the request above.
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![Reply::Output(gauge.proposal_of(&kept))],
            vec![uncorrelated_answer(Some(json!(other)))],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        let error = result.as_ref().expect_err("foreign answer refused");
        assert!(
            format!("{error:#}").contains(
                "support_protocol_failure: the verifier response carries the id of another request"
            ),
            "{error:#}"
        );
        assert_eq!(classify_failure(error), FailureClass::Terminal);
        assert_eq!(provider.counts(), (1, 1), "asked once");
        let asked = &provider.calls_of(Role::Support)[0];
        assert_eq!(asked.candidates.as_ref().expect("candidates").len(), 2);
        assert_ne!(
            asked.request_id.as_ref().expect("a correlated request"),
            &other,
            "every request has its own id"
        );
        Box::pin(assert_nothing_applied(&fixture, &attempt)).await;
        assert_eq!(
            Box::pin(attempt.settle(&fixture, result)).await,
            Err(FailureClass::Terminal)
        );
        assert_eq!(
            operation(&fixture).await.state,
            OperationState::FailedTerminal
        );
        assert_eq!(
            WorkItemRepository::new(fixture.storage.clone())
                .get(fixture.space(), &item)
                .await
                .expect("queue lookup")
                .expect("extraction work retained")
                .status,
            WorkItemStatus::Failed,
            "no retry and no repair"
        );
        assert!(published(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (1, 1));
        assert_eq!(extractor.contexts().len(), 1);
    });
}

/// Calls of one verification whose every answer is invalid structured
/// output: the request and its structured-output retries.
const ASKED: usize = 3;

/// A correlated verifier response whose `request_id` is missing or
/// unusable stops on that FIRST response with `support_protocol_failure:`,
/// exactly as one with the id of another request does. One verifier
/// dispatch, terminal on the original attempt (attempt 1, no retry), no
/// applied decision, no receipt, artifact, verdict record, seal, rejection
/// record or node-failure record, no queued repair and no fresh first
/// proposal. The error names what was wrong with the id: absent or null,
/// not a string, or a string that is not this request's id (also the
/// empty string).
///
/// Controls: a matching echo passes (the mixed and restart tests and the
/// first half of the foreign-id test); the right id with decisions that
/// are invalid structured output keeps the structured-output handling (the
/// next test); with every setting off the request and the response carry
/// no id and equal main's
/// (`with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains`).
#[test]
fn a_missing_or_unusable_request_id_stops_on_the_first_verifier_response() {
    isolated("a_missing_or_unusable_request_id_stops_on_the_first_verifier_response");
}

fn case_a_missing_or_unusable_request_id_stops_on_the_first_verifier_response() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        for (name, request_id, reason) in unusable_ids() {
            Box::pin(stops_on_the_first_response(
                name,
                true,
                uncorrelated_answer(request_id),
                reason,
            ))
            .await;
        }
    });
}

/// The forms of a missing or unusable `request_id` with the reason the
/// protocol failure names.
fn unusable_ids() -> [(&'static str, Option<Value>, &'static str); 5] {
    [
        ("missing", None, "no request id"),
        ("null", Some(Value::Null), "no request id"),
        ("not a string", Some(json!(7)), "an unusable request id"),
        ("a list", Some(json!(["x"])), "an unusable request id"),
        ("empty", Some(json!("")), "the id of another request"),
    ]
}

/// One extraction whose FIRST verifier answer is `refused` and whose
/// second scripted answer is valid for whatever request would come next.
/// The first response must end the attempt with
/// `support_protocol_failure: the verifier response carries {reason}`:
/// exactly one verifier dispatch, the valid answer never requested,
/// terminal on attempt 1, nothing applied, no repair and no fresh first
/// proposal. `rule` is whether the occurrence rule is on.
async fn stops_on_the_first_response(name: &str, rule: bool, refused: Reply, reason: &str) {
    Box::pin(stops_on_the_first_response_of(
        name, rule, true, refused, reason,
    ))
    .await;
}

/// [`stops_on_the_first_response`] on the provider binding of `embedded`:
/// the `OpenAI` wire (`true`) or the Anthropic wire (`false`).
async fn stops_on_the_first_response_of(
    name: &str,
    rule: bool,
    embedded: bool,
    refused: Reply,
    reason: &str,
) {
    let gauge = Gauge::synthetic();
    let kept = gauge.supported();
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(embedded).await,
        embedded,
        &gauge,
        vec![
            Reply::Output(gauge.proposal_of(&kept)),
            Reply::Output(gauge.proposal_of(&kept)),
        ],
        vec![refused, verdicts(&BOTH_SUPPORTED, rule)],
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    assert_eq!(attempt.item.attempts, 1, "{name}");
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert_eq!(
        provider.calls_of(Role::Support).len(),
        1,
        "{name}: exactly one verifier dispatch"
    );
    assert_eq!(provider.counts(), (1, 1), "{name}");
    assert_eq!(
        provider.remaining(),
        (1, 1),
        "{name}: the valid answer primed second is never requested"
    );
    let asked = &provider.calls_of(Role::Support)[0];
    assert_verifier_wire(asked, true, embedded);
    assert_eq!(
        provider_script::contains_text(&asked.body, "Also decide occurrence"),
        rule,
        "{name}"
    );
    Box::pin(assert_verification_accounting(&fixture, &attempt.run_id, 1)).await;
    let error = result.as_ref().expect_err("unusable echo refused");
    assert!(
        format!("{error:#}").ends_with(&format!(
            "support_protocol_failure: the verifier response carries {reason}"
        )),
        "{name}: {error:#}"
    );
    assert_eq!(classify_failure(error), FailureClass::Terminal, "{name}");
    Box::pin(assert_nothing_applied(&fixture, &attempt)).await;
    assert_eq!(
        Box::pin(attempt.settle(&fixture, result)).await,
        Err(FailureClass::Terminal),
        "{name}: settled on the original attempt"
    );
    assert_eq!(
        operation(&fixture).await.state,
        OperationState::FailedTerminal,
        "{name}"
    );
    let settled = WorkItemRepository::new(fixture.storage.clone())
        .get(fixture.space(), &item)
        .await
        .expect("queue lookup")
        .expect("extraction work retained");
    assert_eq!(settled.status, WorkItemStatus::Failed, "{name}");
    assert_eq!(settled.attempts, 1, "{name}: no second attempt");
    assert!(
        runnable(&fixture)
            .await
            .iter()
            .all(|queued| queued.kind != EXTRACT_ASSERTIONS_KIND),
        "{name}: no repair and no fresh first proposal is queued"
    );
    assert_eq!(extractor.contexts().len(), 1, "{name}");
    Box::pin(assert_nothing_applied(&fixture, &attempt)).await;
    assert_eq!(provider.counts(), (1, 1), "{name}");
    assert_eq!(provider.remaining(), (1, 1), "{name}");
}

/// The opt-in set without the occurrence rule.
const NO_OCCURRENCE_RULE: [(&str, &str); 3] = [
    ("PIPELINE_SUPPORT_EVIDENCE_CONTEXT", "document"),
    ("PIPELINE_UNSUPPORTED_CLAIMS", "drop"),
    ("PIPELINE_SOURCE_LOCAL_TIMEZONE", "Europe/Stockholm"),
];

/// Decisions that are invalid structured output for the verifier schema in
/// either occurrence setting.
fn invalid_decisions() -> [(&'static str, Value); 3] {
    [
        (
            "decisions without a verdict",
            json!([{"index": 0}, {"index": 1}]),
        ),
        ("decisions that are text", json!("both supported")),
        (
            "an unknown decision field",
            json!([
                {"index": 0, "supported": true, "sure": true},
                {"index": 1, "supported": true, "sure": true}
            ]),
        ),
    ]
}

/// A bad echo TOGETHER with malformed decisions: the echo is checked on
/// the first response, before the decisions can send the envelope into the
/// structured-output retries. Every unusable form of the id and the id of
/// another request, each with every form of [`invalid_decisions`], with
/// the occurrence rule `rule` on or off. Returns nothing: every case must
/// stop on its first response.
async fn a_bad_echo_with_invalid_decisions_stops_on_the_first_response(rule: bool) {
    let mut ids: Vec<_> = unusable_ids().into_iter().collect();
    ids.push((
        "foreign",
        Some(json!("0123456789abcdef0123456789abcdef")),
        "the id of another request",
    ));
    for (id_name, request_id, reason) in ids {
        for (decisions_name, decisions) in invalid_decisions() {
            let mut answer = json!({"decisions": decisions});
            if let Some(id) = request_id.clone() {
                answer["request_id"] = id;
            }
            Box::pin(stops_on_the_first_response(
                &format!("{id_name} id, {decisions_name}, occurrence rule {rule}"),
                rule,
                Reply::Verbatim(answer),
                reason,
            ))
            .await;
        }
    }
}

/// A bad echo with malformed decisions stops on the first verifier
/// response, with the occurrence rule on: 18 cases.
#[test]
fn a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response() {
    isolated("a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response");
}

fn case_a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(a_bad_echo_with_invalid_decisions_stops_on_the_first_response(true)));
}

/// As above with the occurrence rule off.
#[test]
fn a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response_without_the_occurrence_rule(
) {
    isolated("a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response_without_the_occurrence_rule");
}

fn case_a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response_without_the_occurrence_rule(
) {
    let _settings = Settings::apply(&NO_OCCURRENCE_RULE);
    scenario(|| Box::pin(a_bad_echo_with_invalid_decisions_stops_on_the_first_response(false)));
}

/// Control: the RIGHT id with decisions that are invalid structured output
/// is not a protocol failure and keeps the handling of invalid verifier
/// output, as on main. The same request (same id, the identical body) is
/// sent [`ASKED`] times, nothing is staged and no rejected proposal is recorded, and the
/// node gets the one fresh extraction: a first proposal, not a repair,
/// under a new id, whose answer publishes.
#[test]
fn the_right_request_id_with_invalid_decisions_keeps_the_structured_output_handling() {
    isolated("the_right_request_id_with_invalid_decisions_keeps_the_structured_output_handling");
}

fn case_the_right_request_id_with_invalid_decisions_keeps_the_structured_output_handling() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        let kept = gauge.supported();
        // `Reply::Output` echoes the id of the request it answers.
        let mut support = vec![Reply::Output(json!({"decisions": "both supported"})); ASKED];
        support.push(verdicts(&BOTH_SUPPORTED, true));
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![
                Reply::Output(gauge.proposal_of(&kept)),
                Reply::Output(gauge.proposal_of(&kept)),
            ],
            support,
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        let error = result.as_ref().expect_err("invalid decisions refused");
        assert!(
            !format!("{error:#}").contains("support_protocol_failure"),
            "{error:#}"
        );
        assert_eq!(classify_failure(error), FailureClass::Transient);
        assert_eq!(provider.counts(), (1, ASKED));
        let asked = provider.calls_of(Role::Support);
        let sent = asked[0].request_id.clone().expect("a correlated request");
        assert!(
            asked
                .iter()
                .all(|call| call.request_id.as_ref() == Some(&sent)),
            "the same request is asked again"
        );
        // The sends are the same request word for word. Only the output
        // allowance differs: each send is given what the earlier ones left.
        let mut allowances = Vec::new();
        for call in &asked {
            let mut body = call.body.clone();
            allowances.push(
                body.as_object_mut()
                    .expect("request body")
                    .remove("max_output_tokens")
                    .and_then(|allowance| allowance.as_u64())
                    .expect("output allowance"),
            );
            let mut first = asked[0].body.clone();
            first
                .as_object_mut()
                .expect("request body")
                .remove("max_output_tokens");
            assert_eq!(body, first, "the identical request is sent again");
        }
        assert!(
            allowances
                .windows(2)
                .all(|pair| pair[0] - pair[1] == provider_script::TOKENS_PER_CALL),
            "{allowances:?}"
        );
        assert!(
            WorkArtifactRepository::new(fixture.storage.clone())
                .find_by_work_run(&attempt.run_id)
                .await
                .expect("run artifacts")
                .iter()
                .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
            "nothing is staged"
        );
        let custom = attempt.run(&fixture).await.metrics.custom;
        assert!(!custom.contains_key("grounded_extraction_rejection_v1"));
        assert_eq!(
            custom["grounded_extraction_node_failure_v1"]["code"],
            "structured_output_invalid"
        );
        assert_eq!(
            Box::pin(attempt.settle(&fixture, result)).await,
            Err(FailureClass::Transient)
        );
        assert_eq!(
            operation(&fixture).await.state,
            OperationState::FailedRetryable
        );

        let fresh = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(fresh.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "the fresh attempt stages: {result:?}");
        assert_eq!(
            extractor
                .contexts()
                .iter()
                .map(|(_, repair)| *repair)
                .collect::<Vec<_>>(),
            [false, false],
            "a fresh first proposal, not a repair"
        );
        let again = provider.calls_of(Role::Support)[ASKED]
            .request_id
            .clone()
            .expect("a correlated request");
        assert_ne!(again, sent, "the fresh attempt has its own id");
        assert_eq!(Box::pin(fresh.settle(&fixture, result)).await, Ok(()));
        Box::pin(fixture.finish_publication()).await;
        assert_eq!(operation(&fixture).await.state, OperationState::Completed);
        assert_published(&gauge, &kept, &published(&fixture).await);
        assert_eq!(provider.counts(), (2, ASKED + 1));
        assert_eq!(provider.remaining(), (0, 0));
    });
}

// Restart under changed settings. A dated variant of the fixture: the two
// readings carry the day of the firing, so the occurrence rule has something
// to decide. The verifier calls the first reading an occurrence and the
// second a standing measurement.
const DATED_TEXT: &str = "Kiln log for 3 November 2026. During the evening firing on 3 November 2026, the upper shelf reached 1040 degrees and the lower shelf reached 980 degrees. No glaze test was fired.";
const DATED_QUOTE: &str = "During the evening firing on 3 November 2026, the upper shelf reached 1040 degrees and the lower shelf reached 980 degrees.";

impl Gauge {
    fn dated() -> Self {
        let mut gauge = Self::synthetic();
        gauge.text = DATED_TEXT.into();
        let start = DATED_TEXT.find(DATED_QUOTE).expect("quote in text");
        for (index, claim) in gauge.proposal["assertions"]
            .as_array_mut()
            .expect("claims")
            .iter_mut()
            .enumerate()
        {
            claim["evidence"] =
                json!({"start": start, "end": start + DATED_QUOTE.len(), "quote": DATED_QUOTE});
            if [1, 3].contains(&index) {
                claim["source_event_time"] = json!("2026-11-03T00:00:00Z");
                claim["source_event_time_precision"] = json!("day");
                claim["event_title"] = json!(format!(
                    "Evening firing reading of the {}",
                    claim["subject_text"].as_str().expect("subject")
                ));
            }
        }
        gauge
    }
}

/// Decisions of the dated fixture under the occurrence rule.
const DATED_OCCURRENCE: [(usize, bool, bool); 5] = [
    (0, false, false),
    (1, true, true),
    (2, false, false),
    (3, true, false),
    (4, false, false),
];

async fn events(fixture: &Fixture) -> Vec<String> {
    let mut titles: Vec<_> = EventRepository::new(fixture.storage.clone())
        .list_recent(fixture.space(), 20)
        .await
        .expect("events")
        .into_iter()
        .map(|event| event.title)
        .collect();
    titles.sort();
    titles
}

/// Stage under the opt-in settings, restart the store under `after`, then
/// promote. Returns the event titles the reader then sees.
async fn promote_after_restart(after: &'static [(&'static str, &'static str)]) -> Vec<String> {
    let gauge = Gauge::dated();
    let kept = gauge.supported();
    let root = tempfile::tempdir().expect("store directory");
    let path = root.path().to_owned();
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        durable(&path).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal.clone())],
        vec![Reply::occurrence_decisions(&DATED_OCCURRENCE)],
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "mixed proposal stages: {result:?}");
    let staged = attempt.candidate(&fixture).await;
    assert_eq!(staged.status, ArtifactStatus::Validated);
    assert_verdict_records(&gauge, &staged);
    assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
    assert!(published(&fixture).await.is_empty());
    drop(attempt);

    Settings::switch(after);
    let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
    assert!(fixture.storage.recovery_status().ready);
    Box::pin(fixture.finish_publication()).await;

    // The set accepted at verification time decides: the two supported
    // claims and nothing else, without asking any model again.
    assert_published(&gauge, &kept, &published(&fixture).await);
    assert_eq!(provider.counts(), (1, 1));
    assert_eq!(provider.remaining(), (0, 0));
    events(&fixture).await
}

/// The opt-in set with the quote-only evidence context.
const QUOTE_CONTEXT: [(&str, &str); 4] = [
    ("PIPELINE_SUPPORT_EVIDENCE_CONTEXT", "quote"),
    ("PIPELINE_UNSUPPORTED_CLAIMS", "drop"),
    ("EVENT_PROJECTION_REQUIRE_EVIDENCE", "1"),
    ("PIPELINE_SOURCE_LOCAL_TIMEZONE", "Europe/Stockholm"),
];
/// The opt-in set with the rejecting policy.
const REJECT_POLICY: [(&str, &str); 4] = [
    ("PIPELINE_SUPPORT_EVIDENCE_CONTEXT", "document"),
    ("PIPELINE_UNSUPPORTED_CLAIMS", "reject"),
    ("EVENT_PROJECTION_REQUIRE_EVIDENCE", "1"),
    ("PIPELINE_SOURCE_LOCAL_TIMEZONE", "Europe/Stockholm"),
];
/// The one event the verification of the dated fixture establishes.
const VERIFIED_OCCURRENCE: [&str; 1] = ["Evening firing reading of the upper shelf"];

#[test]
fn staged_claims_are_promoted_as_recorded_after_a_restart_with_the_same_settings() {
    isolated("staged_claims_are_promoted_as_recorded_after_a_restart_with_the_same_settings");
}

fn case_staged_claims_are_promoted_as_recorded_after_a_restart_with_the_same_settings() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        assert_eq!(
            Box::pin(promote_after_restart(&OPT_IN)).await,
            VERIFIED_OCCURRENCE
        );
    });
}

#[test]
fn claims_staged_under_drop_are_promoted_as_recorded_after_a_restart_with_the_rejecting_policy() {
    isolated("claims_staged_under_drop_are_promoted_as_recorded_after_a_restart_with_the_rejecting_policy");
}

fn case_claims_staged_under_drop_are_promoted_as_recorded_after_a_restart_with_the_rejecting_policy(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // Rejecting would have refused the whole five-claim proposal. The
        // staged artifact holds what verification accepted, and that is
        // what is promoted: no claim is re-judged under the new policy.
        assert_eq!(
            Box::pin(promote_after_restart(&REJECT_POLICY)).await,
            VERIFIED_OCCURRENCE
        );
    });
}

#[test]
fn claims_verified_with_the_document_are_promoted_as_recorded_after_a_restart_with_the_quote_context(
) {
    isolated("claims_verified_with_the_document_are_promoted_as_recorded_after_a_restart_with_the_quote_context");
}

fn case_claims_verified_with_the_document_are_promoted_as_recorded_after_a_restart_with_the_quote_context(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        assert_eq!(
            Box::pin(promote_after_restart(&QUOTE_CONTEXT)).await,
            VERIFIED_OCCURRENCE
        );
    });
}

#[test]
fn claims_staged_under_the_opt_in_settings_are_promoted_as_recorded_after_a_restart_with_every_setting_off(
) {
    isolated("claims_staged_under_the_opt_in_settings_are_promoted_as_recorded_after_a_restart_with_every_setting_off");
}

fn case_claims_staged_under_the_opt_in_settings_are_promoted_as_recorded_after_a_restart_with_every_setting_off(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // The facts are asserted inside; the timeline is the next test.
        let _events = Box::pin(promote_after_restart(&GATES_OFF)).await;
    });
}

/// Verification under the occurrence rule recorded that the second reading
/// is NOT an occurrence. Publication after a restart with the rule off
/// follows the settings sealed with the verification, not the process: one
/// event, the one the verifier called an occurrence. The timeline of
/// already verified work does not change with a setting that changed after
/// verification.
#[test]
fn an_occurrence_refusal_recorded_at_verification_holds_when_the_rule_is_off_at_publication() {
    isolated(
        "an_occurrence_refusal_recorded_at_verification_holds_when_the_rule_is_off_at_publication",
    );
}

fn case_an_occurrence_refusal_recorded_at_verification_holds_when_the_rule_is_off_at_publication() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let events = Box::pin(promote_after_restart(&GATES_OFF)).await;
        assert_eq!(
            events, VERIFIED_OCCURRENCE,
            "the occurrence decision recorded at verification decides"
        );
    });
}

/// The other direction: a proposal rejected whole under main's settings,
/// then a restart with the opt-in settings. The one repair belongs to the
/// attempt that produced the rejected proposal and runs under ITS settings,
/// whatever the process settings are now: the verifier gets the bare
/// candidate list without a request id and is not asked about occurrences,
/// and a repair proposal with an unsupported claim is refused whole, as on
/// main, where dropping would have published its two supported claims.
/// The rejected proposal stays unchanged history.
#[test]
fn a_proposal_rejected_under_main_settings_is_repaired_under_main_settings_after_a_restart_with_dropping(
) {
    isolated("a_proposal_rejected_under_main_settings_is_repaired_under_main_settings_after_a_restart_with_dropping");
}

fn case_a_proposal_rejected_under_main_settings_is_repaired_under_main_settings_after_a_restart_with_dropping(
) {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let gauge = Gauge::dated();
        let kept = gauge.supported();
        let root = tempfile::tempdir().expect("store directory");
        let path = root.path().to_owned();
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            durable(&path).await,
            true,
            &gauge,
            vec![
                Reply::Output(gauge.proposal.clone()),
                Reply::Output(gauge.proposal.clone()),
            ],
            vec![
                verdicts(&gauge.decisions, false),
                verdicts(&gauge.decisions, false),
            ],
        ))
        .await;
        let first = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(first.execute(&fixture, &extractor)).await;
        assert_eq!(
            classify_failure(result.as_ref().expect_err("whole proposal rejected")),
            FailureClass::Transient
        );
        let rejected = first.candidate(&fixture).await;
        assert_eq!(rejected.status, ArtifactStatus::Rejected);
        let claims = rejected.data["assertions"].as_array().expect("whole");
        assert_eq!(claims.len(), gauge.claims().len());
        assert_eq!(
            claims
                .iter()
                .filter(|claim| claim["support_verification"].is_object())
                .count(),
            kept.len(),
            "the rejected proposal holds receipts for its supported claims"
        );
        let snapshot = json!(rejected);
        assert_eq!(
            Box::pin(first.settle(&fixture, result)).await,
            Err(FailureClass::Transient)
        );
        let first_run = first.run_id.clone();
        drop(first);

        Settings::switch(&OPT_IN);
        let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
        assert!(fixture.storage.recovery_status().ready);
        assert!(published(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (1, 1));

        let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(second.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "the exhausted repair withholds: {result:?}");
        assert_eq!(
            provider.counts(),
            (2, 2),
            "the repair asks both models once more"
        );
        // Verified under the settings of the rejected proposal, not those
        // of the restarted process.
        let repair = &provider.calls_of(Role::Support)[1];
        assert!(repair.request_id.is_none(), "not correlated");
        assert!(repair.support_input.is_none(), "the bare candidate list");
        assert!(!provider_script::names_field(&repair.body, "request_id"));
        assert!(!provider_script::names_field(&repair.body, "occurrence"));
        assert!(!provider_script::contains_text(
            &repair.body,
            "Also decide occurrence"
        ));
        let run = second.run(&fixture).await;
        assert!(!run.metrics.custom.contains_key("extraction_verdict_seals"));
        // Main's policy: one unsupported claim refuses the repair whole.
        let withheld = second.withheld(&fixture).await;
        assert_eq!(
            withheld.data["assertions"].as_array().expect("none").len(),
            0
        );
        assert_eq!(
            withheld.data["withheld"]["reason"],
            "grounding_repair_exhausted"
        );
        assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));

        // The rejected proposal is unchanged history and never promoted.
        let history = WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&first_run)
            .await
            .expect("rejected run artifacts");
        assert!(history.iter().any(|artifact| json!(artifact) == snapshot));
        assert!(history
            .iter()
            .all(|artifact| artifact.artifact_type != COMMIT_BUNDLE_ARTIFACT_TYPE));

        Box::pin(fixture.finish_publication()).await;
        assert_eq!(operation(&fixture).await.state, OperationState::Completed);
        assert!(
            published(&fixture).await.is_empty(),
            "nothing is dropped into publication under a policy the attempt never had"
        );
        assert!(events(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (2, 2));
        assert_eq!(provider.remaining(), (0, 0));
    });
}

/// A repair owed under the opt-in settings runs under them after a restart
/// with every setting off: the request is correlated, has the document and
/// asks about occurrences, the dropping policy keeps the supported claims
/// of the repair proposal, and they are published with the one verified
/// occurrence.
#[test]
fn a_repair_owed_under_the_opt_in_settings_runs_under_them_after_a_restart_with_every_setting_off()
{
    isolated("a_repair_owed_under_the_opt_in_settings_runs_under_them_after_a_restart_with_every_setting_off");
}

fn case_a_repair_owed_under_the_opt_in_settings_runs_under_them_after_a_restart_with_every_setting_off(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::dated();
        let kept = gauge.supported();
        let root = tempfile::tempdir().expect("store directory");
        let path = root.path().to_owned();
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            durable(&path).await,
            true,
            &gauge,
            vec![
                Reply::Output(gauge.proposal_of(&[0, 2])),
                Reply::Output(gauge.proposal.clone()),
            ],
            vec![
                verdicts(&[(0, false), (1, false)], true),
                Reply::occurrence_decisions(&DATED_OCCURRENCE),
            ],
        ))
        .await;
        // Every claim of the first proposal is refused: rejected whole,
        // never an accepted empty set.
        let first = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(first.execute(&fixture, &extractor)).await;
        assert_eq!(
            classify_failure(result.as_ref().expect_err("all-negative proposal rejected")),
            FailureClass::Transient
        );
        assert_eq!(
            first.candidate(&fixture).await.status,
            ArtifactStatus::Rejected
        );
        assert_eq!(
            Box::pin(first.settle(&fixture, result)).await,
            Err(FailureClass::Transient)
        );
        drop(first);

        Settings::switch(&GATES_OFF);
        let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
        assert!(fixture.storage.recovery_status().ready);

        let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(second.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "the repair stages: {result:?}");
        assert_eq!(provider.counts(), (2, 2));
        let repair = &provider.calls_of(Role::Support)[1];
        assert!(repair.request_id.is_some(), "correlated");
        let input = repair.support_input.as_ref().expect("document input");
        assert!(input["document"]["text"]
            .as_str()
            .is_some_and(|text| text.contains(&gauge.text)));
        assert!(provider_script::contains_text(
            &repair.body,
            "Also decide occurrence"
        ));
        let staged = second.candidate(&fixture).await;
        assert_eq!(staged.status, ArtifactStatus::Validated);
        assert_eq!(
            staged.data["assertions"].as_array().expect("staged").len(),
            kept.len()
        );
        assert_verdict_records(&gauge, &staged);
        assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));
        Box::pin(fixture.finish_publication()).await;
        assert_eq!(operation(&fixture).await.state, OperationState::Completed);
        assert_published(&gauge, &kept, &published(&fixture).await);
        assert_eq!(events(&fixture).await, VERIFIED_OCCURRENCE);
        assert_eq!(provider.counts(), (2, 2));
        assert_eq!(provider.remaining(), (0, 0));
    });
}

// Withdrawal or replacement while verification is in flight. The verifier
// call is held open at the provider, the source changes, and the verifier
// then answers that both claims are supported.

struct InFlight {
    fixture: Fixture,
    provider: ScriptedProvider,
    extractor: GovernedExtractor,
    gauge: Gauge,
}

/// Withdraw the source while its verification call is open. Nothing of the
/// attempt may be staged or published and the leftover work must refuse.
async fn withdrawn_during_verification(
    values: &'static [(&'static str, &'static str)],
) -> InFlight {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    let kept = gauge.supported();
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal_of(&kept))],
        vec![verdicts(&[(0, true), (1, true)], rule)],
    ))
    .await;
    let hold = provider.hold_next_support();
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let (result, withdrawn) = tokio::join!(
        Box::pin(attempt.execute(&fixture, &extractor)),
        Box::pin(async {
            hold.entered().await;
            let receipt = Box::pin(withdraw(&fixture, "gauge-withdrawal-in-flight")).await;
            hold.release();
            receipt
        })
    );
    assert_eq!(withdrawn.state, OperationState::Retracted);
    assert_eq!(provider.counts(), (1, 1), "the verifier did answer");
    assert_eq!(
        classify_failure(result.as_ref().expect_err("stale attempt refused")),
        FailureClass::Terminal
    );
    let artifacts = WorkArtifactRepository::new(fixture.storage.clone())
        .find_by_work_run(&attempt.run_id)
        .await
        .expect("run artifacts");
    assert!(
        artifacts.iter().all(|artifact| {
            artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE
                && artifact.artifact_type != COMMIT_BUNDLE_ARTIFACT_TYPE
        }),
        "the supported claims of a withdrawn source are not staged"
    );
    assert_eq!(
        Box::pin(attempt.settle(&fixture, result)).await,
        Err(FailureClass::Terminal)
    );
    // What the withdrawn operation left in the queue refuses its input.
    let leftovers = Box::pin(fixture.drain_except(EXTRACT_ASSERTIONS_KIND)).await;
    assert!(
        leftovers
            .iter()
            .all(|(_, class)| *class == FailureClass::StaleInput),
        "{leftovers:?}"
    );
    assert!(runnable(&fixture).await.is_empty());
    assert!(published(&fixture).await.is_empty());
    assert_eq!(entities(&fixture).await, 0);
    assert!(events(&fixture).await.is_empty());
    assert_eq!(operation(&fixture).await.state, OperationState::Superseded);
    assert_eq!(provider.counts(), (1, 1));
    assert_eq!(provider.remaining(), (0, 0));
    InFlight {
        fixture,
        provider,
        extractor,
        gauge,
    }
}

/// Restore the withdrawn source and run production source recovery.
async fn restore_and_recover(fixture: &Fixture) {
    use elephant_storage::source_intake::{IntakeControl, PreparedSourceRestore};
    let head = elephant_storage::source_publication::SourcePublicationRepository::new(
        fixture.storage.clone(),
    )
    .head(fixture.space(), &fixture.accepted.source.base.id)
    .await
    .expect("source head")
    .expect("retracted head");
    let current = SourceRepository::new(fixture.storage.clone())
        .get_with_deleted(fixture.space(), &fixture.accepted.source.base.id)
        .await
        .expect("source row")
        .expect("retracted source");
    let restore = PreparedSourceRestore::prepare(
        &fixture.storage,
        &current,
        &IntakeControl {
            revision_id: None,
            idempotency_key: Some("gauge-restore".into()),
            expected_generation: Some(head.generation),
            decision: None,
        },
        "gauge-oracle",
    )
    .await
    .expect("restore preparation")
    .expect("recorded retraction inverse");
    let restored = Box::pin(restore.accept(&fixture.storage))
        .await
        .expect("restore");
    // The restore puts the withdrawn operation itself back.
    assert_eq!(restored.publication, fixture.accepted.publication);
    Box::pin(source_runtime::recover_sources(&fixture.storage))
        .await
        .expect("source recovery sweep");
}

#[test]
fn withdrawal_during_verification_publishes_nothing_and_a_restore_resurrects_nothing() {
    isolated("withdrawal_during_verification_publishes_nothing_and_a_restore_resurrects_nothing");
}

fn case_withdrawal_during_verification_publishes_nothing_and_a_restore_resurrects_nothing() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let InFlight {
            fixture, provider, ..
        } = Box::pin(withdrawn_during_verification(&OPT_IN)).await;
        Box::pin(restore_and_recover(&fixture)).await;
        // Nothing of the interrupted attempt comes back with the source.
        assert!(published(&fixture).await.is_empty());
        assert_eq!(entities(&fixture).await, 0);
        assert!(events(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (1, 1));
    });
}

#[test]
fn withdrawal_during_verification_publishes_nothing_with_every_setting_off() {
    isolated("withdrawal_during_verification_publishes_nothing_with_every_setting_off");
}

fn case_withdrawal_during_verification_publishes_nothing_with_every_setting_off() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let InFlight {
            fixture, provider, ..
        } = Box::pin(withdrawn_during_verification(&GATES_OFF)).await;
        Box::pin(restore_and_recover(&fixture)).await;
        assert!(published(&fixture).await.is_empty());
        assert_eq!(entities(&fixture).await, 0);
        assert_eq!(provider.counts(), (1, 1));
    });
}

/// EXPECTED FAILURE, kept as a marker; independent of the opt-in settings
/// (run here with every setting off). A source withdrawn while its first
/// extraction is in flight and restored afterwards is never processed
/// again. The restore returns the withdrawn operation to `Processing`, its
/// extraction work has already failed terminally as stale
/// (`scheduler/source_stage.rs`, "captured publication is stale"), and
/// source recovery finds the operation's plan present and creates no work
/// (`source_runtime.rs`, `recover_operation`). The source stays in
/// `Processing` with no fact and no runnable work: a liveness defect.
///
/// This marker is only about that. That the withdrawn revision cannot
/// publish, and that a restore resurrects nothing of the interrupted
/// attempt, are the PASSING tests `withdrawal_during_verification_*`
/// above; here those facts are preconditions (`withdrawn_during_verification`
/// asserts them, and a failure there has another message, so it fails this
/// test instead of satisfying it). The one expected panic is the missing
/// extraction work of the restored source. When a restore or the
/// recovery sweep queues the extraction again, this test stops panicking,
/// fails, and is to be completed: run the queued extraction and expect the
/// two facts.
#[test]
#[should_panic(expected = "the restored source is extracted again")]
fn expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again() {
    isolated("expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again");
}

fn case_expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again(
) {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let InFlight {
            fixture,
            provider,
            extractor,
            gauge,
        } = Box::pin(withdrawn_during_verification(&GATES_OFF)).await;
        Box::pin(restore_and_recover(&fixture)).await;
        provider.push_extraction(vec![Reply::Output(gauge.proposal_of(&gauge.supported()))]);
        provider.push_support(vec![verdicts(&[(0, true), (1, true)], false)]);
        let leftovers = Box::pin(fixture.drain_except(EXTRACT_ASSERTIONS_KIND)).await;
        assert!(leftovers.is_empty(), "{leftovers:?}");
        assert_eq!(operation(&fixture).await.state, OperationState::Processing);
        let queued = fixture.items(EXTRACT_ASSERTIONS_KIND).await;
        assert_eq!(queued.len(), 1, "the restored source is extracted again");
        let attempt = Box::pin(StageAttempt::claim(&fixture, &queued[0].base.id, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
        Box::pin(fixture.finish_publication()).await;
        assert_published(&gauge, &gauge.supported(), &published(&fixture).await);
    });
}

/// Replace the source while the verification of its first revision is
/// open. Nothing of the first revision may publish; the replacement is
/// extracted with its own calls and publishes its own claims.
async fn replaced_during_verification(values: &'static [(&'static str, &'static str)]) {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    let dated = Gauge::dated();
    let kept = gauge.supported();
    let supported = verdicts(&[(0, true), (1, true)], rule);
    let Run {
        mut fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal_of(&kept))],
        vec![supported.clone()],
    ))
    .await;
    let hold = provider.hold_next_support();
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let (result, replacement) = tokio::join!(
        Box::pin(attempt.execute(&fixture, &extractor)),
        Box::pin(async {
            hold.entered().await;
            let replacement = Box::pin(Fixture::accept_replacement(
                &fixture.storage,
                &fixture.accepted,
                DATED_TEXT,
                "kiln-v2",
            ))
            .await;
            hold.release();
            replacement
        })
    );
    assert_eq!(
        classify_failure(result.as_ref().expect_err("stale attempt refused")),
        FailureClass::Terminal
    );
    assert!(
        WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&attempt.run_id)
            .await
            .expect("run artifacts")
            .iter()
            .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
        "the supported claims of a replaced revision are not staged"
    );
    assert_eq!(
        Box::pin(attempt.settle(&fixture, result)).await,
        Err(FailureClass::Terminal)
    );
    assert_eq!(operation(&fixture).await.state, OperationState::Superseded);
    assert!(published(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (1, 1));

    // The replacement runs on its own.
    (fixture.accepted, fixture.submitted) = replacement;
    provider.push_extraction(vec![Reply::Output(dated.proposal_of(&kept))]);
    provider.push_support(vec![supported]);
    let leftovers = Box::pin(fixture.drain_except(EXTRACT_ASSERTIONS_KIND)).await;
    assert!(
        leftovers
            .iter()
            .all(|(_, class)| *class == FailureClass::StaleInput),
        "{leftovers:?}"
    );
    assert!(published(&fixture).await.is_empty());
    let queued = fixture.items(EXTRACT_ASSERTIONS_KIND).await;
    assert_eq!(queued.len(), 1, "one extraction for the replacement");
    assert_ne!(queued[0].base.id, item);
    let second = Box::pin(StageAttempt::claim(&fixture, &queued[0].base.id, 90)).await;
    let result = Box::pin(second.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "replacement stages: {result:?}");
    assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));
    // The failed work of the superseded operation stays behind as history.
    let leftovers = Box::pin(fixture.drain_except(EXTRACT_ASSERTIONS_KIND)).await;
    assert!(leftovers.is_empty(), "{leftovers:?}");
    let completed = operation(&fixture).await;
    assert_eq!(completed.state, OperationState::Completed);
    assert_eq!(completed.published_revision.as_deref(), Some("kiln-v2"));

    // Only the replacement's text is evidence: offsets and quote hashes are
    // those of the replacement, from the replacement's run.
    let facts = published(&fixture).await;
    assert_published(&dated, &kept, &facts);
    let run = second.run_id.to_string();
    assert!(facts
        .iter()
        .all(|fact| json!(fact)["provenance"]["work_run_id"] == run.as_str()));
    assert_eq!(provider.counts(), (2, 2));
    assert_eq!(provider.remaining(), (0, 0));
}

#[test]
fn replacement_during_verification_publishes_only_the_replacement() {
    isolated("replacement_during_verification_publishes_only_the_replacement");
}

fn case_replacement_during_verification_publishes_only_the_replacement() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(replaced_during_verification(&OPT_IN)));
}

#[test]
fn replacement_during_verification_publishes_only_the_replacement_with_every_setting_off() {
    isolated(
        "replacement_during_verification_publishes_only_the_replacement_with_every_setting_off",
    );
}

fn case_replacement_during_verification_publishes_only_the_replacement_with_every_setting_off() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(replaced_during_verification(&GATES_OFF)));
}

// Cap parity. One logical extraction is the first attempt, the transport
// retries inside an attempt, the one repair, and a resume after a crash and
// restart. All of them draw on ONE allowance:
//
// - tokens and wall time: the extractor's `ExtractionBudget`
//   (`crates/pipeline/src/extraction/extractor.rs`, defaults 500 000 tokens
//   and 600 s, `PIPELINE_EXTRACT_MAX_TOKENS` / `PIPELINE_EXTRACT_MAX_WALL_SECS`),
//   frozen on the first run as `grounded_extraction_budget_v1` and reduced by
//   the measured use of every earlier run
//   (`crates/pipeline/src/scheduler/extraction_repair.rs`, `prepare` and
//   `remaining_budget`);
// - proposals: two, the original and one repair (`prepare`: a repair needs
//   attempt 2 and `attempts <= min(configured, 2)`).
//
// Nothing is refunded by a rejection, a crash, a restart or a retry.

/// What one logical extraction did against its allowance.
#[derive(Debug, PartialEq, Eq)]
struct Allowance {
    /// `(token budget handed to the extractor, is repair)` per proposal.
    contexts: Vec<(u32, bool)>,
    /// Tokens of the provider call receipts, per run.
    spent: Vec<u64>,
    /// Physical `(extraction, support)` calls.
    calls: (usize, usize),
    /// Withheld reason of the node.
    withheld: String,
}

async fn spent(fixture: &Fixture, run: &RecordId) -> u64 {
    let receipts = ProviderUsageRepository::new(fixture.storage.clone())
        .for_scope(fixture.space(), &run.to_string())
        .await
        .expect("provider call receipts");
    assert!(receipts.iter().all(|receipt| receipt.usage_complete));
    receipts
        .iter()
        .map(|receipt| {
            receipt.input_tokens.expect("measured input")
                + receipt.output_tokens.expect("measured output")
        })
        .sum()
}

/// An extraction whose every proposal is refused, under a token allowance of
/// `max_tokens`. With `crash`, the first attempt is interrupted after its
/// rejection is durable: the store is closed and reopened and the expired
/// lease recovered before the repair, and the first verification call meets
/// one provider error that the client retries inside the attempt.
async fn refused_within(
    values: &'static [(&'static str, &'static str)],
    max_tokens: u32,
    crash: bool,
) -> Allowance {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    let proposal = gauge.proposal_of(&gauge.supported());
    let negative = verdicts(&[(0, false), (1, false)], rule);
    let mut support = vec![negative.clone(), negative];
    if crash {
        support.insert(
            0,
            Reply::Status(
                500,
                json!({"error":{"type":"api_error","message":"controlled provider failure"}}),
            ),
        );
    }
    let root = tempfile::tempdir().expect("store directory");
    let path = root.path().to_owned();
    let Run {
        fixture,
        provider,
        item,
        ..
    } = Box::pin(start(
        durable(&path).await,
        true,
        &gauge,
        vec![Reply::Output(proposal.clone()), Reply::Output(proposal)],
        support,
    ))
    .await;
    let extractor = GovernedExtractor::new(
        names(true).1,
        ExtractionBudget {
            max_tokens,
            max_wall_time_secs: 120,
        },
    );

    // First attempt: both claims refused, the proposal rejected whole.
    let first = Box::pin(StageAttempt::claim(
        &fixture,
        &item,
        if crash { 15 } else { 90 },
    ))
    .await;
    let result = Box::pin(first.execute(&fixture, &extractor)).await;
    assert_eq!(
        classify_failure(result.as_ref().expect_err("refused proposal rejected")),
        FailureClass::Transient,
        "{result:?}"
    );
    let first_run = first.run_id.clone();
    let fixture = if crash {
        // Interrupted before settlement; the process restarts.
        let lease = first.item.lease_expires_at.expect("bounded lease");
        drop(first);
        let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
        assert!(fixture.storage.recovery_status().ready);
        let wait = lease.signed_duration_since(Utc::now()).num_milliseconds();
        if wait > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(
                u64::try_from(wait).expect("positive wait") + 5,
            ))
            .await;
        }
        WorkItemRepository::new(fixture.storage.clone())
            .release_expired_lease(fixture.space(), &item)
            .await
            .expect("expired lease recovery")
            .expect("expired claim recovered");
        elephant_pipeline::provider_usage::recover_usage(&fixture.storage, fixture.space())
            .await
            .expect("usage recovered from the physical receipts");
        fixture
    } else {
        assert_eq!(
            Box::pin(first.settle(&fixture, result)).await,
            Err(FailureClass::Transient)
        );
        fixture
    };

    // The repair, and the end of the node's grounding.
    let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    assert_eq!(second.item.attempts, 2);
    let result = Box::pin(second.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "the node is withheld: {result:?}");
    let withheld = second.withheld(&fixture).await.data["withheld"]["reason"]
        .as_str()
        .expect("withheld reason")
        .to_owned();
    assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));

    // Both runs carry the same frozen original allowance.
    let runs = WorkRunRepository::new(fixture.storage.clone());
    let mut frozen = Vec::new();
    for run in [&first_run, &second.run_id] {
        let run = runs
            .get(fixture.space(), run)
            .await
            .expect("run")
            .expect("retained run");
        frozen.push(run.metrics.custom["grounded_extraction_budget_v1"]["original"].clone());
    }
    assert_eq!(frozen[0], frozen[1]);
    assert_eq!(frozen[0]["original_run"], json!(first_run));
    assert_eq!(frozen[0]["budget"]["max_tokens"], max_tokens);

    // No third proposal, ever.
    let queued = WorkItemRepository::new(fixture.storage.clone())
        .get(fixture.space(), &item)
        .await
        .expect("queue lookup")
        .expect("extraction work retained");
    assert_eq!(queued.status, WorkItemStatus::Done);
    assert_eq!(queued.attempts, 2);
    Box::pin(fixture.finish_publication()).await;
    assert!(published(&fixture).await.is_empty());
    assert!(provider.failures().is_empty(), "{:?}", provider.failures());
    let wall: Vec<_> = extractor
        .contexts()
        .iter()
        .map(|(budget, _)| budget.max_wall_time_secs)
        .collect();
    if crash && wall.len() == 2 {
        assert!(
            wall[1] <= 120 - 15,
            "the interrupted attempt's lease is charged: {wall:?}"
        );
    }
    Allowance {
        contexts: extractor
            .contexts()
            .iter()
            .map(|(budget, repair)| (budget.max_tokens.min(max_tokens), *repair))
            .collect(),
        spent: vec![
            spent(&fixture, &first_run).await,
            spent(&fixture, &second.run_id).await,
        ],
        calls: provider.counts(),
        withheld,
    }
}

fn allowance(
    contexts: [(u32, bool); 2],
    spent: [u64; 2],
    calls: (usize, usize),
    withheld: &str,
) -> Allowance {
    Allowance {
        contexts: contexts.to_vec(),
        spent: spent.to_vec(),
        calls,
        withheld: withheld.to_owned(),
    }
}

#[test]
fn every_physical_retry_of_one_extraction_draws_on_one_allowance_across_a_crash_and_restart() {
    isolated(
        "every_physical_retry_of_one_extraction_draws_on_one_allowance_across_a_crash_and_restart",
    );
}

fn case_every_physical_retry_of_one_extraction_draws_on_one_allowance_across_a_crash_and_restart() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // 1000 tokens. The first attempt spends 300 (its extraction call and
        // the verification call; the provider error before it costs nothing
        // and is retried inside the attempt). After the crash and restart
        // the repair is handed exactly the 700 left and spends 300 of them.
        assert_eq!(
            Box::pin(refused_within(&OPT_IN, 1_000, true)).await,
            allowance(
                [(1_000, false), (700, true)],
                [300, 300],
                (2, 3),
                "grounding_repair_empty"
            )
        );
    });
}

#[test]
fn every_physical_retry_draws_on_one_allowance_across_a_crash_and_restart_with_every_setting_off() {
    isolated("every_physical_retry_draws_on_one_allowance_across_a_crash_and_restart_with_every_setting_off");
}

fn case_every_physical_retry_draws_on_one_allowance_across_a_crash_and_restart_with_every_setting_off(
) {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        assert_eq!(
            Box::pin(refused_within(&GATES_OFF, 1_000, true)).await,
            allowance(
                [(1_000, false), (700, true)],
                [300, 300],
                (2, 3),
                "grounding_repair_exhausted"
            )
        );
    });
}

/// A repair gets only what the first attempt left, and what it lacks is not
/// made up: with 150 tokens left the repair's extraction call is its last
/// call, with 20 left as well; the verification call is never made and the
/// node is withheld. The allowance is checked before and after each call,
/// so the last admitted call can exceed it by that one call.
async fn repair_gets_the_remainder(values: &'static [(&'static str, &'static str)]) {
    assert_eq!(
        Box::pin(refused_within(values, 450, false)).await,
        allowance(
            [(450, false), (150, true)],
            [300, 150],
            (2, 1),
            "grounding_repair_exhausted"
        )
    );
    assert_eq!(
        Box::pin(refused_within(values, 320, false)).await,
        allowance(
            [(320, false), (20, true)],
            [300, 150],
            (2, 1),
            "grounding_repair_exhausted"
        )
    );
}

#[test]
fn a_repair_is_handed_only_the_tokens_the_first_attempt_left() {
    isolated("a_repair_is_handed_only_the_tokens_the_first_attempt_left");
}

fn case_a_repair_is_handed_only_the_tokens_the_first_attempt_left() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(repair_gets_the_remainder(&OPT_IN)));
}

#[test]
fn a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off() {
    isolated("a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off");
}

fn case_a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(repair_gets_the_remainder(&GATES_OFF)));
}

/// Main's behaviour, pinned: an allowance exactly equal to what the first
/// attempt uses (its extraction call and its verification call) does not
/// end in a rejected proposal and a withheld node. The verification agent
/// reports its budget exhausted on the call that spends the last token, the
/// first attempt fails terminally, nothing is staged and the operation
/// fails. Same with the opt-in settings.
async fn allowance_equal_to_first_use(values: &'static [(&'static str, &'static str)]) {
    let rule = occurrence_rule(values);
    let gauge = Gauge::synthetic();
    let Run {
        fixture,
        provider,
        item,
        ..
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal_of(&gauge.supported()))],
        vec![verdicts(&[(0, false), (1, false)], rule)],
    ))
    .await;
    let extractor = GovernedExtractor::new(
        names(true).1,
        ExtractionBudget {
            max_tokens: u32::try_from(2 * provider_script::TOKENS_PER_CALL).expect("small"),
            max_wall_time_secs: 120,
        },
    );
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    let error = result.as_ref().expect_err("first attempt fails");
    assert_eq!(classify_failure(error), FailureClass::Terminal);
    assert!(
        format!("{error:#}").contains("BudgetExhausted"),
        "{error:#}"
    );
    assert_eq!(provider.counts(), (1, 1), "both calls were made and paid");
    assert_eq!(
        spent(&fixture, &attempt.run_id).await,
        2 * provider_script::TOKENS_PER_CALL
    );
    assert!(
        WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&attempt.run_id)
            .await
            .expect("run artifacts")
            .iter()
            .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
        "no rejected proposal and no withheld marker is recorded"
    );
    assert_eq!(
        Box::pin(attempt.settle(&fixture, result)).await,
        Err(FailureClass::Terminal)
    );
    assert_eq!(
        operation(&fixture).await.state,
        OperationState::FailedTerminal
    );
    assert!(published(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (1, 1));
}

#[test]
fn an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally_as_on_main() {
    isolated("an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally_as_on_main");
}

fn case_an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally_as_on_main()
{
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(allowance_equal_to_first_use(&GATES_OFF)));
}

#[test]
fn an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally() {
    isolated("an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally");
}

fn case_an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(allowance_equal_to_first_use(&OPT_IN)));
}

// Two different ends of a replacement. A legitimate terminal grounding
// outcome withholds the node and COMPLETES the replacement (the all-negative
// cases above). An integrity rejection completes nothing: the staged
// artifact disagrees with what its run sealed, and the prior publication
// keeps serving.

/// A replacement revision is verified and staged like the mixed case, then
/// its staged candidate is changed by `damage` before validation. The
/// candidate must be refused as a whole with an error that starts with
/// `extraction_integrity:`; the replacement completes nothing and the
/// earlier revision keeps serving. `code` is the reason code the failed
/// work item and its run must keep.
async fn integrity_rejected_replacement(
    code: &str,
    damage: impl FnOnce(&mut WorkArtifact, &Gauge),
) {
    let gauge = Gauge::synthetic();
    let dated = Gauge::dated();
    let kept = gauge.supported();
    let Run {
        mut fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal.clone())],
        vec![verdicts(&gauge.decisions, true)],
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
    Box::pin(fixture.finish_publication()).await;
    let prior = published(&fixture).await;
    assert_published(&gauge, &kept, &prior);
    let prior_ids = sorted_ids(&prior);
    let prior_revision = operation(&fixture).await.published_revision;
    assert!(prior_revision.is_some());

    // The replacement is verified and staged like the mixed case.
    Box::pin(fixture.replace_text(DATED_TEXT, "kiln-v2")).await;
    provider.push_extraction(vec![Reply::Output(dated.proposal.clone())]);
    provider.push_support(vec![Reply::occurrence_decisions(&DATED_OCCURRENCE)]);
    let item = Box::pin(fixture.advance_replacement_to(EXTRACT_ASSERTIONS_KIND))
        .await
        .base
        .id;
    let second = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(second.execute(&fixture, &extractor)).await;
    assert_eq!(Box::pin(second.settle(&fixture, result)).await, Ok(()));
    let mut staged = second.candidate(&fixture).await;
    assert_eq!(staged.status, ArtifactStatus::Validated);
    assert_verdict_records(&dated, &staged);
    assert_eq!(staged.data["assertions"].as_array().map(Vec::len), Some(2));

    let untouched = staged.data.clone();
    damage(&mut staged, &dated);
    assert_ne!(staged.data, untouched, "the candidate was changed");
    let staged_id = staged.base.id.clone();
    WorkArtifactRepository::new(fixture.storage.clone())
        .update(fixture.space(), &staged_id, staged)
        .await
        .expect("edited staged artifact");

    // Validation refuses the artifact as a whole, as an integrity failure.
    let mut refusal = None;
    for _ in 0..4 {
        for queued in runnable(&fixture).await {
            let failed = Box::pin(fixture.run_one(&queued)).await;
            if queued.kind == VALIDATE_ARTIFACTS_KIND {
                refusal = failed;
            }
        }
    }
    let (class, reason) = refusal.expect("validation refused the edited artifact");
    assert_eq!(class, FailureClass::Terminal);
    // The stage's error, after the name of the failed stage and the kind
    // of error, starts with the integrity prefix.
    assert!(
        reason
            .strip_prefix("validate_artifacts failed: Validation error: ")
            .is_some_and(|text| text.starts_with("extraction_integrity:")),
        "{reason}"
    );

    // The durable reason, read back from the store: the failed work item
    // and its settled run keep the stage and a reason code from the fixed
    // vocabulary, and nothing of the nested sentence, the claims or the
    // document.
    let stored = format!("validate_artifacts failed: extraction_integrity:{code}");
    let failed: Vec<_> = WorkItemRepository::new(fixture.storage.clone())
        .find_by_status(fixture.space(), WorkItemStatus::Failed)
        .await
        .expect("failed work")
        .into_iter()
        .filter(|failed| failed.kind == VALIDATE_ARTIFACTS_KIND)
        .collect();
    assert_eq!(failed.len(), 1, "one failed validation");
    assert_eq!(failed[0].attempts, 1, "the original attempt, not retried");
    assert_eq!(failed[0].last_error.as_deref(), Some(stored.as_str()));
    let runs = WorkRunRepository::new(fixture.storage.clone())
        .find_by_work_item(&failed[0].base.id)
        .await
        .expect("validation runs");
    assert_eq!(runs.len(), 1, "one settled run");
    assert!(!runs[0].success);
    assert!(runs[0].completed_at.is_some());
    assert_eq!(runs[0].error.as_deref(), Some(stored.as_str()));
    for text in [
        "upper shelf",
        "lower shelf",
        "reached",
        "degrees",
        "firing",
        "Kiln",
        "built_by",
    ] {
        assert!(!stored.contains(text), "no claim or document text: {text}");
    }

    // No new completion, no bundle, and the prior publication serves on.
    let pending = operation(&fixture).await;
    assert_ne!(pending.state, OperationState::Completed);
    assert_eq!(pending.desired_revision.as_deref(), Some("kiln-v2"));
    assert_eq!(pending.published_revision, prior_revision);
    assert!(pending.completed_at.is_none());
    assert!(WorkArtifactRepository::new(fixture.storage.clone())
        .find_by_work_run(&second.run_id)
        .await
        .expect("replacement run artifacts")
        .iter()
        .all(|artifact| artifact.artifact_type != COMMIT_BUNDLE_ARTIFACT_TYPE));
    let serving = published(&fixture).await;
    assert_eq!(sorted_ids(&serving), prior_ids);
    assert_published(&gauge, &kept, &serving);
    assert!(
        events(&fixture).await.is_empty(),
        "no event of the refused revision"
    );
    assert_eq!(provider.counts(), (2, 2), "the refusal asks no model");
}

/// The staged accepted set is edited after verification: a claim the
/// verifier refused is added, wearing an accepted claim's receipt.
#[test]
fn an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving() {
    isolated("an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving");
}

fn case_an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(integrity_rejected_replacement(
            "claims_differ",
            |staged, dated| {
                let mut smuggled = staged.data["assertions"][0].clone();
                smuggled["predicate_text"] = dated.claims()[0]["predicate_text"].clone();
                staged.data["assertions"]
                    .as_array_mut()
                    .expect("staged claims")
                    .push(smuggled);
            },
        ))
    });
}

/// The verdict records are removed from the candidate, which would make it
/// look like a candidate staged with every setting off.
#[test]
fn a_replacement_whose_verdict_records_were_stripped_completes_nothing_and_the_prior_publication_keeps_serving(
) {
    isolated("a_replacement_whose_verdict_records_were_stripped_completes_nothing_and_the_prior_publication_keeps_serving");
}

fn case_a_replacement_whose_verdict_records_were_stripped_completes_nothing_and_the_prior_publication_keeps_serving(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(integrity_rejected_replacement(
            "records_differ",
            |staged, _| {
                staged
                    .data
                    .as_object_mut()
                    .expect("candidate payload")
                    .remove("_claim_verdicts")
                    .expect("verdict records");
            },
        ))
    });
}

/// One accepted row is edited before finalization: the reading it states
/// is no longer the reading the verifier accepted.
#[test]
fn a_replacement_with_a_row_edited_after_verification_completes_nothing_and_the_prior_publication_keeps_serving(
) {
    isolated("a_replacement_with_a_row_edited_after_verification_completes_nothing_and_the_prior_publication_keeps_serving");
}

fn case_a_replacement_with_a_row_edited_after_verification_completes_nothing_and_the_prior_publication_keeps_serving(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(integrity_rejected_replacement(
            "claims_differ",
            |staged, _| {
                let row = &mut staged.data["assertions"][0];
                assert_eq!(row["object_literal"], "1040 degrees");
                row["object_literal"] = json!("1140 degrees");
                row["typed_object_literal"]["value"] = json!("1140 degrees");
            },
        ))
    });
}

/// The opt-in set with every value changed that can change.
const OTHER_DEFAULTS: [(&str, &str); 4] = [
    ("PIPELINE_SUPPORT_EVIDENCE_CONTEXT", "quote"),
    ("PIPELINE_UNSUPPORTED_CLAIMS", "reject"),
    ("EVENT_PROJECTION_REQUIRE_EVIDENCE", "1"),
    ("PIPELINE_SOURCE_LOCAL_TIMEZONE", "UTC"),
];

/// A bundle that was validated but not yet committed when the process
/// stopped is committed after a restart under other process defaults: the
/// sealed set decides, the artifact stays eligible, no model is asked.
#[test]
fn a_validated_bundle_not_yet_committed_is_published_as_sealed_after_a_restart_with_other_defaults()
{
    isolated("a_validated_bundle_not_yet_committed_is_published_as_sealed_after_a_restart_with_other_defaults");
}

fn case_a_validated_bundle_not_yet_committed_is_published_as_sealed_after_a_restart_with_other_defaults(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::dated();
        let kept = gauge.supported();
        let root = tempfile::tempdir().expect("store directory");
        let path = root.path().to_owned();
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            durable(&path).await,
            true,
            &gauge,
            vec![Reply::Output(gauge.proposal.clone())],
            vec![Reply::occurrence_decisions(&DATED_OCCURRENCE)],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
        let run_id = attempt.run_id.clone();
        drop(attempt);

        // Run the tail up to, not including, the commit of the bundle.
        let commit = Box::pin(fixture.advance_replacement_to(COMMIT_ARTIFACTS_KIND)).await;
        assert_eq!(commit.status, WorkItemStatus::Runnable);
        let bundles = |fixture: &Fixture| {
            let storage = fixture.storage.clone();
            let run_id = run_id.clone();
            async move {
                WorkArtifactRepository::new(storage)
                    .find_by_work_run(&run_id)
                    .await
                    .expect("run artifacts")
                    .into_iter()
                    .filter(|artifact| artifact.artifact_type == COMMIT_BUNDLE_ARTIFACT_TYPE)
                    .count()
            }
        };
        assert_eq!(bundles(&fixture).await, 1, "validated, not committed");
        assert!(published(&fixture).await.is_empty());

        Settings::switch(&OTHER_DEFAULTS);
        let fixture = Box::pin(fixture.restart(|| durable(&path))).await;
        assert!(fixture.storage.recovery_status().ready);
        assert_eq!(bundles(&fixture).await, 1);
        assert!(published(&fixture).await.is_empty());
        Box::pin(fixture.finish_publication()).await;

        assert_published(&gauge, &kept, &published(&fixture).await);
        assert_eq!(events(&fixture).await, VERIFIED_OCCURRENCE);
        assert_eq!(provider.counts(), (1, 1));
        assert_eq!(provider.remaining(), (0, 0));
    });
}

// A malformed original quote. The proposal has one valid, supported claim
// and one claim whose quote is not in the text. The extractor clears that
// claim's span; the verifier is never asked about it and its verdict record
// says invalid evidence. With the opt-in settings the proposal is rejected
// and gets the ONE charged repair; an artifact that fails integrity or
// carries other damage stays terminal and is never repaired.

fn malformed_mixed(gauge: &Gauge) -> Value {
    let mut proposal = gauge.proposal_of(&gauge.supported());
    proposal["assertions"][1]["evidence"]["quote"] =
        json!("The lower shelf reached 980 degrees at dawn.");
    proposal
}

struct Malformed {
    fixture: Fixture,
    provider: ScriptedProvider,
    extractor: GovernedExtractor,
    item: RecordId,
    gauge: Gauge,
    first: StageAttempt,
}

/// Stage the mixed proposal with the malformed quote under the opt-in
/// settings; `repair` is the extractor's answer to the repair request.
async fn malformed_first_proposal(repair: Vec<Reply>, support: Vec<Reply>) -> Malformed {
    let gauge = Gauge::synthetic();
    let mut verifier = vec![verdicts(&[(0, true)], true)];
    verifier.extend(support);
    let mut extraction = vec![Reply::Output(malformed_mixed(&gauge))];
    extraction.extend(repair);
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        extraction,
        verifier,
    ))
    .await;
    let first = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(first.execute(&fixture, &extractor)).await;
    // Rejected for repair, not exhausted.
    assert_eq!(
        classify_failure(result.as_ref().expect_err("proposal rejected for repair")),
        FailureClass::Transient,
        "{result:?}"
    );
    // The verifier was asked about the valid claim only.
    let asked = provider.calls_of(Role::Support);
    assert_eq!(asked[0].candidates.as_ref().expect("candidates").len(), 1);
    let rejected = first.candidate(&fixture).await;
    assert_eq!(rejected.status, ArtifactStatus::Rejected);
    let claims = rejected.data["assertions"].as_array().expect("whole");
    assert_eq!(claims.len(), 2, "the proposal reaches the repair whole");
    assert!(claims[0]["support_verification"].is_object());
    assert!(claims[1]["support_verification"].is_null());
    let records = verdict_records(&rejected);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["disposition"], "accepted");
    assert_eq!(records[1]["disposition"], "invalid_evidence");
    assert_eq!(records[1]["evidence_valid"], false);
    assert!(
        records[1]["supported"].is_null(),
        "no verdict, not a refusal"
    );
    assert_eq!(
        Box::pin(first.settle(&fixture, result)).await,
        Err(FailureClass::Transient)
    );
    assert_eq!(
        operation(&fixture).await.state,
        OperationState::FailedRetryable
    );
    assert!(published(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (1, 1));
    Malformed {
        fixture,
        provider,
        extractor,
        item,
        gauge,
        first,
    }
}

/// Run the one repair and publish. Returns the published facts.
async fn repair_and_publish(case: &Malformed) -> Vec<elephant_types::records::Assertion> {
    let Malformed {
        fixture,
        provider,
        extractor,
        item,
        ..
    } = case;
    let second = Box::pin(StageAttempt::claim(fixture, item, 90)).await;
    assert_eq!(second.item.attempts, 2);
    let result = Box::pin(second.execute(fixture, extractor)).await;
    assert!(result.is_ok(), "the repair stages: {result:?}");
    // One repair, charged against the first attempt's use.
    let contexts = extractor.contexts();
    assert_eq!(
        contexts
            .iter()
            .map(|(_, repair)| *repair)
            .collect::<Vec<_>>(),
        [false, true]
    );
    assert_eq!(
        u64::from(contexts[1].0.max_tokens),
        u64::from(budget().max_tokens) - 2 * provider_script::TOKENS_PER_CALL
    );
    assert_eq!(Box::pin(second.settle(fixture, result)).await, Ok(()));
    assert_eq!(provider.counts(), (2, 2), "exactly one repair request");
    assert_eq!(provider.remaining(), (0, 0));
    let queued = WorkItemRepository::new(fixture.storage.clone())
        .get(fixture.space(), item)
        .await
        .expect("queue lookup")
        .expect("extraction work retained");
    assert_eq!(queued.status, WorkItemStatus::Done);
    assert_eq!(queued.attempts, 2);
    Box::pin(fixture.finish_publication()).await;
    assert_eq!(operation(fixture).await.state, OperationState::Completed);
    let facts = published(fixture).await;
    let repair_run = second.run_id.to_string();
    assert!(
        facts
            .iter()
            .all(|fact| json!(fact)["provenance"]["work_run_id"] == repair_run.as_str()),
        "nothing is published from the rejected first proposal"
    );
    assert_eq!(provider.counts(), (2, 2));
    facts
}

#[test]
fn a_malformed_original_quote_gets_the_one_charged_repair_and_a_corrected_repair_publishes_both_claims(
) {
    isolated("a_malformed_original_quote_gets_the_one_charged_repair_and_a_corrected_repair_publishes_both_claims");
}

fn case_a_malformed_original_quote_gets_the_one_charged_repair_and_a_corrected_repair_publishes_both_claims(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        // The repair proposal quotes the text exactly; both claims are
        // verified and supported.
        let case = Box::pin(malformed_first_proposal(
            vec![Reply::Output(gauge.proposal_of(&gauge.supported()))],
            vec![verdicts(&[(0, true), (1, true)], true)],
        ))
        .await;
        let facts = Box::pin(repair_and_publish(&case)).await;
        assert_published(&case.gauge, &case.gauge.supported(), &facts);
    });
}

#[test]
fn a_quote_still_malformed_in_the_repair_is_dropped_and_only_the_valid_claim_is_published() {
    isolated(
        "a_quote_still_malformed_in_the_repair_is_dropped_and_only_the_valid_claim_is_published",
    );
}

fn case_a_quote_still_malformed_in_the_repair_is_dropped_and_only_the_valid_claim_is_published() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        // The repair proposal repeats the malformed quote. Under the
        // dropping policy the repair keeps only claims with a receipt.
        let case = Box::pin(malformed_first_proposal(
            vec![Reply::Output(malformed_mixed(&gauge))],
            vec![verdicts(&[(0, true)], true)],
        ))
        .await;
        let facts = Box::pin(repair_and_publish(&case)).await;
        let valid = case.gauge.supported()[0];
        assert_eq!(facts.len(), 1, "nothing of the malformed claim: {facts:?}");
        let claim = &case.gauge.claims()[valid];
        assert_eq!(claim["subject_text"], facts[0].subject_text.as_str());
        assert_eq!(
            Some(&claim["object_literal"]["value"]),
            facts[0].object_literal.as_ref()
        );
        let (start, end) = span(claim);
        assert_eq!(
            usize::try_from(facts[0].evidence.start).expect("offset"),
            start
        );
        assert_eq!(usize::try_from(facts[0].evidence.end).expect("offset"), end);
    });
}

/// After the rejection, the rejected artifact is damaged in `damage`. The
/// next attempt must fail terminally without asking any model.
///
/// A run records a fingerprint of the proposal it rejected, and a changed
/// rejected proposal is refused on that fingerprint before anything else
/// (`grounding_repair_exhausted`). With `refresh_rejection` the recorded
/// fingerprint is rewritten to match the damaged artifact, so that the
/// check behind it decides.
async fn damaged_rejection_is_terminal(
    damage: impl FnOnce(&mut WorkArtifact),
    refresh_rejection: bool,
    expected_reason: &str,
) {
    let case = Box::pin(malformed_first_proposal(Vec::new(), Vec::new())).await;
    let mut rejected = case.first.candidate(&case.fixture).await;
    damage(&mut rejected);
    if refresh_rejection {
        let runs = WorkRunRepository::new(case.fixture.storage.clone());
        let mut run = case.first.run(&case.fixture).await;
        let fingerprint = AssertionValidator::hash_quote(
            &serde_json::to_string(&(
                &rejected.base.id,
                &rejected.work_run,
                &rejected.data,
                &rejected.validation_errors,
            ))
            .expect("rejection fingerprint input"),
        );
        let recorded = run
            .metrics
            .custom
            .get_mut("grounded_extraction_rejection_v1")
            .expect("recorded rejection");
        assert_ne!(recorded["fingerprint"], fingerprint.as_str());
        recorded["fingerprint"] = json!(fingerprint);
        runs.update(case.fixture.space(), &case.first.run_id, run)
            .await
            .expect("rewritten rejection reference");
    }
    let id = rejected.base.id.clone();
    WorkArtifactRepository::new(case.fixture.storage.clone())
        .update(case.fixture.space(), &id, rejected)
        .await
        .expect("damaged rejected artifact");
    let second = Box::pin(StageAttempt::claim(&case.fixture, &case.item, 90)).await;
    let result = Box::pin(second.execute(&case.fixture, &case.extractor)).await;
    let error = result
        .as_ref()
        .expect_err("no repair from a damaged artifact");
    assert_eq!(classify_failure(error), FailureClass::Terminal, "{error:#}");
    assert!(format!("{error:#}").contains(expected_reason), "{error:#}");
    assert_eq!(
        case.provider.counts(),
        (1, 1),
        "the repair is never requested"
    );
    assert_eq!(
        case.extractor.contexts().len(),
        1,
        "the extractor is not entered again"
    );
    assert_eq!(
        Box::pin(second.settle(&case.fixture, result)).await,
        Err(FailureClass::Terminal)
    );
    assert_eq!(
        operation(&case.fixture).await.state,
        OperationState::FailedTerminal
    );
    assert!(published(&case.fixture).await.is_empty());
    assert_eq!(entities(&case.fixture).await, 0);
}

#[test]
fn an_integrity_error_on_the_rejected_proposal_stays_terminal_and_is_never_repaired() {
    isolated("an_integrity_error_on_the_rejected_proposal_stays_terminal_and_is_never_repaired");
}

fn case_an_integrity_error_on_the_rejected_proposal_stays_terminal_and_is_never_repaired() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // The verdict record of the valid claim is rewritten to say invalid
        // evidence too: the payload no longer agrees with the seal.
        Box::pin(damaged_rejection_is_terminal(
            |artifact| {
                artifact.data["_claim_verdicts"][0]["disposition"] = json!("invalid_evidence");
                artifact.data["_claim_verdicts"][0]["evidence_valid"] = json!(false);
                artifact.data["_claim_verdicts"][0]["supported"] = Value::Null;
            },
            true,
            "extraction_integrity:",
        ))
        .await;
    });
}

#[test]
fn damage_outside_the_recorded_invalid_claim_stays_terminal_and_is_never_repaired() {
    isolated("damage_outside_the_recorded_invalid_claim_stays_terminal_and_is_never_repaired");
}

fn case_damage_outside_the_recorded_invalid_claim_stays_terminal_and_is_never_repaired() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // The valid claim's span is moved: its record says its evidence was
        // valid, so the exception for invalid evidence does not cover it,
        // and the row is no longer the claim sealed at its position.
        Box::pin(damaged_rejection_is_terminal(
            |artifact| {
                artifact.data["assertions"][0]["evidence_end"] = json!(12);
            },
            true,
            "extraction_integrity:",
        ))
        .await;
    });
}

#[test]
fn an_authorization_change_on_the_rejected_proposal_stays_terminal_and_is_never_repaired() {
    isolated(
        "an_authorization_change_on_the_rejected_proposal_stays_terminal_and_is_never_repaired",
    );
}

fn case_an_authorization_change_on_the_rejected_proposal_stays_terminal_and_is_never_repaired() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // The artifact leaves its source's authorization partition.
        Box::pin(damaged_rejection_is_terminal(
            |artifact| {
                artifact.base.security.level += 1;
            },
            false,
            "grounding_repair_exhausted",
        ))
        .await;
    });
}

/// Main's behaviour, every setting off: no verdict record exists to vouch
/// for the cleared span, the proposal is not repair input, the first
/// attempt fails terminally and nothing is published.
#[test]
fn a_malformed_original_quote_with_every_setting_off_fails_terminally_without_repair_as_on_main() {
    isolated("a_malformed_original_quote_with_every_setting_off_fails_terminally_without_repair_as_on_main");
}

fn case_a_malformed_original_quote_with_every_setting_off_fails_terminally_without_repair_as_on_main(
) {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let gauge = Gauge::synthetic();
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(true).await,
            true,
            &gauge,
            vec![Reply::Output(malformed_mixed(&gauge))],
            vec![verdicts(&[(0, true)], false)],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        let error = result.as_ref().expect_err("not repair input on main");
        assert_eq!(classify_failure(error), FailureClass::Terminal);
        assert!(
            format!("{error:#}").contains("grounding_repair_exhausted"),
            "{error:#}"
        );
        let rejected = attempt.candidate(&fixture).await;
        assert_eq!(rejected.status, ArtifactStatus::Rejected);
        assert!(verdict_records(&rejected).is_empty());
        assert_eq!(
            Box::pin(attempt.settle(&fixture, result)).await,
            Err(FailureClass::Terminal)
        );
        assert_eq!(
            operation(&fixture).await.state,
            OperationState::FailedTerminal
        );
        assert!(published(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (1, 1));
        assert_eq!(extractor.contexts().len(), 1);
    });
}

// Prompt paths. A source that declares the time of its content states it to
// the extractor in the same words on every prompt path: the agentic prompt
// and the direct prompt, which is used for a large text and as the fallback
// after an agentic run without output.

const SOURCE_TIME: &str = "2026-11-13T15:49:20+00:00";
const SOURCE_TIME_STATED: &str = r#""document_time":"2026-11-13T15:49:20Z""#;

fn source_time() -> chrono::DateTime<Utc> {
    chrono::DateTime::parse_from_rfc3339(SOURCE_TIME)
        .expect("source time")
        .with_timezone(&Utc)
}

/// The size of the synthetic text as the extractor estimates it.
fn kiln_tokens() -> usize {
    KILN_TEXT.len().div_ceil(4)
}

/// The user prompt of an extraction request: every text of its user
/// messages, in order.
fn user_prompt(body: &Value) -> String {
    fn texts(value: &Value, found: &mut Vec<String>) {
        match value {
            Value::String(text) => found.push(text.clone()),
            Value::Array(values) => values.iter().for_each(|value| texts(value, found)),
            Value::Object(values) => values
                .iter()
                .filter(|(key, _)| *key != "role" && *key != "type")
                .for_each(|(_, value)| texts(value, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    for message in body["input"].as_array().expect("request messages") {
        if message["role"] == "user" {
            texts(message, &mut found);
        }
    }
    found.join("\n")
}

/// Whether the request is the direct structured extraction: the agentic
/// request offers tools, the direct one offers none.
fn is_direct(body: &Value) -> bool {
    body.get("tools").is_none()
}

/// Run one extraction of the synthetic fixture to publication, with the
/// direct-extraction threshold at `threshold` tokens and a source dated
/// [`SOURCE_TIME`] or undated. Returns the one extraction request.
async fn extraction_request(threshold: usize, dated: bool) -> Value {
    assert!(
        std::env::var_os(CASE_ENV).is_some(),
        "the threshold is changed only in the child process of a gauge case"
    );
    std::env::set_var(DIRECT_THRESHOLD, threshold.to_string());
    let gauge = Gauge::synthetic();
    let kept = gauge.supported();
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start_at(
        memory(true).await,
        true,
        &gauge,
        vec![Reply::Output(gauge.proposal_of(&kept))],
        vec![verdicts(&BOTH_SUPPORTED, true)],
        dated.then(source_time),
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert!(result.is_ok(), "the proposal stages: {result:?}");
    assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
    Box::pin(fixture.finish_publication()).await;
    assert_eq!(operation(&fixture).await.state, OperationState::Completed);
    assert_published(&gauge, &kept, &published(&fixture).await);
    assert_eq!(provider.counts(), (1, 1));
    assert_eq!(provider.remaining(), (0, 0));
    provider.calls_of(Role::Extraction).remove(0).body
}

/// A text at the direct-extraction threshold is extracted with the direct
/// prompt, one token below it with the agentic prompt. Both state the
/// source's declared time once, in the same words, and neither states a
/// time for a source that declares none. The claims are published on both
/// paths.
#[test]
fn the_source_timestamp_is_stated_on_the_large_text_direct_prompt_as_on_the_agentic_prompt() {
    isolated(
        "the_source_timestamp_is_stated_on_the_large_text_direct_prompt_as_on_the_agentic_prompt",
    );
}

fn case_the_source_timestamp_is_stated_on_the_large_text_direct_prompt_as_on_the_agentic_prompt() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let large = Box::pin(extraction_request(kiln_tokens(), true)).await;
        assert!(is_direct(&large), "at the threshold: the direct prompt");
        let agentic = Box::pin(extraction_request(kiln_tokens() + 1, true)).await;
        assert!(
            !is_direct(&agentic),
            "below the threshold: the agentic prompt"
        );
        for (path, body) in [("direct", &large), ("agentic", &agentic)] {
            let prompt = user_prompt(body);
            assert!(
                prompt.contains(KILN_TEXT),
                "{path}: the text is in the prompt"
            );
            assert_eq!(
                prompt.matches(SOURCE_TIME_STATED).count(),
                1,
                "{path}: the declared time is stated once"
            );
            assert_eq!(prompt.matches(r#""document_time":"#).count(), 1, "{path}");
            assert!(
                prompt.contains(r#""document_time_basis":"authored""#),
                "{path}"
            );
        }
        assert_ne!(user_prompt(&large), user_prompt(&agentic));

        for (path, threshold) in [("direct", kiln_tokens()), ("agentic", kiln_tokens() + 1)] {
            let undated = Box::pin(extraction_request(threshold, false)).await;
            assert_eq!(is_direct(&undated), path == "direct", "{path}");
            assert!(
                user_prompt(&undated).contains(r#""document_time":null"#),
                "{path}: no time is stated for a source that declares none"
            );
        }
    });
}

// The blank-answer case. The extractor has a fallback for an agentic run
// that ends without output: it asks once more with the direct prompt
// (`agentic_extractor.rs`, `is_empty_agent_output_error`, code
// `output_empty`), and that prompt states the source timestamp (the shared
// builder `direct_prompt_for`, covered by the large-text test above and by
// the unit test `every_prompt_path_states_the_source_timestamp_the_same_way`).
//
// What is established here is ONE case: every scripted answer of the
// agentic request is empty. The provider client trims text when it
// classifies visible output and also considers earlier output of the run,
// so this says nothing about an empty answer after earlier turns that
// produced output.

/// Physical agentic requests of one extraction whose every answer is
/// empty: the request and the client's retries.
const EMPTY_ANSWERS: usize = 4;

struct AllEmpty {
    fixture: Fixture,
    provider: ScriptedProvider,
    attempt: StageAttempt,
    result: anyhow::Result<WorkRunMetrics>,
    gauge: Gauge,
}

/// One extraction of a dated source whose agentic request is answered
/// [`EMPTY_ANSWERS`] times with an empty text; a valid proposal and its
/// verdicts are scripted behind them for a direct request that could
/// follow. Asserts exactly what was sent: [`EMPTY_ANSWERS`] extraction
/// requests, every one the agentic request stating the source time, no
/// direct request, no verifier request, and the run failed on the empty
/// answer.
async fn all_empty_agentic_answers() -> AllEmpty {
    let gauge = Gauge::synthetic();
    let mut extraction = vec![Reply::Text(String::new()); EMPTY_ANSWERS];
    extraction.push(Reply::Output(gauge.proposal_of(&gauge.supported())));
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start_at(
        memory(true).await,
        true,
        &gauge,
        extraction,
        vec![verdicts(&BOTH_SUPPORTED, false)],
        Some(source_time()),
    ))
    .await;
    let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
    let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
    assert_eq!(
        provider.counts(),
        (EMPTY_ANSWERS, 0),
        "the empty answers and nothing else: no fifth extraction request, no verifier request"
    );
    assert_eq!(
        provider.remaining(),
        (1, 1),
        "the scripted proposal and its verdicts were never asked for"
    );
    let asked = provider.calls_of(Role::Extraction);
    for (number, call) in asked.iter().enumerate() {
        assert!(
            !is_direct(&call.body),
            "request {number} is the agentic request"
        );
        assert_eq!(
            call.body, asked[0].body,
            "request {number} repeats the first request"
        );
        assert_eq!(
            user_prompt(&call.body).matches(SOURCE_TIME_STATED).count(),
            1,
            "request {number} states the declared time once"
        );
    }
    let error = result
        .as_ref()
        .expect_err("the run fails on the empty answer");
    assert!(
        format!("{error:#}")
            .contains("LLM completed without user-visible text, images, or tool calls"),
        "{error:#}"
    );
    assert_eq!(classify_failure(error), FailureClass::Terminal);
    assert_eq!(extractor.contexts().len(), 1, "one extraction context");
    AllEmpty {
        fixture,
        provider,
        attempt,
        result,
        gauge,
    }
}

/// Characterization, independent of the opt-in settings (run with every
/// setting off): when all four answers to the agentic request are empty,
/// the extraction stays on the agentic path and fails. Four identical
/// agentic requests are sent and paid, NO direct request follows, the
/// verifier is never asked, the attempt and the operation fail terminally
/// and nothing is staged or published.
#[test]
fn four_all_empty_answers_stay_on_the_agentic_path_and_fail_without_a_direct_request() {
    isolated("four_all_empty_answers_stay_on_the_agentic_path_and_fail_without_a_direct_request");
}

fn case_four_all_empty_answers_stay_on_the_agentic_path_and_fail_without_a_direct_request() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let AllEmpty {
            fixture,
            provider,
            attempt,
            result,
            ..
        } = Box::pin(all_empty_agentic_answers()).await;
        assert_eq!(
            spent(&fixture, &attempt.run_id).await,
            u64::try_from(EMPTY_ANSWERS).expect("small") * provider_script::TOKENS_PER_CALL,
            "every empty answer is paid"
        );
        assert!(WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&attempt.run_id)
            .await
            .expect("run artifacts")
            .iter()
            .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE));
        assert_eq!(
            Box::pin(attempt.settle(&fixture, result)).await,
            Err(FailureClass::Terminal)
        );
        assert_eq!(
            operation(&fixture).await.state,
            OperationState::FailedTerminal
        );
        assert!(published(&fixture).await.is_empty());
        assert_eq!(provider.counts(), (EMPTY_ANSWERS, 0));
    });
}

/// EXPECTED FAILURE, kept as a marker for the all-empty case only. The
/// observation is asserted exactly first (`all_empty_agentic_answers`: four
/// agentic requests, no direct request, the empty-answer error), so this
/// test cannot pass by failing earlier or for another reason: any other
/// panic has another message. Its one expected panic is the statement that
/// the empty-output fallback sent its direct request. When four empty
/// answers do reach the fallback, the exact observation fails first; the
/// test is then to be rewritten: one direct request after the empty
/// answers, stating the time once, and the two claims published.
#[test]
#[should_panic(expected = "after four empty agentic answers the fallback sends one direct request")]
fn expected_failure_four_all_empty_agentic_answers_do_not_reach_the_empty_output_fallback_prompt() {
    isolated("expected_failure_four_all_empty_agentic_answers_do_not_reach_the_empty_output_fallback_prompt");
}

fn case_expected_failure_four_all_empty_agentic_answers_do_not_reach_the_empty_output_fallback_prompt(
) {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let AllEmpty {
            fixture,
            provider,
            attempt,
            result,
            gauge,
        } = Box::pin(all_empty_agentic_answers()).await;
        let direct = provider
            .calls_of(Role::Extraction)
            .iter()
            .filter(|call| is_direct(&call.body))
            .count();
        assert_eq!(
            direct, 1,
            "after four empty agentic answers the fallback sends one direct request"
        );
        assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
        Box::pin(fixture.finish_publication()).await;
        assert_eq!(operation(&fixture).await.state, OperationState::Completed);
        assert_published(&gauge, &gauge.supported(), &published(&fixture).await);
    });
}

// Gates-off control against main. With every setting at its default the
// extraction of the mixed proposal must be main's in every observable
// part: the extraction requests (prompt, schema, parameters), the verifier
// requests (prompt, schema, candidates), the staged artifacts, the run
// metrics and the published rows.

/// `text` with everything that differs between two runs of the same code
/// replaced: record and operation ids, digests that cover them, times and
/// the loopback port.
fn stable(text: &str) -> String {
    const LOOPBACK: &str = "127.0.0.1:";
    const fn id_char(byte: u8) -> bool {
        matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-')
    }
    fn time_len(bytes: &[u8]) -> Option<usize> {
        // YYYY-MM-DDTHH:MM:SS, an optional fraction, then Z or an offset.
        const SHAPE: &[u8] = b"dddd-dd-ddTdd:dd:dd";
        if bytes.len() < SHAPE.len()
            || !SHAPE.iter().zip(bytes).all(|(shape, byte)| match shape {
                b'd' => byte.is_ascii_digit(),
                other => other == byte,
            })
        {
            return None;
        }
        let mut end = SHAPE.len();
        if bytes.get(end) == Some(&b'.') {
            end += 1;
            while bytes.get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
        }
        match bytes.get(end) {
            Some(b'Z') => Some(end + 1),
            Some(b'+') => Some(end + 6),
            _ => Some(end),
        }
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while at < bytes.len() {
        if let Some(len) = time_len(&bytes[at..]) {
            out.push_str("<time>");
            at += len;
            continue;
        }
        let run = bytes[at..]
            .iter()
            .take_while(|byte| id_char(**byte))
            .count();
        if run >= 32 {
            out.push_str("<id>");
            at += run;
            continue;
        }
        if run > 0 {
            out.push_str(&text[at..at + run]);
            at += run;
            continue;
        }
        if text[at..].starts_with(LOOPBACK) {
            out.push_str(LOOPBACK);
            at += LOOPBACK.len();
            while bytes.get(at).is_some_and(u8::is_ascii_digit) {
                at += 1;
            }
            out.push_str("<port>");
            continue;
        }
        let next = text[at..].chars().next().expect("a character");
        out.push(next);
        at += next.len_utf8();
    }
    out
}

/// Everything observable of the gates-off extraction of the mixed
/// proposal: rejected whole, repaired once, published.
async fn gates_off_observation() -> Value {
    let gauge = Gauge::synthetic();
    let kept = gauge.supported();
    let Run {
        fixture,
        provider,
        extractor,
        item,
    } = Box::pin(start(
        memory(true).await,
        true,
        &gauge,
        vec![
            Reply::Output(gauge.proposal.clone()),
            Reply::Output(gauge.proposal_of(&kept)),
        ],
        vec![
            verdicts(&gauge.decisions, false),
            verdicts(&BOTH_SUPPORTED, false),
        ],
    ))
    .await;
    let mut artifacts = Vec::new();
    let mut metrics = Vec::new();
    for (attempt_number, expected) in [(1, Err(FailureClass::Transient)), (2, Ok(()))] {
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        let staged = attempt.candidate(&fixture).await;
        artifacts.push(json!({
            "attempt": attempt_number,
            "status": staged.status,
            "data": staged.data,
            "validation_errors": staged.validation_errors,
        }));
        let custom = attempt.run(&fixture).await.metrics.custom;
        let mut keys: Vec<_> = custom.keys().cloned().collect();
        keys.sort();
        metrics.push(keys);
        assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, expected);
    }
    Box::pin(fixture.finish_publication()).await;
    assert_eq!(provider.counts(), (2, 2));
    let facts = published(&fixture).await;
    assert_published(&gauge, &kept, &facts);
    let mut rows: Vec<Value> = facts
        .iter()
        .map(|fact| {
            let mut row = json!(fact);
            for volatile in ["id", "created_at", "updated_at"] {
                row.as_object_mut().expect("row").remove(volatile);
            }
            row
        })
        .collect();
    rows.sort_by_key(|row| row["predicate_raw"].to_string() + &row["subject_text"].to_string());
    json!({
        "requests": provider
            .calls()
            .iter()
            .map(|call| json!({"path": call.path, "body": call.body}))
            .collect::<Vec<_>>(),
        "artifacts": artifacts,
        "run_metric_keys": metrics,
        "published": rows,
        "events": events(&fixture).await,
    })
}

/// SHA-256 of the normalized default extraction capture with qualified
/// source clocks, task classification, and the 0.9.40 provider wire format.
/// The verifier has no tools and the extractor has only `read_text_range`.
/// Use `RECALL_GATES_OFF_CAPTURE` to compare the full wire and stored values.
const EXPECTED_GATES_OFF_OBSERVATION: &str =
    "64f4a830dbcbdefc27fc215f4aa9629a7c505ee55c36eee5bbb33d1faa348d6b";

/// With every setting at its default, both extraction requests, both
/// verifier requests (prompt, schema, candidates, parameters), the rejected
/// and the validated artifact, the metric keys of both runs, the published
/// rows and the timeline match the default extraction contract.
#[test]
fn with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains() {
    isolated("with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains");
}

fn case_with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| async {
        let observed = stable(
            &serde_json::to_string_pretty(&Box::pin(gates_off_observation()).await)
                .expect("observation"),
        );
        if let Some(path) = std::env::var_os("RECALL_GATES_OFF_CAPTURE") {
            std::fs::write(path, &observed).expect("capture file");
        }
        // Nothing of the new contract is in it.
        for absent in [
            "request_id",
            "_claim_verdicts",
            "extraction_verdict_seals",
            "Also decide occurrence",
            "local_timezone",
        ] {
            assert!(
                !observed.contains(absent),
                "{absent} with every setting off"
            );
        }
        assert_eq!(
            AssertionValidator::hash_quote(&observed),
            EXPECTED_GATES_OFF_OBSERVATION,
            "the gates-off observation differs from the default extraction contract"
        );
    });
}

// The governed provider boundary. The verifier is reached through the real
// governed client of each provider binding: the `OpenAI` wire
// (`/responses`, the embedded store's space) and the Anthropic wire
// (`/messages`, the native store's space). A correlated verification
// request carries no structured-output slot, so no adapter can validate or
// repair the reply before the echo is checked, and one allowance of three
// physical requests per batch covers every form of malformed output.

/// The settings a correlated verification runs under, with and without the
/// occurrence rule, and both provider bindings.
fn governed_cases() -> [(&'static [(&'static str, &'static str)], bool); 4] {
    [
        (&OPT_IN, true),
        (&OPT_IN, false),
        (&NO_OCCURRENCE_RULE, true),
        (&NO_OCCURRENCE_RULE, false),
    ]
}

/// The verification request as it left the governed client. Correlated: it
/// carries its `request_id` and no structured-output slot of either wire
/// (`text.format`, `output_config`, `response_format`, a forced tool) and
/// no schema section in the system text. All-default: no id, and the
/// schema section the agent adds for a structured output.
fn assert_verifier_wire(call: &provider_script::Call, correlated: bool, embedded: bool) {
    assert_eq!(call.method, "POST");
    assert!(
        call.path
            .ends_with(if embedded { "/responses" } else { "/messages" }),
        "{}",
        call.path
    );
    let body = &call.body;
    assert!(body["text"].get("format").is_none(), "{body}");
    for slot in ["output_config", "response_format", "tools", "tool_choice"] {
        assert!(
            body.get(slot).is_none(),
            "{slot} in the verification request"
        );
    }
    let schema_section = provider_script::contains_text(body, "<structured_output>");
    if correlated {
        assert!(call.request_id.is_some(), "the request carries its id");
        assert!(provider_script::names_field(body, "request_id"));
        assert!(!schema_section, "no output schema travels with the request");
    } else {
        assert!(call.request_id.is_none());
        assert!(!provider_script::names_field(body, "request_id"));
        assert!(schema_section, "the all-default request keeps its schema");
    }
}

/// One usage ledger entry per physical verification request of `run`, each
/// with its own call id, the authorization of the support verification
/// binding it was sent under, and complete usage.
async fn assert_verification_accounting(fixture: &Fixture, run: &RecordId, requests: usize) {
    let receipts: Vec<Value> = ProviderUsageRepository::new(fixture.storage.clone())
        .for_scope(fixture.space(), &run.to_string())
        .await
        .expect("provider call receipts")
        .iter()
        .map(|receipt| json!(receipt))
        .filter(|receipt| receipt["provenance"]["operation"] == "support_verification")
        .collect();
    assert_eq!(receipts.len(), requests, "{receipts:?}");
    let mut calls: Vec<_> = receipts
        .iter()
        .map(|receipt| receipt["call_id"].to_string())
        .collect();
    calls.sort();
    calls.dedup();
    assert_eq!(calls.len(), requests, "every request has its own entry");
    for receipt in &receipts {
        assert_eq!(receipt["scope_id"], run.to_string());
        assert!(receipt["provenance"]["binding_id"]
            .as_str()
            .is_some_and(|binding| binding.ends_with("-SupportVerification")));
        assert!(receipt["provenance"]["profile_id"].is_string());
        assert!(receipt["attempt"]["lease_token"].is_string());
        assert_eq!(receipt["usage_complete"], true);
        assert_eq!(
            receipt["input_tokens"],
            provider_script::INPUT_TOKENS_PER_CALL
        );
        assert_eq!(
            receipt["output_tokens"],
            provider_script::OUTPUT_TOKENS_PER_CALL
        );
    }
}

/// Script 1. The first reply is a recognizable verdict envelope with the
/// id of another request, malformed decisions and an extra member; a valid
/// matching reply is queued second. On both provider bindings and in both
/// occurrence settings: exactly one verification request, a terminal
/// `support_protocol_failure` naming the id of another request on the
/// original attempt, the second reply never requested, nothing applied.
#[test]
fn a_foreign_echo_with_an_extra_member_stops_on_the_first_response_behind_both_governed_clients() {
    isolated("a_foreign_echo_with_an_extra_member_stops_on_the_first_response_behind_both_governed_clients");
}

fn case_a_foreign_echo_with_an_extra_member_stops_on_the_first_response_behind_both_governed_clients(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        for (values, embedded) in governed_cases() {
            Settings::switch(values);
            let rule = occurrence_rule(values);
            Box::pin(stops_on_the_first_response_of(
                &format!("embedded {embedded}, occurrence rule {rule}"),
                rule,
                embedded,
                Reply::Verbatim(json!({
                    "request_id": "other",
                    "decisions": [{"index": 0}],
                    "extra": true
                })),
                "the id of another request",
            ))
            .await;
        }
    });
}

/// Script 2. Malformed output of both forms shares ONE allowance of three
/// physical requests per batch: [not a verdict envelope (an array), a
/// matching echo with malformed decisions, an array again, a matching echo
/// with malformed decisions, a matching echo with valid decisions]. On
/// both provider bindings and in both occurrence settings: exactly three
/// verification requests under the same id, three usage entries, then
/// `structured_output_invalid`; replies four and five are not requested by
/// this attempt, nothing is staged, and the node gets the one fresh
/// extraction, which is a first proposal with its own id and allowance.
#[test]
fn both_forms_of_malformed_verifier_output_share_one_allowance_of_three_requests_behind_both_governed_clients(
) {
    isolated("both_forms_of_malformed_verifier_output_share_one_allowance_of_three_requests_behind_both_governed_clients");
}

fn case_both_forms_of_malformed_verifier_output_share_one_allowance_of_three_requests_behind_both_governed_clients(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        for (values, embedded) in governed_cases() {
            Settings::switch(values);
            let rule = occurrence_rule(values);
            let name = format!("embedded {embedded}, occurrence rule {rule}");
            let gauge = Gauge::synthetic();
            let kept = gauge.supported();
            let array = || {
                let Reply::Output(valid) = verdicts(&BOTH_SUPPORTED, rule) else {
                    unreachable!("verdicts are an output");
                };
                Reply::Verbatim(valid["decisions"].clone())
            };
            // `Reply::Output` echoes the id of the request it answers.
            let malformed = || Reply::Output(json!({"decisions": [{"index": 0}]}));
            let Run {
                fixture,
                provider,
                extractor,
                item,
            } = Box::pin(start(
                memory(embedded).await,
                embedded,
                &gauge,
                vec![
                    Reply::Output(gauge.proposal_of(&kept)),
                    Reply::Output(gauge.proposal_of(&kept)),
                ],
                vec![
                    array(),
                    malformed(),
                    array(),
                    malformed(),
                    verdicts(&BOTH_SUPPORTED, rule),
                ],
            ))
            .await;
            let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
            let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
            assert_eq!(
                provider.calls_of(Role::Support).len(),
                3,
                "{name}: exactly three verification requests"
            );
            assert_eq!(provider.counts(), (1, 3), "{name}");
            assert_eq!(
                provider.remaining(),
                (1, 2),
                "{name}: replies four and five are not requested"
            );
            let asked = provider.calls_of(Role::Support);
            let sent = asked[0].request_id.clone().expect("a correlated request");
            for call in &asked {
                assert_verifier_wire(call, true, embedded);
                assert_eq!(call.request_id.as_ref(), Some(&sent), "{name}: one request");
            }
            Box::pin(assert_verification_accounting(&fixture, &attempt.run_id, 3)).await;
            let error = result.as_ref().expect_err("the allowance is spent");
            assert!(
                !format!("{error:#}").contains("support_protocol_failure"),
                "{name}: {error:#}"
            );
            assert_eq!(classify_failure(error), FailureClass::Transient, "{name}");
            let custom = attempt.run(&fixture).await.metrics.custom;
            assert_eq!(
                custom["grounded_extraction_node_failure_v1"]["code"], "structured_output_invalid",
                "{name}"
            );
            assert!(!custom.contains_key("grounded_extraction_rejection_v1"));
            assert!(!custom.contains_key("extraction_verdict_seals"));
            assert!(
                WorkArtifactRepository::new(fixture.storage.clone())
                    .find_by_work_run(&attempt.run_id)
                    .await
                    .expect("run artifacts")
                    .iter()
                    .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
                "{name}: nothing is staged"
            );
            assert_eq!(
                Box::pin(attempt.settle(&fixture, result)).await,
                Err(FailureClass::Transient),
                "{name}"
            );
            assert!(published(&fixture).await.is_empty(), "{name}");

            // The one fresh extraction: a first proposal, its own id, its
            // own allowance (one malformed reply, then the valid one).
            let fresh = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
            assert_eq!(fresh.item.attempts, 2, "{name}");
            let result = Box::pin(fresh.execute(&fixture, &extractor)).await;
            assert!(
                result.is_ok(),
                "{name}: the fresh attempt stages: {result:?}"
            );
            assert_eq!(
                extractor
                    .contexts()
                    .iter()
                    .map(|(_, repair)| *repair)
                    .collect::<Vec<_>>(),
                [false, false],
                "{name}: a fresh first proposal, not a repair"
            );
            assert_eq!(provider.counts(), (2, 5), "{name}");
            let later = provider.calls_of(Role::Support);
            assert_ne!(later[3].request_id.as_ref(), Some(&sent), "{name}");
            assert_eq!(later[3].request_id, later[4].request_id, "{name}");
            Box::pin(assert_verification_accounting(&fixture, &fresh.run_id, 2)).await;
            assert_eq!(Box::pin(fresh.settle(&fixture, result)).await, Ok(()));
            Box::pin(fixture.finish_publication()).await;
            assert_eq!(
                operation(&fixture).await.state,
                OperationState::Completed,
                "{name}"
            );
            assert_published(&gauge, &kept, &published(&fixture).await);
            assert_eq!(provider.remaining(), (0, 0), "{name}");
        }
    });
}

/// Controls behind both governed clients. A matching echo with valid
/// decisions is committed after one verification request. An empty reply
/// followed by the valid one is committed after two, and that is the same
/// with every setting off: the client's repeat of an empty call is one
/// more physical request, with its own usage entry, in both modes. The
/// all-default request keeps the bare candidate list, no id and its schema.
#[test]
fn a_valid_verifier_reply_commits_after_one_request_and_after_an_empty_reply_after_two_as_with_every_setting_off(
) {
    isolated("a_valid_verifier_reply_commits_after_one_request_and_after_an_empty_reply_after_two_as_with_every_setting_off");
}

fn case_a_valid_verifier_reply_commits_after_one_request_and_after_an_empty_reply_after_two_as_with_every_setting_off(
) {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        let mut cases: Vec<_> = governed_cases().into_iter().collect();
        cases.push((&GATES_OFF, true));
        cases.push((&GATES_OFF, false));
        for (values, embedded) in cases {
            for empty_first in [false, true] {
                Settings::switch(values);
                let rule = occurrence_rule(values);
                let correlated = !values.is_empty();
                let name = format!(
                    "embedded {embedded}, correlated {correlated}, occurrence rule {rule}, empty first {empty_first}"
                );
                let requests = if empty_first { 2 } else { 1 };
                let gauge = Gauge::synthetic();
                let kept = gauge.supported();
                let mut support = vec![verdicts(&BOTH_SUPPORTED, rule)];
                if empty_first {
                    support.insert(0, Reply::Text(String::new()));
                }
                let Run {
                    fixture,
                    provider,
                    extractor,
                    item,
                } = Box::pin(start(
                    memory(embedded).await,
                    embedded,
                    &gauge,
                    vec![Reply::Output(gauge.proposal_of(&kept))],
                    support,
                ))
                .await;
                let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
                let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
                assert!(result.is_ok(), "{name}: {result:?}");
                assert_eq!(provider.counts(), (1, requests), "{name}");
                let asked = provider.calls_of(Role::Support);
                for call in &asked {
                    assert_verifier_wire(call, correlated, embedded);
                    assert_eq!(call.request_id, asked[0].request_id, "{name}");
                    assert_eq!(
                        call.support_input.is_none(),
                        !correlated,
                        "{name}: the bare list only with every setting off"
                    );
                }
                Box::pin(assert_verification_accounting(
                    &fixture,
                    &attempt.run_id,
                    requests,
                ))
                .await;
                assert_eq!(
                    attempt.candidate(&fixture).await.status,
                    ArtifactStatus::Validated,
                    "{name}"
                );
                assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
                Box::pin(fixture.finish_publication()).await;
                assert_eq!(
                    operation(&fixture).await.state,
                    OperationState::Completed,
                    "{name}"
                );
                assert_published(&gauge, &kept, &published(&fixture).await);
                assert_eq!(provider.counts(), (1, requests), "{name}");
                assert_eq!(provider.remaining(), (0, 0), "{name}");
            }
        }
    });
}

/// Scripts with an empty verifier response inside the allowance of three
/// physical requests per batch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum EmptyScript {
    /// [an array, an empty response, a valid matching verdict]: accepted
    /// on the third request.
    AcceptedThird,
    /// [an array, a matching echo with malformed decisions, an empty
    /// response, a valid matching verdict]: the empty third response
    /// spends the last request after malformed output.
    AfterMalformed,
    /// [empty, empty, empty, a valid matching verdict]: the provider never
    /// answers within the allowance.
    OnlyEmpty,
}

/// Run `script` on both provider bindings and in both occurrence settings
/// and count the actual sends: never more than three, one usage entry per
/// send, all under one request id. A valid reply that would be the fourth
/// request is never requested and nothing of the batch is accepted.
async fn an_empty_response_counts_against_the_allowance(script: EmptyScript) {
    for (values, embedded) in governed_cases() {
        Settings::switch(values);
        let rule = occurrence_rule(values);
        let name = format!("{script:?}, embedded {embedded}, occurrence rule {rule}");
        let gauge = Gauge::synthetic();
        let kept = gauge.supported();
        let Reply::Output(valid) = verdicts(&BOTH_SUPPORTED, rule) else {
            unreachable!("verdicts are an output");
        };
        let array = Reply::Verbatim(valid["decisions"].clone());
        let empty = || Reply::Text(String::new());
        let support = match script {
            EmptyScript::AcceptedThird => vec![array, empty(), Reply::Output(valid)],
            EmptyScript::AfterMalformed => vec![
                array,
                // `Reply::Output` echoes the id of the request it answers.
                Reply::Output(json!({"decisions": [{"index": 0}]})),
                empty(),
                Reply::Output(valid),
            ],
            EmptyScript::OnlyEmpty => vec![empty(), empty(), empty(), Reply::Output(valid)],
        };
        let Run {
            fixture,
            provider,
            extractor,
            item,
        } = Box::pin(start(
            memory(embedded).await,
            embedded,
            &gauge,
            vec![
                Reply::Output(gauge.proposal_of(&kept)),
                Reply::Output(gauge.proposal_of(&kept)),
            ],
            support,
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        let asked = provider.calls_of(Role::Support);
        assert!(
            asked.len() <= 3,
            "{name}: at most three verification requests, {} were sent",
            asked.len()
        );
        assert_eq!(asked.len(), 3, "{name}");
        for call in &asked {
            assert_verifier_wire(call, true, embedded);
            assert_eq!(call.request_id, asked[0].request_id, "{name}: one request");
        }
        Box::pin(assert_verification_accounting(&fixture, &attempt.run_id, 3)).await;
        if script == EmptyScript::AcceptedThird {
            assert!(result.is_ok(), "{name}: accepted on the third: {result:?}");
            assert_eq!(provider.remaining(), (1, 0), "{name}");
            assert_eq!(
                attempt.candidate(&fixture).await.status,
                ArtifactStatus::Validated,
                "{name}"
            );
            assert_eq!(Box::pin(attempt.settle(&fixture, result)).await, Ok(()));
            Box::pin(fixture.finish_publication()).await;
            assert_eq!(
                operation(&fixture).await.state,
                OperationState::Completed,
                "{name}"
            );
            assert_published(&gauge, &kept, &published(&fixture).await);
            assert_eq!(provider.counts(), (1, 3), "{name}");
            continue;
        }
        assert_eq!(
            provider.remaining(),
            (1, 1),
            "{name}: the valid fourth reply is never requested"
        );
        let error = result.as_ref().expect_err("the allowance is spent");
        assert!(
            !format!("{error:#}").contains("support_protocol_failure"),
            "{name}: {error:#}"
        );
        // No accepted record and no receipt on a claim: nothing is staged.
        assert!(
            WorkArtifactRepository::new(fixture.storage.clone())
                .find_by_work_run(&attempt.run_id)
                .await
                .expect("run artifacts")
                .iter()
                .all(|artifact| artifact.artifact_type != KNOWLEDGE_CANDIDATES_ARTIFACT_TYPE),
            "{name}: nothing is staged"
        );
        let custom = attempt.run(&fixture).await.metrics.custom;
        assert!(!custom.contains_key("extraction_verdict_seals"), "{name}");
        assert!(
            !custom.contains_key("grounded_extraction_rejection_v1"),
            "{name}"
        );
        assert!(published(&fixture).await.is_empty(), "{name}");
        assert_eq!(provider.counts(), (1, 3), "{name}");
        match script {
            EmptyScript::AfterMalformed => {
                // An empty response that ends the allowance after
                // malformed output on the batch is invalid structured
                // output: the node gets the one fresh extraction.
                assert_eq!(classify_failure(error), FailureClass::Transient, "{name}");
                assert_eq!(
                    custom["grounded_extraction_node_failure_v1"]["code"],
                    "structured_output_invalid",
                    "{name}"
                );
                assert_eq!(
                    Box::pin(attempt.settle(&fixture, result)).await,
                    Err(FailureClass::Transient),
                    "{name}"
                );
                assert_eq!(
                    operation(&fixture).await.state,
                    OperationState::FailedRetryable,
                    "{name}"
                );
                let fresh = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
                let result = Box::pin(fresh.execute(&fixture, &extractor)).await;
                assert!(
                    result.is_ok(),
                    "{name}: the fresh attempt stages: {result:?}"
                );
                assert_eq!(
                    extractor
                        .contexts()
                        .iter()
                        .map(|(_, repair)| *repair)
                        .collect::<Vec<_>>(),
                    [false, false],
                    "{name}: a fresh first proposal, not a repair"
                );
                assert_eq!(provider.counts(), (2, 4), "{name}");
                assert_ne!(
                    provider.calls_of(Role::Support)[3].request_id,
                    asked[0].request_id,
                    "{name}: the valid reply answers another request, of another batch"
                );
                Box::pin(assert_verification_accounting(&fixture, &fresh.run_id, 1)).await;
                assert_eq!(Box::pin(fresh.settle(&fixture, result)).await, Ok(()));
                Box::pin(fixture.finish_publication()).await;
                assert_eq!(
                    operation(&fixture).await.state,
                    OperationState::Completed,
                    "{name}"
                );
                let facts = published(&fixture).await;
                assert_published(&gauge, &kept, &facts);
                let run = fresh.run_id.to_string();
                assert!(
                    facts
                        .iter()
                        .all(|fact| json!(fact)["provenance"]["work_run_id"] == run.as_str()),
                    "{name}: nothing is published from the spent batch"
                );
                assert_eq!(provider.remaining(), (0, 0), "{name}");
            }
            EmptyScript::OnlyEmpty => {
                // The provider never answered: a provider failure, not a
                // failure of the node's content.
                let diagnostic =
                    crate::runtime::failure_diagnostic::FailureDiagnostic::from_error(error);
                assert_eq!(
                    (diagnostic.stage, diagnostic.code),
                    ("support_agent_run", "provider_retries_exhausted"),
                    "{name}"
                );
                assert_eq!(classify_failure(error), FailureClass::Terminal, "{name}");
                assert!(
                    !custom.contains_key("grounded_extraction_node_failure_v1"),
                    "{name}"
                );
                assert_eq!(
                    Box::pin(attempt.settle(&fixture, result)).await,
                    Err(FailureClass::Terminal),
                    "{name}"
                );
                assert_eq!(
                    operation(&fixture).await.state,
                    OperationState::FailedTerminal,
                    "{name}"
                );
                assert_eq!(extractor.contexts().len(), 1, "{name}");
                assert_eq!(provider.counts(), (1, 3), "{name}");
                assert_eq!(provider.remaining(), (1, 1), "{name}");
            }
            EmptyScript::AcceptedThird => unreachable!("handled above"),
        }
    }
}

/// [an array, an empty response, a valid matching verdict]: accepted on
/// the third request and committed.
#[test]
fn a_valid_verdict_after_an_array_and_an_empty_response_is_accepted_on_the_third_request() {
    isolated(
        "a_valid_verdict_after_an_array_and_an_empty_response_is_accepted_on_the_third_request",
    );
}

fn case_a_valid_verdict_after_an_array_and_an_empty_response_is_accepted_on_the_third_request() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(an_empty_response_counts_against_the_allowance(
            EmptyScript::AcceptedThird,
        ))
    });
}

/// [an array, a matching echo with malformed decisions, an empty response,
/// a valid matching verdict]: exactly three sends. With one request left
/// the client may not repeat the empty response, so the valid fourth reply
/// is never requested by this batch and nothing of it is accepted. The
/// spent allowance is `structured_output_invalid`; the node's one fresh
/// extraction then asks under a new id and publishes.
#[test]
fn an_empty_third_response_spends_the_allowance_and_the_valid_fourth_reply_is_never_requested() {
    isolated("an_empty_third_response_spends_the_allowance_and_the_valid_fourth_reply_is_never_requested");
}

fn case_an_empty_third_response_spends_the_allowance_and_the_valid_fourth_reply_is_never_requested()
{
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(an_empty_response_counts_against_the_allowance(
            EmptyScript::AfterMalformed,
        ))
    });
}

/// [empty, empty, empty, a valid matching verdict]: exactly three sends,
/// the fourth reply unused, and a terminal provider failure
/// (`provider_retries_exhausted`), not a failure of the node's content.
#[test]
fn three_empty_verifier_responses_spend_the_allowance_as_a_provider_failure() {
    isolated("three_empty_verifier_responses_spend_the_allowance_as_a_provider_failure");
}

fn case_three_empty_verifier_responses_spend_the_allowance_as_a_provider_failure() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| {
        Box::pin(an_empty_response_counts_against_the_allowance(
            EmptyScript::OnlyEmpty,
        ))
    });
}

// Isolation. While a case holds the opt-in settings in its child process,
// a reader of the settings in THIS process, which every other test of the
// binary shares under `cargo test`, reads what the process was started
// with.

/// What a default-settings reader of this process sees: the production
/// snapshot of the three verification settings and the zone, and the
/// direct-extraction threshold setting.
fn process_settings() -> (
    elephant_pipeline::extraction::VerificationSnapshot,
    Option<std::ffi::OsString>,
) {
    (
        elephant_pipeline::extraction::VerificationSnapshot::from_env()
            .expect("the settings of this process"),
        std::env::var_os(DIRECT_THRESHOLD),
    )
}

/// The case of the isolation test: apply the opt-in settings and the
/// threshold, switch them as the restart cases do, prove with the
/// production reader that they are in force here, say so, and hold them
/// until the parent closes this process's input.
fn case_holds_the_opt_in_settings_until_released() {
    use std::io::{BufRead, Write};
    let _settings = Settings::apply(&GATES_OFF);
    Settings::switch(&OPT_IN);
    std::env::set_var(DIRECT_THRESHOLD, "1");
    let (held, threshold) = process_settings();
    assert_eq!(json!(held)["evidence_context"], "document");
    assert_eq!(json!(held)["unsupported_claims"], "drop");
    assert!(held.occurrence_rule);
    assert_eq!(held.local_timezone.as_deref(), Some("Europe/Stockholm"));
    assert!(held.sealed_format());
    assert_eq!(threshold.as_deref(), Some(std::ffi::OsStr::new("1")));
    println!("{HOLDING}");
    std::io::stdout().flush().expect("holding line");
    let mut released = String::new();
    let _ = std::io::stdin().lock().read_line(&mut released);
}

/// The line the holding case prints once its settings are in force.
const HOLDING: &str = "gauge case holds the opt-in settings";

/// While a gauge case is active with the opt-in settings (applied,
/// switched and with the prompt threshold set), a default-settings reader
/// in this process observes exactly what it observed before and observes
/// afterwards; when the process was started without any of the settings
/// that is quote, reject, no occurrence rule, no zone and no threshold.
#[test]
fn a_gauge_case_holding_the_opt_in_settings_is_invisible_to_a_reader_in_the_same_test_process() {
    use std::io::BufRead;
    let before = process_settings();
    let started_clean = GATES.iter().all(|name| std::env::var_os(name).is_none());
    let dispatcher = format!(
        "{}::gauge_case_in_child_process",
        module_path!()
            .split_once("::")
            .expect("module inside the crate")
            .1
    );
    let mut child = std::process::Command::new(std::env::current_exe().expect("this test binary"));
    child
        .args(["--exact", &dispatcher, "--nocapture", "--test-threads", "1"])
        .env(CASE_ENV, "holds_the_opt_in_settings_until_released")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    for setting in GATES {
        child.env_remove(setting);
    }
    let mut child = child.spawn().expect("holding gauge case");
    // The case's output, read on a thread so that a case that never holds
    // its settings ends this test instead of blocking it.
    let mut output = std::io::BufReader::new(child.stdout.take().expect("case output"));
    let (lines, read) = std::sync::mpsc::channel::<String>();
    let reader = std::thread::spawn(move || {
        let mut line = String::new();
        while output.read_line(&mut line).is_ok_and(|read| read > 0) {
            if lines.send(std::mem::take(&mut line)).is_err() {
                break;
            }
        }
    });
    let mut seen = String::new();
    let mut holding = false;
    while let Ok(line) = read.recv_timeout(std::time::Duration::from_secs(120)) {
        seen.push_str(&line);
        // The test harness prints the name of the running test first, on
        // the same line.
        if line.contains(HOLDING) {
            holding = true;
            break;
        }
    }
    if !holding {
        let _ = child.kill();
        let _ = child.wait();
        panic!("the case never held its settings:\n{seen}");
    }

    // The case is active with document, drop, the occurrence rule, a zone
    // and the threshold. This process still reads its own settings.
    let during = process_settings();
    assert_eq!(during, before, "a reader of this process sees no change");
    if started_clean {
        let (snapshot, threshold) = &during;
        assert_eq!(json!(snapshot)["evidence_context"], "quote");
        assert_eq!(json!(snapshot)["unsupported_claims"], "reject");
        assert!(!snapshot.occurrence_rule);
        assert_eq!(snapshot.local_timezone, None);
        assert!(!snapshot.sealed_format(), "the all-default contract");
        assert_eq!(threshold, &None);
    }

    drop(child.stdin.take());
    let status = child.wait().expect("holding gauge case ends");
    reader.join().expect("case output reader");
    let rest: String = read.try_iter().collect();
    assert!(status.success(), "{seen}{rest}");
    assert!(rest.contains("test result: ok. 1 passed"), "{seen}{rest}");
    assert_eq!(process_settings(), before, "and none after the case ended");
}

/// Every case of this module by the name of its test.
const CASES: &[(&str, fn())] = &[
    ("mixed_gauge_publishes_exactly_the_two_supported_claims_and_keeps_them_across_replay_restart_and_withdrawal", case_mixed_gauge_publishes_exactly_the_two_supported_claims_and_keeps_them_across_replay_restart_and_withdrawal),
    ("mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store", case_mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store),
    ("mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main", case_mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main),
    ("all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends", case_all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends),
    ("all_negative_gauge_with_every_setting_off_is_repaired_once_and_withheld_as_on_main", case_all_negative_gauge_with_every_setting_off_is_repaired_once_and_withheld_as_on_main),
    ("duplicate_foreign_or_missing_verifier_index_publishes_nothing", case_duplicate_foreign_or_missing_verifier_index_publishes_nothing),
    ("duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off", case_duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off),
    ("a_verifier_response_with_the_id_of_another_request_is_refused_and_publishes_nothing", case_a_verifier_response_with_the_id_of_another_request_is_refused_and_publishes_nothing),
    ("a_missing_or_unusable_request_id_stops_on_the_first_verifier_response", case_a_missing_or_unusable_request_id_stops_on_the_first_verifier_response),
    ("a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response", case_a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response),
    ("a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response_without_the_occurrence_rule", case_a_bad_echo_with_invalid_decisions_stops_on_the_first_verifier_response_without_the_occurrence_rule),
    ("the_right_request_id_with_invalid_decisions_keeps_the_structured_output_handling", case_the_right_request_id_with_invalid_decisions_keeps_the_structured_output_handling),
    ("staged_claims_are_promoted_as_recorded_after_a_restart_with_the_same_settings", case_staged_claims_are_promoted_as_recorded_after_a_restart_with_the_same_settings),
    ("claims_staged_under_drop_are_promoted_as_recorded_after_a_restart_with_the_rejecting_policy", case_claims_staged_under_drop_are_promoted_as_recorded_after_a_restart_with_the_rejecting_policy),
    ("claims_verified_with_the_document_are_promoted_as_recorded_after_a_restart_with_the_quote_context", case_claims_verified_with_the_document_are_promoted_as_recorded_after_a_restart_with_the_quote_context),
    ("claims_staged_under_the_opt_in_settings_are_promoted_as_recorded_after_a_restart_with_every_setting_off", case_claims_staged_under_the_opt_in_settings_are_promoted_as_recorded_after_a_restart_with_every_setting_off),
    ("an_occurrence_refusal_recorded_at_verification_holds_when_the_rule_is_off_at_publication", case_an_occurrence_refusal_recorded_at_verification_holds_when_the_rule_is_off_at_publication),
    ("a_proposal_rejected_under_main_settings_is_repaired_under_main_settings_after_a_restart_with_dropping", case_a_proposal_rejected_under_main_settings_is_repaired_under_main_settings_after_a_restart_with_dropping),
    ("a_repair_owed_under_the_opt_in_settings_runs_under_them_after_a_restart_with_every_setting_off", case_a_repair_owed_under_the_opt_in_settings_runs_under_them_after_a_restart_with_every_setting_off),
    ("withdrawal_during_verification_publishes_nothing_and_a_restore_resurrects_nothing", case_withdrawal_during_verification_publishes_nothing_and_a_restore_resurrects_nothing),
    ("withdrawal_during_verification_publishes_nothing_with_every_setting_off", case_withdrawal_during_verification_publishes_nothing_with_every_setting_off),
    ("expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again", case_expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again),
    ("replacement_during_verification_publishes_only_the_replacement", case_replacement_during_verification_publishes_only_the_replacement),
    ("replacement_during_verification_publishes_only_the_replacement_with_every_setting_off", case_replacement_during_verification_publishes_only_the_replacement_with_every_setting_off),
    ("every_physical_retry_of_one_extraction_draws_on_one_allowance_across_a_crash_and_restart", case_every_physical_retry_of_one_extraction_draws_on_one_allowance_across_a_crash_and_restart),
    ("every_physical_retry_draws_on_one_allowance_across_a_crash_and_restart_with_every_setting_off", case_every_physical_retry_draws_on_one_allowance_across_a_crash_and_restart_with_every_setting_off),
    ("a_repair_is_handed_only_the_tokens_the_first_attempt_left", case_a_repair_is_handed_only_the_tokens_the_first_attempt_left),
    ("a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off", case_a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off),
    ("an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally_as_on_main", case_an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally_as_on_main),
    ("an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally", case_an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally),
    ("an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving", case_an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving),
    ("a_replacement_whose_verdict_records_were_stripped_completes_nothing_and_the_prior_publication_keeps_serving", case_a_replacement_whose_verdict_records_were_stripped_completes_nothing_and_the_prior_publication_keeps_serving),
    ("a_replacement_with_a_row_edited_after_verification_completes_nothing_and_the_prior_publication_keeps_serving", case_a_replacement_with_a_row_edited_after_verification_completes_nothing_and_the_prior_publication_keeps_serving),
    ("a_validated_bundle_not_yet_committed_is_published_as_sealed_after_a_restart_with_other_defaults", case_a_validated_bundle_not_yet_committed_is_published_as_sealed_after_a_restart_with_other_defaults),
    ("a_malformed_original_quote_gets_the_one_charged_repair_and_a_corrected_repair_publishes_both_claims", case_a_malformed_original_quote_gets_the_one_charged_repair_and_a_corrected_repair_publishes_both_claims),
    ("a_quote_still_malformed_in_the_repair_is_dropped_and_only_the_valid_claim_is_published", case_a_quote_still_malformed_in_the_repair_is_dropped_and_only_the_valid_claim_is_published),
    ("an_integrity_error_on_the_rejected_proposal_stays_terminal_and_is_never_repaired", case_an_integrity_error_on_the_rejected_proposal_stays_terminal_and_is_never_repaired),
    ("damage_outside_the_recorded_invalid_claim_stays_terminal_and_is_never_repaired", case_damage_outside_the_recorded_invalid_claim_stays_terminal_and_is_never_repaired),
    ("an_authorization_change_on_the_rejected_proposal_stays_terminal_and_is_never_repaired", case_an_authorization_change_on_the_rejected_proposal_stays_terminal_and_is_never_repaired),
    ("a_malformed_original_quote_with_every_setting_off_fails_terminally_without_repair_as_on_main", case_a_malformed_original_quote_with_every_setting_off_fails_terminally_without_repair_as_on_main),
    ("the_source_timestamp_is_stated_on_the_large_text_direct_prompt_as_on_the_agentic_prompt", case_the_source_timestamp_is_stated_on_the_large_text_direct_prompt_as_on_the_agentic_prompt),
    ("four_all_empty_answers_stay_on_the_agentic_path_and_fail_without_a_direct_request", case_four_all_empty_answers_stay_on_the_agentic_path_and_fail_without_a_direct_request),
    ("expected_failure_four_all_empty_agentic_answers_do_not_reach_the_empty_output_fallback_prompt", case_expected_failure_four_all_empty_agentic_answers_do_not_reach_the_empty_output_fallback_prompt),
    ("with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains", case_with_every_setting_off_the_requests_prompts_schemas_and_stored_results_equal_mains),
    ("a_foreign_echo_with_an_extra_member_stops_on_the_first_response_behind_both_governed_clients", case_a_foreign_echo_with_an_extra_member_stops_on_the_first_response_behind_both_governed_clients),
    ("both_forms_of_malformed_verifier_output_share_one_allowance_of_three_requests_behind_both_governed_clients", case_both_forms_of_malformed_verifier_output_share_one_allowance_of_three_requests_behind_both_governed_clients),
    ("a_valid_verifier_reply_commits_after_one_request_and_after_an_empty_reply_after_two_as_with_every_setting_off", case_a_valid_verifier_reply_commits_after_one_request_and_after_an_empty_reply_after_two_as_with_every_setting_off),
    ("a_valid_verdict_after_an_array_and_an_empty_response_is_accepted_on_the_third_request", case_a_valid_verdict_after_an_array_and_an_empty_response_is_accepted_on_the_third_request),
    ("an_empty_third_response_spends_the_allowance_and_the_valid_fourth_reply_is_never_requested", case_an_empty_third_response_spends_the_allowance_and_the_valid_fourth_reply_is_never_requested),
    ("three_empty_verifier_responses_spend_the_allowance_as_a_provider_failure", case_three_empty_verifier_responses_spend_the_allowance_as_a_provider_failure),
    ("holds_the_opt_in_settings_until_released", case_holds_the_opt_in_settings_until_released),
];
