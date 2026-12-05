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
//! The opt-in extraction settings are process environment variables. Every
//! test here takes [`Settings`], which serializes the tests of this module
//! and restores the environment; under nextest each test also has its own
//! process.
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

/// The four opt-in settings of the extraction change, all off by default.
const GATES: [&str; 4] = [
    "PIPELINE_SUPPORT_EVIDENCE_CONTEXT",
    "PIPELINE_UNSUPPORTED_CLAIMS",
    "EVENT_PROJECTION_REQUIRE_EVIDENCE",
    "PIPELINE_SOURCE_LOCAL_TIMEZONE",
];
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

static SETTINGS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The process settings of one test, restored when it ends.
struct Settings {
    _serial: std::sync::MutexGuard<'static, ()>,
    previous: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

impl Settings {
    fn apply(values: &[(&'static str, &str)]) -> Self {
        let serial = SETTINGS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous = GATES
            .iter()
            .map(|name| (*name, std::env::var_os(name)))
            .collect();
        Self::switch(values);
        Self {
            _serial: serial,
            previous,
        }
    }

    /// Replace the whole setting set, as a restart with other settings does.
    /// Only for a test that holds a [`Settings`].
    fn switch(values: &[(&'static str, &str)]) {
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
    let (space, model) = names(embedded);
    let provider = ScriptedProvider::start(extraction, support).await;
    let mut fixture = Box::pin(Fixture::new_on_storage(
        storage,
        space,
        &gauge.text,
        Some(&provider.endpoint),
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
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(mixed_opt_in(true)));
}

#[test]
fn mixed_gauge_publishes_exactly_the_two_supported_claims_on_the_native_store() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(mixed_opt_in(false)));
}

/// Main's behaviour, every setting off: one unsupported claim rejects the
/// whole proposal, the extractor is asked once more, and the verifier sees
/// the bare candidate list and is not asked about occurrences.
#[test]
fn mixed_gauge_with_every_setting_off_is_rejected_whole_and_repaired_once_as_on_main() {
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
    assert_eq!(
        operation(&fixture).await.state,
        OperationState::FailedRetryable
    );
    assert_eq!(sorted_ids(&published(&fixture).await), prior_ids);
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

    // The replacement completes with nothing from the withheld node: the
    // facts of the text it replaced go, and no refused claim appears.
    Box::pin(fixture.finish_publication()).await;
    assert_eq!(operation(&fixture).await.state, OperationState::Completed);
    assert!(published(&fixture).await.is_empty());
    assert_eq!(provider.counts(), (3, 3));
    assert_eq!(provider.remaining(), (0, 0));
    reason
}

#[test]
fn all_negative_gauge_keeps_the_one_bounded_repair_and_the_prior_publication_until_it_ends() {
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
/// terminally, after its one verification call.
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
            vec![Reply::Output(gauge.proposal.clone())],
            vec![verdicts(&decisions, rule)],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        assert_eq!(
            classify_failure(result.as_ref().expect_err("inconsistent answer refused")),
            FailureClass::Terminal,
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
            Err(FailureClass::Terminal),
            "{name}"
        );
        assert_eq!(
            operation(&fixture).await.state,
            OperationState::FailedTerminal,
            "{name}"
        );
        assert!(published(&fixture).await.is_empty(), "{name}");
        assert_eq!(entities(&fixture).await, 0, "{name}");
        assert_eq!(
            WorkItemRepository::new(fixture.storage.clone())
                .get(fixture.space(), &item)
                .await
                .expect("queue lookup")
                .expect("extraction work retained")
                .status,
            WorkItemStatus::Failed,
            "{name}: no retry"
        );
        assert_eq!(provider.counts(), (1, 1), "{name}");
    }
}

#[test]
fn duplicate_foreign_or_missing_verifier_index_publishes_nothing() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(inconsistent_indices(&OPT_IN)));
}

#[test]
fn duplicate_foreign_or_missing_verifier_index_publishes_nothing_with_every_setting_off() {
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(inconsistent_indices(&GATES_OFF)));
}

/// EXPECTED FAILURE, kept as a marker. The conformance control "a response
/// made for another request is rejected" needs a request identity that the
/// verifier request carries and the response must echo. The verifier
/// protocol has none: the request is the document and the candidates, the
/// response is the decisions, and a well-formed answer to another request
/// with the same indices cannot be told apart. This test asserts the
/// identity is present and is expected to panic; when the protocol gains
/// one, it stops panicking, fails, and is to be replaced by the real
/// control (answer with another request's identity, expect zero facts).
#[test]
#[should_panic(expected = "no request identity in the verifier protocol")]
fn expected_failure_a_verifier_response_made_for_another_request_cannot_be_rejected_without_a_request_identity(
) {
    let _settings = Settings::apply(&OPT_IN);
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
            vec![Reply::Output(gauge.proposal.clone())],
            vec![verdicts(&gauge.decisions, true)],
        ))
        .await;
        let attempt = Box::pin(StageAttempt::claim(&fixture, &item, 90)).await;
        let result = Box::pin(attempt.execute(&fixture, &extractor)).await;
        assert!(result.is_ok(), "mixed proposal stages: {result:?}");
        let support = provider.calls_of(Role::Support);
        let input = support[0].support_input.as_ref().expect("document input");
        let identity = input
            .as_object()
            .expect("verifier input object")
            .keys()
            .any(|key| key.contains("request"));
        assert!(identity, "no request identity in the verifier protocol");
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
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
        // The facts are asserted inside; the timeline is the next test.
        let _events = Box::pin(promote_after_restart(&GATES_OFF)).await;
    });
}

/// EXPECTED FAILURE, kept as a marker. Verification under the occurrence
/// rule recorded that the second reading is NOT an occurrence. Promotion
/// after a restart with the rule off reads the rule from the process
/// (`inline_promotion.rs`, `event_projection_requires_evidence`) and creates
/// an event for it all the same: the timeline of already verified work
/// changes with a setting that changed after verification. The facts do
/// not. When promotion lets the recorded decision decide (or refuses the
/// artifact), this test stops panicking, fails, and is to be turned into
/// the plain assertion.
#[test]
#[should_panic(expected = "the occurrence decision recorded at verification decides")]
fn expected_failure_an_occurrence_refusal_recorded_at_verification_is_overridden_when_the_rule_is_off_at_promotion(
) {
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
/// then a restart with the dropping policy. The rejected proposal holds two
/// receipts; it must stay rejected history. The supported claims are
/// published only through the one repair, verified again under the settings
/// then in force.
#[test]
fn a_proposal_rejected_under_main_settings_is_repaired_not_republished_after_a_restart_with_dropping(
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
                Reply::occurrence_decisions(&DATED_OCCURRENCE),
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
        assert!(result.is_ok(), "repair under dropping stages: {result:?}");
        assert_eq!(
            provider.counts(),
            (2, 2),
            "the repair asks both models again"
        );
        let staged = second.candidate(&fixture).await;
        assert_eq!(staged.status, ArtifactStatus::Validated);
        assert_eq!(
            staged.data["assertions"].as_array().expect("staged").len(),
            kept.len()
        );
        assert_verdict_records(&gauge, &staged);
        // Verified under the settings in force at the repair.
        let repair = &provider.calls_of(Role::Support)[1];
        assert!(repair.support_input.is_some(), "document context");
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
        let facts = published(&fixture).await;
        assert_published(&gauge, &kept, &facts);
        let repair_run = second.run_id.to_string();
        assert!(
            facts
                .iter()
                .all(|fact| json!(fact)["provenance"]["work_run_id"] == repair_run.as_str()),
            "every published fact comes from the repair run"
        );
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
/// `Processing` with no fact and no runnable work. When a restore or the
/// recovery sweep queues the extraction again, this test stops panicking,
/// fails, and is to be completed: run the queued extraction and expect the
/// two facts.
#[test]
#[should_panic(expected = "the restored source is extracted again")]
fn expected_failure_a_source_withdrawn_during_verification_and_restored_is_never_extracted_again() {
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
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(replaced_during_verification(&OPT_IN)));
}

#[test]
fn replacement_during_verification_publishes_only_the_replacement_with_every_setting_off() {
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
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(repair_gets_the_remainder(&OPT_IN)));
}

#[test]
fn a_repair_is_handed_only_the_tokens_the_first_attempt_left_with_every_setting_off() {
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
    let _settings = Settings::apply(&GATES_OFF);
    scenario(|| Box::pin(allowance_equal_to_first_use(&GATES_OFF)));
}

#[test]
fn an_allowance_equal_to_the_first_attempts_use_fails_the_first_attempt_terminally() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| Box::pin(allowance_equal_to_first_use(&OPT_IN)));
}

// Two different ends of a replacement. A legitimate terminal grounding
// outcome withholds the node and COMPLETES the replacement (the all-negative
// cases above). An integrity rejection completes nothing: the staged
// artifact disagrees with what its run sealed, and the prior publication
// keeps serving.

#[test]
fn an_integrity_rejected_replacement_completes_nothing_and_the_prior_publication_keeps_serving() {
    let _settings = Settings::apply(&OPT_IN);
    scenario(|| async {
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

        // The staged accepted set is edited after verification: a claim the
        // verifier refused is added, wearing an accepted claim's receipt.
        let mut smuggled = staged.data["assertions"][0].clone();
        smuggled["predicate_text"] = dated.claims()[0]["predicate_text"].clone();
        staged.data["assertions"]
            .as_array_mut()
            .expect("staged claims")
            .push(smuggled);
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
        assert!(reason.contains("extraction_integrity:"), "{reason}");

        // No new completion, no bundle, and the prior publication serves on.
        let pending = operation(&fixture).await;
        assert_ne!(pending.state, OperationState::Completed);
        assert_eq!(pending.published_revision, prior_revision);
        assert!(WorkArtifactRepository::new(fixture.storage.clone())
            .find_by_work_run(&second.run_id)
            .await
            .expect("replacement run artifacts")
            .iter()
            .all(|artifact| artifact.artifact_type != COMMIT_BUNDLE_ARTIFACT_TYPE));
        let serving = published(&fixture).await;
        assert_eq!(sorted_ids(&serving), prior_ids);
        assert_published(&gauge, &kept, &serving);
        assert_eq!(provider.counts(), (2, 2), "the refusal asks no model");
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
