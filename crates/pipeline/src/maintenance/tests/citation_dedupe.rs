use super::{
    persist_test_endpoints, run_maintenance_sweep, setup_backend, test_assertion,
    ControlledEmbeddingProvider, MaintenanceConfig,
};
use crate::extraction::AssertionValidator;
use chrono::{TimeZone, Utc};
use elephant_storage::{
    read_eligibility::ReadEligibility, AssertionRepository, DocRepository, DocRevisionRepository,
    Repository, SourceRepository, StorageClient,
};
use elephant_types::{
    ids::{RecordId, TableName},
    records::{
        assertion::{Assertion, EvidenceSpan, ResolutionStatus},
        base::{BaseFields, SubjectsState},
        doc::Doc,
        doc_revision::{DocRevision, RendererMetadata, RevisionStatus},
        source::{Source, SourceType},
    },
    Link,
};

const SPACE: &str = "citation_dedupe";
const QUOTE: &str = "Alice worked at Acme on both March 3 and March 4.";
const LATER_QUOTE: &str = "On March 4, Alice worked at Acme.";

fn base(table: TableName) -> BaseFields {
    let mut base = BaseFields::new(RecordId::new_v4(table), SPACE.into(), "report".into());
    base.subjects_state = SubjectsState::Complete;
    base
}

async fn report(
    storage: &StorageClient,
    source: &RecordId,
    title: &str,
    text: &str,
) -> DocRevision {
    let mut doc_base = base(TableName::Doc);
    doc_base.provenance.sources.push(source.clone());
    let doc = DocRepository::new(storage.clone())
        .create(Doc {
            base: doc_base,
            title: title.into(),
            text: text.into(),
            sidecar_text: None,
            source: Some(Link::new(source.clone())),
            media_attachments: vec![],
            rendition_key: title.into(),
            metadata: serde_json::json!({}),
        })
        .await
        .expect("store report");
    let mut revision_base = base(TableName::DocRevision);
    revision_base.provenance.sources.push(source.clone());
    DocRevisionRepository::new(storage.clone())
        .create(DocRevision {
            base: revision_base,
            doc: Link::new(doc.base.id),
            text: text.into(),
            text_hash: AssertionValidator::hash_quote(text),
            renderer: RendererMetadata {
                name: "report".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: Utc::now(),
        })
        .await
        .expect("store immutable revision")
}

struct Citation {
    assertion: Assertion,
    doc: RecordId,
    quote: &'static str,
    duplicate: bool,
}

async fn reread(
    storage: &StorageClient,
    citations: &[Citation],
    source: &RecordId,
    after_sweep: bool,
) {
    let reader = ReadEligibility::new(storage.clone());
    let assertions = AssertionRepository::new(storage.clone());
    let authorize = |row: &BaseFields| {
        row.space_id == SPACE
            && row.security.is_baseline_of("default")
            && row.subjects_state == SubjectsState::Complete
    };
    for citation in citations {
        let expected = &citation.assertion;
        let stored = assertions
            .get(SPACE, &expected.base.id)
            .await
            .expect("read assertion")
            .expect("assertion retained");
        let status = if citation.duplicate && after_sweep {
            ResolutionStatus::Superseded
        } else {
            ResolutionStatus::Resolved
        };
        assert_eq!(stored.resolution_status, status, "{}", expected.base.id);
        assert_eq!(stored.evidence, expected.evidence);
        assert_eq!(stored.source_event_time, expected.source_event_time);
        let projected = reader
            .project(stored, &authorize)
            .await
            .expect("project assertion")
            .expect("authorized assertion");
        let evidence = Box::pin(reader.evidence(SPACE, &projected.evidence, &authorize))
            .await
            .expect("read citation")
            .expect("eligible cited passage");
        assert_eq!(evidence.doc.base.id, citation.doc);
        assert_eq!(&evidence.revision.base.id, expected.evidence.revision.id());
        assert_eq!(evidence.source.as_ref().map(|s| &s.base.id), Some(source));
        assert_eq!(evidence.quote, citation.quote);
    }
}

async fn citation_dedupe(embedded: bool) {
    let storage = setup_backend(SPACE, embedded).await;
    let (subject, object) = persist_test_endpoints(&storage, SPACE).await;
    let text = format!("{QUOTE}\n{LATER_QUOTE}\n{QUOTE}");
    let source = SourceRepository::new(storage.clone())
        .create(Source::new(
            base(TableName::Source),
            SourceType::Manual,
            AssertionValidator::hash_quote(&text),
        ))
        .await
        .expect("store source");
    let first = report(&storage, &source.base.id, "Daily report", &text).await;
    let second = report(&storage, &source.base.id, "Summary report", QUOTE).await;
    let march_3 = Utc.with_ymd_and_hms(2025, 3, 3, 0, 0, 0).single();
    let march_4 = Utc.with_ymd_and_hms(2025, 3, 4, 0, 0, 0).single();
    let repeated = text.rfind(QUOTE).expect("second occurrence");
    let later = text.find(LATER_QUOTE).expect("separately worded passage");
    let mut citations = Vec::new();
    for (revision, start, quote, time, duplicate) in [
        (&first, 0, QUOTE, march_3, false),
        (&first, 0, QUOTE, march_3, true),
        (&first, 0, QUOTE, march_4, false),
        (&first, 0, QUOTE, None, false),
        (&first, repeated, QUOTE, march_3, false),
        (&first, later, LATER_QUOTE, march_4, false),
        (&second, 0, QUOTE, march_3, false),
    ] {
        let confidence = if duplicate { 0.6 } else { 0.95 };
        let mut assertion = test_assertion(
            SPACE,
            &subject,
            &object,
            "worked_at",
            confidence,
            confidence,
        );
        assertion.subject_text = "Alice".into();
        assertion.object_text = Some("Acme".into());
        assertion
            .base
            .provenance
            .sources
            .push(source.base.id.clone());
        assertion.source_event_time = time;
        assertion.evidence = EvidenceSpan {
            revision: Link::new(revision.base.id.clone()),
            node: None,
            start: u32::try_from(start).expect("start"),
            end: u32::try_from(start + quote.len()).expect("end"),
            quote_hash: AssertionValidator::hash_quote(quote),
        };
        let assertion = AssertionRepository::new(storage.clone())
            .create(assertion)
            .await
            .expect("store assertion");
        citations.push(Citation {
            assertion,
            doc: revision.doc.id().clone(),
            quote,
            duplicate,
        });
    }
    Box::pin(reread(&storage, &citations, &source.base.id, false)).await;
    let config = MaintenanceConfig {
        max_candidates_per_sweep: 0,
        ..Default::default()
    };
    let provider = ControlledEmbeddingProvider::new(vec![]);
    for expected in [1, 0] {
        let result = Box::pin(run_maintenance_sweep(&storage, SPACE, &config, &provider))
            .await
            .expect("run maintenance on cited assertions");
        Box::pin(reread(&storage, &citations, &source.base.id, true)).await;
        assert_eq!(result.assertions.superseded, expected);
        assert_eq!(result.assertions.duplicate_slots, expected);
    }
}

#[tokio::test]
async fn embedded_dedupe_preserves_dated_and_undated_citations() {
    Box::pin(citation_dedupe(true)).await;
}

#[tokio::test]
async fn native_dedupe_preserves_dated_and_undated_citations() {
    Box::pin(citation_dedupe(false)).await;
}

#[test]
fn citation_key_distinguishes_nodes_hashes_and_source_sets() {
    let mut assertion = test_assertion(
        SPACE,
        &RecordId::new_v4(TableName::Entity),
        &RecordId::new_v4(TableName::Entity),
        "worked_at",
        0.9,
        0.9,
    );
    let first = RecordId::new_v4(TableName::Source);
    let second = RecordId::new_v4(TableName::Source);
    assertion.base.provenance.sources = vec![first.clone(), second.clone()];
    let key = assertion.citation_key();
    assertion.base.provenance.sources = vec![second.clone(), first.clone(), second];
    assert_eq!(assertion.citation_key(), key);

    let mut different_sources = assertion.clone();
    different_sources.base.provenance.sources = vec![first, RecordId::new_v4(TableName::Source)];
    assert_ne!(different_sources.citation_key(), key);

    let mut different_quote = assertion.clone();
    different_quote.evidence.quote_hash = AssertionValidator::hash_quote(LATER_QUOTE);
    assert_ne!(different_quote.citation_key(), key);

    assertion.evidence.node = Some(Link::new(RecordId::new_v4(TableName::DocNode)));
    let cited_node = assertion.citation_key();
    assert_ne!(cited_node, key);
    assertion.evidence.node = Some(Link::new(RecordId::new_v4(TableName::DocNode)));
    assert_ne!(assertion.citation_key(), cited_node);
}
