//! Empty-span evidence admission outside snapshot adoption: manual
//! assertions, genuine placeholders, cited nodes, nonempty spans and the
//! policy engine's subject rules. Every refusal has an allowed control.
use super::*;
use elephant_policy::{AbacEngine, AccessDecision, Clearance, Principal, RecordView};
use elephant_types::records::base::SubjectsState;
use elephant_types::records::Assertion;

const SPACE: &str = "manual-test";

async fn store() -> (tempfile::TempDir, StorageClient) {
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: crate::client::StorageBackendKind::ElephantDb,
            url: "mem://".into(),
            database: "zero_span_evidence".into(),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    (directory, storage)
}

/// Store a cited document; `shape` adjusts both rows before they are written.
async fn put_document(
    storage: &StorageClient,
    key: &str,
    citation: Citation,
    shape: impl Fn(&mut BaseFields),
) -> elephant_types::records::doc_revision::DocRevision {
    let (mut doc, mut revision) = cited_document(SPACE, key, citation);
    shape(&mut doc.base);
    shape(&mut revision.base);
    crate::DocRepository::new(storage.clone())
        .create(doc)
        .await
        .unwrap();
    crate::DocRevisionRepository::new(storage.clone())
        .create(revision.clone())
        .await
        .unwrap();
    revision
}

/// A manual assertion (no extractor, work run, chain or source) with an empty
/// span citing `revision`.
fn manual(revision: &RecordId, key: &str) -> Assertion {
    let base = BaseFields::new(
        RecordId::new_v4(TableName::Assertion),
        SPACE.into(),
        "owner".into(),
    );
    let mut json = serde_json::to_value(&base).unwrap();
    json.as_object_mut().unwrap().extend(
        serde_json::json!({
            "subject_text":"Manual subject","predicate_raw":"remembered","object_text":"Manual statement",
            "evidence":{"revision":revision,"start":0,"end":0,"quote_hash":""},
            "asserted_at":Utc::now(),"observed_at":Utc::now(),"assertion_key":key
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    serde_json::from_value(json).unwrap()
}

async fn put(storage: &StorageClient, assertion: &Assertion) {
    crate::AssertionRepository::new(storage.clone())
        .create(assertion.clone())
        .await
        .unwrap();
}

async fn visible(
    storage: &StorageClient,
    assertion: &Assertion,
    authorize: &ReadAuthorization<'_>,
) -> bool {
    let reader = ReadEligibility::new(storage.clone());
    project(&reader, assertion.clone(), authorize)
        .await
        .unwrap()
        .is_some_and(|read| read == *assertion)
}

fn node(
    revision: &elephant_types::records::doc_revision::DocRevision,
    key: &str,
) -> elephant_types::records::doc_node::DocNode {
    elephant_types::records::doc_node::DocNode {
        base: BaseFields::new(
            RecordId::new_v4(TableName::DocNode),
            SPACE.into(),
            "owner".into(),
        ),
        revision: Link::new(revision.base.id.clone()),
        role: elephant_types::records::doc_node::NodeRole::Paragraph,
        span: elephant_types::records::doc_node::TextSpan::new(
            0,
            u32::try_from(CITED_TEXT.len()).unwrap(),
        ),
        node_key: key.into(),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    }
}

#[tokio::test]
async fn a_manual_empty_span_assertion_is_bounded_by_its_cited_document() {
    let (_directory, storage) = store().await;
    let stricter = put_document(&storage, "stricter", Citation::Stricter, |_| ()).await;
    let readable = put_document(&storage, "readable", Citation::Readable, |_| ()).await;
    // A permitted revision of a denied document, and the reverse.
    for (key, citation) in [
        ("doc-stricter", Citation::DocStricter),
        ("revision-stricter", Citation::RevisionStricter),
    ] {
        let revision = put_document(&storage, key, citation, |_| ()).await;
        let assertion = manual(&revision.base.id, key);
        put(&storage, &assertion).await;
        assert!(visible(&storage, &assertion, &everyone).await, "{key}");
        assert!(!visible(&storage, &assertion, &adult).await, "{key}");
        assert!(!visible(&storage, &assertion, &voice).await, "{key}");
    }
    let bounded = manual(&stricter.base.id, "bounded");
    let open = manual(&readable.base.id, "open");
    // Neither manual nor snapshot-proven: readable evidence grants nothing.
    let mut derived = manual(&readable.base.id, "derived");
    derived.base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
    for assertion in [&bounded, &open, &derived] {
        put(&storage, assertion).await;
    }
    assert!(!visible(&storage, &derived, &everyone).await);
    assert!(visible(&storage, &bounded, &everyone).await);
    assert!(!visible(&storage, &bounded, &adult).await);
    assert!(!visible(&storage, &bounded, &voice).await);
    for allowed in [&everyone as &ReadAuthorization<'_>, &adult, &voice] {
        assert!(visible(&storage, &open, allowed).await);
    }
}

#[tokio::test]
async fn a_cited_node_must_be_live_authorized_and_of_the_cited_revision() {
    let (_directory, storage) = store().await;
    let revision = put_document(&storage, "cited", Citation::Readable, |_| ()).await;
    let other = put_document(&storage, "other", Citation::Readable, |_| ()).await;
    let mut stricter = node(&revision, "stricter");
    stricter.base.security.level = 2;
    stricter.base.security.handling = vec!["no_voice".into()];
    let readable = node(&revision, "readable");
    let foreign = node(&other, "foreign");
    let deleted = node(&revision, "deleted");
    let nodes = crate::DocNodeRepository::new(storage.clone());
    for row in [&stricter, &readable, &foreign, &deleted] {
        nodes.create(row.clone()).await.unwrap();
    }
    nodes.delete(SPACE, &deleted.base.id).await.unwrap();
    drop(nodes);
    let cite = |row: &elephant_types::records::doc_node::DocNode, key: &str| {
        let mut assertion = manual(&revision.base.id, key);
        assertion.evidence.node = Some(Link::new(row.base.id.clone()));
        assertion
    };
    let (by_stricter, by_readable, by_foreign, by_deleted) = (
        cite(&stricter, "by-stricter"),
        cite(&readable, "by-readable"),
        cite(&foreign, "by-foreign"),
        cite(&deleted, "by-deleted"),
    );
    let mut by_absent = manual(&revision.base.id, "by-absent");
    by_absent.evidence.node = Some(Link::new(RecordId::new_v4(TableName::DocNode)));
    for assertion in [
        &by_stricter,
        &by_readable,
        &by_foreign,
        &by_deleted,
        &by_absent,
    ] {
        put(&storage, assertion).await;
    }
    assert!(visible(&storage, &by_stricter, &everyone).await);
    assert!(!visible(&storage, &by_stricter, &adult).await);
    assert!(!visible(&storage, &by_stricter, &voice).await);
    for allowed in [&everyone as &ReadAuthorization<'_>, &adult, &voice] {
        assert!(visible(&storage, &by_readable, allowed).await);
    }
    for refused in [&by_foreign, &by_deleted, &by_absent] {
        assert!(!visible(&storage, refused, &everyone).await);
    }
}

/// Absence certifies nothing: no empty span citing an absent revision is
/// read, whatever its shape, and a deleted revision is still a citation.
#[tokio::test]
async fn an_absent_cited_revision_refuses_every_shape() {
    let (_directory, storage) = store().await;
    let placeholder = manual(&RecordId::new_v4(TableName::DocRevision), "placeholder");
    let mut with_node = manual(&RecordId::new_v4(TableName::DocRevision), "with-node");
    with_node.evidence.node = Some(Link::new(RecordId::new_v4(TableName::DocNode)));
    let mut with_hash = manual(&RecordId::new_v4(TableName::DocRevision), "with-hash");
    with_hash.evidence.quote_hash = sha256(b"not a placeholder");
    let mut derived = manual(&RecordId::new_v4(TableName::DocRevision), "derived");
    derived.base.provenance.work_run_id = Some(RecordId::new_v4(TableName::WorkRun));
    let removed = put_document(&storage, "removed", Citation::Readable, |_| ()).await;
    crate::DocRevisionRepository::new(storage.clone())
        .delete(SPACE, &removed.base.id)
        .await
        .unwrap();
    assert!(crate::DocRevisionRepository::new(storage.clone())
        .get_including_deleted(SPACE, &removed.base.id)
        .await
        .unwrap()
        .is_some_and(|row| row.base.deleted_at.is_some()));
    let deleted = manual(&removed.base.id, "deleted");
    for assertion in [&placeholder, &with_node, &with_hash, &derived, &deleted] {
        put(&storage, assertion).await;
        assert!(!visible(&storage, assertion, &everyone).await);
    }
}

/// The residual Recall named: a manual-shaped assertion citing a real denied
/// revision must not become readable once only that revision is removed.
/// Every read below uses a fresh reader.
#[tokio::test]
async fn a_removed_real_revision_never_reads_as_a_placeholder() {
    let (_directory, storage) = store().await;
    let stricter = put_document(&storage, "stricter", Citation::Stricter, |_| ()).await;
    let readable = put_document(&storage, "readable", Citation::Readable, |_| ()).await;
    let denied = manual(&stricter.base.id, "denied");
    let authentic = manual(&readable.base.id, "authentic");
    put(&storage, &denied).await;
    put(&storage, &authentic).await;
    assert!(visible(&storage, &denied, &everyone).await);
    assert!(!visible(&storage, &denied, &adult).await);
    for allowed in [&everyone as &ReadAuthorization<'_>, &adult, &voice] {
        assert!(visible(&storage, &authentic, allowed).await);
    }
    remove_revision(&storage, SPACE, &stricter.base.id).await;
    remove_revision(&storage, SPACE, &readable.base.id).await;
    for caller in [&everyone as &ReadAuthorization<'_>, &adult, &voice] {
        assert!(!visible(&storage, &denied, caller).await);
        assert!(!visible(&storage, &authentic, caller).await);
    }
}

#[tokio::test]
async fn a_nonempty_span_keeps_its_evidence_path() {
    let (_directory, storage) = store().await;
    let stricter = put_document(&storage, "stricter", Citation::Stricter, |_| ()).await;
    let mut grounded = manual(&stricter.base.id, "grounded");
    grounded.evidence.end = u32::try_from(CITED_TEXT.len()).unwrap();
    grounded.evidence.quote_hash = sha256(CITED_TEXT.as_bytes());
    put(&storage, &grounded).await;
    assert!(visible(&storage, &grounded, &everyone).await);
    assert!(!visible(&storage, &grounded, &adult).await);
    assert!(!visible(&storage, &grounded, &voice).await);
}

/// The production rules decide the cited document: a subject allowlist, an
/// Unknown subject state and `handling:subjectless_ok`.
#[tokio::test]
async fn the_policy_engine_decides_the_cited_document() {
    let (_directory, storage) = store().await;
    let (allowed, other) = (
        RecordId::new_v4(TableName::Entity),
        RecordId::new_v4(TableName::Entity),
    );
    let subjects = |id: &RecordId| vec![Link::new(id.clone())];
    let cases = [
        (
            "other-subject",
            subjects(&other),
            SubjectsState::Complete,
            false,
            false,
        ),
        ("unknown", vec![], SubjectsState::Unknown, false, false),
        ("subjectless-ok", vec![], SubjectsState::Unknown, true, true),
        (
            "same-subject",
            subjects(&allowed),
            SubjectsState::Complete,
            false,
            true,
        ),
    ];
    let mut checks = Vec::new();
    for (key, doc_subjects, state, subjectless, expected) in cases {
        let revision = put_document(&storage, key, Citation::Readable, |base| {
            base.subjects.clone_from(&doc_subjects);
            base.subjects_state = state;
            if subjectless {
                base.security.handling = vec!["handling:subjectless_ok".into()];
            }
        })
        .await;
        let mut assertion = manual(&revision.base.id, key);
        assertion.base.subjects = subjects(&allowed);
        assertion.base.subjects_state = SubjectsState::Complete;
        put(&storage, &assertion).await;
        checks.push((key, assertion, expected));
    }
    let principal = |allowlist: Option<&RecordId>| Principal {
        space_id: SPACE.into(),
        scopes: ["read:assertion".to_string()].into(),
        clearances: vec![Clearance {
            policy_id: "default".into(),
            max_level: 10,
            labels: std::collections::HashSet::new(),
            handling_allow: ["handling:subjectless_ok".to_string()].into(),
        }],
        subject_allowlist: allowlist.map(|id| [id.clone()].into()),
        purpose: std::collections::HashSet::new(),
    };
    let (scoped, open) = (principal(Some(&allowed)), principal(None));
    let engine = AbacEngine::new();
    let decide = |principal: &Principal, base: &BaseFields| {
        let record = RecordView {
            space_id: &base.space_id,
            security: &base.security,
            subjects: &base.subjects,
            subjects_state: base.subjects_state,
        };
        engine.evaluate_view(principal.view(), true, record, "read:assertion")
            == AccessDecision::Allow
    };
    let by_scoped = |base: &BaseFields| decide(&scoped, base);
    let by_open = |base: &BaseFields| decide(&open, base);
    for (key, assertion, expected) in &checks {
        assert!(by_scoped(&assertion.base), "{key}");
        assert_eq!(
            visible(&storage, assertion, &by_scoped).await,
            *expected,
            "{key}"
        );
        assert!(visible(&storage, assertion, &by_open).await, "{key}");
    }
}
