//! Shared revision rule: synthetic rows only.
#![allow(
    clippy::panic,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_node::{NodeRole, TextSpan};

fn base(table: TableName, n: u64) -> BaseFields {
    let id: RecordId = format!("{}:00000000-0000-4000-8000-{n:012}", table.as_str())
        .parse()
        .unwrap();
    let mut base = BaseFields::new(id, "household".into(), "synthetic".into());
    base.created_at = "2026-01-01T00:00:00Z".parse().unwrap();
    base.updated_at = "2026-01-02T00:00:00Z".parse().unwrap();
    base
}

fn doc(text: &str) -> Doc {
    Doc {
        base: base(TableName::Doc, 1),
        title: "Synthetic".into(),
        text: text.into(),
        sidecar_text: None,
        source: None,
        media_attachments: vec![],
        rendition_key: "synthetic".into(),
        metadata: serde_json::json!({}),
    }
}

fn revision(n: u64, document: &Doc, text: &str, status: RevisionStatus) -> DocRevision {
    DocRevision {
        base: base(TableName::DocRevision, n),
        doc: Link::new(document.base.id.clone()),
        text: text.into(),
        text_hash: sha256(text.as_bytes()),
        renderer: RendererMetadata {
            name: "original".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status,
        rendered_at: document.base.created_at,
    }
}

fn node(n: u64, revision: &DocRevision) -> DocNode {
    DocNode {
        base: base(TableName::DocNode, n),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Chunk,
        span: TextSpan::new(0, 1),
        node_key: format!("n{n}"),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    }
}

/// Calls the shared rule with `counts[i]` addressable nodes per revision.
fn choose(
    document: &Doc,
    revisions: &[DocRevision],
    counts: &[usize],
) -> StorageResult<HistoricalRevisionChoice> {
    let nodes: Vec<Vec<DocNode>> = revisions
        .iter()
        .zip(counts)
        .enumerate()
        .map(|(i, (revision, count))| {
            (0..*count)
                .map(|j| node(1000 * (i as u64 + 1) + j as u64, revision))
                .collect()
        })
        .collect();
    let slices: Vec<&[DocNode]> = nodes.iter().map(Vec::as_slice).collect();
    choose_historical_revision(document, revisions, &slices)
}

fn selection(choice: &HistoricalRevisionChoice) -> &HistoricalRevisionSelection {
    match choice {
        HistoricalRevisionChoice::Original {
            selection: Some(selection),
            ..
        }
        | HistoricalRevisionChoice::Derived { selection, .. } => selection,
        other => panic!("no selection: {other:?}"),
    }
}

#[test]
fn single_exact_active_original_records_no_selection() {
    let document = doc("Body\n");
    let revisions = vec![
        revision(2, &document, "Older\n", RevisionStatus::Superseded),
        revision(3, &document, "Body\n", RevisionStatus::Active),
    ];
    let choice = choose(&document, &revisions, &[4, 2]).unwrap();
    assert_eq!(
        choice,
        HistoricalRevisionChoice::Original {
            index: 1,
            selection: None
        }
    );
    assert_eq!(
        choice.disposition(),
        HistoricalRevisionDisposition::ActiveOriginal
    );
}

#[test]
fn case_b_tie_prefers_evidence_bearing_revision_and_keeps_original_statuses() {
    let document = doc("Same body\n");
    let root = revision(5, &document, "Same body\n", RevisionStatus::Active);
    let superseded = revision(6, &document, "Same body\n", RevisionStatus::Superseded);
    let with_nodes = revision(7, &document, "Same body\n", RevisionStatus::Active);
    // Input order must not change the result.
    for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
        let all = [&root, &superseded, &with_nodes];
        let revisions: Vec<_> = order.iter().map(|i| all[*i].clone()).collect();
        let counts: Vec<_> = order.iter().map(|i| [0, 0, 6][*i]).collect();
        let choice = choose(&document, &revisions, &counts).unwrap();
        let HistoricalRevisionChoice::Original { index, .. } = &choice else {
            panic!("tie must select an original");
        };
        assert_eq!(revisions[*index].base.id, with_nodes.base.id);
        let selected = selection(&choice);
        assert_eq!(
            selected.disposition,
            HistoricalRevisionDisposition::TieResolved
        );
        assert_eq!(
            selected.tied_candidates,
            vec![with_nodes.base.id.clone(), root.base.id.clone()]
        );
        assert_eq!(
            selected.retained_revisions,
            BTreeMap::from([
                (root.base.id.clone(), RevisionStatus::Active),
                (superseded.base.id.clone(), RevisionStatus::Superseded),
            ])
        );
        assert_eq!(selected.derived_superseded, vec![root.base.id.clone()]);
        assert!(!selected.stored_hash_differs);
        assert!(selected.valid_for(&with_nodes.base.id));
    }
}

#[test]
fn equal_ties_break_by_lowest_identity_without_blocking() {
    let document = doc("Same\n");
    let a = revision(9, &document, "Same\n", RevisionStatus::Active);
    let b = revision(8, &document, "Same\n", RevisionStatus::Active);
    let choice = choose(&document, &[a.clone(), b.clone()], &[1, 1]).unwrap();
    assert_eq!(
        choice,
        HistoricalRevisionChoice::Original {
            index: 1,
            selection: Some(selection(&choice).clone())
        }
    );
    assert_eq!(
        selection(&choice).tied_candidates,
        vec![b.base.id, a.base.id]
    );
}

#[test]
fn stored_hash_label_difference_selects_by_actual_bytes() {
    let document = doc("Exact bytes\n");
    let mut original = revision(2, &document, "Exact bytes\n", RevisionStatus::Active);
    original.text_hash = "f".repeat(64);
    let choice = choose(&document, &[original], &[3]).unwrap();
    let selected = selection(&choice);
    assert_eq!(
        selected.disposition,
        HistoricalRevisionDisposition::ActiveOriginal
    );
    assert!(selected.stored_hash_differs);
    assert!(selected.retained_revisions.is_empty());
}

#[test]
fn case_a_zero_revisions_derives_exact_deterministic_revision() {
    let document = doc("Only the document has this body\n");
    let choice = choose(&document, &[], &[]).unwrap();
    let HistoricalRevisionChoice::Derived {
        revision,
        selection,
    } = &choice
    else {
        panic!("zero revisions must derive");
    };
    assert_eq!(revision.text.as_bytes(), document.text.as_bytes());
    assert_eq!(revision.text_hash, sha256(document.text.as_bytes()));
    assert_eq!(revision.renderer.name, MIGRATION_DERIVED_RENDERER);
    assert_eq!(revision.base.created_by, MIGRATION_DERIVED_CREATOR);
    assert_eq!(
        revision.base.provenance.sources,
        vec![document.base.id.clone()]
    );
    assert_eq!(revision.status, RevisionStatus::Active);
    assert_eq!(revision.base.security, document.base.security);
    assert_eq!(**revision, migration_derived_revision(&document));
    assert_eq!(
        selection.disposition,
        HistoricalRevisionDisposition::MigrationDerived
    );
    assert!(selection.retained_revisions.is_empty());
    let mut edited = document;
    edited.text.push('!');
    assert_ne!(
        migration_derived_revision(&edited).base.id,
        revision.base.id,
        "identity binds the exact text"
    );
}

#[test]
fn case_c_no_matching_active_derives_and_retains_all_originals() {
    let document = doc("Edited body\n");
    let revisions: Vec<_> = (2..5)
        .map(|n| {
            revision(
                n,
                &document,
                "Older rendered body\n",
                RevisionStatus::Active,
            )
        })
        .collect();
    let choice = choose(&document, &revisions, &[0, 0, 0]).unwrap();
    let HistoricalRevisionChoice::Derived {
        revision,
        selection,
    } = &choice
    else {
        panic!("no matching active must derive");
    };
    assert_eq!(revision.text, document.text);
    assert_eq!(selection.retained_revisions.len(), 3);
    assert!(selection
        .retained_revisions
        .values()
        .all(|status| *status == RevisionStatus::Active));
    assert_eq!(selection.derived_superseded.len(), 3);
    let retained: Vec<_> = revisions.iter().map(|r| (r.clone(), vec![])).collect();
    assert!(
        verify_historical_selection(&document, revision, &[], Some(selection), &retained).unwrap()
    );
}

#[test]
fn valid_empty_text_is_still_valid_text() {
    let document = doc("");
    let choice = choose(&document, &[], &[]).unwrap();
    let HistoricalRevisionChoice::Derived { revision, .. } = &choice else {
        panic!("empty valid text must derive");
    };
    assert_eq!(revision.text, "");
    assert_eq!(revision.text_hash, sha256(b""));
    let original = revision_with_empty(&document);
    assert_eq!(
        choose(&document, &[original], &[0]).unwrap(),
        HistoricalRevisionChoice::Original {
            index: 0,
            selection: None
        }
    );
}

fn revision_with_empty(document: &Doc) -> DocRevision {
    revision(2, document, "", RevisionStatus::Active)
}

#[test]
fn unusable_body_is_retain_only() {
    let document = doc(&"x".repeat(MAX_DERIVED_TEXT_BYTES + 1));
    assert_eq!(
        choose(&document, &[], &[]).unwrap().disposition(),
        HistoricalRevisionDisposition::RetainedOnly
    );
}

#[test]
fn foreign_or_duplicate_revisions_refuse() {
    let document = doc("Body\n");
    let mut foreign = revision(2, &document, "Body\n", RevisionStatus::Active);
    foreign.doc = Link::new(RecordId::new_v4(TableName::Doc));
    assert!(choose(&document, &[foreign], &[0]).is_err());
    let own = revision(2, &document, "Body\n", RevisionStatus::Active);
    assert!(choose(&document, &[own.clone(), own], &[0, 0]).is_err());
}

#[test]
fn writer_verification_refuses_a_choice_the_rule_would_not_make() {
    let document = doc("Same body\n");
    let root = revision(5, &document, "Same body\n", RevisionStatus::Active);
    let with_nodes = revision(7, &document, "Same body\n", RevisionStatus::Active);
    let choice = choose(&document, &[root.clone(), with_nodes.clone()], &[0, 2]).unwrap();
    let chosen = selection(&choice).clone();
    let nodes = vec![node(10, &with_nodes), node(11, &with_nodes)];
    assert!(!verify_historical_selection(
        &document,
        &with_nodes,
        &nodes,
        Some(&chosen),
        &[(root.clone(), vec![])]
    )
    .unwrap());
    // Selecting the evidence-free twin instead is refused.
    assert!(verify_historical_selection(
        &document,
        &root,
        &[],
        Some(&chosen),
        &[(with_nodes.clone(), nodes.clone())]
    )
    .is_err());
    // Omitting the retained twin is refused.
    assert!(
        verify_historical_selection(&document, &with_nodes, &nodes, Some(&chosen), &[]).is_err()
    );
}

#[test]
fn lineage_requires_retained_actives_and_complete_nodes() {
    let document = doc("Same body\n");
    let root = revision(5, &document, "Same body\n", RevisionStatus::Active);
    let with_nodes = revision(7, &document, "Same body\n", RevisionStatus::Active);
    let nodes = vec![node(10, &with_nodes)];
    let actives = BTreeSet::from([root.base.id.clone(), with_nodes.base.id.clone()]);
    let node_map = BTreeMap::from([(
        with_nodes.base.id.clone(),
        BTreeSet::from([nodes[0].base.id.clone()]),
    )]);
    let retained = vec![(root.clone(), vec![])];
    assert!(!verify_historical_lineage(
        Some(&actives),
        |id| node_map.get(id),
        &with_nodes,
        &nodes,
        false,
        &retained
    )
    .unwrap());
    // An active twin not declared as retained is refused.
    assert!(verify_historical_lineage(
        Some(&actives),
        |id| node_map.get(id),
        &with_nodes,
        &nodes,
        false,
        &[]
    )
    .is_err());
    // A missing node is refused.
    assert!(verify_historical_lineage(
        Some(&actives),
        |id| node_map.get(id),
        &with_nodes,
        &[],
        false,
        &retained
    )
    .is_err());
    // A derived revision is absent before import and present on replay.
    let derived = migration_derived_revision(&document);
    let originals = BTreeSet::from([root.base.id.clone()]);
    let retained = vec![(root.clone(), vec![])];
    assert!(!verify_historical_lineage(
        Some(&originals),
        |id| node_map.get(id),
        &derived,
        &[],
        true,
        &retained
    )
    .unwrap());
    let replay = BTreeSet::from([root.base.id, derived.base.id.clone()]);
    assert!(verify_historical_lineage(
        Some(&replay),
        |id| node_map.get(id),
        &derived,
        &[],
        true,
        &retained
    )
    .unwrap());
}

#[test]
fn ordinary_proof_bytes_are_unchanged_by_the_optional_selection() {
    let proof = super::super::HistoricalDocumentProof {
        original_row_sha256: "a".repeat(64),
        original_source_id: None,
        document_fingerprint: "f".into(),
        revision_fingerprint: "r".into(),
        original_text_sha256: "b".repeat(64),
        doc_content_sha256: "c".repeat(64),
        node_fingerprints: BTreeMap::new(),
        revision_selection: None,
    };
    let encoded = serde_json::to_value(&proof).unwrap();
    assert!(encoded.get("revision_selection").is_none());
    let decoded: super::super::HistoricalDocumentProof = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, proof);
}

#[test]
fn unaddressable_original_node_spans_are_recorded_not_blocking() {
    let document = doc("Hä\n");
    let original = revision(2, &document, &document.text, RevisionStatus::Active);
    let good = node(10, &original);
    let mut split = node(11, &original);
    split.span = TextSpan::new(0, 2); // inside the two-byte character
    let mut past = node(12, &original);
    past.span = TextSpan::new(1, 40);
    let mut empty = node(13, &original);
    empty.span = TextSpan::new(3, 3);
    let nodes = vec![good, split.clone(), past.clone(), empty.clone()];
    let choice =
        choose_historical_revision(&document, std::slice::from_ref(&original), &[&nodes]).unwrap();
    let selected = selection(&choice);
    assert_eq!(
        selected.disposition,
        HistoricalRevisionDisposition::ActiveOriginal
    );
    assert_eq!(
        selected.unaddressable_nodes,
        vec![split.base.id, past.base.id, empty.base.id]
    );
    assert!(selected.retained_revisions.is_empty());
    assert!(selected.valid_for(&original.base.id));
    assert!(
        !verify_historical_selection(&document, &original, &nodes, Some(selected), &[]).unwrap()
    );
    // The ordinary empty selection is refused for these nodes.
    assert!(verify_historical_selection(&document, &original, &nodes, None, &[]).is_err());
}
