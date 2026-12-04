//! Historical revision repair through the real planner, spool, copy and
//! adoption. All rows are synthetic; no provider or model is contacted.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use elephant_storage::historical_adoption::{
    migration_derived_revision, MIGRATION_DERIVED_RENDERER,
};
use elephant_storage::{DocRevisionRepository, StorageClient};
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::{BaseFields, Doc, DocNode, DocRevision, Source, SourceType};
use elephant_types::{Link, RecordId};
use std::collections::BTreeMap;

fn id(table: &str, n: u64) -> RecordId {
    format!("{table}:00000000-0000-4000-8000-{n:012}")
        .parse()
        .unwrap()
}

fn base(table: &str, n: u64) -> BaseFields {
    let mut base = BaseFields::new(id(table, n), "default".into(), "synthetic-original".into());
    base.created_at = "2026-01-01T00:00:00Z".parse().unwrap();
    base.updated_at = base.created_at;
    base.security.policy_id = "fixture-policy".into();
    base
}

fn doc(n: u64, text: &str) -> Doc {
    Doc {
        base: base("doc", n),
        title: format!("Synthetic {n}"),
        text: text.into(),
        source: None,
        sidecar_text: None,
        media_attachments: vec![],
        rendition_key: format!("synthetic-{n}"),
        metadata: serde_json::json!({}),
    }
}

fn revision(n: u64, document: &Doc, text: &str, status: RevisionStatus) -> DocRevision {
    DocRevision {
        base: base("doc_revision", n),
        doc: Link::new(document.base.id.clone()),
        text: text.into(),
        text_hash: hex::encode(Sha256::digest(text.as_bytes())),
        renderer: RendererMetadata {
            name: "original".into(),
            version: "fixture".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status,
        rendered_at: document.base.created_at,
    }
}

fn node(n: u64, revision: &DocRevision, end: u32) -> DocNode {
    DocNode {
        base: base("doc_node", n),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Chunk,
        span: TextSpan::new(0, end),
        node_key: format!("node-{n}"),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    }
}

struct Population {
    docs: Vec<Doc>,
    revisions: Vec<DocRevision>,
    nodes: Vec<DocNode>,
    sources: Vec<Source>,
}

/// Case A (zero revisions), B (active/superseded/active, same bytes), C (three
/// active, none matching), a stored-hash label difference, valid empty text and
/// one ordinary document.
fn repair_population() -> Population {
    let mut p = Population {
        docs: vec![],
        revisions: vec![],
        nodes: vec![],
        sources: vec![],
    };
    let ordinary = doc(1, "Ordinary body\n");
    let ordinary_rev = revision(101, &ordinary, &ordinary.text, RevisionStatus::Active);
    p.nodes.push(node(201, &ordinary_rev, 8));
    p.revisions.push(ordinary_rev);
    p.docs.push(ordinary);
    p.docs.push(doc(2, "Zero revisions body\n"));
    let tie = doc(3, "Same bytes three times\n");
    let root = revision(102, &tie, &tie.text, RevisionStatus::Active);
    let mut superseded = revision(103, &tie, &tie.text, RevisionStatus::Superseded);
    superseded.supersedes = Some(Link::new(root.base.id.clone()));
    let mut noded = revision(104, &tie, &tie.text, RevisionStatus::Active);
    noded.supersedes = Some(Link::new(superseded.base.id.clone()));
    p.nodes.push(node(202, &noded, 4));
    p.nodes.push(node(203, &noded, 9));
    p.revisions.extend([root, superseded, noded]);
    p.docs.push(tie);
    let edited = doc(4, "Edited body\n");
    for n in 105..108 {
        p.revisions.push(revision(
            n,
            &edited,
            "Longer rendered original body\n",
            RevisionStatus::Active,
        ));
    }
    p.docs.push(edited);
    let label = doc(5, "Label differs\n");
    let mut label_rev = revision(108, &label, &label.text, RevisionStatus::Active);
    label_rev.text_hash = "f".repeat(64);
    p.nodes.push(node(204, &label_rev, 5));
    p.revisions.push(label_rev);
    p.docs.push(label);
    p.docs.push(doc(6, ""));
    // A preserved node whose stored span splits a two-byte character.
    let split = doc(7, "Hä split\n");
    let split_rev = revision(109, &split, &split.text, RevisionStatus::Active);
    p.nodes.push(node(205, &split_rev, 2));
    p.revisions.push(split_rev);
    p.docs.push(split);
    p
}

fn plan_fixture(root: &Path, population: &Population) -> std::path::PathBuf {
    plan_fixture_grouped(root, population, &BTreeMap::new())
}

/// `keys` places documents in one derived source group per source key.
fn plan_fixture_grouped(
    root: &Path,
    population: &Population,
    keys: &BTreeMap<String, String>,
) -> std::path::PathBuf {
    std::fs::write(root.join("keys.json"), serde_json::to_vec(keys).unwrap()).unwrap();
    let tables = serde_json::json!({
        "doc": population.docs, "doc_revision": population.revisions,
        "doc_node": population.nodes, "source": population.sources,
        "migration_history": [{"id":"migration_history:fake_embedding_purge_v1","name":"fake_embedding_purge_v1","checksum":"fake-embedding-ramp-v1","applied_at":"2026-01-01T00:00:00Z"}],
    });
    std::fs::write(
        root.join("tables.json"),
        serde_json::to_vec(&tables).unwrap(),
    )
    .unwrap();
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let code = r"
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1])/'scripts/migration'))
import preservation_plan as p
root=Path(sys.argv[2]); tables=json.loads((root/'tables.json').read_text())
snapshot=root/'snapshot.json'; idmap=root/'idmap.jsonl'
snapshot.write_bytes(p.canonical({'backend':'elephant-db','version':1,'exported_at':'2026-01-03T00:00:00Z','tables':tables}))
keys=json.loads((root/'keys.json').read_text())
def entry(d):
    e={'old_doc_id':d['id'],'class':'source_less','content_sha256':p.value_hash({'title':d['title'],'text':d['text']})}
    if d['id'] in keys: e.update({'class':'derived','source_key':keys[d['id']]})
    return e
idmap.write_bytes(b''.join(p.canonical(entry(d))+b'\n' for d in tables.get('doc',[])))
p.inventory(snapshot,idmap,root/'plan',space='default',target_space='household',snapshot_sha256=p.file_sha(snapshot),idmap_sha256=p.file_sha(idmap))
";
    let output = std::process::Command::new("python3")
        .args(["-c", code])
        .arg(workspace)
        .arg(root)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "planner: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    root.join("plan/plan.json")
}

fn projected(document: &Doc) -> Doc {
    let mut document = document.clone();
    document.base.space_id = "household".into();
    document
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn repaired_revisions_import_end_to_end_with_explicit_counts() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let population = repair_population();
    let plan = plan_fixture(root, &population);
    let config = integration_tests::write_config(root);
    let ledger = root.join("transfer.sqlite");
    let report = root.join("result.json");
    let receipts = root.join("adoption.jsonl");
    let spool = SourceSpool::open(&plan, &ledger).unwrap();
    let source_sha = spool.source_sha256.clone();
    let adoption = super::super::historical_adopt::prepare(
        &spool,
        &plan,
        &config,
        &root.join("adoption.sqlite"),
    )
    .unwrap();
    let storage = StorageClient::new_memory().await.unwrap();
    let report_saved = report.clone();
    storage
        .with_transfer_barrier(&source_sha, move |exclusive| async move {
            Box::pin(copy(
                &spool, &exclusive, &ledger, &report, adoption, &receipts,
            ))
            .await
            .map_err(|error| {
                elephant_storage::StorageError::DataIntegrityError(format!("{error:#}"))
            })?;
            Ok(())
        })
        .await
        .unwrap();
    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(report_saved).unwrap()).unwrap();
    assert_eq!(
        result["state"],
        "initial_history_reconciled_vector_coverage_pending"
    );
    let counts = &result["adoption"]["revision_accounting"];
    assert_eq!(counts["documents"], 7);
    assert_eq!(counts["active_original"], 3);
    assert_eq!(counts["active_original_stored_hash_differs"], 1);
    assert_eq!(counts["tie_resolved"], 1);
    assert_eq!(counts["migration_derived"], 3);
    assert_eq!(counts["migration_derived_by_reason"]["zero_revisions"], 2);
    assert_eq!(
        counts["migration_derived_by_reason"]["no_active_text_match"],
        1
    );
    assert_eq!(counts["empty_text_documents"], 1);
    assert_eq!(counts["retained_only"]["live"], 0);
    assert_eq!(counts["retained_original_revisions"]["active"], 4);
    assert_eq!(counts["retained_original_revisions"]["superseded"], 1);
    assert_eq!(counts["derived_superseded_interpretations"], 4);
    assert_eq!(counts["unaddressable_node_documents"], 1);
    assert_eq!(counts["unaddressable_nodes"], 1);
    assert_eq!(result["adoption"]["groups"], 7);
    let revisions = DocRevisionRepository::new(storage.clone());
    // Every original revision is preserved with its original status.
    for original in &population.revisions {
        let stored = revisions
            .get("household", &original.base.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, original.status);
        assert_eq!(stored.text, original.text);
        assert_eq!(stored.text_hash, original.text_hash);
    }
    // Derived revisions carry the exact document bytes and their provenance.
    for n in [1, 3, 5] {
        let derived = migration_derived_revision(&projected(&population.docs[n]));
        let stored = revisions
            .get("household", &derived.base.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored, derived);
        assert_eq!(stored.renderer.name, MIGRATION_DERIVED_RENDERER);
        assert_eq!(stored.text.as_bytes(), population.docs[n].text.as_bytes());
    }
    for n in [0, 2, 4] {
        assert!(revisions
            .get(
                "household",
                &migration_derived_revision(&projected(&population.docs[n]))
                    .base
                    .id
            )
            .await
            .unwrap()
            .is_none());
    }
}

#[test]
fn collect_all_preflight_reports_every_refusal_class_and_repair_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut population = repair_population();
    // Two documents in different groups whose node spans address no text:
    // recorded and preserved, not refused.
    for (n, text) in [(8, "Short\n"), (9, "Tiny\n")] {
        let document = doc(n, text);
        let original = revision(300 + n, &document, text, RevisionStatus::Active);
        population.nodes.push(node(200 + n, &original, 999));
        population.revisions.push(original);
        population.docs.push(document);
    }
    // A document whose original source is deleted.
    let mut source = Source::new(
        base("source", 10),
        SourceType::Manual,
        "synthetic-original".into(),
    );
    source.base.deleted_at = Some("2026-01-02T00:00:00Z".parse().unwrap());
    let mut sourced = doc(10, "Sourced body\n");
    sourced.source = Some(Link::new(source.base.id.clone()));
    population.revisions.push(revision(
        310,
        &sourced,
        &sourced.text,
        RevisionStatus::Active,
    ));
    population.docs.push(sourced);
    population.sources.push(source);
    // One derived group whose two documents differ in policy.
    let mut keys = BTreeMap::new();
    for (n, level) in [(11, 0), (12, 5)] {
        let mut document = doc(n, "Grouped body\n");
        document.base.security.level = level;
        population.revisions.push(revision(
            300 + n,
            &document,
            &document.text,
            RevisionStatus::Active,
        ));
        keys.insert(document.base.id.to_string(), "shared-key".to_owned());
        population.docs.push(document);
    }
    let plan = plan_fixture_grouped(root, &population, &keys);
    let config = integration_tests::write_config(root);
    let spool = SourceSpool::open(&plan, &root.join("transfer.sqlite")).unwrap();
    let report = super::super::historical_adopt::preflight_report(
        &spool,
        &plan,
        &config,
        &root.join("adoption.sqlite"),
    );
    assert_eq!(report.status, "refused");
    assert_eq!(report.refusals.len(), 2);
    let deleted = &report.refusals["historical original source is deleted"];
    assert_eq!(deleted.count, 1);
    assert_eq!(deleted.documents, vec![id("doc", 10).to_string()]);
    let policy = &report.refusals
        ["historical group has differing policy, subjects, completeness or lifecycle"];
    assert_eq!(policy.count, 1);
    assert_eq!(policy.documents.len(), 2);
    // Repairs in every other group are still evaluated and counted.
    assert_eq!(report.accounting.tie_resolved, 1);
    assert_eq!(report.accounting.migration_derived, 3);
    assert_eq!(report.accounting.active_original_stored_hash_differs, 1);
    assert_eq!(report.accounting.unaddressable_node_documents, 3);
    assert_eq!(report.accounting.unaddressable_nodes, 3);
    assert_eq!(report.lineage_checked_documents, 9);
    // Import refuses with the same classes, before any target exists.
    let spool = SourceSpool::open(&plan, &root.join("transfer-2.sqlite")).unwrap();
    let error = super::super::historical_adopt::prepare(
        &spool,
        &plan,
        &config,
        &root.join("adoption-2.sqlite"),
    )
    .err()
    .unwrap()
    .to_string();
    assert!(error.contains("historical original source is deleted=1"));
    assert!(error.contains("differing policy, subjects, completeness or lifecycle=1"));
    assert!(!error.contains("doc:"), "identities stay in local reports");
}

/// Copy one relation row shaped like an Elephant export (`__`, `in`, `out`).
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn rel_copy_outcome(mutate: &(dyn Fn(&mut serde_json::Value) + Sync)) -> String {
    use elephant_types::records::entity::EntityType;
    use elephant_types::records::Entity;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let subject = Entity::new(base("entity", 1), EntityType::new("person"), "S".into());
    let object = Entity::new(base("entity", 2), EntityType::new("person"), "O".into());
    let mut rel = serde_json::json!({
        "__": true, "confidence": 0.5,
        "created_at": "2026-09-01T10:11:12.123456Z", "created_by": "fixture",
        // Evidence and run links stay out: this exercises the copy contract only.
        "evidence": [],
        "id": id("rel", 10).to_string(),
        "in": subject.base.id.to_string(), "out": object.base.id.to_string(),
        "subject": subject.base.id.to_string(), "object": object.base.id.to_string(),
        "provenance": {"chain": [], "sources": []},
        "rel_type": "knows",
        "security": {"handling": [], "labels": [], "level": 0, "policy_id": "fixture-policy"},
        "space_id": "default", "status": "approved",
        "subjects": [subject.base.id.to_string()], "subjects_state": "complete",
        "updated_at": "2026-09-01T10:11:12.123456Z",
        "validity_window": {"start": "2026-09-01T10:11:12.123456Z"},
    });
    mutate(&mut rel);
    let tables = serde_json::json!({
        "entity": [subject, object], "rel": [rel],
        "migration_history": [{"id":"migration_history:fake_embedding_purge_v1","name":"fake_embedding_purge_v1","checksum":"fake-embedding-ramp-v1","applied_at":"2026-01-01T00:00:00Z"}],
    });
    std::fs::write(
        root.join("tables.json"),
        serde_json::to_vec(&tables).unwrap(),
    )
    .unwrap();
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let code = r"
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1])/'scripts/migration'))
import preservation_plan as p
root=Path(sys.argv[2]); tables=json.loads((root/'tables.json').read_text())
snapshot=root/'snapshot.json'; idmap=root/'idmap.jsonl'
snapshot.write_bytes(p.canonical({'backend':'elephant-db','version':1,'exported_at':'2026-01-03T00:00:00Z','tables':tables}))
idmap.write_bytes(b'')
p.inventory(snapshot,idmap,root/'plan',space='default',target_space='household',snapshot_sha256=p.file_sha(snapshot),idmap_sha256=p.file_sha(idmap))
";
    let output = std::process::Command::new("python3")
        .args(["-c", code])
        .arg(workspace)
        .arg(root)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .unwrap();
    if !output.status.success() {
        return format!(
            "planner: {}",
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .last()
                .unwrap_or("")
        );
    }
    let plan = root.join("plan/plan.json");
    let config = integration_tests::write_config(root);
    let ledger = root.join("transfer.sqlite");
    let spool = match SourceSpool::open(&plan, &ledger) {
        Ok(spool) => spool,
        Err(error) => return format!("spool: {error:#}"),
    };
    let source_sha = spool.source_sha256.clone();
    let adoption = match super::super::historical_adopt::prepare(
        &spool,
        &plan,
        &config,
        &root.join("adoption.sqlite"),
    ) {
        Ok(adoption) => adoption,
        Err(error) => return format!("prepare: {error:#}"),
    };
    let storage = StorageClient::new_memory().await.unwrap();
    let report = root.join("result.json");
    let receipts = root.join("adoption.jsonl");
    let outcome = storage
        .with_transfer_barrier(&source_sha, move |exclusive| async move {
            Box::pin(copy(
                &spool, &exclusive, &ledger, &report, adoption, &receipts,
            ))
            .await
            .map_err(|error| {
                elephant_storage::StorageError::DataIntegrityError(format!("{error:#}"))
            })?;
            Ok(())
        })
        .await;
    format!("{outcome:?}")
}

#[tokio::test]
async fn relation_rows_copy_through_relate_with_exact_pair_hash() {
    // $this of a RELATE record carries the engine's `__: true` edge marker.
    assert_eq!(rel_copy_outcome(&|_| ()).await, "Ok(())");
    let deleted = rel_copy_outcome(&|rel| {
        rel["deleted_at"] = serde_json::json!("2026-09-02T10:11:12.123456Z");
        rel["confidence"] = serde_json::json!(0.899_999_976_158_142_1);
        rel["validity_window"] = serde_json::json!({"start": "2026-09-01T00:00:00Z"});
    })
    .await;
    assert_eq!(deleted, "Ok(())");
    // A reference the target will not hold is recorded unresolved, not refused.
    let dangling = rel_copy_outcome(&|rel| {
        rel["evidence"] = serde_json::json!([{"assertion": id("assertion", 90).to_string(),
            "span": {"end": 5, "node": id("doc_node", 91).to_string(), "quote_hash": "abc",
                     "revision": id("doc_revision", 92).to_string(), "start": 0},
            "time_basis": "observed_at", "time_value": "2026-09-01T10:11:12.123456Z"}]);
    })
    .await;
    assert_eq!(dangling, "Ok(())");
}
