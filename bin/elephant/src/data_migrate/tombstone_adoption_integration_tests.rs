//! New full copy/adoption regressions. All data is synthetic; no provider calls.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_storage::{Repository, StorageClient};
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{
    BaseFields, Doc, DocNode, DocRevision, Entity, Event, Source, SourceType,
};
use elephant_types::{Link, RecordId, TableName};

#[expect(
    clippy::panic,
    reason = "Malformed synthetic fixture data must fail this test."
)]
fn fixture(root: &Path, document_backed: bool, defect: Option<&str>) -> std::path::PathBuf {
    let base = |table, n| {
        let id: RecordId = format!("{table}:00000000-0000-4000-8000-{n:012}")
            .parse()
            .unwrap();
        let mut base = BaseFields::new(id, "default".into(), "synthetic-original".into());
        base.created_at = "2026-01-01T00:00:00Z".parse().unwrap();
        base.updated_at = base.created_at;
        base.security.policy_id = "fixture-policy".into();
        base
    };
    let live = Entity::new(base("entity", 1), EntityType::new("person"), "Live".into());
    let mut tomb = Entity::new(
        base("entity", 2),
        EntityType::new("person"),
        "DO_NOT_EXPOSE_NAME".into(),
    );
    tomb.base.deleted_at = Some("2026-01-02T00:00:00Z".parse().unwrap());
    tomb.aliases = vec!["DO_NOT_EXPOSE_ALIAS".into()];
    tomb.metadata = serde_json::json!({"name_embedding":[-0.0,0.5],"name_embedding_model":"original-model","name_embedding_text_hash":"original-hash","private":"DO_NOT_EXPOSE_METADATA"});
    let mut source = Source::new(
        base("source", 3),
        SourceType::Manual,
        "synthetic-original".into(),
    );
    source.external_id = Some("synthetic-original".into());
    let mut event = Event::new(
        base("event", 4),
        "Retained event",
        vec![],
        vec![Link::new(source.base.id.clone())],
    )
    .unwrap();
    event.base.subjects = vec![
        Link::new(tomb.base.id.clone()),
        Link::new(live.base.id.clone()),
        Link::new(tomb.base.id.clone()),
    ];
    match defect {
        Some("missing") => event.base.subjects[0] = Link::new(RecordId::new_v4(TableName::Entity)),
        Some("foreign") => tomb.base.space_id = "foreign".into(),
        Some("non_entity") => event.base.subjects[0] = Link::new(source.base.id.clone()),
        None => (),
        _ => panic!("unknown fixed defect"),
    }
    let mut tables = serde_json::json!({"entity":[live,tomb],"event":[event],"source":[source]});
    if document_backed {
        let doc = Doc {
            base: base("doc", 5),
            title: "Original".into(),
            text: "Original evidence\n".into(),
            source: Some(Link::new(source.base.id)),
            sidecar_text: None,
            media_attachments: vec![],
            rendition_key: "synthetic-doc".into(),
            metadata: serde_json::json!({}),
        };
        let revision = DocRevision {
            base: base("doc_revision", 6),
            doc: Link::new(doc.base.id.clone()),
            text: doc.text.clone(),
            text_hash: hex::encode(Sha256::digest(doc.text.as_bytes())),
            renderer: RendererMetadata {
                name: "original".into(),
                version: "fixture".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: doc.base.created_at,
        };
        let node = DocNode {
            base: base("doc_node", 7),
            revision: Link::new(revision.base.id.clone()),
            role: NodeRole::Chunk,
            span: TextSpan::new(0, u32::try_from(doc.text.len()).unwrap()),
            node_key: "original".into(),
            text: None,
            parent: None,
            position: 0,
            depth: 0,
            embedding_model: None,
            collection: None,
        };
        tables["doc"] = serde_json::json!([doc]);
        tables["doc_revision"] = serde_json::json!([revision]);
        tables["doc_node"] = serde_json::json!([node]);
    }
    tables["event"][0]["unknown_original"] = serde_json::json!({"lexical":" exact 🦉\n"});
    tables["migration_history"] = serde_json::json!([{"id":"migration_history:fake_embedding_purge_v1","name":"fake_embedding_purge_v1","checksum":"fake-embedding-ramp-v1","applied_at":"2026-01-01T00:00:00Z"}]);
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
idmap.write_bytes(b''.join(p.canonical({'old_doc_id':d['id'],'class':'source_less','content_sha256':p.value_hash({'title':d['title'],'text':d['text']})})+b'\n' for d in tables.get('doc',[])))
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

#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn full_adoption(document_backed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let plan = fixture(root, document_backed, None);
    let config = integration_tests::write_config(root);
    let ledger = root.join("transfer.sqlite");
    let report = root.join("result.json");
    let receipts = root.join("adoption.jsonl");
    let spool = SourceSpool::open(&plan, &ledger).unwrap();
    let source_sha = spool.source_sha256.clone();
    let plan_sha = spool.plan_sha256.clone();
    let original_event = spool.page("event", None).unwrap().remove(0);
    let original_tomb = spool
        .page("entity", None)
        .unwrap()
        .into_iter()
        .find(|row| row.id.ends_with("000002"))
        .unwrap();
    let original_global = spool
        .page("migration_history", None)
        .unwrap()
        .remove(0)
        .lexical;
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
    let mut expected: Event = serde_json::from_str(&original_event.lexical).unwrap();
    expected.base.space_id = "household".into();
    let mut tomb: Entity = serde_json::from_str(&original_tomb.lexical).unwrap();
    tomb.base.space_id = "household".into();
    let events = elephant_storage::EventRepository::new(storage.clone());
    assert_eq!(
        events.get("household", &expected.base.id).await.unwrap(),
        Some(expected.clone())
    );
    let entities = elephant_storage::EntityRepository::new(storage.clone());
    assert!(entities
        .get("household", &tomb.base.id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        entities
            .get_many("household", std::slice::from_ref(&tomb.base.id), true)
            .await
            .unwrap(),
        vec![tomb.clone()]
    );
    let support =
        elephant_storage::source_publication::SourcePublicationRepository::new(storage.clone())
            .support_for_record("household", &tomb.base.id)
            .await
            .unwrap();
    assert!(
        support.is_empty(),
        "a historical target must never become publication support"
    );
    let reader = elephant_storage::read_eligibility::ReadEligibility::new(storage.clone());
    assert_eq!(
        Box::pin(reader.project(expected.clone(), &|_| true))
            .await
            .unwrap(),
        Some(expected.clone())
    );
    assert!(Box::pin(
        elephant_storage::read_eligibility::ReadEligibility::new(storage.clone())
            .project(expected.clone(), &|base| base.id != expected.base.id)
    )
    .await
    .unwrap()
    .is_none());
    let fence = events.begin_historical_read(&expected).await.unwrap();
    let placeholders = events.historical_participants(fence).await.unwrap();
    assert_eq!(
        placeholders
            .iter()
            .map(|p| p.subject_index)
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    let projected = serde_json::to_string(&placeholders).unwrap();
    assert!(!projected.contains("DO_NOT_EXPOSE"));
    assert!(placeholders.iter().all(|p| p.id == tomb.base.id));
    let mut added = expected.clone();
    added.base.id = RecordId::new_v4(TableName::Event);
    assert!(
        events.create(added).await.is_err(),
        "new links remain live-only"
    );
    for original in [&original_event, &original_tomb] {
        let lineage = elephant_storage::historical_source_pair::Lineage {
            initial_snapshot_sha256: source_sha.clone(),
            initial_plan_sha256: plan_sha.clone(),
            source_space_id: "default".into(),
            target_space_id: "household".into(),
            logical_id: original.id.parse().unwrap(),
        };
        let current =
            elephant_storage::historical_source_pair::read_current_source(&storage, &lineage)
                .await
                .unwrap();
        assert_eq!(current.lexical.as_deref(), Some(original.lexical.as_str()));
        let historical = elephant_storage::historical_source_pair::read_historical_source(
            &storage,
            &lineage,
            &current.version_key,
        )
        .await
        .unwrap();
        assert_eq!(historical.lexical, current.lexical);
    }
    let lineage = elephant_storage::historical_source_global::GlobalLineage {
        initial: elephant_storage::historical_source_pair_delta::SourceLineage {
            initial_snapshot_sha256: source_sha,
            initial_plan_sha256: plan_sha,
        },
        source_space_id: "default".into(),
        target_space_id: "household".into(),
    };
    let global = elephant_storage::historical_source_global::read_current(&storage, &lineage)
        .await
        .unwrap();
    assert_eq!(global.lexical.as_deref(), Some(original_global.as_str()));
}

#[tokio::test]
async fn retained_tombstone_document_full_copy_adoption_preserves_source_and_native() {
    full_adoption(true).await;
}
#[tokio::test]
async fn retained_tombstone_sourceless_full_copy_adoption_preserves_source_and_native() {
    full_adoption(false).await;
}
#[test]
fn retained_tombstone_full_input_refuses_invalid_identity_targets() {
    for defect in ["missing", "foreign", "non_entity"] {
        let dir = tempfile::tempdir().unwrap();
        let plan = fixture(dir.path(), false, Some(defect));
        assert!(
            SourceSpool::open(&plan, &dir.path().join("transfer.sqlite")).is_err(),
            "{defect}"
        );
    }
}
