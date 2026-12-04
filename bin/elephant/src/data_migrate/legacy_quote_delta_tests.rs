//! S1 delta catch-up over a store whose S0 import converted legacy quote
//! hashes (legacy-quote-sha256-v1). Changed, new, deleted and shared legacy
//! rows must end converted (or tombstoned) exactly as a fresh import of S1
//! would leave them; no verified legacy hash may come back.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::super::streaming::legacy_quote_integration_tests as fixture;
use super::*;
use elephant_storage::canonical_extension::NativeExtensionValue;
use elephant_storage::client::HistoricalCatchupSource;
use elephant_storage::historical_quote_conversion::{
    is_sha256_encoding, legacy_quote_hash, HistoricalQuoteConversion,
};
use elephant_storage::read_eligibility::ReadEligibility;
use elephant_storage::source_publication_manifest::SourcePublicationManifestRepository;
use elephant_storage::{
    AssertionRepository, AttributeRepository, RelRepository, Repository, StorageClient,
    StorageConfig,
};
use elephant_types::publication::PublicationFence;
use elephant_types::records::EvidenceSpan;
use std::collections::{BTreeMap, BTreeSet};

/// S1 edits, by fixture label. Every edited row carries a verified legacy
/// span in S0 and keeps its legacy span in S1, as the old writer would.
#[derive(Clone, Copy, Debug)]
enum Edit {
    /// The converted `legacy-span` assertion changes its object text.
    Update,
    /// A new assertion with a verified legacy span on the same revision.
    Create,
    /// The converted `rel-legacy` relation is soft-deleted.
    SoftDelete,
    /// The converted `rel-shared` relation (member of both document groups)
    /// changes its confidence.
    Shared,
}

impl Edit {
    const fn label(self) -> &'static str {
        match self {
            Self::Update => "update",
            Self::Create => "create",
            Self::SoftDelete => "delete",
            Self::Shared => "shared",
        }
    }
}

fn successor(root: &Path, edits: &[Edit]) {
    let mut code = String::from(
        r"
import copy,json,sys,uuid
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1])/'scripts/migration'))
import preservation_plan as p
r=Path(sys.argv[2]);old=json.loads((r/'quote-snapshot.json').read_text());new=copy.deepcopy(old);new['exported_at']='2026-10-16T00:00:00Z'
def key(table,label): return table+':'+str(uuid.uuid5(uuid.NAMESPACE_URL,'legacy-quote:'+label))
def row(table,label): return next(x for x in new['tables'][table] if x['id']==key(table,label))
at='2026-10-16T00:00:00Z'
edits=set(sys.argv[3].split(','))
if 'update' in edits:
 a=row('assertion','legacy-span');a['object_text']='legacy-span updated in S1';a['updated_at']=at
if 'create' in edits:
 a=copy.deepcopy(row('assertion','legacy-span'));a['id']=key('assertion','legacy-new');a['assertion_key']='legacy-new';a['object_text']='legacy-new';a['created_at']=at;a['updated_at']=at
 new['tables']['assertion'].append(a)
if 'delete' in edits:
 x=row('rel','rel-legacy');x['deleted_at']=at;x['updated_at']=at
if 'shared' in edits:
 x=row('rel','rel-shared');x['confidence']=0.75;x['updated_at']=at
snapshot=r/'quote-s1.json';snapshot.write_bytes(p.canonical(new));changes=[]
for table in sorted(new['tables']):
 before={x['id']:x for x in old['tables'].get(table,[])};after={x['id']:x for x in new['tables'][table]}
 for k in sorted(before.keys()|after.keys()):
  a,b=before.get(k),after.get(k)
  if a==b:continue
  ks=(a or {}).keys()|(b or {}).keys()
  changes.append({'table':table,'key':k,'class':'graph','kind':p.change_kind(a,b),'flags':[],'changed_fields':sorted(f for f in ks if (f in (a or {}))!=(f in (b or {})) or p.canonical((a or {}).get(f))!=p.canonical((b or {}).get(f))),'dependency_rank':1,'updated_at':{'s0':(a or {}).get('updated_at'),'s1':(b or {}).get('updated_at')},'deleted_at':{'s0':(a or {}).get('deleted_at'),'s1':(b or {}).get('deleted_at')},'row_sha256':{'s0':p.value_hash(a) if a else None,'s1':p.value_hash(b) if b else None},'before':a,'after':b})
assert len(changes)==len(edits),changes
change_file=r/'quote-changes.jsonl';change_file.write_bytes(b''.join(p.canonical(c)+b'\n' for c in changes))
p.inventory(snapshot,r/'idmap.jsonl',r/'quote-s1-plan',space='default',target_space='household',snapshot_sha256=p.file_sha(snapshot),idmap_sha256=p.file_sha(r/'idmap.jsonl'),operational_disposition='managed_archive_v1')
plan=json.loads((r/'quote-plan/plan.json').read_text());p.delta(r/'quote-plan/inventory.sqlite',change_file,snapshot,r/'quote-delta',before_snapshot_sha256=plan['snapshot_sha256'],after_snapshot_sha256=p.file_sha(snapshot),changes_sha256=p.file_sha(change_file),baseline_sha256=plan['inventory_sha256'])
",
    );
    code.push('\n');
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let labels = edits
        .iter()
        .map(|edit| edit.label())
        .collect::<Vec<_>>()
        .join(",");
    let output = std::process::Command::new("python3")
        .args(["-B", "-c", &code])
        .arg(workspace)
        .arg(root)
        .arg(labels)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn client(root: &Path) -> StorageClient {
    StorageClient::new_with_durability(
        StorageConfig {
            url: format!("rocksdb://{}", root.join("target").display()),
            ..StorageConfig::default()
        },
        None,
        Some(root.join("journal")),
    )
    .await
    .unwrap()
}

fn args(root: &Path) -> DataMigrateDeltaArgs {
    DataMigrateDeltaArgs {
        native_proof: super::super::NativeBaselineProofArgs::default(),
        baseline_plan: root.join("quote-plan/plan.json"),
        baseline_report: root.join("initial.json"),
        baseline_receipts: root.join("initial.catchup-bindings.jsonl"),
        baseline_ledger: root.join("initial.sqlite"),
        delta_plan: root.join("quote-delta/delta.json"),
        s1_plan: root.join("quote-s1-plan/plan.json"),
        historical_config: root.join("space-request.json"),
        scratch: root.join("s1-scratch"),
        report: root.join("s1-report.json"),
        accept_deletions: true,
        target: super::super::TransferTarget {
            url: Some(format!("rocksdb://{}", root.join("target").display())),
            namespace: None,
            database: None,
        },
    }
}

/// No span may carry the verified legacy value again; each must be SHA-256.
fn spans_are_converted(spans: &[&EvidenceSpan], legacy: &str) {
    for span in spans {
        assert_ne!(span.quote_hash, legacy, "a verified legacy hash came back");
        assert!(is_sha256_encoding(&span.quote_hash), "{}", span.quote_hash);
    }
}

/// Import S0 with the declared conversion, apply the S1 delta, and check the
/// final rows: every edited or created legacy span is converted, deleted rows
/// are tombstoned, untouched rows keep their S0 conversion, and the reader
/// accepts every live converted row.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the native client and repositories through custody, checks and the owned close."
)]
async fn delta_over_converted(edits: &[Edit]) -> anyhow::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let client = client(root).await;
    let initial = Box::pin(fixture::import(root, &client)).await;
    assert_eq!(
        initial["adoption"]["quote_conversion"]["rows_converted"]["assertion"],
        2
    );
    let quote: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("quote-fixture.json")).unwrap()).unwrap();
    let legacy = quote["legacy"].as_str().unwrap().to_owned();
    assert_eq!(legacy, legacy_quote_hash(quote["quote"].as_str().unwrap()));
    let converted = hex::encode(Sha256::digest(quote["quote"].as_str().unwrap().as_bytes()));
    successor(root, edits);
    let result = Box::pin(run_inner(
        args(root),
        Some(client.clone()),
        DeltaFault::None,
    ))
    .await;
    if let Err(error) = result {
        client.close_owned_command_connection(60_000).await.ok();
        return Err(error);
    }
    assert!(client.recovery_status().ready);
    let output: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("s1-report.json")).unwrap()).unwrap();
    assert_eq!(
        output["state"],
        "history_reconciled_current_embedding_coverage_pending"
    );
    assert_eq!(output["changes"], edits.len());
    assert_eq!(output["batches"], 1);
    let reader = ReadEligibility::new(client.clone());
    let assertions = AssertionRepository::new(client.clone());
    let attributes = AttributeRepository::new(client.clone());
    let rels = RelRepository::new(client.clone());
    // Rows the delta touched, and the S0-converted rows it did not.
    let mut live_assertions = vec!["legacy-span", "legacy-span-2"];
    if edits.iter().any(|edit| matches!(edit, Edit::Create)) {
        live_assertions.push("legacy-new");
    }
    for label in live_assertions {
        let row = assertions
            .get("household", &fixture::key("assertion", label))
            .await?
            .unwrap_or_else(|| panic!("{label} absent"));
        spans_are_converted(&[&row.evidence], &legacy);
        if label != "legacy-span-2" {
            assert_eq!(row.evidence.quote_hash, converted, "{label}");
        }
        if label == "legacy-span" && edits.iter().any(|edit| matches!(edit, Edit::Update)) {
            assert_eq!(
                row.object_text.as_deref(),
                Some("legacy-span updated in S1")
            );
        }
        assert!(
            reader.project(row, &|_| true).await?.is_some(),
            "{label} is not current"
        );
    }
    let attribute = attributes
        .get("household", &fixture::key("attribute", "attribute-legacy"))
        .await?
        .unwrap();
    assert_eq!(attribute.evidence[0].span.quote_hash, converted);
    assert!(reader.project(attribute, &|_| true).await?.is_some());
    let shared = rels
        .get("household", &fixture::key("rel", "rel-shared"))
        .await?
        .unwrap();
    spans_are_converted(
        &shared.evidence.iter().map(|e| &e.span).collect::<Vec<_>>(),
        &legacy,
    );
    if edits.iter().any(|edit| matches!(edit, Edit::Shared)) {
        assert!((shared.confidence - 0.75).abs() < f32::EPSILON);
    }
    assert!(reader.project(shared, &|_| true).await?.is_some());
    let deleted = edits.iter().any(|edit| matches!(edit, Edit::SoftDelete));
    let rel = rels
        .get_with_deleted("household", &fixture::key("rel", "rel-legacy"))
        .await?
        .unwrap();
    assert_eq!(rel.base.deleted_at.is_some(), deleted);
    if deleted {
        assert!(rels
            .get("household", &fixture::key("rel", "rel-legacy"))
            .await?
            .is_none());
    } else {
        assert_eq!(rel.evidence[0].span.quote_hash, converted);
        assert!(reader.project(rel, &|_| true).await?.is_some());
    }
    // A wrong legacy value stays exactly as imported, and refused.
    let wrong = assertions
        .get("household", &fixture::key("assertion", "wrong-legacy"))
        .await?
        .unwrap();
    assert_ne!(wrong.evidence.quote_hash, converted);
    assert!(reader.project(wrong, &|_| true).await?.is_none());
    reader.verify_current().await?;
    // No graph row carries the verified legacy value again, except a row the
    // delta soft-deleted: tombstones are never converted (as in a fresh
    // import of S1) and are not readable.
    let mut response = client
        .query_bind_checked(
            "SELECT VALUE type::string(id) FROM assertion, attribute, rel WHERE space_id = 'household' AND string::contains(type::string(evidence), $legacy)",
            BTreeMap::from([(
                "legacy".to_owned(),
                NativeExtensionValue::from(legacy.as_str()),
            )]),
        )
        .await?;
    // The engine renders record ids without the UUID hyphens.
    let legacy_rows: BTreeSet<String> = response.take::<Vec<String>>(0)?.into_iter().collect();
    let tombstone = fixture::key("rel", "rel-legacy")
        .to_string()
        .replace('-', "");
    assert_eq!(
        legacy_rows,
        if deleted {
            BTreeSet::from([tombstone])
        } else {
            BTreeSet::new()
        }
    );
    // Accounting: the S1 regeneration records a conversion exactly once for
    // each live row the delta wrote in legacy form; rows converted at S0 and
    // unchanged are certified, not converted again.
    let recorded = recorded_conversions(root, &client).await?;
    let mut expected = BTreeMap::new();
    for edit in edits {
        let (id, spans) = match edit {
            Edit::Update => (fixture::key("assertion", "legacy-span"), 1),
            Edit::Create => (fixture::key("assertion", "legacy-new"), 1),
            Edit::SoftDelete => continue,
            Edit::Shared => (fixture::key("rel", "rel-shared"), 2),
        };
        expected.insert(id.to_string(), spans);
    }
    assert_eq!(
        recorded
            .iter()
            .map(|(id, spans)| (id.clone(), spans.len()))
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    for conversion in recorded.values().flatten() {
        assert!(!is_sha256_encoding(&conversion.original));
        assert!(is_sha256_encoding(&conversion.converted));
        if conversion.converted == converted {
            assert_eq!(conversion.original, legacy);
        }
    }
    drop((assertions, attributes, rels, reader));
    client.close_owned_command_connection(60_000).await?;
    Ok(())
}

/// Conversions recorded in the proofs of the S1 baseline publications, by row.
async fn recorded_conversions(
    root: &Path,
    client: &StorageClient,
) -> anyhow::Result<BTreeMap<String, Vec<HistoricalQuoteConversion>>> {
    let manifests = SourcePublicationManifestRepository::new(client.clone());
    let mut recorded = BTreeMap::new();
    for line in std::fs::read_to_string(root.join("s1-report.catchup-bindings.jsonl"))?.lines() {
        let binding: HistoricalCatchupSource = serde_json::from_str(line)?;
        let fence = PublicationFence {
            source_id: binding.source_id.clone(),
            generation: binding.head.generation.clone(),
            revision_id: binding.head.published_revision.clone().unwrap(),
            operation_id: binding.head.operation_id.clone(),
        };
        let manifest = manifests.get("household", &fence).await?.unwrap();
        let proof = manifest.historical_adoption.unwrap();
        for (id, conversions) in proof.quote_conversions {
            assert!(
                recorded.insert(id.to_string(), conversions).is_none(),
                "{id} converted twice"
            );
        }
    }
    drop(manifests);
    Ok(recorded)
}

#[tokio::test]
async fn delta_creates_a_legacy_row_that_ends_converted() {
    delta_over_converted(&[Edit::Create]).await.unwrap();
}

#[tokio::test]
async fn delta_updates_a_converted_row_and_keeps_it_converted() {
    delta_over_converted(&[Edit::Update]).await.unwrap();
}

#[tokio::test]
async fn delta_soft_deletes_a_converted_row() {
    delta_over_converted(&[Edit::SoftDelete]).await.unwrap();
}

#[tokio::test]
async fn delta_updates_a_converted_row_shared_by_two_groups() {
    delta_over_converted(&[Edit::Shared]).await.unwrap();
}

#[tokio::test]
async fn delta_with_changed_new_deleted_and_shared_legacy_rows() {
    delta_over_converted(&[Edit::Update, Edit::Create, Edit::SoftDelete, Edit::Shared])
        .await
        .unwrap();
}

/// The converted before image is an exact guard, not a relaxation: a
/// converted row changed in the target after adoption still refuses the
/// delta, and nothing commits. (The raw write also moves the target epoch,
/// which the catch-up fences first; the exact row check is covered by the
/// storage unit control on `apply_recorded_transfer`.)
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the native client through the refused catch-up, the check and the owned close."
)]
async fn delta_still_refuses_a_converted_row_changed_after_adoption() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let client = client(root).await;
    Box::pin(fixture::import(root, &client)).await;
    let id = fixture::key("assertion", "legacy-span");
    client
        .query_bind_checked(
            "UPDATE $id SET confidence = 0.9",
            BTreeMap::from([(
                "id".to_owned(),
                NativeExtensionValue::from(elephant_storage::surreal::thing_from_record_id(&id)),
            )]),
        )
        .await
        .unwrap();
    successor(root, &[Edit::Update]);
    let error = Box::pin(run_inner(
        args(root),
        Some(client.clone()),
        DeltaFault::None,
    ))
    .await
    .expect_err("a changed converted row refuses");
    let text = format!("{error:#}");
    assert!(
        text.contains("catch-up target epoch changed")
            || text.contains("historical source delta binding differs")
            || text.contains("historical_delta_row_changed"),
        "{text}"
    );
    let row = AssertionRepository::new(client.clone())
        .get("household", &id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        row.object_text.as_deref(),
        Some("legacy-span updated in S1")
    );
    assert!((row.confidence - 0.9).abs() < f32::EPSILON);
    client.close_owned_command_connection(60_000).await.unwrap();
}
