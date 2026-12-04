//! Declared legacy quote-hash conversion (A2) and zero-span snapshot
//! classification (B1) through the real planner, copy and adoption path.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::legacy_assertion_literal_integration_tests::python;
use super::*;
use elephant_storage::historical_quote_conversion::legacy_quote_hash;
use elephant_storage::read_eligibility::ReadEligibility;
use elephant_storage::{AssertionRepository, AttributeRepository, Repository};
use elephant_types::records::{Assertion, Attribute};
use elephant_types::RecordId;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Labels of the fixture rows (`UUIDv5` keys in the Python fixture).
const LABELS: &[&str] = &[
    "legacy-span",
    "legacy-span-2",
    "modern-span",
    "wrong-legacy",
    "zero-span-in-group",
    "attribute-legacy",
    "attribute-zero-span",
];

pub fn key(table: &str, label: &str) -> RecordId {
    format!(
        "{table}:{}",
        uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            format!("legacy-quote:{label}").as_bytes()
        )
    )
    .parse()
    .unwrap()
}

/// Planner fixture plus rows whose evidence cites the fixture's own revision:
/// a legacy-hashed span (and an attribute citing it with the same span), a
/// modern span, a wrong legacy value, and a 0..0 span whose placeholder points
/// at the same group revision (with a work run that does not exist), plus an
/// attribute with a 0..0 span citing it.
fn fixture(root: &Path) -> std::path::PathBuf {
    integration_tests::planner_fixture_mode(root, "managed_archive_v1");
    python(
        root,
        r"
import copy,hashlib,json,sys,uuid
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1])/'scripts/migration'))
import preservation_plan as p
M=(1<<64)-1
def rotl(x,b): return ((x<<b)|(x>>(64-b)))&M
def sip13(data):
 v0,v1,v2,v3=0x736f6d6570736575,0x646f72616e646f6d,0x6c7967656e657261,0x7465646279746573
 def rnd():
  nonlocal v0,v1,v2,v3
  v0=(v0+v1)&M;v1=rotl(v1,13);v1^=v0;v0=rotl(v0,32)
  v2=(v2+v3)&M;v3=rotl(v3,16);v3^=v2
  v0=(v0+v3)&M;v3=rotl(v3,21);v3^=v0
  v2=(v2+v1)&M;v1=rotl(v1,17);v1^=v2;v2=rotl(v2,32)
 n=len(data)//8*8
 for i in range(0,n,8):
  m=int.from_bytes(data[i:i+8],'little');v3^=m;rnd();v0^=m
 tail=data[n:]+bytes(7-len(data[n:]))+bytes([len(data)&0xff])
 m=int.from_bytes(tail,'little');v3^=m;rnd();v0^=m
 v2^=0xff
 for _ in range(3): rnd()
 return format(v0^v1^v2^v3,'x')
def legacy(text): return sip13(text.encode()+b'\xff')
r=Path(sys.argv[2]); snap=json.loads((r/'snapshot.json').read_text());t=snap['tables']
rev=t['doc_revision'][0];node=next(n for n in t['doc_node'] if n['revision']==rev['id']);entity=t['entity'][0]
base={k:copy.deepcopy(entity[k]) for k in ('space_id','created_at','updated_at','created_by','security','provenance','subjects','subjects_state') if k in entity}
def key(table,label): return table+':'+str(uuid.uuid5(uuid.NAMESPACE_URL,'legacy-quote:'+label))
text=rev['text'];quote=text[:max(1,len(text)//2)].rstrip()
end=len(quote.encode())
def span(h): return {'revision':rev['id'],'node':node['id'],'start':0,'end':end,'quote_hash':h}
def assertion(label,evidence,extra=None):
 a={**copy.deepcopy(base),'id':key('assertion',label),'subject_text':'Synthetic original','predicate_raw':'legacy_quote','object_text':label,'evidence':evidence,'observed_at':base['created_at'],'asserted_at':base['created_at'],'assertion_key':label,'subject_entity':entity['id'],'resolution_status':'resolved','retry_state':{'resolution_attempts':0},'lifecycle_tier':'active','confidence':0.5}
 a.update(extra or {});return a
zero={'revision':rev['id'],'node':node['id'],'start':0,'end':0,'quote_hash':''}
work={'provenance':{**copy.deepcopy(base.get('provenance',{})),'work_run_id':key('work_run','absent')}}
t['assertion']=[
 assertion('legacy-span',span(legacy(quote)),{'object_literal':{'type':'string','value':'legacy wrapper å'}}),
 assertion('modern-span',span(hashlib.sha256(quote.encode()).hexdigest())),
 assertion('wrong-legacy',span(legacy(quote+' changed'))),
 assertion('zero-span-in-group',zero,work),
]
def attribute(label,cites,evidence):
 return {**copy.deepcopy(base),'id':key('attribute',label),'subject':entity['id'],'attr_type':'legacy_quote','status':'candidate','value':{'type':'string','value':label},'confidence':0.5,'evidence':[{'assertion':key('assertion',cites),'span':evidence,'time_basis':'observed_at','time_value':base['created_at']}]}
t['attribute']=[attribute('attribute-legacy','legacy-span',span(legacy(quote))),attribute('attribute-zero-span','zero-span-in-group',zero)]
others=[e for e in t['entity'] if e['id']!=entity['id']]
target=others[0]['id'] if others else entity['id']
# A second document's revision: a rel citing assertions of both documents is a
# member of both groups and must convert once, identically.
rev2=next(v for v in t['doc_revision'] if v['doc']!=rev['doc'])
node2=next(n for n in t['doc_node'] if n['revision']==rev2['id'])
quote2=rev2['text'][:max(1,len(rev2['text'])//2)].rstrip()
span2={'revision':rev2['id'],'node':node2['id'],'start':0,'end':len(quote2.encode()),'quote_hash':legacy(quote2)}
t['assertion'].append(assertion('legacy-span-2',span2))
def ev(label,s): return {'assertion':key('assertion',label),'span':s,'time_basis':'observed_at','time_value':base['created_at']}
t['rel']=[{**copy.deepcopy(base),'id':key('rel','rel-legacy'),'in':entity['id'],'out':target,'rel_type':'legacy_quote','status':'candidate','confidence':0.5,'evidence':[ev('legacy-span',span(legacy(quote)))]},
 {**copy.deepcopy(base),'id':key('rel','rel-shared'),'in':entity['id'],'out':target,'rel_type':'legacy_quote_shared','status':'candidate','confidence':0.5,'evidence':[ev('legacy-span',span(legacy(quote))),ev('legacy-span-2',span2)]}]
snapshot=r/'quote-snapshot.json';snapshot.write_bytes(p.canonical(snap))
p.inventory(snapshot,r/'idmap.jsonl',r/'quote-plan',space='default',target_space='household',snapshot_sha256=p.file_sha(snapshot),idmap_sha256=p.file_sha(r/'idmap.jsonl'),operational_disposition='managed_archive_v1')
(r/'quote-fixture.json').write_text(json.dumps({'quote':quote,'legacy':legacy(quote)}))
",
    );
    root.join("quote-plan/plan.json")
}

pub async fn import(root: &Path, client: &StorageClient) -> serde_json::Value {
    let plan = fixture(root);
    let config = integration_tests::write_config(root);
    let ledger = root.join("initial.sqlite");
    let report = root.join("initial.json");
    let receipts = root.join("initial.adoption.jsonl");
    let spool = SourceSpool::open(&plan, &ledger).unwrap();
    let adoption = super::super::historical_adopt::prepare(
        &spool,
        &plan,
        &config,
        &root.join("adoption.sqlite"),
    )
    .unwrap();
    let digest = spool.source_sha256.clone();
    let saved_report = report.clone();
    client
        .with_transfer_barrier(&digest, move |exclusive| async move {
            Box::pin(copy(
                &spool, &exclusive, &ledger, &report, adoption, &receipts,
            ))
            .await
            .map_err(|error| {
                elephant_storage::StorageError::DataIntegrityError(format!("{error:#}"))
            })
        })
        .await
        .unwrap();
    serde_json::from_slice(&std::fs::read(saved_report).unwrap()).unwrap()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reader and repositories through the final currentness check."
)]
async fn check(root: &Path, client: &StorageClient, report: &serde_json::Value) {
    assert_eq!(
        report["state"],
        "initial_history_reconciled_vector_coverage_pending"
    );
    let fixture: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("quote-fixture.json")).unwrap()).unwrap();
    let quote = fixture["quote"].as_str().unwrap();
    // The Python fixture and the pinned implementation agree.
    assert_eq!(
        fixture["legacy"].as_str().unwrap(),
        legacy_quote_hash(quote)
    );
    let converted = hex::encode(Sha256::digest(quote.as_bytes()));
    let snapshot: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("quote-snapshot.json")).unwrap()).unwrap();
    let originals: BTreeMap<String, serde_json::Value> = ["assertion", "attribute"]
        .iter()
        .flat_map(|table| snapshot["tables"][table].as_array().unwrap().clone())
        .map(|row| (row["id"].as_str().unwrap().to_owned(), row))
        .collect();
    let reader = ReadEligibility::new(client.clone());
    let assertions = AssertionRepository::new(client.clone());
    let attributes = AttributeRepository::new(client.clone());
    let assertion = |label: &str| {
        let assertions = assertions.clone();
        let id = key("assertion", label);
        async move { assertions.get("household", &id).await.unwrap().unwrap() }
    };
    let attribute = |label: &str| {
        let attributes = attributes.clone();
        let id = key("attribute", label);
        async move { attributes.get("household", &id).await.unwrap().unwrap() }
    };
    // A2: the verified legacy span is converted in the assertion and in the
    // attribute that cites it; both are current.
    let legacy = assertion("legacy-span").await;
    assert_eq!(legacy.evidence.quote_hash, converted);
    assert!(reader.project(legacy, &|_| true).await.unwrap().is_some());
    let cited = attribute("attribute-legacy").await;
    assert_eq!(cited.evidence[0].span.quote_hash, converted);
    assert!(reader.project(cited, &|_| true).await.unwrap().is_some());
    // The rel citing it carries the same converted span and is current.
    let rel = elephant_storage::RelRepository::new(client.clone())
        .get("household", &key("rel", "rel-legacy"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rel.evidence[0].span.quote_hash, converted);
    assert!(reader.project(rel, &|_| true).await.unwrap().is_some());
    // A rel shared by two document groups converts both spans once.
    let shared = elephant_storage::RelRepository::new(client.clone())
        .get("household", &key("rel", "rel-shared"))
        .await
        .unwrap()
        .unwrap();
    assert!(shared.evidence.iter().all(|e| {
        elephant_storage::historical_quote_conversion::is_sha256_encoding(&e.span.quote_hash)
    }));
    assert!(reader.project(shared, &|_| true).await.unwrap().is_some());
    // A modern span is unchanged and current.
    let modern = assertion("modern-span").await;
    let original: Assertion =
        serde_json::from_value(originals[&modern.base.id.to_string()].clone()).unwrap();
    assert_eq!(modern.evidence, original.evidence);
    assert!(reader.project(modern, &|_| true).await.unwrap().is_some());
    // A wrong legacy value is kept exactly and stays refused.
    let wrong = assertion("wrong-legacy").await;
    let original: Assertion =
        serde_json::from_value(originals[&wrong.base.id.to_string()].clone()).unwrap();
    assert_eq!(wrong.evidence, original.evidence);
    assert!(reader.project(wrong, &|_| true).await.unwrap().is_none());
    // B1: the 0..0 rows are snapshot-classified despite their placeholder
    // revision being a group revision; the absent work run is kept unknown.
    let zero = assertion("zero-span-in-group").await;
    let original: Assertion =
        serde_json::from_value(originals[&zero.base.id.to_string()].clone()).unwrap();
    assert_eq!(zero.evidence, original.evidence);
    assert_eq!(
        zero.base.provenance.work_run_id,
        original.base.provenance.work_run_id
    );
    assert!(reader.project(zero, &|_| true).await.unwrap().is_some());
    let zero_attribute = attribute("attribute-zero-span").await;
    let original: Attribute =
        serde_json::from_value(originals[&zero_attribute.base.id.to_string()].clone()).unwrap();
    assert_eq!(zero_attribute.evidence, original.evidence);
    assert!(reader
        .project(zero_attribute, &|_| true)
        .await
        .unwrap()
        .is_some());
    reader.verify_current().await.unwrap();
    // Declared accounting.
    let accounting = &report["adoption"]["quote_conversion"];
    assert_eq!(
        accounting["version"], "legacy-quote-sha256-v1",
        "{report:#}"
    );
    assert_eq!(accounting["rows_converted"]["assertion"], 2);
    assert_eq!(accounting["rows_converted"]["attribute"], 1);
    assert_eq!(accounting["rows_converted"]["rel"], 2);
    assert_eq!(accounting["spans_converted"]["rel"], 3);
    assert_eq!(accounting["spans_converted"]["assertion"], 2);
    assert_eq!(accounting["group_spans_kept"]["assertion"]["modern"], 1);
    assert_eq!(
        accounting["group_spans_kept"]["assertion"]["legacy_mismatch"],
        1
    );
    assert_eq!(accounting["snapshot_rows"]["assertion"], 1);
    assert_eq!(accounting["snapshot_rows"]["attribute"], 1);
    assert_eq!(
        accounting["snapshot_spans_kept"]["assertion"]["zero_span"],
        1
    );
    assert_eq!(originals.len(), LABELS.len());
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn legacy_quote_conversion_and_zero_span_snapshot_on_the_native_backend() {
    let directory = tempfile::tempdir().unwrap();
    let client = StorageClient::new_memory().await.unwrap();
    let report = Box::pin(import(directory.path(), &client)).await;
    Box::pin(check(directory.path(), &client, &report)).await;
}
