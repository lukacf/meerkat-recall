//! Exact frozen smoke S0/S1 fixtures through real paired transfer and sealed delta.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_storage::baseline_physical_proof::{Limits, Receipt, Request};
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};
const fn limits() -> Limits {
    Limits {
        rows: 100_000,
        tables: 256,
        value_nodes: 2_000_000,
        row_value_nodes: 100_000,
        output_bytes: 64 * 1024 * 1024,
        ledger_bytes: 64 * 1024 * 1024,
        page_rows: 16,
    }
}
fn planner(root: &Path, kind: &str) {
    let fixtures =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/data_migrate/testdata/native_proof");
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(fixtures.join("manifest.json")).unwrap()).unwrap();
    for row in manifest["files"].as_array().unwrap() {
        let name = row["path"].as_str().unwrap();
        let bytes = std::fs::read(fixtures.join(name)).unwrap();
        assert_eq!(hex::encode(Sha256::digest(&bytes)), row["sha256"]);
        assert_eq!(bytes.len() as u64, row["bytes"].as_u64().unwrap());
    }
    for (source, destination) in [
        (format!("{kind}.s0.snapshot.json"), "snapshot.json"),
        (format!("{kind}.s1.snapshot.json"), "s1.json"),
        (format!("{kind}.changes.jsonl"), "changes.jsonl"),
        (format!("{kind}.idmap.jsonl"), "idmap.jsonl"),
        ("historical-config.json".into(), "space-request.json"),
    ] {
        std::fs::copy(fixtures.join(source), root.join(destination)).unwrap();
    }
    let code = r"
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1])/'scripts/migration'))
import preservation_plan as p
r=Path(sys.argv[2]); config=json.loads((r/'space-request.json').read_text()); target=config['body']['name']
for name,out in [('snapshot.json','plan'),('s1.json','s1-plan')]:
 p.inventory(r/name,r/'idmap.jsonl',r/out,space='tombstone-smoke-a',target_space=target,snapshot_sha256=p.file_sha(r/name),idmap_sha256=p.file_sha(r/'idmap.jsonl'))
s0=json.loads((r/'plan/plan.json').read_text())
p.delta(r/'plan/inventory.sqlite',r/'changes.jsonl',r/'s1.json',r/'delta',before_snapshot_sha256=s0['snapshot_sha256'],after_snapshot_sha256=p.file_sha(r/'s1.json'),changes_sha256=p.file_sha(r/'changes.jsonl'),baseline_sha256=s0['inventory_sha256'])
";
    let result = std::process::Command::new("python3")
        .args(["-c", code])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .arg(root)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
#[expect(
    clippy::panic,
    reason = "Malformed synthetic fixture data must fail this test."
)]
fn read_proof(
    path: &Path,
    baseline: &serde_json::Value,
) -> BTreeMap<(String, String), serde_json::Value> {
    let receipt: Receipt =
        serde_json::from_value(baseline["native_physical_proof"].clone()).unwrap();
    elephant_storage::baseline_physical_proof::verify_output(
        path,
        &receipt,
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(receipt.native_rows_sha256, baseline["native_rows_sha256"]);
    assert_eq!(receipt.ledger_sha256, baseline["expected_ledger_sha256"]);
    assert_eq!(receipt.bindings_sha256, baseline["bindings_sha256"]);
    assert_eq!(receipt.expected_epoch, baseline["expected_epoch"]);
    assert_eq!(receipt.journal_identity, baseline["journal_identity"]);
    let text = std::fs::read_to_string(path).unwrap();
    let mut rows = BTreeMap::new();
    let mut tables = std::collections::BTreeSet::new();
    let mut zero = 0;
    for line in text.lines() {
        let row: serde_json::Value = serde_json::from_str(line).unwrap();
        match row["kind"].as_str().unwrap() {
            "table" => {
                assert!(tables.insert(row["table"].as_str().unwrap().to_string()));
                if row["rows"] == 0 {
                    zero += 1;
                }
            }
            "row" => {
                assert!(rows
                    .insert(
                        (
                            row["table"].as_str().unwrap().into(),
                            row["id"].as_str().unwrap().into()
                        ),
                        row["record"].clone()
                    )
                    .is_none());
            }
            "complete" => {
                assert_eq!(row["post_close_census"], false);
            }
            "header" => (),
            _ => panic!("fixed proof shape"),
        }
    }
    assert!(tables.contains("source_erasure_membership"));
    assert!(zero > 0);
    assert_eq!(
        tables,
        serde_json::from_value(baseline["expected_tables"].clone()).unwrap()
    );
    assert_eq!(rows.len() as u64, receipt.rows);
    rows
}
#[tokio::test]
#[expect(
    clippy::panic,
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn exact_smoke_initial_and_sealed_delta_emit_complete_native_companions() {
    for kind in ["source-less", "document-backed"] {
        let temp = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        assert_eq!(
            std::fs::symlink_metadata(temp.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let root = temp.path().canonicalize().unwrap();
        planner(&root, kind);
        let client = open(&root).await;
        let ledger = root.join("initial.sqlite");
        let report = root.join("initial.json");
        let receipts = root.join("initial.adoption.jsonl");
        let plan = root.join("plan/plan.json");
        let spool = SourceSpool::open(&plan, &ledger).unwrap();
        let adoption = super::super::super::historical_adopt::prepare(
            &spool,
            &plan,
            &root.join("space-request.json"),
            &root.join("adopt.sqlite"),
        )
        .unwrap();
        let proof_path = root.join("s0-native.jsonl");
        let proof = Request::prepare(
            &proof_path,
            limits(),
            Instant::now() + Duration::from_secs(120),
        )
        .unwrap();
        let sha = spool.source_sha256.clone();
        client
            .with_transfer_barrier(&sha, move |exclusive| async move {
                Box::pin(super::super::super::streaming::copy_with_proof(
                    &spool,
                    &exclusive,
                    &ledger,
                    &report,
                    adoption,
                    &receipts,
                    Some(proof),
                    super::super::super::streaming::TransferTuning::default(),
                ))
                .await
                .map_err(storage_error)
            })
            .await
            .unwrap();
        let initial: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("initial.json")).unwrap()).unwrap();
        let s0 = read_proof(&proof_path, &initial["catchup_baseline"]);
        let s0_bytes = std::fs::read(&proof_path).unwrap();
        let mut delta = args(&root, "sealed");
        let selected = root.join("proof-limits.json");
        {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&selected)
                .unwrap();
            file.write_all(&serde_json::to_vec(&limits()).unwrap())
                .unwrap();
        }
        delta.native_proof = super::super::super::NativeBaselineProofArgs {
            native_baseline_proof: Some(root.join("s1-native.jsonl")),
            native_baseline_proof_limits: Some(selected),
            native_baseline_proof_seconds: Some(120),
        };
        Box::pin(run_inner(delta, Some(client.clone()), DeltaFault::None))
            .await
            .unwrap();
        assert_eq!(
            std::fs::symlink_metadata(root.join("sealed/expected.sqlite"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "successor ledger copy is private independently of ambient umask"
        );
        let successor: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("sealed.json")).unwrap()).unwrap();
        let s1 = read_proof(
            &root.join("s1-native.jsonl"),
            &successor["catchup_baseline"],
        );
        assert_eq!(std::fs::read(&proof_path).unwrap(), s0_bytes);
        assert_eq!(
            initial["catchup_baseline"]["journal_identity"],
            successor["catchup_baseline"]["journal_identity"]
        );
        assert_ne!(
            initial["catchup_baseline"]["expected_epoch"],
            successor["catchup_baseline"]["expected_epoch"]
        );
        // Every original version row is immutable, including lexical unknowns,
        // vector bits and duplicated tombstone subjects. Head/current changes
        // belong to the compiled delta, not an observation service allowance.
        let mut old_versions = 0;
        let mut globals = 0;
        for (key, row) in &s0 {
            if key.0 == "historical_source_pair_v1" {
                match row["value"]["kind"]["value"].as_str() {
                    Some("version") => {
                        assert_eq!(s1.get(key), Some(row));
                        old_versions += 1;
                    }
                    Some("global_version" | "global_head") => {
                        assert_eq!(s1.get(key), Some(row));
                        globals += 1;
                    }
                    Some("head") => (),
                    other => panic!("unexpected native pair role {other:?}"),
                }
            }
        }
        assert!(
            old_versions > 0,
            "exercise actual stored original version rows"
        );
        assert_eq!(globals, 2, "unchanged source-global current and history");
        // A repeated fresh proof request cannot turn a completed receipt into a
        // newly captured payload; the selected original inputs remain unchanged.
        let mut repeated = args(&root, "repeat");
        repeated.native_proof = super::super::super::NativeBaselineProofArgs {
            native_baseline_proof: Some(root.join("repeat-proof.jsonl")),
            native_baseline_proof_limits: Some(root.join("proof-limits.json")),
            native_baseline_proof_seconds: Some(120),
        };
        assert!(
            Box::pin(run_inner(repeated, Some(client.clone()), DeltaFault::None))
                .await
                .is_err()
        );
        crate::data_migrate::finish_owned_connection(client, Ok(()))
            .await
            .unwrap();
    }
}
