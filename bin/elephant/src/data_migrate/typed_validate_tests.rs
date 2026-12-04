//! Synthetic read-only full-spool controls; no household data or target.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_types::records::{
    BaseFields, Doc, NodeEmbedding, SpaceConfig, WorkItem, WorkItemArchive, WorkItemStatus,
};
use elephant_types::{Link, RecordId, TableName};
use rusqlite::params;
use serde_json::{json, Value};

fn base(table: TableName) -> BaseFields {
    let mut base = BaseFields::new(
        RecordId::new_v4(table),
        "synthetic".into(),
        "private_author_sentinel".into(),
    );
    base.created_at = "2026-10-10T01:02:03.123456789Z".parse().unwrap();
    base.updated_at = base.created_at;
    base
}

fn doc() -> Value {
    serde_json::to_value(Doc {
        base: base(TableName::Doc), title: "private_title_sentinel".into(), text: "private_text_sentinel".into(),
        sidecar_text: None, source: None, media_attachments: vec![], rendition_key: "synthetic".into(),
        metadata: json!({"private_dynamic_key_sentinel": {"title":"private_dynamic_value_sentinel"}, "number": 9_007_199_254_740_993_i64}),
    }).unwrap()
}

fn special_rows() -> Vec<(&'static str, Value)> {
    let embedding = NodeEmbedding {
        base: base(TableName::ChunkEmbedding),
        node: Link::new(RecordId::new_v4(TableName::DocNode)),
        model: "synthetic".into(),
        dims: 2,
        vector: vec![1.0, -0.0],
    };
    let space = SpaceConfig {
        base: base(TableName::SpaceConfig),
        embedding_provider: "fake".into(),
        embedding_model: "synthetic".into(),
        embedding_dims: 2,
        processing: None,
        purpose: None,
        skill: None,
    };
    let work = WorkItem {
        base: base(TableName::WorkItem),
        kind: "extract_doc".into(),
        payload: json!({"private_payload_sentinel":true}),
        status: WorkItemStatus::Runnable,
        priority: 1,
        idempotency_key: "synthetic".into(),
        attempts: 0,
        leased_by: None,
        lease_expires_at: None,
        run_after: None,
        last_error: None,
    };
    let mut cold_base = work.base.clone();
    cold_base.id = RecordId::new(TableName::WorkItemArchive, work.base.id.id());
    let archive = WorkItemArchive {
        base: cold_base,
        original_id: work.base.id.clone(),
        archived_at: work.base.updated_at,
        record: work,
    };
    vec![
        ("chunk_embedding", serde_json::to_value(embedding).unwrap()),
        ("space_config", serde_json::to_value(space).unwrap()),
        ("work_item_archive", serde_json::to_value(archive).unwrap()),
        (
            "migration_history",
            json!({
                "id":"migration_history:fake_embedding_purge_v1",
                "name":elephant_storage::fake_embedding_repair::RECEIPT_NAME,
                "checksum":elephant_storage::fake_embedding_repair::RECEIPT_CHECKSUM,
                "applied_at":"2026-10-10T15:33:50Z",
            }),
        ),
    ]
}

fn fixture(
    root: &Path,
    records: Vec<(&str, Value)>,
    mut tables: BTreeMap<String, u64>,
) -> ValidateArgs {
    let inventory = root.join("inventory.sqlite");
    let db = Connection::open(&inventory).unwrap();
    db.execute_batch("CREATE TABLE rows(t TEXT,k TEXT,h TEXT,space TEXT,deleted INTEGER,PRIMARY KEY(t,k)); CREATE TABLE raw_rows(t TEXT,k TEXT,lexical BLOB,lexical_sha256 TEXT,PRIMARY KEY(t,k)); CREATE TABLE metadata(k TEXT PRIMARY KEY,v TEXT);").unwrap();
    let mut snapshot_tables: BTreeMap<String, Vec<Value>> =
        tables.keys().map(|t| (t.clone(), Vec::new())).collect();
    for (table, value) in records {
        let lexical = value.to_string();
        let key = value["id"].as_str().unwrap();
        db.execute(
            "INSERT INTO rows VALUES (?,?,?,?,0)",
            params![table, key, "b".repeat(64), value["space_id"].as_str()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO raw_rows VALUES (?,?,?,?)",
            params![
                table,
                key,
                lexical.as_bytes(),
                hex::encode(Sha256::digest(lexical.as_bytes()))
            ],
        )
        .unwrap();
        *tables.entry(table.into()).or_default() += 1;
        snapshot_tables.entry(table.into()).or_default().push(value);
    }
    let snapshot = root.join("private_snapshot_path_sentinel.json");
    let header = json!({"backend":"elephant-db","version":1,"exported_at":"2026-10-10T00:00:00Z"});
    let mut snapshot_value = header.clone();
    snapshot_value["tables"] = serde_json::to_value(snapshot_tables).unwrap();
    std::fs::write(&snapshot, serde_json::to_vec(&snapshot_value).unwrap()).unwrap();
    let snapshot_sha256 = super::super::source_spool::file_sha(&snapshot).unwrap();
    let mut plan = json!({
        "format":"recall-preservation-plan-v1", "spool_schema":"recall-original-lexical-row-spool-v1",
        "state":"offline_inventory_only", "publication_certified":false, "space_id":"synthetic",
        "canonical_hash_contract":{"id":"homecore-python-json-v1"}, "snapshot_header":header,
        "snapshot_sha256":snapshot_sha256, "snapshot_bytes":std::fs::metadata(&snapshot).unwrap().len(),
        "plan_id":"c".repeat(64), "tables":tables,
    });
    for key in [
        "format",
        "spool_schema",
        "canonical_hash_contract",
        "snapshot_header",
        "snapshot_sha256",
        "plan_id",
        "space_id",
        "tables",
    ] {
        db.execute(
            "INSERT INTO metadata VALUES (?,?)",
            params![key, plan[key].to_string()],
        )
        .unwrap();
    }
    db.close().unwrap();
    plan["inventory_sha256"] = super::super::source_spool::file_sha(&inventory)
        .unwrap()
        .into();
    let preservation_plan = root.join("plan.json");
    std::fs::write(&preservation_plan, serde_json::to_vec(&plan).unwrap()).unwrap();
    ValidateArgs {
        plan_sha256: super::super::source_spool::file_sha(&preservation_plan).unwrap(),
        preservation_plan,
        snapshot,
        snapshot_sha256,
        paired_preservation: false,
        historical_config: None,
        adoption_scratch: None,
    }
}

fn rebind(args: &mut ValidateArgs) {
    let mut plan: Value =
        serde_json::from_slice(&std::fs::read(&args.preservation_plan).unwrap()).unwrap();
    plan["inventory_sha256"] = super::super::source_spool::file_sha(
        &args
            .preservation_plan
            .parent()
            .unwrap()
            .join("inventory.sqlite"),
    )
    .unwrap()
    .into();
    std::fs::write(&args.preservation_plan, serde_json::to_vec(&plan).unwrap()).unwrap();
    args.plan_sha256 = super::super::source_spool::file_sha(&args.preservation_plan).unwrap();
}

fn inventory_state(root: &Path) -> BTreeMap<String, (u64, String)> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                (
                    entry.metadata().unwrap().len(),
                    super::super::source_spool::file_sha(&entry.path()).unwrap(),
                ),
            )
        })
        .collect()
}

#[test]
fn validator_full_spool_counts_native_archive_special_global_and_empty_without_writes() {
    let root = tempfile::tempdir().unwrap();
    let mut records = special_rows();
    records.extend((0..513).map(|_| ("doc", doc())));
    let args = fixture(
        root.path(),
        records,
        BTreeMap::from([("knowledge_view".into(), 0)]),
    );
    let before = inventory_state(root.path());
    let report = diagnose(&args);
    assert_eq!(report.status, "complete_without_row_diagnostics");
    assert_eq!(report.scanned, 517);
    assert_eq!(report.accepted, 517);
    assert_eq!(report.rejected, 0);
    assert_eq!(report.tables["doc"].equivalence_checked, 513);
    assert_eq!(report.tables["work_item_archive"].accepted, 1);
    assert_eq!(report.tables["chunk_embedding"].accepted, 1);
    assert_eq!(report.tables["space_config"].accepted, 1);
    assert_eq!(report.tables["migration_history"].validated_global, 1);
    assert_eq!(
        report.tables["migration_history"].equivalence_unavailable,
        0
    );
    assert_eq!(report.tables["knowledge_view"].declarations, 1);
    assert_eq!(report.tables["knowledge_view"].scanned, 0);
    assert!(!report.migration_acceptance);
    assert_eq!(before, inventory_state(root.path()));
    assert_eq!(
        serde_json::to_string(&report).unwrap(),
        serde_json::to_string(&diagnose(&args)).unwrap()
    );
}

#[test]
fn validator_continues_after_early_decode_and_late_multiple_mismatches_privately() {
    let root = tempfile::tempdir().unwrap();
    let mut early = doc();
    early["title"] = json!({"private_serde_error_sentinel":true});
    early["id"] = "doc:00000000-0000-0000-0000-000000000001".into();
    let good = doc();
    let good_id = good["id"].as_str().unwrap().to_owned();
    let mut late = doc();
    late["id"] = "doc:ffffffff-ffff-ffff-ffff-ffffffffffff".into();
    late["private_extension_one_sentinel"] = json!("private_omitted_value_sentinel");
    late["private_extension_two_sentinel"] =
        json!({"title":"private_schema_looking_value_sentinel"});
    let args = fixture(
        root.path(),
        vec![
            ("doc", early),
            ("doc", good),
            ("doc", late),
            (
                "private_table_sentinel",
                json!({"id":"private_id_sentinel","space_id":"synthetic"}),
            ),
        ],
        BTreeMap::new(),
    );
    let before = inventory_state(root.path());
    let report = diagnose(&args);
    // Unknown table is explicit and never substituted with a typed success.
    assert_eq!(report.status, "incomplete");
    assert!(report
        .structural_failures
        .contains("unsupported_table_declaration"));
    assert_eq!(report.scanned, 4);
    assert_eq!(report.accepted, 1);
    assert_eq!(report.rejected, 3);
    let docs = &report.tables["doc"];
    assert_eq!(docs.failures[&TransferFailureStage::TypedDecode], 1);
    assert_eq!(docs.equivalence_unavailable, 1);
    assert_eq!(docs.equivalence_checked, 2);
    assert_eq!(docs.mismatch_rows, 1);
    assert_eq!(
        docs.mismatches
            .values()
            .map(|kinds| kinds
                .get(&TransferMismatchKind::Omitted)
                .copied()
                .unwrap_or_default())
            .sum::<u64>(),
        2
    );
    assert_eq!(
        report.tables["unknown_table"].failures[&TransferFailureStage::UnsupportedTable],
        1
    );
    let output = serde_json::to_string(&report).unwrap();
    assert!(!output.contains("private_"));
    assert!(!output.contains(&good_id));
    assert!(!output.contains("2026-10-10"));
    assert_eq!(before, inventory_state(root.path()));
}

#[test]
fn validator_distinguishes_complete_row_diagnostics_from_incomplete_input() {
    let root = tempfile::tempdir().unwrap();
    let mut original = doc();
    original["private_extension_sentinel"] = true.into();
    let mut args = fixture(root.path(), vec![("doc", original)], BTreeMap::new());
    assert_eq!(diagnose(&args).status, "complete_with_diagnostics");
    args.snapshot_sha256 = "0".repeat(64);
    let report = diagnose(&args);
    assert_eq!(report.status, "incomplete");
    assert_eq!(report.scanned, 0);
    assert!(!serde_json::to_string(&report).unwrap().contains("private_"));
}

#[test]
fn validator_missing_or_orphan_lexical_rows_are_incomplete_and_scan_remaining_rows() {
    for orphan in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut args = fixture(
            root.path(),
            vec![("doc", doc()), ("doc", doc())],
            BTreeMap::new(),
        );
        let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
        db.execute(
            if orphan {
                "DELETE FROM rows WHERE k=(SELECT min(k) FROM rows)"
            } else {
                "DELETE FROM raw_rows WHERE k=(SELECT min(k) FROM raw_rows)"
            },
            [],
        )
        .unwrap();
        db.close().unwrap();
        rebind(&mut args);
        let report = diagnose(&args);
        assert_eq!(report.status, "incomplete");
        assert!(report.structural_failures.contains(if orphan {
            "orphan_lexical_rows"
        } else {
            "missing_lexical_rows"
        }));
        assert_eq!(report.scanned, if orphan { 2 } else { 1 });
    }
}

#[test]
fn validator_hash_failure_and_oversized_row_do_not_hide_later_rows() {
    for oversized in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut args = fixture(
            root.path(),
            vec![("doc", doc()), ("doc", doc())],
            BTreeMap::new(),
        );
        let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
        if oversized {
            db.execute(
                "UPDATE raw_rows SET lexical=zeroblob(?) WHERE k=(SELECT min(k) FROM raw_rows)",
                [MAX_ROW_BYTES as u64 + 1],
            )
            .unwrap();
        } else {
            db.execute(
                "UPDATE raw_rows SET lexical_sha256=? WHERE k=(SELECT min(k) FROM raw_rows)",
                ["d".repeat(64)],
            )
            .unwrap();
        }
        db.close().unwrap();
        rebind(&mut args);
        let before = inventory_state(root.path());
        let report = diagnose(&args);
        assert_eq!(report.scanned, 2);
        assert_eq!(report.accepted, 1);
        assert_eq!(report.rejected, 1);
        if oversized {
            assert_eq!(report.status, "complete_with_diagnostics");
            assert_eq!(
                report.tables["doc"].failures[&TransferFailureStage::RowTooLarge],
                1
            );
        } else {
            assert_eq!(report.status, "incomplete");
            assert_eq!(
                report.tables["doc"].input_failures["lexical_hash_differs"],
                1
            );
        }
        assert_eq!(before, inventory_state(root.path()));
    }
}

#[test]
fn validator_refuses_wrong_schema_held_sidecar_metadata_and_input_hashes_without_writes() {
    for mutation in 0..5 {
        let root = tempfile::tempdir().unwrap();
        let mut args = fixture(root.path(), vec![("doc", doc())], BTreeMap::new());
        match mutation {
            0 => {
                args.plan_sha256 = "d".repeat(64);
            }
            1 => {
                std::fs::write(
                    root.path().join("inventory.sqlite-wal"),
                    b"private_wal_sentinel",
                )
                .unwrap();
            }
            2 | 3 => {
                let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
                if mutation == 2 {
                    db.execute_batch("ALTER TABLE raw_rows RENAME TO original_raw; CREATE TABLE raw_rows AS SELECT * FROM original_raw; DROP TABLE original_raw;").unwrap();
                } else {
                    db.execute("UPDATE metadata SET v='{}' WHERE k='tables'", [])
                        .unwrap();
                }
                db.close().unwrap();
                rebind(&mut args);
            }
            _ => {
                std::fs::write(&args.snapshot, b"private_changed_snapshot_sentinel").unwrap();
            }
        }
        let before = inventory_state(root.path());
        let report = diagnose(&args);
        assert_eq!(report.status, "incomplete");
        assert_eq!(report.scanned, 0);
        assert!(!serde_json::to_string(&report).unwrap().contains("private_"));
        assert_eq!(before, inventory_state(root.path()));
    }
}

#[test]
fn validator_file_observation_refuses_same_bytes_replacement_and_mutation() {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("input");
    std::fs::write(&input, b"original").unwrap();
    let identity = Identity::read(&input).unwrap();
    let replacement = root.path().join("replacement");
    std::fs::write(&replacement, b"original").unwrap();
    std::fs::rename(&replacement, &input).unwrap();
    assert!(identity.verify(&input).is_err());
    let identity = Identity::read(&input).unwrap();
    std::fs::write(&input, b"modified").unwrap();
    assert!(identity.verify(&input).is_err());
}

#[test]
fn validator_cli_has_no_output_target_journal_or_provider_arguments() {
    let input = [
        "meerkat-recall",
        "data-migrate-validate",
        "--preservation-plan",
        "plan",
        "--plan-sha256",
        "a",
        "--snapshot",
        "snapshot",
        "--snapshot-sha256",
        "b",
    ];
    assert!(DiagnosticCli::try_parse_from(input).is_ok());
    for option in [
        "--target",
        "--journal",
        "--scratch",
        "--output",
        "--provider",
        "--api-url",
        "--token",
        "--token-file",
    ] {
        let mut invalid = input.to_vec();
        invalid.extend([option, "private_argument_sentinel"]);
        let report = diagnose_cli(invalid.iter().map(std::ffi::OsString::from).collect()).unwrap();
        assert_eq!(report.status, "incomplete");
        assert!(report
            .structural_failures
            .contains("invalid_diagnostic_arguments"));
        assert!(!serde_json::to_string(&report).unwrap().contains("private_"));
    }
    let prefix = [
        "meerkat-recall",
        "--token",
        "private_prefix_sentinel",
        "data-migrate-validate",
    ];
    let report = diagnose_cli(prefix.iter().map(std::ffi::OsString::from).collect()).unwrap();
    assert!(report
        .structural_failures
        .contains("invalid_diagnostic_arguments"));
    assert!(!serde_json::to_string(&report).unwrap().contains("private_"));
    for ordinary in [
        vec![
            "meerkat-recall",
            "serve",
            "--config",
            "data-migrate-validate",
        ],
        vec![
            "meerkat-recall",
            "status",
            "--token",
            "data-migrate-validate",
        ],
        vec![
            "meerkat-recall",
            "--token",
            "data-migrate-validate",
            "status",
        ],
        vec!["meerkat-recall", "--token=data-migrate-validate", "status"],
    ] {
        assert!(diagnose_cli(ordinary.iter().map(std::ffi::OsString::from).collect()).is_none());
    }
    assert!(diagnose_cli(vec!["meerkat-recall".into(), "status".into()]).is_none());
}

#[path = "typed_validate_preservation_tests.rs"]
mod paired_tests;
