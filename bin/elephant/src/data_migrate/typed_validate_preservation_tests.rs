//! Synthetic bounded scan controls for separate preservation-preparation coverage.
use super::*;
use elephant_types::records::Entity;

fn entity() -> Value {
    serde_json::to_value(Entity::new(
        base(TableName::Entity),
        "person".into(),
        "private-name".into(),
    ))
    .unwrap()
}

fn vector() -> Value {
    json!({"name_embedding":[0.5,-0.0],"name_embedding_model":"private-model","name_embedding_text_hash":"private-hash"})
}

#[test]
fn paired_scan_v1_unchanged_and_omissions_remain_visible_when_preparation_passes() {
    let root = tempfile::tempdir().unwrap();
    let mut value = entity();
    value
        .as_object_mut()
        .unwrap()
        .extend(vector().as_object().unwrap().clone());
    value["private-extra-key"] = json!([null, "private-extra-value"]);
    let mut args = fixture(root.path(), vec![("entity", value)], BTreeMap::new());
    let before = inventory_state(root.path());
    let v1 = serde_json::to_value(diagnose(&args)).unwrap();
    assert!(v1.get("preservation").is_none());
    assert_eq!(v1["format"], "recall-typed-transfer-diagnosis-v1");
    assert_eq!(v1["rejected"], 1);
    args.paired_preservation = true;
    let mut v2 = serde_json::to_value(diagnose(&args)).unwrap();
    assert_eq!(v2["preservation"]["totals"]["prepared"], 1);
    assert_eq!(
        v2["preservation"]["coverage"],
        "single_row_native_source_version_head_and_byte_preparation_only"
    );
    assert!(v2["preservation"].get("scope").is_none());
    assert_eq!(
        v2["preservation"]["totals"]["entity_vector"]["valid_present"],
        1
    );
    assert_eq!(v2["preservation"]["status"], "complete_without_refusals");
    assert_eq!(v2["status"], "complete_with_diagnostics");
    let safe = serde_json::to_string(&v2).unwrap();
    assert!(!safe.contains("private") && !safe.contains(root.path().to_str().unwrap()));
    v2.as_object_mut().unwrap().remove("preservation");
    v2["format"] = v1["format"].clone();
    assert_eq!(v2, v1);
    assert_eq!(before, inventory_state(root.path()));
}

#[test]
fn paired_scan_counters_cover_valid_refused_invalid_and_global_rows_without_early_stop() {
    let root = tempfile::tempdir().unwrap();
    let mut good = entity();
    good.as_object_mut()
        .unwrap()
        .extend(vector().as_object().unwrap().clone());
    let mut partial = entity();
    partial["name_embedding_model"] = json!("private-partial");
    let absent = entity();
    let mut null = entity();
    for key in [
        "name_embedding",
        "name_embedding_model",
        "name_embedding_text_hash",
    ] {
        null[key] = Value::Null;
    }
    let invalid = doc();
    let invalid_id = invalid["id"].as_str().unwrap().to_owned();
    let mut records = special_rows();
    records.extend([
        ("entity", good),
        ("entity", partial),
        ("entity", absent),
        ("entity", null),
        ("doc", invalid),
        ("doc", doc()),
    ]);
    let mut args = fixture(root.path(), records, BTreeMap::new());
    let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
    db.execute(
        "UPDATE raw_rows SET lexical_sha256=? WHERE k=?",
        params!["f".repeat(64), invalid_id],
    )
    .unwrap();
    db.close().unwrap();
    rebind(&mut args);
    args.paired_preservation = true;
    let before = inventory_state(root.path());
    let report = serde_json::to_value(diagnose(&args)).unwrap();
    let p = &report["preservation"]["totals"];
    assert_eq!(report["scanned"], 10);
    assert_eq!(report["status"], "incomplete");
    assert_eq!(p["scanned"], 10);
    assert_eq!(p["prepared"], 6);
    assert_eq!(p["refused"], 1);
    assert_eq!(p["input_invalid"], 1);
    assert_eq!(p["not_applicable_global"], 1);
    assert_eq!(p["not_applicable_space"], 1);
    assert_eq!(p["unsupported"], 0);
    assert_eq!(p["entity_vector"]["valid_present"], 1);
    assert_eq!(p["entity_vector"]["absent"], 1);
    assert_eq!(p["entity_vector"]["null"], 1);
    assert_eq!(p["entity_vector"]["refused"], 1);
    assert_eq!(p["paired_decode"]["not_attempted"], 3);
    assert_eq!(p["paired_decode"]["refused"], 1);
    assert_eq!(p["native_source_pair_and_size"]["passed"], 6);
    assert_eq!(report["preservation"]["tables"]["doc"]["prepared"], 1);
    assert_eq!(before, inventory_state(root.path()));
}

#[test]
fn paired_scan_catches_metadata_vector_refusal_that_strict_typed_view_accepts() {
    let root = tempfile::tempdir().unwrap();
    let mut value = entity();
    value["metadata"] = vector();
    value["metadata"]["name_embedding"][0] = json!(0.1_f64);
    let mut args = fixture(root.path(), vec![("entity", value)], BTreeMap::new());
    let v1 = diagnose(&args);
    assert_eq!(v1.accepted, 1);
    assert_eq!(v1.rejected, 0);
    assert_eq!(v1.status, "complete_without_row_diagnostics");
    args.paired_preservation = true;
    let v2 = serde_json::to_value(diagnose(&args)).unwrap();
    assert_eq!(v2["accepted"], 1);
    assert_eq!(v2["rejected"], 0);
    assert_eq!(v2["status"], "complete_with_diagnostics");
    assert_eq!(
        v2["preservation"]["strict_typed_status"],
        "complete_without_row_diagnostics"
    );
    assert_eq!(v2["preservation"]["totals"]["refused"], 1);
    assert_eq!(v2["preservation"]["totals"]["entity_vector"]["refused"], 1);
}

#[test]
fn paired_scan_duplicate_json_never_counts_prepared_and_later_row_is_examined() {
    let root = tempfile::tempdir().unwrap();
    let bad = doc();
    let id = bad["id"].as_str().unwrap().to_owned();
    let mut args = fixture(
        root.path(),
        vec![("doc", bad.clone()), ("doc", doc())],
        BTreeMap::new(),
    );
    let raw = format!("{{\"id\":{},{}", bad["id"], &bad.to_string()[1..]);
    let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
    db.execute(
        "UPDATE raw_rows SET lexical=?,lexical_sha256=? WHERE k=?",
        params![
            raw.as_bytes(),
            hex::encode(Sha256::digest(raw.as_bytes())),
            id
        ],
    )
    .unwrap();
    db.close().unwrap();
    rebind(&mut args);
    args.paired_preservation = true;
    let report = serde_json::to_value(diagnose(&args)).unwrap();
    assert_eq!(report["scanned"], 2);
    assert_eq!(report["preservation"]["totals"]["input_invalid"], 1);
    assert_eq!(report["preservation"]["totals"]["prepared"], 1);
    assert_eq!(
        report["preservation"]["totals"]["paired_decode"]["not_attempted"],
        1
    );
}

#[test]
fn paired_scan_cli_flag_is_opt_in_and_binding_failures_remain_safe() {
    let root = tempfile::tempdir().unwrap();
    let args = fixture(root.path(), vec![("doc", doc())], BTreeMap::new());
    let command_line = vec![
        "recall".into(),
        "data-migrate-validate".into(),
        "--paired-preservation".into(),
        "--preservation-plan".into(),
        args.preservation_plan.into_os_string(),
        "--plan-sha256".into(),
        "d".repeat(64).into(),
        "--snapshot".into(),
        args.snapshot.into_os_string(),
        "--snapshot-sha256".into(),
        args.snapshot_sha256.into(),
    ];
    let report = serde_json::to_value(diagnose_cli(command_line).unwrap()).unwrap();
    assert_eq!(report["format"], "recall-typed-transfer-diagnosis-v2");
    assert_eq!(report["status"], "incomplete");
    assert_eq!(report["preservation"]["totals"]["scanned"], 0);
    assert_eq!(report["preservation"]["status"], "incomplete");
    assert!(!serde_json::to_string(&report).unwrap().contains("private"));
}

#[test]
fn paired_scan_relocation_mapping_is_bound_and_mismatched_plan_refuses_before_scan() {
    for mismatch in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut args = fixture(root.path(), vec![("doc", doc())], BTreeMap::new());
        let mut plan: Value =
            serde_json::from_slice(&std::fs::read(&args.preservation_plan).unwrap()).unwrap();
        plan["source_space_id"] = json!(if mismatch {
            "wrong-source"
        } else {
            "synthetic"
        });
        plan["target_space_id"] = json!("destination");
        let db = Connection::open(root.path().join("inventory.sqlite")).unwrap();
        for key in ["source_space_id", "target_space_id"] {
            db.execute(
                "INSERT INTO metadata VALUES (?,?)",
                params![key, plan[key].to_string()],
            )
            .unwrap();
        }
        db.close().unwrap();
        std::fs::write(&args.preservation_plan, serde_json::to_vec(&plan).unwrap()).unwrap();
        rebind(&mut args);
        args.paired_preservation = true;
        let before = inventory_state(root.path());
        let report = serde_json::to_value(diagnose(&args)).unwrap();
        if mismatch {
            assert_eq!(report["status"], "incomplete");
            assert_eq!(report["preservation"]["totals"]["scanned"], 0);
        } else {
            assert_eq!(report["preservation"]["totals"]["prepared"], 1);
            assert_eq!(report["preservation"]["totals"]["relocation"]["passed"], 1);
        }
        assert_eq!(before, inventory_state(root.path()));
    }
}
