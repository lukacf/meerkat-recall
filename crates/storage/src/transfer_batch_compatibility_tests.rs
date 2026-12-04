//! Synthetic original/native compatibility controls; no consumer payloads.
use super::*;
use elephant_types::records::{IngestMode, Source, SourceType, WorkItemStatus};
use elephant_types::TableName;
use serde_json::{json, Value as Json};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn base(table: TableName) -> Result<BaseFields, Box<dyn std::error::Error>> {
    let mut base = BaseFields::new(
        RecordId::new_v4(table),
        "compatibility".into(),
        "fixture".into(),
    );
    base.created_at = "2026-10-10T01:02:03.123456789Z".parse()?;
    base.updated_at = base.created_at;
    Ok(base)
}

#[test]
fn source_optional_none_view_preserves_raw_and_rejects_nonnull_or_dynamic_changes() -> TestResult {
    let source = Source::new(base(TableName::Source)?, SourceType::Web, "original".into());
    let expected = serde_json::to_value(source)?;
    let mut original = expected.clone();
    for field in [
        "current_ingest_mode",
        "latest_ingest_decision",
        "external_id",
        "uri",
        "path",
        "parent",
        "range",
        "timestamp",
        "author",
        "channel",
    ] {
        original
            .as_object_mut()
            .ok_or("source object")?
            .remove(field);
    }
    let raw = serde_json::to_string_pretty(&original)?;
    let transferred = TransferRecord::from_json("source", &raw)?;
    assert!(representation_equal(&transferred.json()?, &expected));
    assert!(inspect_transfer_row("source", &raw).accepted);
    assert_eq!(raw, serde_json::to_string_pretty(&original)?);

    let mut changed = expected;
    changed["author"] = json!("invented");
    assert!(validate_original_representation("source", &original, &changed).is_err());
    original["metadata"] = json!({"author":"original", "renderer":{}});
    changed = normalized_original_representation("source", &original);
    changed["metadata"]["author"] = Json::Null;
    assert!(validate_original_representation("source", &original, &changed).is_err());
    original["unknown-source-field"] = json!({"retained":true});
    assert!(TransferRecord::from_json("source", &original.to_string()).is_err());
    Ok(())
}

#[test]
fn optional_shapes_are_confined_to_declared_record_and_renderer_paths() {
    for (table, fields) in [
        (
            "entity",
            vec!["summary", "risk_level", "trust_level", "redirect_to"],
        ),
        ("identity_candidate", vec!["decided_at", "decided_by"]),
        ("audit_log", vec!["before"]),
    ] {
        let original = json!({"metadata":{"summary":{}, "decided_at":"retained", "before":1}});
        let typed = normalized_original_representation(table, &original);
        for field in fields {
            assert_eq!(typed.get(field), Some(&Json::Null));
        }
        assert_eq!(typed["metadata"], original["metadata"]);
        let mut nonnull = typed.clone();
        nonnull["metadata"]["new"] = Json::Null;
        assert!(validate_original_representation(table, &original, &nonnull).is_err());
    }
    let original = json!({"renderer":{"name":"original","version":"1"},"metadata":{"renderer":{}}});
    let typed = normalized_original_representation("doc_revision", &original);
    assert_eq!(typed["renderer"]["config_hash"], Json::Null);
    assert!(typed["metadata"]["renderer"].get("config_hash").is_none());
    assert!(
        normalized_original_representation("doc", &original)["renderer"]
            .get("config_hash")
            .is_none()
    );
    let mut original_hash = original;
    original_hash["renderer"]["config_hash"] = json!("original-hash");
    assert!(validate_original_representation("doc_revision", &original_hash, &typed).is_err());
}

fn cost() -> Result<CostLedgerDaily, Box<dyn std::error::Error>> {
    Ok(CostLedgerDaily {
        base: base(TableName::CostLedgerDaily)?,
        date: "2026-10-10".parse()?,
        mode: IngestMode::Graph,
        worker_kind: "fixture".into(),
        total_euros: 0.125,
        total_items: 3,
        total_tokens: 9_007_199_254_740_993,
        total_runs: 2,
        total_failures: 1,
        reserved_euros: 0.25,
        reconciled_euros: 0.125,
    })
}

#[test]
fn ledger_native_midnight_has_exact_date_view_without_counter_defaults() -> TestResult {
    let expected = serde_json::to_value(cost()?)?;
    for date in [
        "2026-10-10T00:00:00Z",
        "2026-10-10T00:00:00.000000000+00:00",
    ] {
        let mut original = expected.clone();
        original["date"] = json!(date);
        let raw = serde_json::to_string_pretty(&original)?;
        let record = TransferRecord::from_json("cost_ledger_daily", &raw)?;
        assert!(representation_equal(&record.json()?, &expected));
        assert!(inspect_transfer_row("cost_ledger_daily", &raw).accepted);
        assert_eq!(raw, serde_json::to_string_pretty(&original)?);
        assert_eq!(
            record.native()?,
            TransferRecord::CostLedgerDaily(cost_from_json(&expected)?).native()?
        );
    }
    for date in [
        "2026-10-10T00:00:00.0000000001Z",
        "2026-10-10T00:00:00.000000001Z",
        "2026-10-10T00:00:01Z",
        "2026-10-10T01:00:00+01:00",
        "2026-10-10T00:00:00+01:00",
        "invalid",
    ] {
        let mut original = expected.clone();
        original["date"] = json!(date);
        assert!(TransferRecord::from_json("cost_ledger_daily", &original.to_string()).is_err());
    }
    let mut missing = expected;
    missing
        .as_object_mut()
        .ok_or("ledger object")?
        .remove("worker_kind");
    assert!(TransferRecord::from_json("cost_ledger_daily", &missing.to_string()).is_err());
    Ok(())
}

fn cost_from_json(value: &Json) -> StorageResult<CostLedgerDaily> {
    decode_original(value)
}

#[test]
fn work_schedule_view_keeps_instant_precision_and_does_not_touch_payload() -> TestResult {
    let work = WorkItem {
        base: base(TableName::WorkItem)?,
        kind: "fixture".into(),
        payload: json!({"run_after":"unmodified"}),
        status: WorkItemStatus::Runnable,
        priority: 1,
        idempotency_key: "fixture-work".into(),
        attempts: 0,
        leased_by: None,
        lease_expires_at: None,
        run_after: Some("2026-10-10T01:02:03.123456789Z".parse()?),
        last_error: None,
    };
    let expected = serde_json::to_value(work)?;
    let mut original = expected.clone();
    original["run_after"] = json!("2026-10-10T03:02:03.123456789+02:00");
    let raw = serde_json::to_string_pretty(&original)?;
    let record = TransferRecord::from_json("work_item", &raw)?;
    assert!(representation_equal(&record.json()?, &expected));
    assert!(inspect_transfer_row("work_item", &raw).accepted);
    assert_eq!(raw, serde_json::to_string_pretty(&original)?);
    let mut different = expected.clone();
    different["run_after"] = json!("2026-10-10T01:02:03.123456788Z");
    assert!(validate_original_representation("work_item", &expected, &different).is_err());
    assert_eq!(record.json()?["payload"], expected["payload"]);
    original["run_after"] = json!("2026-10-10T01:02:03.1234567891Z");
    assert!(TransferRecord::from_json("work_item", &original.to_string()).is_err());
    original["run_after"] = json!("2026-10-10T01:02:03.1234567890Z");
    assert!(TransferRecord::from_json("work_item", &original.to_string()).is_ok());
    original["run_after"] = json!("invalid");
    assert!(TransferRecord::from_json("work_item", &original.to_string()).is_err());
    Ok(())
}

#[test]
fn strict_numeric_parser_restores_native_f32_expansions_and_f64_bits() -> TestResult {
    // Expanded persisted f32 values must parse back to the same f64 bits. This
    // tests the parser, not a tolerance that silently accepts rounding.
    let mut bits = 0x1234_5678_u32;
    for _ in 0..2048 {
        bits ^= bits << 13;
        bits ^= bits >> 17;
        bits ^= bits << 5;
        let value = f32::from_bits(bits);
        if value.is_finite() {
            let original =
                json!({"nested":[f64::from(value), -0.0], "integer":9_007_199_254_740_993_i64});
            let parsed = strict_json(&original.to_string())?;
            assert!(representation_equal(&original, &parsed));
        }
    }
    for value in [
        0.1_f64,
        0.7,
        f64::MIN_POSITIVE,
        f64::MAX,
        -0.0,
        f64::from_bits(f64::from(0.7_f32).to_bits() + 1),
    ] {
        let original = json!({"value":value});
        let parsed = strict_json(&original.to_string())?;
        assert!(representation_equal(&original, &parsed));
    }
    Ok(())
}

#[test]
fn equality_and_diagnostics_reject_signed_zero_and_adjacent_value_changes() {
    let original = json!({"metadata":{"values":[-0.0, f64::from(0.7_f32)]}});
    let mut changed = original.clone();
    changed["metadata"]["values"][0] = json!(0.0);
    assert!(!representation_equal(&original, &changed));
    let mut inspection = TransferInspection::default();
    inspection.compare("source", &original, &changed);
    assert!(!inspection.accepted);
    assert_eq!(
        inspection.mismatches["$.metadata.*"][&TransferMismatchKind::ChangedValue],
        1
    );
    changed = original.clone();
    changed["metadata"]["values"][1] = json!(f64::from_bits(f64::from(0.7_f32).to_bits() + 1));
    assert!(!representation_equal(&original, &changed));
    assert!(!representation_equal(&json!(1), &json!(1.0)));
}
