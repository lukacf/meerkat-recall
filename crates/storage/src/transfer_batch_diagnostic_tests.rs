//! Synthetic controls for real decoder parity, complete differences and privacy.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_types::records::{BaseFields, Source, SourceType};
use elephant_types::{RecordId, TableName};
use serde_json::json;

fn source() -> Value {
    let mut base = BaseFields::new(
        RecordId::new_v4(TableName::Source),
        "synthetic".into(),
        "sentinel-private-creator".into(),
    );
    base.created_at = "2026-10-10T01:02:03.123456789Z".parse().unwrap();
    base.updated_at = base.created_at;
    serde_json::to_value(Source::new(base, SourceType::Web, "synthetic-hash".into())).unwrap()
}

#[test]
fn accepted_defaults_and_original_guard_have_identical_results() {
    let mut value = source();
    let object = value.as_object_mut().unwrap();
    object.remove("subjects");
    object.remove("subjects_state");
    object.insert("deleted_at".into(), Value::Null);
    value["provenance"]["extractor"] = Value::Null;
    value["security"].as_object_mut().unwrap().remove("labels");
    let raw = value.to_string();
    assert!(TransferRecord::from_json("source", &raw).is_ok());
    let report = inspect_transfer_row("source", &raw);
    assert!(report.accepted && report.equivalence_checked);
    assert!(report.mismatches.is_empty() && report.failures.is_empty());
}

#[test]
fn real_source_decoder_retains_unknown_and_time_findings_after_optional_view() {
    let mut value = source();
    for key in ["uri", "path", "author"] {
        value.as_object_mut().unwrap().remove(key);
    }
    value["sentinel-private-key"] = json!({"id":"sentinel-private-value"});
    value["created_at"] = json!("2026-10-10T03:02:03.123456789+02:00");
    let raw = value.to_string();
    let report = inspect_transfer_row("source", &raw);
    assert!(!report.accepted && report.equivalence_checked);
    for key in ["$.uri", "$.path", "$.author"] {
        assert!(!report.mismatches.contains_key(key));
    }
    assert_eq!(
        report.mismatches["$.<unknown>"][&TransferMismatchKind::Omitted],
        1
    );
    assert_eq!(
        report.mismatches["$.created_at"][&TransferMismatchKind::ChangedValue],
        1
    );
    assert_eq!(
        report
            .mismatches
            .values()
            .flat_map(BTreeMap::values)
            .sum::<u64>(),
        2
    );
    assert!(TransferRecord::from_json("source", &raw)
        .unwrap_err()
        .to_string()
        .contains("typed transfer would change or omit source fields"));
    assert!(!serde_json::to_string(&report).unwrap().contains("sentinel"));
}

#[test]
fn dynamic_keys_never_use_record_allowlist_and_all_occurrences_are_counted() {
    let left = json!({"metadata":{"display_name":1,"created_at":"secret-time","private-key":[1,2]},"text":"secret-text","title":1});
    let right = json!({"metadata":{"display_name":2,"created_at":null,"private-key":[1],"id":null},"text":"changed","title":1.0,"source":true,"sidecar_text":"private-added"});
    let mut report = TransferInspection::default();
    report.compare("doc", &left, &right);
    assert_eq!(
        report.mismatches["$.sidecar_text"][&TransferMismatchKind::AddedValue],
        1
    );
    let dynamic = &report.mismatches["$.metadata.*"];
    assert_eq!(dynamic[&TransferMismatchKind::ChangedValue], 1);
    assert_eq!(dynamic[&TransferMismatchKind::ChangedType], 1);
    assert_eq!(dynamic[&TransferMismatchKind::Omitted], 1);
    assert_eq!(dynamic[&TransferMismatchKind::AddedNull], 1);
    assert_eq!(
        report.mismatches["$.title"][&TransferMismatchKind::ChangedType],
        1
    );
    let output = serde_json::to_string(&report).unwrap();
    for sentinel in [
        "display_name",
        "created_at",
        "private-key",
        "secret",
        "metadata.id",
    ] {
        assert!(
            !output.contains(sentinel),
            "report leaked a sentinel category"
        );
    }
}

#[test]
fn decode_and_parser_failure_have_no_invented_image_or_raw_error() {
    let mut value = source();
    value["subjects_state"] = json!("sentinel-private-enum");
    let report = inspect_transfer_row("source", &value.to_string());
    assert!(!report.accepted && !report.equivalence_checked);
    assert_eq!(
        report.failures,
        BTreeSet::from([TransferFailureStage::TypedDecode])
    );
    assert!(report.mismatches.is_empty());
    assert!(!serde_json::to_string(&report).unwrap().contains("sentinel"));
    let report = inspect_transfer_row("source", r#"{"secret":"value","secret":1}"#);
    assert_eq!(
        report.failures,
        BTreeSet::from([TransferFailureStage::JsonParse])
    );
    assert!(!report.equivalence_checked);
    assert_eq!(
        inspect_transfer_row("private-table", "{}").failures,
        BTreeSet::from([TransferFailureStage::UnsupportedTable])
    );
}

#[test]
fn identity_failure_is_reported_even_after_equivalence_mismatch() {
    let mut value = source();
    value["space_id"] = json!("");
    value["unknown-sentinel"] = json!(true);
    let report = inspect_transfer_row("source", &value.to_string());
    assert!(!report.accepted && report.equivalence_checked);
    assert_eq!(
        report.mismatches["$.<unknown>"][&TransferMismatchKind::Omitted],
        1
    );
    assert!(report.failures.contains(&TransferFailureStage::Identity));
    assert!(report
        .failures
        .contains(&TransferFailureStage::NativeConversion));
}

#[test]
fn nested_archive_record_has_typed_fields_but_payload_is_dynamic() {
    let left = json!({"record":{"priority":1,"payload":{"priority":1,"private-key":2}}});
    let right = json!({"record":{"priority":2,"payload":{"priority":2}}});
    let mut report = TransferInspection::default();
    report.compare("work_item_archive", &left, &right);
    assert_eq!(
        report.mismatches["$.record.priority"][&TransferMismatchKind::ChangedValue],
        1
    );
    assert_eq!(
        report.mismatches["$.record.payload.*"][&TransferMismatchKind::ChangedValue],
        1
    );
    assert_eq!(
        report.mismatches["$.record.payload.*"][&TransferMismatchKind::Omitted],
        1
    );
    assert!(!serde_json::to_string(&report)
        .unwrap()
        .contains("private-key"));
}

#[test]
fn historical_literal_projection_is_shared_and_public_native_guard_stays_strict() {
    let base = BaseFields::new(
        RecordId::new_v4(TableName::Assertion),
        "synthetic".into(),
        "original".into(),
    );
    let mut value = serde_json::to_value(base).unwrap();
    let fields = json!({
        "subject_text":"synthetic", "predicate_raw":"label",
        "object_literal":{"type":"string","value":"sentinel-literal"},
        "evidence":{"revision":RecordId::new_v4(TableName::DocRevision).to_string(),"start":0,"end":1,"quote_hash":"a".repeat(64)},
        "observed_at":value["created_at"],"asserted_at":value["updated_at"],
        "assertion_key":"synthetic-key","resolution_status":"pending",
        "retry_state":elephant_types::records::AssertionRetryState::default(),
        "confidence":0.5,"lifecycle_tier":"active"
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let raw = value.to_string();
    assert!(TransferRecord::from_json("assertion", &raw).is_ok());
    let report = inspect_transfer_row("assertion", &raw);
    assert!(report.accepted && report.equivalence_checked);
    let direct: elephant_types::records::Assertion = serde_json::from_value(value.clone()).unwrap();
    assert!(crate::AssertionRepository::assertion_to_value(&direct).is_err());
    value["object_literal"]["type"] = json!("integer");
    assert!(TransferRecord::from_json("assertion", &value.to_string()).is_err());
    assert_eq!(
        inspect_transfer_row("assertion", &value.to_string()).failures,
        BTreeSet::from([TransferFailureStage::HistoricalProjection])
    );
}

#[test]
fn real_archive_native_conversion_remains_part_of_diagnostics() {
    use elephant_types::records::{WorkItem, WorkItemArchive, WorkItemStatus};
    let base = BaseFields::new(
        RecordId::new_v4(TableName::WorkItem),
        "synthetic".into(),
        "original".into(),
    );
    let mut cold_base = base.clone();
    cold_base.id = crate::work_retention::archive_id(&base.id);
    let archive = WorkItemArchive {
        original_id: base.id.clone(),
        archived_at: base.updated_at,
        base: cold_base,
        record: WorkItem {
            base,
            kind: "synthetic".into(),
            payload: json!({"private-payload":true}),
            status: WorkItemStatus::Runnable,
            priority: 1,
            idempotency_key: "synthetic".into(),
            attempts: 0,
            leased_by: None,
            lease_expires_at: None,
            run_after: None,
            last_error: None,
        },
    };
    let mut value = serde_json::to_value(archive).unwrap();
    let raw = value.to_string();
    assert!(TransferRecord::from_json("work_item_archive", &raw).is_ok());
    assert!(inspect_transfer_row("work_item_archive", &raw).accepted);
    value["record"]["space_id"] = json!("different-space");
    let report = inspect_transfer_row("work_item_archive", &value.to_string());
    assert!(!report.accepted && report.equivalence_checked);
    assert!(report
        .failures
        .contains(&TransferFailureStage::NativeConversion));
}
