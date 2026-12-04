//! Row-local diagnostics of the actual special typed routes, without storage.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use elephant_storage::transfer_batch::TransferMismatchKind;
use elephant_types::{
    records::{BaseFields, NodeEmbedding, SpaceConfig},
    Link, RecordId, TableName,
};
use serde_json::json;

#[test]
fn embedding_diagnostics_preserve_exact_expansion_signed_zero_and_rejection() {
    let vector = vec![0.1_f32, -0.0_f32, f32::from_bits(1), 1.0_f32];
    let row = NodeEmbedding {
        base: BaseFields::new(
            RecordId::new_v4(TableName::ChunkEmbedding),
            "synthetic".into(),
            "original".into(),
        ),
        node: Link::new(RecordId::new_v4(TableName::DocNode)),
        model: "synthetic".into(),
        dims: 4,
        vector: vector.clone(),
    };
    let mut value = serde_json::to_value(row).unwrap();
    value["vector"] =
        serde_json::to_value(vector.iter().copied().map(f64::from).collect::<Vec<_>>()).unwrap();
    assert!(typed("chunk_embedding", &value.to_string()).is_ok());
    let report = inspect_typed("chunk_embedding", &value.to_string());
    assert!(report.accepted && report.equivalence_checked);
    for invalid in [
        json!(0.1_f64),
        json!(1e-50),
        json!(16_777_217_u64),
        json!("private-invalid"),
    ] {
        let mut changed = value.clone();
        changed["vector"][0] = invalid;
        let raw = changed.to_string();
        assert!(typed("chunk_embedding", &raw).is_err());
        let report = inspect_typed("chunk_embedding", &raw);
        assert!(!report.accepted && !report.equivalence_checked);
        assert!(report
            .failures
            .contains(&TransferFailureStage::SpecialValidation));
        assert!(!serde_json::to_string(&report).unwrap().contains("private"));
    }
    value["dims"] = json!(3);
    value["private-field"] = json!("private-value");
    let report = inspect_typed("chunk_embedding", &value.to_string());
    assert!(!report.accepted && report.equivalence_checked);
    assert_eq!(
        report.mismatches["$.<unknown>"][&TransferMismatchKind::Omitted],
        1
    );
    assert!(report
        .failures
        .contains(&TransferFailureStage::SpecialValidation));
}

#[test]
fn space_config_diagnostics_share_decoder_and_continue_after_equivalence() {
    let mut value = serde_json::to_value(SpaceConfig {
        base: BaseFields::new(
            RecordId::new_v4(TableName::SpaceConfig),
            "synthetic".into(),
            "original".into(),
        ),
        embedding_provider: "fake".into(),
        embedding_model: "synthetic".into(),
        embedding_dims: 4,
        processing: None,
        purpose: None,
        skill: None,
    })
    .unwrap();
    assert!(typed("space_config", &value.to_string()).is_ok());
    assert!(inspect_typed("space_config", &value.to_string()).accepted);
    value["private-field"] = json!("private-value");
    value["space_id"] = json!("");
    let report = inspect_typed("space_config", &value.to_string());
    assert!(!report.accepted && report.equivalence_checked);
    assert!(report.failures.contains(&TransferFailureStage::Identity));
    assert_eq!(
        report.mismatches["$.<unknown>"][&TransferMismatchKind::Omitted],
        1
    );
    value["embedding_dims"] = json!("private-invalid-type");
    let report = inspect_typed("space_config", &value.to_string());
    assert!(!report.accepted && !report.equivalence_checked);
    assert!(report.failures.contains(&TransferFailureStage::TypedDecode));
}

#[test]
fn global_receipt_uses_actual_validation_without_claiming_typed_equivalence() {
    use elephant_storage::fake_embedding_repair::{RECEIPT_CHECKSUM, RECEIPT_NAME};
    let mut value = json!({
        "id":format!("migration_history:{RECEIPT_NAME}"),"name":RECEIPT_NAME,
        "checksum":RECEIPT_CHECKSUM,"applied_at":"2026-10-10T00:00:00Z"
    });
    let report = inspect_typed("migration_history", &value.to_string());
    assert!(typed("migration_history", &value.to_string()).is_ok());
    assert!(report.accepted && !report.equivalence_checked);
    assert!(report.failures.is_empty() && report.mismatches.is_empty());
    value["private-extra"] = json!("private-value");
    assert!(typed("migration_history", &value.to_string()).is_err());
    let report = inspect_typed("migration_history", &value.to_string());
    assert!(!report.accepted && !report.equivalence_checked);
    assert!(report
        .failures
        .contains(&TransferFailureStage::SpecialValidation));
    assert!(!serde_json::to_string(&report).unwrap().contains("private"));
}
