//! Synthetic pure constructor/native/carrier controls; no storage client or writes.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use crate::transfer_batch::{inspect_transfer_row, strict_json, TransferRecord};
use elephant_types::records::{BaseFields, Entity, NodeEmbedding};
use elephant_types::{Link, RecordId, TableName};
use serde_json::{json, Value};

fn entity() -> Value {
    serde_json::to_value(Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "original".into(),
            "private-author".into(),
        ),
        "person".into(),
        "private-name".into(),
    ))
    .unwrap()
}

fn tuple() -> Value {
    json!({"name_embedding":[0.5,-0.0],"name_embedding_model":"private-model","name_embedding_text_hash":"private-hash","name_embedding_dims":2})
}

const fn context() -> PairedPreparationContext<'static> {
    PairedPreparationContext {
        snapshot_sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        plan_sha256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        source_space: "original",
        target_space: "destination",
    }
}

fn inspect_entity(value: &Value) -> PairedPreparationInspection {
    inspect_paired_preparation("entity", &value.to_string(), &context())
}

#[test]
fn paired_preparation_keeps_strict_omissions_and_constructs_exact_native_and_carrier() {
    let mut original = entity();
    original
        .as_object_mut()
        .unwrap()
        .extend(tuple().as_object().unwrap().clone());
    original["private-unknown-key"] =
        json!({"private-value":[null,"\\\"",9_007_199_254_740_993_u64]});
    let raw = serde_json::to_string_pretty(&original).unwrap();
    assert!(!inspect_transfer_row("entity", &raw).accepted);
    assert!(TransferRecord::from_json("entity", &raw).is_err());
    let observed = inspect_paired_preparation("entity", &raw, &context());
    assert_eq!(observed.disposition, PreparationDisposition::Prepared);
    assert_eq!(observed.entity_vector, EntityVectorState::ValidPresent);
    assert_eq!(
        observed.native_source_pair_and_size,
        PreparationStageState::Passed
    );
    let mut paired = PairedTransferRecord::from_json("entity", &raw).unwrap();
    paired.relocate_space("original", "destination").unwrap();
    let expected = paired
        .initial_version(context().snapshot_sha256, context().plan_sha256)
        .unwrap();
    let (_, native, pairs) =
        prepare_paired_records(context().snapshot_sha256, context().plan_sha256, &[paired])
            .unwrap();
    assert_eq!(native.len(), 1);
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].effects.len(), 2);
    assert_eq!(expected.lexical.as_deref(), Some(raw.as_str()));
    assert_eq!(expected.lineage.source_space_id, "original");
    assert_eq!(expected.lineage.target_space_id, "destination");
    assert!(pairs[0]
        .effects
        .iter()
        .any(|e| e.after.as_ref() == Some(&expected.native_version().unwrap())));
    assert!(pairs[0]
        .effects
        .iter()
        .any(|e| e.after.as_ref() == Some(&expected.native_head().unwrap())));
    let fields = match &native[0] {
        surrealdb::sql::Value::Object(fields) => Some(fields),
        _ => None,
    }
    .unwrap();
    assert_eq!(
        fields.get("name_embedding_model"),
        Some(&surrealdb::sql::Value::from("private-model"))
    );
    let mut other = original.clone();
    other["space_id"] = json!("other-tenant");
    let other_raw = other.to_string();
    let mut other_pair = PairedTransferRecord::from_json("entity", &other_raw).unwrap();
    other_pair
        .relocate_space("original", "destination")
        .unwrap();
    assert_eq!(other_pair.base().space_id, "other-tenant");
    let other_version = other_pair
        .initial_version(context().snapshot_sha256, context().plan_sha256)
        .unwrap();
    assert_eq!(other_version.lineage.source_space_id, "other-tenant");
    assert_eq!(other_version.lineage.target_space_id, "other-tenant");
    assert_eq!(other_version.lexical.as_deref(), Some(other_raw.as_str()));
    assert_eq!(
        inspect_entity(&other).disposition,
        PreparationDisposition::Prepared
    );
    let serialized = serde_json::to_string(&observed).unwrap();
    assert!(!serialized.contains("private") && !serialized.contains(&original["id"].to_string()));
    assert_eq!(strict_json(&raw).unwrap(), original);
}

#[test]
fn paired_preparation_distinguishes_valid_absent_null_and_refused_entity_tuples() {
    let absent = entity();
    assert_eq!(
        inspect_entity(&absent).entity_vector,
        EntityVectorState::Absent
    );
    let mut null = absent.clone();
    for field in [
        "name_embedding",
        "name_embedding_model",
        "name_embedding_text_hash",
    ] {
        null[field] = Value::Null;
    }
    let observed = inspect_entity(&null);
    assert_eq!(observed.entity_vector, EntityVectorState::Null);
    assert_eq!(observed.disposition, PreparationDisposition::Prepared);
    for mode in 0..3 {
        let mut value = absent.clone();
        if mode != 1 {
            value
                .as_object_mut()
                .unwrap()
                .extend(tuple().as_object().unwrap().clone());
        }
        if mode != 0 {
            value["metadata"] = tuple();
        }
        let observed = inspect_entity(&value);
        assert_eq!(observed.entity_vector, EntityVectorState::ValidPresent);
        assert_eq!(
            observed.disposition,
            PreparationDisposition::Prepared,
            "route{mode}"
        );
    }
    let mut partial = absent.clone();
    partial["name_embedding_model"] = json!("private-partial");
    let observed = inspect_entity(&partial);
    assert_eq!(observed.entity_vector, EntityVectorState::Refused);
    assert_eq!(observed.paired_decode, PreparationStageState::Refused);
    assert_eq!(observed.relocation, PreparationStageState::NotAttempted);
    assert_eq!(
        observed.native_source_pair_and_size,
        PreparationStageState::NotAttempted
    );
    let mut conflict = absent;
    conflict
        .as_object_mut()
        .unwrap()
        .extend(tuple().as_object().unwrap().clone());
    conflict["metadata"] = tuple();
    conflict["metadata"]["name_embedding"][1] = json!(0.0);
    assert_eq!(
        inspect_entity(&conflict).entity_vector,
        EntityVectorState::Refused
    );
}

#[test]
fn paired_preparation_preserves_precision_dimension_json_and_lineage_refusals() {
    for bad in [
        json!(0.1),
        json!(16_777_217_u64),
        json!("private-bad"),
        Value::Null,
    ] {
        let mut value = entity();
        value
            .as_object_mut()
            .unwrap()
            .extend(tuple().as_object().unwrap().clone());
        value["name_embedding"][0] = bad;
        assert_eq!(
            inspect_entity(&value).entity_vector,
            EntityVectorState::Refused
        );
    }
    let mut wrong_dims = entity();
    wrong_dims
        .as_object_mut()
        .unwrap()
        .extend(tuple().as_object().unwrap().clone());
    wrong_dims["name_embedding_dims"] = json!(3);
    assert_eq!(
        inspect_entity(&wrong_dims).entity_vector,
        EntityVectorState::Refused
    );
    let duplicate = inspect_paired_preparation("entity", r#"{"id":1,"id":2}"#, &context());
    assert_eq!(duplicate.entity_vector, EntityVectorState::NotReached);
    assert_eq!(duplicate.disposition, PreparationDisposition::Refused);
    let mut invalid_context = context();
    invalid_context.plan_sha256 = "invalid";
    let refused = inspect_paired_preparation("entity", &entity().to_string(), &invalid_context);
    assert_eq!(refused.paired_decode, PreparationStageState::Passed);
    assert_eq!(
        refused.native_source_pair_and_size,
        PreparationStageState::Refused
    );
    assert_eq!(refused.disposition, PreparationDisposition::Refused);
}

#[test]
fn paired_preparation_chunk_uses_native_partition_and_original_logical_identity() {
    let row = NodeEmbedding {
        base: BaseFields::new(
            RecordId::new_v4(TableName::ChunkEmbedding),
            "original".into(),
            "private".into(),
        ),
        node: Link::new(RecordId::new_v4(TableName::DocNode)),
        model: "private-model".into(),
        dims: 2,
        vector: vec![0.5, -0.0],
    };
    let mut raw = serde_json::to_value(&row).unwrap();
    raw["private-extra"] = json!([null, "private-value"]);
    let observed = inspect_paired_preparation("chunk_embedding", &raw.to_string(), &context());
    assert_eq!(observed.disposition, PreparationDisposition::Prepared);
    assert_eq!(observed.entity_vector, EntityVectorState::NotApplicable);
    let paired = PairedEmbedding::from_json(&raw.to_string()).unwrap();
    let (typed, pairs) =
        prepare_paired_embeddings(context().snapshot_sha256, context().plan_sha256, &[paired])
            .unwrap();
    assert_eq!(typed[0].vector[1].to_bits(), (-0.0_f32).to_bits());
    let logical = crate::surreal::thing_from_record_id(&row.base.id).to_string();
    assert_ne!(pairs[0].native_after[0].identity, logical);
    assert_eq!(pairs[0].effects.len(), 2);
    raw["dims"] = json!(3);
    assert_eq!(
        inspect_paired_preparation("chunk_embedding", &raw.to_string(), &context()).paired_decode,
        PreparationStageState::Refused
    );
}

#[test]
fn paired_preparation_applicability_never_claims_global_or_unsupported_preparation() {
    for (table, expected) in [
        (
            "migration_history",
            PreparationDisposition::NotApplicableGlobal,
        ),
        ("space_config", PreparationDisposition::NotApplicableSpace),
        ("private-table", PreparationDisposition::Unsupported),
    ] {
        let report = inspect_paired_preparation(table, "not interpreted by this route", &context());
        assert_eq!(report.disposition, expected);
        assert_eq!(report.paired_decode, PreparationStageState::NotAttempted);
        assert_eq!(
            report.native_source_pair_and_size,
            PreparationStageState::NotAttempted
        );
        assert!(!serde_json::to_string(&report).unwrap().contains("private"));
    }
}

#[test]
fn paired_preparation_generated_images_use_the_shared_inclusive_byte_boundary() {
    let mut source = entity();
    source["private-extra"] = json!("\\\"\\\"");
    let raw = source.to_string();
    let row = PairedTransferRecord::from_json("entity", &raw).unwrap();
    let (_, _, pairs) =
        prepare_paired_records(context().snapshot_sha256, context().plan_sha256, &[row]).unwrap();
    let pair_bytes = raw.len()
        + pairs[0]
            .effects
            .iter()
            .map(|e| e.after.as_ref().unwrap().to_string().len())
            .sum::<usize>();
    assert!(pair_bytes > raw.len() * 2);
    let boundary = crate::transfer_batch::MAX_BATCH_BYTES - pair_bytes * 3;
    assert_eq!(
        super::super::source_pair::checked_pair_bytes(boundary, pair_bytes).unwrap(),
        crate::transfer_batch::MAX_BATCH_BYTES
    );
    assert!(super::super::source_pair::checked_pair_bytes(boundary + 1, pair_bytes).is_err());
    assert!(super::super::source_pair::checked_pair_bytes(0, usize::MAX).is_err());
}

#[test]
fn paired_preparation_actual_generated_images_refuse_oversized_transaction() {
    let mut source = entity();
    // A supported, small typed row with bounded opaque history. The raw row is
    // below MAX_ROW_BYTES, but source bytes plus generated images and duplicate
    // check bindings exceed the existing transaction byte budget.
    source["private-extra"] = json!("x".repeat(crate::transfer_batch::MAX_ROW_BYTES * 3 / 4));
    let raw = source.to_string();
    assert!(raw.len() < crate::transfer_batch::MAX_ROW_BYTES);
    let paired = PairedTransferRecord::from_json("entity", &raw).unwrap();
    assert!(paired
        .initial_version(context().snapshot_sha256, context().plan_sha256)
        .is_ok());
    let refusal =
        prepare_paired_records(context().snapshot_sha256, context().plan_sha256, &[paired]);
    assert!(refusal
        .err()
        .unwrap()
        .to_string()
        .contains("source pair transaction exceeds byte bound"));
    let observed = inspect_paired_preparation("entity", &raw, &context());
    assert_eq!(observed.paired_decode, PreparationStageState::Passed);
    assert_eq!(observed.relocation, PreparationStageState::Passed);
    assert_eq!(
        observed.native_source_pair_and_size,
        PreparationStageState::Refused
    );
    assert_eq!(observed.disposition, PreparationDisposition::Refused);
}
