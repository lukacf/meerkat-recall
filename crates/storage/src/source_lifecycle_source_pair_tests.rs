use super::*;
use serde_json::json;

fn row(logical: &RecordId, value: &serde_json::Value, head: bool) -> StorageResult<InventoryRow> {
    use crate::historical_source_pair::{Lineage, NativeBinding, SourceState, SourceVersion};
    use sha2::{Digest, Sha256};
    let raw =
        json!({"id":logical.to_string(), "space_id":"test", "unclassified":value}).to_string();
    let version = SourceVersion {
        format: 1,
        lineage: Lineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
            source_space_id: "test".into(),
            target_space_id: "test".into(),
            logical_id: logical.clone(),
        },
        changed_at_snapshot_sha256: "a".repeat(64),
        projection_version: "typed-source-pair/v1".into(),
        state: SourceState::Present,
        lexical_sha256: Some(hex::encode(Sha256::digest(raw.as_bytes()))),
        lexical: Some(raw),
        runtime_fingerprint: Some("c".repeat(64)),
        native: vec![NativeBinding {
            identity: crate::surreal::thing_from_record_id(logical).to_string(),
            fingerprint: "d".repeat(64),
        }],
        predecessor: None,
    };
    let native = if head {
        version.native_head()?
    } else {
        version.native_version()?
    };
    let identity = if head {
        version.lineage.head_id()?
    } else {
        version.version_id()?
    };
    Ok(InventoryRow {
        table: crate::historical_source_pair::TABLE.into(),
        key: identity.to_string(),
        native_id: Some(identity),
        record_id: None,
        value: inventory_json(native.clone()),
        native_value: Some(native),
    })
}

#[test]
fn opaque_field_names_do_not_hide_recognized_json_reference_forms() -> StorageResult<()> {
    let source = RecordId::new_v4(TableName::Source);
    let logical = RecordId::new_v4(TableName::Rel);
    let removed = BTreeSet::from([source.id()]);
    for payload in [
        json!({"unclassified":source.to_string()}),
        json!({source.to_string():{"nested":[false,null]}}),
        json!({"unclassified":[{"arbitrary":json!({"ref":source.to_string()}).to_string()}]}),
    ] {
        assert!(row(&logical, &payload, false)?.contains(&removed));
    }
    // No substring guessing in unrelated prose or paths.
    assert!(!row(
        &logical,
        &json!({"text":format!("unrelated prose {} suffix", source)}),
        false
    )?
    .contains(&removed));
    Ok(())
}

fn entity_record(logical: &RecordId, name: &str) -> CanonicalRecord {
    use elephant_types::records::{BaseFields, Entity, EntityType};
    CanonicalRecord::Entity(Box::new(Entity::new(
        BaseFields::new(logical.clone(), "test".into(), "fixture".into()),
        EntityType::new("person"),
        name.into(),
    )))
}

#[test]
fn unchanged_independent_history_is_not_erased_by_shared_or_equal_inverse() -> StorageResult<()> {
    let logical = RecordId::new_v4(TableName::Entity);
    let before = entity_record(&logical, "independent source A");
    let mut plan = LifecyclePlan::default();
    plan.inverse_effects.push(CanonicalEffect {
        before: Some(before.clone()),
        after: Some(before),
    });
    let native_row = row(&logical, &json!({"unclassified":"A-only history"}), false)?;
    validate_source_pair_sanitization(&[native_row], &plan, &BTreeSet::new())?;
    Ok(())
}

#[test]
fn actual_change_requires_proven_payload_ownership_regardless_of_inventory_order(
) -> StorageResult<()> {
    let logical = RecordId::new_v4(TableName::Entity);
    let other = RecordId::new_v4(TableName::Entity);
    let source_b = RecordId::new_v4(TableName::Source);
    let before = entity_record(&logical, "A baseline plus B");
    let mut after = before.clone();
    let CanonicalRecord::Entity(entity) = &mut after else {
        unreachable!()
    };
    entity.display_name = "A baseline".into();
    let plan = LifecyclePlan {
        inverse_effects: vec![CanonicalEffect {
            before: Some(before),
            after: Some(after),
        }],
        ..LifecyclePlan::default()
    };
    let b_owned = row(
        &logical,
        &json!({"unclassified":source_b.to_string()}),
        false,
    )?;
    let a_only = row(&logical, &json!({"unclassified":"A-only original"}), false)?;
    let unrelated = row(&other, &json!({"unclassified":"other history"}), false)?;
    assert!(b_owned.contains(&BTreeSet::from([source_b.id()])));
    assert!(!a_only.contains(&BTreeSet::from([source_b.id()])));
    let selected = BTreeSet::from([b_owned.physical_key()]);
    // Actual before/after change must not silently widen B's erasure grant to
    // A-only history. The explicit unresolved outcome is stable in both orders.
    for rows in [
        vec![a_only.clone(), unrelated.clone(), b_owned.clone()],
        vec![b_owned.clone(), unrelated.clone(), a_only],
    ] {
        assert!(validate_source_pair_sanitization(&rows, &plan, &selected).is_err());
    }
    // All changed-row versions with established ownership can be removed while
    // a different logical row's exact history remains untouched.
    validate_source_pair_sanitization(&[unrelated, b_owned], &plan, &selected)?;
    Ok(())
}

#[test]
fn native_carriers_support_rel_and_nonrel_logical_identity_spellings() -> StorageResult<()> {
    for table in [
        TableName::Rel,
        TableName::Entity,
        TableName::Source,
        TableName::Doc,
        TableName::ChunkEmbedding,
    ] {
        let logical = RecordId::new_v4(table);
        for head in [false, true] {
            let native_row = row(&logical, &json!({"private":"retained"}), head)?;
            assert_eq!(source_pair_logical_record(&native_row)?, logical);
            validate_source_pair_sanitization(
                &[native_row],
                &LifecyclePlan::default(),
                &BTreeSet::new(),
            )?;
        }
    }
    let logical = RecordId::new_v4(TableName::Entity);
    let mut native_row = row(&logical, &json!({}), false)?;
    // The different table must still use a valid native identity. An unquoted
    // hyphenated UUID is not the String key emitted for Rel by our native writer.
    let other = RecordId::new(TableName::Rel, logical.id());
    native_row.value["logical_record"] =
        json!(crate::surreal::thing_from_record_id(&other).to_string());
    assert_eq!(source_pair_logical_record(&native_row)?, other);
    assert_ne!(source_pair_logical_record(&native_row)?, logical);
    let malformed = format!("rel:{}", logical.id());
    for invalid in [
        malformed.as_str(),
        "not-an-identity",
        "consumer_extension:foreign",
    ] {
        native_row.value["logical_record"] = json!(invalid);
        assert!(source_pair_logical_record(&native_row).is_err());
    }
    Ok(())
}

#[test]
fn mixed_global_and_ordinary_native_carrier_dispatch_keeps_fixed_global_history(
) -> StorageResult<()> {
    let mut rows = Vec::new();
    for native in crate::historical_source_global::fixture_native()? {
        let Value::Object(fields) = &native else {
            unreachable!()
        };
        let Some(Value::Thing(identity)) = fields.get("id") else {
            unreachable!()
        };
        let identity = identity.clone();
        rows.push(InventoryRow {
            table: crate::historical_source_pair::TABLE.into(),
            key: identity.to_string(),
            native_id: Some(identity),
            record_id: None,
            value: inventory_json(native.clone()),
            native_value: Some(native),
        });
    }
    let logical = RecordId::new_v4(TableName::Entity);
    rows.push(row(&logical, &json!({"unclassified":"ordinary"}), false)?);
    let source = RecordId::new_v4(TableName::Source);
    let selected = BTreeSet::from([source.id()]);
    assert!(rows.iter().all(|row| !row.contains(&selected)));
    assert_eq!(
        rows.iter()
            .filter(
                |row| row.value["kind"] == "global_version" || row.value["kind"] == "global_head"
            )
            .count(),
        2
    );
    validate_source_pair_sanitization(&rows, &LifecyclePlan::default(), &BTreeSet::new())?;
    Ok(())
}
