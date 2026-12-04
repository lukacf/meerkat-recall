use super::*;
use elephant_types::TableName;
use serde_json::json;

fn version() -> StorageResult<SourceVersion> {
    let logical = RecordId::new_v4(TableName::Rel);
    let lexical = serde_json::to_string_pretty(&json!({
        "id":logical.to_string(), "space_id":"original", "unknown":{"value":[null, -0.0, 9_007_199_254_740_993_u64]}
    })).map_err(|_| invalid())?;
    Ok(SourceVersion {
        format: FORMAT,
        lineage: Lineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
            source_space_id: "original".into(),
            target_space_id: "target".into(),
            logical_id: logical.clone(),
        },
        changed_at_snapshot_sha256: "a".repeat(64),
        projection_version: "typed-source-pair/v1".into(),
        state: SourceState::Present,
        lexical_sha256: Some(sha(lexical.as_bytes())),
        lexical: Some(lexical),
        runtime_fingerprint: Some("c".repeat(64)),
        native: vec![NativeBinding {
            identity: crate::surreal::thing_from_record_id(&logical).to_string(),
            fingerprint: "d".repeat(64),
        }],
        predecessor: None,
    })
}

#[test]
fn exact_lexical_native_carrier_rejects_tampering_and_foreign_links() -> StorageResult<()> {
    let version = version()?;
    let native = version.native_version()?;
    let decoded = decode_version(&native)?;
    assert_eq!(decoded, version);
    assert_eq!(decoded.lexical, version.lexical);
    let mut altered = native;
    if let Value::Object(fields) = &mut altered {
        fields.insert(
            "head_key".into(),
            Value::from(format!("h_{}", "f".repeat(64))),
        );
    }
    assert!(decode_version(&altered).is_err());
    let mut invalid_version = version.clone();
    invalid_version
        .lexical
        .as_mut()
        .ok_or_else(invalid)?
        .push(' ');
    assert!(invalid_version.validate().is_err());
    invalid_version = version;
    invalid_version.lineage.source_space_id = "foreign".into();
    assert!(invalid_version.validate().is_err());
    Ok(())
}

#[test]
fn source_only_delta_advances_stable_head_and_new_cut_alone_is_not_change() -> StorageResult<()> {
    let before = version()?;
    let mut after = before.clone();
    after.changed_at_snapshot_sha256 = "e".repeat(64);
    after.predecessor = Some(before.version_key()?);
    assert!(transition(Some(&before), &after).is_err());
    // Whitespace is deliberately still part of exact original lexical content.
    let lexical = after.lexical.as_mut().ok_or_else(invalid)?;
    lexical.push(' ');
    after.lexical_sha256 = Some(sha(lexical.as_bytes()));
    assert_eq!(before.runtime_fingerprint, after.runtime_fingerprint);
    assert_eq!(before.native, after.native);
    let change = transition(Some(&before), &after)?;
    assert_eq!(before.lineage.head_id()?, after.lineage.head_id()?);
    assert_ne!(before.version_id()?, after.version_id()?);
    assert_eq!(change.effects.len(), 2);
    assert_eq!(
        change.predecessor,
        Some((before.version_id()?, before.native_version()?))
    );
    assert_eq!(change.effects[1].before, Some(before.native_head()?));
    after.lineage.initial_snapshot_sha256 = "f".repeat(64);
    assert!(transition(Some(&before), &after).is_err());
    Ok(())
}

#[test]
fn removal_is_absent_successor_and_restore_requires_exact_predecessor() -> StorageResult<()> {
    let before = version()?;
    let mut removed = before.clone();
    removed.changed_at_snapshot_sha256 = "e".repeat(64);
    removed.predecessor = Some(before.version_key()?);
    removed.state = SourceState::Removed;
    removed.lexical = None;
    removed.lexical_sha256 = None;
    removed.runtime_fingerprint = None;
    removed.native.clear();
    assert!(transition(Some(&before), &removed).is_ok());
    assert!(transition(None, &removed).is_err());
    let mut restored = before.clone();
    restored.changed_at_snapshot_sha256 = "f".repeat(64);
    restored.predecessor = Some(removed.version_key()?);
    assert!(transition(Some(&removed), &restored).is_ok());
    restored.predecessor = Some(before.version_key()?);
    assert!(transition(Some(&removed), &restored).is_err());
    Ok(())
}

#[test]
fn current_reconstruction_requires_selected_head_native_images_and_stable_epoch(
) -> StorageResult<()> {
    let version = version()?;
    let head = version.native_head()?;
    assert_eq!(
        current_lexical(&version, &head, &version.native, "epoch", "epoch")?,
        version.lexical.as_deref()
    );
    assert!(current_lexical(&version, &head, &version.native, "before", "after").is_err());
    let mut changed = version.native.clone();
    changed[0].fingerprint = "f".repeat(64);
    assert!(current_lexical(&version, &head, &changed, "epoch", "epoch").is_err());
    let mut successor = version.clone();
    successor.changed_at_snapshot_sha256 = "f".repeat(64);
    successor.predecessor = Some(version.version_key()?);
    assert!(current_lexical(
        &version,
        &successor.native_head()?,
        &version.native,
        "epoch",
        "epoch"
    )
    .is_err());
    Ok(())
}

#[test]
fn sql_preparation_binds_payload_checks_both_halves_and_opens_no_transaction() -> StorageResult<()>
{
    let version = version()?;
    let change = transition(None, &version)?;
    let mut sql = String::new();
    let mut bindings = BTreeMap::new();
    append_transitions_sql(&mut sql, &mut bindings, "target", &[change])?;
    assert!(!sql.contains("BEGIN") && !sql.contains("COMMIT"));
    assert!(!sql.contains("unknown") && !sql.contains("9007199254740993"));
    assert_eq!(sql.matches("postimage_changed").count(), 2);
    assert_eq!(sql.matches("extension_before_changed").count(), 2);
    let expected = version.native_version()?;
    assert!(bindings.values().any(|value| *value == expected));
    Ok(())
}
