#![allow(clippy::expect_used)]
use super::*;
use elephant_types::{
    records::{BaseFields, Entity},
    TableName,
};

fn record(name: &str) -> TransferRecord {
    TransferRecord::Entity(Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "household".into(),
            "original-agent".into(),
        ),
        "person".into(),
        name.into(),
    ))
}

fn changed(before: &TransferRecord, name: &str) -> TransferRecord {
    let mut after = before.clone();
    if let TransferRecord::Entity(entity) = &mut after {
        entity.display_name = name.into();
    }
    after
}

fn row(
    before: Option<TransferRecord>,
    after: Option<TransferRecord>,
    kind: HistoricalChangeKind,
) -> HistoricalDeltaRow {
    HistoricalDeltaRow {
        id: before
            .as_ref()
            .or(after.as_ref())
            .expect("row")
            .base()
            .id
            .clone(),
        kind,
        before_fingerprint: before
            .as_ref()
            .map(runtime_row_fingerprint)
            .transpose()
            .expect("before"),
        after_fingerprint: after
            .as_ref()
            .map(runtime_row_fingerprint)
            .transpose()
            .expect("after"),
        before,
        after,
        destructive_intent: false,
    }
}

fn batch(rows: Vec<HistoricalDeltaRow>) -> HistoricalDeltaBatch {
    HistoricalDeltaBatch {
        version: 1,
        migration_id: "1".repeat(64),
        source_space_id: "household".into(),
        space_id: "household".into(),
        before_snapshot_sha256: "2".repeat(64),
        after_snapshot_sha256: "3".repeat(64),
        planner_delta_sha256: "4".repeat(64),
        batch_ordinal: 0,
        previous_batch_receipt: None,
        expected_epoch: "actual-observed-epoch".into(),
        rows,
        embeddings: Vec::new(),
        source_rows: Vec::new(),
        source_embeddings: Vec::new(),
        source_control: None,
        source_lineage: None,
        retained_controls: Vec::new(),
    }
}

#[test]
fn graph_only_preparation_binds_full_before_image_and_batch_identity() {
    let before = record("original");
    let change = row(
        Some(before.clone()),
        Some(changed(&before, "manual edit")),
        HistoricalChangeKind::Update,
    );
    change.validate_target(Some(&before)).expect("exact target");
    assert!(change
        .validate_target(Some(&changed(&before, "concurrent edit")))
        .is_err());
    assert!(change.validate_target(None).is_err());
    let input = batch(vec![change]);
    let first = input.clone().prepare().expect("prepare");
    assert_eq!(
        first.digest,
        input.clone().prepare().expect("replay").digest
    );
    let mut changed_epoch = input;
    changed_epoch.expected_epoch = "another".into();
    assert_ne!(
        first.digest,
        changed_epoch
            .prepare()
            .expect("prepare distinct input")
            .digest
    );
}

#[test]
fn duplicate_cross_space_forged_before_and_reordered_chain_refuse() {
    let before = record("original");
    let change = row(
        Some(before.clone()),
        Some(changed(&before, "edit")),
        HistoricalChangeKind::Update,
    );
    assert!(batch(vec![change.clone(), change.clone()])
        .prepare()
        .is_err());
    let mut forged = change.clone();
    forged.before_fingerprint = Some("0".repeat(64));
    assert!(batch(vec![forged]).prepare().is_err());
    let mut foreign = batch(vec![change.clone()]);
    foreign.source_space_id = "other".into();
    assert!(foreign.prepare().is_err());
    let mut missing_receipt = batch(vec![change]);
    missing_receipt.batch_ordinal = 1;
    assert!(missing_receipt.prepare().is_err());
}

#[test]
fn timestamp_change_is_not_lost_and_removal_needs_explicit_intent() {
    let before = record("original");
    let mut after = before.clone();
    if let TransferRecord::Entity(entity) = &mut after {
        entity.base.updated_at += chrono::Duration::seconds(1);
    }
    assert_ne!(
        runtime_row_fingerprint(&before).expect("hash"),
        runtime_row_fingerprint(&after).expect("hash")
    );
    batch(vec![row(
        Some(before.clone()),
        Some(after),
        HistoricalChangeKind::Update,
    )])
    .prepare()
    .expect("timestamp update");
    let mut removal = row(Some(before), None, HistoricalChangeKind::Remove);
    assert!(batch(vec![removal.clone()]).prepare().is_err());
    removal.destructive_intent = true;
    batch(vec![removal])
        .prepare()
        .expect("declaration only, no erase authority");
}

#[test]
fn unknown_typed_tables_cannot_enter_batch() {
    let bad = serde_json::json!({"table":"canonical_epoch","record":{}});
    assert!(serde_json::from_value::<TransferRecord>(bad).is_err());
}

#[test]
fn soft_delete_restore_and_create_guards_remain_distinct() {
    let original = record("original");
    let mut deleted = original.clone();
    if let TransferRecord::Entity(entity) = &mut deleted {
        entity.base.deleted_at = Some(chrono::Utc::now());
    }
    let mut deletion = row(
        Some(original.clone()),
        Some(deleted.clone()),
        HistoricalChangeKind::SoftDelete,
    );
    assert!(batch(vec![deletion.clone()]).prepare().is_err());
    deletion.destructive_intent = true;
    batch(vec![deletion])
        .prepare()
        .expect("explicit tombstone declaration");
    batch(vec![row(
        Some(deleted),
        Some(original.clone()),
        HistoricalChangeKind::Restore,
    )])
    .prepare()
    .expect("restore declaration");
    let create = row(None, Some(original.clone()), HistoricalChangeKind::Create);
    create.validate_target(None).expect("absence");
    assert!(create.validate_target(Some(&original)).is_err());
    let mut wrong = original;
    if let TransferRecord::Entity(entity) = &mut wrong {
        entity.base.id = RecordId::new_v4(TableName::Assertion);
    }
    assert!(runtime_row_fingerprint(&wrong).is_err());
}

#[test]
fn operational_and_media_records_use_full_shared_transfer_type() {
    use elephant_types::records::{WorkItem, WorkItemStatus};
    let work = TransferRecord::WorkItem(WorkItem {
        base: BaseFields::new(
            RecordId::new_v4(TableName::WorkItem),
            "household".into(),
            "original".into(),
        ),
        kind: "historical".into(),
        payload: serde_json::json!({"exact": "history"}),
        status: WorkItemStatus::Failed,
        priority: 1,
        idempotency_key: "original-key".into(),
        attempts: 8,
        leased_by: None,
        lease_expires_at: None,
        run_after: None,
        last_error: Some("original cause".into()),
    });
    let mut after = work.clone();
    if let TransferRecord::WorkItem(work) = &mut after {
        work.last_error = Some("snapshot correction".into());
    }
    let change = row(
        Some(work.clone()),
        Some(after),
        HistoricalChangeKind::Update,
    );
    change
        .validate_target(Some(&work))
        .expect("exact operational original");
    batch(vec![change])
        .prepare()
        .expect("shared operational variant");
}

#[test]
fn explicit_namespace_projection_preserves_original_hash_domain() {
    let before = record("original");
    let change = row(
        Some(before.clone()),
        Some(changed(&before, "edit")),
        HistoricalChangeKind::Update,
    );
    let fingerprint = change.before_fingerprint.clone();
    let mut input = batch(vec![change]);
    input.space_id = "new-target".into();
    let prepared = input.prepare().expect("explicit target declaration");
    assert_eq!(prepared.input.rows[0].before_fingerprint, fingerprint);
    assert_eq!(
        prepared.input.rows[0]
            .before
            .as_ref()
            .expect("original")
            .base()
            .space_id,
        "household"
    );
}

#[test]
fn original_v1_fixed_bytes_and_digest_survive_defaulted_v2_fields() {
    let bytes = include_bytes!("historical_delta_v1_retained_fixture.json");
    let batch: HistoricalDeltaBatch = serde_json::from_slice(bytes).expect("original V1 fixture");
    assert_eq!(serde_json::to_vec(&batch).expect("V1 serialization"), bytes);
    assert_eq!(
        batch.prepare().expect("V1 original declaration").digest,
        "b3c9910a230ec6fa3bda5ad2d36ab382673dd3e04e17ad059bd158d7229f59b6"
    );
}

#[test]
fn v2_source_row_bound_precedes_decode_and_accepts_exact_boundary() {
    use crate::historical_source_pair_delta::{HistoricalSourceDelta, SourceLineage};
    let mut input = batch(Vec::new());
    input.version = 2;
    input.source_lineage = Some(SourceLineage {
        initial_snapshot_sha256: "5".repeat(64),
        initial_plan_sha256: "6".repeat(64),
    });
    for _ in 0..MAX_BATCH_ROWS {
        let typed = record("original");
        let mut before = typed.json().expect("fixture");
        before["unclassified"] = serde_json::json!(1);
        let mut after = before.clone();
        after["unclassified"] = serde_json::json!(2);
        input.source_rows.push(HistoricalSourceDelta {
            id: typed.id().clone(),
            kind: HistoricalChangeKind::Update,
            before: Some(before.to_string()),
            after: Some(after.to_string()),
            destructive_intent: false,
        });
    }
    let exact = input.clone().prepare().expect("exact source row boundary");
    assert_eq!(exact.source_rows.len(), MAX_BATCH_ROWS);
    assert_eq!(exact.native_rows.len(), MAX_BATCH_ROWS);
    // Malformed row 257 must not reach the paired decoder. A different error
    // here exposes accidentally moving the count check after row preparation.
    input.source_rows.push(HistoricalSourceDelta {
        id: record("extra").id().clone(),
        kind: HistoricalChangeKind::Update,
        before: Some("invalid JSON".into()),
        after: Some("also invalid".into()),
        destructive_intent: false,
    });
    assert!(
        matches!(input.prepare(), Err(StorageError::DataIntegrityError(message)) if message == "historical_delta:batch_binding")
    );
}

#[test]
fn serialized_bound_counts_escape_expansion_and_exact_boundary() {
    let mut input: HistoricalDeltaBatch =
        serde_json::from_slice(include_bytes!("historical_delta_v1_retained_fixture.json"))
            .expect("original fixture");
    input.expected_epoch = "\"\\\n\u{0000}".repeat(23);
    let expected = serde_json::to_vec(&input).expect("small independently serialized fixture");
    assert!(expected.len() > input.expected_epoch.len());
    assert_eq!(
        bounded_batch_bytes_with_limit(&input, expected.len()).expect("exact byte boundary"),
        expected
    );
    assert!(
        matches!(bounded_batch_bytes_with_limit(&input,expected.len()-1),Err(StorageError::DataIntegrityError(message)) if message=="historical_delta:batch_serialization_or_bound")
    );
    assert!(bounded_batch_bytes_with_limit(&input, 0).is_err());
}

#[test]
fn v2_exact_source_digest_uses_distinct_domain_and_binds_lexical_bytes() {
    use crate::historical_source_pair_delta::{HistoricalSourceDelta, SourceLineage};
    let typed = record("same typed view");
    let before = typed.json().expect("fixture").to_string();
    let after = format!("{before} ");
    let mut input = batch(Vec::new());
    input.version = 2;
    input.source_lineage = Some(SourceLineage {
        initial_snapshot_sha256: "5".repeat(64),
        initial_plan_sha256: "6".repeat(64),
    });
    input.source_rows.push(HistoricalSourceDelta {
        id: typed.id().clone(),
        kind: HistoricalChangeKind::Update,
        before: Some(before),
        after: Some(after),
        destructive_intent: false,
    });
    let bytes = serde_json::to_vec(&input).expect("independent serialization");
    let mut expected = Sha256::new();
    expected.update(b"recall-historical-runtime-batch/v2\0");
    expected.update(&bytes);
    let mut old_domain = Sha256::new();
    old_domain.update(b"recall-historical-runtime-batch/v1\0");
    old_domain.update(&bytes);
    let prepared = input.clone().prepare().expect("lexical-only V2");
    assert_eq!(prepared.digest, hex::encode(expected.finalize()));
    assert_ne!(prepared.digest, hex::encode(old_domain.finalize()));
    input.source_rows[0]
        .after
        .as_mut()
        .expect("after")
        .push(' ');
    assert_ne!(
        prepared.digest,
        input
            .clone()
            .prepare()
            .expect("distinct original bytes")
            .digest
    );
    input.version = 1;
    assert!(input.prepare().is_err());
}
