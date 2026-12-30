//! Restore of a retracted publication from the inverse its retraction recorded
//! (see [`crate::source_retraction_inverse`]).
//!
//! The restored head is the retracted publication itself: its generation,
//! acceptance operation and revisions. The restore is recorded as its own
//! completed operation and a `source.restored` event naming every row it put
//! back or left to truth maintenance.
//!
//! Rows only this source supported (and decision effects the retraction
//! inverted) are put back exactly when they still match what the retraction
//! wrote, re-created when retention hard-deleted them, and refused as
//! `restore_row_changed` otherwise. A row other sources also support is put
//! back only while nothing rewrote it since; a rewritten one keeps its current
//! content, gets this source's support refreshed to it (historical ownership
//! retired, as any rewrite does), and is left to truth maintenance.

use super::*;
use crate::canonical_commit::retire_historical_ownership;
use crate::canonical_extension::CanonicalExtensionEffect;
use crate::source_retraction_inverse::{self as inverse, InverseEntry};

/// How one canonical row is written back.
enum RowWrite {
    Replace(CanonicalRecord),
    Create(CanonicalRecord),
    Delete(CanonicalRecord),
}

/// The source row's restore.
enum SourceRowWrite {
    Replace(Source),
    Create(Source),
}

/// A receipt row the retraction's decision invalidation deleted.
struct ReceiptWrite {
    table: String,
    key: String,
    value: serde_json::Value,
    native_id: Option<Thing>,
    native: Option<Value>,
}

/// Everything one restore writes, prepared against one canonical epoch.
struct RestorePlan {
    observed_epoch: String,
    retracted: SourceHead,
    head: SourceHead,
    prior_operation: StoredOperation,
    operation: StoredOperation,
    source_row: Option<SourceRowWrite>,
    rows: Vec<RowWrite>,
    supports: Vec<SourceEffectSupport>,
    extension_effects: Vec<CanonicalExtensionEffect>,
    receipts: Vec<ReceiptWrite>,
    publication: String,
    event_records: Vec<RecordId>,
}

/// One canonical row the retraction changed: its image before the
/// retraction (`None`: the retraction created it), the fingerprint of what
/// the retraction left (`None`: it deleted the row), and whether other
/// sources also support it.
struct RowState {
    before: Option<CanonicalRecord>,
    after_fingerprint: Option<String>,
    shared: bool,
}

/// A retracted publication a restore can reactivate.
pub struct RecordedRestore {
    /// Documents the restore puts back.
    pub documents: Vec<elephant_types::records::Doc>,
    /// The retracted (and restored) revision.
    pub revision_id: String,
    /// The publication is a historical import: it cannot be re-accepted.
    pub historical: bool,
}

fn restore_fingerprint(request: &SourceMutation) -> StorageResult<String> {
    Ok(stable_key(&[
        &request.space_id,
        &request.source_id.to_string(),
        "restore",
        &encode_payload(&request.authorized.envelope)?,
    ]))
}

impl SourcePublicationRepository {
    /// Restores a retracted publication from the inverse its retraction
    /// recorded, in one transaction on either backend.
    ///
    /// Returns `None` when the source is not retracted with a recorded
    /// inverse and is not a historical import, so the caller re-accepts the
    /// source row as before. A historical import without a recorded inverse is
    /// refused: `restore_window_expired` once its retraction is older than the
    /// restore window, `retraction_not_reversible` otherwise.
    ///
    /// # Errors
    /// Returns head, authorization, epoch and `restore_row_changed` conflicts.
    pub async fn restore_retracted(
        &self,
        request: &SourceMutation,
    ) -> StorageResult<Option<OperationReceipt>> {
        let operation_id = operation_key(&request.space_id, &request.idempotency_key);
        if let Some(operation) = self
            .read_control::<StoredOperation>(OPERATION_TABLE, &operation_id, &request.space_id)
            .await?
        {
            if operation.receipt.source_id != request.source_id
                || operation.request_fingerprint != request.request_fingerprint
                || operation.input_fingerprint != restore_fingerprint(request)?
                || operation.authorization != request.authorized.envelope
            {
                return Err(conflict("idempotency_conflict"));
            }
            return Ok(Some(operation.receipt));
        }
        let Some(plan) = Box::pin(self.prepare_restore(request, operation_id)).await? else {
            return Ok(None);
        };
        let receipt = plan.operation.receipt.clone();
        Box::pin(self.commit_restore(request, &plan)).await?;
        Ok(Some(receipt))
    }

    /// What a restore of this retracted source would reactivate: the
    /// documents it puts back (for the adapter to authorize), the retracted
    /// revision and whether it is a historical import. `None` when nothing is
    /// recorded and the source is not a historical import (the caller
    /// re-accepts the source row).
    ///
    /// # Errors
    /// Returns storage and payload errors.
    pub async fn recorded_restore(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<Option<RecordedRestore>> {
        let Some(publication) = self.retracted_publication(space, source).await? else {
            return Ok(None);
        };
        let entries = inverse::load(&self.client, space, &publication.operation_id).await?;
        let historical = self.historical_publication(space, &publication).await?;
        if entries.is_empty() && !historical {
            return Ok(None);
        }
        let mut documents = Vec::new();
        for stored in entries {
            let record = match stored.entry {
                InverseEntry::ExclusiveRow { before, .. }
                | InverseEntry::SharedRow { before, .. } => Some(before),
                InverseEntry::Effect { effect } => effect.before,
                _ => None,
            };
            if let Some(CanonicalRecord::Doc(doc)) = record {
                documents.push(*doc);
            }
        }
        Ok(Some(RecordedRestore {
            documents,
            revision_id: publication.revision_id,
            historical,
        }))
    }

    /// The publication a retracted head withdrew. `None` when the head is not
    /// retracted or its retraction predates the recorded predecessor (no
    /// recorded inverse can exist for it).
    async fn retracted_publication(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<Option<PublicationFence>> {
        let Some(head) = self.head(space, source).await? else {
            return Ok(None);
        };
        if head.lifecycle != SourceVisibility::Retracted {
            return Ok(None);
        }
        match self.publication_before_retraction(space, &head).await {
            Ok(publication) => Ok(Some(publication)),
            Err(crate::StorageError::Conflict(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The retracted source row's image as the retraction recorded it, for
    /// authorizing a restore after retention removed the row itself.
    ///
    /// # Errors
    /// Returns storage and payload errors.
    pub async fn retracted_source_image(
        &self,
        space: &str,
        source: &RecordId,
    ) -> StorageResult<Option<Source>> {
        let Some(publication) = self.retracted_publication(space, source).await? else {
            return Ok(None);
        };
        let entries = inverse::load(&self.client, space, &publication.operation_id).await?;
        Ok(entries.into_iter().find_map(|stored| match stored.entry {
            InverseEntry::Header {
                source: Some(CanonicalRecord::Source(row)),
                ..
            } => Some(*row),
            _ => None,
        }))
    }

    #[allow(
        clippy::too_many_lines,
        reason = "One pass classifies every recorded entry against current state; splitting it would scatter the row, support and header rules."
    )]
    async fn prepare_restore(
        &self,
        request: &SourceMutation,
        operation_id: String,
    ) -> StorageResult<Option<RestorePlan>> {
        let space = request.space_id.as_str();
        let source = &request.source_id;
        let observed_epoch = CanonicalRepository::new(self.client.clone())
            .epoch(space)
            .await?;
        let Some(retracted) = self.head(space, source).await? else {
            return Ok(None);
        };
        if retracted.lifecycle != SourceVisibility::Retracted {
            return Ok(None);
        }
        check_precondition(Some(&retracted), &request.expected)?;
        let Some(publication) = self.retracted_publication(space, source).await? else {
            return Ok(None);
        };
        let entries = inverse::load(&self.client, space, &publication.operation_id).await?;
        let now = Utc::now();
        let window = inverse::restore_window();
        let Some(header) = entries.first() else {
            if self.historical_publication(space, &publication).await? {
                let (retraction, _) = self
                    .lifecycle_operation_snapshot(space, &retracted.operation_id)
                    .await?;
                return Err(if now - retraction.receipt.accepted_at > window {
                    crate::StorageError::RestoreWindowExpired
                } else {
                    crate::StorageError::RetractionNotReversible
                });
            }
            return Ok(None);
        };
        let InverseEntry::Header {
            head,
            source: source_image,
            prior_operation,
        } = &header.entry
        else {
            return Err(integrity("retraction inverse lacks its header"));
        };
        if head.source_id != *source
            || head.lifecycle != SourceVisibility::Active
            || head.generation != publication.generation
            || head.operation_id != publication.operation_id
            || head.desired_revision.as_deref() != Some(publication.revision_id.as_str())
        {
            return Err(conflict("retraction_inverse_changed"));
        }
        if now - header.created_at > window {
            return Err(crate::StorageError::RestoreWindowExpired);
        }
        let prior_operation: StoredOperation = decode_payload(prior_operation)?;

        // Rows in the order the retraction wrote them: decision inverses, then
        // the shared rewrites and exclusive tombstones.
        let mut states: BTreeMap<RecordId, RowState> = BTreeMap::new();
        for stored in &entries {
            if let InverseEntry::Effect { effect } = &stored.entry {
                let row = effect
                    .after
                    .as_ref()
                    .or(effect.before.as_ref())
                    .ok_or_else(|| integrity("empty recorded decision inverse"))?;
                let after_fingerprint = effect
                    .after
                    .as_ref()
                    .map(CanonicalRecord::fingerprint)
                    .transpose()?;
                // The first recorded image is the one before the retraction.
                states
                    .entry(row.base().id.clone())
                    .or_insert_with(|| RowState {
                        before: effect.before.clone(),
                        after_fingerprint: None,
                        shared: false,
                    })
                    .after_fingerprint = after_fingerprint;
            }
        }
        for stored in &entries {
            let (before, after_fingerprint, shared) = match &stored.entry {
                InverseEntry::SharedRow {
                    before,
                    after_fingerprint,
                } => (before, after_fingerprint, true),
                InverseEntry::ExclusiveRow {
                    before,
                    after_fingerprint,
                } => (before, after_fingerprint, false),
                _ => continue,
            };
            let state = states
                .entry(before.base().id.clone())
                .or_insert_with(|| RowState {
                    before: Some(before.clone()),
                    after_fingerprint: None,
                    shared: false,
                });
            state.after_fingerprint = Some(after_fingerprint.clone());
            state.shared |= shared;
        }
        let mut current: BTreeMap<RecordId, Option<CanonicalRecord>> = BTreeMap::new();
        let mut rows = Vec::new();
        let mut restored = BTreeSet::new();
        let mut event_records = Vec::new();
        for (id, state) in &states {
            let now_row = CanonicalRecord::load(&self.client, space, id).await?;
            let now_fingerprint = now_row
                .as_ref()
                .map(CanonicalRecord::fingerprint)
                .transpose()?;
            let before = state.before.clone();
            let unchanged = state.after_fingerprint == now_fingerprint;
            // A tombstone retention removed within the window is re-created.
            let purged = now_row.is_none() && !state.shared && before.is_some();
            if unchanged || purged {
                match (before, &now_row) {
                    (Some(mut before), Some(_)) => {
                        before.base_mut().updated_at = now;
                        rows.push(RowWrite::Replace(before));
                    }
                    (Some(mut before), None) => {
                        before.base_mut().updated_at = now;
                        rows.push(RowWrite::Create(before));
                    }
                    (None, Some(row)) => rows.push(RowWrite::Delete(row.clone())),
                    (None, None) => {}
                }
                restored.insert(id.clone());
            } else if !state.shared {
                tracing::warn!(record = %id, "restore refused: an exclusive row changed after the retraction");
                return Err(conflict("restore_row_changed"));
            }
            event_records.push(id.clone());
            current.insert(id.clone(), now_row);
        }

        let mut supports = Vec::new();
        for stored in &entries {
            match &stored.entry {
                InverseEntry::OwnSupport { support } => {
                    if restored.contains(&support.record_id) {
                        supports.push(support.clone());
                        continue;
                    }
                    if !current.contains_key(&support.record_id) {
                        let row =
                            CanonicalRecord::load(&self.client, space, &support.record_id).await?;
                        current.insert(support.record_id.clone(), row);
                    }
                    let Some(Some(row)) = current.get(&support.record_id) else {
                        continue;
                    };
                    let fingerprint = row.fingerprint()?;
                    let mut support = support.clone();
                    if support.record_fingerprint != fingerprint {
                        // Rewritten since: support what is there now; an
                        // imported proof cannot certify new content.
                        if support.historical_unknown.is_some() {
                            retire_historical_ownership(&mut support);
                        }
                        support.record_fingerprint = fingerprint;
                        if !event_records.contains(&support.record_id) {
                            event_records.push(support.record_id.clone());
                        }
                    }
                    supports.push(support);
                }
                InverseEntry::OtherSupport { before } => {
                    if !restored.contains(&before.record_id) {
                        continue;
                    }
                    let after = states
                        .get(&before.record_id)
                        .and_then(|state| state.after_fingerprint.clone());
                    let key = crate::canonical_commit::support_key(
                        &before.space_id,
                        &before.source_id,
                        &before.source_revision,
                        &before.record_id,
                    );
                    let now_support = self
                        .support_for_record(space, &before.record_id)
                        .await?
                        .into_iter()
                        .find(|support| {
                            crate::canonical_commit::support_key(
                                &support.space_id,
                                &support.source_id,
                                &support.source_revision,
                                &support.record_id,
                            ) == key
                        });
                    if now_support.is_none_or(|support| Some(support.record_fingerprint) == after) {
                        supports.push(before.clone());
                    }
                }
                _ => {}
            }
        }
        let extension_effects = entries
            .iter()
            .filter_map(|stored| match &stored.entry {
                InverseEntry::Extension { effect } => Some(CanonicalExtensionEffect {
                    id: effect.id.clone(),
                    before: effect.after.clone(),
                    after: effect.before.clone(),
                }),
                _ => None,
            })
            .rev()
            .collect();
        let receipts = entries
            .iter()
            .filter_map(|stored| match &stored.entry {
                InverseEntry::InvalidatedRow {
                    table,
                    key,
                    value,
                    native_id,
                    native,
                } => Some(ReceiptWrite {
                    table: table.clone(),
                    key: key.clone(),
                    value: value.clone(),
                    native_id: native_id.clone(),
                    native: native.clone(),
                }),
                _ => None,
            })
            .collect();
        let source_row = match source_image {
            Some(CanonicalRecord::Source(image)) => {
                let mut image = (**image).clone();
                image.base.updated_at = now;
                Some(
                    if crate::source_repository::SourceRepository::new(self.client.clone())
                        .get_with_deleted(space, source)
                        .await?
                        .is_some()
                    {
                        SourceRowWrite::Replace(image)
                    } else {
                        SourceRowWrite::Create(image)
                    },
                )
            }
            Some(_) => return Err(integrity("retraction inverse source image")),
            None => None,
        };
        let mut restored_head = head.clone();
        restored_head.updated_at = now;
        let operation = StoredOperation {
            has_review_record: false,
            receipt: OperationReceipt {
                space_id: space.to_owned(),
                operation_id,
                source_id: source.clone(),
                source_generation: restored_head.generation.clone(),
                desired_revision: restored_head.desired_revision.clone(),
                published_revision: restored_head.published_revision.clone(),
                state: OperationState::Completed,
                accepted_at: now,
                completed_at: Some(now),
                error_code: None,
            },
            predecessor_publication: None,
            contact_digest: None,
            producer_origin: elephant_types::publication::SourceProducerOrigin::UnknownOriginal,
            request_fingerprint: request.request_fingerprint.clone(),
            input_fingerprint: restore_fingerprint(request)?,
            authorization: request.authorized.envelope.clone(),
        };
        Ok(Some(RestorePlan {
            observed_epoch,
            retracted,
            head: restored_head,
            prior_operation,
            operation,
            source_row,
            rows,
            supports,
            extension_effects,
            receipts,
            publication: publication.operation_id,
            event_records,
        }))
    }

    async fn historical_publication(
        &self,
        space: &str,
        publication: &PublicationFence,
    ) -> StorageResult<bool> {
        Ok(
            crate::source_publication_manifest::SourcePublicationManifestRepository::new(
                self.client.clone(),
            )
            .get(space, publication)
            .await?
            .is_some_and(|manifest| manifest.historical_adoption.is_some()),
        )
    }

    #[allow(
        clippy::too_many_lines,
        reason = "Both backends' complete restore transactions stay side by side so their guards and writes cannot drift."
    )]
    async fn commit_restore(
        &self,
        request: &SourceMutation,
        plan: &RestorePlan,
    ) -> StorageResult<()> {
        let space = request.space_id.as_str();
        let source = &request.source_id;
        let mut event = lifecycle_event(
            space,
            source,
            &SourceHead {
                operation_id: plan.operation.receipt.operation_id.clone(),
                ..plan.head.clone()
            },
            &request.authorized.envelope,
            "source.restored",
            &plan.event_records,
        );
        if let Some(record) = event
            .payload
            .get_mut("records")
            .and_then(serde_json::Value::as_array_mut)
            .and_then(|records| records.first_mut())
        {
            record["op"] = "update".into();
        }
        if let Some(store) = self.client.embedded_store() {
            return store
                .mutate(|tx| {
                    require_space(tx, space)?;
                    let current: Option<SourceHead> =
                        read_control_tx(tx, HEAD_TABLE, &head_key(space, source), space)?;
                    if current.as_ref() != Some(&plan.retracted) {
                        return Err(conflict("conflict_generation"));
                    }
                    check_precondition(current.as_ref(), &request.expected)?;
                    let observed = authorization_snapshot_tx(tx, space, source)?;
                    check_authorized_snapshot(observed.as_ref(), Some(&request.authorized))?;
                    if read_control_tx::<StoredOperation>(
                        tx,
                        OPERATION_TABLE,
                        &plan.operation.receipt.operation_id,
                        space,
                    )?
                    .is_some()
                    {
                        return Err(conflict("idempotency_conflict"));
                    }
                    check_epoch(tx, space, &plan.observed_epoch)?;
                    crate::event_sequence::preserve_tx(tx, space)?;
                    crate::canonical_extension::apply_extension_effects_tx(
                        tx,
                        space,
                        &plan.extension_effects,
                    )?;
                    for row in &plan.rows {
                        match row {
                            RowWrite::Replace(record) => record.put(tx, false)?,
                            RowWrite::Create(record) => record.put(tx, true)?,
                            RowWrite::Delete(record) => record.delete(tx)?,
                        }
                    }
                    for support in &plan.supports {
                        crate::canonical_commit::write_existing_support_tx(tx, support)?;
                    }
                    for receipt in &plan.receipts {
                        if tx
                            .extension_row_by_key(&receipt.table, &receipt.key)?
                            .is_none()
                        {
                            tx.upsert_extension_row(&receipt.table, receipt.value.clone())?;
                        }
                    }
                    match &plan.source_row {
                        Some(SourceRowWrite::Replace(row)) => {
                            tx.replace(row.clone())?;
                        }
                        Some(SourceRowWrite::Create(row)) => {
                            tx.create(row.clone())?;
                        }
                        None => {}
                    }
                    append_event_tx(tx, event.clone())?;
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &plan.head.operation_id,
                        space,
                        source,
                        &plan.prior_operation,
                    )?;
                    write_control_tx(
                        tx,
                        HEAD_TABLE,
                        &head_key(space, source),
                        space,
                        source,
                        &plan.head,
                    )?;
                    write_control_tx(
                        tx,
                        OPERATION_TABLE,
                        &plan.operation.receipt.operation_id,
                        space,
                        source,
                        &plan.operation,
                    )?;
                    inverse::delete_matching_tx(tx, space, "operation_id", &plan.publication)
                })
                .await;
        }
        let authorized = &request.authorized;
        let mut bindings = crate::bindings! {
            "space" => space,
            "source" => crate::surreal::thing_from_record_id(source),
            "head" => control_thing(HEAD_TABLE, &head_key(space, source)),
            "old_head_payload" => encode_payload(&plan.retracted)?,
            "head_record" => control_value(space, source, &plan.head)?,
            "operation" => control_thing(OPERATION_TABLE, &plan.operation.receipt.operation_id),
            "operation_record" => control_value(space, source, &plan.operation)?,
            "prior_operation" => control_thing(OPERATION_TABLE, &plan.head.operation_id),
            "prior_record" => control_value(space, source, &plan.prior_operation)?,
            "authorized_present" => authorized.source_updated_at.is_some(),
            "authorized_updated" => authorized.source_updated_at.map_or(Value::None, |value| crate::surreal::datetime_from_chrono(value).into()),
            "authorized_deleted" => authorized.source_deleted_at.map_or(Value::None, |value| crate::surreal::datetime_from_chrono(value).into()),
            "authorized_security" => crate::surreal::json_to_surreal(serde_json::to_value(&authorized.envelope.security).map_err(|error| integrity(&error.to_string()))?)?,
            "authorized_subjects" => Array::from(authorized.envelope.subjects.iter().map(|subject| Value::from(crate::surreal::thing_from_record_id(subject.id()))).collect::<Vec<_>>()),
            "authorized_subjects_state" => crate::surreal::enum_to_surreal(&authorized.envelope.subjects_state)?,
        };
        let mut sql = String::from("BEGIN TRANSACTION;\nLET $spaces = SELECT id FROM space_config WHERE space_id = $space AND deleted_at IS NONE;\nIF array::len($spaces) != 1 { THROW 'publication:unknown_space'; };\nIF (SELECT VALUE payload FROM ONLY $head) != $old_head_payload { THROW 'publication:conflict_generation'; };\nIF (SELECT * FROM ONLY $operation) != NONE { THROW 'publication:idempotency_conflict'; };\nLET $authorized_current = SELECT * FROM ONLY $source;\nIF $authorized_present AND ($authorized_current = NONE OR $authorized_current.space_id != $space OR $authorized_current.updated_at != $authorized_updated OR $authorized_current.deleted_at != $authorized_deleted OR $authorized_current.security != $authorized_security OR $authorized_current.subjects != $authorized_subjects OR $authorized_current.subjects_state != $authorized_subjects_state) { THROW 'publication:authorized_source_changed'; };\nIF !$authorized_present AND $authorized_current != NONE { THROW 'publication:authorized_source_changed'; };\n");
        append_epoch_guard(&mut sql, &mut bindings, space, &plan.observed_epoch);
        crate::event_sequence::append_preserve_sql(
            &mut sql,
            &mut bindings,
            space,
            "restore_retired_events",
        )?;
        crate::canonical_extension::append_extension_effects_sql(
            &mut sql,
            &mut bindings,
            space,
            &plan.extension_effects,
        )?;
        for (index, row) in plan.rows.iter().enumerate() {
            let record = match row {
                RowWrite::Replace(record) | RowWrite::Create(record) | RowWrite::Delete(record) => {
                    record
                }
            };
            bindings.insert(
                format!("restore_id_{index}"),
                crate::surreal::thing_from_record_id(&record.base().id).into(),
            );
            match row {
                RowWrite::Delete(_) => {
                    let _ = writeln!(sql, "DELETE $restore_id_{index} WHERE space_id = $space;");
                }
                RowWrite::Replace(_) => {
                    bindings.insert(format!("restore_row_{index}"), record.native()?);
                    let _ = writeln!(
                        sql,
                        "UPDATE $restore_id_{index} CONTENT $restore_row_{index};"
                    );
                }
                RowWrite::Create(_) => {
                    bindings.insert(format!("restore_row_{index}"), record.native()?);
                    if let CanonicalRecord::Rel(rel) = record {
                        // SurrealDB 2.6 creates TYPE RELATION rows only by RELATE.
                        bindings.insert(
                            format!("restore_subject_{index}"),
                            crate::surreal::thing_from_record_id(rel.subject.id()).into(),
                        );
                        bindings.insert(
                            format!("restore_object_{index}"),
                            crate::surreal::thing_from_record_id(rel.object.id()).into(),
                        );
                        let _ = writeln!(sql,
                            "RELATE $restore_subject_{index}->$restore_id_{index}->$restore_object_{index} CONTENT $restore_row_{index};"
                        );
                    } else {
                        let _ = writeln!(
                            sql,
                            "CREATE $restore_id_{index} CONTENT $restore_row_{index};"
                        );
                    }
                }
            }
        }
        for (index, support) in plan.supports.iter().enumerate() {
            crate::canonical_commit::append_existing_support_sql(
                &mut sql,
                &mut bindings,
                &format!("restored_support_{index}"),
                support,
            )?;
        }
        for (index, receipt) in plan.receipts.iter().enumerate() {
            let (Some(id), Some(Value::Object(native))) = (&receipt.native_id, &receipt.native)
            else {
                return Err(integrity("recorded receipt lacks its native row"));
            };
            let mut native = native.clone();
            native.remove("id");
            bindings.insert(format!("restore_receipt_id_{index}"), id.clone().into());
            bindings.insert(format!("restore_receipt_{index}"), Value::Object(native));
            let _ = writeln!(sql,
                "IF (SELECT * FROM ONLY $restore_receipt_id_{index}) = NONE {{ CREATE $restore_receipt_id_{index} CONTENT $restore_receipt_{index}; }};"
            );
        }
        match &plan.source_row {
            Some(SourceRowWrite::Replace(row)) => {
                bindings.insert(
                    "restore_source_row".into(),
                    crate::surreal::source_to_value(row)?,
                );
                sql.push_str("UPDATE $source CONTENT $restore_source_row;\n");
            }
            Some(SourceRowWrite::Create(row)) => {
                bindings.insert(
                    "restore_source_row".into(),
                    crate::surreal::source_to_value(row)?,
                );
                sql.push_str("CREATE $source CONTENT $restore_source_row;\n");
            }
            None => {}
        }
        append_event_sql(&mut sql, &mut bindings, &event)?;
        inverse::append_delete_matching_sql(
            &mut sql,
            &mut bindings,
            "operation_id",
            &plan.publication,
        );
        sql.push_str("UPDATE $prior_operation CONTENT $prior_record;\nUPDATE $head CONTENT $head_record;\nCREATE $operation CONTENT $operation_record;\nCOMMIT TRANSACTION;");
        self.client
            .query_bind_checked(&sql, bindings)
            .await
            .map_err(publication_error)?;
        Ok(())
    }
}
