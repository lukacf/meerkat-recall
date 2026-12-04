//! Exact inverse of a source retraction.
//!
//! A retraction records, in its own transaction, everything it changed: the
//! head and prior acceptance operation, the source row, the graph rows it
//! soft-deleted or scrubbed, the support rows it deleted or refreshed, and the
//! decision and extension effects it applied. A restore then reactivates the
//! recorded publication from these rows instead of re-accepting the source row,
//! which cannot bring back a historical import's document or the graph support
//! the retraction removed.
//!
//! Each entry is one row of the `source_retraction_inverse` control table,
//! keyed by the retracted publication (its acceptance operation), which a
//! repeated retraction keeps. A row carries the copied record's own envelope,
//! is never exposed through a read surface or a lifecycle closure, is deleted
//! by an erasure of its source and by the restore that consumes it, and expires
//! with the retention period.

use chrono::{DateTime, Utc};
use elephant_types::publication::{SourceAuthorizationEnvelope, SourceHead};
use elephant_types::records::base::{Security, SubjectsState};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use surrealdb::sql::{Thing, Value};

use crate::canonical_commit::{CanonicalEffect, CanonicalRecord, SourceEffectSupport};
use crate::canonical_extension::CanonicalExtensionEffect;
use crate::source_publication::{decode_payload, encode_payload, integrity, stable_key};
use crate::{EmbeddedMutation, StorageClient, StorageResult};

/// Control table holding one row per inverse entry.
pub(crate) const INVERSE_TABLE: &str = "source_retraction_inverse";

/// One change a retraction made, with what a restore needs to reverse it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum InverseEntry {
    /// The head, source row and prior acceptance operation before the
    /// retraction. Every captured retraction has exactly one.
    Header {
        head: SourceHead,
        source: Option<CanonicalRecord>,
        prior_operation: String,
    },
    /// A row only this source supported, soft-deleted by the retraction.
    ExclusiveRow {
        before: CanonicalRecord,
        after_fingerprint: String,
    },
    /// A row other sources also support, rewritten without this source's
    /// lineage. Restored only if nothing rewrote it since.
    SharedRow {
        before: CanonicalRecord,
        after_fingerprint: String,
    },
    /// This source's own support row, deleted by the retraction.
    OwnSupport { support: SourceEffectSupport },
    /// Another source's support row the retraction refreshed or retired.
    OtherSupport { before: SourceEffectSupport },
    /// A source-decision inverse effect the retraction applied.
    Effect { effect: CanonicalEffect },
    /// A declared extension row the retraction changed.
    Extension { effect: CanonicalExtensionEffect },
    /// A decision or commit receipt the retraction's decision invalidation
    /// deleted, as the embedded row and the native row. Outbox events it
    /// deleted are not restored: a restore emits its own event.
    InvalidatedRow {
        table: String,
        key: String,
        value: serde_json::Value,
        native_id: Option<Thing>,
        native: Option<Value>,
    },
}

impl InverseEntry {
    /// The envelope the stored copy carries: the copied record's own, or the
    /// retracted source's for support and control rows.
    fn envelope<'a>(&'a self, source: &'a Envelope) -> Envelope {
        let record = match self {
            Self::ExclusiveRow { before, .. } | Self::SharedRow { before, .. } => Some(before),
            Self::Effect { effect } => effect.before.as_ref().or(effect.after.as_ref()),
            Self::Header {
                source: Some(row), ..
            } => Some(row),
            _ => None,
        };
        record.map_or_else(
            || source.clone(),
            |record| Envelope {
                security: record.base().security.clone(),
                subjects: record
                    .base()
                    .subjects
                    .iter()
                    .map(|subject| subject.id().to_string())
                    .collect(),
                subjects_state: record.base().subjects_state,
            },
        )
    }
}

/// The policy envelope copied onto each stored inverse row.
#[derive(Debug, Clone)]
pub(crate) struct Envelope {
    pub security: Security,
    pub subjects: Vec<String>,
    pub subjects_state: SubjectsState,
}

impl From<&SourceAuthorizationEnvelope> for Envelope {
    fn from(envelope: &SourceAuthorizationEnvelope) -> Self {
        Self {
            security: envelope.security.clone(),
            subjects: envelope
                .subjects
                .iter()
                .map(|subject| subject.id().to_string())
                .collect(),
            subjects_state: envelope.subjects_state,
        }
    }
}

/// What a retraction does to the stored inverse of its publication.
pub(crate) enum InverseWrite {
    /// First retraction of an active publication: record these rows.
    Record {
        publication: String,
        rows: Vec<(String, serde_json::Value)>,
    },
    /// A repeated retraction changed rows the recorded inverse does not
    /// cover: drop it, so a restore refuses instead of restoring half.
    Invalidate { publication: String },
    /// A repeated retraction changed nothing; the recorded inverse stands.
    Keep,
}

/// How long a retraction stays restorable: the soft-delete retention period
/// (`PIPELINE_RETENTION_DAYS`, 30 days by default), after which retention may
/// remove the rows it would put back and the inverse rows expire.
pub(crate) fn restore_window() -> chrono::Duration {
    let days = std::env::var("PIPELINE_RETENTION_DAYS")
        .ok()
        .and_then(|days| days.parse::<i64>().ok())
        .filter(|days| *days > 0)
        .unwrap_or(30);
    chrono::Duration::days(days)
}

fn row_key(space: &str, publication: &str, ordinal: usize) -> String {
    stable_key(&[space, publication, &ordinal.to_string()])
}

/// The stored rows for one retraction, as JSON (embedded) values.
pub(crate) fn rows(
    space: &str,
    source: &RecordId,
    publication: &str,
    envelope: &Envelope,
    entries: &[InverseEntry],
    now: DateTime<Utc>,
) -> StorageResult<Vec<(String, serde_json::Value)>> {
    entries
        .iter()
        .enumerate()
        .map(|(ordinal, entry)| {
            let key = row_key(space, publication, ordinal);
            let copied = entry.envelope(envelope);
            Ok((
                key.clone(),
                serde_json::json!({
                    "id": format!("{INVERSE_TABLE}:{key}"),
                    "space_id": space,
                    "source_id": source.to_string(),
                    "operation_id": publication,
                    "ordinal": ordinal,
                    "created_at": now,
                    "security": serde_json::to_value(&copied.security)
                        .map_err(|error| integrity(&error.to_string()))?,
                    "subjects": copied.subjects,
                    "subjects_state": serde_json::to_value(copied.subjects_state)
                        .map_err(|error| integrity(&error.to_string()))?,
                    "payload": encode_payload(entry)?,
                }),
            ))
        })
        .collect()
}

/// Apply a retraction's inverse write inside its embedded transaction.
pub(crate) fn write_tx(
    tx: &mut EmbeddedMutation<'_>,
    space: &str,
    write: InverseWrite,
) -> StorageResult<()> {
    let (publication, rows) = match write {
        InverseWrite::Keep => return Ok(()),
        InverseWrite::Invalidate { publication } => (publication, Vec::new()),
        InverseWrite::Record { publication, rows } => (publication, rows),
    };
    delete_matching_tx(tx, space, "operation_id", &publication)?;
    for (_, row) in rows {
        tx.upsert_extension_row(INVERSE_TABLE, row)?;
    }
    Ok(())
}

/// Delete every inverse row of `space` whose `field` equals `value`.
pub(crate) fn delete_matching_tx(
    tx: &mut EmbeddedMutation<'_>,
    space: &str,
    field: &str,
    value: &str,
) -> StorageResult<()> {
    let keys: Vec<String> = tx
        .scan_extension_rows(INVERSE_TABLE)?
        .into_iter()
        .filter(|(_, row)| {
            row.get("space_id").and_then(serde_json::Value::as_str) == Some(space)
                && row.get(field).and_then(serde_json::Value::as_str) == Some(value)
        })
        .map(|(key, _)| key)
        .collect();
    for key in keys {
        tx.hard_delete_extension_row(INVERSE_TABLE, &key, space)?;
    }
    Ok(())
}

/// Append the deletion of every inverse row of `$space` whose `field` equals
/// the bound value to a native transaction. `field` is a fixed column name.
pub(crate) fn append_delete_matching_sql(
    sql: &mut String,
    bindings: &mut std::collections::BTreeMap<String, Value>,
    field: &'static str,
    value: &str,
) {
    use std::fmt::Write as _;
    let binding = format!("retraction_inverse_match_{field}");
    bindings.insert(binding.clone(), value.into());
    let _ = writeln!(
        sql,
        "DELETE {INVERSE_TABLE} WHERE space_id = $space AND {field} = ${binding};"
    );
}

/// Append a retraction's inverse write to its native transaction.
pub(crate) fn append_sql(
    sql: &mut String,
    bindings: &mut std::collections::BTreeMap<String, Value>,
    write: InverseWrite,
    now: DateTime<Utc>,
) -> StorageResult<()> {
    use std::fmt::Write as _;
    let (publication, rows) = match write {
        InverseWrite::Keep => return Ok(()),
        InverseWrite::Invalidate { publication } => (publication, Vec::new()),
        InverseWrite::Record { publication, rows } => (publication, rows),
    };
    append_delete_matching_sql(sql, bindings, "operation_id", &publication);
    bindings.insert(
        "retraction_inverse_created_at".into(),
        crate::surreal::datetime_from_chrono(now).into(),
    );
    for (index, (key, mut row)) in rows.into_iter().enumerate() {
        if let Some(fields) = row.as_object_mut() {
            fields.remove("id");
            fields.remove("created_at");
        }
        bindings.insert(
            format!("retraction_inverse_id_{index}"),
            Value::Thing(Thing::from((INVERSE_TABLE, key.as_str()))),
        );
        bindings.insert(
            format!("retraction_inverse_row_{index}"),
            crate::surreal::json_to_surreal(row)?,
        );
        let _ = writeln!(
            sql,
            "CREATE $retraction_inverse_id_{index} CONTENT $retraction_inverse_row_{index};\nUPDATE $retraction_inverse_id_{index} SET created_at = $retraction_inverse_created_at;"
        );
    }
    Ok(())
}

/// One stored inverse row: creation time and decoded entry.
pub(crate) struct StoredEntry {
    pub created_at: DateTime<Utc>,
    pub entry: InverseEntry,
}

/// The stored inverse of one retracted publication, in recorded order.
pub(crate) async fn load(
    client: &StorageClient,
    space: &str,
    publication: &str,
) -> StorageResult<Vec<StoredEntry>> {
    let operation = publication;
    let mut rows: Vec<(u64, String, DateTime<Utc>, String)> = Vec::new();
    if let Some(store) = client.embedded_store() {
        let found = store
            .mutate(|tx| {
                Ok(tx
                    .scan_extension_rows(INVERSE_TABLE)?
                    .into_iter()
                    .filter(|(_, row)| {
                        row.get("space_id").and_then(serde_json::Value::as_str) == Some(space)
                            && row.get("operation_id").and_then(serde_json::Value::as_str)
                                == Some(operation)
                    })
                    .collect::<Vec<_>>())
            })
            .await?;
        for (key, row) in found {
            rows.push(stored(&key, &row)?);
        }
    } else {
        let mut response = client
            .query_bind_checked(
                "SELECT * FROM type::table($table) WHERE space_id = $space AND operation_id = $operation",
                crate::bindings! {
                    "table" => INVERSE_TABLE,
                    "space" => space,
                    "operation" => operation,
                },
            )
            .await?;
        let value: surrealdb::Value = response
            .take(0)
            .map_err(|error| integrity(&error.to_string()))?;
        if let serde_json::Value::Array(found) = value.into_inner().into_json() {
            for row in found {
                let key = row
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| integrity("inverse row lacks identity"))?
                    .to_owned();
                rows.push(stored(&key, &row)?);
            }
        }
    }
    rows.sort_by_key(|(ordinal, _, _, _)| *ordinal);
    rows.into_iter()
        .map(|(_, _, created_at, payload)| {
            Ok(StoredEntry {
                created_at,
                entry: decode_payload::<InverseEntry>(&payload)?,
            })
        })
        .collect()
}

fn stored(
    key: &str,
    row: &serde_json::Value,
) -> StorageResult<(u64, String, DateTime<Utc>, String)> {
    let ordinal = row
        .get("ordinal")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| integrity("inverse row lacks ordinal"))?;
    let payload = row
        .get("payload")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| integrity("inverse row lacks payload"))?;
    let created_at = row
        .get("created_at")
        .and_then(serde_json::Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
        .ok_or_else(|| integrity("inverse row lacks creation time"))?;
    let bare = key
        .strip_prefix(&format!("{INVERSE_TABLE}:"))
        .unwrap_or(key)
        .trim_matches(|c| c == '`' || c == '⟨' || c == '⟩')
        .to_owned();
    Ok((ordinal, bare, created_at, payload.to_owned()))
}

/// Retention: remove every recorded inverse older than `cutoff` (its restore
/// window has passed). Returns the number of rows removed.
///
/// # Errors
/// Returns storage errors.
pub async fn purge_expired(client: &StorageClient, cutoff: DateTime<Utc>) -> StorageResult<usize> {
    if let Some(store) = client.embedded_store() {
        return store
            .mutate(|tx| {
                let expired: Vec<(String, String)> = tx
                    .scan_extension_rows(INVERSE_TABLE)?
                    .into_iter()
                    .filter(|(_, row)| {
                        row.get("created_at")
                            .and_then(serde_json::Value::as_str)
                            .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
                            .is_some_and(|created| created.with_timezone(&Utc) < cutoff)
                    })
                    .filter_map(|(key, row)| {
                        row.get("space_id")
                            .and_then(serde_json::Value::as_str)
                            .map(|space| (key, space.to_owned()))
                    })
                    .collect();
                for (key, space) in &expired {
                    tx.hard_delete_extension_row(INVERSE_TABLE, key, space)?;
                }
                Ok(expired.len())
            })
            .await;
    }
    let mut response = client
        .query_bind_checked(
            &format!("DELETE {INVERSE_TABLE} WHERE created_at < $cutoff RETURN BEFORE;"),
            crate::bindings! { "cutoff" => crate::surreal::datetime_from_chrono(cutoff) },
        )
        .await?;
    let deleted: Vec<serde::de::IgnoredAny> = response
        .take(0)
        .map_err(|error| integrity(&error.to_string()))?;
    Ok(deleted.len())
}
