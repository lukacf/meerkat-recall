//! Value-free diagnostics over the same typed input used by strict transfer.

use super::{
    historical_record_projection, normalized_original_representation, representation_equal,
    strict_json, TransferRecord, MAX_ROW_BYTES,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[path = "transfer_batch_diagnostic_fields.rs"]
mod schema;

/// Fixed failure stages. Original error messages must never be exposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferFailureStage {
    /// Lexical payload exceeds the importer bound.
    RowTooLarge,
    /// Strict JSON parsing failed.
    JsonParse,
    /// Historical literal projection failed.
    HistoricalProjection,
    /// No supported typed route exists.
    UnsupportedTable,
    /// The real typed decoder rejected the row.
    TypedDecode,
    /// The real typed serializer failed.
    TypedSerialization,
    /// Typed identity or space is invalid.
    Identity,
    /// The native converter rejected the row.
    NativeConversion,
    /// An explicit special-row invariant failed.
    SpecialValidation,
}

/// One differing occurrence; an absent subtree counts once at its root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferMismatchKind {
    /// The serializer introduced an explicit null.
    AddedNull,
    /// The serializer introduced a non-null field or element.
    AddedValue,
    /// The serializer omitted an original field or element.
    Omitted,
    /// JSON type changed, including integer versus floating-point number.
    ChangedType,
    /// Same JSON type, different value.
    ChangedValue,
}

/// Bounded, deterministic diagnostics for one row; contains no values or IDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferInspection {
    /// Whether all evaluated row-local checks accepted the row.
    pub accepted: bool,
    /// Whether an actual typed after-image was available for comparison.
    pub equivalence_checked: bool,
    /// Fixed, value-free stage labels, including independent later failures.
    pub failures: BTreeSet<TransferFailureStage>,
    /// Counts by fixed field category and mismatch kind, not affected-row counts.
    pub mismatches: BTreeMap<String, BTreeMap<TransferMismatchKind, u64>>,
}

impl Default for TransferInspection {
    fn default() -> Self {
        Self {
            accepted: true,
            equivalence_checked: false,
            failures: BTreeSet::new(),
            mismatches: BTreeMap::new(),
        }
    }
}

impl TransferInspection {
    /// Record a sanitized failed stage and retain any existing differences.
    pub fn reject(&mut self, stage: TransferFailureStage) {
        self.accepted = false;
        self.failures.insert(stage);
    }

    /// Inspect the exact shared compatibility normalization. This does not
    /// authorize import or permit any additional source conversions.
    pub fn compare(&mut self, table: &str, original: &Value, typed: &Value) {
        self.equivalence_checked = true;
        let expected = normalized_original_representation(table, original);
        differences(
            Some(&expected),
            Some(typed),
            Context::Record(table),
            "$",
            &mut self.mismatches,
        );
        self.accepted &= self.mismatches.is_empty();
    }
}

/// Inspect an ordinary row without a target, transaction or error-message output.
/// Strict decoding, normalization and native conversion are shared with import.
#[must_use]
pub fn inspect_transfer_row(table: &str, raw: &str) -> TransferInspection {
    // Even a caller with ambient RUST_LOG/subscribers must not expose raw errors.
    tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
        inspect_ordinary(table, raw)
    })
}

pub(super) fn ordinary_table(table: &str) -> bool {
    schema::fields(table).is_some() && !matches!(table, "space_config" | "chunk_embedding")
}

fn inspect_ordinary(table: &str, raw: &str) -> TransferInspection {
    let mut result = TransferInspection::default();
    if raw.len() > MAX_ROW_BYTES {
        result.reject(TransferFailureStage::RowTooLarge);
        return result;
    }
    if schema::fields(table).is_none() || matches!(table, "space_config" | "chunk_embedding") {
        result.reject(TransferFailureStage::UnsupportedTable);
        return result;
    }
    let Ok(parsed) = strict_json(raw) else {
        result.reject(TransferFailureStage::JsonParse);
        return result;
    };
    let Ok(original) = historical_record_projection(table, &parsed) else {
        result.reject(TransferFailureStage::HistoricalProjection);
        return result;
    };
    let Ok(record) = TransferRecord::decode_projected(table, &original) else {
        result.reject(TransferFailureStage::TypedDecode);
        return result;
    };
    match record.json() {
        Ok(typed) => result.compare(table, &original, &typed),
        Err(_) => result.reject(TransferFailureStage::TypedSerialization),
    }
    if record.base().id.table().as_str() != table || record.base().space_id.is_empty() {
        result.reject(TransferFailureStage::Identity);
    }
    // Deliberately inspect this later stage even when equality has failed.
    if record.native().is_err() {
        result.reject(TransferFailureStage::NativeConversion);
    }
    result
}

#[derive(Clone, Copy)]
enum Context<'a> {
    Record(&'a str),
    Security,
    Provenance,
    Extractor,
    Chain,
    Dynamic,
}

const BASE_FIELDS: &[&str] = &[
    "id",
    "space_id",
    "created_at",
    "updated_at",
    "created_by",
    "deleted_at",
    "provenance",
    "security",
    "subjects",
    "subjects_state",
];

// Only record roots and explicitly typed base structures expose field names.
// Metadata, payloads, literals, IDs and all other nested maps stay wildcarded,
// even if their keys look identical to a known schema field.
fn category<'a>(context: Context<'a>, key: &str) -> (&'static str, Context<'a>) {
    let fields = match context {
        Context::Record(table) => {
            let name = BASE_FIELDS
                .iter()
                .chain(schema::fields(table).unwrap_or(&[]).iter())
                .find(|name| **name == key)
                .copied();
            let Some(name) = name else {
                return ("<unknown>", Context::Dynamic);
            };
            let next = match name {
                "security" => Context::Security,
                "provenance" => Context::Provenance,
                "record" if table == "work_item_archive" => Context::Record("work_item"),
                "record" if table == "work_run_archive" => Context::Record("work_run"),
                _ => Context::Dynamic,
            };
            return (name, next);
        }
        Context::Security => &["policy_id", "level", "labels", "handling"][..],
        Context::Provenance => &[
            "sources",
            "extractor",
            "work_run_id",
            "run_id",
            "prompt_id",
            "config_id",
            "chain",
        ][..],
        Context::Extractor => &["name", "version", "model"][..],
        Context::Chain => &["step", "input", "output"][..],
        Context::Dynamic => return ("*", Context::Dynamic),
    };
    let Some(name) = fields.iter().find(|name| **name == key).copied() else {
        return ("<unknown>", Context::Dynamic);
    };
    let next = match (context, name) {
        (Context::Provenance, "extractor") => Context::Extractor,
        (Context::Provenance, "chain") => Context::Chain,
        _ => Context::Dynamic,
    };
    (name, next)
}

fn child_path(parent: &str, category: &str) -> String {
    // The entire dynamic descendant region uses one category, with no growing
    // data-dependent path or array index. Typed nesting depth is fixed above.
    if parent.ends_with(".*") || parent.ends_with(".<unknown>") {
        parent.to_owned()
    } else {
        format!("{parent}.{category}")
    }
}

fn value_type(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(number) if number.is_f64() => 2,
        Value::Number(_) => 3,
        Value::String(_) => 4,
        Value::Array(_) => 5,
        Value::Object(_) => 6,
    }
}

fn differences(
    original: Option<&Value>,
    typed: Option<&Value>,
    context: Context<'_>,
    path: &str,
    counts: &mut BTreeMap<String, BTreeMap<TransferMismatchKind, u64>>,
) {
    use TransferMismatchKind as Kind;
    let kind = match (original, typed) {
        (None, Some(Value::Null)) => Kind::AddedNull,
        (None, Some(_)) => Kind::AddedValue,
        (Some(_), None) => Kind::Omitted,
        (Some(left), Some(right)) if representation_equal(left, right) => return,
        (Some(Value::Object(left)), Some(Value::Object(right))) => {
            for (key, value) in left {
                let (name, next) = category(context, key);
                differences(
                    Some(value),
                    right.get(key),
                    next,
                    &child_path(path, name),
                    counts,
                );
            }
            for (key, value) in right {
                if !left.contains_key(key) {
                    let (name, next) = category(context, key);
                    differences(None, Some(value), next, &child_path(path, name), counts);
                }
            }
            return;
        }
        (Some(Value::Array(left)), Some(Value::Array(right))) => {
            let nested = child_path(path, "*");
            // Strict JSON's existing recursion limit bounds stack depth; we
            // never retain a worklist proportional to a large array/object.
            for index in 0..left.len().max(right.len()) {
                differences(left.get(index), right.get(index), context, &nested, counts);
            }
            return;
        }
        (Some(left), Some(right)) if value_type(left) != value_type(right) => Kind::ChangedType,
        (Some(_), Some(_)) => Kind::ChangedValue,
        (None, None) => return,
    };
    *counts
        .entry(path.to_owned())
        .or_default()
        .entry(kind)
        .or_default() += 1;
}

#[cfg(test)]
#[path = "transfer_batch_diagnostic_tests.rs"]
mod tests;
