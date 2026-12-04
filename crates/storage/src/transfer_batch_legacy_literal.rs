//! Typed historical view of the existing native assertion literal encoding.

use crate::{StorageError, StorageResult};
use serde_json::Value;

/// Project historical storage JSON into the current typed record representation.
///
/// Assertion native literal wrappers, midnight-UTC ledger dates and work scheduling
/// timestamp spellings have explicit lossless typed views.
/// The borrowed original remains the authority for lexical and snapshot hashes;
/// callers must retain it separately. Ordinary public writes do not use this view.
///
/// # Errors
///
/// Returns an integrity error when a recognized native wrapper's value does not
/// match its tag. Other objects and all fields outside this wrapper are unchanged.
pub fn historical_record_projection(table: &str, original: &Value) -> StorageResult<Value> {
    let mut projected = original.clone();
    project_native_date_and_work_time(table, &mut projected)?;
    if table != "assertion" {
        return Ok(projected);
    }
    let Some(literal) = projected.get_mut("object_literal") else {
        return Ok(projected);
    };
    let Some(wrapper) = literal.as_object() else {
        return Ok(projected);
    };
    if wrapper.len() != 2 {
        return Ok(projected);
    }
    let (Some(tag), Some(value)) = (
        wrapper.get("type").and_then(Value::as_str),
        wrapper.get("value"),
    ) else {
        return Ok(projected);
    };
    let matches = match tag {
        "integer" => value.is_i64() || value.is_u64(),
        "float" => value.is_f64(),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "json" => value.is_array(),
        _ => return Ok(projected),
    };
    if !matches {
        return Err(StorageError::DataIntegrityError(
            "historical assertion literal wrapper type/value mismatch".into(),
        ));
    }
    let decoded = value.clone();
    *literal = decoded;
    Ok(projected)
}

// Native daily ledger writes encode a NaiveDate as exactly midnight UTC.
// Only that lossless native form is admitted, never truncation of a time of day.
fn project_native_date_and_work_time(table: &str, projected: &mut Value) -> StorageResult<()> {
    if table == "cost_ledger_daily" {
        if let Some(text) = projected.get("date").and_then(Value::as_str) {
            if chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_err() {
                exact_fraction(text)?;
                let date = chrono::DateTime::parse_from_rfc3339(text).map_err(|_| {
                    StorageError::DataIntegrityError(
                        "historical ledger date is not a date or UTC midnight".into(),
                    )
                })?;
                let midnight = date.date_naive().and_hms_opt(0, 0, 0);
                if date.offset().local_minus_utc() != 0 || Some(date.naive_utc()) != midnight {
                    return Err(StorageError::DataIntegrityError(
                        "historical ledger date would discard time or offset".into(),
                    ));
                }
                projected["date"] = Value::String(date.date_naive().to_string());
            }
        }
    }
    let work = match table {
        "work_item" => Some(projected),
        "work_item_archive" => projected.get_mut("record"),
        _ => None,
    };
    if let Some(work) = work {
        if let Some(text) = work.get("run_after").and_then(Value::as_str) {
            exact_fraction(text)?;
            let instant = chrono::DateTime::parse_from_rfc3339(text).map_err(|_| {
                StorageError::DataIntegrityError(
                    "historical work run_after is not an RFC3339 instant".into(),
                )
            })?;
            work["run_after"] =
                serde_json::to_value(instant.with_timezone(&chrono::Utc)).map_err(|_| {
                    StorageError::DataIntegrityError(
                        "historical work time serialization failed".into(),
                    )
                })?;
        }
    }
    Ok(())
}

// Chrono accepts more than nine decimal places by truncating. A typed view may
// remove only trailing zero precision, never a nonzero sub-nanosecond digit.
fn exact_fraction(text: &str) -> StorageResult<()> {
    if let Some((_, fraction)) = text.split_once('.') {
        if fraction
            .bytes()
            .take_while(u8::is_ascii_digit)
            .skip(9)
            .any(|b| b != b'0')
        {
            return Err(StorageError::DataIntegrityError(
                "historical timestamp exceeds exact nanosecond precision".into(),
            ));
        }
    }
    Ok(())
}
