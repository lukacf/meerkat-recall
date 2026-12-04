//! Explicit native entity-vector route from the retained July/October writers.
//! Original top-level shape belongs to its source pair, never user metadata.

use serde_json::Value as Json;
use surrealdb::sql::{Array, Value};

use crate::{StorageError, StorageResult};

const FIELDS: [&str; 4] = [
    "name_embedding",
    "name_embedding_model",
    "name_embedding_text_hash",
    "name_embedding_dims",
];

fn invalid() -> StorageError {
    StorageError::DataIntegrityError("historical entity vector compatibility failed".into())
}

/// Exact conversion shared with the chunk route. No epsilon, decimal rounding,
/// profile upgrade, normalization or generated vector is permitted.
pub fn exact_f32_vector(value: &Json) -> StorageResult<Vec<f32>> {
    value
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|value| {
            let number = value.as_f64().ok_or_else(invalid)?;
            #[allow(clippy::cast_possible_truncation)]
            let converted = number as f32;
            if !number.is_finite() || !converted.is_finite() {
                return Err(invalid());
            }
            #[allow(clippy::cast_possible_truncation)]
            let exact = value.as_i64().map_or_else(
                || {
                    value.as_u64().map_or_else(
                        || f64::from(converted).to_bits() == number.to_bits(),
                        |integer| converted as i128 == i128::from(integer),
                    )
                },
                |integer| converted as i128 == i128::from(integer),
            );
            if !exact {
                return Err(invalid());
            }
            Ok(converted)
        })
        .collect()
}

#[derive(Debug, Clone)]
/// Validated historical entity vector and its original model/hash tuple.
pub struct HistoricalEntityVector {
    /// Exactly representable finite f32 coordinates, preserving their bits.
    pub vector: Vec<f32>,
    /// Original model identifier; this does not approve a current embedding profile.
    pub model: String,
    /// Original text hash associated with the vector.
    pub text_hash: String,
}

impl HistoricalEntityVector {
    fn exact_eq(&self, other: &Self) -> bool {
        self.model == other.model
            && self.text_hash == other.text_hash
            && self.vector.len() == other.vector.len()
            && self
                .vector
                .iter()
                .zip(&other.vector)
                .all(|(a, b)| a.to_bits() == b.to_bits())
    }

    /// Add the writer-supported columns to the already validated native entity
    /// image before the shared transaction's whole-native after-image check.
    pub(crate) fn attach(&self, native: &mut Value) -> StorageResult<()> {
        let Value::Object(fields) = native else {
            return Err(invalid());
        };
        for field in &FIELDS[..3] {
            if fields.contains_key(*field) {
                return Err(invalid());
            }
        }
        fields.insert(
            FIELDS[0].into(),
            Value::Array(Array::from(self.vector.clone())),
        );
        fields.insert(FIELDS[1].into(), self.model.clone().into());
        fields.insert(FIELDS[2].into(), self.text_hash.clone().into());
        Ok(())
    }
}

fn representation(
    value: &Json,
    native_root: bool,
) -> StorageResult<Option<HistoricalEntityVector>> {
    let missing = FIELDS.iter().all(|field| value.get(*field).is_none());
    // Native option fields may be absent or null. The exact original shape is
    // retained by the caller's source version. Partial tuples still refuse.
    let native_none = native_root
        && FIELDS
            .iter()
            .all(|field| value.get(*field).is_none_or(Json::is_null));
    if missing || native_none {
        return Ok(None);
    }
    let vector = exact_f32_vector(value.get(FIELDS[0]).ok_or_else(invalid)?)?;
    let model = value
        .get(FIELDS[1])
        .and_then(Json::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    let hash = value
        .get(FIELDS[2])
        .and_then(Json::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    if vector.is_empty() {
        return Err(invalid());
    }
    if let Some(dims) = value.get(FIELDS[3]) {
        if dims.as_u64() != u64::try_from(vector.len()).ok() {
            return Err(invalid());
        }
    }
    Ok(Some(HistoricalEntityVector {
        vector,
        model: model.into(),
        text_hash: hash.into(),
    }))
}

/// Return an explicit typed view and native vector. This preparation does not
/// authorize discarding the borrowed original; only paired/archived import may
/// consume the returned view. Unrelated root and metadata fields are unchanged.
pub(crate) fn project(original: &Json) -> StorageResult<(Json, Option<HistoricalEntityVector>)> {
    let native = representation(original, true)?;
    let metadata = original
        .get("metadata")
        .map(|value| representation(value, false))
        .transpose()?
        .flatten();
    if let (Some(native), Some(metadata)) = (&native, &metadata) {
        if !native.exact_eq(metadata) {
            return Err(invalid());
        }
    }
    let mut view = original.clone();
    let object = view.as_object_mut().ok_or_else(invalid)?;
    for field in FIELDS {
        object.remove(field);
    }
    Ok((view, native.or(metadata)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tuple() -> Json {
        json!({"name_embedding":[f64::from(0.7_f32), -0.0], "name_embedding_model":"historical-model", "name_embedding_text_hash":"original-hash", "name_embedding_dims":2})
    }

    #[test]
    fn native_and_metadata_routes_preserve_shapes_and_exact_bits() -> StorageResult<()> {
        let mut original = tuple();
        original["metadata"] = json!({"unrelated":{"name_embedding":["unchanged"]}});
        original["unclassified"] = json!({"value":true});
        let unchanged = original.clone();
        let (view, vector) = project(&original)?;
        assert_eq!(original, unchanged);
        assert_eq!(view["metadata"], original["metadata"]);
        assert_eq!(view["unclassified"], original["unclassified"]);
        assert!(view.get("name_embedding").is_none());
        let vector = vector.ok_or_else(invalid)?;
        assert_eq!(vector.vector[1].to_bits(), (-0.0_f32).to_bits());
        let metadata_only = json!({"metadata":tuple()});
        let (view, metadata) = project(&metadata_only)?;
        assert_eq!(view, metadata_only);
        assert!(vector.exact_eq(&metadata.ok_or_else(invalid)?));
        let mut both = tuple();
        both["metadata"] = tuple();
        assert!(project(&both).is_ok());
        Ok(())
    }

    #[test]
    fn dual_conflicts_partial_tuples_and_precision_loss_refuse() {
        for key in ["name_embedding_model", "name_embedding_text_hash"] {
            let mut both = tuple();
            both["metadata"] = tuple();
            both["metadata"][key] = json!("different");
            assert!(project(&both).is_err());
        }
        let mut both = tuple();
        both["metadata"] = tuple();
        both["metadata"]["name_embedding"][1] = json!(0.0);
        assert!(project(&both).is_err());
        for bad in [
            json!([0.7]),
            json!([9_007_199_254_740_993_u64]),
            json!(["not-numeric"]),
        ] {
            assert!(exact_f32_vector(&bad).is_err());
        }
        for bad in [
            json!({"name_embedding_model":"partial"}),
            json!({"name_embedding_dims":2}),
            json!({"name_embedding":[],"name_embedding_model":"m","name_embedding_text_hash":"h"}),
        ] {
            assert!(project(&bad).is_err());
        }
    }

    #[test]
    fn native_whole_image_attachment_is_exact_and_collision_safe() -> StorageResult<()> {
        let (_, vector) = project(&tuple())?;
        let vector = vector.ok_or_else(invalid)?;
        let mut native = Value::Object(surrealdb::sql::Object::default());
        vector.attach(&mut native)?;
        let Value::Object(fields) = &native else {
            return Err(invalid());
        };
        assert_eq!(
            fields.get("name_embedding"),
            Some(&Value::Array(Array::from(vector.vector.clone())))
        );
        assert_eq!(
            fields.get("name_embedding_model"),
            Some(&Value::from("historical-model"))
        );
        assert!(vector.attach(&mut native).is_err());
        Ok(())
    }
}

#[cfg(test)]
#[path = "historical_entity_vector_additional_tests.rs"]
mod additional_tests;
