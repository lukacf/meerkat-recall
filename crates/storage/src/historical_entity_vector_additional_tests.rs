//! Additional contract regressions; no database, runtime, or provider access.
//!
//! These fixtures do not establish importer acceptance or source-pair custody.
//! In particular, malformed metadata may refuse here or remain unchanged for
//! the mandatory typed decoder; projection must never silently repair it.

use super::{exact_f32_vector, project, HistoricalEntityVector};
use crate::StorageResult;
use serde_json::{json, Value as Json};
use std::collections::BTreeMap;
use surrealdb::sql::{Array, Object, Value};

fn original_row() -> Json {
    json!({
        "id": "entity:00000000-0000-0000-0000-000000000001",
        "space_id": "fixture-space",
        "metadata": {"independent": {"text": "retain", "number": 9_007_199_254_740_993_u64}},
        "historical_extra": [null, {"keep": true}]
    })
}

fn vector_tuple() -> Json {
    json!({
        "name_embedding": [0.5, -0.0],
        "name_embedding_model": "retained-writer-model",
        "name_embedding_text_hash": "retained-text-hash"
    })
}

fn root_with(fields: &Json) -> Json {
    let mut original = original_row();
    if let Some(fields) = fields.as_object() {
        for (key, value) in fields {
            original[key] = value.clone();
        }
    }
    original
}

// Explicit failure for an impossible synthetic fixture shape.
#[allow(clippy::panic)]
fn assert_selected_vector(vector: Option<HistoricalEntityVector>) {
    let Some(vector) = vector else {
        panic!("a complete historical tuple must produce its native vector");
    };
    let bits: Vec<_> = vector.vector.iter().map(|value| value.to_bits()).collect();
    assert_eq!(bits, vec![0x3f00_0000, 0x8000_0000]);
    assert_eq!(vector.model, "retained-writer-model");
    assert_eq!(vector.text_hash, "retained-text-hash");
}

#[test]
fn absent_and_null_native_options_preserve_the_borrowed_original() -> StorageResult<()> {
    for options in [
        json!({}),
        json!({"name_embedding_dims": null}),
        json!({"name_embedding_model": null, "name_embedding_text_hash": null}),
        json!({
            "name_embedding": null, "name_embedding_model": null,
            "name_embedding_text_hash": null, "name_embedding_dims": null
        }),
    ] {
        let original = root_with(&options);
        let retained = original.clone();
        let (view, vector) = project(&original)?;
        assert!(vector.is_none());
        assert_eq!(view, original_row());
        assert_eq!(original, retained);
    }
    Ok(())
}

#[test]
fn null_native_options_do_not_mask_a_complete_metadata_vector() -> StorageResult<()> {
    let mut original = root_with(&json!({
        "name_embedding": null, "name_embedding_model": null,
        "name_embedding_text_hash": null, "name_embedding_dims": null
    }));
    original["metadata"] = vector_tuple();
    original["metadata"]["name_embedding_dims"] = json!(2);
    original["metadata"]["independent"] = json!({"retain": true});
    let retained = original.clone();
    let (view, vector) = project(&original)?;
    let mut expected = original_row();
    expected["metadata"] = original["metadata"].clone();
    assert_eq!(view, expected);
    assert_selected_vector(vector);
    assert_eq!(original, retained);
    Ok(())
}

#[test]
fn matching_dual_routes_allow_independently_optional_exact_dimensions() -> StorageResult<()> {
    for root_dims in [false, true] {
        for metadata_dims in [false, true] {
            let mut original = root_with(&vector_tuple());
            original["metadata"] = vector_tuple();
            if root_dims {
                original["name_embedding_dims"] = json!(2);
            }
            if metadata_dims {
                original["metadata"]["name_embedding_dims"] = json!(2);
            }
            let retained = original.clone();
            let (view, vector) = project(&original)?;
            let mut expected = original_row();
            expected["metadata"] = original["metadata"].clone();
            assert_eq!(view, expected);
            assert_selected_vector(vector);
            assert_eq!(original, retained);
        }
    }
    Ok(())
}

#[test]
fn dimensions_cannot_create_a_vector_or_contradict_either_complete_route() {
    for fields in [
        json!({"name_embedding_dims": 0}),
        json!({"name_embedding_dims": 2}),
        json!({"name_embedding": null, "name_embedding_dims": 2}),
    ] {
        let original = root_with(&fields);
        let retained = original.clone();
        assert!(project(&original).is_err());
        assert_eq!(original, retained);
    }
    for dimensions in [
        json!(null),
        json!(-1),
        json!(0),
        json!(1),
        json!(3),
        json!(2.0),
        json!("2"),
    ] {
        for metadata_route in [false, true] {
            let mut tuple = vector_tuple();
            tuple["name_embedding_dims"] = dimensions.clone();
            let original = if metadata_route {
                let mut original = root_with(&vector_tuple());
                original["metadata"] = tuple;
                original
            } else {
                root_with(&tuple)
            };
            let retained = original.clone();
            assert!(project(&original).is_err());
            assert_eq!(original, retained);
        }
    }
}

#[test]
fn a_valid_root_vector_does_not_override_a_malformed_metadata_tuple() {
    for metadata in [
        json!({"name_embedding_model": "partial"}),
        json!({"name_embedding": null, "name_embedding_model": null, "name_embedding_text_hash": null}),
        json!({"name_embedding": [], "name_embedding_model": "m", "name_embedding_text_hash": "h"}),
        json!({"name_embedding": "not-an-array", "name_embedding_model": "m", "name_embedding_text_hash": "h"}),
        json!({"name_embedding": [0.5, -0.0], "name_embedding_model": false, "name_embedding_text_hash": "h"}),
        json!({"name_embedding": [0.5, -0.0], "name_embedding_model": "m", "name_embedding_text_hash": null}),
    ] {
        let mut original = root_with(&vector_tuple());
        original["metadata"] = metadata;
        let retained = original.clone();
        assert!(project(&original).is_err());
        assert_eq!(original, retained);
    }
}

#[test]
fn malformed_metadata_container_is_never_repaired_into_an_accepted_object() {
    for metadata in [
        json!(null),
        json!(false),
        json!(7),
        json!("opaque"),
        json!([{}]),
    ] {
        let mut original = root_with(&vector_tuple());
        original["metadata"] = metadata.clone();
        let retained = original.clone();
        // Early refusal and unchanged malformed input are both safe here. The
        // complete typed decoder remains mandatory after this pure projection.
        if let Ok((view, vector)) = project(&original) {
            assert_eq!(view.get("metadata"), Some(&metadata));
            assert!(
                serde_json::from_value::<BTreeMap<String, Json>>(view["metadata"].clone()).is_err()
            );
            assert_selected_vector(vector);
        }
        assert_eq!(original, retained);
    }
}

#[test]
fn dual_route_conflicts_refuse_without_a_preferred_winner_or_input_mutation() {
    for (field, conflicting) in [
        ("name_embedding", json!([0.25, -0.0])),
        ("name_embedding", json!([0.5])),
        ("name_embedding", json!([0.5, 0.0])),
        ("name_embedding_model", json!("other-model")),
        ("name_embedding_text_hash", json!("other-text-hash")),
    ] {
        for conflict_at_root in [false, true] {
            let mut original = root_with(&vector_tuple());
            original["metadata"] = vector_tuple();
            if conflict_at_root {
                original[field] = conflicting.clone();
            } else {
                original["metadata"][field] = conflicting.clone();
            }
            let retained = original.clone();
            assert!(project(&original).is_err());
            assert_eq!(original, retained);
        }
    }
}

#[test]
fn exact_vector_boundaries_preserve_signed_zero_subnormal_and_integer_bits() -> StorageResult<()> {
    let value = json!([
        0.0,
        -0.0,
        16_777_216,
        16_777_218,
        -16_777_216,
        f64::from(f32::from_bits(1)),
        f64::from(f32::MAX)
    ]);
    let vector = exact_f32_vector(&value)?;
    let bits: Vec<_> = vector.iter().map(|value| value.to_bits()).collect();
    assert_eq!(
        bits,
        vec![
            0x0000_0000,
            0x8000_0000,
            0x4b80_0000,
            0x4b80_0001,
            0xcb80_0000,
            0x0000_0001,
            0x7f7f_ffff
        ]
    );
    Ok(())
}

#[test]
fn vector_conversion_refuses_rounding_underflow_overflow_and_non_numbers() {
    for value in [
        json!([16_777_217]),
        json!([-16_777_217]),
        json!([9_007_199_254_740_993_u64]),
        json!([0.7]),
        json!([1e-50]),
        json!([f64::MAX]),
        json!([null]),
        json!([true]),
        json!(["0.5"]),
        json!({"0": 0.5}),
    ] {
        assert!(exact_f32_vector(&value).is_err());
    }
}

fn untouched_native() -> Value {
    Value::Object(Object::from(BTreeMap::<String, Value>::from([
        ("independent".into(), Value::from("retain-original")),
        ("name_embedding_dims".into(), Value::from(2)),
    ])))
}

#[test]
// Explicit failure for an impossible synthetic fixture shape.
#[allow(clippy::panic)]
fn every_native_attachment_collision_preserves_the_complete_original_image() -> StorageResult<()> {
    let (_, vector) = project(&root_with(&vector_tuple()))?;
    let Some(vector) = vector else {
        panic!("fixture vector must exist");
    };
    let fields = [
        "name_embedding",
        "name_embedding_model",
        "name_embedding_text_hash",
    ];
    // Include a collision only in the final field: checking while inserting
    // would otherwise leave a partially attached vector on refusal.
    for mask in 1_u8..8 {
        for occupied in [Value::None, Value::Null, Value::from("existing-authority")] {
            let mut native = untouched_native();
            let Value::Object(object) = &mut native else {
                panic!("object fixture");
            };
            for (index, field) in fields.iter().enumerate() {
                if mask & (1 << index) != 0 {
                    object.insert((*field).into(), occupied.clone());
                }
            }
            let before = native.clone();
            assert!(vector.attach(&mut native).is_err());
            assert_eq!(native, before);
        }
    }
    Ok(())
}

#[test]
// Explicit failure for an impossible synthetic fixture shape.
#[allow(clippy::panic)]
fn successful_native_attachment_preserves_unrelated_columns_and_refuses_replay() -> StorageResult<()>
{
    let (_, vector) = project(&root_with(&vector_tuple()))?;
    let Some(vector) = vector else {
        panic!("fixture vector must exist");
    };
    let mut native = untouched_native();
    vector.attach(&mut native)?;
    let expected = Value::Object(Object::from(BTreeMap::<String, Value>::from([
        ("independent".into(), Value::from("retain-original")),
        ("name_embedding_dims".into(), Value::from(2)),
        (
            "name_embedding".into(),
            Value::Array(Array::from(vec![0.5_f32, -0.0_f32])),
        ),
        (
            "name_embedding_model".into(),
            Value::from("retained-writer-model"),
        ),
        (
            "name_embedding_text_hash".into(),
            Value::from("retained-text-hash"),
        ),
    ])));
    assert_eq!(native, expected);
    assert!(vector.attach(&mut native).is_err());
    assert_eq!(native, expected);
    Ok(())
}

#[test]
// Explicit failure for an impossible synthetic fixture shape.
#[allow(clippy::panic)]
fn non_object_native_attachment_refuses_without_mutation() -> StorageResult<()> {
    let (_, vector) = project(&root_with(&vector_tuple()))?;
    let Some(vector) = vector else {
        panic!("fixture vector must exist");
    };
    for mut native in [
        Value::None,
        Value::Null,
        Value::from("scalar"),
        Value::Array(Array::default()),
    ] {
        let before = native.clone();
        assert!(vector.attach(&mut native).is_err());
        assert_eq!(native, before);
    }
    Ok(())
}
