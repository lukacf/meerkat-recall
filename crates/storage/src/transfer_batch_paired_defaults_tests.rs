//! Regression for the exact artifact smoke originals; no fixture dilution.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use serde_json::{json, Value as Json};
use sha2::{Digest, Sha256};

fn originals() -> Json {
    serde_json::from_str(include_str!("testdata/smoke_paired_originals.json")).unwrap()
}

#[test]
fn exact_smoke_omitted_defaults_preserve_original_pairs() {
    let fixture = originals();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 11); // four source-less plus seven document-backed typed rows
    let mut red_entities = 0;
    let mut red_sources = 0;
    for row in rows {
        let table = row["table"].as_str().unwrap();
        let raw = row["lexical"].as_str().unwrap();
        let original = strict_json(raw).unwrap();
        let projected = historical_record_projection(table, &original).unwrap();
        let typed = TransferRecord::decode_projected(table, &projected).unwrap();
        // Expose the original predicate's missing-default refusal directly.
        let old = normalized_original_representation(table, &projected);
        if table == "entity" || table == "source" {
            assert!(!supported_projection(&old, &typed.json().unwrap()));
            assert!(TransferRecord::from_json(table, raw).is_err());
            if table == "entity" {
                red_entities += 1;
            } else {
                red_sources += 1;
            }
        }
        let pair = PairedTransferRecord::from_json(table, raw).unwrap();
        assert_eq!(pair.original().as_bytes(), raw.as_bytes());
        assert_eq!(pair.base(), typed.base());
        let version = pair
            .initial_version(&"a".repeat(64), &"b".repeat(64))
            .unwrap();
        assert_eq!(version.lexical.as_deref(), Some(raw));
        assert_eq!(
            version.lexical_sha256.as_deref(),
            Some(hex::encode(Sha256::digest(raw.as_bytes())).as_str())
        );
        assert_eq!(version.native.len(), 1);
        version.validate().unwrap();
        if table == "event" {
            assert_eq!(pair.base().subjects.len(), 3);
            assert_eq!(pair.base().subjects[0], pair.base().subjects[2]);
            assert_ne!(pair.base().subjects[0], pair.base().subjects[1]);
            assert!(pair.original().contains("unknown_lexical_field"));
        }
        if table == "entity" && original.get("deleted_at").is_some() {
            assert!(pair.base().deleted_at.is_some());
            assert_eq!(version.state, SourceState::SoftDeleted);
            assert!(pair.original().contains("-0.0"));
        }
    }
    assert_eq!((red_entities, red_sources), (4, 2));
}

#[test]
fn paired_defaults_refuse_wrong_types_and_do_not_hide_supplied_changes() {
    let fixture = originals();
    let raw = fixture["rows"][0]["lexical"].as_str().unwrap();
    let original = strict_json(raw).unwrap();
    for (field, value) in [
        ("aliases", Json::Null),
        ("aliases", json!(false)),
        ("handles", Json::Null),
        ("identity_keys", json!("wrong")),
        ("known_safe", Json::Null),
        ("known_safe", json!(0)),
        ("status", Json::Null),
        ("status", json!("archived")),
        ("first_seen", json!(false)),
        ("risk_level", json!(1)),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert!(
            PairedTransferRecord::from_json("entity", &changed.to_string()).is_err(),
            "{field}"
        );
    }
    for field in ["id", "space_id", "display_name", "type", "created_at"] {
        let mut changed = original.clone();
        changed.as_object_mut().unwrap().remove(field);
        assert!(PairedTransferRecord::from_json("entity", &changed.to_string()).is_err());
    }
    let mut supplied = original;
    supplied["known_safe"] = json!(true);
    supplied["aliases"] = json!(["second", "first", "second"]);
    supplied["first_seen"] = Json::Null;
    supplied["metadata"] = json!({"unknown_nested": {"alias": [1,1.0,-0.0]}});
    let supplied_raw = format!("  {}\n", serde_json::to_string_pretty(&supplied).unwrap());
    let pair = PairedTransferRecord::from_json("entity", &supplied_raw).unwrap();
    assert_eq!(pair.original(), supplied_raw);
    assert_eq!(pair.json().unwrap()["aliases"], supplied["aliases"]);
    assert_eq!(pair.json().unwrap()["metadata"], supplied["metadata"]);
    let expected = normalized_paired_representation("entity", &supplied);
    let typed = pair.json().unwrap();
    for (field, value) in [
        ("known_safe", json!(false)),
        ("aliases", json!(["first", "second"])),
        ("not_a_schema_default", json!(null)),
        (
            "metadata",
            json!({"unknown_nested":{"alias":[1.0,1.0,0.0]}}),
        ),
    ] {
        let mut changed = typed.clone();
        changed[field] = value;
        assert!(!supported_projection(&expected, &changed));
    }
    let source = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["table"] == "source")
        .unwrap();
    let mut source = strict_json(source["lexical"].as_str().unwrap()).unwrap();
    source["lifecycle_status"] = Json::Null;
    assert!(PairedTransferRecord::from_json("source", &source.to_string()).is_err());
    source["lifecycle_status"] = json!("discovered");
    assert!(PairedTransferRecord::from_json("source", &source.to_string()).is_ok());
}
