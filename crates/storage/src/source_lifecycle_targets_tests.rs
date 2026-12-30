//! Indexed finalize closure: target superset, equivalence with the scan
//! closure on the lifecycle scenarios, missing rows and physical purge.
//! Backend: SurrealDB (the in-memory engine of the production core; the
//! RocksDB variant runs with the `rocksdb` feature in `persistent_rocksdb`).
#![allow(
    clippy::panic,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]
use super::*;
use crate::reference_targets::tests::with_mode;
use crate::reference_targets::ClosureMode;

const SPACE: &str = "targets-space";

fn test_journal() -> (tempfile::TempDir, crate::erasure_journal::ErasureJournal) {
    let directory = tempfile::tempdir().unwrap();
    let journal = crate::erasure_journal::ErasureJournal::open(directory.path().join("journal"))
        .expect("journal");
    (directory, journal)
}

fn typed_tables() -> Vec<String> {
    crate::reference_fence::TYPED_UUID_TABLES
        .iter()
        .map(|table| (*table).to_owned())
        .collect()
}

/// Every string of a projection, including JSON decoded from strings.
fn strings(value: &serde_json::Value, out: &mut BTreeSet<String>) {
    match value {
        serde_json::Value::String(text) => {
            out.insert(text.clone());
            if let Ok(id) = surrealdb::sql::thing(text) {
                out.insert(normalized_native_key(&id));
            }
            if let Ok(decoded) = serde_json::from_str::<serde_json::Value>(text) {
                strings(&decoded, out);
            }
        }
        serde_json::Value::Array(values) => values.iter().for_each(|value| strings(value, out)),
        serde_json::Value::Object(values) => {
            for (key, value) in values {
                out.insert(key.clone());
                strings(value, out);
            }
            if let Some(table) = values
                .get("tb")
                .or_else(|| values.get("table"))
                .and_then(serde_json::Value::as_str)
            {
                if let Ok(id) =
                    crate::canonical_extension::embedded_extension_identity(table, value)
                {
                    out.insert(normalized_native_key(&id));
                }
            }
        }
        _ => {}
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn uuid(&mut self) -> Uuid {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&self.next().to_be_bytes());
        bytes[8..].copy_from_slice(&self.next().to_be_bytes());
        uuid::Builder::from_random_bytes(bytes).into_uuid()
    }
}

/// A string in one of the spellings the closure's collectors recognise, or
/// one they must not (prose, URLs, near misses).
fn spelling(rng: &mut Rng) -> String {
    let tables = [
        "entity",
        "doc",
        "rel",
        "work_item",
        "custom_ext",
        "source_head",
        "media_asset",
    ];
    let table = tables[usize::try_from(rng.below(tables.len() as u64)).unwrap()];
    let id = rng.uuid();
    match rng.below(16) {
        0 => format!("{table}:{id}"),
        1 => format!("{table}:⟨{id}⟩"),
        2 => format!("{table}:u'{id}'"),
        3 => format!("u'{id}'"),
        4 => id.to_string(),
        5 => id.simple().to_string(),
        6 => format!("{table}:abc_{}", rng.below(99)),
        7 => format!("`select`:u'{id}'"),
        8 => format!("{table}:[u'{id}', 'x', {}]", rng.below(9)),
        9 => format!("{table}:{{ k: u'{id}' }}"),
        10 => serde_json::json!({"tb": table, "id": id.to_string()}).to_string(),
        11 => serde_json::json!([format!("{table}:{id}"), rng.below(9)]).to_string(),
        12 => format!("see {id} and {table}:{id} later"),
        13 => format!("https://example.invalid/{table}:{id}"),
        14 => format!("{table}:{}", -i64::try_from(rng.below(99)).unwrap()),
        _ => format!("note: {} at 10:30", rng.below(99)),
    }
}

fn random_value(rng: &mut Rng, depth: u32) -> serde_json::Value {
    match rng.below(if depth > 2 { 3 } else { 6 }) {
        0 | 1 => serde_json::Value::String(spelling(rng)),
        2 => serde_json::json!(rng.below(1000)),
        3 => serde_json::Value::Array(
            (0..rng.below(4))
                .map(|_| random_value(rng, depth + 1))
                .collect(),
        ),
        4 => {
            let mut map = serde_json::Map::new();
            for _ in 0..rng.below(4) {
                map.insert(spelling(rng), random_value(rng, depth + 1));
            }
            serde_json::Value::Object(map)
        }
        _ => {
            let table = ["custom_ext", "entity", "doc"][usize::try_from(rng.below(3)).unwrap()];
            let id = match rng.below(3) {
                0 => serde_json::json!(rng.uuid().to_string()),
                1 => serde_json::json!(rng.below(99)),
                _ => serde_json::json!({"id": rng.uuid().to_string()}),
            };
            serde_json::json!({"tb": table, "id": id})
        }
    }
}

/// The index condition the indexed closure relies on: whatever the scan
/// closure's predicate can match in a row, the row's targets contain.
fn assert_targets_cover(
    value: &serde_json::Value,
    journal: &crate::erasure_journal::ErasureJournal,
) {
    let mut native = BTreeMap::new();
    native.insert(
        "id".to_owned(),
        Value::Thing(Thing::from((
            "entity",
            surrealdb::sql::Id::String(Uuid::new_v4().to_string()),
        ))),
    );
    native.insert("space_id".to_owned(), Value::from(SPACE));
    native.insert(
        "payload".to_owned(),
        crate::surreal::json_to_surreal(value.clone()).unwrap(),
    );
    let native = Value::Object(native.into());
    let row = native_inventory_row("entity", native.clone()).unwrap();
    let key = journal.reference_key_bytes();
    let result = surrealdb::recall_reference_targets(
        journal.identity(),
        SPACE,
        key,
        &typed_tables(),
        &native,
    )
    .unwrap();
    assert!(result.complete, "{value}");
    let targets = result.targets.into_iter().collect::<BTreeSet<_>>();
    let mut ids = BTreeSet::new();
    collect_reference_ids(&row.value, &mut ids);
    for id in &ids {
        let target =
            surrealdb::recall_reference_uuid_target(journal.identity(), SPACE, key, id).unwrap();
        assert!(targets.contains(&target), "uuid {id} of {value}");
        assert!(row.contains(&BTreeSet::from([*id])));
    }
    let mut candidates = BTreeSet::new();
    strings(&row.value, &mut candidates);
    // Removed keys are record keys (`table:..` or escaped tables): reference
    // keys and extension effect keys are normalized native displays.
    let possible = candidates
        .into_iter()
        .filter(|key| may_be_record_reference(key))
        .collect::<PossibleKeys>();
    let mut keys = BTreeSet::new();
    collect_reference_keys(&row.value, &possible, &mut keys);
    for found in &keys {
        let target =
            surrealdb::recall_reference_key_target(journal.identity(), SPACE, key, found).unwrap();
        assert!(targets.contains(&target), "key {found} of {value}");
    }
    let tokens = RowReferenceMemo::native_tokens(&row, journal, SPACE)
        .unwrap()
        .unwrap_or_default();
    assert!(tokens.is_subset(&targets), "tokens of {value}");
}

#[test]
fn targets_cover_every_reference_the_closure_can_match() {
    let (_directory, journal) = test_journal();
    let entity = RecordId::new_v4(TableName::Entity);
    let bare = Uuid::new_v4();
    let fixtures = [
        serde_json::json!({"subject": entity.to_string()}),
        serde_json::json!({"legacy": bare.to_string()}),
        serde_json::json!({"legacy": format!("u'{bare}'")}),
        serde_json::json!({"key": format!("work_item:[u'{bare}', 'x']")}),
        serde_json::json!({"payload": serde_json::json!({"doc": entity.to_string()}).to_string()}),
        serde_json::json!({"tb": "custom_ext", "id": bare.to_string()}),
        serde_json::json!({"key": "source_head:abc", "nested": ["source_receipt:def"]}),
        serde_json::json!([{"source_commit_receipt:xyz": 1}]),
        serde_json::json!({"escaped": format!("`select`:u'{bare}'"), "record": format!("entity:⟨{}⟩", entity.id())}),
        serde_json::json!({"tb": "custom_ext", "id": 42}),
        serde_json::json!({"table": "custom_ext", "id": {"id": "k1"}}),
    ];
    for value in &fixtures {
        assert_targets_cover(value, &journal);
    }
    let mut rng = Rng(0x7A26_E7C0_5EED_0001);
    for _ in 0..2000 {
        assert_targets_cover(&random_value(&mut rng, 0), &journal);
    }
}

#[test]
fn targets_are_store_bound_and_separate_from_identity_tokens() {
    let (_directory, journal) = test_journal();
    let (_other_directory, other) = test_journal();
    let id = Uuid::new_v4();
    let key = journal.reference_key_bytes();
    let uuid_target =
        surrealdb::recall_reference_uuid_target(journal.identity(), SPACE, key, &id).unwrap();
    assert_ne!(
        uuid_target,
        surrealdb::recall_reference_uuid_target(
            other.identity(),
            SPACE,
            other.reference_key_bytes(),
            &id
        )
        .unwrap()
    );
    assert_ne!(
        uuid_target,
        surrealdb::recall_reference_uuid_target(journal.identity(), "other-space", key, &id)
            .unwrap()
    );
    let thing = Thing::from(("entity", surrealdb::sql::Id::String(id.to_string())));
    let token =
        crate::reference_fence::reference_identity_token(journal.identity(), SPACE, key, &thing)
            .unwrap();
    let key_target = surrealdb::recall_reference_key_target(
        journal.identity(),
        SPACE,
        key,
        &format!("entity:{id}"),
    )
    .unwrap();
    assert!(token != uuid_target && token != key_target && uuid_target != key_target);
}

/// Seed an entity derived from `source` in `space`; returns its record id.
async fn derived_entity(
    client: &StorageClient,
    space: &str,
    source: &RecordId,
    name: &str,
) -> RecordId {
    let mut derived = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            space.into(),
            "test".into(),
        ),
        EntityType::new("project"),
        name.into(),
    );
    derived.base.provenance.sources.push(source.clone());
    EntityRepository::new(client.clone())
        .create(derived.clone())
        .await
        .unwrap();
    derived.base.id
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn indexed_closure_equals_scan_and_ignores_rows_already_deleted() {
    let _mode = with_mode(ClosureMode::Indexed);
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "indexed-eq"))
        .await
        .unwrap();
    let kept = derived_entity(&client, "erase-a", &accepted.source_id, "derived kept").await;
    let gone = derived_entity(&client, "erase-a", &accepted.source_id, "derived gone").await;
    crate::reference_targets::tests::current(&client).await;
    // An ordinary delete leaves its target row; the closure must read the row
    // itself and find nothing, never select a ghost.
    client
        .query_checked(&format!(
            "DELETE {};",
            crate::surreal::thing_from_record_id(&gone)
        ))
        .await
        .unwrap();
    let scan = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &accepted.source_id,
        false,
        false,
        None,
    ))
    .await
    .unwrap();
    let indexed = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &accepted.source_id,
        false,
        false,
        Some(&mut IndexedInventory::default()),
    ))
    .await
    .unwrap();
    assert_eq!(plan_shape(&scan), plan_shape(&indexed));
    assert!(indexed.removed.contains(&kept.id()));
    assert!(!indexed.removed.contains(&gone.id()));
}

/// Condition (3): physical erasure deletes the purged rows' target rows and
/// every stale target row naming an erased identity, in the purge itself.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn physical_erasure_purges_reference_targets() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "purge-targets"))
        .await
        .unwrap();
    let derived = derived_entity(&client, "erase-a", &accepted.source_id, "ERASE-ME").await;
    let deleted_earlier =
        derived_entity(&client, "erase-a", &accepted.source_id, "deleted earlier").await;
    crate::reference_targets::tests::current(&client).await;
    client
        .query_checked(&format!(
            "DELETE {};",
            crate::surreal::thing_from_record_id(&deleted_earlier)
        ))
        .await
        .unwrap();
    let rows_naming = |id: &RecordId| {
        let client = client.clone();
        let link = crate::surreal::thing_from_record_id(id);
        async move {
            let mut response = client
                .query_bind_checked(
                    "SELECT VALUE id FROM erasure_reference_targets WHERE row = $link",
                    crate::bindings! { "link" => link },
                )
                .await
                .unwrap();
            let ids: Vec<serde_json::Value> = match response
                .take::<surrealdb::Value>(0)
                .unwrap()
                .into_inner()
                .into_json()
            {
                serde_json::Value::Array(rows) => rows,
                other => vec![other],
            };
            ids.len()
        }
    };
    assert_eq!(rows_naming(&derived).await, 1);
    assert_eq!(
        rows_naming(&deleted_earlier).await,
        1,
        "lazily kept after delete"
    );
    let journal = client.erasure_journal().unwrap();
    let source_target = surrealdb::recall_reference_uuid_target(
        journal.identity(),
        "erase-a",
        journal.reference_key_bytes(),
        &accepted.source_id.id(),
    )
    .unwrap();
    let naming_source = || {
        let client = client.clone();
        let target = source_target.clone();
        async move {
            let mut response = client
                .query_bind_checked(
                    "SELECT VALUE <string>row FROM erasure_reference_targets WHERE targets CONTAINSANY [$target]",
                    crate::bindings! { "target" => target },
                )
                .await
                .unwrap();
            let rows: Vec<String> = response.take(0).unwrap();
            rows
        }
    };
    let before = naming_source().await;
    assert!(
        before.len() >= 2,
        "derived and deleted rows name the source: {before:?}"
    );
    let erase_started = chrono::Utc::now();
    let request = mutation(&repository, &accepted, "erase-targets").await;
    let receipt = repository.erase_live(request).await.expect("erase");
    assert_eq!(receipt.state, OperationState::Erased);
    assert_eq!(rows_naming(&derived).await, 0);
    if rows_naming(&deleted_earlier).await != 0 {
        let mut response = client
            .query_bind_checked(
                "RETURN { stale: (SELECT written_at, complete, space_id FROM erasure_reference_targets WHERE row = $link), payload_exists: record::exists($link), now: time::now() };",
                crate::bindings! { "link" => crate::surreal::thing_from_record_id(&deleted_earlier) },
            )
            .await
            .unwrap();
        let detail = response
            .take::<surrealdb::Value>(0)
            .unwrap()
            .into_inner()
            .into_json();
        panic!(
            "stale target row survived erasure: {detail} (started before erase at {erase_started})"
        );
    }
    assert_eq!(rows_naming(&accepted.source_id).await, 0);
    let source_target = surrealdb::recall_reference_uuid_target(
        journal.identity(),
        "erase-a",
        journal.reference_key_bytes(),
        &accepted.source_id.id(),
    )
    .unwrap();
    // Live rows may still name the erased source by design (the retained
    // erased-completion event); no row whose payload is gone may remain.
    let mut response = client
        .query_bind_checked(
            "SELECT VALUE row FROM erasure_reference_targets WHERE targets CONTAINSANY [$target] AND !record::exists(row)",
            crate::bindings! { "target" => source_target.clone() },
        )
        .await
        .unwrap();
    let remaining: Vec<serde_json::Value> = match response
        .take::<surrealdb::Value>(0)
        .unwrap()
        .into_inner()
        .into_json()
    {
        serde_json::Value::Array(rows) => rows,
        other => vec![other],
    };
    assert!(remaining.is_empty(), "{remaining:?}");
    // The only live row still naming the erased source is the retained
    // erased-completion event, whose identity derives from the operation.
    let mut response = client
        .query_bind_checked(
            "SELECT VALUE <string>row FROM erasure_reference_targets WHERE targets CONTAINS $target",
            crate::bindings! { "target" => source_target.clone() },
        )
        .await
        .unwrap();
    let live: Vec<String> = response.take(0).unwrap();
    assert_eq!(live.len(), 1, "{live:?}");
    assert!(live[0].starts_with("system_event:"), "{live:?}");
    let mut response = client
        .query_bind_checked(
            "SELECT VALUE event_type FROM ONLY type::record($row)",
            crate::bindings! { "row" => live[0].clone() },
        )
        .await
        .unwrap();
    let event_type: Option<String> = response.take(0).unwrap();
    assert_eq!(event_type.as_deref(), Some("source.erased"));
}

/// Condition (4), unit level: the lifecycle scenarios run in shadow mode on
/// SurrealDB; every non-physical plan is computed by both closures and must
/// match, and no indexed run may fail.
macro_rules! shadow_scenario {
    ($name:ident, $scenario:path, $min_comparisons:expr) => {
        #[tokio::test]
        async fn $name() {
            let _mode = with_mode(ClosureMode::Shadow);
            let _ = super::shadow_tally::take();
            $scenario(false).await;
            let (comparisons, mismatches, failures) = super::shadow_tally::take();
            assert_eq!(mismatches, 0, "shadow mismatches");
            assert_eq!(failures, 0, "shadow indexed failures");
            assert!(
                ($min_comparisons..).contains(&comparisons),
                "only {comparisons} shadow comparisons"
            );
        }
    };
}

// The scenarios below with a 0 minimum make no non-physical plan (physical
// erasure only, which always scans): they run with the index installed to
// prove its events and the purge coexist with every erasure path; the
// comparison scenarios above and the asset tests carry the equivalence.
shadow_scenario!(
    shadow_retraction_restore,
    super::retraction_is_reversible_and_keeps_payload,
    1
);
shadow_scenario!(
    shadow_shared_support_scrub,
    super::shared_support_scrub_keeps_baseline,
    0
);
shadow_scenario!(
    shadow_replacement_reuse,
    super::replacement_plan_reuse_is_single_use_and_epoch_bound,
    1
);
shadow_scenario!(
    shadow_replacement_prefix,
    super::replacement_prefix_retires_support_without_publishing,
    1
);
shadow_scenario!(
    shadow_vector_rows,
    super::non_physical_lifecycle_keeps_vector_rows_identical,
    1
);
shadow_scenario!(
    shadow_retraction_observations,
    super::retraction_checks_all_original_document_observations,
    1
);
shadow_scenario!(
    shadow_retraction_aba,
    super::retraction_preserves_original_aba_acceptance_and_guards_prior_operation,
    1
);
shadow_scenario!(
    shadow_full_erasure,
    super::erasure_closure_and_fresh_incarnation,
    0
);
shadow_scenario!(
    shadow_decision_input,
    super::erasing_decision_input_restores_independent_baseline,
    0
);
shadow_scenario!(
    shadow_managed_files,
    super::source_scoped_managed_files_and_vectors_are_physically_removed,
    0
);
shadow_scenario!(
    shadow_inverse_output,
    super::inverse_deleted_output_seeds_erasure_closure,
    0
);
shadow_scenario!(
    shadow_extension_decision,
    super::erase_reverses_declared_extension_decision,
    0
);
shadow_scenario!(
    shadow_nonuuid_extension,
    super::nonuuid_extension_references_join_physical_closure,
    0
);
shadow_scenario!(
    shadow_typed_extension,
    super::native_typed_extension_closure_preserves_independent_identity,
    0
);
shadow_scenario!(
    shadow_archived_work,
    super::erasure_removes_archived_work_and_staged_artifacts,
    0
);

/// A managed asset shared by an unrelated source: its owner must be loaded
/// before the retracted source's row is selected, so the asset stays and the
/// other source is never selected (the scan closure's decision).
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn shared_managed_asset_owner_is_never_selected() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let asset = RecordId::new_v4(TableName::MediaAsset);
    let mut retracted = request("erase-a", "asset-retracted");
    retracted.source.metadata["_manual_doc"]["attachment"] =
        serde_json::json!({"asset_id": asset.to_string()});
    let mut other = request("erase-a", "asset-other");
    other.source.metadata["_manual_doc"]["attachment"] =
        serde_json::json!({"asset_id": asset.to_string()});
    let retracted = repository.accept(retracted).await.unwrap();
    let other = repository.accept(other).await.unwrap();
    // A row derived from the retracted source names the asset too.
    let mut derived = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "derived with attachment".into(),
    );
    derived
        .base
        .provenance
        .sources
        .push(retracted.source_id.clone());
    derived.summary = Some(serde_json::json!({"asset_id": asset.to_string()}).to_string());
    EntityRepository::new(client.clone())
        .create(derived)
        .await
        .unwrap();
    crate::reference_targets::tests::current(&client).await;
    let scan = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &retracted.source_id,
        false,
        false,
        None,
    ))
    .await
    .unwrap();
    let indexed = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &retracted.source_id,
        false,
        false,
        Some(&mut IndexedInventory::default()),
    ))
    .await
    .unwrap();
    assert_eq!(plan_shape(&scan), plan_shape(&indexed));
    assert!(!indexed.removed.contains(&other.source_id.id()));
    assert!(!indexed.media_assets.contains(&asset));
    let _ = super::shadow_tally::take();
    repository
        .retract(super::mutation(&repository, &retracted, "asset-retract").await)
        .await
        .unwrap();
    let (comparisons, mismatches, failures) = super::shadow_tally::take();
    assert!(comparisons >= 1);
    assert_eq!((mismatches, failures), (0, 0));
}

/// The over-selection path itself: an unrelated entity that names the asset
/// is its owner; retracting the source whose derived row names the asset must
/// keep the asset and never select that entity.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn shared_managed_asset_entity_owner_is_never_selected() {
    let _mode = with_mode(ClosureMode::Shadow);
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let asset = RecordId::new_v4(TableName::MediaAsset);
    let retracted = repository
        .accept(request("erase-a", "asset-entity-retracted"))
        .await
        .unwrap();
    let attachment = serde_json::json!({"asset_id": asset.to_string()}).to_string();
    let mut derived = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "derived with attachment".into(),
    );
    derived
        .base
        .provenance
        .sources
        .push(retracted.source_id.clone());
    derived.summary = Some(attachment.clone());
    let mut owner = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "test".into(),
        ),
        EntityType::new("project"),
        "independent owner".into(),
    );
    owner.summary = Some(attachment);
    EntityRepository::new(client.clone())
        .create(derived.clone())
        .await
        .unwrap();
    EntityRepository::new(client.clone())
        .create(owner.clone())
        .await
        .unwrap();
    crate::reference_targets::tests::current(&client).await;
    let scan = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &retracted.source_id,
        false,
        false,
        None,
    ))
    .await
    .unwrap();
    let indexed = Box::pin(repository.prepare_lifecycle_plan_rows(
        "erase-a",
        &retracted.source_id,
        false,
        false,
        Some(&mut IndexedInventory::default()),
    ))
    .await
    .unwrap();
    assert_eq!(plan_shape(&scan), plan_shape(&indexed));
    assert!(indexed.removed.contains(&derived.base.id.id()));
    assert!(!indexed.removed.contains(&owner.base.id.id()));
    assert!(!indexed.media_assets.contains(&asset));
}

/// Scan mode: the purge's index cleanup runs in every native purge but
/// deletes and defines nothing when no index exists.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn scan_mode_erasure_never_creates_the_index() {
    let _mode = with_mode(ClosureMode::Scan);
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", "scan-purge"))
        .await
        .unwrap();
    derived_entity(&client, "erase-a", &accepted.source_id, "ERASE-ME").await;
    let receipt = repository
        .erase_live(super::mutation(&repository, &accepted, "scan-purge").await)
        .await
        .expect("erase");
    assert_eq!(receipt.state, OperationState::Erased);
    let tables = client.list_tables().await.unwrap();
    assert!(!tables
        .iter()
        .any(|table| table == "erasure_reference_targets"
            || table == "erasure_reference_targets_state"));
}

/// The embedded backend has no reverse index: every mode is the scan closure.
#[tokio::test]
async fn embedded_backend_always_scans() {
    let _mode = with_mode(ClosureMode::Indexed);
    let _ = super::shadow_tally::take();
    super::retraction_is_reversible_and_keeps_payload(true).await;
    assert_eq!(super::shadow_tally::take(), (0, 0, 0));
    let client = super::client(true).await;
    assert!(crate::reference_targets::ready(&client)
        .await
        .unwrap()
        .is_none());
}

/// Every key a closure can remove has the record-key shape the targets index.
#[test]
fn removable_keys_are_record_key_spellings() {
    let mut rng = Rng(0x0BAD_5EED_0002);
    for _ in 0..500 {
        let table =
            ["entity", "custom_ext", "doc", "work_item"][usize::try_from(rng.below(4)).unwrap()];
        let ids = [
            surrealdb::sql::Id::String(rng.uuid().to_string()),
            surrealdb::sql::Id::Number(i64::try_from(rng.below(1000)).unwrap()),
            surrealdb::sql::Id::String(format!("odd key {}", rng.below(9))),
            surrealdb::sql::Id::Uuid(rng.uuid().into()),
        ];
        for id in ids {
            let key = normalized_native_key(&Thing::from((table, id)));
            assert!(may_be_record_reference(&key), "{key}");
        }
    }
}

/// The purge drops the reverse-index rows of every row it deletes, not only
/// plan deletes: support and invalidation deletes, inverses and extension
/// effects without a postimage. Surviving inverse and extension rows keep
/// theirs (a re-related edge's fresh target row must stay).
#[test]
fn purged_ids_cover_every_physical_delete() {
    use crate::canonical_commit::{CanonicalEffect, CanonicalRecord};
    use crate::canonical_extension::CanonicalExtensionEffect;
    use elephant_types::records::{entity::EntityType, Entity};
    let row = |table: &str, key: &str| InventoryRow {
        table: table.into(),
        key: key.into(),
        native_id: Some(Thing::from((table, key))),
        record_id: None,
        value: serde_json::Value::Null,
        native_value: None,
    };
    let entity = |name: &str| {
        CanonicalRecord::Entity(Box::new(Entity::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Entity),
                SPACE.into(),
                "test".into(),
            ),
            EntityType::new("project"),
            name.into(),
        )))
    };
    let (gone, kept) = (entity("gone"), entity("kept"));
    let extension = |key: &str, after: Option<Value>| CanonicalExtensionEffect {
        id: Thing::from(("custom_ext", key)),
        before: Some(Value::None),
        after,
    };
    let plan = LifecyclePlan {
        deletes: vec![row("doc", "plan")],
        support_deletes: vec![row("source_effect_support", "support")],
        invalidation_deletes: vec![row("work_item", "invalid")],
        inverse_effects: vec![
            CanonicalEffect {
                before: Some(gone.clone()),
                after: None,
            },
            CanonicalEffect {
                before: Some(kept.clone()),
                after: Some(kept),
            },
        ],
        extension_effects: vec![
            extension("dropped", None),
            extension("rewritten", Some(Value::None)),
        ],
        ..LifecyclePlan::default()
    };
    let purged = purged_native_ids(&plan)
        .iter()
        .map(ToString::to_string)
        .collect::<BTreeSet<_>>();
    let expected = [
        Thing::from(("doc", "plan")),
        Thing::from(("source_effect_support", "support")),
        Thing::from(("work_item", "invalid")),
        crate::surreal::thing_from_record_id(&gone.base().id),
        Thing::from(("custom_ext", "dropped")),
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<BTreeSet<_>>();
    assert_eq!(purged, expected);
}

/// Seed a source with derived rows and a current index; returns the source.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn bounded_source(client: &StorageClient, external: &str) -> RecordId {
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = repository
        .accept(request("erase-a", external))
        .await
        .unwrap();
    for index in 0..6 {
        derived_entity(
            client,
            "erase-a",
            &accepted.source_id,
            &format!("{external} {index}"),
        )
        .await;
    }
    crate::reference_targets::tests::current(client).await;
    accepted.source_id
}

/// Under the target bound the indexed closure plans; over it indexed mode
/// gives way to the scan at once with an equal plan, counted and logged, and
/// shadow mode records a fallback, not an indexed failure.
#[expect(
    clippy::panic,
    reason = "An indexed plan over the bound is an explicit failure of this regression oracle."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
pub(super) async fn target_bound_falls_back_to_scan(client: StorageClient) {
    let repository = SourcePublicationRepository::new(client.clone());
    let source = {
        let _mode = with_mode(ClosureMode::Indexed);
        bounded_source(&client, "bounded").await
    };
    let scan =
        Box::pin(repository.prepare_lifecycle_plan_rows("erase-a", &source, false, false, None))
            .await
            .unwrap();
    let _ = super::shadow_tally::take_fallbacks();
    let _ = super::shadow_tally::take();
    {
        let _mode = with_mode(ClosureMode::Indexed);
        MAX_INDEXED_TARGETS_OVERRIDE.with(|max| max.set(Some(1_000)));
        let under = repository
            .indexed_plan_attempt("erase-a", &source, &mut IndexedInventory::default())
            .await
            .unwrap()
            .expect("indexed plan under the bound");
        assert_eq!(plan_shape(&under), plan_shape(&scan));
        assert_eq!(super::shadow_tally::take_fallbacks(), 0);
        MAX_INDEXED_TARGETS_OVERRIDE.with(|max| max.set(Some(2)));
        match repository
            .indexed_plan_attempt("erase-a", &source, &mut IndexedInventory::default())
            .await
        {
            Err(refused) => {
                assert!(indexed_too_large(&refused).is_some_and(|targets| targets > 2));
            }
            Ok(_) => panic!("an indexed closure over the bound must give way"),
        }
        let planned = repository
            .prepare_lifecycle_plan("erase-a", &source, false)
            .await
            .unwrap();
        assert_eq!(plan_shape(&planned), plan_shape(&scan));
        assert_eq!(super::shadow_tally::take_fallbacks(), 1);
    }
    {
        let _mode = with_mode(ClosureMode::Shadow);
        let planned = repository
            .prepare_lifecycle_plan("erase-a", &source, false)
            .await
            .unwrap();
        assert_eq!(plan_shape(&planned), plan_shape(&scan));
        assert_eq!(super::shadow_tally::take_fallbacks(), 1);
        assert_eq!(super::shadow_tally::take(), (0, 0, 0));
    }
    MAX_INDEXED_TARGETS_OVERRIDE.with(|max| max.set(None));
}

#[tokio::test]
async fn target_bound_falls_back_to_scan_mem() {
    Box::pin(target_bound_falls_back_to_scan(client(false).await)).await;
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn indexed_reference_churn_yields_after_three_plans_instead_of_scanning() {
    let _mode = with_mode(ClosureMode::Indexed);
    let client = client(false).await;
    let repo = SourcePublicationRepository::new(client.clone());
    let source = repo
        .accept(request("erase-a", "churn"))
        .await
        .unwrap()
        .source_id;
    crate::reference_targets::tests::current(&client).await;
    let epoch = CanonicalRepository::new(client)
        .epoch("erase-a")
        .await
        .unwrap();
    MOVE_REFERENCE.scope(std::cell::Cell::new(0), async {
        let result = repo.indexed_or_scan("erase-a", &source, &epoch).await;
        assert!(matches!(result, Err(crate::StorageError::Conflict(code)) if code == "canonical_inputs_changed"));
        assert_eq!(MOVE_REFERENCE.with(std::cell::Cell::get), 3);
    }).await;
    // A fresh attempt can publish against the quiet snapshot.
    repo.indexed_or_scan("erase-a", &source, &epoch)
        .await
        .unwrap();
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn indexed_retry_reuses_original_supports_only_at_the_captured_epoch() {
    let _mode = with_mode(ClosureMode::Indexed);
    let client = client(false).await;
    let repo = SourcePublicationRepository::new(client.clone());
    let first = repo
        .accept(request("erase-a", "snapshot-first"))
        .await
        .unwrap();
    let second = repo
        .accept(request("erase-a", "snapshot-second"))
        .await
        .unwrap();
    seed_two_source_audit_support(&client, &first.source_id, &second.source_id).await;
    crate::reference_targets::tests::current(&client).await;
    let mut inventory = IndexedInventory::default();
    let source = &second.source_id;
    let initial = repo
        .indexed_plan_attempt("erase-a", source, &mut inventory)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.original_supports.len(), 2);
    let retry = repo
        .indexed_plan_attempt("erase-a", source, &mut inventory)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inventory.reused, 1);
    assert_eq!(plan_shape(&initial), plan_shape(&retry));
    assert_eq!(retry.original_supports, initial.original_supports);

    // An index bound would normally give way to the full scan. Once stale,
    // the attempt must surface the epoch conflict without taking that path.
    repo.accept(request("erase-a", "snapshot-mover"))
        .await
        .unwrap();
    crate::reference_targets::tests::current(&client).await;
    let next = repo
        .indexed_plan_attempt("erase-a", source, &mut inventory)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(initial.observed_epoch, next.observed_epoch);
    assert_eq!(inventory.reused, 1);
    MAX_INDEXED_TARGETS_OVERRIDE.with(|max| max.set(Some(1)));
    super::shadow_tally::take_fallbacks();
    let stale = repo
        .indexed_or_scan("erase-a", source, &initial.observed_epoch)
        .await;
    MAX_INDEXED_TARGETS_OVERRIDE.with(|max| max.set(None));
    assert!(
        matches!(stale,Err(crate::StorageError::Conflict(code)) if code == "canonical_epoch_changed")
    );
    assert_eq!(super::shadow_tally::take_fallbacks(), 0);
}
