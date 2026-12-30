//! Exercise the real merge transaction against the native source-pair format.
#![allow(
    clippy::significant_drop_tightening,
    reason = "The native fixture and repository handles live through the transaction and its rollback oracles."
)]
use super::*;
use crate::historical_source_pair::{
    self as pair, Lineage, NativeBinding, SourceState, SourceVersion,
};
use surrealdb::sql::{Thing, Value};

// Install only the carrier schema, with the same reference event as a transfer.
// The application fixture is already populated before we attach a late binding.
async fn install_carrier(storage: &StorageClient) {
    storage
        .query_checked(&format!(
            "DEFINE TABLE {} SCHEMALESS; {}",
            pair::TABLE,
            crate::reference_fence::native_reference_event(pair::TABLE)
        ))
        .await
        .unwrap();
}

async fn bind_native(storage: &StorageClient, logical: RecordId, native: Thing) -> SourceVersion {
    let mut response = storage
        .query_bind_checked(
            "SELECT * FROM ONLY $id;",
            crate::bindings! { "id" => native.clone() },
        )
        .await
        .unwrap();
    let raw: surrealdb::Value = response.take(0).unwrap();
    let lexical = serde_json::json!({"id":logical.to_string(),"space_id":"original","note":"retained exact evidence"}).to_string();
    let version = SourceVersion {
        format: 1,
        lineage: Lineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
            source_space_id: "original".into(),
            target_space_id: "home".into(),
            logical_id: logical,
        },
        changed_at_snapshot_sha256: "a".repeat(64),
        projection_version: "typed-source-pair/v1".into(),
        state: SourceState::Present,
        lexical_sha256: Some(crate::digest::sha256_hex(lexical.as_bytes())),
        lexical: Some(lexical),
        runtime_fingerprint: Some("c".repeat(64)),
        native: vec![NativeBinding {
            identity: native.to_string(),
            fingerprint: pair::native_row_fingerprint(&raw.into_inner()),
        }],
        predecessor: None,
    };
    storage.query_bind_checked(
        "BEGIN TRANSACTION; CREATE $version_id CONTENT $version; CREATE $head_id CONTENT $head; COMMIT TRANSACTION;",
        crate::bindings! { "version_id" => version.version_id().unwrap(), "version" => version.native_version().unwrap(),
            "head_id" => version.lineage.head_id().unwrap(), "head" => version.native_head().unwrap() },
    ).await.unwrap();
    version
}

async fn verify_reads(storage: &StorageClient, version: &SourceVersion) {
    let key = version.version_key().unwrap();
    for read in [
        pair::read_current_source(storage, &version.lineage)
            .await
            .unwrap(),
        pair::read_historical_source(storage, &version.lineage, &key)
            .await
            .unwrap(),
    ] {
        assert_eq!(read.version_key, key);
        assert_eq!(read.lexical, version.lexical);
    }
}

fn joined_request(plan: CanonicalPlan) -> CanonicalCommit {
    CanonicalCommit {
        space_id: "home".into(),
        commit_id: "whole-sweep".into(),
        input_fingerprint: "synthetic".into(),
        replay_output: None,
        publication: None,
        finalization: None,
        maintenance: Some(CanonicalMaintenanceContext {
            origin: CanonicalMaintenanceOrigin::Derived,
            attempt: None,
            sources: vec![],
        }),
        plan,
    }
}

#[tokio::test]
async fn unrelated_merge_preserves_imported_current_and_historical_bytes() {
    let storage = client(false).await;
    let (a, b, _) = fixtures(&storage).await;
    let repo = EntityRepository::new(storage.clone());
    let other = repo.create(entity("independent")).await.unwrap();
    install_carrier(&storage).await;
    let pair = bind_native(
        &storage,
        other.base.id.clone(),
        crate::surreal::thing_from_record_id(&other.base.id),
    )
    .await;
    let mut merge = EntityMergeRepository::new(storage.clone())
        .prepare_merge(
            "home",
            &a.base.id,
            &b.base.id,
            MergeSelection::KeepA,
            "reviewer",
        )
        .await
        .unwrap();
    merge.attach_extensions(vec![]).await.unwrap();
    merge.commit().await.unwrap();
    verify_reads(&storage, &pair).await;
}

async fn create_extension(storage: &StorageClient, extension: &Thing) -> Value {
    let extension_before = serde_json::json!({"id":"case_review:owner","space_id":"home",
        "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},"subjects":[],"subjects_state":"complete"});
    let mut extension_before = crate::surreal::json_to_surreal(extension_before).unwrap();
    let Value::Object(object) = &mut extension_before else {
        unreachable!()
    };
    object.insert("id".into(), Value::Thing(extension.clone()));
    storage
        .query_bind_checked(
            "CREATE $id CONTENT $row;",
            crate::bindings! {"id"=>extension.clone(),"row"=>extension_before.clone()},
        )
        .await
        .unwrap();
    extension_before
}

#[tokio::test]
async fn late_import_binding_rolls_back_explicit_and_joined_merge() {
    for joined in [false, true] {
        for target in ["survivor", "redirect", "indirect_relation", "extension"] {
            let storage = client(false).await;
            let (a, b, rel) = fixtures(&storage).await;
            let canonical = CanonicalRepository::new(storage.clone());
            let extension = Thing::from(("case_review", "owner"));
            let extension_before = create_extension(&storage, &extension).await;
            let epoch = canonical.epoch("home").await.unwrap();
            let original = CanonicalPlan {
                observed_epoch: epoch.clone(),
                ..Default::default()
            };
            let mut prepared = EntityMergeRepository::new(storage.clone())
                .prepare_merge_group_on_plan(
                    "home",
                    &a.base.id,
                    std::slice::from_ref(&b.base.id),
                    MergeSelection::KeepA,
                    "reviewer",
                    joined.then_some(&original),
                )
                .await
                .unwrap();
            let mut after = extension_before.clone();
            let Value::Object(object) = &mut after else {
                unreachable!()
            };
            object.insert(
                "owner".into(),
                Value::Thing(crate::surreal::thing_from_record_id(&a.base.id)),
            );
            prepared
                .attach_extensions(vec![CanonicalExtensionEffect {
                    id: extension.clone(),
                    before: Some(extension_before.clone()),
                    after: Some(after),
                }])
                .await
                .unwrap();
            install_carrier(&storage).await;
            let bound = match target {
                "survivor" => crate::surreal::thing_from_record_id(&a.base.id),
                "redirect" => crate::surreal::thing_from_record_id(&b.base.id),
                "indirect_relation" => crate::surreal::thing_from_record_id(&rel.base.id),
                _ => extension.clone(),
            };
            let logical = if target == "survivor" {
                a.base.id.clone()
            } else {
                RecordId::new_v4(TableName::Entity)
            };
            let pair = bind_native(&storage, logical, bound).await;
            let commit_id = if joined {
                "whole-sweep".to_owned()
            } else {
                prepared.request.commit_id.clone()
            };
            let error = if joined {
                canonical
                    .commit(joined_request(prepared.into_prepared_plan().unwrap()))
                    .await
                    .unwrap_err()
            } else {
                prepared.commit().await.unwrap_err()
            };
            assert!(
                matches!(error,StorageError::Conflict(ref code) if code=="historical_source_pair_bound_row"),
                "{target} joined={joined}: {error}"
            );
            verify_reads(&storage, &pair).await;
            assert_eq!(canonical.epoch("home").await.unwrap(), epoch);
            assert!(canonical
                .receipt("home", &commit_id)
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                EntityRepository::new(storage.clone())
                    .get("home", &b.base.id)
                    .await
                    .unwrap()
                    .unwrap(),
                b
            );
            assert_eq!(
                RelRepository::new(storage.clone())
                    .get("home", &rel.base.id)
                    .await
                    .unwrap()
                    .unwrap(),
                rel
            );
            assert_eq!(
                crate::canonical_extension::load_extension_record(&storage, "home", &extension)
                    .await
                    .unwrap(),
                Some(extension_before)
            );
        }
    }
}

#[tokio::test]
async fn incomplete_import_membership_fails_closed_on_an_unrelated_merge() {
    let storage = client(false).await;
    let (a, b, _) = fixtures(&storage).await;
    let repo = EntityRepository::new(storage.clone());
    let other = repo.create(entity("independent")).await.unwrap();
    install_carrier(&storage).await;
    let pair = bind_native(
        &storage,
        other.base.id.clone(),
        crate::surreal::thing_from_record_id(&other.base.id),
    )
    .await;
    storage
        .query_bind_checked(
            "UPDATE $id SET native_records=[];",
            crate::bindings! {"id"=>pair.version_id().unwrap()},
        )
        .await
        .unwrap();
    let merge = EntityMergeRepository::new(storage.clone())
        .prepare_merge(
            "home",
            &a.base.id,
            &b.base.id,
            MergeSelection::KeepA,
            "reviewer",
        )
        .await
        .unwrap();
    assert!(matches!(
        merge.commit().await,
        Err(StorageError::DataIntegrityError(_))
    ));
    assert_eq!(repo.get("home", &b.base.id).await.unwrap().unwrap(), b);
}

#[tokio::test]
async fn joined_merge_guard_identifies_only_its_writes_and_preserves_receipt_replay() {
    let storage = client(false).await;
    let (a, b, _) = fixtures(&storage).await;
    let canonical = CanonicalRepository::new(storage.clone());
    let mut prior = CanonicalPlan {
        observed_epoch: canonical.epoch("home").await.unwrap(),
        ..Default::default()
    };
    let other = entity("earlier phase");
    prior
        .push(None, Some(CanonicalRecord::Entity(Box::new(other.clone()))))
        .unwrap();
    let prepared = EntityMergeRepository::new(storage.clone())
        .prepare_merge_group_on_plan(
            "home",
            &a.base.id,
            std::slice::from_ref(&b.base.id),
            MergeSelection::KeepA,
            "reviewer",
            Some(&prior),
        )
        .await
        .unwrap();
    let plan = prepared.into_prepared_plan().unwrap();
    assert!(!plan
        .merge_unbound_v1
        .contains(&crate::surreal::thing_from_record_id(&other.base.id).to_string()));
    for row in plan
        .effects
        .iter()
        .filter_map(|effect| effect.after.as_ref())
        .filter(|row| row.base().id != other.base.id)
    {
        assert!(plan
            .merge_unbound_v1
            .contains(&crate::surreal::thing_from_record_id(&row.base().id).to_string()));
    }
    assert!(plan
        .merge_unbound_v1
        .contains(&crate::surreal::thing_from_record_id(&plan.outbox[0].base.id).to_string()));
    let request = joined_request(plan);
    let fingerprint = crate::canonical_commit::canonical_plan_fingerprint(&request).unwrap();
    let mut legacy = request.clone();
    legacy.plan.merge_unbound_v1.clear();
    assert_ne!(
        fingerprint,
        crate::canonical_commit::canonical_plan_fingerprint(&legacy).unwrap()
    );
    assert!(
        matches!(canonical.commit(legacy).await,Err(StorageError::Conflict(code)) if code=="identity_merge_requires_repreparation")
    );
    let receipt = canonical.commit(request.clone()).await.unwrap();
    assert_eq!(
        receipt.committed_at,
        canonical.commit(request).await.unwrap().committed_at
    );
    assert!(!storage
        .list_tables()
        .await
        .unwrap()
        .iter()
        .any(|name| name == pair::TABLE));
}

#[tokio::test]
async fn import_guard_reads_later_pages_and_fences_a_change_after_scan() {
    let storage = client(false).await;
    install_carrier(&storage).await;
    let entity = EntityRepository::new(storage.clone())
        .create(entity("independent"))
        .await
        .unwrap();
    let real_id = crate::surreal::thing_from_record_id(&entity.base.id);
    // All versions are genuine. Sort their head ids so the chosen logical
    // identity is on the second physical page independent of UUID generation.
    let mut versions = Vec::new();
    for _ in 0..18 {
        let version = bind_native(
            &storage,
            RecordId::new_v4(TableName::Entity),
            real_id.clone(),
        )
        .await;
        versions.push((version.lineage.head_id().unwrap(), version));
    }
    versions.sort_by(|left, right| left.0.cmp(&right.0));
    let last = &versions.last().unwrap().1;
    let ids = std::collections::BTreeSet::from([crate::surreal::thing_from_record_id(
        &last.lineage.logical_id,
    )
    .to_string()]);
    assert!(
        matches!(pair::observe_merge_custody(&storage,"home",&ids).await,
        Err(StorageError::Conflict(reason)) if reason=="historical_source_pair_bound_row")
    );

    let new_id = RecordId::new_v4(TableName::Entity);
    let writes = std::collections::BTreeSet::from([
        crate::surreal::thing_from_record_id(&new_id).to_string()
    ]);
    let custody = pair::observe_merge_custody(&storage, "home", &writes)
        .await
        .unwrap();
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    let mut bindings = std::collections::BTreeMap::new();
    custody.append_guard(&mut sql, &mut bindings);
    sql.push_str("CREATE custody_probe:sentinel; COMMIT TRANSACTION;");
    bind_native(&storage, new_id, real_id).await;
    let error = storage
        .query_bind_checked(&sql, bindings)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(crate::source_publication::publication_error(error),StorageError::Conflict(ref message) if message=="canonical_inputs_changed")
    );
    let mut response = storage
        .query_checked("SELECT VALUE id FROM custody_probe;")
        .await
        .unwrap();
    let rows: Vec<Thing> = response.take(0).unwrap();
    assert!(rows.is_empty());
}
