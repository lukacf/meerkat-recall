//! Restore from a recorded retraction inverse, on both backends: the same
//! publication comes back with its rows and supports; a changed exclusive row
//! refuses; a rewritten shared row keeps its content; rows retention removed
//! are re-created; erasure and the restore window remove the inverse.
use super::*;
use crate::source_retraction_inverse::INVERSE_TABLE;

async fn seed_entity(
    client: &StorageClient,
    source: &RecordId,
    name: &str,
    independent: bool,
) -> (Entity, SourceEffectSupport) {
    let mut entity = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "extractor".into(),
        ),
        EntityType::new("project"),
        name.into(),
    );
    entity.base.provenance.sources.push(source.clone());
    EntityRepository::new(client.clone())
        .create(entity.clone())
        .await
        .unwrap();
    let support = seed_support(client, source, &entity, independent).await;
    (entity, support)
}

async fn seed_support(
    client: &StorageClient,
    source: &RecordId,
    entity: &Entity,
    independent: bool,
) -> SourceEffectSupport {
    let support = SourceEffectSupport {
        last_commit_id: None,
        space_id: "erase-a".into(),
        source_id: source.clone(),
        source_revision: "r1".into(),
        record_id: entity.base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent,
        record_fingerprint: crate::canonical_commit::source_support_fingerprint(entity).unwrap(),
    };
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| crate::canonical_commit::write_existing_support_tx(tx, &support))
            .await
            .unwrap();
    } else {
        let mut bindings = crate::bindings! {};
        let mut sql = String::new();
        crate::canonical_commit::append_existing_support_sql(
            &mut sql,
            &mut bindings,
            "fixture",
            &support,
        )
        .unwrap();
        client.query_bind_checked(&sql, bindings).await.unwrap();
    }
    support
}

async fn accept(repository: &SourcePublicationRepository, external: &str) -> OperationReceipt {
    Box::pin(repository.accept(request("erase-a", external)))
        .await
        .unwrap()
}

async fn entity(client: &StorageClient, id: &RecordId) -> Option<Entity> {
    EntityRepository::new(client.clone())
        .get_with_deleted("erase-a", id)
        .await
        .unwrap()
}

/// A direct write standing in for truth maintenance or retention.
async fn put_raw(client: &StorageClient, record: CanonicalRecord) {
    if let Some(store) = client.embedded_store() {
        store.mutate(|tx| record.put(tx, false)).await.unwrap();
    } else {
        client
            .query_bind_checked(
                "UPDATE $id CONTENT $row;",
                crate::bindings! {
                    "id" => crate::surreal::thing_from_record_id(&record.base().id),
                    "row" => record.native().unwrap(),
                },
            )
            .await
            .unwrap();
    }
}

async fn delete_raw(client: &StorageClient, id: &RecordId) {
    if let Some(store) = client.embedded_store() {
        let id = id.clone();
        store
            .mutate(move |tx| {
                CanonicalRecord::load_tx(tx, "erase-a", &id)?
                    .expect("row")
                    .delete(tx)
            })
            .await
            .unwrap();
    } else {
        client
            .query_bind_checked(
                "DELETE $id;",
                crate::bindings! { "id" => crate::surreal::thing_from_record_id(id) },
            )
            .await
            .unwrap();
    }
}

async fn restore(
    repository: &SourcePublicationRepository,
    source: &RecordId,
    key: &str,
) -> crate::StorageResult<Option<OperationReceipt>> {
    let head = repository.head("erase-a", source).await.unwrap().unwrap();
    let request = SourceMutation {
        space_id: "erase-a".into(),
        source_id: source.clone(),
        expected: SourcePrecondition::Generation(head.generation),
        idempotency_key: key.into(),
        request_fingerprint: format!("restore-{key}"),
        actor: "test".into(),
        authorized_document: None,
        authorized: repository
            .authorization_snapshot("erase-a", source)
            .await
            .unwrap()
            .expect("authorization"),
    };
    Box::pin(repository.restore_retracted(&request)).await
}

async fn retract(
    repository: &SourcePublicationRepository,
    source: &RecordId,
    key: &str,
) -> OperationReceipt {
    let head = repository.head("erase-a", source).await.unwrap().unwrap();
    let request = SourceMutation {
        space_id: "erase-a".into(),
        source_id: source.clone(),
        expected: SourcePrecondition::Generation(head.generation),
        idempotency_key: key.into(),
        request_fingerprint: format!("retract-{key}"),
        actor: "test".into(),
        authorized_document: None,
        authorized: repository
            .authorization_snapshot("erase-a", source)
            .await
            .unwrap()
            .expect("authorization"),
    };
    Box::pin(repository.retract(request)).await.unwrap()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn restore_reactivates_the_retracted_publication(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "restorable").await;
    let source = accepted.source_id.clone();
    let active = repository.head("erase-a", &source).await.unwrap().unwrap();
    let (exclusive, support) = seed_entity(&client, &source, "Exclusive fact", false).await;
    for cycle in 0..2 {
        retract(&repository, &source, &format!("retract-{cycle}")).await;
        assert!(entity(&client, &exclusive.base.id)
            .await
            .unwrap()
            .base
            .deleted_at
            .is_some());
        assert!(repository
            .support_for_record("erase-a", &exclusive.base.id)
            .await
            .unwrap()
            .is_empty());
        assert!(!raw_extension_rows(&client, INVERSE_TABLE).await.is_empty());
        let key = format!("restore-{cycle}");
        let receipt = restore(&repository, &source, &key)
            .await
            .unwrap()
            .expect("recorded inverse restores");
        assert_eq!(receipt.state, OperationState::Completed, "{embedded}");
        let head = repository.head("erase-a", &source).await.unwrap().unwrap();
        assert_eq!(head.lifecycle, SourceVisibility::Active);
        assert_eq!(head.generation, active.generation);
        assert_eq!(head.operation_id, active.operation_id);
        assert_eq!(head.desired_revision, active.desired_revision);
        assert_eq!(head.published_revision, active.published_revision);
        let restored = entity(&client, &exclusive.base.id).await.unwrap();
        assert!(restored.base.deleted_at.is_none());
        assert_eq!(restored.display_name, exclusive.display_name);
        assert_eq!(restored.base.provenance, exclusive.base.provenance);
        assert_eq!(
            repository
                .support_for_record("erase-a", &exclusive.base.id)
                .await
                .unwrap(),
            vec![support.clone()]
        );
        assert!(SourceRepository::new(client.clone())
            .get_with_deleted("erase-a", &source)
            .await
            .unwrap()
            .unwrap()
            .base
            .deleted_at
            .is_none());
        assert!(raw_extension_rows(&client, INVERSE_TABLE).await.is_empty());
        // The restore is its own operation: an identical retry replays it.
        let head = repository.head("erase-a", &source).await.unwrap().unwrap();
        let replay = repository
            .restore_retracted(&SourceMutation {
                space_id: "erase-a".into(),
                source_id: source.clone(),
                expected: SourcePrecondition::Generation(head.generation),
                idempotency_key: key.clone(),
                request_fingerprint: format!("restore-{key}"),
                actor: "test".into(),
                authorized_document: None,
                authorized: repository
                    .authorization_snapshot("erase-a", &source)
                    .await
                    .unwrap()
                    .unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(replay, Some(receipt));
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn changed_exclusive_row_refuses_restore(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "stale-inverse").await;
    let source = accepted.source_id.clone();
    let (exclusive, _) = seed_entity(&client, &source, "Exclusive fact", false).await;
    retract(&repository, &source, "retract").await;
    let mut changed = entity(&client, &exclusive.base.id).await.unwrap();
    changed.display_name = "Changed after retraction".into();
    put_raw(&client, CanonicalRecord::Entity(Box::new(changed.clone()))).await;
    let refused = restore(&repository, &source, "restore").await;
    assert!(
        matches!(&refused, Err(crate::StorageError::Conflict(code)) if code == "restore_row_changed"),
        "{embedded}: {refused:?}"
    );
    assert_eq!(
        repository
            .head("erase-a", &source)
            .await
            .unwrap()
            .unwrap()
            .lifecycle,
        SourceVisibility::Retracted
    );
    assert_eq!(
        entity(&client, &exclusive.base.id)
            .await
            .unwrap()
            .display_name,
        changed.display_name
    );
    assert!(!raw_extension_rows(&client, INVERSE_TABLE).await.is_empty());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn shared_row_rewritten_after_retraction_keeps_its_content(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "shared-restore").await;
    let source = accepted.source_id.clone();
    let (rewritten, _) = seed_entity(&client, &source, "Shared, rewritten", true).await;
    let (untouched, untouched_support) =
        seed_entity(&client, &source, "Shared, untouched", true).await;
    retract(&repository, &source, "retract").await;
    let scrubbed = entity(&client, &rewritten.base.id).await.unwrap();
    assert!(scrubbed.base.deleted_at.is_none());
    assert!(scrubbed.base.provenance.sources.is_empty());
    // Truth maintenance rewrites one shared row after the retraction.
    let mut maintained = scrubbed;
    maintained.display_name = "Rewritten by truth maintenance".into();
    put_raw(
        &client,
        CanonicalRecord::Entity(Box::new(maintained.clone())),
    )
    .await;
    restore(&repository, &source, "restore")
        .await
        .unwrap()
        .expect("restored");
    let after = entity(&client, &rewritten.base.id).await.unwrap();
    assert_eq!(after.display_name, maintained.display_name, "{embedded}");
    assert!(
        after.base.provenance.sources.is_empty(),
        "a rewritten shared row never gets its before-image back"
    );
    let supports = repository
        .support_for_record("erase-a", &rewritten.base.id)
        .await
        .unwrap();
    assert_eq!(supports.len(), 1);
    assert_eq!(supports[0].source_id, source);
    assert_eq!(
        supports[0].record_fingerprint,
        CanonicalRecord::Entity(Box::new(after))
            .fingerprint()
            .unwrap()
    );
    // The unchanged shared row gets this source's lineage and support back.
    let back = entity(&client, &untouched.base.id).await.unwrap();
    assert_eq!(back.base.provenance, untouched.base.provenance);
    assert_eq!(
        repository
            .support_for_record("erase-a", &untouched.base.id)
            .await
            .unwrap(),
        vec![untouched_support]
    );
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn restore_recreates_rows_retention_removed(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "retention-purged").await;
    let source = accepted.source_id.clone();
    let (exclusive, support) = seed_entity(&client, &source, "Exclusive fact", false).await;
    retract(&repository, &source, "retract").await;
    // Retention hard-deletes the soft-deleted fact and source row.
    delete_raw(&client, &exclusive.base.id).await;
    delete_raw(&client, &source).await;
    assert!(entity(&client, &exclusive.base.id).await.is_none());
    let image = repository
        .retracted_source_image("erase-a", &source)
        .await
        .unwrap()
        .expect("recorded source image");
    assert_eq!(image.base.id, source);
    restore(&repository, &source, "restore")
        .await
        .unwrap()
        .expect("restored");
    let back = entity(&client, &exclusive.base.id).await.unwrap();
    assert!(back.base.deleted_at.is_none(), "{embedded}");
    assert_eq!(back.display_name, exclusive.display_name);
    assert_eq!(
        repository
            .support_for_record("erase-a", &exclusive.base.id)
            .await
            .unwrap(),
        vec![support]
    );
    assert!(SourceRepository::new(client.clone())
        .get("erase-a", &source)
        .await
        .unwrap()
        .is_some());
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn erasure_after_retraction_removes_the_inverse(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "erase-retracted").await;
    let source = accepted.source_id.clone();
    let (exclusive, _) = seed_entity(&client, &source, "Exclusive fact", false).await;
    let retracted = retract(&repository, &source, "retract").await;
    assert!(!raw_extension_rows(&client, INVERSE_TABLE).await.is_empty());
    let erase = mutation(&repository, &retracted, "erase").await;
    repository.erase_live(erase).await.unwrap();
    assert!(
        raw_extension_rows(&client, INVERSE_TABLE).await.is_empty(),
        "{embedded}"
    );
    assert!(entity(&client, &exclusive.base.id).await.is_none());
}

async fn age_inverse_rows(client: &StorageClient, days: i64) {
    if let Some(store) = client.embedded_store() {
        store
            .mutate(move |tx| {
                for (_, mut row) in tx.scan_extension_rows(INVERSE_TABLE)? {
                    row["created_at"] =
                        serde_json::to_value(Utc::now() - chrono::Duration::days(days)).unwrap();
                    tx.upsert_extension_row(INVERSE_TABLE, row)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    } else {
        client
            .query_bind_checked(
                &format!("UPDATE {INVERSE_TABLE} SET created_at = time::now() - {days}d;"),
                crate::bindings! {},
            )
            .await
            .unwrap();
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn restore_window_expires_with_retention(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "window").await;
    let source = accepted.source_id.clone();
    seed_entity(&client, &source, "Exclusive fact", false).await;
    retract(&repository, &source, "retract").await;
    age_inverse_rows(&client, 40).await;
    let refused = restore(&repository, &source, "restore").await;
    assert!(
        matches!(refused, Err(crate::StorageError::RestoreWindowExpired)),
        "{embedded}: {refused:?}"
    );
    let purged = crate::source_retraction_inverse::purge_expired(
        &client,
        Utc::now() - chrono::Duration::days(30),
    )
    .await
    .unwrap();
    assert!(purged > 0);
    assert!(raw_extension_rows(&client, INVERSE_TABLE).await.is_empty());
    // An ordinary source without an inverse falls back to re-acceptance.
    assert_eq!(
        restore(&repository, &source, "restore-again")
            .await
            .unwrap(),
        None
    );
}

/// Stored inverse rows as JSON, in any order.
async fn inverse_rows(client: &StorageClient) -> Vec<serde_json::Value> {
    let mut rows = if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                Ok(tx
                    .scan_extension_rows(INVERSE_TABLE)?
                    .into_iter()
                    .map(|(_, row)| row)
                    .collect::<Vec<_>>())
            })
            .await
            .unwrap()
    } else {
        let mut response = client
            .query_bind_checked(
                &format!("SELECT * OMIT id, created_at FROM {INVERSE_TABLE};"),
                crate::bindings! {},
            )
            .await
            .unwrap();
        let value: surrealdb::Value = response.take(0).unwrap();
        value
            .into_inner()
            .into_json()
            .as_array()
            .cloned()
            .expect("rows are an array")
    };
    for row in &mut rows {
        if let Some(fields) = row.as_object_mut() {
            fields.remove("id");
            fields.remove("created_at");
        }
    }
    rows.sort_by_key(ToString::to_string);
    rows
}

fn kind(row: &serde_json::Value) -> String {
    let payload: serde_json::Value =
        serde_json::from_str(row["payload"].as_str().unwrap()).unwrap();
    payload["kind"].as_str().unwrap().to_owned()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn inverse_rows_carry_the_copied_records_envelope(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "envelope").await;
    let source = accepted.source_id.clone();
    let mut restricted = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "extractor".into(),
        ),
        EntityType::new("project"),
        "Restricted fact".into(),
    );
    restricted.base.provenance.sources.push(source.clone());
    restricted.base.security.level = 7;
    restricted.base.security.labels = vec!["restricted-compartment".into()];
    restricted.base.security.handling = vec!["no-forward".into()];
    EntityRepository::new(client.clone())
        .create(restricted.clone())
        .await
        .unwrap();
    seed_support(&client, &source, &restricted, false).await;
    let source_row = SourceRepository::new(client.clone())
        .get("erase-a", &source)
        .await
        .unwrap()
        .unwrap();
    retract(&repository, &source, "retract").await;
    let rows = inverse_rows(&client).await;
    let copied = serde_json::to_value(&restricted.base.security).unwrap();
    let own = serde_json::to_value(&source_row.base.security).unwrap();
    assert_ne!(copied, own, "the fixture envelopes differ");
    let exclusive: Vec<_> = rows
        .iter()
        .filter(|row| kind(row) == "exclusive_row")
        .collect();
    assert_eq!(exclusive.len(), 1, "{embedded}: {rows:?}");
    assert_eq!(exclusive[0]["security"], copied, "{embedded}");
    for row in rows.iter().filter(|row| kind(row) != "exclusive_row") {
        assert_eq!(row["security"], own, "{embedded}: {}", kind(row));
        assert_eq!(row["source_id"], source.to_string());
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn restore_window_boundary(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "window-boundary").await;
    let source = accepted.source_id.clone();
    seed_entity(&client, &source, "Exclusive fact", false).await;
    retract(&repository, &source, "retract-inside").await;
    age_inverse_rows(&client, 29).await;
    assert!(
        restore(&repository, &source, "restore-inside")
            .await
            .unwrap()
            .is_some(),
        "{embedded}: a day inside the window still restores"
    );
    retract(&repository, &source, "retract-outside").await;
    age_inverse_rows(&client, 31).await;
    let refused = restore(&repository, &source, "restore-outside").await;
    assert!(
        matches!(refused, Err(crate::StorageError::RestoreWindowExpired)),
        "{embedded}: {refused:?}"
    );
    // Retention keeps a recorded inverse until its window has passed.
    purge_respects_the_window(&client, 31).await;
}

async fn purge_respects_the_window(client: &StorageClient, aged_days: i64) {
    let cutoff = |days: i64| Utc::now() - chrono::Duration::days(days);
    assert_eq!(
        crate::source_retraction_inverse::purge_expired(client, cutoff(aged_days + 1))
            .await
            .unwrap(),
        0
    );
    assert!(
        crate::source_retraction_inverse::purge_expired(client, cutoff(aged_days - 1))
            .await
            .unwrap()
            > 0
    );
}

/// Two sources support one fact; the first is retracted, so its inverse
/// copies the fact with the second source's lineage and support.
async fn two_source_fixture(
    client: &StorageClient,
    repository: &SourcePublicationRepository,
    name: &str,
) -> (RecordId, OperationReceipt) {
    let first = accept(repository, &format!("{name}-first")).await.source_id;
    let second = accept(repository, &format!("{name}-second")).await;
    let mut fact = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "extractor".into(),
        ),
        EntityType::new("project"),
        "Fact both sources support".into(),
    );
    fact.base.provenance.sources = vec![first.clone(), second.source_id.clone()];
    EntityRepository::new(client.clone())
        .create(fact.clone())
        .await
        .unwrap();
    seed_support(client, &first, &fact, false).await;
    seed_support(client, &second.source_id, &fact, false).await;
    retract(repository, &first, "retract-first").await;
    assert!(inverse_rows(client).await.iter().any(|row| row["payload"]
        .as_str()
        .unwrap()
        .contains(&second.source_id.id().to_string())));
    (first, second)
}

/// Merge requirement (candidate 2): every lifecycle closure, scan or
/// indexed, leaves recorded inverses alone on retraction.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn retraction_closure_leaves_other_inverses_alone(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let (first, second) = two_source_fixture(&client, &repository, "closure-skip").await;
    let recorded = inverse_rows(&client).await;
    retract(&repository, &second.source_id, "retract-second").await;
    let after: Vec<_> = inverse_rows(&client)
        .await
        .into_iter()
        .filter(|row| row["source_id"] == first.to_string())
        .collect();
    assert_eq!(after, recorded, "{embedded}");
}

/// Merge requirement (candidate 2): every physical closure, scan or indexed,
/// removes whole any recorded inverse that copies what it erases, so no
/// erased content survives in another source's inverse.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn erasure_removes_other_inverses_copying_it(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let (first, second) = two_source_fixture(&client, &repository, "erase-copies").await;
    let erase = mutation(&repository, &second, "erase-second").await;
    repository.erase_live(erase).await.unwrap();
    assert!(
        inverse_rows(&client).await.is_empty(),
        "{embedded}: an inverse copying erased content survived"
    );
    // Nothing recorded remains, so an ordinary source falls back.
    assert_eq!(
        restore(&repository, &first, "restore-first").await.unwrap(),
        None
    );
}

/// The copy check, not only the source name: the first source's inverse
/// holds its support of a fact the second source alone names, so it never
/// names the second source, yet erasing the second removes that fact and
/// with it the inverse that copies its id.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn erasure_removes_inverses_copying_its_rows_by_id(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let first = accept(&repository, "copy-by-id-first").await.source_id;
    let second = accept(&repository, "copy-by-id-second").await;
    let (fact, _) = seed_entity(&client, &second.source_id, "Second's fact", false).await;
    seed_support(&client, &first, &fact, false).await;
    retract(&repository, &first, "retract-first").await;
    let recorded = inverse_rows(&client).await;
    assert!(!recorded.is_empty());
    assert!(
        recorded
            .iter()
            .all(|row| !row.to_string().contains(&second.source_id.id().to_string())),
        "the fixture inverse never names the second source"
    );
    let erase = mutation(&repository, &second, "erase-second").await;
    repository.erase_live(erase).await.unwrap();
    assert!(entity(&client, &fact.base.id).await.is_none());
    assert!(
        inverse_rows(&client).await.is_empty(),
        "{embedded}: an inverse copying an erased row survived"
    );
}

/// R-A16 layer 2: a planner refusal after the erasure's reservation and
/// journal intent releases both: the head and prior operation return, the
/// intent is withdrawn, storage stays ready, the request ends with the typed
/// refusal (also on an identical retry), and a later erasure still works.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn refused_erasure_after_reservation_is_released(embedded: bool) {
    let client = client(embedded).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let accepted = accept(&repository, "refused-after-reservation").await;
    let source = accepted.source_id.clone();
    let before = repository.head("erase-a", &source).await.unwrap().unwrap();
    let erase = mutation(&repository, &accepted, "erase-refused").await;
    let refused = repository
        .erase_live_with_fault(erase.clone(), ErasureFault::RefusedPlan)
        .await;
    assert!(
        matches!(&refused, Err(crate::StorageError::Conflict(code))
            if code == "source_erasure_shared_semantic_reference"),
        "{embedded}: {refused:?}"
    );
    assert!(
        client.recovery_status().ready,
        "{embedded}: storage stays ready"
    );
    assert!(
        client
            .erasure_journal()
            .unwrap()
            .intents()
            .unwrap()
            .is_empty(),
        "{embedded}: the intent is withdrawn"
    );
    let head = repository.head("erase-a", &source).await.unwrap().unwrap();
    assert_eq!(head.lifecycle, SourceVisibility::Active);
    assert_eq!(head.generation, before.generation);
    assert_eq!(head.operation_id, before.operation_id);
    assert_eq!(head.desired_revision, before.desired_revision);
    assert!(raw_extension_rows(&client, "source_erasure_release")
        .await
        .is_empty());
    // An identical retry answers the same refusal; recovery finds nothing.
    let retry = repository.erase_live(erase).await;
    assert!(
        matches!(&retry, Err(crate::StorageError::Conflict(code))
            if code == "source_erasure_shared_semantic_reference"),
        "{embedded}: {retry:?}"
    );
    repository.recover_pending_erasures().await.unwrap();
    assert!(client.recovery_status().ready);
    // A fresh erasure of the same source completes.
    let fresh = mutation(&repository, &accepted, "erase-after-release").await;
    assert_eq!(
        repository.erase_live(fresh).await.unwrap().state,
        OperationState::Erased,
        "{embedded}"
    );
}

/// The native rows of `table`, each rendered whole (payload and structured
/// state), sorted.
async fn native_control_rows(client: &StorageClient, table: &str) -> Vec<String> {
    let mut response = client
        .query_bind_checked(
            &format!("SELECT * FROM {table}"),
            std::collections::BTreeMap::<String, Value>::new(),
        )
        .await
        .unwrap();
    let value: surrealdb::Value = response.take(0).unwrap();
    let Value::Array(values) = value.into_inner() else {
        panic!("rows are an array")
    };
    let mut rows = values
        .0
        .into_iter()
        .map(|row| row.to_string())
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// A decision and its commit receipt store complete effect records, as a
/// payload string and as structured state. An effect's entity may carry any
/// metadata, here an array of eight fractional numbers that is no embedding.
/// Retracting the deciding source invalidates both receipts and a restore
/// writes them back: the persisted native rows must equal the originals in
/// both representations.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources alive through the assertions."
)]
async fn restore_writes_back_exact_native_receipt_rows() {
    use crate::canonical_commit::{
        CanonicalCommit, CanonicalEffect, CanonicalMaintenanceContext, CanonicalPlan,
        PublishedSourceFence,
    };
    let client = client(false).await;
    let repository = SourcePublicationRepository::new(client.clone());
    let original = request("erase-a", "decision-with-float-metadata");
    let legacy = SourceRepository::new(client.clone())
        .create(original.source.clone())
        .await
        .unwrap();
    let floats = [0.5, 1.25, 2.5, 3.75, 4.125, 5.5, 6.25, 7.875];
    let mut baseline = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "erase-a".into(),
            "authoritative".into(),
        ),
        EntityType::new("project"),
        "independently supported baseline".into(),
    );
    baseline.metadata = serde_json::json!({ "weekly_hours": floats });
    EntityRepository::new(client.clone())
        .create(baseline.clone())
        .await
        .unwrap();
    let mut hidden = baseline.clone();
    hidden.base.deleted_at = Some(Utc::now());
    let canonical = CanonicalRepository::new(client.clone());
    canonical
        .commit(CanonicalCommit {
            space_id: "erase-a".into(),
            commit_id: "decision-with-float-metadata".into(),
            input_fingerprint: "float-metadata".into(),
            replay_output: Some(serde_json::json!({ "samples": floats })),
            publication: None,
            finalization: None,
            maintenance: Some(CanonicalMaintenanceContext {
                origin: crate::canonical_commit::CanonicalMaintenanceOrigin::Derived,
                attempt: None,
                sources: vec![PublishedSourceFence::Legacy {
                    source: Box::new(legacy),
                }],
            }),
            plan: CanonicalPlan {
                observed_epoch: canonical.epoch("erase-a").await.unwrap(),
                dependencies: vec![CanonicalRecord::Source(Box::new(original.source.clone()))],
                effects: vec![CanonicalEffect {
                    before: Some(CanonicalRecord::Entity(Box::new(baseline.clone()))),
                    after: Some(CanonicalRecord::Entity(Box::new(hidden))),
                }],
                outbox: vec![],
                extension_effects: vec![],
                ..CanonicalPlan::default()
            },
        })
        .await
        .unwrap();
    let mut accepted_request = original;
    accepted_request.authorized = repository
        .authorization_snapshot("erase-a", &accepted_request.source.base.id)
        .await
        .unwrap();
    let source = repository.accept(accepted_request).await.unwrap().source_id;
    let decisions = native_control_rows(&client, "source_decision_receipt").await;
    let commits = native_control_rows(&client, "source_commit_receipt").await;
    assert!(!decisions.is_empty() && !commits.is_empty());
    // The fixture is the shape under test: the structured state of each
    // table holds the fractional array, beside the payload string.
    for rows in [&decisions, &commits] {
        assert!(
            rows.iter().any(|row| row.contains("7.875")),
            "the receipt state carries the float array: {rows:?}"
        );
    }
    retract(&repository, &source, "retract-floats").await;
    assert_ne!(
        native_control_rows(&client, "source_decision_receipt").await,
        decisions,
        "the retraction invalidates the decision receipt"
    );
    let receipt = restore(&repository, &source, "restore-floats")
        .await
        .unwrap()
        .expect("recorded inverse restores");
    assert_eq!(receipt.state, OperationState::Completed);
    assert_eq!(
        native_control_rows(&client, "source_decision_receipt").await,
        decisions
    );
    // The restore's own operation adds commit receipts; every original one
    // is back exactly.
    let restored_commits = native_control_rows(&client, "source_commit_receipt").await;
    for row in &commits {
        assert!(restored_commits.contains(row), "missing or changed: {row}");
    }
}

both_backends!(
    embedded_restore_reactivates_the_retracted_publication,
    surreal_restore_reactivates_the_retracted_publication,
    restore_reactivates_the_retracted_publication
);
both_backends!(
    embedded_changed_exclusive_row_refuses_restore,
    surreal_changed_exclusive_row_refuses_restore,
    changed_exclusive_row_refuses_restore
);
both_backends!(
    embedded_shared_row_rewritten_after_retraction_keeps_its_content,
    surreal_shared_row_rewritten_after_retraction_keeps_its_content,
    shared_row_rewritten_after_retraction_keeps_its_content
);
both_backends!(
    embedded_restore_recreates_rows_retention_removed,
    surreal_restore_recreates_rows_retention_removed,
    restore_recreates_rows_retention_removed
);
both_backends!(
    embedded_erasure_after_retraction_removes_the_inverse,
    surreal_erasure_after_retraction_removes_the_inverse,
    erasure_after_retraction_removes_the_inverse
);
both_backends!(
    embedded_restore_window_expires_with_retention,
    surreal_restore_window_expires_with_retention,
    restore_window_expires_with_retention
);
both_backends!(
    embedded_inverse_rows_carry_the_copied_records_envelope,
    surreal_inverse_rows_carry_the_copied_records_envelope,
    inverse_rows_carry_the_copied_records_envelope
);
both_backends!(
    embedded_restore_window_boundary,
    surreal_restore_window_boundary,
    restore_window_boundary
);
both_backends!(
    embedded_retraction_closure_leaves_other_inverses_alone,
    surreal_retraction_closure_leaves_other_inverses_alone,
    retraction_closure_leaves_other_inverses_alone
);
both_backends!(
    embedded_erasure_removes_other_inverses_copying_it,
    surreal_erasure_removes_other_inverses_copying_it,
    erasure_removes_other_inverses_copying_it
);
both_backends!(
    embedded_erasure_removes_inverses_copying_its_rows_by_id,
    surreal_erasure_removes_inverses_copying_its_rows_by_id,
    erasure_removes_inverses_copying_its_rows_by_id
);
both_backends!(
    embedded_refused_erasure_after_reservation_is_released,
    surreal_refused_erasure_after_reservation_is_released,
    refused_erasure_after_reservation_is_released
);

/// The A x M4 merge rule: the retraction inverse behaves the same under every
/// closure mode. Scan, shadow (whose comparisons of the scan and indexed plans
/// must all match) and indexed each run the inverse, restore and erasure
/// scenarios; the indexed closure never reads inverse rows (the table is
/// physical-only, so exempt from the reference index) and erasure, a physical
/// plan, always scans and sweeps them.
#[tokio::test]
async fn inverse_scenarios_under_every_closure_mode() {
    use crate::reference_targets::tests::with_mode;
    use crate::reference_targets::ClosureMode;
    for mode in [ClosureMode::Scan, ClosureMode::Shadow, ClosureMode::Indexed] {
        let _mode = with_mode(mode);
        let _ = super::shadow_tally::take();
        Box::pin(retraction_closure_leaves_other_inverses_alone(false)).await;
        Box::pin(erasure_removes_other_inverses_copying_it(false)).await;
        Box::pin(erasure_removes_inverses_copying_its_rows_by_id(false)).await;
        Box::pin(restore_reactivates_the_retracted_publication(false)).await;
        Box::pin(shared_row_rewritten_after_retraction_keeps_its_content(
            false,
        ))
        .await;
        Box::pin(refused_erasure_after_reservation_is_released(false)).await;
        let (comparisons, mismatches, failures) = super::shadow_tally::take();
        if mode == ClosureMode::Shadow {
            assert!(comparisons > 0, "shadow compared no plans");
            assert_eq!((mismatches, failures), (0, 0), "{mode:?}");
        }
    }
}
