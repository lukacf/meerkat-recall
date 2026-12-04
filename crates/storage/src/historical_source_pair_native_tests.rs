//! Native transaction controls for exact source history; synthetic rows only.
use super::*;
use crate::historical_source_pair::{self as pair, read_current_source, read_historical_source};
use elephant_types::{
    records::{Doc, Entity},
    Link, TableName,
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn entity() -> StorageResult<PairedTransferRecord> {
    let entity = Entity::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Entity),
            "fixture".into(),
            "fixture".into(),
        ),
        "person".into(),
        "original".into(),
    );
    let mut original = serde_json::to_value(entity).map_err(|_| invalid("fixture"))?;
    original["name_embedding"] = json!([-0.0, 0.5]);
    original["name_embedding_model"] = json!("historical-model");
    original["name_embedding_text_hash"] = json!("historical-hash");
    original["unclassified"] = json!({"nested":[null,9_007_199_254_740_993_u64]});
    PairedTransferRecord::from_json(
        "entity",
        &serde_json::to_string_pretty(&original).map_err(|_| invalid("fixture"))?,
    )
}

async fn count(client: &StorageClient) -> StorageResult<usize> {
    let mut response = client
        .query_checked("SELECT VALUE id FROM historical_source_pair_v1")
        .await?;
    let value: surrealdb::Value = response.take(0)?;
    let Value::Array(rows) = value.into_inner() else {
        return Err(invalid("fixture census"));
    };
    Ok(rows.len())
}

async fn guard_revision(client: &StorageClient) -> StorageResult<i64> {
    let mut response = client
        .query_checked("SELECT VALUE revision FROM ONLY source_erasure_guard:fixture")
        .await?;
    let revision: Option<i64> = response.take(0)?;
    revision.ok_or_else(|| invalid("fixture reference guard absent"))
}

#[tokio::test]
async fn native_pair_hash_readback_and_middle_collision_are_atomic() -> StorageResult<()> {
    let client = StorageClient::new_memory().await?;
    let digest = "a".repeat(64);
    let bound = digest.clone();
    client.with_transfer_barrier(&digest,move |exclusive| async move {
        exclusive.query_checked(include_str!("../../migrations/sql/039_private_reference_fence.surql")).await?;
        pair::initialize_transfer_schema(&exclusive).await?;
        let original=entity()?;
        let version=original.initial_version(&bound,&"b".repeat(64))?;
        import_paired_batch(&exclusive,&bound,&"b".repeat(64),std::slice::from_ref(&original)).await?;
        assert_eq!(read_current_source(&exclusive,&version.lineage).await?.lexical.as_deref(),Some(original.original()));
        assert_eq!(read_historical_source(&exclusive,&version.lineage,&version.version_key()?).await?.lexical.as_deref(),Some(original.original()));
        assert_eq!(count(&exclusive).await?,2);
        let fresh=entity()?;
        let fresh_lineage=fresh.initial_version(&bound,&"b".repeat(64))?.lineage;
        let fresh_id=crate::surreal::thing_from_record_id(fresh.record().id());
        let guard_before=guard_revision(&exclusive).await?;
        assert!(import_paired_batch(&exclusive,&bound,&"b".repeat(64),&[fresh,original.clone()]).await.is_err());
        assert!(read_current_source(&exclusive,&fresh_lineage).await.is_err());
        let mut response=exclusive.query_bind_checked("SELECT * FROM ONLY $id",crate::bindings! { "id"=>fresh_id }).await?;
        let absent:surrealdb::Value=response.take(0)?;assert!(absent.into_inner().is_none());
        assert_eq!(guard_revision(&exclusive).await?,guard_before);
        assert_eq!(count(&exclusive).await?,2);
        // Same numeric comparison in Surreal does not imply the same native
        // hash. A signed-zero-only edit must invalidate the current source view.
        let mut changed=original.native()?;
        let Value::Object(fields)=&mut changed else { return Err(invalid("fixture")); };
        fields.insert("name_embedding".into(),Value::Array(surrealdb::sql::Array::from(vec![0.0_f32,0.5])));
        let revision_before=guard_revision(&exclusive).await?;
        let expected_hash=hex::encode(Sha256::digest(changed.to_string().as_bytes()));
        exclusive.query_bind_checked("UPDATE $id CONTENT $row",crate::bindings! { "id"=>crate::surreal::thing_from_record_id(original.record().id()),"row"=>changed.clone() }).await?;
        assert_eq!(guard_revision(&exclusive).await?,revision_before+1);
        let mut stored=exclusive.query_bind_checked("SELECT VALUE crypto::sha256(type::string($this)) FROM ONLY $id",crate::bindings! { "id"=>crate::surreal::thing_from_record_id(original.record().id()) }).await?;
        let actual_hash:Option<String>=stored.take(0)?;
        assert_eq!(actual_hash,Some(expected_hash));
        // Exact no-op writes must emit no additional reference-guard event.
        exclusive.query_bind_checked("UPDATE $id CONTENT $row",crate::bindings! { "id"=>crate::surreal::thing_from_record_id(original.record().id()),"row"=>changed }).await?;
        assert_eq!(guard_revision(&exclusive).await?,revision_before+1);
        assert!(read_current_source(&exclusive,&version.lineage).await.is_err());
        assert_eq!(read_historical_source(&exclusive,&version.lineage,&version.version_key()?).await?.lexical.as_deref(),Some(original.original()));
        exclusive.initialize_journal_identity().await?;
        Ok(())
    }).await
}

#[tokio::test]
async fn native_document_projection_moves_head_atomically_without_rewriting_original(
) -> StorageResult<()> {
    let client = StorageClient::new_memory().await?;
    let digest = "a".repeat(64);
    let bound = digest.clone();
    client.with_transfer_barrier(&digest,move |exclusive| async move {
        exclusive.query_checked(include_str!("../../migrations/sql/039_private_reference_fence.surql")).await?;
        pair::initialize_transfer_schema(&exclusive).await?;
        let doc=Doc { base:BaseFields::new(RecordId::new_v4(TableName::Doc),"fixture".into(),"fixture".into()),
            title:"original title".into(),text:"original text".into(),sidecar_text:None,source:None,
            media_attachments:Vec::new(),rendition_key:"fixture".into(),metadata:json!({}) };
        let supported=serde_json::to_value(&doc).map_err(|_| invalid("fixture"))?;
        let mut historical=supported.clone();
        historical["provenance"]["unexpected"]=json!({"nested":[null,9_007_199_254_740_993_u64]});
        historical["security"]["unexpected"]=json!([true,null]);
        historical["unknown_field"]=json!(null);
        let raw=serde_json::to_string_pretty(&historical).map_err(|_| invalid("fixture"))?;
        assert!(TransferRecord::from_json("doc",&raw).is_err());
        let original=PairedTransferRecord::from_json("doc",&raw)?;
        assert_eq!(original.original(),raw);
        assert_eq!(original.json()?,supported);
        let supported_native=crate::surreal::stored_native_value(TransferRecord::Doc(doc.clone()).native()?);
        assert_eq!(original.native()?.to_string(),supported_native.to_string());
        let prior=original.initial_version(&bound,&"b".repeat(64))?;
        assert_eq!(prior.lexical_sha256,Some(hex::encode(Sha256::digest(raw.as_bytes()))));
        import_paired_batch(&exclusive,&bound,&"b".repeat(64),std::slice::from_ref(&original)).await?;
        assert_eq!(read_current_source(&exclusive,&prior.lineage).await?.lexical.as_deref(),Some(raw.as_str()));
        let mut projected=doc.clone(); projected.source=Some(Link::new(RecordId::new_v4(TableName::Source)));
        let effects=vec![(Some(crate::canonical_commit::CanonicalRecord::Doc(Box::new(doc))),crate::canonical_commit::CanonicalRecord::Doc(Box::new(projected.clone())))];
        // The canonical write content deliberately omits id; hashing it was
        // the failing baseline. Pair bindings must use the full stored image.
        let partial_before=crate::surreal::stored_native_value(effects[0].0.as_ref().ok_or_else(|| invalid("fixture before"))?.native()?);
        let full_before=original.native()?;
        assert_ne!(hex::encode(Sha256::digest(partial_before.to_string().as_bytes())),prior.native[0].fingerprint);
        assert_eq!(hex::encode(Sha256::digest(full_before.to_string().as_bytes())),prior.native[0].fingerprint);
        let transitions=pair::prepare_projection_rebindings(&exclusive,"fixture",&effects,&[true],&BTreeMap::new()).await?;
        assert_eq!(transitions.len(),1);
        let projected_source=projected.source.as_ref().ok_or_else(|| invalid("fixture source"))?.id().clone();
        let after=TransferRecord::Doc(projected).native()?;
        let after=crate::surreal::stored_native_value(after);
        let identity=crate::surreal::thing_from_record_id(original.record().id());
        for full in [&full_before,&after] {
            let Value::Object(fields)=full else { return Err(invalid("fixture full native object")); };
            assert_eq!(fields.get("id"),Some(&Value::Thing(identity.clone())));
        }
        assert_eq!(transitions[0].native_before,prior.native);
        assert_eq!(transitions[0].native_after,vec![pair::NativeBinding {
            identity:identity.to_string(),fingerprint:hex::encode(Sha256::digest(after.to_string().as_bytes())),
        }]);
        let mut sql=String::from("BEGIN TRANSACTION;\n");
        let mut bindings=crate::bindings! { "id"=>crate::surreal::thing_from_record_id(original.record().id()),"after"=>after };
        pair::append_preimages_sql(&mut sql,&mut bindings,&transitions)?;
        sql.push_str("UPDATE $id CONTENT $after;\n");
        pair::append_transitions_sql(&mut sql,&mut bindings,"fixture",&transitions)?;
        // A failure after both halves must preserve the old native association,
        // old head, immutable version and complete carrier census.
        let interrupted=format!("{sql}THROW 'synthetic_rollback'; COMMIT TRANSACTION;");
        assert!(exclusive.query_bind_checked(&interrupted,bindings.clone()).await.is_err());
        assert_eq!(read_current_source(&exclusive,&prior.lineage).await?.version_key,prior.version_key()?);
        assert_eq!(count(&exclusive).await?,2);
        sql.push_str("COMMIT TRANSACTION;");
        exclusive.query_bind_checked(&sql,bindings).await?;
        let current=read_current_source(&exclusive,&prior.lineage).await?;
        assert_eq!(current.lexical.as_deref(),Some(raw.as_str()));
        assert_eq!(read_historical_source(&exclusive,&prior.lineage,&prior.version_key()?).await?.lexical.as_deref(),Some(raw.as_str()));
        assert_eq!(current.changed_at_snapshot_sha256,bound);
        assert_ne!(current.version_key,prior.version_key()?);
        assert_eq!(count(&exclusive).await?,3);
        // A stale preimage cannot overwrite the new native association/head.
        let mut stale=String::from("BEGIN TRANSACTION;\n"); let mut binds=BTreeMap::new();
        pair::append_preimages_sql(&mut stale,&mut binds,&transitions)?;
        stale.push_str("COMMIT TRANSACTION;");
        assert!(exclusive.query_bind_checked(&stale,binds).await.is_err());
        let receipt=crate::canonical_commit::CanonicalCommitReceipt {
            historical_import:None,space_id:"fixture".into(),commit_id:"fixture".into(),input_fingerprint:"c".repeat(64),plan_fingerprint:"d".repeat(64),replay_output:None,
            source_ids:vec![projected_source.clone()],publication_authority:Some(elephant_types::publication::PublicationFence { source_id:projected_source.clone(),generation:"fixture".into(),revision_id:"fixture".into(),operation_id:"fixture".into() }),
            maintenance_authority:Vec::new(),source_id:Some(projected_source),source_revision:Some("fixture".into()),effect_ids:vec![original.record().id().clone()],
            extension_ids:transitions.iter().flat_map(|pair| pair.effects.iter().map(|effect| effect.id.clone())).collect(),outbox_ids:Vec::new(),committed_at:chrono::Utc::now(),
        };
        assert_eq!(pair::replay_projection_identities(&exclusive,&receipt).await?,receipt.extension_ids);
        let mut forged=receipt.clone();forged.publication_authority.as_mut().ok_or_else(|| invalid("fixture"))?.source_id=RecordId::new_v4(TableName::Source);
        assert!(pair::replay_projection_identities(&exclusive,&forged).await.is_err());
        let mut missing=receipt.clone();missing.extension_ids.pop();
        assert!(pair::replay_projection_identities(&exclusive,&missing).await.is_err());
        // Immutable replay does not become authority for a changed current head.
        exclusive.query_bind_checked("UPDATE $id SET current_version_key=$key",crate::bindings! { "id"=>prior.lineage.head_id()?,"key"=>prior.version_key()? }).await?;
        assert!(read_current_source(&exclusive,&prior.lineage).await.is_err());
        assert_eq!(pair::replay_projection_identities(&exclusive,&receipt).await?,receipt.extension_ids);
        exclusive.initialize_journal_identity().await?;
        Ok(())
    }).await
}

#[tokio::test]
async fn native_chunk_pair_retains_unknown_bytes_and_refuses_partition_node_collision(
) -> StorageResult<()> {
    let client = StorageClient::new_memory().await?;
    let digest = "a".repeat(64);
    let bound = digest.clone();
    client
        .with_transfer_barrier(&digest, move |exclusive| async move {
            exclusive
                .query_checked(include_str!(
                    "../../migrations/sql/039_private_reference_fence.surql"
                ))
                .await?;
            pair::initialize_transfer_schema(&exclusive).await?;
            let chunk = NodeEmbedding {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::ChunkEmbedding),
                    "fixture".into(),
                    "fixture".into(),
                ),
                node: Link::new(RecordId::new_v4(TableName::DocNode)),
                model: "original-variable-dimensions".into(),
                dims: 3,
                vector: vec![0.5, -0.25, -0.0],
            };
            let mut source = serde_json::to_value(&chunk).map_err(|_| invalid("fixture"))?;
            source["unattributed_fixture_field"] = json!([null, "exact original"]);
            let raw = serde_json::to_string_pretty(&source).map_err(|_| invalid("fixture"))?;
            let original = PairedEmbedding::from_json(&raw)?;
            let manager = elephant_embeddings::PartitionManager::new();
            import_paired_embedding_batch(
                &exclusive,
                &bound,
                &"b".repeat(64),
                &manager,
                std::slice::from_ref(&original),
            )
            .await?;
            let lineage = pair::Lineage {
                initial_snapshot_sha256: bound.clone(),
                initial_plan_sha256: "b".repeat(64),
                source_space_id: "fixture".into(),
                target_space_id: "fixture".into(),
                logical_id: chunk.base.id.clone(),
            };
            assert_eq!(
                read_current_source(&exclusive, &lineage)
                    .await?
                    .lexical
                    .as_deref(),
                Some(raw.as_str())
            );
            let (_, physical, native) = crate::historical_delta_vectors::native(&chunk)?;
            assert_ne!(
                physical,
                crate::surreal::thing_from_record_id(&chunk.base.id)
            );
            let mut actual = exclusive
                .query_bind_checked(
                    "SELECT VALUE crypto::sha256(type::string($this)) FROM ONLY $id",
                    crate::bindings! { "id"=>physical },
                )
                .await?;
            let hash: Option<String> = actual.take(0)?;
            assert_eq!(
                hash,
                Some(hex::encode(Sha256::digest(native.to_string().as_bytes())))
            );
            source["id"] = json!(RecordId::new_v4(TableName::ChunkEmbedding).to_string());
            let collision = PairedEmbedding::from_json(&source.to_string())?;
            assert!(import_paired_embedding_batch(
                &exclusive,
                &bound,
                &"b".repeat(64),
                &manager,
                &[collision]
            )
            .await
            .is_err());
            assert_eq!(count(&exclusive).await?, 2);
            exclusive.initialize_journal_identity().await?;
            Ok(())
        })
        .await
}

#[tokio::test]
async fn native_fixed_global_source_has_separate_dispatch_and_exact_read_census(
) -> StorageResult<()> {
    let client = StorageClient::new_memory().await?;
    let digest = "a".repeat(64);
    let bound = digest.clone();
    client.with_transfer_barrier(&digest,move |exclusive| async move {
        exclusive.query_checked(include_str!("../../migrations/sql/039_private_reference_fence.surql")).await?;
        pair::initialize_transfer_schema(&exclusive).await?;
        let lineage=crate::historical_source_global::GlobalLineage { initial:crate::historical_source_pair_delta::SourceLineage {
            initial_snapshot_sha256:bound,initial_plan_sha256:"b".repeat(64) },source_space_id:"fixture".into(),target_space_id:"fixture".into() };
        let raw=serde_json::to_string_pretty(&json!({"id":"migration_history:fake_embedding_purge_v1","name":crate::fake_embedding_repair::RECEIPT_NAME,
            "checksum":crate::fake_embedding_repair::RECEIPT_CHECKSUM,"applied_at":"2026-01-02T03:04:05Z"})).map_err(|_| invalid("fixture"))?;
        crate::historical_source_global::import_original(&exclusive,lineage.clone(),&raw).await?;
        let current=crate::historical_source_global::read_current(&exclusive,&lineage).await?;
        assert_eq!(current.lexical.as_deref(),Some(raw.as_str()));
        assert_eq!(crate::historical_source_global::read_version(&exclusive,&lineage,&current.version_key).await?.lexical.as_deref(),Some(raw.as_str()));
        assert_eq!(count(&exclusive).await?,2);
        let mut response=exclusive.query_checked("SELECT * FROM migration_history:fake_embedding_purge_v1").await?;
        let rows:surrealdb::Value=response.take(0)?;
        assert_eq!(rows.into_inner(),Value::Array(surrealdb::sql::Array::default()));
        assert!(crate::historical_source_global::import_original(&exclusive,lineage.clone(),&raw).await.is_err());
        assert_eq!(count(&exclusive).await?,2);
        let lexical=format!("{raw} ");
        let first=global_batch(Some(raw.clone()),Some(lexical.clone()),&"c".repeat(64))?;
        let mut first_ids=Vec::new();
        for batch in [first.input.clone().prepare()?,global_batch(Some(lexical.clone()),None,&"d".repeat(64))?,global_batch(None,Some(lexical.clone()),&"e".repeat(64))?] {
            let effect=crate::historical_source_global::prepare_effect(&exclusive,&batch).await?.ok_or_else(|| invalid("global fixture"))?;
            let effects=crate::historical_source_pair_delta::PreparedSourceEffects { pairs:vec![effect],native:BTreeMap::new() };
            let prior=crate::historical_source_global::read_current(&exclusive,&lineage).await?;
            assert!(apply_source_fixture(&exclusive,&effects,true).await.is_err());
            assert_eq!(crate::historical_source_global::read_current(&exclusive,&lineage).await?.version_key,prior.version_key);
            apply_source_fixture(&exclusive,&effects,false).await?;
            let now=crate::historical_source_global::read_current(&exclusive,&lineage).await?;
            assert_eq!(now.lexical,batch.input.source_control.as_ref().and_then(|change| change.after.clone()));
            if first_ids.is_empty() { first_ids=effects.pairs[0].effects.iter().map(|effect| effect.id.clone()).collect(); }
        }
        assert_eq!(count(&exclusive).await?,5);
        assert_eq!(crate::historical_source_global::replay_identities(&exclusive,&first,&first_ids).await?,first_ids);
        assert_eq!(crate::historical_source_global::read_version(&exclusive,&lineage,&current.version_key).await?.lexical.as_deref(),Some(raw.as_str()));
        exclusive.initialize_journal_identity().await?;
        Ok(())
    }).await
}

fn source_batch(
    original: &PairedTransferRecord,
    before: Option<String>,
    after: Option<String>,
    kind: crate::historical_delta::HistoricalChangeKind,
    cut: &str,
) -> StorageResult<crate::historical_delta::PreparedDeltaBatch> {
    use crate::historical_source_pair_delta::{HistoricalSourceDelta, SourceLineage};
    let declaration = HistoricalSourceDelta {
        id: original.record().id().clone(),
        kind,
        before,
        after,
        destructive_intent: matches!(
            kind,
            crate::historical_delta::HistoricalChangeKind::Remove
                | crate::historical_delta::HistoricalChangeKind::SoftDelete
        ),
    };
    let prepared = declaration.prepare("fixture")?;
    crate::historical_delta::HistoricalDeltaBatch {
        version: 2,
        migration_id: "c".repeat(64),
        source_space_id: "fixture".into(),
        space_id: "fixture".into(),
        before_snapshot_sha256: "a".repeat(64),
        after_snapshot_sha256: cut.into(),
        planner_delta_sha256: "d".repeat(64),
        batch_ordinal: 0,
        previous_batch_receipt: None,
        expected_epoch: "fixture".into(),
        rows: if prepared.typed_equal {
            Vec::new()
        } else {
            vec![prepared.typed]
        },
        embeddings: Vec::new(),
        retained_controls: Vec::new(),
        source_rows: vec![declaration],
        source_embeddings: Vec::new(),
        source_control: None,
        source_lineage: Some(SourceLineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
        }),
    }
    .prepare()
}

async fn apply_source_fixture(
    client: &StorageClient,
    effects: &crate::historical_source_pair_delta::PreparedSourceEffects,
    rollback: bool,
) -> StorageResult<()> {
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    let mut bindings = BTreeMap::new();
    pair::append_preimages_sql(&mut sql, &mut bindings, &effects.pairs)?;
    for (index, (id, image)) in effects.native.iter().enumerate() {
        if image.unchanged() {
            continue;
        }
        bindings.insert(
            format!("native_id_{index}"),
            Value::Thing(crate::surreal::thing_from_record_id(id)),
        );
        if let Some(after) = &image.after {
            bindings.insert(format!("native_after_{index}"), after.clone());
            writeln!(
                sql,
                "{} $native_id_{index} CONTENT $native_after_{index};",
                if image.before.is_some() {
                    "UPDATE"
                } else {
                    "CREATE"
                }
            )
            .map_err(|_| invalid("fixture SQL formatting"))?;
        } else {
            writeln!(sql, "DELETE $native_id_{index};")
                .map_err(|_| invalid("fixture SQL formatting"))?;
        }
    }
    pair::append_transitions_sql(&mut sql, &mut bindings, "fixture", &effects.pairs)?;
    if rollback {
        sql.push_str("THROW 'synthetic_pair_rollback';");
    }
    sql.push_str("COMMIT TRANSACTION;");
    client.query_bind_checked(&sql, bindings).await?;
    Ok(())
}

#[tokio::test]
// One ordered source-only/remove/recreate/replay scenario with all rollback assertions.
#[allow(clippy::too_many_lines)]
async fn native_source_only_remove_recreate_and_historical_replay_are_bound() -> StorageResult<()> {
    use crate::historical_delta::HistoricalChangeKind;
    use crate::historical_source_pair_delta::{prepare_effects, replay_identities};
    let client = StorageClient::new_memory().await?;
    let bound = "a".repeat(64);
    client
        .with_transfer_barrier(&bound.clone(), move |exclusive| async move {
            exclusive
                .query_checked(include_str!(
                    "../../migrations/sql/039_private_reference_fence.surql"
                ))
                .await?;
            pair::initialize_transfer_schema(&exclusive).await?;
            let original = entity()?;
            let initial = original.initial_version(&bound, &"b".repeat(64))?;
            import_paired_batch(
                &exclusive,
                &bound,
                &"b".repeat(64),
                std::slice::from_ref(&original),
            )
            .await?;
            let after = format!("{} ", original.original());
            let change = source_batch(
                &original,
                Some(original.original().into()),
                Some(after.clone()),
                HistoricalChangeKind::Update,
                &"c".repeat(64),
            )?;
            let effects = prepare_effects(&exclusive, &change, &change.native_rows).await?;
            assert!(effects
                .native
                .values()
                .all(crate::historical_source_pair_delta::SourceNativeImages::unchanged));
            let receipt_ids: Vec<_> = effects
                .pairs
                .iter()
                .flat_map(|pair| pair.effects.iter().map(|effect| effect.id.clone()))
                .collect();
            assert!(apply_source_fixture(&exclusive, &effects, true)
                .await
                .is_err());
            assert_eq!(
                read_current_source(&exclusive, &initial.lineage)
                    .await?
                    .version_key,
                initial.version_key()?
            );
            assert_eq!(count(&exclusive).await?, 2);
            let revision = guard_revision(&exclusive).await?;
            apply_source_fixture(&exclusive, &effects, false).await?;
            assert_eq!(
                guard_revision(&exclusive).await?,
                revision + 2,
                "only version CREATE and head UPDATE"
            );
            let changed = read_current_source(&exclusive, &initial.lineage).await?;
            assert_eq!(changed.lexical.as_deref(), Some(after.as_str()));
            let remove = source_batch(
                &original,
                Some(after.clone()),
                None,
                HistoricalChangeKind::Remove,
                &"d".repeat(64),
            )?;
            let removal = prepare_effects(&exclusive, &remove, &remove.native_rows).await?;
            apply_source_fixture(&exclusive, &removal, false).await?;
            let removed = read_current_source(&exclusive, &initial.lineage).await?;
            assert_eq!(removed.state, pair::SourceState::Removed);
            assert!(removed.lexical.is_none());
            let recreate = source_batch(
                &original,
                None,
                Some(after.clone()),
                HistoricalChangeKind::Create,
                &"e".repeat(64),
            )?;
            let recreation = prepare_effects(&exclusive, &recreate, &recreate.native_rows).await?;
            apply_source_fixture(&exclusive, &recreation, false).await?;
            assert_eq!(count(&exclusive).await?, 5);
            assert_eq!(
                read_current_source(&exclusive, &initial.lineage)
                    .await?
                    .lexical
                    .as_deref(),
                Some(after.as_str())
            );
            // Replay selects the immutable declared version even after two newer heads.
            assert_eq!(
                replay_identities(&exclusive, &change, &change.native_rows, &[], &receipt_ids)
                    .await?,
                receipt_ids
            );
            assert!(apply_source_fixture(&exclusive, &effects, false)
                .await
                .is_err());
            assert_eq!(
                read_historical_source(&exclusive, &initial.lineage, &initial.version_key()?)
                    .await?
                    .lexical
                    .as_deref(),
                Some(original.original())
            );
            // Losing an explicitly required predecessor never grants a fresh lineage.
            let predecessor = surrealdb::sql::Thing::from((
                pair::TABLE,
                surrealdb::sql::Id::String(removed.version_key),
            ));
            exclusive
                .query_bind_checked("DELETE $id", crate::bindings! { "id"=>predecessor })
                .await?;
            let declared: Vec<_> = recreation
                .pairs
                .iter()
                .flat_map(|pair| pair.effects.iter().map(|effect| effect.id.clone()))
                .collect();
            assert!(replay_identities(
                &exclusive,
                &recreate,
                &recreate.native_rows,
                &[],
                &declared
            )
            .await
            .is_err());
            exclusive.initialize_journal_identity().await?;
            Ok(())
        })
        .await
}

fn global_batch(
    before: Option<String>,
    after: Option<String>,
    cut: &str,
) -> StorageResult<crate::historical_delta::PreparedDeltaBatch> {
    use crate::historical_delta::{
        retained_control_fingerprint, HistoricalDeltaBatch, HistoricalRetainedControlDelta,
    };
    let typed_before = before.as_deref().map(strict_json).transpose()?;
    let typed_after = after.as_deref().map(strict_json).transpose()?;
    let retained_controls = if typed_before == typed_after {
        Vec::new()
    } else {
        vec![HistoricalRetainedControlDelta {
            before_fingerprint: typed_before
                .as_ref()
                .map(retained_control_fingerprint)
                .transpose()?,
            after_fingerprint: typed_after
                .as_ref()
                .map(retained_control_fingerprint)
                .transpose()?,
            before: typed_before,
            after: typed_after,
        }]
    };
    HistoricalDeltaBatch {
        version: 2,
        migration_id: "c".repeat(64),
        source_space_id: "fixture".into(),
        space_id: "fixture".into(),
        before_snapshot_sha256: "a".repeat(64),
        after_snapshot_sha256: cut.into(),
        planner_delta_sha256: "d".repeat(64),
        batch_ordinal: 0,
        previous_batch_receipt: None,
        expected_epoch: "fixture".into(),
        rows: Vec::new(),
        embeddings: Vec::new(),
        retained_controls,
        source_rows: Vec::new(),
        source_embeddings: Vec::new(),
        source_control: Some(
            crate::historical_source_global::HistoricalSourceControlDelta { before, after },
        ),
        source_lineage: Some(crate::historical_source_pair_delta::SourceLineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
        }),
    }
    .prepare()
}

#[tokio::test]
async fn tombstone_paired_transfer_retains_source_native_and_refuses_unpaired_or_invalid_links(
) -> StorageResult<()> {
    use elephant_types::records::Event;
    let client = StorageClient::new_memory().await?;
    let digest = "a".repeat(64);
    let bound = digest.clone();
    client.with_transfer_barrier(&digest,move |exclusive|async move {
        exclusive.query_checked(include_str!("../../migrations/sql/039_private_reference_fence.surql")).await?;
        pair::initialize_transfer_schema(&exclusive).await?;
        let mut raw=entity()?.json()?;
        raw["deleted_at"]=json!(chrono::Utc::now());
        // Use the complete lexical row, retaining vector and unknown fields.
        raw["name_embedding"]=json!([-0.0,0.5]);
        raw["name_embedding_model"]=json!("historical-model");
        raw["name_embedding_text_hash"]=json!("historical-hash");
        raw["unclassified"]=json!({"private":"never a placeholder field"});
        let original=PairedTransferRecord::from_json("entity",&serde_json::to_string_pretty(&raw).map_err(|_|invalid("fixture"))?)?;
        import_paired_batch(&exclusive,&bound,&"b".repeat(64),std::slice::from_ref(&original)).await?;
        let mut event=Event::new(BaseFields::new(RecordId::new_v4(TableName::Event),"fixture".into(),"original".into()),"history",vec![],vec![Link::new(RecordId::new_v4(TableName::Source))])?;
        event.base.subjects=vec![Link::new(original.record().id().clone()),Link::new(original.record().id().clone())];
        let strict=TransferRecord::Event(event.clone());
        assert!(super::import_batch(&exclusive,&bound,std::slice::from_ref(&strict)).await.is_err());
        let paired=PairedTransferRecord::from_json("event",&serde_json::to_string_pretty(&event).map_err(|_|invalid("fixture"))?)?;
        import_paired_batch(&exclusive,&bound,&"b".repeat(64),std::slice::from_ref(&paired)).await?;
        let version=paired.initial_version(&bound,&"b".repeat(64))?;
        assert_eq!(read_current_source(&exclusive,&version.lineage).await?.lexical.as_deref(),Some(paired.original()));
        let mut row=exclusive.query_bind_checked("SELECT * FROM ONLY $id",crate::bindings!{"id"=>crate::surreal::thing_from_record_id(paired.record().id())}).await?;
        let actual:surrealdb::Value=row.take(0)?;
        assert_eq!(actual.into_inner().to_string(),paired.native()?.to_string());
        let original_version=original.initial_version(&bound,&"b".repeat(64))?;
        assert_eq!(read_current_source(&exclusive,&original_version.lineage).await?.lexical.as_deref(),Some(original.original()));
        for defect in ["missing","wrong_space","non_entity"] {
            let mut invalid_event=event.clone();invalid_event.base.id=RecordId::new_v4(TableName::Event);
            match defect {
                "missing"=>invalid_event.base.subjects=vec![Link::new(RecordId::new_v4(TableName::Entity))],
                "wrong_space"=>invalid_event.base.space_id="other".into(),
                _=>invalid_event.base.subjects=vec![Link::new(RecordId::new_v4(TableName::Doc))],
            }
            let row=PairedTransferRecord::from_json("event",&serde_json::to_string(&invalid_event).map_err(|_|invalid("fixture"))?)?;
            assert!(import_paired_batch(&exclusive,&bound,&"b".repeat(64),&[row]).await.is_err(),"{defect}");
        }
        exclusive.initialize_journal_identity().await?;
        Ok(())
    }).await
}
