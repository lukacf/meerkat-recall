//! Indexed candidates are checked against their complete typed support payload.
use super::*;
use crate::canonical_commit::{support_key, SourceEffectSupport};
use crate::historical_adoption::HistoricalUnknownOwnership;

const MAX_SUPPORTS_PER_RECORD: usize = 4096;

#[derive(Deserialize)]
struct SupportRow {
    physical_id: String,
    space_id: String,
    source_id: String,
    source_revision: String,
    record_id: String,
    independent: bool,
    #[serde(default)]
    record_fingerprint: Option<String>,
    #[serde(default)]
    historical_unknown: Option<HistoricalUnknownOwnership>,
    #[serde(default)]
    state: Option<SourceEffectSupport>,
    payload: String,
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

impl SupportRow {
    fn validate(self, space: &str, record: &RecordId) -> StorageResult<SourceEffectSupport> {
        let support: SourceEffectSupport = decode_payload(&self.payload)?;
        let key = support_key(space, &support.source_id, &support.source_revision, record);
        if (self.physical_id != format!("source_effect_support:{key}")
            && self.physical_id != control_thing("source_effect_support", &key).to_string())
            || self.space_id != space
            || support.space_id != space
            || self.record_id != record.to_string()
            || support.record_id != *record
            || self.source_id != support.source_id.to_string()
            || self.source_revision != support.source_revision
            || self.independent != support.independent
            || self.historical_unknown != support.historical_unknown
            || self.state.is_some_and(|state| state != support)
            || self
                .record_fingerprint
                .as_ref()
                .is_some_and(|fp| fp != &support.record_fingerprint)
            || support.source_id.table() != TableName::Source
            || support.source_revision.is_empty()
            || !Uuid::parse_str(&support.record_fingerprint).is_ok_and(|fp| {
                fp.get_version_num() == 5
                    && fp.get_variant() == uuid::Variant::RFC4122
                    && fp.to_string() == support.record_fingerprint
            })
            || support.historical_unknown.as_ref().is_some_and(|history| {
                support.independent
                    || support.last_commit_id.as_deref() != Some(history.commit_id.as_str())
                    || !valid_digest(&history.snapshot_sha256)
                    || !valid_digest(&history.plan_id)
            })
            || support.historical_origin.as_ref().is_some_and(|origin| {
                support.historical_unknown.is_some()
                    || !valid_digest(&origin.snapshot_sha256)
                    || !valid_digest(&origin.plan_id)
            })
        {
            return Err(integrity("source support identity or projection differs"));
        }
        Ok(support)
    }
}

impl SourcePublicationRepository {
    async fn support_nonce(&self) -> StorageResult<String> {
        // fn::recall_support_index_fence_valid, evaluated with built-ins only:
        // a custom function makes SurrealDB run the statement as a write
        // transaction, so every support lookup committed (and appended to the
        // write-ahead log) just to read this row.
        #[derive(Deserialize)]
        struct Fence {
            fields: i64,
            exact_id: bool,
            exact_space: bool,
            nonce_uuid: bool,
            support_nonce: Option<serde_json::Value>,
        }
        let mut result = self.client.query_checked(
            "SELECT object::len($this) AS fields, \
                 id = canonical_epoch:['recall_source_support_index',1] AS exact_id, \
                 space_id = '__recall_source_support_index__' AS exact_space, \
                 IF type::is::string(support_nonce) THEN string::is::uuid(support_nonce) ELSE false END AS nonce_uuid, \
                 support_nonce \
             FROM ONLY canonical_epoch:['recall_source_support_index',1];"
        ).await?;
        let row: Option<Fence> = result
            .take(0)
            .map_err(|_| integrity("support index fence invalid"))?;
        let row = row.ok_or_else(|| integrity("support index fence migration required"))?;
        let nonce = match row.support_nonce {
            Some(serde_json::Value::String(nonce))
                if row.fields == 3 && row.exact_id && row.exact_space && row.nonce_uuid =>
            {
                nonce
            }
            _ => return Err(integrity("support index fence invalid")),
        };
        if Uuid::parse_str(&nonce).is_err() {
            return Err(integrity("support index fence invalid"));
        }
        Ok(nonce)
    }

    async fn validated_support_nonce(&self) -> StorageResult<String> {
        // The cache belongs to this client, which is bound to one store,
        // namespace and database; the nonce is the support version of every
        // space in it. Only a complete pass under an unchanged nonce is cached.
        let mut cached = self.client.support_validation.lock().await;
        let nonce = self.support_nonce().await?;
        if cached.as_ref() == Some(&nonce) {
            return Ok(nonce);
        }
        // One bounded paginated validation per mutation nonce, not per node.
        // Query by physical key without the untrusted projections as filters.
        let mut total = 0usize;
        self.scan_support_rows(|_, row| {
            let payload: SourceEffectSupport = decode_payload(&row.payload)?;
            row.validate(&payload.space_id, &payload.record_id)?;
            total += 1;
            if total > 4_000_000 {
                return Err(integrity("source support corpus validation bound"));
            }
            Ok(())
        })
        .await?;
        if self.support_nonce().await? != nonce {
            return Err(conflict("source support changed during validation"));
        }
        *cached = Some(nonce.clone());
        drop(cached);
        Ok(nonce)
    }

    /// Visit every `source_effect_support` row once, in record key order.
    /// Each page is a range read of the keys after the previous page's last
    /// row, so no page scans or sorts the whole table; every row must follow
    /// the previous one in that order (no repeat, no step back).
    async fn scan_support_rows(
        &self,
        mut visit: impl FnMut(&Thing, SupportRow) -> StorageResult<()>,
    ) -> StorageResult<()> {
        const PAGE: usize = 256;
        let mut last: Option<Thing> = None;
        loop {
            let range = Thing::from((
                "source_effect_support",
                surrealdb::sql::Id::Range(Box::new(surrealdb::sql::IdRange {
                    beg: last.as_ref().map_or(std::ops::Bound::Unbounded, |thing| {
                        std::ops::Bound::Excluded(thing.id.clone())
                    }),
                    end: std::ops::Bound::Unbounded,
                })),
            ));
            let mut result = self
                .client
                .query_bind_checked(
                    &format!("SELECT *,type::string(id) AS physical_id FROM $range LIMIT {PAGE};"),
                    crate::bindings! {"range"=>range},
                )
                .await?;
            let rows: Vec<SupportRow> = result
                .take(0)
                .map_err(|_| integrity("source support row invalid"))?;
            let count = rows.len();
            for row in rows {
                let physical: Thing = row
                    .physical_id
                    .parse()
                    .map_err(|()| integrity("source support physical identity invalid"))?;
                if physical.tb != "source_effect_support"
                    || last.as_ref().is_some_and(|prior| physical <= *prior)
                {
                    return Err(integrity("source support scan out of key order"));
                }
                visit(&physical, row)?;
                last = Some(physical);
            }
            if count < PAGE {
                return Ok(());
            }
        }
    }

    /// The same bounded, indexed lookups as support_for_record, under one
    /// support nonce. Only used inside a versioned household read. Separate
    /// equalities keep the composite index seek and the per-record bound.
    pub(crate) async fn household_support(
        &self,
        space: &str,
        ids: &[RecordId],
    ) -> StorageResult<std::collections::BTreeMap<RecordId, Vec<SourceEffectSupport>>> {
        use std::fmt::Write as _;
        let nonce = self.validated_support_nonce().await?;
        let mut answers = std::collections::BTreeMap::new();
        for chunk in ids.chunks(64) {
            let mut sql = String::new();
            let mut bindings = crate::bindings! {"space"=>space};
            for (index, id) in chunk.iter().enumerate() {
                let name = format!("record{index}");
                write!(sql, "SELECT *, type::string(id) AS physical_id FROM source_effect_support WITH INDEX source_support_space_record WHERE space_id=$space AND record_id=${name} LIMIT 4097;")
                    .map_err(|_| integrity("invalid support query"))?;
                bindings.insert(name, id.to_string().into());
            }
            let mut result = self.client.query_bind_checked(&sql, bindings).await?;
            for (index, id) in chunk.iter().enumerate() {
                let rows: Vec<SupportRow> = result
                    .take(index)
                    .map_err(|_| integrity("source support row invalid"))?;
                answers.insert(id.clone(), validate_rows(space, id, rows)?);
            }
        }
        if self.support_nonce().await? != nonce {
            return Err(conflict("source support changed during lookup"));
        }
        Ok(answers)
    }

    /// Exact record candidates, bounded before payload allocation and validated
    /// against physical identity and all authority projections. This method
    /// does not replace current head/receipt/evidence checks in read eligibility.
    pub async fn support_for_record(
        &self,
        space: &str,
        record: &RecordId,
    ) -> StorageResult<Vec<SourceEffectSupport>> {
        let rows: Vec<SupportRow> = if let Some(store) = self.client.embedded_store() {
            store
                .source_support_rows(space, &record.to_string(), MAX_SUPPORTS_PER_RECORD)
                .await?
                .into_iter()
                .map(|(key, mut row)| {
                    if row.get("id").and_then(serde_json::Value::as_str) != Some(key.as_str()) {
                        return Err(integrity("source support physical identity differs"));
                    }
                    row["physical_id"] = key.into();
                    serde_json::from_value(row).map_err(|_| integrity("source support row invalid"))
                })
                .collect::<StorageResult<_>>()?
        } else {
            let nonce = self.validated_support_nonce().await?;
            let mut result = self.client.query_bind_checked(
                "SELECT *, type::string(id) AS physical_id FROM source_effect_support WITH INDEX source_support_space_record WHERE space_id=$space AND record_id=$record LIMIT 4097;",
                crate::bindings! {"space"=>space,"record"=>record.to_string()},
            ).await?;
            let rows = result
                .take(0)
                .map_err(|_| integrity("source support row invalid"))?;
            if self.support_nonce().await? != nonce {
                return Err(conflict("source support changed during lookup"));
            }
            rows
        };
        validate_rows(space, record, rows)
    }
}

fn validate_rows(
    space: &str,
    record: &RecordId,
    rows: Vec<SupportRow>,
) -> StorageResult<Vec<SourceEffectSupport>> {
    if rows.len() > MAX_SUPPORTS_PER_RECORD {
        return Err(integrity("source support record exceeds lookup bound"));
    }
    rows.into_iter()
        .map(|row| row.validate(space, record))
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]
    use super::*;
    use serde_json::json;

    fn support() -> SourceEffectSupport {
        SourceEffectSupport {
            space_id: "s".into(),
            source_id: "source:00000000-0000-4000-8000-000000000001"
                .parse()
                .unwrap(),
            source_revision: "r1".into(),
            record_id: "doc_node:00000000-0000-4000-8000-000000000001"
                .parse()
                .unwrap(),
            historical_origin: None,
            historical_unknown: None,
            independent: false,
            record_fingerprint: stable_key(&["original row"]),
            last_commit_id: Some("commit".into()),
        }
    }
    fn row(support: &SourceEffectSupport) -> serde_json::Value {
        json!({"physical_id":format!("source_effect_support:{}",support_key(&support.space_id,&support.source_id,&support.source_revision,&support.record_id)),"space_id":support.space_id,"source_id":support.source_id.to_string(),"source_revision":support.source_revision,"record_id":support.record_id.to_string(),"independent":support.independent,"payload":encode_payload(support).unwrap()})
    }
    #[test]
    fn support_candidates_preserve_normal_and_historical_authority_and_refuse_mismatch() {
        let mut support = support();
        for historical in [false, true] {
            if historical {
                support.historical_unknown = Some(HistoricalUnknownOwnership {
                    snapshot_sha256: "a".repeat(64),
                    plan_id: "b".repeat(64),
                    commit_id: "commit".into(),
                });
            }
            let mut original = row(&support);
            original["historical_unknown"] =
                serde_json::to_value(&support.historical_unknown).unwrap();
            assert_eq!(
                serde_json::from_value::<SupportRow>(original.clone())
                    .unwrap()
                    .validate("s", &support.record_id)
                    .unwrap(),
                support
            );
            for field in [
                "physical_id",
                "source_id",
                "source_revision",
                "record_id",
                "space_id",
            ] {
                let mut corrupted = original.clone();
                corrupted[field] = "wrong".into();
                assert!(
                    serde_json::from_value::<SupportRow>(corrupted)
                        .unwrap()
                        .validate("s", &support.record_id)
                        .is_err(),
                    "{field}"
                );
            }
            let mut corrupted = original.clone();
            corrupted["independent"] = true.into();
            assert!(serde_json::from_value::<SupportRow>(corrupted)
                .unwrap()
                .validate("s", &support.record_id)
                .is_err());
            if historical {
                let mut corrupted = original;
                corrupted
                    .as_object_mut()
                    .unwrap()
                    .remove("historical_unknown");
                assert!(serde_json::from_value::<SupportRow>(corrupted)
                    .unwrap()
                    .validate("s", &support.record_id)
                    .is_err());
            }
        }
    }
    async fn put(client: &StorageClient, support: &SourceEffectSupport, bad_projection: bool) {
        let key = support_key(
            &support.space_id,
            &support.source_id,
            &support.source_revision,
            &support.record_id,
        );
        let mut value = row(support);
        value.as_object_mut().unwrap().remove("physical_id");
        if bad_projection {
            value["source_revision"] = "different".into();
        }
        if let Some(store) = client.embedded_store() {
            value["id"] = format!("source_effect_support:{key}").into();
            store
                .mutate(|tx| {
                    tx.upsert_extension_row("source_effect_support", value)?;
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            client
                .query_bind_checked(
                    "UPSERT $id CONTENT $value;",
                    crate::bindings! {
                        "id"=>control_thing("source_effect_support",&key),
                        "value"=>crate::surreal::json_to_surreal(value).unwrap(),
                    },
                )
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original native client and repository custody alive through every corruption/refusal/readback assertion and final scenario teardown."
    )]
    async fn support_exact_backend_lookup_rejects_payload_projection_drift() {
        for embedded in [true, false] {
            let client = super::super::tests::client(embedded).await;
            if !embedded {
                client
                    .query_checked(include_str!(
                        "../../migrations/sql/046_source_support_index_fence.surql"
                    ))
                    .await
                    .unwrap();
            }
            let repository = SourcePublicationRepository::new(client.clone());
            let mut wanted = support();
            wanted.space_id = "business-a".into();
            put(&client, &wanted, false).await;
            let mut foreign = wanted.clone();
            foreign.space_id = "foreign".into();
            put(&client, &foreign, false).await;
            let mut unrelated = wanted.clone();
            unrelated.record_id = "doc_node:00000000-0000-4000-8000-000000000002"
                .parse()
                .unwrap();
            put(&client, &unrelated, false).await;
            assert_eq!(
                repository
                    .support_for_record("business-a", &wanted.record_id)
                    .await
                    .unwrap(),
                vec![wanted.clone()]
            );
            if !embedded {
                let missing = RecordId::new_v4(TableName::DocNode);
                let batch = repository
                    .household_support(
                        "business-a",
                        &[
                            wanted.record_id.clone(),
                            missing.clone(),
                            unrelated.record_id.clone(),
                        ],
                    )
                    .await
                    .unwrap();
                assert_eq!(batch[&wanted.record_id], vec![wanted.clone()]);
                assert_eq!(batch[&unrelated.record_id], vec![unrelated.clone()]);
                assert!(batch[&missing].is_empty());
                let key = support_key(
                    &wanted.space_id,
                    &wanted.source_id,
                    &wanted.source_revision,
                    &wanted.record_id,
                );
                client.query_bind_checked("UPDATE $id SET record_id=$wrong;",crate::bindings!{
                    "id"=>control_thing("source_effect_support",&key),"wrong"=>unrelated.record_id.to_string()
                }).await.unwrap();
                assert!(repository
                    .household_support("business-a", std::slice::from_ref(&wanted.record_id))
                    .await
                    .is_err());
                // Previously cached wanted candidate must not vanish into the
                // empty-support fallback after moving only the projection.
                assert!(repository
                    .support_for_record("business-a", &wanted.record_id)
                    .await
                    .is_err());
                put(&client, &wanted, false).await;
            }
            put(&client, &wanted, true).await;
            assert!(repository
                .support_for_record("business-a", &wanted.record_id)
                .await
                .is_err());
            put(&client, &wanted, false).await;
            assert_eq!(
                repository
                    .support_for_record("business-a", &wanted.record_id)
                    .await
                    .unwrap(),
                vec![wanted]
            );
        }
    }
    /// The support nonce read with built-ins only answers exactly as the
    /// replaced fn::recall_support_index_fence_valid read (then the same UUID
    /// parse) for a valid fence, every malformed shape and an absent row.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture clients and guards alive through assertions and scope teardown."
    )]
    #[expect(
        clippy::items_after_statements,
        reason = "Keep local oracle imports beside their test phase."
    )]
    async fn support_nonce_without_a_custom_function_equals_the_fence_function() {
        let client = native_support_client().await;
        let repo = SourcePublicationRepository::new(client.clone());
        async fn old(client: &StorageClient) -> Result<String, String> {
            #[derive(Deserialize)]
            struct Nonce {
                support_nonce: String,
            }
            let mut result = client
                .query_checked("SELECT IF fn::recall_support_index_fence_valid($this) THEN support_nonce ELSE NONE END AS support_nonce FROM ONLY canonical_epoch:['recall_source_support_index',1];")
                .await
                .map_err(|e| e.to_string())?;
            let row: Option<Nonce> = result
                .take(0)
                .map_err(|_| integrity("support index fence invalid").to_string())?;
            let row =
                row.ok_or_else(|| integrity("support index fence migration required").to_string())?;
            if Uuid::parse_str(&row.support_nonce).is_err() {
                return Err(integrity("support index fence invalid").to_string());
            }
            Ok(row.support_nonce)
        }
        let id = "canonical_epoch:['recall_source_support_index',1]";
        let space = "'__recall_source_support_index__'";
        let uuid = "'5c7e8d2a-0f1b-4c3d-9e8f-123456789abc'";
        let cases = [
            ("valid", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: {uuid} }};")),
            ("extra field", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: {uuid}, extra: 1 }};")),
            ("wrong space", format!("UPSERT {id} CONTENT {{ space_id: 'other', support_nonce: {uuid} }};")),
            ("missing space", format!("UPSERT {id} CONTENT {{ support_nonce: {uuid}, other: 1 }};")),
            ("non-uuid nonce", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: 'not-a-uuid' }};")),
            ("braced uuid", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: '{{5c7e8d2a-0f1b-4c3d-9e8f-123456789abc}}' }};")),
            ("urn uuid", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: 'urn:uuid:5c7e8d2a-0f1b-4c3d-9e8f-123456789abc' }};")),
            ("simple uuid", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: '5c7e8d2a0f1b4c3d9e8f123456789abc' }};")),
            ("numeric nonce", format!("UPSERT {id} CONTENT {{ space_id: {space}, support_nonce: 42 }};")),
            ("missing nonce", format!("UPSERT {id} CONTENT {{ space_id: {space}, other: 1 }};")),
            ("absent", format!("DELETE {id};")),
        ];
        let mut valid = 0;
        for (label, sql) in cases {
            client.query_checked(&sql).await.unwrap();
            let new = repo.support_nonce().await.map_err(|e| e.to_string());
            assert_eq!(new, old(&client).await, "{label}");
            valid += usize::from(new.is_ok());
        }
        // The valid fence and the braced, URN and simple UUID forms, which
        // both checks accept.
        assert_eq!(valid, 4);
    }

    async fn native_support_client() -> StorageClient {
        let client = StorageClient::new_memory().await.unwrap();
        client
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .unwrap();
        client
    }

    /// `n` supports of distinct records in two spaces.
    async fn put_many(client: &StorageClient, n: usize) -> Vec<SourceEffectSupport> {
        let mut all = Vec::new();
        for i in 0..n {
            let mut support = support();
            support.space_id = if i % 3 == 0 { "space-a" } else { "space-b" }.into();
            support.record_id = format!("doc_node:{}", Uuid::new_v4()).parse().unwrap();
            put(client, &support, false).await;
            all.push(support);
        }
        all
    }

    /// Validation reads every support row exactly once, in the order
    /// `ORDER BY id` gives, across page boundaries.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    #[expect(
        clippy::items_after_statements,
        reason = "Keep the local row decoding oracle beside its query."
    )]
    async fn support_validation_reads_every_row_once_in_key_order() {
        let client = native_support_client().await;
        let repository = SourcePublicationRepository::new(client.clone());
        let supports = put_many(&client, 3 * 256 + 17).await;
        let mut scanned = Vec::new();
        repository
            .scan_support_rows(|physical, _| {
                scanned.push(physical.to_string());
                Ok(())
            })
            .await
            .unwrap();
        #[derive(Deserialize)]
        struct Id {
            physical_id: String,
        }
        let mut result = client
            .query_checked(
                "SELECT id, type::string(id) AS physical_id FROM source_effect_support ORDER BY id;",
            )
            .await
            .unwrap();
        let ordered: Vec<Id> = result.take(0).unwrap();
        let ordered: Vec<String> = ordered.into_iter().map(|row| row.physical_id).collect();
        assert_eq!(scanned.len(), supports.len());
        assert_eq!(scanned, ordered);
        // The validated corpus serves exact lookups.
        assert_eq!(
            repository
                .support_for_record(&supports[5].space_id, &supports[5].record_id)
                .await
                .unwrap(),
            vec![supports[5].clone()]
        );
        assert!(client.support_validation.lock().await.is_some());
    }

    /// A pass that fails on any row caches nothing, and a support change
    /// after a cached pass forces a new complete pass.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    async fn a_failed_or_superseded_validation_is_never_reused() {
        let client = native_support_client().await;
        let repository = SourcePublicationRepository::new(client.clone());
        let supports = put_many(&client, 300).await;
        put(&client, &supports[290], true).await;
        // A lookup of an unrelated record still fails: the corpus is invalid.
        assert!(repository
            .support_for_record(&supports[3].space_id, &supports[3].record_id)
            .await
            .is_err());
        assert!(client.support_validation.lock().await.is_none());
        put(&client, &supports[290], false).await;
        assert!(repository
            .support_for_record(&supports[3].space_id, &supports[3].record_id)
            .await
            .is_ok());
        let cached = client.support_validation.lock().await.clone().unwrap();
        // A later corruption changes the nonce, so the cached pass is not reused.
        put(&client, &supports[7], true).await;
        assert_ne!(repository.support_nonce().await.unwrap(), cached);
        assert!(repository
            .support_for_record(&supports[3].space_id, &supports[3].record_id)
            .await
            .is_err());
        assert_eq!(
            client.support_validation.lock().await.as_deref(),
            Some(cached.as_str())
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original native client and repository custody alive through every corruption/refusal/readback assertion and final scenario teardown."
    )]
    async fn global_support_fence_cannot_collide_with_same_named_tenant() {
        let client = StorageClient::new_memory().await.unwrap();
        client
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .unwrap();
        let repository = SourcePublicationRepository::new(client.clone());
        let before = repository.support_nonce().await.unwrap();
        client
            .query_checked(
                "CREATE source:tenant_fixture SET space_id='recall_source_support_index';",
            )
            .await
            .unwrap();
        let epoch = crate::canonical_commit::CanonicalRepository::new(client.clone())
            .observe_epoch("recall_source_support_index")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(repository.support_nonce().await.unwrap(), before);
        let mut support = support();
        support.space_id = "recall_source_support_index".into();
        put(&client, &support, false).await;
        assert_ne!(repository.support_nonce().await.unwrap(), before);
        assert_ne!(
            crate::canonical_commit::CanonicalRepository::new(client.clone())
                .observe_epoch("recall_source_support_index")
                .await
                .unwrap()
                .as_deref(),
            Some(epoch.as_str())
        );
        assert_eq!(
            repository
                .support_for_record("recall_source_support_index", &support.record_id)
                .await
                .unwrap(),
            vec![support]
        );
        let after_support = repository.support_nonce().await.unwrap();
        client
            .query_checked("UPDATE source:tenant_fixture SET marker=true;")
            .await
            .unwrap();
        assert_eq!(repository.support_nonce().await.unwrap(), after_support);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original native client and repository custody alive through every corruption/refusal/readback assertion and final scenario teardown."
    )]
    async fn restored_epoch_rotation_preserves_disjoint_support_fence_and_rejects_corruption(
    ) -> StorageResult<()> {
        let client = StorageClient::new_memory().await?;
        client
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await?;
        let repository = SourcePublicationRepository::new(client.clone());
        let canonical = crate::canonical_commit::CanonicalRepository::new(client.clone());
        // Both valid string tenant names remain disjoint from the array control.
        let spaces = [
            "ordinary",
            "recall_source_support_index",
            "__recall_source_support_index__",
        ];
        let mut original = Vec::new();
        for space in spaces {
            original.push(canonical.epoch(space).await?);
        }
        let nonce = repository.support_nonce().await?;
        repository.rotate_canonical_epochs().await?;
        assert_ne!(repository.support_nonce().await?, nonce);
        let mut rotated = Vec::new();
        for (space, before) in spaces.into_iter().zip(original) {
            let after = canonical.current_epoch(space).await?;
            assert_ne!(after, before);
            rotated.push(after);
        }
        // The exact production shape validator, not a field-only projection,
        // is used by support_nonce above. A fourth field must remain an error.
        client
            .query_checked(
                "UPDATE canonical_epoch:['recall_source_support_index',1] SET epoch='unexpected';",
            )
            .await?;
        assert!(repository.support_nonce().await.is_err());
        let before = support_fence_image(&client).await?;
        assert!(repository.rotate_canonical_epochs().await.is_err());
        assert_eq!(support_fence_image(&client).await?, before);
        for (space, before) in spaces.into_iter().zip(rotated) {
            assert_eq!(canonical.current_epoch(space).await?, before);
        }
        // An absent global support control stays absent while actual tenants rotate;
        // this fixture retains the 046 validator function.
        client
            .query_checked("DELETE canonical_epoch:['recall_source_support_index',1];")
            .await?;
        let before = canonical.current_epoch("ordinary").await?;
        repository.rotate_canonical_epochs().await?;
        assert_ne!(canonical.current_epoch("ordinary").await?, before);
        assert_eq!(support_fence_image(&client).await?, None);
        Ok(())
    }

    async fn support_fence_image(client: &StorageClient) -> StorageResult<Option<String>> {
        let mut response = client.query_checked(
            "LET $row = (SELECT * FROM ONLY canonical_epoch:['recall_source_support_index',1]); RETURN IF $row = NONE THEN NONE ELSE type::string($row) END;"
        ).await?;
        response
            .take::<Option<String>>(1)
            .map_err(|_| integrity("support fence fixture projection invalid"))
    }
}
