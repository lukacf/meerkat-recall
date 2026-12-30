//! Batched fence reads: one query per chunk of rows returns, for every row,
//! exactly what the per-row read returns (present, absent, another space,
//! soft-deleted, past a chunk boundary), on both backends. Synthetic rows only.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]
use super::historical_support_tests::put;
use super::*;
use crate::Repository;

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new_memory().await
    }
    .unwrap();
    if !embedded {
        for sql in [
            include_str!("../../migrations/sql/031_source_publication.surql"),
            include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
        ] {
            client.query_checked(sql).await.unwrap();
        }
    }
    client
}

#[tokio::test]
async fn batched_control_payloads_equal_per_row_reads() {
    for embedded in [false, true] {
        let client = client(embedded).await;
        let owner = RecordId::new_v4(TableName::Source);
        let table = "source_commit_receipt";
        // 600 rows in space "s" (past one chunk), every third one absent.
        let mut keys = Vec::new();
        for index in 0..600 {
            let key = format!("row-{index:04}");
            if index % 3 != 0 {
                put(
                    &client,
                    table,
                    &key,
                    &serde_json::json!({ "n": index }),
                    &owner,
                )
                .await;
            }
            keys.push(key);
        }
        // A row of another space under a wanted key, and a repeated key.
        put(
            &client,
            table,
            "other-space",
            &serde_json::json!({ "n": -1 }),
            &owner,
        )
        .await;
        if let Some(store) = client.embedded_store() {
            store
                .mutate(|tx| {
                    tx.upsert_extension_row(
                        table,
                        serde_json::json!({"id": format!("{table}:other-space"), "space_id": "t", "source_id": owner.to_string(), "payload": "x"}),
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            client
                .query_bind_checked(
                    "UPDATE $id SET space_id = 't';",
                    crate::bindings! { "id" => crate::source_publication::control_thing(table, "other-space") },
                )
                .await
                .unwrap();
        }
        keys.push("other-space".into());
        keys.push("row-0001".into());
        let publication = SourcePublicationRepository::new(client.clone());
        let batched = publication
            .read_control_payloads_fresh(table, "s", &keys)
            .await
            .unwrap();
        let mut single = Vec::new();
        for key in &keys {
            single.push(
                publication
                    .read_control_payload_fresh(table, key, "s")
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(batched, single, "{embedded}");
        assert_eq!(
            batched.iter().filter(|payload| payload.is_some()).count(),
            401,
            "{embedded}"
        );
        assert!(
            batched[600].is_none() && batched[601].is_some(),
            "{embedded}"
        );
        // A late insertion for an absent key in the second chunk must
        // invalidate the response, even when the first chunk is unchanged.
        for insert in [false, true] {
            let result = Box::pin(with_read_fence(client.clone(), async {
                let first = prefetch_payloads(&client, table, "s", &keys).await.unwrap();
                assert_eq!(first, single);
                if insert {
                    put(
                        &client,
                        table,
                        "row-0597",
                        &serde_json::json!({"n":597}),
                        &owner,
                    )
                    .await;
                }
            }))
            .await;
            if insert {
                assert!(matches!(result, Err(crate::StorageError::Conflict(_))));
            } else {
                result.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn batched_sources_equal_per_row_gets() {
    for embedded in [false, true] {
        let client = client(embedded).await;
        let repository = SourceRepository::new(client.clone());
        let mut ids = Vec::new();
        for index in 0..600 {
            let id = RecordId::new_v4(TableName::Source);
            if index % 4 != 0 {
                let space = if index % 4 == 1 { "other" } else { "s" };
                repository
                    .create(elephant_types::records::Source::new(
                        BaseFields::new(id.clone(), space.into(), "fixture".into()),
                        elephant_types::records::SourceType::Manual,
                        format!("source {index}"),
                    ))
                    .await
                    .unwrap();
                if index % 4 == 3 {
                    repository.delete(space, &id).await.unwrap();
                }
            }
            ids.push(id);
        }
        ids.push(ids[2].clone());
        let batched = repository.get_many_fresh("s", &ids).await.unwrap();
        let mut single = Vec::new();
        for id in &ids {
            single.push(repository.get("s", id).await.unwrap());
        }
        let batched: Vec<Option<elephant_types::records::Source>> =
            batched.into_iter().map(Result::unwrap).collect();
        assert_eq!(batched, single, "{embedded}");
        // Present only for index % 4 == 2 (space "s", live), and the repeat.
        assert_eq!(
            batched.iter().filter(|source| source.is_some()).count(),
            151,
            "{embedded}"
        );
    }
}
