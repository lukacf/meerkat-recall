//! Test support: a repository point lookup by record access matches exactly
//! the row the replaced `FROM <table> WHERE id = $id AND space_id = $space_id
//! AND deleted_at IS NONE` query matched, and does not iterate the table.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use crate::StorageClient;
use elephant_types::RecordId;

/// The id the replaced table query returns for `id` in `space`, if any.
async fn table_query_match(
    client: &StorageClient,
    table: &str,
    id: &RecordId,
    space: &str,
) -> Option<String> {
    let mut response = client
        .query_bind(
            &format!("SELECT VALUE string::concat(meta::tb(id), ':', meta::id(id)) FROM {table} WHERE id = $id AND space_id = $space_id AND deleted_at IS NONE"),
            crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => space },
        )
        .await
        .unwrap();
    let rows: Vec<String> = response.take(0).unwrap();
    rows.into_iter().next()
}

async fn plan(client: &StorageClient, sql: &str, id: &RecordId) -> String {
    let mut response = client
        .query_bind(
            &format!("{sql} EXPLAIN FULL"),
            crate::bindings! { "id" => crate::surreal::thing_from_record_id(id), "space_id" => "s" },
        )
        .await
        .unwrap();
    let rows: surrealdb::Value = response.take(0).unwrap();
    rows.to_string()
}

/// For every id and space, `got(id, space)` (the repository's `get`) returns
/// the row the replaced query matches; `ids` must hold at least one live row
/// in space "s". The new form's plan reads the record; the old one scans.
pub async fn check<F, Fut>(client: &StorageClient, table: &str, ids: &[RecordId], got: F)
where
    F: Fn(RecordId, &'static str) -> Fut,
    Fut: std::future::Future<Output = Option<RecordId>>,
{
    let mut live = 0;
    for id in ids {
        for space in ["s", "other"] {
            let expected = table_query_match(client, table, id, space).await;
            // meta::id renders uuid keys without dashes.
            let actual = got(id.clone(), space)
                .await
                .map(|id| id.to_string().replace('-', ""));
            let expected = expected.map(|id| id.replace('-', ""));
            assert_eq!(actual, expected, "{table} {id} {space}");
            live += usize::from(actual.is_some());
        }
    }
    assert!(live >= 1, "{table}: no live row in the fixture");
    let old = plan(
        client,
        &format!(
            "SELECT * FROM {table} WHERE id = $id AND space_id = $space_id AND deleted_at IS NONE"
        ),
        &ids[0],
    )
    .await;
    let new = plan(client, &format!("SELECT * FROM $id WHERE space_id = $space_id AND deleted_at IS NONE AND meta::tb(id) = '{table}'"), &ids[0]).await;
    // The old form scans the table or a whole space's index range; the new
    // one reads the one record.
    assert!(!old.contains("Iterate Thing"), "{table}: {old}");
    assert!(
        new.contains("Iterate Thing")
            && !new.contains("Iterate Table")
            && !new.contains("Iterate Index"),
        "{table}: {new}"
    );
}
