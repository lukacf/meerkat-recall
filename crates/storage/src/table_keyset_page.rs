//! One page of a table in record-id order, after an optional cursor.
//!
//! `FROM type::table($table) WHERE id > $after ORDER BY cursor LIMIT n` reads,
//! filters and sorts the whole table for every page, so walking a table is
//! quadratic in its size. A record range from the cursor iterates only the keys
//! it returns. Scalar ids (number, string, uuid) have the same physical and
//! semantic order; any other id keeps the original ordered query for that page,
//! as the bulk import's fingerprint walk does.
use crate::{StorageClient, StorageError, StorageResult};
use std::collections::BTreeMap;
use std::ops::Bound;
use surrealdb::sql::{Array, Id, IdRange, Thing, Value};

const fn scalar(id: &Id) -> bool {
    matches!(id, Id::Number(_) | Id::String(_) | Id::Uuid(_))
}

/// The record range after `cursor`, or `None` when the cursor id is complex.
fn range_after(table: &str, cursor: Option<&Thing>) -> Option<Value> {
    cursor.is_none_or(|thing| scalar(&thing.id)).then(|| {
        Value::Thing(Thing::from((
            table.to_owned(),
            Id::Range(Box::new(IdRange {
                beg: cursor.map_or(Bound::Unbounded, |thing| Bound::Excluded(thing.id.clone())),
                end: Bound::Unbounded,
            })),
        )))
    })
}

/// `fields` must select the record id as `cursor`.
pub async fn page(
    client: &StorageClient,
    table: &str,
    fields: &str,
    cursor: Option<&Thing>,
    limit: usize,
) -> StorageResult<Array> {
    if let Some(range) = range_after(table, cursor) {
        let rows = rows(
            client,
            &format!("SELECT {fields} FROM $range LIMIT {limit}"),
            BTreeMap::from([("range".to_owned(), range)]),
        )
        .await?;
        // A page that reaches a complex id is requeried whole in semantic order.
        if !rows.0.iter().any(|row| {
            matches!(row, Value::Object(fields)
                if matches!(fields.get("cursor"), Some(Value::Thing(thing)) if !scalar(&thing.id)))
        }) {
            return Ok(rows);
        }
    }
    let predicate = if cursor.is_some() {
        " WHERE id > $after"
    } else {
        ""
    };
    rows(
        client,
        &format!(
            "SELECT {fields} FROM type::table($table){predicate} ORDER BY cursor LIMIT {limit}"
        ),
        BTreeMap::from([
            ("table".to_owned(), Value::from(table.to_owned())),
            (
                "after".to_owned(),
                cursor.cloned().map_or(Value::None, Value::Thing),
            ),
        ]),
    )
    .await
}

#[derive(serde::Deserialize)]
struct LegacyKey {
    id: Thing,
    eligible: bool,
}

// Check both directions of the join. A matching native row can have a
// nonmatching string key, and a matching string key can have a native row
// that was absent from the filtered page.
fn legacy_page_keys<T>(
    table: &str,
    legacy: Vec<LegacyKey>,
    rows: &[T],
    physical_id: impl Fn(&T) -> &Thing,
    cursor: Option<&elephant_types::RecordId>,
    limit: usize,
) -> StorageResult<(Array, Array)> {
    let mut keys = BTreeMap::new();
    for key in legacy {
        let id = crate::surreal::record_id_from_thing(&key.id)
            .map_err(|e| StorageError::DataIntegrityError(e.to_string()))?;
        if cursor.is_none_or(|after| &id > after) && keys.insert(id, key).is_some() {
            return Err(StorageError::DataIntegrityError(format!(
                "Duplicate logical {table} ID"
            )));
        }
    }
    for row in rows {
        let id = crate::surreal::record_id_from_thing(physical_id(row))
            .map_err(|e| StorageError::DataIntegrityError(e.to_string()))?;
        if keys.contains_key(&id) {
            return Err(StorageError::DataIntegrityError(format!(
                "Duplicate logical {table} ID"
            )));
        }
    }
    let mut ids = Array::default();
    let mut twins = Array::default();
    for (id, key) in keys.into_iter().filter(|(_, key)| key.eligible).take(limit) {
        ids.push(Value::Thing(key.id));
        twins.push(Value::Thing(crate::surreal::thing_from_record_id(&id)));
    }
    Ok((ids, twins))
}

pub enum LogicalTable<'a> {
    Assertions { predicate: Option<&'a str> },
    Entities,
    IdentityCandidates,
}

/// Lists active rows by their public UUID, including older string-encoded physical keys.
pub async fn logical_id_page<T: serde::de::DeserializeOwned>(
    client: &StorageClient,
    selection: LogicalTable<'_>,
    projection: &str,
    space_id: &str,
    limit: usize,
    cursor: Option<&elephant_types::RecordId>,
    physical_id: impl Fn(&T) -> &Thing,
) -> StorageResult<Vec<T>> {
    use std::ops::Bound::{Excluded, Included};

    if limit == 0 {
        return Ok(Vec::new());
    }
    let (table, predicate) = match selection {
        LogicalTable::Assertions { predicate } => ("assertion", predicate),
        LogicalTable::Entities => ("entity", None),
        LogicalTable::IdentityCandidates => ("identity_candidate", None),
    };
    let uuid_key = |id: uuid::Uuid| Id::Uuid(id.into());
    let range = |beg, end| Thing::from((table, Id::Range(Box::new(IdRange { beg, end }))));
    let native = range(
        cursor.map_or_else(
            || Included(uuid_key(uuid::Uuid::nil())),
            |id| Excluded(uuid_key(id.id())),
        ),
        Included(uuid_key(uuid::Uuid::max())),
    );
    // Older stores can have UUIDs encoded as strings, including wrapper or
    // simple forms. Their physical order differs from the public RecordId
    // order. Scan only those keys, then fetch at most one page of old rows.
    let strings = range(
        Included(Id::String(String::new())),
        Included(Id::String(char::MAX.to_string())),
    );
    // Retain even nonmatching legacy keys for collision checks. A predicate
    // must not make two active physical records with one public ID unambiguous.
    let active = "space_id = $space_id AND deleted_at IS NONE";
    let matches = if predicate.is_some() {
        "string::contains(predicate_raw, $predicate)"
    } else {
        "true"
    };
    let sql = format!(
        "SELECT {projection} FROM $native WHERE {active} AND {matches} LIMIT {limit};
         SELECT id, {matches} AS eligible FROM $strings WHERE {active}"
    );
    let mut response = client
        .query_bind_checked(
            &sql,
            crate::bindings! {
                "native" => native,
                "strings" => strings,
                "predicate" => predicate.unwrap_or_default(),
                "space_id" => space_id
            },
        )
        .await?;
    let mut rows: Vec<T> = response
        .take(0)
        .map_err(|e| StorageError::QueryError(format!("Invalid {table} page: {e}")))?;
    let legacy: Vec<LegacyKey> = response
        .take(1)
        .map_err(|e| StorageError::QueryError(format!("Invalid {table} keys: {e}")))?;
    if !legacy.is_empty() {
        let (ids, twins) = legacy_page_keys(table, legacy, &rows, &physical_id, cursor, limit)?;
        if !ids.is_empty() {
            let sql = format!(
                "SELECT {projection} FROM $ids WHERE {active} AND {matches};
                 SELECT VALUE id FROM $twins WHERE {active} LIMIT 1"
            );
            let mut response = client
                .query_bind_checked(
                    &sql,
                    crate::bindings! {
                        "ids" => ids,
                        "twins" => twins,
                        "predicate" => predicate.unwrap_or_default(),
                        "space_id" => space_id
                    },
                )
                .await?;
            let duplicates: Vec<Thing> = response.take(1).map_err(|e| {
                StorageError::QueryError(format!("Invalid native {table} keys: {e}"))
            })?;
            if !duplicates.is_empty() {
                return Err(StorageError::DataIntegrityError(format!(
                    "Duplicate logical {table} ID"
                )));
            }
            let old_rows: Vec<T> = response.take(0).map_err(|e| {
                StorageError::QueryError(format!("Invalid legacy {table} page: {e}"))
            })?;
            rows.extend(old_rows);
        }
    }
    let mut keyed = rows
        .into_iter()
        .map(|row| {
            let id = crate::surreal::record_id_from_thing(physical_id(&row))
                .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?;
            Ok((id, row))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if keyed.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(StorageError::DataIntegrityError(format!(
            "Duplicate logical {table} ID"
        )));
    }
    Ok(keyed.into_iter().take(limit).map(|(_, row)| row).collect())
}

async fn rows(
    client: &StorageClient,
    sql: &str,
    bindings: BTreeMap<String, Value>,
) -> StorageResult<Array> {
    let mut response = client.query_bind_checked(sql, bindings).await?;
    let raw: surrealdb::Value = response
        .take(0)
        .map_err(|error| StorageError::DataIntegrityError(format!("table page: {error}")))?;
    match raw.into_inner() {
        Value::Array(rows) => Ok(rows),
        _ => Err(StorageError::DataIntegrityError(
            "table page is not an array".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    const FIELDS: &str = "id AS cursor,crypto::sha256(type::string($this)) AS sha256";

    async fn walk(client: &StorageClient, table: &str, limit: usize) -> Vec<(Thing, Value)> {
        let mut cursor: Option<Thing> = None;
        let mut out = Vec::new();
        loop {
            let rows = page(client, table, FIELDS, cursor.as_ref(), limit)
                .await
                .unwrap();
            if rows.is_empty() {
                return out;
            }
            for row in rows.0 {
                let Value::Object(fields) = row else {
                    panic!("row")
                };
                let Some(Value::Thing(id)) = fields.get("cursor").cloned() else {
                    panic!("cursor")
                };
                assert!(
                    cursor.as_ref().is_none_or(|last| last < &id),
                    "cursor did not advance"
                );
                out.push((id.clone(), fields.get("sha256").cloned().unwrap()));
                cursor = Some(id);
            }
        }
    }

    async fn ordered(client: &StorageClient, table: &str) -> Vec<(Thing, Value)> {
        let all = rows(
            client,
            &format!("SELECT {FIELDS} FROM type::table($table) ORDER BY cursor"),
            BTreeMap::from([("table".to_owned(), Value::from(table.to_owned()))]),
        )
        .await
        .unwrap();
        all.0
            .into_iter()
            .map(|row| {
                let Value::Object(fields) = row else {
                    panic!("row")
                };
                let Some(Value::Thing(id)) = fields.get("cursor").cloned() else {
                    panic!("cursor")
                };
                (id, fields.get("sha256").cloned().unwrap())
            })
            .collect()
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    async fn pages_equal_one_ordered_scan_for_scalar_and_complex_ids() {
        let client = StorageClient::new_memory().await.unwrap();
        // Scalar ids of three kinds, then array ids mixing integers and floats,
        // whose physical order is not their semantic order.
        client
            .query_checked(
                "FOR $i IN 0..300 { CREATE type::thing('scalar_probe', $i) SET n = $i; \
                 CREATE type::thing('scalar_probe', string::concat('s', <string>$i)) SET n = $i; }; \
                 FOR $i IN 0..40 { CREATE type::thing('scalar_probe', rand::uuid::v4()) SET n = $i; }; \
                 FOR $i IN 0..150 { CREATE type::thing('complex_probe', [$i]) SET n = $i; \
                 CREATE type::thing('complex_probe', [$i + 0.5]) SET n = $i; };",
            )
            .await
            .unwrap();
        for table in ["scalar_probe", "complex_probe"] {
            let expected = ordered(&client, table).await;
            assert_eq!(
                expected.len(),
                if table == "scalar_probe" { 640 } else { 300 }
            );
            assert_eq!(walk(&client, table, 7).await, expected, "{table}");
            assert_eq!(walk(&client, table, 256).await, expected, "{table}");
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Preserve the original client and guard lifetime through this operation and its teardown."
    )]
    async fn scalar_cursors_iterate_a_record_range_not_the_table() {
        let client = StorageClient::new_memory().await.unwrap();
        client
            .query_checked("CREATE scalar_probe:a SET n = 1; CREATE scalar_probe:b SET n = 2;")
            .await
            .unwrap();
        let after = Thing::from(("scalar_probe", Id::String("a".into())));
        for cursor in [None, Some(&after)] {
            let range = range_after("scalar_probe", cursor).unwrap();
            let explain = rows(
                &client,
                &format!("SELECT {FIELDS} FROM $range LIMIT 256 EXPLAIN"),
                BTreeMap::from([("range".to_owned(), range)]),
            )
            .await
            .unwrap()
            .to_string();
            assert!(explain.contains("Iterate Range"), "{explain}");
            assert!(!explain.contains("Iterate Table"), "{explain}");
        }
        let complex = Thing::from((
            "scalar_probe",
            Id::Array(Array::from(vec![Value::from("k"), Value::from(1)])),
        ));
        assert!(range_after("scalar_probe", Some(&complex)).is_none());
    }
}
