//! Private scheduling position for an existing-store identity sweep. Only
//! ordinal positions are durable. No names, record IDs or model evidence go
//! into the lifecycle-retained control table.
use crate::{StorageClient, StorageError, StorageResult};
use elephant_types::{RecordId, TableName};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt::Write as _;

const TABLE: &str = "outbox_checkpoint";
// Keep each ordinal in the original payload-free checkpoint shape. Older
// native-history readers validate its exact fields, including seq/updated_at.
pub(crate) const CONSUMERS: [&str; 5] = [
    "__recall_identity_discovery_v1.left",
    "__recall_identity_discovery_v1.right",
    "__recall_identity_discovery_v1.pair",
    "__recall_identity_discovery_v1.pending",
    "__recall_identity_discovery_v1.prefer_discovery",
];

/// Position in the diagonal traversal of two ordered entity pages and in the
/// independent pending-candidate pass. Resetting it only repeats discovery.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryPosition {
    /// Offset of the first page in the space's ordered physical entity IDs.
    pub left: usize,
    /// Offset of the second page.
    pub right: usize,
    /// Next pair in the current window.
    pub pair: usize,
    /// Offset in the ordered physical candidate IDs.
    pub pending: usize,
    /// Reserve discovery after a single-slot pass entirely spent on rechecks.
    #[serde(default)]
    pub prefer_discovery: bool,
}

impl DiscoveryPosition {
    fn ordinals(&self) -> [usize; 5] {
        [
            self.left,
            self.right,
            self.pair,
            self.pending,
            usize::from(self.prefer_discovery),
        ]
    }
}

#[derive(Deserialize)]
struct Checkpoint {
    space_id: String,
    consumer: String,
    seq: usize,
}

fn decode(space: &str, rows: Vec<Checkpoint>) -> StorageResult<DiscoveryPosition> {
    if rows.is_empty() {
        return Ok(DiscoveryPosition::default());
    }
    let invalid =
        || StorageError::DataIntegrityError("invalid identity discovery checkpoint".into());
    let mut ordinals = [None; 5];
    for row in rows {
        let i = CONSUMERS
            .iter()
            .position(|&name| name == row.consumer)
            .ok_or_else(invalid)?;
        if row.space_id != space || ordinals[i].replace(row.seq).is_some() {
            return Err(invalid());
        }
    }
    let [Some(left), Some(right), Some(pair), Some(pending), Some(prefer)] = ordinals else {
        return Err(invalid());
    };
    if left > right || prefer > 1 {
        return Err(invalid());
    }
    Ok(DiscoveryPosition {
        left,
        right,
        pair,
        pending,
        prefer_discovery: prefer == 1,
    })
}
fn row_keys(space: &str) -> [String; 5] {
    CONSUMERS.map(|name| crate::outbox_checkpoint_repository::key(space, name))
}

fn embedded_position(
    tx: &crate::embedded::EmbeddedMutation<'_>,
    space: &str,
    keys: &[String; 5],
) -> StorageResult<DiscoveryPosition> {
    let mut rows = Vec::new();
    for key in keys {
        if let Some(value) = tx.extension_row_by_key(TABLE, &format!("{TABLE}:{key}"))? {
            rows.push(
                serde_json::from_value(value)
                    .map_err(|error| StorageError::DataIntegrityError(error.to_string()))?,
            );
        }
    }
    decode(space, rows)
}

/// Read the private cursor, starting at the first page on an existing store.
///
/// # Errors
/// A malformed control row or mismatched owner is a storage error.
pub async fn position(client: &StorageClient, space: &str) -> StorageResult<DiscoveryPosition> {
    let keys = row_keys(space);
    if let Some(store) = client.embedded_store() {
        return store.mutate(|tx| embedded_position(tx, space, &keys)).await;
    }
    let ids = keys
        .iter()
        .map(|key| {
            surrealdb::sql::Value::Thing(crate::source_publication::control_thing(TABLE, key))
        })
        .collect::<Vec<_>>();
    let mut response = client
        .query_bind_checked(
            "SELECT consumer,seq,space_id FROM $ids",
            crate::bindings! {"ids" => surrealdb::sql::Value::Array(ids.into())},
        )
        .await?;
    let rows = response
        .take(0)
        .map_err(|e| StorageError::DataIntegrityError(format!("identity scan position: {e}")))?;
    decode(space, rows)
}

/// Advance all ordinals together after publication. A second sweeper that
/// already moved the position wins. Each decision still revalidates both endpoints.
///
/// # Errors
/// Propagates storage transaction or serialization failures.
pub async fn advance(
    client: &StorageClient,
    space: &str,
    prior: &DiscoveryPosition,
    next: &DiscoveryPosition,
) -> StorageResult<()> {
    if prior == next {
        return Ok(());
    }
    let keys = row_keys(space);
    if let Some(store) = client.embedded_store() {
        return store
            .mutate(|tx| {
                if &embedded_position(tx, space, &keys)? != prior {
                    return Ok(());
                }
                let now = chrono::Utc::now();
                for ((key, name), seq) in keys.iter().zip(CONSUMERS).zip(next.ordinals()) {
                    let row = serde_json::json!({
                        "id": format!("{TABLE}:{key}"),
                        "space_id": space,
                        "consumer": name,
                        "seq": seq,
                        "updated_at": now
                    });
                    tx.upsert_extension_row(TABLE, row)?;
                }
                Ok(())
            })
            .await;
    }
    let mut sql = String::from("BEGIN TRANSACTION; ");
    let mut bindings =
        crate::bindings! {"space"=>space,"initial"=>prior==&DiscoveryPosition::default()};
    let mut checks = Vec::new();
    let mut writes = String::new();
    let previous = prior.ordinals();
    let desired = next.ordinals();
    for (i, key) in keys.iter().enumerate() {
        let _ = write!(
            sql,
            "LET $r{i}=SELECT consumer,seq,space_id FROM ONLY $id{i}; "
        );
        checks.push(format!(
            "(($r{i} IS NONE AND $initial) OR \
              ($r{i}.space_id = $space AND $r{i}.consumer = $name{i} AND $r{i}.seq = $prior{i}))"
        ));
        let _ = write!(
            writes,
            "UPSERT $id{i} SET space_id=$space, consumer=$name{i}, seq=$next{i}, updated_at=time::now(); "
        );
        bindings.insert(
            format!("id{i}"),
            crate::source_publication::control_thing(TABLE, key).into(),
        );
        bindings.insert(format!("name{i}"), CONSUMERS[i].into());
        bindings.insert(format!("prior{i}"), previous[i].into());
        bindings.insert(format!("next{i}"), desired[i].into());
    }
    let _ = write!(
        sql,
        "IF {} {{ {writes} }}; COMMIT TRANSACTION;",
        checks.join(" AND ")
    );
    client.query_bind_checked(&sql, bindings).await?;
    Ok(())
}

/// Fetch one ordered window of candidate or entity IDs before hydrating
/// selected rows. Tombstones consume one position just like live rows.
///
/// # Errors
/// Rejects invalid tables, oversized pages and malformed stored record IDs.
pub async fn ids(
    client: &StorageClient,
    table: TableName,
    space: &str,
    offset: usize,
    limit: usize,
) -> StorageResult<Vec<RecordId>> {
    if !matches!(table, TableName::Entity | TableName::IdentityCandidate) || limit > 128 {
        return Err(StorageError::DataIntegrityError(
            "invalid identity scan window".into(),
        ));
    }
    if let Some(store) = client.embedded_store() {
        return store
            .identity_discovery_ids(table, space, offset, limit)
            .await;
    }
    let mut response = client.query_bind_checked(
        &format!("SELECT VALUE id FROM {table} WHERE space_id=$space ORDER BY id LIMIT {limit} START {offset}"),
        crate::bindings! {"space"=>space},
    ).await?;
    let ids: Vec<surrealdb::sql::Thing> = response.take(0).map_err(|error| {
        StorageError::DataIntegrityError(format!("identity scan page: {error}"))
    })?;
    ids.iter()
        .map(|id| {
            crate::surreal::record_id_from_thing(id)
                .map_err(|e| StorageError::DataIntegrityError(e.to_string()))
        })
        .collect()
}

/// Active exact normalized display-name hits, newest first. Only scheduling
/// IDs cross this boundary. The reviewer checks current type, name and policy.
///
/// # Errors
/// Propagates storage and ID decoding failures.
pub async fn name_ids(
    client: &StorageClient,
    space: &str,
    names: &[String],
) -> StorageResult<Vec<RecordId>> {
    #[derive(Deserialize)]
    struct Hit {
        entity_id: RecordId,
    }
    if names.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(store) = client.embedded_store() {
        return store.identity_name_ids(space, names).await;
    }
    let mut response = client
        .query_bind_checked(
            "SELECT string::concat('entity:', meta::id(id)) AS entity_id, created_at FROM entity
         WHERE space_id=$space AND deleted_at IS NONE AND status='active'
         AND string::lowercase(array::join(string::words(display_name), ' ')) IN $names
         ORDER BY created_at DESC, entity_id ASC",
            crate::bindings! {"space"=>space, "names"=>names.to_vec()},
        )
        .await?;
    let hits: Vec<Hit> = response
        .take(0)
        .map_err(|error| StorageError::QueryError(format!("identity anchor hits: {error}")))?;
    Ok(hits.into_iter().map(|hit| hit.entity_id).collect())
}

/// Bounded incident evidence before row decoding. A restricted or changed
/// row consumes a position without supplying content to the dossier.
///
/// # Errors
/// Rejects invalid tables and unreadable record IDs.
pub async fn evidence_ids(
    client: &StorageClient,
    table: TableName,
    space: &str,
    a: &RecordId,
    b: &RecordId,
) -> StorageResult<Vec<RecordId>> {
    let fields = match table {
        TableName::Rel => ["in", "out"],
        TableName::Assertion => ["subject_entity", "object_entity"],
        _ => {
            return Err(StorageError::DataIntegrityError(
                "invalid identity evidence table".into(),
            ))
        }
    };
    let limit = 20;
    if let Some(store) = client.embedded_store() {
        return store.identity_evidence_ids(table, space, a, b, limit).await;
    }
    let [left, right] = fields;
    let mut response = client.query_bind_checked(
        &format!("SELECT VALUE id FROM {table} WHERE space_id=$space AND deleted_at IS NONE AND (`{left}` IN [$a,$b] OR `{right}` IN [$a,$b]) ORDER BY id LIMIT {limit}"),
        crate::bindings! {"space"=>space,"a"=>crate::surreal::thing_from_record_id(a),"b"=>crate::surreal::thing_from_record_id(b)}
    ).await?;
    let ids: Vec<surrealdb::sql::Thing> = response
        .take(0)
        .map_err(|e| StorageError::DataIntegrityError(format!("identity evidence page: {e}")))?;
    ids.iter()
        .map(|id| {
            crate::surreal::record_id_from_thing(id)
                .map_err(|e| StorageError::DataIntegrityError(e.to_string()))
        })
        .collect()
}

/// Return pairs that already have a durable live nomination or decision.
///
/// # Errors
/// Propagates storage errors or invalid stored IDs.
pub async fn pairs_on_file(
    client: &StorageClient,
    space: &str,
    pairs: &[(RecordId, RecordId)],
    decided_only: bool,
) -> StorageResult<HashSet<(String, String)>> {
    if pairs.len() > 64 {
        return Err(StorageError::DataIntegrityError(
            "oversized identity pair window".into(),
        ));
    }
    if let Some(store) = client.embedded_store() {
        let keys = pairs
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        return store
            .identity_pairs_on_file(space, &keys, decided_only)
            .await;
    }
    if pairs.is_empty() {
        return Ok(HashSet::new());
    }
    let status = if decided_only {
        " AND status != 'pending'"
    } else {
        ""
    };
    let mut bindings = crate::bindings! { "space" => space };
    let mut query = String::new();
    for (i, (a, b)) in pairs.iter().enumerate() {
        let _ = write!(query,
            "SELECT VALUE id FROM identity_candidate WHERE space_id=$space AND deleted_at IS NONE{status}
             AND ((entity_a=$a{i} AND entity_b=$b{i}) OR (entity_b=$a{i} AND entity_a=$b{i})) LIMIT 1; "
        );
        bindings.insert(
            format!("a{i}"),
            crate::surreal::thing_from_record_id(a).into(),
        );
        bindings.insert(
            format!("b{i}"),
            crate::surreal::thing_from_record_id(b).into(),
        );
    }
    let mut response = client.query_bind_checked(&query, bindings).await?;
    let mut found = HashSet::new();
    for (i, (a, b)) in pairs.iter().enumerate() {
        let ids: Vec<surrealdb::sql::Thing> = response.take(i).map_err(|error| {
            StorageError::DataIntegrityError(format!("identity pair lookup: {error}"))
        })?;
        if !ids.is_empty() {
            found.insert((a.to_string(), b.to_string()));
        }
    }
    Ok(found)
}
