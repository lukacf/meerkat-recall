//! Exact bounded reads of previously disclosed entity or assertion IDs.
use crate::{
    assertion_repository::{AssertionDb, ASSERTION_PROJECTION},
    entity_repository::{EntityDb, ENTITY_PROJECTION},
    StorageClient, StorageError, StorageResult,
};
use elephant_types::{
    records::{Assertion, Entity},
    RecordId, TableName,
};
use serde::de::DeserializeOwned;
use std::collections::BTreeSet;
use std::ops::Bound::Included;
use surrealdb::sql::{Array, Id, IdRange, Thing, Value};

/// Maximum number of previously disclosed records revalidated in a request.
pub const MAX_ROWS: usize = 100;

/// Authenticated encryption for client-held viewer state.
///
/// The independently retained journal already owns the store's private reference key. Derive a
/// distinct key per store, space and protocol. The reference key never leaves
/// storage, and issuing or opening a token does not write to the journal.
pub struct ViewerCursorKey(ring::aead::LessSafeKey);

impl ViewerCursorKey {
    /// Derive the viewer protocol key for this authenticated space.
    pub fn new(storage: &StorageClient, space: &str) -> StorageResult<Self> {
        use ring::{aead, hkdf};
        let journal = storage.erasure_journal()?;
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"recall/viewer-cursor/v1");
        let prk = salt.extract(journal.reference_key_bytes());
        let info = [journal.identity().as_bytes(), b"\0", space.as_bytes()];
        let key = prk
            .expand(&info, &aead::AES_256_GCM)
            .map_err(|_| crypto_error())?;
        Ok(Self(aead::LessSafeKey::new(key.into())))
    }

    /// Seal opaque, authenticated state. A fresh nonce is generated for every seal.
    pub fn seal(&self, domain: &'static [u8], mut payload: Vec<u8>) -> StorageResult<Vec<u8>> {
        use ring::{
            aead,
            rand::{SecureRandom, SystemRandom},
        };
        let mut nonce = [0; aead::NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| crypto_error())?;
        self.0
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(domain),
                &mut payload,
            )
            .map_err(|_| crypto_error())?;
        let mut sealed = Vec::with_capacity(nonce.len() + payload.len());
        sealed.extend_from_slice(&nonce);
        sealed.extend_from_slice(&payload);
        Ok(sealed)
    }

    /// Open a token issued for the same protocol, store and space.
    pub fn open<'a>(&self, domain: &'static [u8], sealed: &'a mut [u8]) -> Option<&'a [u8]> {
        use ring::aead;
        let (nonce, ciphertext) = sealed.split_at_mut_checked(aead::NONCE_LEN)?;
        self.0
            .open_in_place(
                aead::Nonce::try_assume_unique_for_key(nonce).ok()?,
                aead::Aad::from(domain),
                ciphertext,
            )
            .ok()
            .map(|plaintext| &*plaintext)
    }
}

fn crypto_error() -> StorageError {
    StorageError::DataIntegrityError("Viewer cursor key unavailable".into())
}

fn validate(ids: &[RecordId], table: TableName) -> StorageResult<()> {
    if ids.len() > MAX_ROWS
        || ids.iter().any(|id| id.table() != table)
        || ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
    {
        return Err(StorageError::DataIntegrityError(
            "Invalid disclosed ID batch".into(),
        ));
    }
    Ok(())
}

// The public ID is logical. A legacy native string key may use any supported
// UUID spelling and wrapper. Restrict the string-key range and hydrate only
// matches. A collision, including one across the native/string partitions,
// must never silently become a disappearance or a replacement.
async fn native_rows<T: DeserializeOwned>(
    storage: &StorageClient,
    space: &str,
    table: TableName,
    ids: &[RecordId],
    projection: &str,
) -> StorageResult<Vec<T>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let native: Array = ids
        .iter()
        .map(|id| Value::Thing(crate::surreal::thing_from_record_id(id)))
        .collect();
    let mut spellings = Vec::new();
    for id in ids {
        let uuid = id.id();
        for spelling in [
            uuid.hyphenated().to_string(),
            uuid.simple().to_string(),
            uuid.braced().to_string(),
            uuid.urn().to_string(),
        ] {
            for raw in [spelling.clone(), format!("u'{spelling}'")] {
                spellings.push(Value::from(format!("⟨{raw}⟩")));
                spellings.push(Value::from(raw));
            }
        }
    }
    let legacy = Thing::from((
        table.to_string(),
        Id::Range(Box::new(IdRange {
            beg: Included(Id::String(String::new())),
            end: Included(Id::String(char::MAX.to_string())),
        })),
    ));
    let active = "space_id = $space AND deleted_at IS NONE";
    let limit = ids.len() + 1;
    let query = format!(
        "SELECT {projection} FROM $ids WHERE {active};
         SELECT {projection} FROM $legacy WHERE {active} AND string::lowercase(meta::id(id)) IN $spellings LIMIT {limit};"
    );
    let mut response = storage.query_bind_checked(&query, crate::bindings! {
        "space" => space, "ids" => native, "legacy" => legacy, "spellings" => Array::from(spellings)
    }).await?;
    let read_error = |e| StorageError::DataIntegrityError(format!("Invalid disclosed record: {e}"));
    let mut rows: Vec<T> = response.take(0).map_err(read_error)?;
    let older: Vec<T> = response.take(1).map_err(read_error)?;
    rows.extend(older);
    Ok(rows)
}

/// Return live entity candidates in logical ID order, plus the internal scan
/// continuation.
///
/// An embedded page can contain only tombstones. Its end key
/// still advances the scan before the API projects any rows to a reader.
pub async fn entity_directory_page(
    storage: &StorageClient,
    space: &str,
    cursor: Option<&RecordId>,
    limit: usize,
) -> StorageResult<crate::PaginatedResult<Entity>> {
    if !(1..=128).contains(&limit) {
        return Err(StorageError::DataIntegrityError(
            "Entity directory batch must contain 1 to 128 candidates".into(),
        ));
    }
    let (rows, end, scanned) = if let Some(store) = storage.embedded_store() {
        let ids = store
            .physical_record_ids_page(TableName::Entity, space, cursor, limit)
            .await?;
        let rows = store.get_many(space, &ids, false).await?;
        (rows, ids.last().cloned(), ids.len())
    } else {
        let rows = crate::table_keyset_page::logical_id_page(
            storage,
            crate::table_keyset_page::LogicalTable::Entities,
            ENTITY_PROJECTION,
            space,
            limit,
            cursor,
            |row: &EntityDb| &row.id,
        )
        .await?
        .into_iter()
        .map(Entity::try_from)
        .collect::<StorageResult<Vec<_>>>()?;
        let end = rows.last().map(|row| row.base.id.clone());
        let scanned = rows.len();
        (rows, end, scanned)
    };
    Ok(crate::PaginatedResult::new(
        rows,
        end.map(|id| id.to_string()),
        scanned == limit,
        0,
    ))
}

/// Fetch current source candidates for authorized entity reprojection.
pub async fn entities(
    storage: &StorageClient,
    space: &str,
    ids: &[RecordId],
) -> StorageResult<Vec<Entity>> {
    validate(ids, TableName::Entity)?;
    if let Some(store) = storage.embedded_store() {
        return store.get_many(space, ids, false).await;
    }
    native_rows::<EntityDb>(storage, space, TableName::Entity, ids, ENTITY_PROJECTION)
        .await?
        .into_iter()
        .map(Entity::try_from)
        .collect()
}

/// Fetch current source candidates for authorized assertion reprojection.
pub async fn assertions(
    storage: &StorageClient,
    space: &str,
    ids: &[RecordId],
) -> StorageResult<Vec<Assertion>> {
    validate(ids, TableName::Assertion)?;
    if let Some(store) = storage.embedded_store() {
        return store.get_many(space, ids, false).await;
    }
    native_rows::<AssertionDb>(
        storage,
        space,
        TableName::Assertion,
        ids,
        ASSERTION_PROJECTION,
    )
    .await?
    .into_iter()
    .map(Assertion::try_from)
    .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::{StorageBackendKind, StorageConfig};

    #[tokio::test]
    async fn viewer_disclosure_seal_reopens_only_under_original_journal_space_and_domain() {
        let directory = tempfile::tempdir().unwrap();
        for backend in [
            StorageBackendKind::ElephantDb,
            StorageBackendKind::SurrealDb,
        ] {
            let config = StorageConfig {
                backend,
                ..StorageConfig::default()
            };
            let journal = directory.path().join(format!("{backend:?}"));
            let open =
                || StorageClient::new_with_durability(config.clone(), None, Some(journal.clone()));
            let original = open().await.unwrap();
            let key = ViewerCursorKey::new(&original, "a").unwrap();
            let mut token = key.seal(b"receipt", b"hidden baseline".to_vec()).unwrap();
            drop(original);
            let reopened = open().await.unwrap();
            let original_key = ViewerCursorKey::new(&reopened, "a").unwrap();
            let other_space = ViewerCursorKey::new(&reopened, "b").unwrap();
            drop(reopened);
            let unrelated = StorageClient::new_embedded().await.unwrap();
            let other_store = ViewerCursorKey::new(&unrelated, "a").unwrap();
            drop(unrelated);
            assert!(other_store.open(b"receipt", &mut token.clone()).is_none());
            assert!(other_space.open(b"receipt", &mut token.clone()).is_none());
            assert!(original_key.open(b"page", &mut token.clone()).is_none());
            assert_eq!(
                original_key.open(b"receipt", &mut token).unwrap(),
                b"hidden baseline"
            );
        }
    }
}
