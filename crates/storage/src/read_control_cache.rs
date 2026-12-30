//! Request-scoped reuse of receipt and publication control payloads.
//!
//! One read request proves the same historical support for many records, and
//! every proof reads the same few commit receipts and sealed manifests again:
//! on an imported household store these two reads were about 60% of all store
//! queries of one upcoming-events request. Assertion reviews also revisit
//! the same document bindings, completion and accepted source decisions.
//! Inside a fenced read request
//! ([`crate::read_eligibility::with_read_fence`]) the first read of each such
//! row is kept and served again for the rest of the request:
//!
//! - an entry is keyed by table, datastore incarnation, owning space and exact
//!   control-row key, and holds the raw payload, absence included. Nothing
//!   decoded, no verdict and no authorization decision is held; every caller
//!   decodes, validates and authorizes as before;
//! - the request's final fence re-reads every retained row and refuses the
//!   response if any differs from its first read. A published response
//!   therefore used, for each row, the value it still has at the fence: the same
//!   answer a fresh evaluation at that instant gives. Commit receipts are not
//!   covered by the canonical epoch, so this recheck, not the epoch, is what
//!   guards them;
//! - only successful reads are retained; an error is returned unchanged and
//!   never remembered;
//! - only the reader of a fenced read request retains. Readers outside one
//!   always read afresh, and the memo is never shared between requests.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use crate::StorageResult;

/// The control tables whose payloads a request retains.
pub const TABLES: [&str; 7] = [
    "source_commit_receipt",
    crate::source_publication_manifest::MANIFEST_TABLE,
    crate::source_publication_manifest::REVISION_TABLE,
    crate::source_publication_manifest::DOCUMENT_TABLE,
    crate::source_publication_manifest::COMPLETION_TABLE,
    crate::source_publication::REVISION_TABLE,
    crate::source_publication::OPERATION_TABLE,
];
/// Larger payloads are read per use and not retained.
const ENTRY_PAYLOAD_LIMIT: usize = 8 * 1024 * 1024;
/// Retained payload bytes per request; past this, new rows are not retained.
const REQUEST_PAYLOAD_LIMIT: usize = 256 * 1024 * 1024;

/// One retained control row.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub table: &'static str,
    pub space: String,
    pub row: String,
}

/// Counters of one request's control cache.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Payload reads that went to the store.
    pub fetched: u64,
    /// Payloads served from the cache.
    pub reused: u64,
}

#[derive(Default)]
struct Inner {
    rows: BTreeMap<Key, Option<String>>,
    payload_bytes: usize,
}

/// Request-scoped control-payload cache. The default retains nothing.
#[derive(Default)]
pub struct ControlCache {
    /// The datastore incarnation of the request; `None` retains nothing.
    incarnation: Option<usize>,
    inner: Mutex<Inner>,
    fetched: AtomicU64,
    reused: AtomicU64,
    pub(crate) missing_receipt: std::sync::atomic::AtomicBool,
}

impl ControlCache {
    /// The cache of one fenced read request over the datastore `incarnation`.
    pub fn request(incarnation: usize) -> Self {
        Self {
            incarnation: Some(incarnation),
            ..Self::default()
        }
    }

    /// The payload of `row` in `table`: the request's first read of it, or
    /// `fetch`'s, retained when this cache serves the request's datastore and
    /// `table` is one of [`TABLES`]. Errors are never retained.
    pub async fn payload<F>(
        &self,
        incarnation: usize,
        table: &str,
        space: &str,
        row: &str,
        fetch: F,
    ) -> StorageResult<Option<String>>
    where
        F: std::future::Future<Output = StorageResult<Option<String>>>,
    {
        let table = TABLES
            .into_iter()
            .find(|cached| *cached == table)
            .filter(|_| self.incarnation == Some(incarnation));
        let Some(table) = table else {
            self.fetched.fetch_add(1, Ordering::Relaxed);
            return fetch.await;
        };
        let key = Key {
            table,
            space: space.to_owned(),
            row: row.to_owned(),
        };
        let hit = self
            .inner
            .lock()
            .ok()
            .and_then(|inner| inner.rows.get(&key).cloned());
        if let Some(hit) = hit {
            self.reused.fetch_add(1, Ordering::Relaxed);
            return Ok(hit);
        }
        self.fetched.fetch_add(1, Ordering::Relaxed);
        let payload = fetch.await?;
        let bytes = payload.as_ref().map_or(0, String::len);
        if bytes > ENTRY_PAYLOAD_LIMIT {
            return Ok(payload);
        }
        let Ok(mut inner) = self.inner.lock() else {
            return Ok(payload);
        };
        // A concurrent first read won: serve it, so every use in the request
        // is the one value the final fence rechecks.
        if let Some(first) = inner.rows.get(&key) {
            return Ok(first.clone());
        }
        if inner.payload_bytes.saturating_add(bytes) <= REQUEST_PAYLOAD_LIMIT {
            inner.payload_bytes += bytes;
            inner.rows.insert(key, payload.clone());
        }
        drop(inner);
        Ok(payload)
    }

    /// The payloads of `rows` of `table` in `space`, reading every row not yet
    /// retained with ONE call of `fetch` (given those rows, answering in their
    /// order) and retaining them as first reads. `None` when this cache does
    /// not serve `table` for this datastore; errors are not retained.
    pub async fn prefetch<F, Fut>(
        &self,
        incarnation: usize,
        table: &str,
        space: &str,
        rows: &[String],
        fetch: F,
    ) -> Option<StorageResult<Vec<Option<String>>>>
    where
        F: FnOnce(Vec<String>) -> Fut,
        Fut: std::future::Future<Output = StorageResult<Vec<Option<String>>>>,
    {
        let table = TABLES
            .into_iter()
            .find(|cached| *cached == table)
            .filter(|_| self.incarnation == Some(incarnation))?;
        let key = |row: &String| Key {
            table,
            space: space.to_owned(),
            row: row.clone(),
        };
        let missing: Vec<String> = {
            let inner = self.inner.lock().ok()?;
            let mut missing: Vec<String> = rows
                .iter()
                .filter(|row| !inner.rows.contains_key(&key(row)))
                .cloned()
                .collect();
            missing.sort();
            missing.dedup();
            missing
        };
        let mut fetched = BTreeMap::new();
        if !missing.is_empty() {
            self.fetched.fetch_add(1, Ordering::Relaxed);
            let payloads = match fetch(missing.clone()).await {
                Ok(payloads) => payloads,
                Err(error) => return Some(Err(error)),
            };
            if let Ok(mut inner) = self.inner.lock() {
                for (row, payload) in missing.into_iter().zip(payloads) {
                    let bytes = payload.as_ref().map_or(0, String::len);
                    let key = key(&row);
                    if !inner.rows.contains_key(&key)
                        && bytes <= ENTRY_PAYLOAD_LIMIT
                        && inner.payload_bytes.saturating_add(bytes) <= REQUEST_PAYLOAD_LIMIT
                    {
                        inner.payload_bytes += bytes;
                        inner.rows.insert(key, payload.clone());
                    }
                    fetched.insert(row, payload);
                }
            }
        }
        let inner = self.inner.lock().ok()?;
        Some(Ok(rows
            .iter()
            .map(|row| {
                inner
                    .rows
                    .get(&key(row))
                    .cloned()
                    .or_else(|| fetched.get(row).cloned())
                    .flatten()
            })
            .collect()))
    }

    /// After assembly and observation replay, transfer the first reads to the
    /// final fence. No further request lookups run during fresh verification.
    pub fn take_retained(&self) -> StorageResult<Vec<(Key, Option<String>)>> {
        let rows = {
            let mut inner = self.inner.lock().map_err(|_| {
                crate::StorageError::Conflict("Read control fence unavailable".into())
            })?;
            inner.payload_bytes = 0;
            std::mem::take(&mut inner.rows)
        };
        Ok(rows.into_iter().collect())
    }

    #[cfg(test)]
    pub fn retained(&self) -> Vec<(Key, Option<String>)> {
        self.inner
            .lock()
            .map(|inner| {
                inner
                    .rows
                    .iter()
                    .map(|(key, payload)| (key.clone(), payload.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn stats(&self) -> Stats {
        Stats {
            fetched: self.fetched.load(Ordering::Relaxed),
            reused: self.reused.load(Ordering::Relaxed),
        }
    }
}
