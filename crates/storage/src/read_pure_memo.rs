//! Request-scoped reuse of exact immutable parsing and pure validation.
//!
//! One read request re-proves the same historical support for many records, and
//! each proof decodes and validates the same sealed manifests and commit
//! receipts again. This memo shares only that pure work, and only for
//! byte-identical payloads:
//!
//! - every payload is still read from the store on every use, so each store
//!   read, observation, absence and error happens exactly as before;
//! - an entry is keyed by entry kind, datastore incarnation, owning space,
//!   exact control-row key and memo version, and is reused only when the fresh
//!   payload is byte-for-byte the payload it was decoded from;
//! - only successful decodes and successful validations are retained; an
//!   error is returned unchanged and never remembered;
//! - nothing caller-dependent is stored: no head, envelope, support population,
//!   receipt authority, currentness verdict or authorization decision.
//!
//! The memo lives in one [`crate::read_eligibility::ReadEligibility`] request scope and is never
//! shared between requests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::canonical_commit::CanonicalCommitReceipt;
use crate::historical_adoption::{HistoricalCommitProvenance, HistoricalRetirementReceipt};
use crate::source_publication::decode_payload;
use crate::source_publication_manifest::SourcePublicationManifest;
use crate::StorageResult;

/// Bump when decoding or validation semantics change.
const MEMO_VERSION: u32 = 1;
/// Larger payloads are decoded per use and not retained.
const ENTRY_PAYLOAD_LIMIT: usize = 8 * 1024 * 1024;
/// Retained payload bytes per request; past this, new entries are not retained.
const REQUEST_PAYLOAD_LIMIT: usize = 256 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    kind: &'static str,
    incarnation: usize,
    space: String,
    row: String,
    version: u32,
}

/// A decoded sealed manifest and its pure derived results.
pub struct ManifestEntry {
    payload: Box<str>,
    manifest: SourcePublicationManifest,
    validated: OnceLock<()>,
    digest: OnceLock<String>,
    provenance: OnceLock<HistoricalCommitProvenance>,
}

impl ManifestEntry {
    pub const fn manifest(&self) -> &SourcePublicationManifest {
        &self.manifest
    }

    /// The content digest depends only on this exact decoded payload.
    pub fn digest(&self) -> StorageResult<&str> {
        if let Some(digest) = self.digest.get() {
            return Ok(digest);
        }
        let digest = self.manifest.digest()?;
        Ok(self.digest.get_or_init(|| digest))
    }

    /// [`SourcePublicationManifest::validate`], run once per exact payload.
    pub fn validate(&self) -> StorageResult<()> {
        if self.validated.get().is_none() {
            self.manifest.validate()?;
            let _ = self.validated.set(());
        }
        Ok(())
    }

    /// [`HistoricalCommitProvenance::for_manifest`], computed once per exact payload.
    pub fn provenance(&self) -> StorageResult<HistoricalCommitProvenance> {
        if let Some(provenance) = self.provenance.get() {
            return Ok(provenance.clone());
        }
        let provenance = HistoricalCommitProvenance::for_manifest(&self.manifest)?;
        let _ = self.provenance.set(provenance.clone());
        Ok(provenance)
    }
}

/// A decoded commit receipt. Its mutable authority is never part of the entry.
pub struct ReceiptEntry {
    payload: Box<str>,
    receipt: CanonicalCommitReceipt,
    retirement: OnceLock<Arc<HistoricalRetirementReceipt>>,
}

impl ReceiptEntry {
    pub const fn receipt(&self) -> &CanonicalCommitReceipt {
        &self.receipt
    }
}

#[derive(Default)]
struct Entries {
    manifests: HashMap<Key, Vec<Arc<ManifestEntry>>>,
    receipts: HashMap<Key, Vec<Arc<ReceiptEntry>>>,
    payload_bytes: usize,
}

/// Request-scoped pure decode/validation memo.
#[derive(Default)]
pub struct PureMemo {
    entries: Mutex<Entries>,
    /// Test control: decode every use, retain nothing.
    #[cfg(test)]
    disabled: bool,
    /// Test count of historical retirement receipt decodes in this request.
    #[cfg(test)]
    retirement_decodes: std::sync::atomic::AtomicUsize,
}

impl PureMemo {
    /// Decode a freshly read manifest payload, reusing an entry decoded from
    /// the identical bytes under the same key.
    pub fn manifest(
        &self,
        incarnation: usize,
        space: &str,
        row: &str,
        payload: String,
    ) -> StorageResult<Arc<ManifestEntry>> {
        let key = key("source_publication_manifest", incarnation, space, row);
        if let Some(hit) = self.lookup(|entries| entries.manifests.get(&key), &payload) {
            return Ok(hit);
        }
        let manifest = decode_payload::<SourcePublicationManifest>(&payload)?;
        let entry = Arc::new(ManifestEntry {
            payload: payload.into_boxed_str(),
            manifest,
            validated: OnceLock::new(),
            digest: OnceLock::new(),
            provenance: OnceLock::new(),
        });
        self.retain(&entry.payload, |entries| {
            entries
                .manifests
                .entry(key)
                .or_default()
                .push(Arc::clone(&entry));
        });
        Ok(entry)
    }

    /// Decode a freshly read receipt payload, reusing an entry decoded from the
    /// identical bytes under the same key.
    pub fn receipt(
        &self,
        incarnation: usize,
        space: &str,
        row: &str,
        payload: String,
    ) -> StorageResult<Arc<ReceiptEntry>> {
        let key = key("source_commit_receipt", incarnation, space, row);
        if let Some(hit) = self.lookup(|entries| entries.receipts.get(&key), &payload) {
            return Ok(hit);
        }
        let receipt = decode_payload::<CanonicalCommitReceipt>(&payload)?;
        let entry = Arc::new(ReceiptEntry {
            payload: payload.into_boxed_str(),
            receipt,
            retirement: OnceLock::new(),
        });
        self.retain(&entry.payload, |entries| {
            entries
                .receipts
                .entry(key)
                .or_default()
                .push(Arc::clone(&entry));
        });
        Ok(entry)
    }

    /// The historical retirement in a receipt's replay output, decoded once
    /// per exact payload. A retirement receipt carries the replacements of its
    /// whole group, so every retired support a request reads shares one decode.
    #[cfg_attr(
        not(test),
        expect(
            clippy::unused_self,
            reason = "The test build counts decodes on the request memo."
        )
    )]
    pub fn retirement(
        &self,
        entry: &ReceiptEntry,
    ) -> StorageResult<Option<Arc<HistoricalRetirementReceipt>>> {
        if let Some(retirement) = entry.retirement.get() {
            return Ok(Some(Arc::clone(retirement)));
        }
        let Some(output) = &entry.receipt.replay_output else {
            return Ok(None);
        };
        #[cfg(test)]
        self.note_retirement_decode();
        let retirement = Arc::new(
            <HistoricalRetirementReceipt as serde::Deserialize>::deserialize(output).map_err(
                |_| {
                    crate::StorageError::DataIntegrityError(
                        "historical retirement proof invalid".into(),
                    )
                },
            )?,
        );
        let _ = entry.retirement.set(Arc::clone(&retirement));
        Ok(Some(retirement))
    }

    fn lookup<T: Payload>(
        &self,
        select: impl FnOnce(&Entries) -> Option<&Vec<Arc<T>>>,
        payload: &str,
    ) -> Option<Arc<T>> {
        let entries = self.entries.lock().ok()?;
        select(&entries)?
            .iter()
            .find(|entry| entry.payload() == payload)
            .cloned()
    }

    fn retain(&self, payload: &str, insert: impl FnOnce(&mut Entries)) {
        #[cfg(test)]
        if self.disabled {
            return;
        }
        if payload.len() > ENTRY_PAYLOAD_LIMIT {
            return;
        }
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        if entries.payload_bytes.saturating_add(payload.len()) > REQUEST_PAYLOAD_LIMIT {
            return;
        }
        entries.payload_bytes += payload.len();
        insert(&mut entries);
    }

    #[cfg(test)]
    pub fn disabled() -> Self {
        Self {
            disabled: true,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub fn note_retirement_decode(&self) {
        self.retirement_decodes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub fn retirement_decodes(&self) -> usize {
        self.retirement_decodes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn retained(&self) -> (usize, usize) {
        self.entries.lock().map_or((0, 0), |entries| {
            (
                entries.manifests.values().map(Vec::len).sum(),
                entries.receipts.values().map(Vec::len).sum(),
            )
        })
    }
}

trait Payload {
    fn payload(&self) -> &str;
}

impl Payload for ManifestEntry {
    fn payload(&self) -> &str {
        &self.payload
    }
}

impl Payload for ReceiptEntry {
    fn payload(&self) -> &str {
        &self.payload
    }
}

fn key(kind: &'static str, incarnation: usize, space: &str, row: &str) -> Key {
    Key {
        kind,
        incarnation,
        space: space.to_owned(),
        row: row.to_owned(),
        version: MEMO_VERSION,
    }
}
