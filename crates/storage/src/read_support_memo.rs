//! Request-scoped reuse of a record's current source support.
//!
//! One projection asks for the current support of the same record several
//! times (the content-support check, base support, the historical loop, the
//! snapshot evidence and its closure walk), and each answer is a support
//! query, decoding and validation of every support row, head reads and
//! receipt reads. This memo keeps the answer for the rest of the request:
//!
//! - an entry is keyed by datastore incarnation, space and record id. The
//!   answer depends on nothing else: it is computed without any caller
//!   authorization, record content or fingerprint, so every caller receives the
//!   value it would have computed itself, and compares fingerprints, scopes and
//!   authorization on its own as before;
//! - an answer is bound to the space's canonical read epoch read just BEFORE it
//!   was computed, and is reused only while that epoch is unchanged. Every write
//!   that can change a record's support population or its authority (support
//!   rows, source heads, revisions, decision receipts, manifests and their
//!   history, source authorization) rotates that epoch, on both backends. So a
//!   reused answer is exactly the answer a fresh computation would return at
//!   that point, absence included: support added, removed or replaced for a
//!   record forces a fresh computation even when every previously observed
//!   head is unchanged. Commit receipts are excluded from the rotation, but are
//!   only written or replaced in the same transactions as the support rows and
//!   heads that refer to them;
//! - an error is returned unchanged and never retained, and an answer computed
//!   without a readable epoch is not retained;
//! - the heads and sources the first computation observed stay in the
//!   request's observed sets, so the final fence still rechecks every
//!   dependency a reused answer relied on, exactly as for the fresh answer;
//! - inside a fenced request every lookup, reused or computed, also keeps the
//!   first epoch it read in the request's observed snapshot epochs. The final
//!   fence refuses the response if the epoch moved after that first read, so a
//!   write after the sample, during a computation or after the last lookup is
//!   detected even for a population the response otherwise never observed
//!   (an absence included);
//! - only the reader of a fenced read request ([`crate::read_eligibility::with_read_fence`])
//!   retains answers. Readers created outside a request never do, so a
//!   long-lived reader without a final fence always reads current support
//!   afresh.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use elephant_types::RecordId;

use crate::canonical_commit::SourceEffectSupport;
use crate::StorageResult;

/// Retained records per request; past this, new answers are not retained.
const REQUEST_ENTRY_LIMIT: usize = 65_536;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    incarnation: usize,
    space: String,
    record: RecordId,
}

/// Counters of one request's memo.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Current-support answers computed.
    pub computed: u64,
    /// Answers reused.
    pub reused: u64,
}

/// One retained answer and the canonical read epoch it was computed under.
struct Entry {
    epoch: String,
    support: Vec<SourceEffectSupport>,
}

/// Request-scoped current-support memo. The default retains nothing.
#[derive(Default)]
pub struct SupportMemo {
    retain: bool,
    entries: Mutex<HashMap<Key, Entry>>,
    // One small window of raw index results. Keep these separate from
    // structurally filtered answers and never retain caller decisions.
    originals: Arc<Mutex<HashMap<Key, Entry>>>,
    computed: AtomicU64,
    reused: AtomicU64,
}

impl SupportMemo {
    /// The memo of one fenced read request.
    pub fn request() -> Self {
        Self {
            retain: true,
            ..Self::default()
        }
    }

    /// Reuse the same epoch-checked raw window for the review. Compute
    /// filtered support again to capture this input's own source observations.
    pub(crate) fn review_input(&self) -> Self {
        Self {
            originals: Arc::clone(&self.originals),
            ..Self::request()
        }
    }

    /// The retained answer for `record` if it was computed under `epoch`, the
    /// space's canonical read epoch read just now; otherwise `compute`'s,
    /// retained under `epoch`. Errors are never retained, nor answers without
    /// an epoch.
    pub async fn current<F>(
        &self,
        incarnation: usize,
        space: &str,
        record: &RecordId,
        epoch: Option<String>,
        compute: F,
    ) -> StorageResult<Vec<SourceEffectSupport>>
    where
        F: std::future::Future<Output = StorageResult<Vec<SourceEffectSupport>>>,
    {
        let key = Key {
            incarnation,
            space: space.to_owned(),
            record: record.clone(),
        };
        if self.retain {
            if let Some(epoch) = &epoch {
                let hit = self.entries.lock().ok().and_then(|entries| {
                    entries
                        .get(&key)
                        .filter(|entry| entry.epoch == *epoch)
                        .map(|entry| entry.support.clone())
                });
                if let Some(hit) = hit {
                    self.reused.fetch_add(1, Ordering::Relaxed);
                    return Ok(hit);
                }
            }
        }
        let current = compute.await?;
        self.computed.fetch_add(1, Ordering::Relaxed);
        if let (true, Some(epoch)) = (self.retain, epoch) {
            if let Ok(mut entries) = self.entries.lock() {
                if entries.len() < REQUEST_ENTRY_LIMIT || entries.contains_key(&key) {
                    entries.insert(
                        key,
                        Entry {
                            epoch,
                            support: current.clone(),
                        },
                    );
                }
            }
        }
        Ok(current)
    }

    pub(crate) fn seed_originals(
        &self,
        incarnation: usize,
        space: &str,
        epoch: &str,
        rows: std::collections::BTreeMap<RecordId, Vec<SourceEffectSupport>>,
    ) {
        if !self.retain {
            return;
        }
        if let Ok(mut entries) = self.originals.lock() {
            entries.clear();
            for (record, support) in rows {
                let key = Key {
                    incarnation,
                    space: space.to_owned(),
                    record,
                };
                entries.insert(
                    key,
                    Entry {
                        epoch: epoch.to_owned(),
                        support,
                    },
                );
            }
        }
    }

    pub(crate) fn original(
        &self,
        incarnation: usize,
        space: &str,
        record: &RecordId,
    ) -> Option<(String, Vec<SourceEffectSupport>)> {
        let key = Key {
            incarnation,
            space: space.to_owned(),
            record: record.clone(),
        };
        self.originals
            .lock()
            .ok()?
            .get(&key)
            .map(|entry| (entry.epoch.clone(), entry.support.clone()))
    }

    pub fn stats(&self) -> Stats {
        Stats {
            computed: self.computed.load(Ordering::Relaxed),
            reused: self.reused.load(Ordering::Relaxed),
        }
    }
}
