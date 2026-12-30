//! Request-scoped reuse of verified snapshot-closure nodes.
//!
//! One read request projects many imported records whose typed snapshot
//! closures share nodes (the same entities, assertions and evidence behind many
//! events). Each closure walk re-verifies every node it reaches, so a shared
//! node is re-verified once per root. This memo keeps the outcome of the
//! node-level currentness verification for the rest of the request:
//!
//! - an entry is keyed by caller scope (read scope and caller class), datastore
//!   incarnation, snapshot proof identity, space, record id, participant role
//!   and the fingerprint of the freshly loaded record;
//! - the record is still loaded from the store on every visit and every
//!   per-root check still runs per root: fingerprint against this root's proof,
//!   tombstone role, typed references, root membership, visit and size bounds,
//!   and authorization of the node itself;
//! - a verified node and a failed node are both retained, as passed and
//!   failed; an error is returned unchanged and never retained;
//! - an entry also records every authorization decision its verification made
//!   and is reused only when the current authorization makes the same decisions
//!   again, so a root-specific authorization never leaks across roots;
//! - the heads, sources and snapshot epochs observed by the first verification
//!   stay in the request's observed sets, so the final fence still rechecks
//!   every dependency a reused verdict relied on.
//!
//! The memo lives in one [`crate::read_eligibility::ReadEligibility`] request
//! scope, is consulted only by readers that declare a caller scope, and is
//! never shared between requests.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use elephant_types::records::BaseFields;
use elephant_types::RecordId;

/// Bump when node verification semantics change.
const MEMO_VERSION: u32 = 2;
/// Retained nodes per request; past this, new verdicts are not retained.
const REQUEST_ENTRY_LIMIT: usize = 65_536;
/// Verifications that consult more authorization decisions are not retained.
const ENTRY_DECISION_LIMIT: usize = 4096;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Key {
    scope: Arc<str>,
    incarnation: usize,
    proof: Arc<str>,
    space: String,
    id: RecordId,
    participant: bool,
    fingerprint: String,
    version: u32,
}

impl Key {
    pub fn new(
        scope: Arc<str>,
        incarnation: usize,
        proof: Arc<str>,
        space: &str,
        id: &RecordId,
        participant: bool,
        fingerprint: &str,
    ) -> Self {
        Self {
            scope,
            incarnation,
            proof,
            space: space.to_owned(),
            id: id.clone(),
            participant,
            fingerprint: fingerprint.to_owned(),
            version: MEMO_VERSION,
        }
    }
}

/// One node verdict and the authorization decisions it relied on.
pub(crate) struct Verdict {
    verified: bool,
    decisions: Box<[(BaseFields, bool)]>,
}

/// Records the authorization decisions of one node verification.
#[derive(Default)]
pub(crate) struct Decisions {
    seen: Mutex<Vec<(BaseFields, bool)>>,
}

impl Decisions {
    pub(crate) fn finish(self) -> Option<Vec<(BaseFields, bool)>> {
        let seen = self.seen.into_inner().ok()?;
        (seen.len() <= ENTRY_DECISION_LIMIT).then_some(seen)
    }

    /// Record one decision; past the entry limit the verdict is not retained.
    pub fn record(&self, base: &BaseFields, allowed: bool) {
        if let Ok(mut seen) = self.seen.lock() {
            if seen.len() <= ENTRY_DECISION_LIMIT {
                seen.push((base.clone(), allowed));
            }
        }
    }
}

/// Counters of one request's memo.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Node verifications run.
    pub verified: u64,
    /// Node verdicts reused.
    pub reused: u64,
    /// Entries found whose authorization decisions differed.
    pub replay_misses: u64,
}

/// Request-scoped closure-node verdict memo.
#[derive(Default)]
pub(crate) struct ClosureMemo {
    entries: Mutex<HashMap<Key, Arc<Verdict>>>,
    verified: AtomicU64,
    reused: AtomicU64,
    replay_misses: AtomicU64,
    /// Test control: verify every visit, retain nothing.
    #[cfg(test)]
    disabled: bool,
}

impl ClosureMemo {
    /// The retained verdict, if `authorize` makes every decision it relied on
    /// the same way again.
    pub fn lookup(&self, key: &Key, authorize: &dyn Fn(&BaseFields) -> bool) -> Option<bool> {
        let verdict = self.entries.lock().ok()?.get(key).cloned()?;
        if verdict
            .decisions
            .iter()
            .all(|(base, allowed)| authorize(base) == *allowed)
        {
            self.reused.fetch_add(1, Ordering::Relaxed);
            Some(verdict.verified)
        } else {
            self.replay_misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    /// Retain the verdict of a completed node verification.
    pub fn retain(&self, key: Key, verified: bool, decisions: Decisions) {
        self.verified.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if self.disabled {
            return;
        }
        let Some(decisions) = decisions.finish() else {
            return;
        };
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        if entries.len() >= REQUEST_ENTRY_LIMIT && !entries.contains_key(&key) {
            return;
        }
        entries.insert(
            key,
            Arc::new(Verdict {
                verified,
                decisions: decisions.into_boxed_slice(),
            }),
        );
    }

    pub fn stats(&self) -> Stats {
        Stats {
            verified: self.verified.load(Ordering::Relaxed),
            reused: self.reused.load(Ordering::Relaxed),
            replay_misses: self.replay_misses.load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    pub fn disabled() -> Self {
        Self {
            disabled: true,
            ..Self::default()
        }
    }
}
