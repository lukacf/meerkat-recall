//! Final-fence slow path (R-A18 B3). The space epoch moves on every
//! canonical write, so a read that only compared it refused whenever anything
//! in the space was written. A read now records what it actually observed:
//! the current-support answers it used, the stored rows it projected and the
//! snapshot closure nodes it walked. When the epoch moved, the fence re-reads
//! exactly those and refuses only on a difference. Heads, source rows and
//! control payloads keep their own fences.
use super::{ReadEligibility, StorageResult};
use crate::canonical_commit::{CanonicalRecord, SourceEffectSupport};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// Most observations one slow path rechecks; a larger read is refused as
/// before (prod p95 is about 1,300 per request).
pub(super) const RECHECK_CAP: usize = 5000;

type Key = (String, String);

/// What one request observed that the final fence can re-read.
#[derive(Default)]
pub(super) struct Observations {
    /// Current-support answer fingerprint per (space, record).
    supports: Mutex<BTreeMap<Key, String>>,
    /// Stored row fingerprint, or absence, per projected (space, record).
    rows: Mutex<BTreeMap<Key, Option<String>>>,
    /// Stored row fingerprint, or absence, per snapshot closure node.
    closure: Mutex<BTreeMap<Key, Option<String>>>,
    /// Something was observed that no recheck can confirm (two different
    /// answers for one key, an unloadable row, an unrecorded dependency).
    unconfirmable: AtomicBool,
}

impl std::fmt::Debug for Observations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Observations")
    }
}

fn record(map: &Mutex<BTreeMap<Key, Option<String>>>, key: Key, value: Option<String>) -> bool {
    let Ok(mut map) = map.lock() else {
        return false;
    };
    if let Some(previous) = map.get(&key) {
        *previous == value
    } else {
        map.insert(key, value);
        true
    }
}

/// One fingerprint for a support answer, independent of its order.
fn answer_fingerprint(answer: &[SourceEffectSupport]) -> StorageResult<String> {
    let mut rows = answer.to_vec();
    rows.sort_by(|left, right| {
        (&left.source_id, &left.source_revision, &left.record_id).cmp(&(
            &right.source_id,
            &right.source_revision,
            &right.record_id,
        ))
    });
    crate::canonical_commit::source_support_fingerprint(&serde_json::json!({ "rows": rows }))
}

const fn loadable(table: elephant_types::TableName) -> bool {
    use elephant_types::TableName;
    matches!(
        table,
        TableName::Entity
            | TableName::EntityIdentityKey
            | TableName::Assertion
            | TableName::Rel
            | TableName::Attribute
            | TableName::Event
            | TableName::Freshness
            | TableName::Doc
            | TableName::DocRevision
            | TableName::DocNode
            | TableName::TruthSlot
            | TableName::ConflictGroup
            | TableName::PredicateRegistry
            | TableName::PredicateAlias
            | TableName::SystemEvent
            | TableName::IdentityCandidate
            | TableName::IdMap
            | TableName::ReprocessJob
            | TableName::EntityMerge
            | TableName::AuditLog
            | TableName::WorkItem
    )
}

fn refused() -> crate::StorageError {
    crate::StorageError::Conflict("Snapshot dependency changed during read; retry".into())
}

#[cfg(test)]
tokio::task_local! {
    /// A smaller cap for one test.
    pub(super) static RECHECK_CAP_FOR_TEST: usize;
}

#[cfg_attr(
    not(test),
    expect(
        clippy::missing_const_for_fn,
        reason = "The test build reads a Tokio task-local cap; keep one implementation."
    )
)]
fn cap() -> usize {
    #[cfg(test)]
    if let Ok(cap) = RECHECK_CAP_FOR_TEST.try_with(|cap| *cap) {
        return cap;
    }
    RECHECK_CAP
}

impl ReadEligibility {
    /// Record the support answer this read used for `record`.
    pub(super) fn observe_support_answer(
        &self,
        space: &str,
        record: &elephant_types::RecordId,
        answer: &[SourceEffectSupport],
    ) {
        let key = (space.to_owned(), record.to_string());
        let confirmed = answer_fingerprint(answer).ok().is_some_and(|fingerprint| {
            self.observations.supports.lock().is_ok_and(|mut map| {
                if let Some(previous) = map.get(&key) {
                    *previous == fingerprint
                } else {
                    map.insert(key, fingerprint);
                    true
                }
            })
        });
        if !confirmed {
            self.observations
                .unconfirmable
                .store(true, Ordering::Relaxed);
        }
    }

    /// Record the stored row a projection started from.
    pub(super) fn observe_projected_row<T: serde::Serialize>(
        &self,
        base: &super::BaseFields,
        row: &T,
    ) {
        let table = base.id.table();
        if table == elephant_types::TableName::Source {
            // Source rows have their own fence (observed sources and rows).
            return;
        }
        let fingerprint = loadable(table)
            .then(|| crate::canonical_commit::source_support_fingerprint(row).ok())
            .flatten();
        let key = (base.space_id.clone(), base.id.to_string());
        if fingerprint.is_none() || !record(&self.observations.rows, key, fingerprint) {
            self.observations
                .unconfirmable
                .store(true, Ordering::Relaxed);
        }
    }

    /// Record a snapshot closure node as loaded (`None` when absent).
    pub(super) fn observe_closure_node(
        &self,
        space: &str,
        id: &elephant_types::RecordId,
        fingerprint: Option<String>,
    ) {
        let key = (space.to_owned(), id.to_string());
        if !record(&self.observations.closure, key, fingerprint) {
            self.observations
                .unconfirmable
                .store(true, Ordering::Relaxed);
        }
    }

    /// A dependency this read relied on that no recheck covers.
    pub(super) fn observe_unconfirmable(&self) {
        self.observations
            .unconfirmable
            .store(true, Ordering::Relaxed);
    }

    /// The epoch of `spaces` moved since this read first observed it: re-read
    /// every recorded observation and refuse on any difference, on a read
    /// larger than the cap, or when the read deadline runs out first.
    pub(super) async fn recheck_observations(&self, spaces: &[String]) -> StorageResult<()> {
        if self.observations.unconfirmable.load(Ordering::Relaxed) {
            return Err(refused());
        }
        let in_spaces = |key: &Key| spaces.contains(&key.0);
        let supports: Vec<(Key, String)> = self
            .observations
            .supports
            .lock()
            .map_err(|_| refused())?
            .iter()
            .filter(|(key, _)| in_spaces(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let rows: Vec<(Key, Option<String>)> = self
            .observations
            .rows
            .lock()
            .map_err(|_| refused())?
            .iter()
            .chain(
                self.observations
                    .closure
                    .lock()
                    .map_err(|_| refused())?
                    .iter(),
            )
            .filter(|(key, _)| in_spaces(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if supports.len() + rows.len() > cap() {
            tracing::info!(
                supports = supports.len(),
                rows = rows.len(),
                cap = cap(),
                "Read fence slow path over its cap; refusing as before"
            );
            return Err(refused());
        }
        let recheck = async {
            for ((space, id), fingerprint) in &supports {
                let record: elephant_types::RecordId = id.parse().map_err(|_| refused())?;
                let current = self.compute_current_support(space, &record).await?;
                if answer_fingerprint(&current)? != *fingerprint {
                    return Err(refused());
                }
            }
            for ((space, id), fingerprint) in &rows {
                let record: elephant_types::RecordId = id.parse().map_err(|_| refused())?;
                let current = CanonicalRecord::load(&self.storage, space, &record)
                    .await?
                    .map(|row| row.fingerprint())
                    .transpose()?;
                if current != *fingerprint {
                    return Err(refused());
                }
            }
            Ok(())
        };
        match super::read_fence_remaining() {
            Some(remaining) => tokio::time::timeout(remaining, recheck)
                .await
                .map_err(|_| refused())?,
            None => recheck.await,
        }
    }
}
