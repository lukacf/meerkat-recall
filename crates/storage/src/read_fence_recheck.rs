//! Final-fence slow path (R-A18 B3). The space epoch moves on every
//! canonical write, so a read that only compared it refused whenever anything
//! in the space was written. A read now records what it actually observed:
//! the current-support answers it used, the stored rows it projected and the
//! snapshot closure nodes it walked. When the epoch moved, the fence re-reads
//! exactly those and refuses only on a difference. Heads, source rows and
//! control payloads keep their own fences.
use super::{ReadEligibility, StorageResult};
use crate::assertion_review::{visible_review, VisibleReview};
use crate::canonical_commit::{CanonicalRecord, SourceEffectSupport};
use elephant_types::RecordId;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct ReviewObservation {
    space: String,
    id: RecordId,
    projection: VisibleReview,
    decisions: Vec<(super::BaseFields, bool)>,
}

impl ReviewObservation {
    // Isolate both observations and control payloads from the original read.
    // A new or different envelope cannot borrow an earlier access decision.
    fn verify<'a>(
        &'a self,
        storage: &'a crate::StorageClient,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<()>> + Send + 'a>> {
        Box::pin(async move {
            let next = std::sync::atomic::AtomicUsize::new(0);
            let mismatch = AtomicBool::new(false);
            let authorize = |base: &super::BaseFields| {
                let offset = next.fetch_add(1, Ordering::Relaxed);
                if let Some((expected, decision)) = self.decisions.get(offset) {
                    if expected == base {
                        return *decision;
                    }
                }
                mismatch.store(true, Ordering::Relaxed);
                false
            };
            let proof = visible_review(storage, &self.space, &self.id, &authorize);
            let fresh = ReadEligibility::review_input(storage.clone());
            let current = super::REQUEST_READER
                .scope(fresh, super::with_read_fence(storage.clone(), proof))
                .await??;
            if mismatch.load(Ordering::Relaxed)
                || next.load(Ordering::Relaxed) != self.decisions.len()
                || current.as_ref() != Some(&self.projection)
            {
                tracing::info!(target: "recall_read_recheck", reason = "review", "read fence refused");
                return Err(refused());
            }
            Ok(())
        })
    }
}

/// Most observations one slow path rechecks; a larger read is refused as
/// before (prod p95 is about 1,300 per request).
pub(super) const RECHECK_CAP: usize = 5000;

type Key = (String, String);

/// What one request observed that the final fence can re-read.
#[derive(Default)]
pub(super) struct Observations {
    pub(super) review_proofs: super::review_cache::Read,
    /// Current-support answer fingerprint per (space, record).
    supports: Mutex<BTreeMap<Key, String>>,
    reviews: Mutex<Vec<Arc<ReviewObservation>>>,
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

    pub(super) async fn observed_review(
        &self,
        space: &str,
        id: &RecordId,
        authorize: &super::ReadAuthorization<'_>,
    ) -> StorageResult<Option<VisibleReview>> {
        // Only pay for retaining and re-proving decisions on the last retry.
        let last = super::HOUSEHOLD_READ
            .try_with(|mode| {
                matches!(
                    mode.get(),
                    super::HouseholdRead::Final | super::HouseholdRead::WithoutLinks
                )
            })
            .unwrap_or(false);
        if !last {
            let proofs = super::REQUEST_READER
                .try_with(|request| {
                    Arc::ptr_eq(&self.observations, &request.observations)
                        && self.storage.same_incarnation(&request.storage)
                        && self.storage.embedded_store().is_none()
                })
                .unwrap_or(false)
                .then_some(&self.observations.review_proofs);
            let review = Box::pin(crate::assertion_review::visible_review_in_batch(
                &self.storage,
                space,
                id,
                authorize,
                proofs,
            ))
            .await?;
            if review.is_some() {
                self.observe_unconfirmable();
            }
            return Ok(review);
        }
        let trace = crate::read_closure_memo::Decisions::default();
        let capture = |base: &super::BaseFields| {
            let allowed = authorize(base);
            trace.record(base, allowed);
            allowed
        };
        let Some(projection) = Box::pin(visible_review(&self.storage, space, id, &capture)).await?
        else {
            return Ok(None);
        };
        let retained = trace.finish().is_some_and(|decisions| {
            self.observations.reviews.lock().is_ok_and(|mut reviews| {
                if reviews.len() >= cap() {
                    return false;
                }
                reviews.push(Arc::new(ReviewObservation {
                    space: space.to_owned(),
                    id: id.clone(),
                    projection: projection.clone(),
                    decisions,
                }));
                true
            })
        });
        if !retained {
            self.observe_unconfirmable();
        }
        Ok(Some(projection))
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
            tracing::info!(target: "recall_read_recheck", reason = "unconfirmable", "read fence refused");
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
        let reviews: Vec<_> = self
            .observations
            .reviews
            .lock()
            .map_err(|_| refused())?
            .iter()
            .filter(|r| spaces.contains(&r.space))
            .cloned()
            .collect();
        if supports.len() + rows.len() + reviews.len() > cap() {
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
                let current = self.compute_current_support(space, &record, None).await?;
                if answer_fingerprint(&current)? != *fingerprint {
                    tracing::info!(target: "recall_read_recheck", reason = "support", "read fence refused");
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
                    tracing::info!(target: "recall_read_recheck", reason = "row", "read fence refused");
                    return Err(refused());
                }
            }
            for review in reviews {
                review.verify(&self.storage).await?;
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
