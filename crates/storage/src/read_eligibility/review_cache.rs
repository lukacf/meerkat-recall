//! Successful public review proofs on a stable native store. The canonical
//! epoch covers domain rows. Migration 054 also clocks private controls
//! (including receipts), removals and both spaces of a moved dependency.
//! A request that reused a proof must confirm both stamps at its final fence.
//! A fresh proof is published only after that request's other fences pass.
use super::{BaseFields, ReadAuthorization, StorageClient, StorageResult};
use crate::identity_review::household::changes::Clock;
use elephant_types::RecordId;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_PROOFS: usize = 512;
const MAX_DECISIONS: usize = 8192;
const MAX_AGE: Duration = Duration::from_secs(120);

#[derive(PartialEq, Eq)]
struct Stamp {
    incarnation: usize,
    space: String,
    epoch: String,
    clock: Clock,
}

impl Stamp {
    async fn current(&self, storage: &StorageClient) -> StorageResult<bool> {
        if self.incarnation != storage.incarnation_id() {
            return Ok(false);
        }
        let epoch = crate::canonical_commit::CanonicalRepository::new(storage.clone())
            .observe_epoch(&self.space)
            .await?;
        Ok(epoch.as_ref() == Some(&self.epoch)
            && Clock::read(storage, &self.space).await?.as_ref() == Some(&self.clock))
    }
}

#[derive(Clone, Copy)]
pub struct ValidatedInputs {
    pub(crate) changed_start: Option<chrono::DateTime<chrono::Utc>>,
}

struct Proof {
    fingerprint: String,
    decisions: Vec<(BaseFields, bool)>,
    inputs: ValidatedInputs,
    checked: Instant,
}

#[derive(Default)]
struct Entries {
    proofs: BTreeMap<RecordId, Arc<Proof>>,
    decisions: usize,
}

impl Entries {
    fn expire(&mut self) {
        self.proofs.retain(|_, proof| {
            if proof.checked.elapsed() > MAX_AGE {
                self.decisions -= proof.decisions.len();
                return false;
            }
            true
        });
    }

    fn insert(&mut self, id: RecordId, proof: Arc<Proof>) {
        if let Some(old) = self.proofs.remove(&id) {
            self.decisions -= old.decisions.len();
        }
        if self.proofs.len() < MAX_PROOFS && self.decisions + proof.decisions.len() <= MAX_DECISIONS
        {
            self.decisions += proof.decisions.len();
            self.proofs.insert(id, proof);
        }
    }
}

#[derive(Default)]
pub struct Cache(Mutex<Option<(Arc<Stamp>, Entries)>>);

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReviewCache")
    }
}

#[derive(Default)]
struct Attempt {
    pending: Entries,
    reused: usize,
    misses: usize,
}

#[derive(Default)]
pub struct Read {
    stamp: tokio::sync::OnceCell<Option<Arc<Stamp>>>,
    attempt: Mutex<Attempt>,
}

impl Read {
    pub(crate) async fn for_space(&self, storage: &StorageClient, space: &str) -> Option<&Self> {
        let stamp = self
            .stamp
            .get_or_init(|| async {
                let epoch = crate::canonical_commit::CanonicalRepository::new(storage.clone())
                    .observe_epoch(space)
                    .await
                    .ok()
                    .flatten()?;
                let clock = Clock::read(storage, space).await.ok().flatten()?;
                Some(Arc::new(Stamp {
                    incarnation: storage.incarnation_id(),
                    space: space.to_owned(),
                    epoch,
                    clock,
                }))
            })
            .await
            .as_ref()?;
        (stamp.space == space && stamp.incarnation == storage.incarnation_id()).then_some(self)
    }

    pub(crate) fn lookup(
        &self,
        storage: &StorageClient,
        id: &RecordId,
        fingerprint: &str,
        authorize: &ReadAuthorization<'_>,
    ) -> Option<ValidatedInputs> {
        let stamp = self.stamp.get()?.as_ref()?;
        let proof = {
            let cache = storage.review_cache.0.lock().ok()?;
            cache
                .as_ref()
                .filter(|(key, _)| key == stamp)
                .and_then(|(_, entries)| entries.proofs.get(id))
                .cloned()
        };
        // Never run caller policy under a cache lock. Reproduce every
        // original decision, including decisions on uncited context.
        let accepted = proof.filter(|p| {
            p.fingerprint == fingerprint
                && p.checked.elapsed() <= MAX_AGE
                && p.decisions
                    .iter()
                    .all(|(base, allowed)| authorize(base) == *allowed)
        });
        let mut attempt = self.attempt.lock().ok()?;
        if let Some(proof) = accepted {
            attempt.reused += 1;
            return Some(proof.inputs);
        }
        attempt.misses += 1;
        None
    }

    pub(crate) fn stage(
        &self,
        id: &RecordId,
        fingerprint: String,
        decisions: Vec<(BaseFields, bool)>,
        inputs: ValidatedInputs,
    ) {
        if let Ok(mut attempt) = self.attempt.lock() {
            attempt.pending.insert(
                id.clone(),
                Arc::new(Proof {
                    fingerprint,
                    decisions,
                    inputs,
                    checked: Instant::now(),
                }),
            );
        }
    }

    pub(super) async fn finish(&self, storage: &StorageClient) -> StorageResult<()> {
        let Some(Some(stamp)) = self.stamp.get() else {
            return Ok(());
        };
        let attempt =
            std::mem::take(&mut *self.attempt.lock().map_err(|_| {
                crate::StorageError::Conflict("Review proof fence unavailable".into())
            })?);
        if attempt.reused == 0 && attempt.pending.proofs.is_empty() {
            return Ok(());
        }
        let stable = stamp.current(storage).await.unwrap_or(false);
        tracing::info!(target: "recall_review_proofs", reused = attempt.reused,
            misses = attempt.misses, proved = attempt.pending.proofs.len(), stable,
            "assertion review proofs");
        if !stable {
            if attempt.reused > 0 {
                return Err(crate::StorageError::Conflict(
                    "Review inputs changed during read; retry".into(),
                ));
            }
            return Ok(());
        }
        if !attempt.pending.proofs.is_empty() {
            if let Ok(mut cache) = storage.review_cache.0.lock() {
                if cache.as_ref().is_some_and(|(key, _)| key != stamp) {
                    *cache = None;
                }
                let (_, entries) = cache.get_or_insert_with(|| (stamp.clone(), Entries::default()));
                entries.expire();
                for (id, proof) in attempt.pending.proofs {
                    entries.insert(id, proof);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn only_a_fenced_proof_for_the_exact_space_review_and_epoch_can_hit() {
        let storage = StorageClient::new_memory().await.unwrap();
        storage
            .query_checked("CREATE canonical_epoch:s SET space_id='s',epoch='one'")
            .await
            .unwrap();
        assert!(Read::default().for_space(&storage, "s").await.is_none());
        storage
            .query_checked(include_str!(
                "../../../migrations/sql/054_household_changes.surql"
            ))
            .await
            .unwrap();
        let id = RecordId::new_v4(elephant_types::TableName::Assertion);
        let read = Read::default();
        let active = read.for_space(&storage, "s").await.unwrap();
        assert!(read.for_space(&storage, "other").await.is_none());
        active.stage(
            &id,
            "a".into(),
            vec![],
            ValidatedInputs {
                changed_start: None,
            },
        );
        assert!(active.lookup(&storage, &id, "a", &|_| true).is_none());
        read.finish(&storage).await.unwrap();

        let next = Read::default();
        let active = next.for_space(&storage, "s").await.unwrap();
        assert!(active.lookup(&storage, &id, "b", &|_| true).is_none());
        assert!(active.lookup(&storage, &id, "a", &|_| true).is_some());
        storage
            .query_checked("UPDATE canonical_epoch:s SET epoch='two'")
            .await
            .unwrap();
        assert!(matches!(
            next.finish(&storage).await,
            Err(crate::StorageError::Conflict(_))
        ));
        let after = Read::default();
        let active = after.for_space(&storage, "s").await.unwrap();
        assert!(active.lookup(&storage, &id, "a", &|_| true).is_none());
    }
}
