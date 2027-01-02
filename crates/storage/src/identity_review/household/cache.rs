//! Store-local, bounded reuse for a stable Surreal read. The canonical epoch
//! covers domain records and the private writer revision also covers receipts,
//! protected pairs and old-space moves. Both must bracket the whole request.
//! A different reader must independently reproduce every policy decision.
use super::{changes, Group, Household, Neighbors};
use crate::reference_fence::{reference_guard_revision, ReferenceGuardRevision};
use crate::{StorageClient, StorageResult};
use elephant_types::records::BaseFields;
use elephant_types::RecordId;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_GROUPS: usize = 16;
pub(super) const MAX_MEMBERS: usize = 2048;
const MAX_ENVELOPES: usize = 16_384;
const MAX_AGE: Duration = Duration::from_secs(120);

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Stamp {
    pub(super) clock: Option<changes::Clock>,
    pub(super) binding: Option<elephant_types::provider_binding::ModelBindingProvenance>,
    revision: ReferenceGuardRevision,
    epoch: String,
    generation: String,
}

impl Stamp {
    pub(super) async fn observe(
        client: &StorageClient,
        space: &str,
        epoch: Option<&str>,
        generation: &str,
    ) -> StorageResult<Option<Self>> {
        let Some(epoch) = epoch.filter(|_| !client.is_embedded()) else {
            return Ok(None);
        };
        // Document writes also rotate space_config.processing.index_generation.
        // Compare only the effective approval for this operation.
        let binding = match crate::SpaceConfigRepository::new(client.clone())
            .authorize_model_operation(
                space,
                elephant_types::provider_binding::ModelOperation::IdentityDisambiguation,
                None,
            )
            .await
        {
            Ok(resolved) => Some(resolved.provenance),
            Err(crate::space_config_repository::SpaceResolutionError::Storage(error)) => {
                return Err(error)
            }
            _ => None,
        };
        let revision = reference_guard_revision(client, space).await?;
        let clock = changes::Clock::read(client, space).await?;
        Ok(revision.initialized().then(|| Self {
            clock,
            binding,
            revision,
            epoch: epoch.to_owned(),
            generation: generation.to_owned(),
        }))
    }
}

#[derive(Default, Clone)]
struct Checks {
    by_id: BTreeMap<RecordId, Vec<(BaseFields, bool)>>,
    count: usize,
}

#[derive(Default)]
pub(super) struct Trace(Mutex<Checks>);

impl Trace {
    pub(super) fn record(&self, base: &BaseFields, allowed: bool) {
        let Ok(mut checks) = self.0.lock() else {
            return;
        };
        if checks.count >= MAX_ENVELOPES {
            return;
        }
        let rows = checks.by_id.entry(base.id.clone()).or_default();
        if !rows
            .iter()
            .any(|(prior, answer)| prior == base && *answer == allowed)
        {
            rows.push((base.clone(), allowed));
            checks.count += 1;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Complete,
    Refresh,
    Partial,
}

#[derive(Clone)]
struct Entry {
    created: Instant,
    stamp: Stamp,
    attribution: Option<String>,
    checks: Arc<Checks>,
    group: Arc<Group>,
    neighbors: Option<Arc<Neighbors>>,
    state: State,
    proofs: Option<Arc<super::Decisions>>,
    inputs: Arc<changes::Inputs>,
}

#[derive(Default)]
pub struct Cache(Mutex<VecDeque<Arc<Entry>>>, Mutex<VecDeque<Page>>);

/// Progress through a ranked relationship scan. Each consumed rank holds
/// either a digest for deduplication or a skip. No record content is cached.
pub type RelationshipPrefix = BTreeMap<usize, Option<[u8; 32]>>;

struct Page {
    created: Instant,
    stamp: Stamp,
    query: [u8; 32],
    offset: usize,
    prefix: Arc<RelationshipPrefix>,
}

impl Household<'_> {
    /// Skip an already consumed prefix on a stable store. A miss replays
    /// the visible offset under the ordinary read checks.
    pub fn relationship_prefix(
        &self,
        query: [u8; 32],
        offset: usize,
    ) -> Option<RelationshipPrefix> {
        let stamp = self.stamp.as_ref()?;
        let pages = self.storage?.household_cache.1.lock().ok()?;
        let page = pages.iter().rev().find(|page| {
            page.offset == offset
                && page.query == query
                && &page.stamp == stamp
                && page.created.elapsed() < MAX_AGE
        })?;
        let prefix = Arc::clone(&page.prefix);
        drop(pages);
        Some((*prefix).clone())
    }

    /// Reuse only scan positions. Each subsequent result needs fresh proof.
    pub fn remember_relationship_prefix(
        &self,
        query: [u8; 32],
        offset: usize,
        prefix: RelationshipPrefix,
    ) {
        let (Some(client), Some(stamp)) = (self.storage, &self.stamp) else {
            return;
        };
        if prefix.len() > MAX_ENVELOPES {
            return;
        }
        if let Ok(mut pages) = client.household_cache.1.lock() {
            pages.retain(|page| {
                page.created.elapsed() < MAX_AGE && (page.query != query || page.offset != offset)
            });
            if pages.len() >= MAX_GROUPS {
                pages.pop_front();
            }
            pages.push_back(Page {
                created: Instant::now(),
                stamp: stamp.clone(),
                query,
                offset,
                prefix: Arc::new(prefix),
            });
        }
    }
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HouseholdCache")
    }
}

pub(super) enum Lookup {
    Hit,
    Refresh(Arc<Group>),
    Miss,
}

#[derive(serde::Deserialize)]
pub struct ReviewTransition {
    prior_revision: u64,
    current_revision: u64,
    current_epoch: String,
}

impl Cache {
    // Advance by an exact interval of committed changes. Never hold the
    // cache lock over I/O, and replace only the snapshot we actually read.
    pub(super) async fn advance(&self, client: &StorageClient, stamp: &Stamp) -> StorageResult<()> {
        let Some(now) = &stamp.clock else {
            return Ok(());
        };
        let candidates = match self.0.lock() {
            Ok(entries) => entries
                .iter()
                .filter(|e| {
                    e.stamp.generation == stamp.generation
                        && e.stamp.binding == stamp.binding
                        && e.stamp != *stamp
                        && e.stamp.clock.is_some()
                        && e.proofs.is_some()
                        && e.created.elapsed() < MAX_AGE
                })
                .cloned()
                .collect::<Vec<_>>(),
            Err(_) => return Ok(()),
        };
        let mut intervals = Vec::new();
        for entry in candidates {
            let Some(prior) = entry.stamp.clock.as_ref() else {
                continue;
            };
            if !intervals.iter().any(|(clock, _)| clock == prior) {
                intervals.push((prior.clone(), now.since(client, prior).await?));
            }
            let Some(delta) = intervals
                .iter()
                .find(|(clock, _)| clock == prior)
                .and_then(|(_, d)| d.as_ref())
            else {
                continue;
            };
            let Some(proofs) = &entry.proofs else {
                continue;
            };
            if proofs.keys().any(|key| !entry.inputs.contains_key(key)) {
                continue;
            }
            let changed =
                |edge: &(RecordId, RecordId)| !entry.inputs[edge].is_disjoint(&delta.keys);
            let mut next = (*entry).clone();
            if delta.pairs || proofs.keys().any(changed) {
                let mut kept = (**proofs).clone();
                kept.retain(|edge, _| !changed(edge));
                diagnostic("carry", "input_versions", kept.len());
                next.proofs = Some(Arc::new(kept));
                next.state = State::Refresh;
                if delta.pairs {
                    next.neighbors = None;
                }
            } else {
                diagnostic("carry", "unchanged_inputs", proofs.len());
            }
            next.stamp = stamp.clone();
            next.created = Instant::now();
            if let Ok(mut entries) = self.0.lock() {
                if let Some(slot) = entries.iter_mut().find(|other| Arc::ptr_eq(&entry, other)) {
                    *slot = Arc::new(next);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn has_proofs(&self, epoch: &str) -> bool {
        self.0.lock().is_ok_and(|entries| {
            entries.iter().any(|entry| {
                entry.stamp.epoch == epoch
                    && entry.proofs.is_some()
                    && entry.created.elapsed() < MAX_AGE
            })
        })
    }

    // Called only for a successful, private review-only transaction. Never
    // carry a group as a result. Reload the nominations and recompute
    // uniqueness and vetoes, including all changed edges, on the next read.
    pub(crate) fn after_reviews(
        &self,
        request: &crate::canonical_commit::CanonicalCommit,
        transition: &ReviewTransition,
    ) {
        let Ok(mut entries) = self.0.lock() else {
            return;
        };
        for slot in entries.iter_mut() {
            if slot.stamp.epoch != request.plan.observed_epoch || slot.created.elapsed() >= MAX_AGE
            {
                continue;
            }
            let Some(revision) = slot.stamp.revision.after_review(
                &request.space_id,
                transition.prior_revision,
                transition.current_revision,
            ) else {
                continue;
            };
            let Some(proofs) = slot.proofs.as_ref() else {
                continue;
            };
            let mut unchanged = (**proofs).clone();
            for write in &request.plan.identity_reviews {
                unchanged.remove(&(write.pair.left.clone(), write.pair.right.clone()));
            }
            if unchanged.is_empty() {
                continue;
            }
            diagnostic("carry", "review_only", unchanged.len());
            *slot = Arc::new(Entry {
                created: slot.created,
                stamp: Stamp {
                    revision,
                    clock: slot.stamp.clock.clone(),
                    binding: slot.stamp.binding.clone(),
                    epoch: transition.current_epoch.clone(),
                    generation: slot.stamp.generation.clone(),
                },
                attribution: slot.attribution.clone(),
                checks: slot.checks.clone(),
                group: slot.group.clone(),
                neighbors: None,
                state: State::Refresh,
                proofs: Some(Arc::new(unchanged)),
                inputs: slot.inputs.clone(),
            });
        }
    }
}

impl Entry {
    fn mismatch(&self, stamp: &Stamp, attribution: Option<&str>) -> Option<&'static str> {
        if self.created.elapsed() >= MAX_AGE {
            return Some("expired");
        }
        if self.stamp.generation != stamp.generation {
            return Some("grant");
        }
        if self.stamp.clock != stamp.clock || self.stamp.binding != stamp.binding {
            return Some("inputs");
        }
        if self.stamp.epoch != stamp.epoch {
            return Some("epoch");
        }
        if self.stamp.revision != stamp.revision {
            return Some("writer_revision");
        }
        if self.attribution.as_deref() != attribution {
            return Some("attribution");
        }
        None
    }
}

// Counts and fixed labels only. Never log record IDs, queries, grants or policy inputs.
pub(super) fn diagnostic(outcome: &str, reason: &str, count: usize) {
    tracing::debug!(target:"recall_household_cache", outcome, reason, count, "household group reuse");
}

impl Household<'_> {
    pub(super) fn allowed(&self, base: &BaseFields) -> bool {
        changes::record(&base.id);
        let allowed = (self.authorize)(base);
        if self.stamp.is_some() {
            self.trace.record(base, allowed);
        }
        allowed
    }

    // The graph contains nominations only. Reusing it cannot authorize
    // a member, but avoids a full pair scan for unrelated search terms.
    pub(super) fn cached_neighbors(&self, client: &StorageClient) -> Option<Arc<Neighbors>> {
        let stamp = self.stamp.as_ref()?;
        let entries = client.household_cache.0.lock().ok()?;
        entries
            .iter()
            .rev()
            .find(|entry| entry.created.elapsed() < MAX_AGE && entry.stamp == *stamp)?
            .neighbors
            .clone()
    }

    pub(super) fn restore_group(&mut self, client: &StorageClient, id: &RecordId) -> Lookup {
        let Some(stamp) = &self.stamp else {
            let reason = if self.epoch.is_none() {
                "missing_epoch"
            } else {
                "missing_revision"
            };
            diagnostic("miss", reason, 0);
            return Lookup::Miss;
        };
        let Ok(entries) = client.household_cache.0.lock() else {
            diagnostic("miss", "cache_lock", 0);
            return Lookup::Miss;
        };
        let retained = entries.len();
        let mut reason = if retained == 0 {
            "empty"
        } else {
            "other_group"
        };
        let mut candidates = Vec::new();
        for entry in entries.iter().rev() {
            if entry.state != State::Complete && &entry.group.anchor.base.id != id {
                continue;
            }
            if &entry.group.anchor.base.id != id
                && entry
                    .group
                    .members
                    .binary_search_by(|(row, _)| row.base.id.cmp(id))
                    .is_err()
            {
                continue;
            }
            if let Some(mismatch) = entry.mismatch(stamp, self.attribution) {
                if reason == "other_group" {
                    reason = mismatch;
                }
            } else {
                candidates.push(entry.clone());
            }
        }
        drop(entries);
        // Concurrent searches can finish out of order. Prefer a complete
        // group, then the most advanced compatible checkpoint.
        candidates.sort_by_key(|entry| {
            (
                entry.state != State::Complete,
                std::cmp::Reverse(entry.proofs.as_ref().map_or(0, |proofs| proofs.len())),
            )
        });
        for entry in candidates {
            if entry
                .checks
                .by_id
                .values()
                .flatten()
                .all(|(base, result)| (self.authorize)(base) == *result)
            {
                if entry.state != State::Complete {
                    let Some(proofs) = &entry.proofs else {
                        continue;
                    };
                    // A refreshed group will be stored under this request's
                    // complete trace, including the prior reader's checks.
                    for (base, result) in entry.checks.by_id.values().flatten() {
                        self.trace.record(base, *result);
                    }
                    self.inputs.extend(proofs.keys().filter_map(|edge| {
                        entry
                            .inputs
                            .get(edge)
                            .map(|keys| (edge.clone(), keys.clone()))
                    }));
                    self.checked.extend((**proofs).clone());
                    self.carried = true;
                    let reason = if entry.state == State::Partial {
                        "resume"
                    } else {
                        "review_only"
                    };
                    diagnostic("refresh", reason, proofs.len());
                    return Lookup::Refresh(entry.group.clone());
                }
                self.consumed
                    .extend(entry.inputs.values().flatten().copied());
                self.reused.insert(entry.group.anchor.base.id.clone());
                self.install_group(entry.group.clone());
                diagnostic("hit", "verified", retained);
                return Lookup::Hit;
            }
            reason = "authorization";
        }
        diagnostic("miss", reason, retained);
        Lookup::Miss
    }

    pub(super) fn remember_groups(&self, client: &StorageClient, stamp: &Stamp) {
        // A restored group has a separate authorization trace. Never publish
        // it again under the trace of a partially cached request.
        let progress = self
            .progress
            .as_ref()
            .filter(|_| !self.partial.is_empty() && !self.checked.is_empty());
        if progress.is_none() && self.groups.len() == self.reused.len() {
            diagnostic(
                "skip",
                if self.reused.is_empty() {
                    "no_group"
                } else {
                    "already_reused"
                },
                self.groups.len(),
            );
            return;
        }
        let Ok(trace) = self.trace.0.lock() else {
            diagnostic("skip", "trace_lock", 0);
            return;
        };
        if trace.count == 0 || trace.count >= MAX_ENVELOPES {
            diagnostic(
                "skip",
                if trace.count == 0 {
                    "no_checks"
                } else {
                    "check_limit"
                },
                trace.count,
            );
            return;
        }
        let checks = Arc::new(trace.clone());
        let inputs = Arc::new(self.inputs.clone());
        let proofs = (self.checked.len() <= MAX_ENVELOPES
            && crate::read_eligibility::all_receipts_present())
        .then(|| Arc::new(self.checked.clone()));
        drop(trace);
        let neighbors = (self.neighbors.values().map(Vec::len).sum::<usize>() <= 65_536)
            .then(|| self.neighbors.clone());
        let Ok(mut entries) = client.household_cache.0.lock() else {
            diagnostic("skip", "cache_lock", 0);
            return;
        };
        entries.retain(|entry| entry.created.elapsed() < MAX_AGE);
        let completed = self
            .groups
            .iter()
            .filter(|(root, _)| !self.reused.contains(*root))
            .map(|(_, group)| (group.clone(), State::Complete));
        // Only a fully checked pair with a current receipt is resumable.
        // A checkpoint is never returned as a group, even for the same caller.
        let partial = progress
            .filter(|_| proofs.is_some())
            .map(|group| (Arc::new(group.clone()), State::Partial));
        for (group, state) in completed.chain(partial) {
            if group.members.len() > MAX_MEMBERS {
                diagnostic("skip", "member_limit", group.members.len());
                continue;
            }
            if entries.len() == MAX_GROUPS {
                entries.pop_front();
            }
            if state == State::Partial {
                diagnostic("store", "partial", self.checked.len());
            } else {
                diagnostic("store", "verified", group.members.len());
            }
            entries.push_back(Arc::new(Entry {
                created: Instant::now(),
                stamp: stamp.clone(),
                attribution: self.attribution.map(str::to_owned),
                checks: checks.clone(),
                group,
                neighbors: neighbors.clone(),
                state,
                proofs: proofs.clone(),
                inputs: inputs.clone(),
            }));
        }
    }
}
