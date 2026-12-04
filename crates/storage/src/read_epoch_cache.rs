//! Request-scoped reuse of source heads and source rows, bound to per-space
//! canonical epochs.
//!
//! One read request looks up the same few source heads and source rows tens of
//! thousands of times while it projects records. Every write to a source head
//! or a source row rotates its space's canonical epoch in the same transaction
//! (native triggers 031 and 044/045 including the old space of a moved row;
//! embedded core replace/hard-delete and fenced extension upserts). This cache
//! serves such a value again only while that epoch is unchanged.
//!
//! The contract:
//!
//! - a value, including absence, is bound to a token read before it and
//!   confirmed by a fresh token read after it; a fill whose bracket moved is
//!   not retained, so an old value never carries a newer token;
//! - entries are served only inside a record projection, and the tokens of all
//!   cached spaces are re-read at every record boundary; a missing, malformed,
//!   unreadable or changed token drops that space's entries;
//! - only successful reads are retained; no error is remembered;
//! - only raw rows are held, never an authorization decision or a currentness
//!   verdict; callers still authorize every use;
//! - dropping entries never touches first observations: a later fresh read is
//!   still compared against them and a real change still conflicts;
//! - this is the weaker of the two contracts: after a token change the record
//!   is revalidated by fresh reads and succeeds when the values it depends on
//!   are back at what was first observed (A to B to A), instead of refusing on
//!   the token change alone;
//! - nested projection tails may skip re-reading heads and source rows when
//!   every observed space still has the epochs of the last full verification
//!   (the watermark); request and batch fences stay full and uncached.
//!
//! Source identities, manifests, commit receipts, operations, erasure inputs
//! and support populations (with their global support-index nonce) are not
//! cached here: they are outside the epoch or have old-space gaps.
//!
//! The cache lives in one [`crate::read_eligibility::ReadEligibility`] request
//! scope and is never shared between requests.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use elephant_types::publication::SourceHead;
use elephant_types::records::Source;

type Epochs = BTreeMap<String, String>;

struct Space {
    token: String,
    heads: BTreeMap<String, Option<SourceHead>>,
    sources: BTreeMap<String, Option<Source>>,
}

impl Space {
    const fn new(token: String) -> Self {
        Self {
            token,
            heads: BTreeMap::new(),
            sources: BTreeMap::new(),
        }
    }
}

/// Per-request counters, reported once when the request fence completes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Values served from the cache.
    pub hits: u64,
    /// Fresh reads retained under a confirmed token.
    pub fills: u64,
    /// Times a space's entries were dropped because its epoch moved: the
    /// records read after that revalidate with fresh reads.
    pub revalidations: u64,
    /// Nested tails that skipped re-reading heads and source rows.
    pub nested_skips: u64,
    /// Nested tails that ran the full check.
    pub nested_full: u64,
}

#[derive(Default)]
struct Inner {
    depth: usize,
    spaces: BTreeMap<String, Space>,
    watermark: Option<Epochs>,
    stats: Stats,
}

/// Request-scoped epoch-bound head and source-row cache.
#[derive(Default)]
pub struct EpochCache {
    inner: Mutex<Inner>,
    /// Test control: serve and retain nothing, never skip a nested fence.
    disabled: bool,
}

/// Marks one record projection in progress; entries are served only inside one.
pub struct Projection(Arc<EpochCache>);

impl Drop for Projection {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.0.inner.lock() {
            inner.depth = inner.depth.saturating_sub(1);
        }
    }
}

impl EpochCache {
    /// Enter a record projection.
    pub fn enter(this: &Arc<Self>) -> Projection {
        if let Ok(mut inner) = this.inner.lock() {
            inner.depth += 1;
        }
        Projection(Arc::clone(this))
    }

    const fn enabled(&self) -> bool {
        !self.disabled
    }

    fn with<R>(&self, f: impl FnOnce(&mut Inner) -> Option<R>) -> Option<R> {
        if !self.enabled() {
            return None;
        }
        let mut inner = self.inner.lock().ok()?;
        if inner.depth == 0 {
            return None;
        }
        let result = f(&mut inner);
        drop(inner);
        result
    }

    /// Whether a fresh read may be bound to a token now.
    pub fn active(&self) -> bool {
        self.with(|_| Some(())).is_some()
    }

    /// Spaces whose entries must be reconfirmed at a record boundary.
    pub fn spaces(&self) -> Vec<String> {
        self.with(|inner| Some(inner.spaces.keys().cloned().collect()))
            .unwrap_or_default()
    }

    /// Keep a space's entries only if `current` is the token they are bound to.
    pub fn confirm(&self, space: &str, current: Option<&str>) {
        if let Ok(mut inner) = self.inner.lock() {
            if inner
                .spaces
                .get(space)
                .is_some_and(|entries| Some(entries.token.as_str()) != current)
            {
                inner.spaces.remove(space);
                inner.stats.revalidations += 1;
            }
        }
    }

    /// The token a value read now may be bound to, if this space has one.
    pub fn token(&self, space: &str) -> Option<String> {
        self.with(|inner| inner.spaces.get(space).map(|entries| entries.token.clone()))
    }

    /// A cache hit: `Some(value)`, where the value may be a cached absence.
    #[expect(
        clippy::option_option,
        reason = "Outer None is a miss; inner None is a cached absence."
    )]
    pub fn head(&self, space: &str, source: &str) -> Option<Option<SourceHead>> {
        self.with(|inner| {
            let hit = inner.spaces.get(space)?.heads.get(source).cloned()?;
            inner.stats.hits += 1;
            Some(hit)
        })
    }

    /// A cache hit: `Some(value)`, where the value may be a cached absence.
    #[expect(
        clippy::option_option,
        reason = "Outer None is a miss; inner None is a cached absence."
    )]
    pub fn source(&self, space: &str, source: &str) -> Option<Option<Source>> {
        self.with(|inner| {
            let hit = inner.spaces.get(space)?.sources.get(source).cloned()?;
            inner.stats.hits += 1;
            Some(hit)
        })
    }

    pub fn fill_head(
        &self,
        space: &str,
        source: String,
        before: &str,
        after: Option<&str>,
        value: Option<SourceHead>,
    ) {
        self.fill(space, before, after, |entries| {
            entries.heads.insert(source, value);
        });
    }

    pub fn fill_source(
        &self,
        space: &str,
        source: String,
        before: &str,
        after: Option<&str>,
        value: Option<Source>,
    ) {
        self.fill(space, before, after, |entries| {
            entries.sources.insert(source, value);
        });
    }

    fn fill(
        &self,
        space: &str,
        before: &str,
        after: Option<&str>,
        insert: impl FnOnce(&mut Space),
    ) {
        let _ = self.with(|inner| {
            if after != Some(before) {
                // The bracket moved: the value may predate the new token.
                if inner.spaces.remove(space).is_some() {
                    inner.stats.revalidations += 1;
                }
                if let Some(after) = after {
                    inner
                        .spaces
                        .insert(space.to_owned(), Space::new(after.to_owned()));
                }
                return Some(());
            }
            let entries = inner
                .spaces
                .entry(space.to_owned())
                .or_insert_with(|| Space::new(before.to_owned()));
            if entries.token != before {
                *entries = Space::new(before.to_owned());
            }
            insert(entries);
            inner.stats.fills += 1;
            Some(())
        });
    }

    /// Epochs of the last full verification whose bracket did not move.
    pub fn watermark(&self) -> Option<Epochs> {
        if !self.enabled() {
            return None;
        }
        self.inner.lock().ok()?.watermark.clone()
    }

    /// Count one nested tail, skipped or full.
    pub fn count_nested(&self, skipped: bool) {
        if let Ok(mut inner) = self.inner.lock() {
            if skipped {
                inner.stats.nested_skips += 1;
            } else {
                inner.stats.nested_full += 1;
            }
        }
    }

    pub fn stats(&self) -> Stats {
        self.inner
            .lock()
            .map_or_else(|_| Stats::default(), |inner| inner.stats)
    }

    pub fn set_watermark(&self, epochs: Option<Epochs>) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.watermark = epochs;
        }
    }

    #[cfg(test)]
    pub fn disabled() -> Self {
        Self {
            disabled: true,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub fn retained(&self) -> (usize, usize) {
        self.inner.lock().map_or((0, 0), |inner| {
            inner
                .spaces
                .values()
                .fold((0, 0), |(heads, sources), space| {
                    (heads + space.heads.len(), sources + space.sources.len())
                })
        })
    }
}
