//! Active assertion IDs grouped by space and case-sensitive raw predicate.
//! The MCP filter is a substring, so an exact-key lookup alone can lose rows.
use super::{json_string_field, Assertion, ElephantDb, ElephantDbError, RecordId, Result};
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::ops::Bound::{Excluded, Unbounded};

#[derive(Debug, Clone, Default)]
pub struct PredicateIndex {
    by_space: HashMap<String, HashMap<Option<String>, BTreeSet<RecordId>>>,
}

impl PredicateIndex {
    pub(super) fn insert(&mut self, space: &str, id: &RecordId, row: &serde_json::Value) {
        // Keep legacy malformed rows on the decode path instead of
        // silently hiding them or making recovery reject an old checkpoint.
        let predicate = json_string_field(row, "predicate_raw").map(str::to_owned);
        self.by_space
            .entry(space.to_owned())
            .or_default()
            .entry(predicate)
            .or_default()
            .insert(id.clone());
    }
}

impl ElephantDb {
    /// Reads up to `limit` active stored candidates after an exclusive cursor.
    /// Only distinct predicate names are scanned. Merge matching ID ranges
    /// lazily in the same UUID order as canonical assertion ID strings.
    pub fn assertion_predicate_page(
        &self,
        space_id: &str,
        predicate: &str,
        limit: usize,
        cursor: Option<&RecordId>,
    ) -> Result<Vec<Assertion>> {
        let state = self.read_state();
        let Some(buckets) = state.indexes.assertion_predicates.by_space.get(space_id) else {
            return Ok(Vec::new());
        };
        let mut ranges: Vec<_> = buckets
            .iter()
            .filter(|(name, _)| name.as_deref().is_none_or(|name| name.contains(predicate)))
            .map(|(_, ids)| {
                ids.range::<RecordId, _>((cursor.map_or(Unbounded, Excluded), Unbounded))
            })
            .collect();
        let mut heads: BinaryHeap<_> = ranges
            .iter_mut()
            .enumerate()
            .filter_map(|(index, range)| range.next().map(|id| Reverse((id, index))))
            .collect();
        let mut page = Vec::new();
        while page.len() < limit {
            let Some(Reverse((id, index))) = heads.pop() else {
                break;
            };
            let row = state
                .get_visible_record::<Assertion>(space_id, id, false)?
                .ok_or_else(|| {
                    ElephantDbError::DataIntegrity("assertion predicate index out of sync".into())
                })?;
            page.push(row);
            if let Some(next) = ranges[index].next() {
                heads.push(Reverse((next, index)));
            }
        }
        drop(state);
        Ok(page)
    }
}
