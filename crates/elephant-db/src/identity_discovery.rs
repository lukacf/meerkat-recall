//! Lazy, derived ID indexes for the identity maintenance worker. The first
//! lookup after a table change reads its physical keys once. Subsequent
//! windows are slices/keyed lookups. Each affected table owns its own cache.
use crate::{ElephantDb, ElephantDbState};
use elephant_types::{RecordId, TableName};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::OnceLock;

type EntityPair = (String, String);

#[derive(Debug, Clone, Default)]
pub struct DiscoveryIndexes {
    entities: OnceLock<OrderedIds>,
    names: OnceLock<NameIndex>,
    candidates: OnceLock<Candidates>,
    rels: OnceLock<Evidence>,
    assertions: OnceLock<Evidence>,
}

#[derive(Debug, Clone, Default)]
struct Candidates {
    ids: OrderedIds,
    pairs: HashMap<String, HashMap<EntityPair, bool>>,
}

type DatedId = (std::cmp::Reverse<chrono::DateTime<chrono::Utc>>, RecordId);
type NameIndex = HashMap<String, HashMap<String, Vec<DatedId>>>;
type OrderedIds = HashMap<String, Vec<RecordId>>;
type Evidence = HashMap<String, HashMap<String, BTreeSet<RecordId>>>;

impl DiscoveryIndexes {
    pub(super) fn invalidate(&mut self, table: TableName) {
        match table {
            TableName::Entity => {
                self.entities.take();
                self.names.take();
            }
            TableName::IdentityCandidate => {
                self.candidates.take();
            }
            TableName::Rel => {
                self.rels.take();
            }
            TableName::Assertion => {
                self.assertions.take();
            }
            _ => {}
        }
    }
}

fn ordered_ids(state: &ElephantDbState, table: TableName) -> OrderedIds {
    let mut ids = OrderedIds::new();
    if let Some(rows) = state.tables.get(&table) {
        for (id, row) in rows {
            if let Some(space) = row["space_id"].as_str() {
                ids.entry(space.to_owned()).or_default().push(id.clone());
            }
        }
        for page in ids.values_mut() {
            page.sort_unstable();
        }
    }
    ids
}

fn candidate_index(state: &ElephantDbState) -> &Candidates {
    state.indexes.identity.candidates.get_or_init(|| {
        let mut candidates = Candidates {
            ids: ordered_ids(state, TableName::IdentityCandidate),
            ..Default::default()
        };
        if let Some(rows) = state.tables.get(&TableName::IdentityCandidate) {
            for row in rows.values() {
                if !row["deleted_at"].is_null() {
                    continue;
                }
                let (Some(space), Some(a), Some(b)) = (
                    row["space_id"].as_str(),
                    row["entity_a"].as_str(),
                    row["entity_b"].as_str(),
                ) else {
                    continue;
                };
                let pair = if a < b {
                    (a.to_owned(), b.to_owned())
                } else {
                    (b.to_owned(), a.to_owned())
                };
                let closed = candidates
                    .pairs
                    .entry(space.to_owned())
                    .or_default()
                    .entry(pair)
                    .or_default();
                *closed |= row["status"].as_str() != Some("pending");
            }
        }
        candidates
    })
}

impl ElephantDb {
    /// Private discovery hints. Re-read the records before authorizing review.
    pub fn identity_name_ids(&self, space: &str, names: &[String]) -> Vec<RecordId> {
        let state = self.read_state();
        let index = state.indexes.identity.names.get_or_init(|| {
            let mut index = NameIndex::new();
            if let Some(rows) = state.tables.get(&TableName::Entity) {
                for (id, row) in rows {
                    if !row["deleted_at"].is_null() || row["status"] != "active" {
                        continue;
                    }
                    let (Some(space), Some(name), Some(created)) = (
                        row["space_id"].as_str(),
                        row["display_name"].as_str(),
                        row["created_at"].as_str().and_then(|s| s.parse().ok()),
                    ) else {
                        continue;
                    };
                    let key = name
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_lowercase();
                    index
                        .entry(space.to_owned())
                        .or_default()
                        .entry(key)
                        .or_default()
                        .push((std::cmp::Reverse(created), id.clone()));
                }
            }
            index
        });
        let Some(labels) = index.get(space) else {
            return Vec::new();
        };
        let mut hits: Vec<_> = names
            .iter()
            .filter_map(|name| labels.get(name))
            .flatten()
            .collect();
        hits.sort_unstable();
        let ids = hits.into_iter().map(|(_, id)| id.clone()).collect();
        drop(state);
        ids
    }

    /// One ordered physical ID window. Deleted records consume positions.
    pub fn identity_discovery_ids(
        &self,
        table: TableName,
        space: &str,
        offset: usize,
        limit: usize,
    ) -> Vec<RecordId> {
        let state = self.read_state();
        let ids = match table {
            TableName::Entity => state
                .indexes
                .identity
                .entities
                .get_or_init(|| ordered_ids(&state, table)),
            TableName::IdentityCandidate => &candidate_index(&state).ids,
            _ => return Vec::new(),
        };
        let page = ids
            .get(space)
            .and_then(|ids| ids.get(offset..))
            .map_or_else(Vec::new, |suffix| {
                suffix[..suffix.len().min(limit)].to_vec()
            });
        drop(state);
        page
    }

    /// The first incident evidence IDs in stable order across both endpoints.
    pub fn identity_evidence_ids(
        &self,
        table: TableName,
        space: &str,
        a: &str,
        b: &str,
        limit: usize,
    ) -> Vec<RecordId> {
        let state = self.read_state();
        let (cache, fields) = match table {
            TableName::Rel => (&state.indexes.identity.rels, ["in", "out"]),
            TableName::Assertion => (
                &state.indexes.identity.assertions,
                ["subject_entity", "object_entity"],
            ),
            _ => return Vec::new(),
        };
        let index = cache.get_or_init(|| {
            let mut index = Evidence::new();
            if let Some(rows) = state.tables.get(&table) {
                for (id, row) in rows {
                    let Some(space) = row["space_id"].as_str() else {
                        continue;
                    };
                    if !row["deleted_at"].is_null() {
                        continue;
                    }
                    for endpoint in fields.iter().filter_map(|field| row[*field].as_str()) {
                        index
                            .entry(space.to_owned())
                            .or_default()
                            .entry(endpoint.to_owned())
                            .or_default()
                            .insert(id.clone());
                    }
                }
            }
            index
        });
        let Some(endpoints) = index.get(space) else {
            return Vec::new();
        };
        let mut ids = BTreeSet::new();
        for endpoint in [a, b] {
            if let Some(matches) = endpoints.get(endpoint) {
                ids.extend(matches.iter().take(limit));
            }
        }
        let page = ids.into_iter().take(limit).cloned().collect();
        drop(state);
        page
    }

    /// Exact pair existence, optionally restricted to decided rows. Legacy or
    /// human rejections close a pair even if it also has a pending record.
    pub fn identity_pairs_on_file(
        &self,
        space: &str,
        pairs: &HashSet<EntityPair>,
        decided_only: bool,
    ) -> HashSet<EntityPair> {
        let state = self.read_state();
        let Some(on_file) = candidate_index(&state).pairs.get(space) else {
            return HashSet::new();
        };
        pairs
            .iter()
            .filter(|pair| {
                on_file
                    .get(*pair)
                    .is_some_and(|&closed| !decided_only || closed)
            })
            .cloned()
            .collect()
    }
}
