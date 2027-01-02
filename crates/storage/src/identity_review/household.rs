//! Request-local household views. A designation can affect search order.
//! Only a currently authorized direct edge can combine records.
mod batch;
mod cache;
pub(crate) mod changes;
pub(crate) mod witness;
use super::{anchors, decision, grant, pairs, Answer, Decision, EntityPair, SpaceGrant};
use crate::canonical_commit::CanonicalRepository;
use crate::entity_repository::{
    entity_is_attributed_to, entity_search_rank, first_person_hit, is_source_inventory_entity,
};
use crate::read_eligibility::{ReadAuthorization, ReadEligibility};
use crate::{EntityRepository, Repository, SearchCriteria, StorageClient, StorageResult};
pub(crate) use cache::Cache;
pub use cache::RelationshipPrefix;
use elephant_types::records::base::SubjectsState;
use elephant_types::records::{BaseFields, Entity};
use elephant_types::{Link, RecordId, TableName};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Wire-only additions stay outside writable entity metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityView {
    /// The ordinary projected record, or the authorized household record.
    #[serde(flatten)]
    pub entity: Entity,
    /// Each original is independently readable by ID.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_records: Vec<Original>,
    /// Total visible originals when the search preview is truncated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_record_count: Option<usize>,
    /// Search exhausted its proof budget. Omitted links are undecided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_records_partial: Option<bool>,
}

/// References to one authorized source-local record. No private review text.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Original {
    /// Physical record ID.
    pub id: RecordId,
    /// Original spelling.
    pub display_name: String,
    /// Source references on the projected original.
    pub sources: Vec<RecordId>,
    /// Revalidated assertion citations for the direct decision.
    pub assertion_ids: Vec<RecordId>,
}

impl Original {
    fn new(row: &Entity, citations: &[RecordId]) -> Self {
        Self {
            id: row.base.id.clone(),
            display_name: row.display_name.clone(),
            sources: row.base.provenance.sources.clone(),
            assertion_ids: citations.to_vec(),
        }
    }
}

impl From<Entity> for EntityView {
    fn from(entity: Entity) -> Self {
        Self {
            entity,
            linked_records: Vec::new(),
            linked_record_count: None,
            linked_records_partial: None,
        }
    }
}

/// Use the reader's ordinary per-table scopes, including the entity's
/// implicit self subject. A private review grant never confers read access.
pub fn authorized(base: &BaseFields, check: impl Fn(&BaseFields, &str) -> bool) -> bool {
    match base.id.table() {
        TableName::Entity => {
            let mut envelope = base.clone();
            if !envelope
                .subjects
                .iter()
                .any(|subject| subject.id() == &base.id)
            {
                envelope.subjects.push(Link::new(base.id.clone()));
            }
            if envelope.subjects_state == SubjectsState::Unknown {
                envelope.subjects_state = SubjectsState::Complete;
            }
            check(&envelope, "read:entity")
        }
        // An ordinary entity read checks its source's envelope under the
        // entity's own scope. A join shows nothing beyond the two records, so
        // it asks no more. Otherwise a reader without `read:source` opens
        // every original one by one and never sees that they belong together.
        TableName::Source => check(base, "read:entity"),
        TableName::Doc | TableName::DocRevision | TableName::DocNode | TableName::Assertion => {
            check(
                base,
                crate::action_disposition::dependency_scope(base.id.table()),
            )
        }
        _ => false,
    }
}

#[derive(Clone)]
struct Group {
    anchor: Entity,
    members: Vec<(Entity, Vec<RecordId>)>,
}

impl Group {
    fn view(&self, limit: usize) -> EntityView {
        EntityView {
            entity: self.anchor.clone(),
            linked_records_partial: None,
            linked_record_count: (self.members.len() > limit).then_some(self.members.len()),
            linked_records: self
                .members
                .iter()
                .take(limit)
                .map(|(row, citations)| Original::new(row, citations))
                .collect(),
        }
    }
}

type Decisions = BTreeMap<(RecordId, RecordId), Option<Decision>>;
type Neighbors = BTreeMap<RecordId, Vec<RecordId>>;

/// One reader, one space, one request. Hints never authorize a result.
pub struct Household<'a> {
    storage: Option<&'a StorageClient>,
    space: &'a str,
    authorize: &'a ReadAuthorization<'a>,
    attribution: Option<&'a str>,
    delegation: Option<SpaceGrant>,
    epoch: Option<String>,
    anchors: BTreeSet<RecordId>,
    ranked_anchor: bool,
    promoted: BTreeSet<RecordId>,
    prefix: Vec<Entity>,
    neighbors: Arc<Neighbors>,
    checked: Decisions,
    inputs: changes::Inputs,
    consumed: changes::Keys,
    carried: bool,
    groups: BTreeMap<RecordId, Arc<Group>>,
    stamp: Option<cache::Stamp>,
    trace: cache::Trace,
    reused: BTreeSet<RecordId>,
    search_budget: Duration,
    partial: BTreeSet<RecordId>,
    // One group can exhaust the shared proof budget. These verified leaves
    // are preview data only and never participate in ownership or folding.
    progress: Option<Group>,
    owners: BTreeMap<RecordId, RecordId>,
}

impl<'a> Household<'a> {
    /// Load compact pair hints once. Expensive proofs are checked only
    /// for groups touched by a visible hit.
    pub async fn open(
        storage: Option<&'a StorageClient>,
        space: &'a str,
        authorize: &'a ReadAuthorization<'a>,
        attribution: Option<&'a str>,
    ) -> StorageResult<Self> {
        let mut view = Self {
            storage,
            space,
            authorize,
            attribution,
            delegation: None,
            epoch: None,
            anchors: BTreeSet::new(),
            ranked_anchor: false,
            promoted: BTreeSet::new(),
            prefix: Vec::new(),
            neighbors: Arc::default(),
            checked: BTreeMap::new(),
            inputs: changes::Inputs::new(),
            consumed: changes::Keys::new(),
            carried: false,
            groups: BTreeMap::new(),
            stamp: None,
            trace: cache::Trace::default(),
            reused: BTreeSet::new(),
            search_budget: Duration::from_secs(1),
            partial: BTreeSet::new(),
            progress: None,
            owners: BTreeMap::new(),
        };
        let Some(client) = storage else {
            return Ok(view);
        };
        let Some(g) = grant(client, space).await? else {
            return Ok(view);
        };
        view.anchors.extend(anchors(&g));
        if view.anchors.is_empty() {
            return Ok(view);
        }

        if crate::read_eligibility::omit_household_links() {
            // Keep authorized anchor ranking, but start without any joins,
            // including cached groups and partial search checkpoints.
            view.delegation = Some(g);
            return Ok(view);
        }
        view.epoch = CanonicalRepository::new(client.clone())
            .observe_epoch(space)
            .await?;
        view.stamp =
            cache::Stamp::observe(client, space, view.epoch.as_deref(), &g.generation).await?;
        view.delegation = Some(g);
        if let Some(stamp) = &view.stamp {
            client.household_cache.advance(client, stamp).await?;
        }
        if let Some(hints) = view.cached_neighbors(client) {
            view.neighbors = hints;
        } else {
            let mut neighbors = Neighbors::new();
            for EntityPair { left, right } in pairs(client, space).await? {
                neighbors
                    .entry(left.clone())
                    .or_default()
                    .push(right.clone());
                neighbors.entry(right).or_default().push(left);
            }
            view.neighbors = Arc::new(neighbors);
        }
        Ok(view)
    }

    /// Only rank already authorized results. Designation and direct links
    /// apply to every entity type: schools and companies collect one record
    /// per document just as people do.
    pub fn preferred(&self, view: &EntityView) -> bool {
        !view.linked_records.is_empty() || self.named_anchor(&view.entity)
    }

    fn named_anchor(&self, row: &Entity) -> bool {
        self.anchors.contains(&row.base.id)
            && row.status == elephant_types::records::EntityStatus::Active
            && row.redirect_to.is_none()
            && !is_source_inventory_entity(row)
    }

    /// Surreal orders by ID. Use the same display-name and exact alias
    /// predicates as its query. Identity keys alone are ordinary hits.
    pub fn leads_search(&self, row: &Entity, query: &str) -> bool {
        self.storage.is_some_and(|client| !client.is_embedded())
            && self.named_anchor(row)
            && !query.is_empty()
            && (row
                .display_name
                .to_lowercase()
                .contains(&query.to_ascii_lowercase())
                || row.aliases.iter().any(|alias| alias == query))
    }

    fn matches_filters(&self, row: &Entity, criteria: &SearchCriteria) -> bool {
        criteria
            .entity_type
            .as_ref()
            .is_none_or(|kind| kind == &row.entity_type)
            && self
                .attribution
                .is_none_or(|name| entity_is_attributed_to(row, name))
    }

    /// Matching anchors still need the caller's current-read filter. Unified
    /// search can score these alongside the hits it already retrieved.
    pub async fn matching_anchors(&self, criteria: &SearchCriteria) -> StorageResult<Vec<Entity>> {
        let Some(client) = self.storage else {
            return Ok(Vec::new());
        };
        let Some(query) = criteria.query.as_deref() else {
            return Ok(Vec::new());
        };
        if self.anchors.is_empty() || criteria.include_deleted {
            return Ok(Vec::new());
        }
        let mut anchors = EntityRepository::new(client.clone())
            .get_many(
                self.space,
                &self.anchors.iter().cloned().collect::<Vec<_>>(),
                false,
            )
            .await?;
        anchors.retain(|row| {
            (self.authorize)(&row.base)
                && self.matches_filters(row, criteria)
                && if client.is_embedded() {
                    self.named_anchor(row)
                        && first_person_hit(std::iter::once(row), criteria, true).is_some()
                } else {
                    self.leads_search(row, query)
                }
        });
        Ok(anchors)
    }

    /// Find potential ties beyond the requested page. These rows are private
    /// candidates and must pass the same current-read filter as ordinary hits.
    pub async fn tie_candidates(&self, criteria: &SearchCriteria) -> StorageResult<Vec<Entity>> {
        let Some(client) = self.storage else {
            return Ok(Vec::new());
        };
        let anchors = self.matching_anchors(criteria).await?;
        if !client.is_embedded() {
            return Ok(anchors);
        }
        let names = anchors
            .into_iter()
            .map(|row| {
                row.display_name
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_lowercase()
            })
            .collect::<BTreeSet<_>>();
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let ids = crate::identity_discovery::name_ids(
            client,
            self.space,
            &names.into_iter().collect::<Vec<_>>(),
        )
        .await?;
        let mut hits = EntityRepository::new(client.clone())
            .get_many(self.space, &ids, false)
            .await?;
        hits.retain(|row| {
            self.matches_filters(row, criteria)
                && row.status == elephant_types::records::EntityStatus::Active
                && row.redirect_to.is_none()
                && !is_source_inventory_entity(row)
                && first_person_hit(std::iter::once(row), criteria, true).is_some()
        });
        Ok(hits)
    }

    /// Surreal has no relevance score. Put authorized anchors ahead of its
    /// ID stream. Embedded uses the physical positions of exact score/name
    /// ties, preserving higher scores and the original pagination slots.
    pub async fn tie_order(
        &mut self,
        visible: Vec<Entity>,
        criteria: &SearchCriteria,
    ) -> StorageResult<BTreeMap<RecordId, Entity>> {
        let mut order = BTreeMap::new();
        let Some(query) = criteria.query.as_deref() else {
            return Ok(order);
        };
        if self.storage.is_some_and(|client| !client.is_embedded()) {
            self.prefix = visible
                .into_iter()
                .filter(|row| self.leads_search(row, query))
                .collect();
            self.prefix.sort_by(|a, b| a.base.id.cmp(&b.base.id));
            self.promoted
                .extend(self.prefix.iter().map(|row| row.base.id.clone()));
            self.ranked_anchor |= !self.promoted.is_empty();
            return Ok(order);
        }
        let mut ties = BTreeMap::new();
        for row in visible {
            let view = self.resolve_search(row.clone()).await?;
            if !view.linked_records.is_empty()
                && self.first_hit(&view, criteria) != Some(&row.base.id)
            {
                continue;
            }
            let preferred = self.preferred(&view);
            let key = (entity_search_rank(&row, query), view.entity.display_name);
            ties.entry(key)
                .or_insert_with(Vec::new)
                .push((preferred, row));
        }
        for rows in ties.values_mut() {
            if rows.len() < 2 || !rows.iter().any(|(preferred, _)| *preferred) {
                continue;
            }
            rows.sort_unstable_by(|a, b| a.1.base.id.cmp(&b.1.base.id));
            // Retain the original positions before reordering rows in place.
            #[expect(
                clippy::needless_collect,
                reason = "The next sort mutates the borrowed rows."
            )]
            let slots = rows
                .iter()
                .map(|(_, row)| row.base.id.clone())
                .collect::<Vec<_>>();
            rows.sort_by_key(|(preferred, _)| !preferred);
            for (slot, (_, row)) in slots.into_iter().zip(rows.drain(..)) {
                if slot != row.base.id {
                    order.insert(slot, row);
                }
            }
        }
        Ok(order)
    }

    /// The cursor is still a visible entity ID. After a promoted ID, finish
    /// the prefix and start the ordinary ID stream from its beginning.
    pub fn scan_cursor(&mut self, cursor: Option<String>) -> Option<String> {
        if self.prefix.is_empty() {
            return cursor;
        }
        let after = cursor.as_deref()?;
        if let Ok(id) = crate::parse_id(after, TableName::Entity) {
            if self.promoted.contains(&id) {
                self.prefix.retain(|row| row.base.id > id);
                return None;
            }
        }
        self.prefix.clear();
        cursor
    }

    /// Emit the remaining prefix once and suppress its physical occurrences
    /// on every page, including requests that start in the ordinary stream.
    pub fn ordered_page(&mut self, mut rows: Vec<Entity>) -> impl Iterator<Item = Entity> {
        if !self.promoted.is_empty() {
            rows.retain(|row| !self.promoted.contains(&row.base.id));
        }
        std::mem::take(&mut self.prefix).into_iter().chain(rows)
    }

    /// Whether a page must account for possible duplicate physical hits.
    pub fn active(&self) -> bool {
        !self.neighbors.is_empty() || !self.promoted.is_empty()
    }

    async fn check(
        &mut self,
        client: &StorageClient,
        left: &RecordId,
        right: &RecordId,
    ) -> StorageResult<Option<Decision>> {
        let pair = EntityPair::new(left.clone(), right.clone())?;
        let key = (pair.left.clone(), pair.right.clone());
        if let Some(cached) = self.checked.get(&key) {
            return Ok(cached.clone());
        }
        let (result, mut keys) =
            changes::capture(Box::pin(decision(client, self.space, &pair, &|base| {
                self.allowed(base)
            })))
            .await;
        let result = result?;
        keys.extend(changes::edge_keys(self.space, &pair));
        self.inputs.insert(key.clone(), keys);
        self.checked.insert(key, result.clone());
        Ok(result)
    }

    async fn endpoint(
        &self,
        client: &StorageClient,
        id: &RecordId,
    ) -> StorageResult<Option<Entity>> {
        let Some(row) = EntityRepository::new(client.clone())
            .get(self.space, id)
            .await?
        else {
            return Ok(None);
        };
        if is_source_inventory_entity(&row)
            || self
                .attribution
                .is_some_and(|name| !entity_is_attributed_to(&row, name))
        {
            return Ok(None);
        }
        ReadEligibility::new(client.clone())
            .project(row, &|base| self.allowed(base))
            .await
    }

    async fn unique_anchor(
        &mut self,
        client: &StorageClient,
        id: &RecordId,
    ) -> StorageResult<Option<(RecordId, Vec<RecordId>)>> {
        let mut found = None;
        for candidate in self.neighbors.get(id).cloned().unwrap_or_default() {
            if !self.anchors.contains(&candidate) {
                continue;
            }
            if let Some(link) = self.check(client, id, &candidate).await? {
                if link.answer == Some(Answer::Same) {
                    if found.is_some() {
                        return Ok(None);
                    }
                    found = Some((candidate, link.citations));
                }
            }
        }
        Ok(found)
    }

    async fn load_group(
        &mut self,
        client: &StorageClient,
        id: &RecordId,
        search: bool,
    ) -> StorageResult<()> {
        if self.owners.contains_key(id) || !self.neighbors.contains_key(id) {
            return Ok(());
        }
        // After a complete group hit, an omitted neighbor (for example an
        // abstention) cannot belong to that group. Avoid scalar reproofs.
        if !self.anchors.contains(id)
            && self.neighbors[id]
                .iter()
                .filter(|other| self.anchors.contains(*other))
                .all(|other| self.groups.contains_key(other))
        {
            return Ok(());
        }
        let mut prior = match self.restore_group(client, id) {
            cache::Lookup::Hit => return Ok(()),
            cache::Lookup::Refresh(group) => Some(group),
            cache::Lookup::Miss => None,
        };
        let root = if self.anchors.contains(id) {
            id.clone()
        } else if let Some((root, _)) = self.unique_anchor(client, id).await? {
            root
        } else {
            return Ok(());
        };
        if self.groups.contains_key(&root) {
            return Ok(());
        }
        // The first hit can be a member while a prior timeout belongs to
        // its anchor. Resolve the root before looking up that checkpoint.
        if id != &root && prior.is_none() {
            match self.restore_group(client, &root) {
                cache::Lookup::Hit => return Ok(()),
                cache::Lookup::Refresh(group) => prior = Some(group),
                cache::Lookup::Miss => {}
            }
        }
        let mut batch = if client.is_embedded() {
            None
        } else {
            Some(Box::pin(self.prepare_group(client, &root, prior.as_deref(), search)).await?)
        };
        let anchor = match &mut batch {
            Some(rows) => rows.remove(&root),
            None => crate::read_eligibility::optional_proof(self.endpoint(client, &root).await)?,
        };
        let Some(anchor) = anchor else {
            return Ok(());
        };
        let mut members = BTreeMap::new();
        for member in self.neighbors[&root].clone() {
            if self.anchors.contains(&member) {
                continue;
            }
            let Some((target, citations)) = self.unique_anchor(client, &member).await? else {
                continue;
            };
            if target != root {
                continue;
            }
            let row = match &mut batch {
                Some(rows) => rows.remove(&member),
                None => {
                    crate::read_eligibility::optional_proof(self.endpoint(client, &member).await)?
                }
            };
            if let Some(row) = row {
                members.insert(member, (row, citations));
            }
        }
        // A visible Different between siblings vetoes both memberships.
        // A Same between siblings never adds a member.
        let mut conflicts = BTreeSet::new();
        for member in members.keys() {
            for other in self.neighbors[member].clone() {
                if member < &other
                    && members.contains_key(&other)
                    && self
                        .check(client, member, &other)
                        .await?
                        .is_some_and(|d| d.answer == Some(Answer::Different))
                {
                    conflicts.insert(member.clone());
                    conflicts.insert(other);
                }
            }
        }
        members.retain(|id, _| !conflicts.contains(id));
        self.progress = None;
        self.install_group(Arc::new(Group {
            anchor,
            members: members.into_values().collect(),
        }));
        Ok(())
    }

    fn install_group(&mut self, group: Arc<Group>) {
        let root = group.anchor.base.id.clone();
        self.owners.insert(root.clone(), root.clone());
        for (row, _) in &group.members {
            self.owners.insert(row.base.id.clone(), root.clone());
        }
        self.groups.insert(root, group);
    }

    // Charge actual proof time across all hits, including the promoted
    // prefix. A cancelled group never reaches install_group. In particular
    // a direct Same is insufficient until alternate anchors and sibling
    // vetoes have also been checked.
    async fn search_group(&mut self, client: &StorageClient, id: &RecordId) -> StorageResult<()> {
        if self.owners.contains_key(id) || !self.neighbors.contains_key(id) {
            return Ok(());
        }
        if !self.search_budget.is_zero() {
            let started = Instant::now();
            let result = tokio::time::timeout(
                self.search_budget,
                Box::pin(self.load_group(client, id, true)),
            )
            .await;
            self.search_budget = self.search_budget.saturating_sub(started.elapsed());
            if let Ok(outcome) = result {
                return outcome;
            }
            self.search_budget = Duration::ZERO;
        }
        self.partial.insert(id.clone());
        Ok(())
    }

    /// End a timed-out first page after its authorized prefix. The last
    /// promoted ID resumes at the ordinary stream on the next request.
    pub fn partial_prefix(&self) -> bool {
        self.prefix
            .iter()
            .any(|row| self.partial.contains(&row.base.id))
    }

    /// Avoid projecting and expanding the same promoted person once per
    /// physical copy. Only members already proven to this reader can drop.
    pub async fn omit_promoted_copies(&mut self, rows: &mut Vec<Entity>) -> StorageResult<()> {
        let Some(client) = self.storage else {
            return Ok(());
        };
        if self.promoted.is_empty() {
            return Ok(());
        }
        let roots: BTreeSet<_> = rows
            .iter()
            .flat_map(|row| self.neighbors.get(&row.base.id).into_iter().flatten())
            .filter(|id| self.promoted.contains(*id))
            .cloned()
            .collect();
        for root in roots {
            self.search_group(client, &root).await?;
        }
        rows.retain(|row| {
            !self.promoted.contains(&row.base.id)
                && !self
                    .owners
                    .get(&row.base.id)
                    .is_some_and(|root| self.promoted.contains(root))
        });
        Ok(())
    }

    /// Input must already have passed ordinary current-read authorization.
    pub async fn resolve(&mut self, row: Entity) -> StorageResult<EntityView> {
        self.resolve_with_limit(row, usize::MAX).await
    }

    /// A search result includes a preview. Direct GET retains all originals.
    pub async fn resolve_search(&mut self, row: Entity) -> StorageResult<EntityView> {
        self.resolve_with_limit(row, 20).await
    }

    async fn resolve_with_limit(&mut self, row: Entity, limit: usize) -> StorageResult<EntityView> {
        if let Some(client) = self.storage {
            self.ranked_anchor |= self.anchors.contains(&row.base.id);
            if limit == usize::MAX {
                Box::pin(self.load_group(client, &row.base.id, false)).await?;
            } else {
                self.search_group(client, &row.base.id).await?;
                if self.partial.contains(&row.base.id) {
                    let mut view = EntityView::from(row);
                    view.linked_records_partial = Some(true);
                    if let Some(progress) = self
                        .progress
                        .as_ref()
                        .filter(|group| group.anchor.base.id == view.entity.base.id)
                    {
                        view.linked_records = progress
                            .members
                            .iter()
                            .take(limit)
                            .map(|(row, citations)| Original::new(row, citations))
                            .collect();
                    }
                    return Ok(view);
                }
            }
            if let Some(root) = self.owners.get(&row.base.id) {
                let group = &self.groups[root];
                if !group.members.is_empty() {
                    return Ok(group.view(limit));
                }
            }
        }
        Ok(row.into())
    }

    /// Visible originals for ranking and lexical pagination.
    pub fn rows<'b>(&'b self, view: &'b EntityView) -> impl Iterator<Item = &'b Entity> {
        std::iter::once(&view.entity).chain(
            self.groups
                .get(&view.entity.base.id)
                .into_iter()
                .flat_map(|group| group.members.iter().map(|(row, _)| row)),
        )
    }

    /// Use the same physical owner on every page, even if the anchor
    /// itself doesn't match the query or sorts after the cursor.
    pub fn first_hit<'b>(
        &'b self,
        view: &'b EntityView,
        criteria: &SearchCriteria,
    ) -> Option<&'b RecordId> {
        if self.promoted.contains(&view.entity.base.id) {
            return Some(&view.entity.base.id);
        }
        let embedded = self.storage.is_some_and(|s| s.embedded_store().is_some());
        first_person_hit(self.rows(view), criteria, embedded).map(|row| &row.base.id)
    }

    /// Fence the composed response, including changes during semantic
    /// ranking or the loading of the person's facts.
    pub async fn verify(&self) -> StorageResult<()> {
        let Some(client) = self.storage else {
            return Ok(());
        };
        if self.checked.is_empty()
            && !self.ranked_anchor
            && self.reused.is_empty()
            && self.consumed.is_empty()
        {
            return Ok(());
        }
        let stale = crate::read_eligibility::household_changed;
        if grant(client, self.space).await? != self.delegation {
            return Err(stale());
        }
        if crate::read_eligibility::omit_household_links() && self.neighbors.is_empty() {
            return Ok(());
        }
        let epoch = CanonicalRepository::new(client.clone())
            .observe_epoch(self.space)
            .await?;
        let current = match &self.delegation {
            Some(grant) => {
                cache::Stamp::observe(client, self.space, epoch.as_deref(), &grant.generation)
                    .await?
            }
            None => None,
        };
        let stamp_matches = current.is_some() && current == self.stamp;
        if !stamp_matches {
            if self.stamp.as_ref().map(|s| &s.binding) != current.as_ref().map(|s| &s.binding) {
                return Err(stale());
            }
            if let (Some(before), Some(after)) = (
                self.stamp.as_ref().and_then(|s| s.clock.as_ref()),
                current.as_ref().and_then(|s| s.clock.as_ref()),
            ) {
                let delta = after.since(client, before).await?.ok_or_else(stale)?;
                if delta.pairs
                    || !self.consumed.is_disjoint(&delta.keys)
                    || self.checked.keys().any(|key| {
                        self.inputs
                            .get(key)
                            .is_none_or(|keys| !keys.is_disjoint(&delta.keys))
                    })
                {
                    return Err(stale());
                }
                if let Some(stamp) = current.as_ref() {
                    self.remember_groups(client, stamp);
                }
                return Ok(());
            }
        }
        if !stamp_matches && !client.is_embedded() {
            cache::diagnostic(
                "skip",
                if self.stamp.is_none() {
                    "no_stamp"
                } else {
                    "writer_changed_during_read"
                },
                self.groups.len(),
            );
        }
        if (!self.reused.is_empty() || self.carried) && !stamp_matches {
            return Err(stale());
        }
        // Unversioned stores and concurrent private writes retain the
        // independent machine proof check.
        if !stamp_matches {
            for ((left, right), prior) in &self.checked {
                if prior
                    .as_ref()
                    .is_some_and(|d| d.machine && d.answer == Some(Answer::Same))
                {
                    let pair = EntityPair::new(left.clone(), right.clone())?;
                    if Box::pin(decision(client, self.space, &pair, self.authorize))
                        .await?
                        .as_ref()
                        != prior.as_ref()
                    {
                        return Err(stale());
                    }
                }
            }
        }
        if epoch != self.epoch {
            cache::diagnostic(
                "skip",
                "grant_or_epoch_changed_during_read",
                self.groups.len(),
            );
            return Err(stale());
        }
        if let Some(stamp) = self.stamp.as_ref().filter(|_| stamp_matches) {
            self.remember_groups(client, stamp);
        }
        Ok(())
    }
}
