//! Name equality nominates passages for the two task reviewers. It never resolves identity.
use std::collections::{BTreeMap, HashMap};

use super::schedule::Claim;
use crate::scheduler::{
    grounding::same_authorization_partition, inline_promotion::entity_types_compatible,
};
use elephant_storage::identity_review::{self, linked::Support};
use elephant_storage::protected_identity::{Answer, EntityPair};
use elephant_storage::{
    read_eligibility::ReadEligibility, EntityRepository, StorageClient, StorageError, StorageResult,
};
use elephant_types::records::{
    assertion::Assertion,
    base::{Security, SubjectsState},
    entity::EntityType,
    Entity,
};
use elephant_types::RecordId;
use serde::Deserialize;

const MAX_NEIGHBORS: usize = 32;

fn normalized(name: &str) -> String {
    name.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

#[derive(Deserialize)]
struct Label {
    id: RecordId,
    display_name: String,
    entity_type: EntityType,
    security: Security,
    subjects: Vec<RecordId>,
    subjects_state: SubjectsState,
}

async fn labels(storage: &StorageClient, space: &str) -> StorageResult<Vec<Label>> {
    if let Some(store) = storage.embedded_store() {
        return Ok(store
            .scan::<Entity>()
            .await?
            .into_iter()
            .filter(|e| e.base.space_id == space && !e.base.is_deleted() && !e.is_merged())
            .map(|e| Label {
                id: e.base.id,
                display_name: e.display_name,
                entity_type: e.entity_type,
                security: e.base.security,
                subjects: e
                    .base
                    .subjects
                    .into_iter()
                    .map(elephant_types::Link::into_id)
                    .collect(),
                subjects_state: e.base.subjects_state,
            })
            .collect());
    }
    let mut response = storage.query_bind_checked(
        "SELECT string::concat('entity:', meta::id(id)) AS id, display_name, type AS entity_type,
         security, subjects_state,
         IF subjects IS NOT NONE THEN array::map(subjects, |$s| IF type::is::record($s) THEN string::concat(meta::tb($s), ':', meta::id($s)) ELSE $s END) ELSE [] END AS subjects
         FROM entity WHERE space_id = $space AND deleted_at IS NONE AND status != 'merged'",
        elephant_storage::bindings! {"space" => space},
    ).await?;
    response
        .take(0)
        .map_err(|e| StorageError::QueryError(format!("Task entity labels: {e}")))
}

pub(super) struct Nomination {
    pub claim: RecordId,
    target: RecordId,
    other: RecordId,
    pub direct: bool,
}

/// One projection per space and round, even for a name with hundreds of records.
pub(super) async fn nominations(
    storage: &StorageClient,
    space: &str,
    claims: &[Claim],
) -> StorageResult<HashMap<RecordId, Vec<Nomination>>> {
    let mut result = HashMap::new();
    if !claims.iter().any(Claim::task) {
        return Ok(result);
    }
    let mut direct: HashMap<RecordId, Vec<RecordId>> = HashMap::new();
    for pair in identity_review::pairs(storage, space).await? {
        direct
            .entry(pair.left.clone())
            .or_default()
            .push(pair.right.clone());
        direct.entry(pair.right).or_default().push(pair.left);
    }
    let mut by_id = HashMap::new();
    for mut label in labels(storage, space).await? {
        label.display_name = normalized(&label.display_name);
        if label.display_name.is_empty() {
            continue;
        }
        label.subjects.sort_unstable();
        label.subjects.dedup();
        for set in [&mut label.security.labels, &mut label.security.handling] {
            set.sort_unstable();
            set.dedup();
        }
        by_id.insert(label.id.clone(), label);
    }
    let mut newest: Vec<_> = claims.iter().collect();
    newest.sort_unstable_by_key(|c| std::cmp::Reverse((c.observed_at, &c.id)));
    let mut groups: HashMap<&str, Vec<_>> = HashMap::new();
    let mut by_entity: HashMap<&RecordId, Vec<&Claim>> = HashMap::new();
    for row in newest {
        for label in row.anchors().filter_map(|id| by_id.get(id)) {
            by_entity.entry(&label.id).or_default().push(row);
            groups
                .entry(&label.display_name)
                .or_default()
                .push((row, label));
        }
    }
    for target in claims.iter().filter(|c| c.task()) {
        let mut selected = BTreeMap::new();
        let mut linked = BTreeMap::new();
        for left in target.anchors() {
            for right in direct.get(left).into_iter().flatten() {
                for row in by_entity
                    .get(right)
                    .into_iter()
                    .flatten()
                    .take(MAX_NEIGHBORS)
                {
                    if row.id != target.id {
                        linked
                            .entry(std::cmp::Reverse((row.observed_at, &row.id)))
                            .or_insert_with(|| Nomination {
                                claim: row.id.clone(),
                                target: left.clone(),
                                other: right.clone(),
                                direct: true,
                            });
                    }
                }
            }
        }
        for left in target.anchors().filter_map(|id| by_id.get(id)) {
            let mut count = 0;
            for &(row, right) in &groups[left.display_name.as_str()] {
                if row.id == target.id
                    || left.id == right.id
                    || direct
                        .get(&left.id)
                        .is_some_and(|ids| ids.contains(&right.id))
                    || left.security != right.security
                    || left.subjects != right.subjects
                    || left.subjects_state != right.subjects_state
                    || !entity_types_compatible(&left.entity_type, &right.entity_type)
                {
                    continue;
                }
                let key = std::cmp::Reverse((row.observed_at, &row.id));
                selected.entry(key).or_insert_with(|| Nomination {
                    claim: row.id.clone(),
                    target: left.id.clone(),
                    other: right.id.clone(),
                    direct: false,
                });
                count += 1;
                if count == MAX_NEIGHBORS {
                    break;
                }
            }
        }
        selected.retain(|key, _| !linked.contains_key(key));
        if !linked.is_empty() || !selected.is_empty() {
            result.insert(
                target.id.clone(),
                linked
                    .into_values()
                    .chain(selected.into_values())
                    .take(MAX_NEIGHBORS)
                    .collect(),
            );
        }
    }
    Ok(result)
}

pub(super) struct Match {
    pub target: Entity,
    pub other: Entity,
    pub support: Option<Support>,
}

fn role(row: &Assertion, id: &RecordId) -> Option<&'static str> {
    if row
        .subject_entity
        .as_ref()
        .is_some_and(|link| link.id() == id)
    {
        Some("subject")
    } else if row
        .object_entity
        .as_ref()
        .is_some_and(|link| link.id() == id)
    {
        Some("object")
    } else {
        None
    }
}

// Promotion adds the assertion's subject to the inherited source restrictions.
// Compare the original entity partitions exactly and account only for that addition.
fn aligned(row: &Assertion, entity: &Entity) -> bool {
    let mut expected = entity.base.clone();
    if same_authorization_partition(&row.base, &expected) {
        return true;
    }
    expected.subjects.extend(row.subject_entity.clone());
    same_authorization_partition(&row.base, &expected)
}

impl Match {
    pub fn hint(&self, target: &Assertion, other: &Assertion) -> serde_json::Value {
        if self.support.is_some() {
            return serde_json::json!({"identity":"same","target_entity":self.target.base.id,"candidate_entity":self.other.base.id,
                "target_role":role(target,&self.target.base.id),"candidate_role":role(other,&self.other.base.id)});
        }
        serde_json::json!({
            "separate_records": true, "normalized_name": normalized(&self.target.display_name),
            "target_role": role(target, &self.target.base.id), "target_entity": self.target.base.id,
            "candidate_role": role(other, &self.other.base.id), "candidate_entity": self.other.base.id
        })
    }
}

/// Recheck the bounded set under current entity and source authority before disclosure.
pub(super) async fn live(
    storage: &StorageClient,
    target: &Assertion,
    nominations: &[Nomination],
) -> StorageResult<BTreeMap<RecordId, Match>> {
    let mut result = BTreeMap::new();
    if nominations.is_empty() {
        return Ok(result);
    }
    let space = &target.base.space_id;
    let mut ids: Vec<_> = nominations
        .iter()
        .flat_map(|n| [n.target.clone(), n.other.clone()])
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let rows = EntityRepository::new(storage.clone())
        .get_many(space, &ids, false)
        .await?;
    let reader = ReadEligibility::new(storage.clone());
    let mut entities = HashMap::new();
    for row in rows {
        if row.is_merged() || elephant_storage::entity_repository::is_source_inventory_entity(&row)
        {
            continue;
        }
        let domain = row.base.clone();
        let allowed = |base: &elephant_types::records::BaseFields| {
            super::contains_authorization(&domain, base).unwrap_or(false)
        };
        if let Some(entity) = reader.project_in_batch(row, &allowed).await? {
            entities.insert(entity.base.id.clone(), entity);
        }
    }
    reader.verify_current().await?;
    let mut decisions = HashMap::new();
    for n in nominations {
        let (Some(left), Some(right)) = (entities.get(&n.target), entities.get(&n.other)) else {
            continue;
        };
        if n.direct {
            let pair = EntityPair::new(left.base.id.clone(), right.base.id.clone())?;
            let key = (pair.left.clone(), pair.right.clone());
            if !decisions.contains_key(&key) {
                let decision =
                    Box::pin(identity_review::decision(storage, space, &pair, &|base| {
                        base.space_id == *space
                    }))
                    .await?;
                decisions.insert(key.clone(), decision);
            }
            if let Some(answer) = &decisions[&key] {
                if answer.answer == Some(Answer::Same) && role(target, &left.base.id).is_some() {
                    result.insert(
                        n.claim.clone(),
                        Match {
                            target: left.clone(),
                            other: right.clone(),
                            support: Some(Support {
                                pair,
                                version: answer.version.clone(),
                            }),
                        },
                    );
                }
            }
            continue;
        }
        let name = normalized(&left.display_name);
        if !name.is_empty()
            && name == normalized(&right.display_name)
            && left.base.id != right.base.id
            && role(target, &left.base.id).is_some()
            && aligned(target, left)
            && same_authorization_partition(&left.base, &right.base)
            && entity_types_compatible(&left.entity_type, &right.entity_type)
        {
            result.insert(
                n.claim.clone(),
                Match {
                    target: left.clone(),
                    other: right.clone(),
                    support: None,
                },
            );
        }
    }
    // A private assessment must revalidate every identity it uses through
    // the decision ledger. Keep speculative name hints out of that context.
    if result.values().any(|item| item.support.is_some()) {
        result.retain(|_, item| item.support.is_some());
    }
    Ok(result)
}

impl Match {
    pub fn permits(&self, row: &Assertion) -> bool {
        role(row, &self.other.base.id).is_some()
            && (self.support.is_some() || aligned(row, &self.other))
    }
}
