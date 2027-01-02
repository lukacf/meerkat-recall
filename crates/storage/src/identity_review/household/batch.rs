//! Bounded physical-key reads for one touched anchor, including alternate
//! anchors and sibling vetoes. Hints never supply answers or permissions.
use super::{changes, Decision, EntityPair, Household};
use crate::assertion_repository::{AssertionDb, ASSERTION_PROJECTION};
use crate::assertion_review::grounded_review_evidence_in_batch;
use crate::canonical_commit::{source_support_fingerprint, CanonicalRepository};
use crate::identity_review::{
    build_material, human_decision, key, receipt_certifies, MachineReview, Profiles, ReviewInput,
    VerifiedInputs,
};
use crate::protected_identity::{PairDecisionRepository, TABLE};
use crate::read_eligibility::{
    optional_proof, prefetch_control_rows, HouseholdRows, ReadEligibility,
};
use crate::source_publication::{control_thing, integrity, stable_key};
use crate::space_config_repository::SpaceResolutionError;
use crate::{EntityRepository, SpaceConfigRepository, StorageClient, StorageResult};
use elephant_types::provider_binding::ModelOperation;
use elephant_types::records::assertion::ResolutionStatus;
use elephant_types::records::{Assertion, Entity, EntityStatus};
use elephant_types::{RecordId, TableName};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

type Edge = (RecordId, RecordId);

#[derive(Deserialize)]
struct Stored {
    physical: String,
    space_id: String,
    left: RecordId,
    right: RecordId,
    // Human histories predate the optional machine marker.
    machine: Option<bool>,
    payload: String,
}

async fn read_pairs(
    client: &StorageClient,
    space: &str,
    edges: &BTreeSet<Edge>,
) -> StorageResult<BTreeMap<String, Stored>> {
    let mut rows = BTreeMap::new();
    let mut ids = Vec::new();
    for (left, right) in edges {
        let pair = EntityPair::new(left.clone(), right.clone())?;
        ids.push(control_thing(TABLE, &pair.key(space)));
        ids.push(control_thing(TABLE, &key(space, &pair)));
    }
    for chunk in ids.chunks(512) {
        let things: Vec<_> = chunk
            .iter()
            .cloned()
            .map(surrealdb::sql::Value::Thing)
            .collect();
        let mut result = client.query_bind_checked(
            "SELECT meta::id(id) AS physical,space_id,left,right,machine,payload FROM $ids",
            crate::bindings!{"ids"=>surrealdb::sql::Value::Array(surrealdb::sql::Array::from(things))},
        ).await?;
        let page: Vec<Stored> = result
            .take(0)
            .map_err(|_| integrity("invalid household pair"))?;
        for row in page {
            let pair = EntityPair::new(row.left.clone(), row.right.clone())?;
            let expected = if row.machine == Some(true) {
                key(space, &pair)
            } else {
                pair.key(space)
            };
            if row.space_id != space
                || row.left != pair.left
                || row.physical != expected
                || rows.insert(expected, row).is_some()
            {
                return Err(integrity("household pair owner mismatch"));
            }
        }
    }
    Ok(rows)
}

impl Household<'_> {
    fn group_edges(&self, root: &RecordId) -> BTreeSet<Edge> {
        let members: BTreeSet<_> = self.neighbors[root]
            .iter()
            .filter(|id| !self.anchors.contains(*id))
            .collect();
        let mut edges = BTreeSet::new();
        for &member in &members {
            for other in &self.neighbors[member] {
                if self.anchors.contains(other) || members.contains(other) {
                    let edge = (member.min(other).clone(), member.max(other).clone());
                    if !self.checked.contains_key(&edge) {
                        edges.insert(edge);
                    }
                }
            }
        }
        edges
    }

    async fn passages(
        &self,
        client: &StorageClient,
        inputs: &mut VerifiedInputs,
        claims: BTreeSet<RecordId>,
        dependencies: &mut BTreeMap<RecordId, changes::Keys>,
    ) -> StorageResult<()> {
        let ids: Vec<_> = claims
            .into_iter()
            .filter(|id| id.table() == TableName::Assertion)
            .collect();
        for chunk in ids.chunks(64) {
            let things: Vec<_> = chunk
                .iter()
                .map(|id| surrealdb::sql::Value::Thing(crate::surreal::thing_from_record_id(id)))
                .collect();
            let mut result=client.query_bind_checked(
                &format!("SELECT {ASSERTION_PROJECTION} FROM $ids WHERE space_id=$space AND deleted_at IS NONE"),
                crate::bindings!{"space"=>self.space,"ids"=>surrealdb::sql::Value::Array(surrealdb::sql::Array::from(things))},
            ).await?;
            let rows: Vec<AssertionDb> = result
                .take(0)
                .map_err(|_| integrity("invalid identity claim"))?;
            let rows = rows
                .into_iter()
                .map(Assertion::try_from)
                .collect::<StorageResult<Vec<_>>>()?;
            let batch = if self.stamp.is_some() {
                let revisions = rows
                    .iter()
                    .map(|row| row.evidence.revision.id().clone())
                    .filter(|id| id.table() == TableName::DocRevision)
                    .collect();
                Some(HouseholdRows::load(client, self.space, chunk, revisions).await?)
            } else {
                None
            };
            for row in rows {
                if row.lifecycle_tier != "active"
                    || row.resolution_status == ResolutionStatus::Superseded
                {
                    continue;
                }
                let mut head = String::new();
                let (proof, mut keys) =
                    changes::capture(Box::pin(grounded_review_evidence_in_batch(
                        client,
                        &row,
                        &|base| self.allowed(base),
                        Some(&mut head),
                        batch.clone(),
                    )))
                    .await;
                changes::add_record(&mut keys, row.evidence.revision.id());
                dependencies.insert(row.base.id.clone(), keys);
                if let Some(proof) = proof? {
                    inputs
                        .passages
                        .insert(row.base.id.clone(), (row, proof, head));
                }
            }
        }
        Ok(())
    }

    // A leaf with only one nomination cannot acquire an alternate
    // anchor or a sibling veto from the unfinished part of this graph.
    fn preview_leaf(&mut self, edge: &Edge, inputs: &VerifiedInputs) {
        let Some(progress) = self.progress.as_mut() else {
            return;
        };
        let Some(Some(decision)) = self.checked.get(edge) else {
            return;
        };
        if decision.answer != Some(super::Answer::Same)
            || progress.members.len() >= super::cache::MAX_MEMBERS
        {
            return;
        }
        let anchor = &progress.anchor.base.id;
        let member = if &edge.0 == anchor {
            &edge.1
        } else if &edge.1 == anchor {
            &edge.0
        } else {
            return;
        };
        if self.anchors.contains(member)
            || !self
                .neighbors
                .get(member)
                .is_some_and(|other| other.iter().all(|id| id == anchor))
        {
            return;
        }
        let Some(row) = inputs.endpoints.get(member) else {
            return;
        };
        if [&progress.anchor, row].iter().any(|e| {
            crate::is_source_inventory_entity(e)
                || self
                    .attribution
                    .is_some_and(|name| !crate::entity_repository::entity_is_attributed_to(e, name))
        }) {
            return;
        }
        progress
            .members
            .push((row.clone(), decision.citations.clone()));
    }

    // Publish a decision and its dependency set together, without an await.
    // Cancellation can never promote a pending review to a negative answer.
    fn finish_edge(
        &mut self,
        edge: &Edge,
        decision: Option<Decision>,
        keys: changes::Keys,
        inputs: &VerifiedInputs,
    ) {
        self.inputs.insert(edge.clone(), keys);
        self.checked.insert(edge.clone(), decision);
        self.preview_leaf(edge, inputs);
    }

    async fn certify_receipts(
        &self,
        client: &StorageClient,
        mut reviews: Vec<(EntityPair, MachineReview)>,
        decisions: &mut BTreeMap<Edge, Option<Decision>>,
        dependencies: &mut changes::Inputs,
        projected: &mut BTreeSet<RecordId>,
    ) -> StorageResult<Vec<(EntityPair, MachineReview)>> {
        if reviews.is_empty() {
            return Ok(Vec::new());
        }
        let Some(grant) = self.delegation.clone() else {
            return Ok(Vec::new());
        };
        let binding = if let Some(stamp) = &self.stamp {
            let Some(binding) = &stamp.binding else {
                return Ok(Vec::new());
            };
            binding.clone()
        } else {
            match SpaceConfigRepository::new(client.clone())
                .authorize_model_operation(self.space, ModelOperation::IdentityDisambiguation, None)
                .await
            {
                Ok(binding) => binding.provenance,
                Err(SpaceResolutionError::Storage(e)) => return Err(e),
                _ => return Ok(Vec::new()),
            }
        };
        reviews.retain(|(pair, review)| {
            crate::identity_review::covers(&grant, pair, review) && review.binding == binding
        });
        let receipt_ids = reviews
            .iter()
            .map(|(_, r)| r.receipt.as_str())
            .collect::<BTreeSet<_>>();
        let keys = receipt_ids
            .iter()
            .map(|id| stable_key(&[self.space, id]))
            .collect::<Vec<_>>();
        prefetch_control_rows(client, "source_commit_receipt", self.space, &keys).await;
        let repo = CanonicalRepository::new(client.clone());
        let mut witnesses = self.witnesses(client, &keys).await?;
        let mut reused = 0;
        let mut receipts = BTreeMap::new();
        for id in receipt_ids {
            let (receipt, keys) = changes::capture(repo.receipt_read_only(self.space, id)).await;
            receipts.insert(id.to_owned(), (optional_proof(receipt)?, keys));
        }
        drop(repo);
        let mut certified = Vec::new();
        for (pair, review) in reviews {
            let (receipt, keys) = &receipts[&review.receipt];
            let edge = (pair.left.clone(), pair.right.clone());
            let edge_keys = dependencies
                .get_mut(&edge)
                .ok_or_else(|| integrity("missing household nomination"))?;
            edge_keys.extend(keys);
            let Some(receipt) = receipt else {
                continue;
            };
            if !receipt_certifies(receipt, self.space, &pair, &review)? {
                continue;
            }
            if let Some(decision) =
                self.reuse_witness(&mut witnesses, &pair, &review, edge_keys, projected)?
            {
                decisions.insert(edge, Some(decision));
                reused += 1;
                continue;
            }
            certified.push((pair, review));
        }
        super::cache::diagnostic("certify", "review_witness", reused);
        Ok(certified)
    }

    async fn certify_passages(
        &mut self,
        client: &StorageClient,
        certified: Vec<(EntityPair, MachineReview)>,
        dependencies: &mut changes::Inputs,
        inputs: &mut VerifiedInputs,
    ) -> StorageResult<()> {
        let Some(grant) = self.delegation.clone() else {
            return Ok(());
        };
        let mut passages = BTreeMap::new();
        // A whole chunk of legacy proofs can exceed the search deadline.
        // GET still batches, while search checkpoints each finished pair.
        let batch_size = if self.progress.is_some() { 1 } else { 12 };
        for chunk in certified.chunks(batch_size) {
            let claims = chunk
                .iter()
                .flat_map(|(_, review)| review.claims.iter().cloned())
                .filter(|id| !passages.contains_key(id))
                .collect();
            self.passages(client, inputs, claims, &mut passages).await?;
            for (pair, review) in chunk {
                let edge = (pair.left.clone(), pair.right.clone());
                let mut keys = dependencies
                    .remove(&edge)
                    .ok_or_else(|| integrity("missing certified nomination"))?;
                for id in &review.claims {
                    changes::add_record(&mut keys, id);
                    if let Some(extra) = passages.get(id) {
                        keys.extend(extra);
                    }
                }
                let mode = Profiles::Certified {
                    limited: review.limited_anchor,
                    input: &review.input,
                };
                let material = optional_proof(
                    Box::pin(build_material(
                        client,
                        self.space,
                        pair,
                        &review.claims,
                        &grant,
                        &|base| self.allowed(base),
                        false,
                        mode,
                        Some(inputs),
                    ))
                    .await
                    .map(Some),
                )?;
                let decision = match material {
                    Some(ReviewInput::Available(body)) if body.certifies(review) => {
                        Some(Decision {
                            answer: review.answer(),
                            version: source_support_fingerprint(review)?,
                            machine: true,
                            citations: body.claims.into_iter().map(|row| row.base.id).collect(),
                        })
                    }
                    _ => None,
                };
                self.finish_edge(&edge, decision, keys, inputs);
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep staged reads and dependency tracking together until the group is verified."
    )]
    pub(super) async fn prepare_group(
        &mut self,
        client: &StorageClient,
        root: &RecordId,
        prior: Option<&super::Group>,
        search: bool,
    ) -> StorageResult<BTreeMap<RecordId, Entity>> {
        let edges = self.group_edges(root);
        let mut rows = read_pairs(client, self.space, &edges).await?;
        let mut dependencies = changes::Inputs::new();
        let mut endpoints = BTreeMap::new();
        let mut decisions = BTreeMap::new();
        let mut reviews = Vec::new();
        let mut limited = BTreeSet::new();
        let mut ids = BTreeSet::from([root.clone()]);
        for (left, right) in edges {
            let pair = EntityPair::new(left.clone(), right.clone())?;
            dependencies.insert(
                (left.clone(), right.clone()),
                changes::edge_keys(self.space, &pair),
            );
            decisions.insert((left.clone(), right.clone()), None);
            if let Some(human) = rows.remove(&pair.key(self.space)) {
                let history =
                    PairDecisionRepository::decode(self.space, &pair, Some(&human.payload))?;
                decisions.insert(
                    (left.clone(), right.clone()),
                    Some(human_decision(&history)?),
                );
            } else if let Some(machine) = rows.remove(&key(self.space, &pair)) {
                let review: MachineReview = serde_json::from_str(&machine.payload)
                    .map_err(|_| integrity("invalid household review"))?;
                if review.answer().is_none() || review.claims.len() > 40 {
                    continue;
                }
                if review.limited_anchor {
                    limited.extend([left.clone(), right.clone()]);
                }
                reviews.push((pair, review));
            } else {
                continue;
            }
            ids.extend([left, right]);
        }
        let mut projected = BTreeSet::new();
        let mut reviews = self
            .certify_receipts(
                client,
                reviews,
                &mut decisions,
                &mut dependencies,
                &mut projected,
            )
            .await?;
        let reproving = ids.clone();
        // A member lookup can have proved its own edge before finding the root.
        for ((left, right), decision) in &self.checked {
            if decision
                .as_ref()
                .is_some_and(|d| d.answer == Some(super::Answer::Same))
                && (left == root || right == root)
            {
                ids.extend([left.clone(), right.clone()]);
            }
        }
        let mut inputs = VerifiedInputs::default();
        if let Some(prior) = prior {
            // Only non-anchor endpoints can be members. The anchor and any
            // previously excluded siblings still go through full projection.
            for (row, _) in &prior.members {
                if !reproving.contains(&row.base.id) && ids.remove(&row.base.id) {
                    inputs.endpoints.insert(row.base.id.clone(), row.clone());
                }
            }
        }
        let ids = ids.into_iter().collect::<Vec<_>>();
        let batch = if self.stamp.is_some() {
            let pending = ids
                .iter()
                .filter(|id| !projected.contains(*id))
                .cloned()
                .collect::<Vec<_>>();
            Some(HouseholdRows::load(client, self.space, &pending, BTreeSet::new()).await?)
        } else {
            None
        };
        let repo = EntityRepository::new(client.clone());
        let allowed = |base: &elephant_types::records::BaseFields| self.allowed(base);
        for chunk in ids.chunks(256) {
            for row in repo.get_many(self.space, chunk, false).await? {
                if row.status != EntityStatus::Active || row.redirect_to.is_some() {
                    continue;
                }
                let id = row.base.id.clone();
                if projected.contains(&id) && self.allowed(&row.base) {
                    inputs.endpoints.insert(id, row);
                    continue;
                }
                let (result, keys) = Box::pin(changes::capture(async {
                    let reader = ReadEligibility::review_input(client.clone())
                        .with_household_rows(batch.clone());
                    let intrinsic = limited.contains(&row.base.id)
                        && self.anchors.contains(&row.base.id)
                        && row.handles.iter().any(|handle| !handle.evidence.is_empty())
                        && reader.identity_anchor_in_batch(&row, &allowed).await?;
                    let projected = reader.project_in_batch(row, &allowed).await?;
                    reader.verify_current().await?;
                    drop(reader);
                    Ok(projected.map(|row| (row, intrinsic)))
                }))
                .await;
                if let Some((row, intrinsic)) = optional_proof(result)? {
                    if intrinsic {
                        inputs.limited.insert(id.clone());
                    }
                    inputs.endpoints.insert(id.clone(), row);
                }
                endpoints.insert(id, keys);
            }
        }
        drop(repo);
        for ((left, right), keys) in &mut dependencies {
            for id in [left, right] {
                if let Some(extra) = endpoints.get(id) {
                    keys.extend(extra);
                }
            }
        }
        let visible = |id: &RecordId| inputs.endpoints.contains_key(id);
        for ((left, right), decision) in &mut decisions {
            if !visible(left) || !visible(right) {
                *decision = None;
            }
        }
        reviews.retain(|(pair, _)| visible(&pair.left) && visible(&pair.right));
        if search {
            self.progress = inputs
                .endpoints
                .get(root)
                .cloned()
                .map(|anchor| super::Group {
                    anchor,
                    members: Vec::new(),
                });
            // Rebuild even the preview from current nominations. A new
            // alternate anchor or veto can disqualify a previously safe leaf.
            let edges: Vec<_> = self.checked.keys().cloned().collect();
            for edge in edges {
                self.preview_leaf(&edge, &inputs);
            }
        }
        for (pair, _) in &reviews {
            decisions.remove(&(pair.left.clone(), pair.right.clone()));
        }
        for (edge, decision) in decisions {
            let keys = dependencies
                .remove(&edge)
                .ok_or_else(|| integrity("missing household inputs"))?;
            self.finish_edge(&edge, decision, keys, &inputs);
        }
        self.certify_passages(client, reviews, &mut dependencies, &mut inputs)
            .await?;
        inputs.endpoints.retain(|_, row| {
            !crate::is_source_inventory_entity(row)
                && self
                    .attribution
                    .is_none_or(|name| crate::entity_repository::entity_is_attributed_to(row, name))
        });
        Ok(inputs.endpoints)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity_review::household::{
        cache::{Lookup, Stamp},
        Answer, Group,
    };
    use elephant_types::records::{BaseFields, EntityType};

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "Exercise the full transition and its postconditions on one fixture"
    )]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture and its repository handles alive through all assertions"
    )]
    async fn household_resume_keeps_only_finished_and_still_authorized_pairs() -> StorageResult<()>
    {
        let client = StorageClient::new_memory().await?;
        client
            .query_checked(include_str!(
                "../../../../migrations/sql/054_household_changes.surql"
            ))
            .await?;
        client
            .query_checked(
                "CREATE source_erasure_guard:a SET space_id='a',revision=1;
            CREATE source_effect_support:one SET space_id='a',record_id='prior';",
            )
            .await?;
        let stamp = Stamp::observe(&client, "a", Some("epoch"), "grant")
            .await?
            .ok_or_else(|| integrity("missing fixture stamp"))?;
        let person = || {
            Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    "a".into(),
                    "test".into(),
                ),
                EntityType::new("person"),
                "Jordan".into(),
            )
        };
        let anchor = person();
        let root = anchor.base.id.clone();
        let leaf = person();
        let negative = person();
        let pending = person();
        let pair = |row: &Entity| {
            let id = &row.base.id;
            (id.min(&root).clone(), id.max(&root).clone())
        };
        let claim = RecordId::new_v4(TableName::Assertion);
        let mut first = Household::open(None, "a", &|_| true, None).await?;
        first.stamp = Some(stamp.clone());
        first.anchors.insert(root.clone());
        let mut graph = BTreeMap::new();
        for row in [&leaf, &negative, &pending] {
            graph.insert(row.base.id.clone(), vec![root.clone()]);
            graph
                .entry(root.clone())
                .or_default()
                .push(row.base.id.clone());
        }
        first.neighbors = std::sync::Arc::new(graph);
        first.progress = Some(Group {
            anchor,
            members: Vec::new(),
        });
        let mut inputs = VerifiedInputs::default();
        inputs.endpoints.insert(leaf.base.id.clone(), leaf.clone());
        assert!(first.allowed(&leaf.base));
        let mut keys = changes::Keys::new();
        changes::add_record(&mut keys, &claim);
        first.finish_edge(
            &pair(&leaf),
            Some(Decision {
                answer: Some(Answer::Same),
                machine: true,
                version: "v".into(),
                citations: vec![claim.clone()],
            }),
            keys,
            &inputs,
        );
        first.finish_edge(&pair(&negative), None, changes::Keys::new(), &inputs);
        first.partial.insert(root.clone());
        crate::read_eligibility::with_read_fence(client.clone(), async {
            first.remember_groups(&client, &stamp);
        })
        .await?;

        let mut denied = Household::open(None, "a", &|_| false, None).await?;
        denied.stamp = Some(stamp.clone());
        assert!(matches!(denied.restore_group(&client, &root), Lookup::Miss));
        let mut next = Household::open(None, "a", &|_| true, None).await?;
        next.stamp = Some(stamp);
        next.storage = Some(&client);
        let prefix = BTreeMap::from([(0, None), (1, Some([7; 32]))]);
        next.remember_relationship_prefix([1; 32], 1, prefix.clone());
        assert_eq!(next.relationship_prefix([1; 32], 1), Some(prefix));
        assert!(next.relationship_prefix([2; 32], 1).is_none());
        assert!(next.relationship_prefix([1; 32], 2).is_none());
        next.neighbors = first.neighbors;
        next.anchors = first.anchors;
        assert!(matches!(
            next.restore_group(&client, &leaf.base.id),
            Lookup::Miss
        ));
        let Lookup::Refresh(prior) = next.restore_group(&client, &root) else {
            return Err(integrity("expected a checkpoint"));
        };
        assert_eq!(prior.members.len(), 1);
        assert!(next.groups.is_empty() && next.owners.is_empty());
        assert_eq!(next.group_edges(&root), BTreeSet::from([pair(&pending)]));

        client
            .query_bind_checked(
                "UPDATE source_effect_support:one SET record_id=$id",
                crate::bindings! {"id"=>claim.to_string()},
            )
            .await?;
        let current = Stamp::observe(&client, "a", Some("epoch"), "grant")
            .await?
            .ok_or_else(|| integrity("missing updated stamp"))?;
        client.household_cache.advance(&client, &current).await?;
        let mut changed = Household::open(None, "a", &|_| true, None).await?;
        changed.stamp = Some(current);
        changed.storage = Some(&client);
        assert!(changed.relationship_prefix([1; 32], 1).is_none());
        assert!(matches!(
            changed.restore_group(&client, &root),
            Lookup::Refresh(_)
        ));
        assert_eq!(
            changed.checked.into_keys().collect::<Vec<_>>(),
            vec![pair(&negative)]
        );
        Ok(())
    }
}
