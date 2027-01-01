//! Optional certification material on new private review receipts. These
//! snapshots contain authorization envelopes, never passage text or model
//! output. A caller must authorize every envelope again. The protected pair,
//! binding, delegation, receipt authority and endpoints are still read live.
use super::{changes, Household};
use crate::canonical_commit::source_support_fingerprint;
use crate::identity_review::{
    build_material, key, MachineReview, PairWrite, Profiles, ReviewInput,
};
use crate::source_publication::{control_thing, encode_payload, integrity, stable_key};
use crate::{StorageClient, StorageResult};
use elephant_types::records::BaseFields;
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use surrealdb::sql::Value;

#[derive(Serialize, Deserialize)]
pub(super) struct Witness {
    clock: changes::Clock,
    version: String,
    inputs: changes::Keys,
    authorization: Vec<BaseFields>,
    citations: Vec<RecordId>,
    unchanged_endpoints: Vec<RecordId>,
}

type Witnesses = BTreeMap<String, Witness>;

pub async fn attach(
    client: &StorageClient,
    space: &str,
    writes: &[PairWrite],
    bindings: &mut BTreeMap<String, Value>,
) -> StorageResult<()> {
    if writes.is_empty() {
        return Ok(());
    }
    let Some(clock) = changes::Clock::read(client, space).await? else {
        return Ok(());
    };
    let mut proofs = Witnesses::new();
    let mut references = BTreeSet::new();
    for write in writes {
        let review = &write.review;
        if review.answer().is_none() || review.claims.len() > 40 {
            continue;
        }
        let seen = Mutex::new(Vec::new());
        let allow = |base: &BaseFields| {
            changes::record(&base.id);
            let Ok(mut rows) = seen.lock() else {
                return false;
            };
            if !rows.contains(base) {
                rows.push(base.clone());
            }
            true
        };
        let mode = Profiles::Certified {
            limited: review.limited_anchor,
            input: &review.input,
        };
        let (result, mut inputs) = changes::capture(Box::pin(build_material(
            client,
            space,
            &write.pair,
            &review.claims,
            &write.grant,
            &allow,
            false,
            mode,
            None,
        )))
        .await;
        let Ok(ReviewInput::Available(body)) = result else {
            continue;
        };
        if body.digest != review.input
            || !body.supports(review)
            || body.claims.len() != review.claims.len()
        {
            continue;
        }
        let Ok(authorization) = seen.into_inner() else {
            continue;
        };
        if authorization.is_empty() || authorization.len() > 512 {
            continue;
        }
        for row in &authorization {
            references.insert(row.id.clone());
            changes::add_record(&mut inputs, &row.id);
        }
        proofs.insert(
            key(space, &write.pair),
            Witness {
                clock: clock.clone(),
                version: source_support_fingerprint(review)?,
                inputs,
                authorization,
                unchanged_endpoints: body.unchanged_endpoints,
                citations: body.claims.into_iter().map(|row| row.base.id).collect(),
            },
        );
    }
    if !proofs.is_empty() {
        // The extra columns share the new receipt's atomic write and erasure
        // lifecycle. Its payload, replay bytes and semantic fingerprint stay
        // independent of the optional read optimization.
        let Some(Value::Object(row)) = bindings.get_mut("receipt_record") else {
            return Err(integrity("missing review receipt"));
        };
        row.insert(
            "household_proofs_v1".into(),
            Value::from(encode_payload(&proofs)?),
        );
        row.insert(
            "household_inputs".into(),
            crate::surreal::json_to_surreal(serde_json::json!(references))?,
        );
    }
    Ok(())
}

#[derive(Deserialize)]
struct Row {
    physical: String,
    space_id: String,
    household_proofs_v1: Option<String>,
}

impl Household<'_> {
    pub(super) async fn witnesses(
        &self,
        client: &StorageClient,
        receipts: &[String],
    ) -> StorageResult<BTreeMap<(String, String), Witness>> {
        let Some(now) = self.stamp.as_ref().and_then(|stamp| stamp.clock.as_ref()) else {
            return Ok(BTreeMap::new());
        };
        let mut candidates = BTreeMap::new();
        for chunk in receipts.chunks(256) {
            let ids: Vec<_> = chunk
                .iter()
                .map(|id| Value::Thing(control_thing("source_commit_receipt", id)))
                .collect();
            let mut response = client
                .query_bind_checked(
                    "SELECT meta::id(id) AS physical,space_id,household_proofs_v1 FROM $ids",
                    crate::bindings! {"ids"=>Value::Array(ids.into())},
                )
                .await?;
            let rows: Vec<Row> = response
                .take(0)
                .map_err(|_| integrity("invalid review receipt projection"))?;
            for row in rows {
                if row.space_id != self.space {
                    continue;
                }
                let Some(raw) = row.household_proofs_v1 else {
                    continue;
                };
                let Ok(proofs) = serde_json::from_str::<Witnesses>(&raw) else {
                    continue;
                };
                for (pair, proof) in proofs {
                    if now.covers(&proof.clock)
                        && !proof.authorization.is_empty()
                        && !proof.inputs.is_empty()
                    {
                        candidates.insert((row.physical.clone(), pair), proof);
                    }
                }
            }
        }
        let Some(start) = candidates
            .values()
            .map(|p| &p.clock)
            .min_by_key(|clock| clock.seq)
        else {
            return Ok(candidates);
        };
        let Some(delta) = now.since(client, start).await? else {
            return Ok(BTreeMap::new());
        };
        candidates.retain(|_, proof| {
            !proof.inputs.iter().any(|key| {
                delta
                    .latest
                    .get(key)
                    .is_some_and(|seq| *seq > proof.clock.seq)
            })
        });
        Ok(candidates)
    }

    pub(super) fn reuse_witness(
        &self,
        proofs: &mut BTreeMap<(String, String), Witness>,
        pair: &super::EntityPair,
        review: &MachineReview,
        inputs: &mut changes::Keys,
        projected: &mut BTreeSet<RecordId>,
    ) -> StorageResult<Option<super::Decision>> {
        let id = (
            stable_key(&[self.space, &review.receipt]),
            key(self.space, pair),
        );
        let Some(proof) = proofs.remove(&id) else {
            return Ok(None);
        };
        if proof.version != source_support_fingerprint(review)?
            || proof.citations != review.claims
            || !proof
                .authorization
                .iter()
                .all(|base| base.space_id == self.space && self.allowed(base))
        {
            return Ok(None);
        }
        // Only a leaf can rely exclusively on this one decision's inputs.
        // A shared endpoint needs its own independent dependency trace.
        for id in proof.unchanged_endpoints {
            if (id == pair.left || id == pair.right)
                && !self.anchors.contains(&id)
                && self.neighbors.get(&id).is_some_and(|rows| rows.len() == 1)
                && proof.authorization.iter().any(|base| base.id == id)
            {
                projected.insert(id);
            }
        }
        inputs.extend(proof.inputs);
        Ok(Some(super::Decision {
            answer: review.answer(),
            version: proof.version,
            machine: true,
            citations: proof.citations,
        }))
    }
}
