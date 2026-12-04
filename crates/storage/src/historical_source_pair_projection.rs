//! Authoritative adoption changes a native association, not original source
//! bytes. Rebind that explicit projection inside the same adoption transaction.

use super::{
    decode_version, invalid, projection_transition, valid_key, validate_transition_budget,
    BTreeSet, Id, NativeBinding, PairTransition, SourceState, StorageResult, Thing, Value, TABLE,
};
use crate::canonical_commit::CanonicalRecord;
use crate::historical_quote_conversion::HistoricalQuoteConversion;
use crate::transfer_batch::TransferRecord;
use std::collections::BTreeMap;

/// Graph rows a declared quote conversion may change, as transfer records.
fn converted_graph_transfer(record: &CanonicalRecord) -> Option<TransferRecord> {
    Some(match record {
        CanonicalRecord::Assertion(row) => TransferRecord::Assertion((**row).clone()),
        CanonicalRecord::Attribute(row) => TransferRecord::Attribute((**row).clone()),
        CanonicalRecord::Rel(row) => TransferRecord::Rel((**row).clone()),
        CanonicalRecord::TruthSlot(row) => TransferRecord::TruthSlot((**row).clone()),
        _ => return None,
    })
}

fn converted_graph_canonical(record: &TransferRecord) -> Option<CanonicalRecord> {
    Some(match record {
        TransferRecord::Assertion(row) => CanonicalRecord::Assertion(Box::new(row.clone())),
        TransferRecord::Attribute(row) => CanonicalRecord::Attribute(Box::new(row.clone())),
        TransferRecord::Rel(row) => CanonicalRecord::Rel(Box::new(row.clone())),
        TransferRecord::TruthSlot(row) => CanonicalRecord::TruthSlot(Box::new(row.clone())),
        _ => return None,
    })
}

/// The natives before and after a supported adoption effect, and the
/// projection: `Doc.source` association, or the declared quote conversion of
/// a graph row exactly as recorded for it. The after native is the typed row
/// the commit writes. A converted row's before native is not re-derived from a
/// typed view (a bulk-copied row keeps its exact original representation): it
/// is the stored row itself, whose digest must equal the pair binding.
async fn projection_route(
    client: &crate::StorageClient,
    before: &CanonicalRecord,
    after: &CanonicalRecord,
    quote_conversions: &BTreeMap<elephant_types::RecordId, Vec<HistoricalQuoteConversion>>,
) -> StorageResult<(Value, Value, TransferRecord, &'static str)> {
    if let (CanonicalRecord::Doc(before), CanonicalRecord::Doc(after)) = (before, after) {
        let original = TransferRecord::Doc((**before).clone());
        let projected = TransferRecord::Doc((**after).clone());
        return Ok((
            crate::surreal::stored_native_value(original.native()?),
            crate::surreal::stored_native_value(projected.native()?),
            projected,
            "typed-source-pair/native-adoption-v1",
        ));
    }
    let conversions = quote_conversions
        .get(&after.base().id)
        .ok_or_else(invalid)?; // No unreviewed projection route is inferred.
    let mut expected = before.clone();
    crate::historical_quote_conversion::apply_recorded(&mut expected, conversions)?;
    if crate::source_publication::encode_payload(&expected)?
        != crate::source_publication::encode_payload(after)?
    {
        return Err(invalid());
    }
    let mut response = client
        .query_bind_checked(
            "SELECT * FROM ONLY $pair_record;",
            crate::bindings! { "pair_record"=>crate::surreal::thing_from_record_id(&after.base().id) },
        )
        .await?;
    let stored: surrealdb::Value = response.take(0).map_err(|_| invalid())?;
    let stored = stored.into_inner();
    if !matches!(stored, Value::Object(_)) {
        return Err(invalid());
    }
    let projected = converted_graph_transfer(after).ok_or_else(invalid)?;
    Ok((
        stored,
        crate::surreal::stored_native_value(projected.native()?),
        projected,
        super::LEGACY_QUOTE_PROJECTION,
    ))
}

pub async fn prepare_projection_rebindings(
    client: &crate::StorageClient,
    space: &str,
    effects: &[(Option<CanonicalRecord>, CanonicalRecord)],
    writes: &[bool],
    quote_conversions: &BTreeMap<elephant_types::RecordId, Vec<HistoricalQuoteConversion>>,
) -> StorageResult<Vec<PairTransition>> {
    if effects.len() != writes.len() {
        return Err(invalid());
    }
    let mut changes = Vec::new();
    for ((before, after), write) in effects.iter().zip(writes) {
        if !write {
            continue;
        }
        let mut response = client.query_bind_checked(
            "SELECT * FROM historical_source_pair_v1 WHERE space_id=$pair_space AND logical_record=$pair_record AND kind='head' LIMIT 2;",
            crate::bindings! { "pair_space"=>space, "pair_record"=>crate::surreal::thing_from_record_id(&after.base().id) },
        ).await?;
        let raw: surrealdb::Value = response.take(0).map_err(|_| invalid())?;
        let Value::Array(mut heads) = raw.into_inner() else {
            return Err(invalid());
        };
        if heads.is_empty() {
            continue;
        } // Generated group source has no original source row.
        if heads.len() != 1 {
            return Err(invalid());
        }
        let head = heads.pop().ok_or_else(invalid)?;
        let Value::Object(fields) = &head else {
            return Err(invalid());
        };
        let Some(Value::Strand(key)) = fields.get("current_version_key") else {
            return Err(invalid());
        };
        if !valid_key(key.as_str(), "v_") {
            return Err(invalid());
        }
        let id = Thing::from((TABLE, Id::String(key.as_str().into())));
        let native = crate::canonical_extension::load_extension_record(client, space, &id)
            .await?
            .ok_or_else(invalid)?;
        let prior = decode_version(&native)?;
        if prior.native_head()? != head
            || prior.lineage.logical_id != after.base().id
            || prior.lineage.target_space_id != space
            || prior.state == SourceState::Removed
        {
            return Err(invalid());
        }
        // Source bindings hash complete stored rows, including id. Canonical
        // write contents omit id because the database supplies it at the target.
        let (old_native, new_native, projected, projection_version) = projection_route(
            client,
            before.as_ref().ok_or_else(invalid)?,
            after,
            quote_conversions,
        )
        .await?;
        let identity = crate::surreal::thing_from_record_id(projected.id()).to_string();
        if prior.native
            != vec![NativeBinding {
                identity: identity.clone(),
                fingerprint: crate::historical_source_pair::native_row_fingerprint(&old_native),
            }]
        {
            return Err(invalid());
        }
        let mut next = prior.clone();
        next.projection_version = projection_version.into();
        next.predecessor = Some(prior.version_key()?);
        next.runtime_fingerprint = Some(crate::historical_delta::runtime_row_fingerprint(
            &projected,
        )?);
        next.native = vec![NativeBinding {
            identity,
            fingerprint: crate::historical_source_pair::native_row_fingerprint(&new_native),
        }];
        changes.push(projection_transition(&prior, &next)?);
        validate_transition_budget(&changes)?;
    }
    Ok(changes)
}

/// Recover declared projection versions from immutable receipt identities. The
/// supported native adoption is precisely Doc.source; a current head is never
/// consulted, and arbitrary self-described native hashes cannot authorize IDs.
#[expect(
    clippy::too_many_lines,
    reason = "Keep ordered replay validation and reconstruction in one auditable path."
)]
pub async fn replay_projection_identities(
    client: &crate::StorageClient,
    receipt: &crate::canonical_commit::CanonicalCommitReceipt,
) -> StorageResult<Vec<Thing>> {
    if receipt.extension_ids.is_empty() {
        return Ok(Vec::new());
    }
    if receipt.extension_ids.len() > receipt.effect_ids.len().saturating_mul(2) {
        return Err(invalid());
    }
    let publication = receipt.publication_authority.as_ref().ok_or_else(invalid)?;
    let mut expected = BTreeSet::new();
    let mut logical = BTreeSet::new();
    for id in &receipt.extension_ids {
        let Id::String(key) = &id.id else {
            return Err(invalid());
        };
        if id.tb != TABLE {
            return Err(invalid());
        }
        if valid_key(key, "h_") {
            continue;
        }
        if !valid_key(key, "v_") {
            return Err(invalid());
        }
        let native =
            crate::canonical_extension::load_extension_record(client, &receipt.space_id, id)
                .await?
                .ok_or_else(invalid)?;
        let next = decode_version(&native)?;
        if next.version_id()? != *id
            || next.lineage.target_space_id != receipt.space_id
            || !receipt.effect_ids.contains(&next.lineage.logical_id)
            || !logical.insert(next.lineage.logical_id.clone())
        {
            return Err(invalid());
        }
        let doc_route = next.lineage.logical_id.table() == elephant_types::TableName::Doc;
        if doc_route != (next.projection_version == "typed-source-pair/native-adoption-v1")
            || (!doc_route && next.projection_version != super::LEGACY_QUOTE_PROJECTION)
        {
            return Err(invalid());
        }
        let key = next.predecessor.as_deref().ok_or_else(invalid)?;
        let prior_id = Thing::from((TABLE, Id::String(key.into())));
        let native =
            crate::canonical_extension::load_extension_record(client, &receipt.space_id, &prior_id)
                .await?
                .ok_or_else(invalid)?;
        let prior = decode_version(&native)?;
        if prior.version_id()? != prior_id || prior.lineage != next.lineage {
            return Err(invalid());
        }
        let raw = prior.lexical.as_deref().ok_or_else(invalid)?;
        let table = next.lineage.logical_id.table();
        let mut original =
            crate::transfer_batch::PairedTransferRecord::from_json(table.as_str(), raw)?;
        original.relocate_space(&prior.lineage.source_space_id, &receipt.space_id)?;
        let projected = if doc_route {
            let TransferRecord::Doc(mut doc) = original.record().clone() else {
                return Err(invalid());
            };
            doc.source = Some(elephant_types::Link::new(publication.source_id.clone()));
            TransferRecord::Doc(doc)
        } else {
            // The conversion recorded in the adoption proof, re-applied to the
            // original bytes; its revision bytes were verified at commit.
            let manifest =
                crate::source_publication_manifest::SourcePublicationManifestRepository::new(
                    client.clone(),
                )
                .get(&receipt.space_id, publication)
                .await?
                .ok_or_else(invalid)?;
            let conversions = manifest
                .historical_adoption
                .as_ref()
                .and_then(|proof| proof.quote_conversions.get(&next.lineage.logical_id))
                .ok_or_else(invalid)?;
            let mut record = converted_graph_canonical(original.record()).ok_or_else(invalid)?;
            crate::historical_quote_conversion::apply_recorded(&mut record, conversions)?;
            converted_graph_transfer(&record).ok_or_else(invalid)?
        };
        // The commit wrote the typed row; for Doc that is also the original's
        // view (with any attached vector), for a converted row it is the
        // typed after image.
        let native = if doc_route {
            original.native_for(&projected)?
        } else {
            crate::surreal::stored_native_value(projected.native()?)
        };
        let mut reconstructed = prior.clone();
        reconstructed
            .projection_version
            .clone_from(&next.projection_version);
        reconstructed.predecessor = Some(prior.version_key()?);
        reconstructed.runtime_fingerprint = Some(crate::historical_delta::runtime_row_fingerprint(
            &projected,
        )?);
        reconstructed.native = vec![NativeBinding {
            identity: crate::surreal::thing_from_record_id(projected.id()).to_string(),
            fingerprint: crate::historical_source_pair::native_row_fingerprint(&native),
        }];
        if reconstructed != next {
            return Err(invalid());
        }
        for effect in projection_transition(&prior, &reconstructed)?.effects {
            expected.insert(effect.id.to_string());
        }
    }
    let declared: BTreeSet<_> = receipt
        .extension_ids
        .iter()
        .map(ToString::to_string)
        .collect();
    if expected != declared || declared.len() != receipt.extension_ids.len() {
        return Err(invalid());
    }
    Ok(receipt.extension_ids.clone())
}
