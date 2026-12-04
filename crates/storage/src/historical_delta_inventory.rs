//! Exact generated native controls and durable transaction inventory for deltas.
use super::*;
use crate::historical_native_effects::{HistoricalNativeEffectBinding, PreparedNativeEffects};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use surrealdb::sql::{Thing, Value};

pub struct Inventory {
    pub effects: PreparedNativeEffects,
    pub binding: HistoricalNativeEffectBinding,
    pub identities: Vec<(String, Thing)>,
}

pub async fn begin(
    authority: &PreparedHistoricalCatchupAuthority,
    effects: &PreparedHistoricalEffects,
    operational: &[crate::historical_delta_operations::OperationalEffect],
    receipt: &CanonicalCommitReceipt,
    source: &elephant_types::RecordId,
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
) -> StorageResult<Inventory> {
    let client = authority.client()?;
    let space = &receipt.space_id;
    let config = crate::SpaceConfigRepository::new(client.clone())
        .get_by_space_id(space)
        .await?
        .ok_or_else(changed)?;
    let config_id = crate::surreal::thing_from_record_id(&config.base.id);
    let ProjectedInventory {
        identities,
        vector_writes,
        fences,
    } = projected_identities(effects, operational, receipt, &config_id)?;
    let (visibility, guards) = generated_write_counts(effects, operational, vector_writes);
    append_generated_control_guards(
        &config,
        (config_id, space),
        &fences,
        (visibility, guards),
        sql,
        bindings,
    )?;
    let (authority_binding, ordinal) = authority.effect_manifest_binding();
    let binding = HistoricalNativeEffectBinding::new(
        authority_binding,
        "batch",
        ordinal,
        receipt,
        &identities,
    )?;
    let manifest = crate::historical_native_effects::begin(
        sql,
        bindings,
        source,
        binding.clone(),
        receipt,
        identities.clone(),
    )?;
    Ok(Inventory {
        effects: manifest,
        binding,
        identities,
    })
}

struct ProjectedInventory {
    identities: Vec<(String, Thing)>,
    vector_writes: u64,
    fences: BTreeSet<String>,
}

fn projected_identities(
    effects: &PreparedHistoricalEffects,
    operational: &[crate::historical_delta_operations::OperationalEffect],
    receipt: &CanonicalCommitReceipt,
    config_id: &Thing,
) -> StorageResult<ProjectedInventory> {
    let space = &receipt.space_id;
    let mut identities = effects
        .projected_rows
        .iter()
        .map(|row| {
            (
                row.id.table().as_str().to_owned(),
                crate::surreal::thing_from_record_id(&row.id),
            )
        })
        .collect::<Vec<_>>();
    identities.extend(
        effects
            .source_effects
            .pairs
            .iter()
            .flat_map(|pair| pair.effects.iter())
            .map(|effect| (effect.id.tb.clone(), effect.id.clone())),
    );
    let mut vector_writes = 0_u64;
    for row in &effects.projected_embeddings {
        let before = row
            .before
            .as_ref()
            .map(crate::historical_delta_vectors::native)
            .transpose()?;
        let after = row
            .after
            .as_ref()
            .map(crate::historical_delta_vectors::native)
            .transpose()?;
        let moved = before.as_ref().map(|(_, id, _)| id) != after.as_ref().map(|(_, id, _)| id);
        if before.is_some() && (after.is_none() || moved) {
            vector_writes += 1;
        }
        if after.is_some() {
            vector_writes += 1;
        }
        for (_, id, _) in before.into_iter().chain(after) {
            identities.push((id.tb.clone(), id));
        }
    }
    identities.extend(
        effects
            .controls
            .iter()
            .map(|row| (row.table.into(), control_thing(row.table, &row.key))),
    );
    identities.extend(
        operational
            .iter()
            .map(|row| (row.table.into(), control_thing(row.table, &row.key))),
    );
    identities.push((
        "source_commit_receipt".into(),
        control_thing(
            "source_commit_receipt",
            &stable_key(&[space, &receipt.commit_id]),
        ),
    ));
    identities.push((
        "canonical_epoch".into(),
        control_thing("canonical_epoch", space),
    ));
    identities.push(("space_config".into(), config_id.clone()));
    let mut fences = BTreeSet::new();
    for (table, id) in &identities {
        if matches!(
            table.as_str(),
            "doc" | "source_head" | "source_publication_manifest"
        ) {
            let hash = hex::encode(Sha256::digest(id.to_string().as_bytes()));
            fences.insert(format!("{table}:{}", &hash[..3]));
        }
    }
    for key in &fences {
        identities.push((
            "native_read_fence".into(),
            control_thing("native_read_fence", key),
        ));
    }
    identities.sort_by(|a, b| a.1.cmp(&b.1));
    identities.dedup();
    Ok(ProjectedInventory {
        identities,
        vector_writes,
        fences,
    })
}

fn generated_write_counts(
    effects: &PreparedHistoricalEffects,
    operational: &[crate::historical_delta_operations::OperationalEffect],
    vector_writes: u64,
) -> (usize, u64) {
    let visibility_rows = effects
        .projected_rows
        .iter()
        .filter(|row| {
            effects
                .source_effects
                .native
                .get(&row.id)
                .is_none_or(|images| !images.unchanged())
                && matches!(
                    row.id.table(),
                    elephant_types::TableName::Source
                        | elephant_types::TableName::Doc
                        | elephant_types::TableName::DocRevision
                        | elephant_types::TableName::DocNode
                        | elephant_types::TableName::Entity
                )
        })
        .count();
    // Source effects contain only changed controls; operation has no visibility
    // event, while head/completion changes invalidate current coverage.
    let visibility_controls = effects
        .controls
        .iter()
        .filter(|row| {
            matches!(row.table, "source_head" | "source_publication_completion")
                && writes_change(Some(&row.before), row.after.as_ref())
        })
        .count();
    let visibility = visibility_rows + visibility_controls;
    // Original schema guards every typed row, each dynamic vector write, changed
    // head/completion, work origin, config invalidation and the primary receipt.
    let guards = effects
        .projected_rows
        .iter()
        .filter(|row| {
            effects
                .source_effects
                .native
                .get(&row.id)
                .is_none_or(|images| !images.unchanged())
        })
        .count() as u64
        + effects
            .source_effects
            .pairs
            .iter()
            .map(|pair| pair.effects.len() as u64)
            .sum::<u64>()
        + vector_writes
        + effects
            .controls
            .iter()
            .filter(|row| {
                row.table != "source_operation"
                    && writes_change(Some(&row.before), row.after.as_ref())
            })
            .count() as u64
        + operational
            .iter()
            .filter(|row| {
                matches!(row.table, "work_producer_origin" | "outbox_checkpoint")
                    && writes_change(row.before.as_ref(), row.after.as_ref())
            })
            .count() as u64
        + visibility as u64
        + 1;
    (visibility, guards)
}

/// The guard and visibility events fire only when a write changes the stored
/// row; an UPDATE to identical content (e.g. a source head a previous batch
/// already advanced) is not a guarded write. Compare in stored form, as the
/// post-write check does.
fn writes_change(
    before: Option<&crate::historical_adoption::catchup::HistoricalControlImage>,
    after: Option<&crate::historical_adoption::catchup::HistoricalControlImage>,
) -> bool {
    use crate::historical_adoption::catchup::HistoricalControlImage::Native;
    match (before, after) {
        (Some(Native(before)), Some(Native(after))) => {
            crate::surreal::stored_native_value(before.clone())
                != crate::surreal::stored_native_value(after.clone())
        }
        (before, after) => before != after,
    }
}

fn append_generated_control_guards(
    config: &elephant_types::records::SpaceConfig,
    identity: (Thing, &str),
    fences: &BTreeSet<String>,
    counts: (usize, u64),
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
) -> StorageResult<()> {
    let (config_id, space) = identity;
    let (visibility, guards) = counts;
    bindings.insert("hdi_config_id".into(), config_id.into());
    bindings.insert(
        "hdi_config_expected".into(),
        crate::canonical_commit::native_expected_fields(crate::surreal::space_config_to_value(
            config,
        )?),
    );
    bindings.insert(
        "hdi_guard_id".into(),
        control_thing("source_erasure_guard", space).into(),
    );
    bindings.insert(
        "hdi_visibility".into(),
        i64::try_from(visibility).map_err(|_| changed())?.into(),
    );
    bindings.insert(
        "hdi_guard_writes".into(),
        i64::try_from(guards).map_err(|_| changed())?.into(),
    );
    sql.push_str("IF !recall::original_row_matches((SELECT * FROM ONLY $hdi_config_id),$space,$hdi_config_expected) { THROW 'historical_delta_config_changed'; }; LET $hdi_config_before=SELECT * FROM ONLY $hdi_config_id; LET $hdi_guard_before=SELECT * FROM ONLY $hdi_guard_id; IF $hdi_guard_before=NONE OR $hdi_guard_before.space_id!=$space OR $hdi_guard_before.journal_id!=$__recall_journal_identity OR !type::is::int($hdi_guard_before.revision) OR $hdi_guard_before.revision<0 { THROW 'historical_delta_guard_changed'; };\n");
    for (index, key) in fences.iter().enumerate() {
        bindings.insert(
            format!("hdi_fence_{index}"),
            control_thing("native_read_fence", key).into(),
        );
        writeln!(sql,"IF (SELECT * FROM ONLY $hdi_fence_{index})!=NONE AND !fn::recall_physical_read_fence_valid((SELECT * FROM ONLY $hdi_fence_{index})) {{ THROW 'historical_delta_fence_shape'; }};").map_err(|_|changed())?;
    }
    bindings.insert(
        "hdi_fences".into(),
        Value::Array(
            fences
                .iter()
                .map(|key| Value::Thing(control_thing("native_read_fence", key)))
                .collect::<Vec<_>>()
                .into(),
        ),
    );
    Ok(())
}

pub(super) fn finish(sql: &mut String, inventory: &Inventory) -> StorageResult<()> {
    sql.push_str("LET $hdi_config_after=SELECT * FROM ONLY $hdi_config_id; IF $hdi_visibility=0 { IF $hdi_config_after!=$hdi_config_before { THROW 'historical_delta_unexpected_config_effect'; }; } ELSE { IF object::keys($hdi_config_after)!=object::keys($hdi_config_before) OR object::keys($hdi_config_after.processing)!=object::keys($hdi_config_before.processing) OR $hdi_config_after.processing.index_generation!=$hdi_config_before.processing.index_generation+$hdi_visibility OR !type::is::datetime($hdi_config_after.updated_at) { THROW 'historical_delta_config_effect'; }; FOR $key IN object::keys($hdi_config_before) { IF $key NOT IN ['processing','updated_at'] AND $hdi_config_after[$key]!=$hdi_config_before[$key] { THROW 'historical_delta_config_payload'; }; }; FOR $key IN object::keys($hdi_config_before.processing) { IF $key!='index_generation' AND $hdi_config_after.processing[$key]!=$hdi_config_before.processing[$key] { THROW 'historical_delta_processing_changed'; }; }; }; LET $hdi_guard_expected=object::from_entries(array::concat(array::filter(object::entries($hdi_guard_before),|$entry|$entry[0]!='revision'),[['revision',$hdi_guard_before.revision+$hdi_guard_writes]])); IF (SELECT * FROM ONLY $hdi_guard_id)!=$hdi_guard_expected { THROW 'historical_delta_guard_effect'; }; FOR $fence IN $hdi_fences { IF !fn::recall_physical_read_fence_valid((SELECT * FROM ONLY $fence)) { THROW 'historical_delta_fence_effect'; }; };\n");
    crate::historical_native_effects::finish(sql, &inventory.effects)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::historical_adoption::catchup::{HistoricalControlEffect, HistoricalControlImage};
    use crate::historical_delta_operations::OperationalEffect;

    fn image(head: &str) -> HistoricalControlImage {
        let mut fields = BTreeMap::new();
        fields.insert("head".to_owned(), Value::from(head));
        fields.insert("absent".to_owned(), Value::None);
        HistoricalControlImage::Native(Value::Object(surrealdb::sql::Object::from(fields)))
    }

    fn control(table: &'static str, before: &str, after: &str) -> HistoricalControlEffect {
        HistoricalControlEffect {
            table,
            key: format!("{table}-{before}-{after}"),
            before: image(before),
            after: Some(image(after)),
        }
    }

    fn effects(controls: Vec<HistoricalControlEffect>) -> PreparedHistoricalEffects {
        PreparedHistoricalEffects {
            controls,
            original_receipts: Vec::new(),
            projected_rows: Vec::new(),
            source_effects: crate::historical_source_pair_delta::PreparedSourceEffects::default(),
            projected_embeddings: Vec::new(),
            batch_digest: String::new(),
            expected_epoch: String::new(),
        }
    }

    #[test]
    fn a_control_already_at_its_successor_is_not_a_guarded_write() {
        // A later batch of a source split over batches carries its head again,
        // already advanced by the earlier batch: the UPDATE changes nothing, so
        // neither the guard nor the visibility event fires for it.
        let prepared = effects(vec![
            control("source_head", "a", "b"),
            control("source_head", "b", "b"),
            control("source_publication_completion", "c", "c"),
            control("source_operation", "d", "e"),
        ]);
        // One changed head: one guard write, one visibility event, plus the receipt.
        assert_eq!(generated_write_counts(&prepared, &[], 0), (1, 3));
    }

    #[test]
    fn an_operational_row_that_stays_the_same_or_absent_is_not_a_guarded_write() {
        let operational = [
            OperationalEffect {
                table: "outbox_checkpoint",
                key: "a".into(),
                before: Some(image("1")),
                after: Some(image("2")),
            },
            OperationalEffect {
                table: "outbox_checkpoint",
                key: "b".into(),
                before: Some(image("1")),
                after: Some(image("1")),
            },
            OperationalEffect {
                table: "work_producer_origin",
                key: "c".into(),
                before: None,
                after: None,
            },
            OperationalEffect {
                table: "work_producer_origin",
                key: "d".into(),
                before: None,
                after: Some(image("1")),
            },
        ];
        assert_eq!(
            generated_write_counts(&effects(Vec::new()), &operational, 0),
            (0, 3)
        );
    }

    #[test]
    fn stored_form_decides_whether_a_control_changes() {
        // NONE fields are not stored, so an image differing only by one is equal.
        let mut fields = BTreeMap::new();
        fields.insert("head".to_owned(), Value::from("a"));
        let stored =
            HistoricalControlImage::Native(Value::Object(surrealdb::sql::Object::from(fields)));
        assert!(!writes_change(Some(&stored), Some(&image("a"))));
        assert!(writes_change(Some(&stored), Some(&image("b"))));
        assert!(writes_change(Some(&stored), None));
        assert!(!writes_change(None, None));
    }
}
