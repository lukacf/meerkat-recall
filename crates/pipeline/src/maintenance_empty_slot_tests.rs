//! Empty-slot acknowledgement uses the real canonical transaction on both
//! backends, including refusal after a competing canonical write.
use super::*;
use crate::truth_maintenance::{
    compute_record_partition, compute_slot_key, execute_tm_recompute, RecomputePriority, TmContext,
};
use elephant_storage::TruthSlotRepository;
use elephant_types::records::truth::{CurrentValue, TruthSlot};

#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete competing-commit, refusal and recovery sequence together"
)]
async fn empty_projection_is_atomic(embedded: bool) {
    let client = setup(embedded).await;
    let deleted = claim(&client).await;
    let mut slot_base = deleted.base.clone();
    slot_base.id = RecordId::new_v4(TableName::TruthSlot);
    let partition = compute_record_partition(&deleted.base);
    let key = compute_slot_key(
        &deleted.subject.id().to_string(),
        Some(&deleted.object.id().to_string()),
        &deleted.rel_type,
        None,
        &partition,
    );
    let original = TruthSlot {
        base: slot_base,
        slot_key: key,
        slot_type: "rel".into(),
        subject_entity: deleted.subject.id().to_string(),
        predicate_id: deleted.rel_type.clone(),
        current_values: vec![CurrentValue {
            claim_id: deleted.base.id.to_string(),
            confidence: deleted.confidence,
            status: deleted.status,
            evidence: deleted.evidence.clone(),
        }],
        conflict_group: None,
        confidence: deleted.confidence,
        rationale: None,
        semantics_version: 0,
        alias_version: 0,
        stale: true,
        stale_reason: Some("last_claim_deleted".into()),
        computed_at: Utc::now(),
        security_hash: partition,
    };
    let slots = TruthSlotRepository::new(client.clone());
    slots.create(original.clone()).await.unwrap();
    RelRepository::new(client.clone())
        .delete(SPACE, &deleted.base.id)
        .await
        .unwrap();
    let planning = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
        .await
        .unwrap();
    let result = execute_tm_recompute(
        &TmContext::none(),
        SPACE,
        RecomputePriority::Normal,
        10,
        &planning,
    )
    .await
    .unwrap();
    assert_eq!(result.slots_recomputed, 1);
    assert!(result.pending_conflict_groups.is_empty());
    let live = slots.get(SPACE, &original.base.id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&live).unwrap(),
        serde_json::to_value(&original).unwrap(),
        "empty acknowledgement escaped preparation"
    );

    // A distinct canonical transaction advances the epoch after preparation.
    // The old empty result must not acknowledge the now-stale read set.
    let unrelated = claim(&client).await;
    let competitor = prepare_approval(&client, &unrelated).await;
    competitor
        .commit(
            "empty_slot_competitor",
            "other-claim",
            &serde_json::json!({}),
            &(),
        )
        .await
        .unwrap();
    assert!(planning
        .commit(
            "empty_slot_test",
            "original",
            &serde_json::json!({}),
            &result
        )
        .await
        .is_err());
    let live = slots.get(SPACE, &original.base.id).await.unwrap().unwrap();
    assert!(live.stale);
    assert_eq!(live.current_values.len(), 1);

    let current = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
        .await
        .unwrap();
    let result = execute_tm_recompute(
        &TmContext::none(),
        SPACE,
        RecomputePriority::Normal,
        10,
        &current,
    )
    .await
    .unwrap();
    assert_eq!(result.slots_recomputed, 1);
    current
        .commit("empty_slot_test", "fresh", &serde_json::json!({}), &result)
        .await
        .unwrap();
    let settled = slots.get(SPACE, &original.base.id).await.unwrap().unwrap();
    assert!(!settled.stale);
    assert!(settled.current_values.is_empty());
    assert_eq!(settled.confidence.to_bits(), 0.0_f32.to_bits());
    assert_eq!(
        serde_json::to_value(&settled.base.security).unwrap(),
        serde_json::to_value(&original.base.security).unwrap()
    );
    assert_eq!(settled.base.provenance, original.base.provenance);
    assert_eq!(settled.base.subjects, original.base.subjects);
    let unchanged = RelRepository::new(client.clone())
        .get(SPACE, &unrelated.base.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.status, ClaimStatus::Approved);
    let repeat = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
        .await
        .unwrap();
    assert_eq!(
        execute_tm_recompute(
            &TmContext::none(),
            SPACE,
            RecomputePriority::Normal,
            10,
            &repeat
        )
        .await
        .unwrap()
        .stale_slots_found,
        0
    );
}

#[tokio::test]
async fn embedded_empty_slot_acknowledgement_is_atomic_and_epoch_fenced() {
    Box::pin(empty_projection_is_atomic(true)).await;
}

#[tokio::test]
async fn surreal_empty_slot_acknowledgement_is_atomic_and_epoch_fenced() {
    Box::pin(empty_projection_is_atomic(false)).await;
}

/// A predicate trigger observes and rewrites only the slots of that predicate:
/// observing every slot of the space per trigger made each household
/// tm_detect_conflicts item (~100 triggers over ~6.4k slots) quadratic.
#[tokio::test]
async fn a_predicate_trigger_observes_only_the_slots_it_marks_stale() {
    use crate::truth_maintenance::TruthMaintenanceStorage;
    for embedded in [true, false] {
        let client = setup(embedded).await;
        let row = claim(&client).await;
        let slots = TruthSlotRepository::new(client.clone());
        let slot = |predicate: &str| {
            let mut base = row.base.clone();
            base.id = RecordId::new_v4(TableName::TruthSlot);
            let partition = compute_record_partition(&row.base);
            TruthSlot {
                base,
                slot_key: compute_slot_key(
                    &row.subject.id().to_string(),
                    Some(&uuid::Uuid::new_v4().to_string()),
                    predicate,
                    None,
                    &partition,
                ),
                slot_type: "rel".into(),
                subject_entity: row.subject.id().to_string(),
                predicate_id: predicate.into(),
                current_values: vec![],
                conflict_group: None,
                confidence: 1.0,
                rationale: None,
                semantics_version: 0,
                alias_version: 0,
                stale: false,
                stale_reason: None,
                computed_at: Utc::now(),
                security_hash: partition,
            }
        };
        let target = slots.create(slot("works_at")).await.unwrap();
        let mut others = Vec::new();
        for _ in 0..40 {
            others.push(slots.create(slot("lives_in")).await.unwrap());
        }
        let planning = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
            .await
            .unwrap();
        planning
            .mark_slots_stale_by_predicate(SPACE, "works_at", "predicate_changed")
            .await
            .unwrap();
        let plan = planning.prepared_plan().unwrap();
        let touched = plan
            .dependencies
            .iter()
            .chain(
                plan.effects
                    .iter()
                    .filter_map(|effect| effect.before.as_ref()),
            )
            .map(|record| record.base().id.clone())
            .collect::<std::collections::HashSet<_>>();
        assert!(touched.contains(&target.base.id), "{embedded}");
        for other in &others {
            assert!(
                !touched.contains(&other.base.id),
                "{embedded}: unrelated slot observed"
            );
        }
        let staged = plan
            .effects
            .iter()
            .filter_map(|effect| match effect.after.as_ref() {
                Some(elephant_storage::canonical_commit::CanonicalRecord::TruthSlot(slot)) => {
                    Some(slot.as_ref().clone())
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(staged.len(), 1, "{embedded}");
        assert_eq!(staged[0].base.id, target.base.id, "{embedded}");
        assert!(staged[0].stale, "{embedded}");
        // A second trigger for the same predicate reads the prepared row.
        planning
            .mark_slots_stale_by_predicate(SPACE, "works_at", "predicate_changed")
            .await
            .unwrap();
        assert_eq!(
            planning.prepared_plan().unwrap().effects.len(),
            plan.effects.len(),
            "{embedded}"
        );
    }
}

/// Household scale: 100 predicate triggers over ~6.4k slots in one plan.
#[tokio::test]
#[ignore = "timing probe; run explicitly"]
async fn timing_probe_predicate_triggers_at_household_scale() {
    use crate::truth_maintenance::TruthMaintenanceStorage;
    let client = setup(false).await;
    let row = claim(&client).await;
    let slots = TruthSlotRepository::new(client.clone());
    for n in 0..6400 {
        let mut base = row.base.clone();
        base.id = RecordId::new_v4(TableName::TruthSlot);
        let partition = compute_record_partition(&row.base);
        let predicate = format!("p{}", n % 200);
        slots
            .create(TruthSlot {
                base,
                slot_key: compute_slot_key(
                    &row.subject.id().to_string(),
                    Some(&uuid::Uuid::new_v4().to_string()),
                    &predicate,
                    None,
                    &partition,
                ),
                slot_type: "rel".into(),
                subject_entity: row.subject.id().to_string(),
                predicate_id: predicate,
                current_values: vec![],
                conflict_group: None,
                confidence: 1.0,
                rationale: None,
                semantics_version: 0,
                alias_version: 0,
                stale: false,
                stale_reason: None,
                computed_at: Utc::now(),
                security_hash: partition,
            })
            .await
            .unwrap();
    }
    let planning = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    for n in 0..100 {
        planning
            .mark_slots_stale_by_predicate(SPACE, &format!("p{n}"), "predicate_changed")
            .await
            .unwrap();
    }
    eprintln!(
        "TIMING 100 triggers over 6400 slots: {:?}, effects {}",
        started.elapsed(),
        planning.prepared_plan().unwrap().effects.len()
    );
}

/// The stale-marking selection before the one-pass rewrite: the prepared
/// overlay picks the matching stored slots, `current_rows` observes them and
/// yields every matching prepared row, and each is staged stale.
async fn previous_stale_slots(
    planning: &PlanningTruthMaintenanceStorage,
    reason: &str,
    predicate: impl Fn(&TruthSlot) -> bool,
) {
    let live = stored_slots(planning).await;
    let matching = planning
        .preview_rows(live.clone(), &predicate)
        .unwrap()
        .into_iter()
        .map(|row| row.base.id)
        .collect::<std::collections::HashSet<_>>();
    let inputs = live
        .into_iter()
        .filter(|row| matching.contains(&row.base.id))
        .collect();
    for before in planning.current_rows(inputs, &predicate).unwrap() {
        let mut after = before.clone();
        after.stale = true;
        after.stale_reason = Some(reason.to_owned());
        after.base.updated_at = Utc::now();
        planning.stage(Some(before), after).unwrap();
    }
}

async fn stored_slots(planning: &PlanningTruthMaintenanceStorage) -> Vec<TruthSlot> {
    let repo = TruthSlotRepository::new(planning.client.clone());
    let mut rows = Vec::new();
    let mut cursor = None;
    loop {
        let page = repo.list(SPACE, 256, cursor.as_ref()).await.unwrap();
        let count = page.len();
        cursor = page.last().map(|row| row.base.id.clone());
        rows.extend(page);
        if count < 256 {
            return rows;
        }
    }
}

/// A slot carrying `evidence_per_value` copies of the claim's evidence in each
/// of two current values (household slots carry their supporting evidence).
fn evidence_slot(
    row: &Rel,
    subject: &str,
    predicate: &str,
    evidence_per_value: usize,
) -> TruthSlot {
    let mut base = row.base.clone();
    base.id = RecordId::new_v4(TableName::TruthSlot);
    let partition = compute_record_partition(&row.base);
    let evidence = row
        .evidence
        .iter()
        .cycle()
        .take(evidence_per_value)
        .cloned()
        .collect::<Vec<_>>();
    let value = CurrentValue {
        claim_id: row.base.id.to_string(),
        confidence: row.confidence,
        status: row.status,
        evidence,
    };
    TruthSlot {
        base,
        slot_key: compute_slot_key(
            subject,
            Some(&uuid::Uuid::new_v4().to_string()),
            predicate,
            None,
            &partition,
        ),
        slot_type: "rel".into(),
        subject_entity: subject.to_owned(),
        predicate_id: predicate.into(),
        current_values: vec![value.clone(), value],
        conflict_group: None,
        confidence: 1.0,
        rationale: None,
        semantics_version: 0,
        alias_version: 0,
        stale: false,
        stale_reason: None,
        computed_at: Utc::now(),
        security_hash: partition,
    }
}

/// The prepared plan without the stamp each stale write takes from the clock.
fn without_write_times(
    plan: &elephant_storage::canonical_commit::CanonicalPlan,
) -> serde_json::Value {
    fn strip(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                map.remove("updated_at");
                map.values_mut().for_each(strip);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut value = serde_json::to_value(plan).unwrap();
    strip(&mut value);
    value
}

/// The one-pass stale marking prepares exactly the plan the previous
/// selection prepared, over a plan that already rewrote, moved, deleted and
/// created slots: same dependencies, same effects, same order.
#[tokio::test]
async fn one_pass_stale_marking_prepares_the_previous_plan() {
    use crate::truth_maintenance::TruthMaintenanceStorage;
    for embedded in [true, false] {
        let client = setup(embedded).await;
        let row = claim(&client).await;
        let subject = row.subject.id().clone();
        let other = RecordId::new_v4(TableName::Entity).to_string();
        let slots = TruthSlotRepository::new(client.clone());
        let mut stored = Vec::new();
        for n in 0..30 {
            let who = if n % 2 == 0 {
                subject.to_string()
            } else {
                other.clone()
            };
            stored.push(
                slots
                    .create(evidence_slot(&row, &who, &format!("p{}", n % 3), 3))
                    .await
                    .unwrap(),
            );
        }
        let created = evidence_slot(&row, &subject.to_string(), "p0", 2);
        let deleted_at = Utc::now();
        let prepare = || async {
            let planning = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
                .await
                .unwrap();
            // Detection rewrote one p0 slot, moved a p1 slot to p0 (staged
            // unobserved), deleted a p0 slot and created a new p0 slot before
            // the stale triggers.
            let mut rewritten = stored[0].clone();
            rewritten.confidence = 0.5;
            planning.observe(&stored[0]).unwrap();
            planning.stage(Some(stored[0].clone()), rewritten).unwrap();
            let mut moved = stored[1].clone();
            moved.predicate_id = "p0".into();
            planning.stage(Some(stored[1].clone()), moved).unwrap();
            let mut deleted = stored[3].clone();
            deleted.base.deleted_at = Some(deleted_at);
            planning.stage(Some(stored[3].clone()), deleted).unwrap();
            planning.stage(None, created.clone()).unwrap();
            planning
        };
        let current = prepare().await;
        let previous = prepare().await;
        let entity = |slot: &TruthSlot| {
            slot.subject_entity == subject.to_string()
                || slot.slot_key.contains(&subject.to_string())
        };
        current
            .mark_slots_stale_by_predicate(SPACE, "p0", "predicate_updated")
            .await
            .unwrap();
        previous_stale_slots(&previous, "predicate_updated", |slot| {
            slot.predicate_id == "p0"
        })
        .await;
        current
            .mark_slots_stale_by_entity(SPACE, &subject, "entity_updated")
            .await
            .unwrap();
        previous_stale_slots(&previous, "entity_updated", entity).await;
        current
            .mark_slots_stale_by_predicate(SPACE, "p0", "predicate_updated")
            .await
            .unwrap();
        previous_stale_slots(&previous, "predicate_updated", |slot| {
            slot.predicate_id == "p0"
        })
        .await;
        current
            .mark_all_slots_stale(SPACE, "assertion_trigger")
            .await
            .unwrap();
        previous_stale_slots(&previous, "assertion_trigger", |_| true).await;
        let current_plan = current.prepared_plan().unwrap();
        assert_eq!(
            current_plan.effects.len(),
            31,
            "{embedded}: 29 stored + created + deleted"
        );
        assert_eq!(
            without_write_times(&current_plan),
            without_write_times(&previous.prepared_plan().unwrap()),
            "{embedded}"
        );
    }
}

/// Household scale with evidence-carrying slots: 100 predicate triggers over
/// 6400 slots in one plan, the one-pass marking against the previous selection.
#[tokio::test]
#[ignore = "timing probe; run explicitly"]
async fn timing_probe_predicate_triggers_with_evidence() {
    use crate::truth_maintenance::TruthMaintenanceStorage;
    let client = setup(false).await;
    let row = claim(&client).await;
    let slots = TruthSlotRepository::new(client.clone());
    for n in 0..6400 {
        slots
            .create(evidence_slot(
                &row,
                &row.subject.id().to_string(),
                &format!("p{}", n % 200),
                20,
            ))
            .await
            .unwrap();
    }
    for one_pass in [true, false] {
        let planning = PlanningTruthMaintenanceStorage::new(client.clone(), SPACE, None)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        for n in 0..100 {
            let predicate = format!("p{n}");
            if one_pass {
                planning
                    .mark_slots_stale_by_predicate(SPACE, &predicate, "predicate_updated")
                    .await
                    .unwrap();
            } else {
                previous_stale_slots(&planning, "predicate_updated", |slot| {
                    slot.predicate_id == predicate
                })
                .await;
            }
        }
        eprintln!(
            "TIMING one_pass={one_pass} 100 triggers over 6400 evidence slots: {:?}, effects {}",
            started.elapsed(),
            planning.prepared_plan().unwrap().effects.len()
        );
    }
}
