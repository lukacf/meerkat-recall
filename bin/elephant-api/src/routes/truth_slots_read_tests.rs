//! `/v1/truth-slots` reads project each slot like the v1 routes: a reader
//! cleared for the slot but not for one of its claims gets the slot without
//! that claim's id, value or a rationale that may quote it (R-D10).
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::significant_drop_tightening
)]

use super::*;
use elephant_policy::Clearance;
use elephant_storage::{AttributeRepository, EntityRepository};
use elephant_types::ids::RecordId;
use elephant_types::records::attribute::{Attribute, Literal};
use elephant_types::records::base::{BaseFields, SubjectsState};
use elephant_types::records::entity::{Entity, EntityType};
use elephant_types::records::rel::ClaimStatus;
use elephant_types::records::truth::CurrentValue;
use elephant_types::Link;
use std::collections::HashSet;

const SPACE: &str = "household";

fn principal(subject: &str, max_level: i32) -> AuthPrincipal {
    AuthPrincipal {
        subject: subject.into(),
        space_id: Some(SPACE.into()),
        spaces: None,
        scopes: vec!["read:entity".into(), "read:relationship".into()],
        security_level: 0,
        security_labels: vec![],
        clearances: vec![Clearance {
            policy_id: "default".into(),
            max_level,
            labels: HashSet::new(),
            handling_allow: HashSet::new(),
        }],
        subject_allowlist: None,
        purpose: vec![],
        bypass_abac: false,
    }
}

/// A child-class reader: household level only.
fn child() -> AuthPrincipal {
    principal("homecore-child", 0)
}

fn owner() -> AuthPrincipal {
    principal("homecore-owner", 5)
}

fn base(table: TableName, level: i32) -> BaseFields {
    let mut base = BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into());
    base.security.level = level;
    base.subjects_state = SubjectsState::Complete;
    base
}

struct Slots {
    state: Arc<TruthSlotsState>,
    entity: RecordId,
    slot: RecordId,
    public_claim: String,
    secret_claim: String,
}

async fn attribute(storage: &StorageClient, entity: &RecordId, value: &str, level: i32) -> String {
    AttributeRepository::new(storage.clone())
        .create(Attribute {
            base: base(TableName::Attribute, level),
            subject: Link::new(entity.clone()),
            attr_type: "has_contact".into(),
            value: Literal::String(value.into()),
            status: ClaimStatus::Approved,
            confidence: 0.9,
            validity_window: None,
            evidence: vec![],
            temporal_audit: None,
        })
        .await
        .unwrap()
        .base
        .id
        .to_string()
}

fn current(claim_id: &str) -> CurrentValue {
    CurrentValue {
        claim_id: claim_id.into(),
        confidence: 0.9,
        status: ClaimStatus::Approved,
        evidence: vec![],
    }
}

/// One household-level slot holding a household claim and an owner-level
/// claim, with a rationale and an open conflict group naming both.
async fn fixture() -> Slots {
    let storage = StorageClient::new_embedded().await.unwrap();
    let state = Arc::new(TruthSlotsState::new(
        storage.clone(),
        Arc::new(crate::authz::AuthzService::new()),
    ));
    let entity = EntityRepository::new(storage.clone())
        .create(Entity::new(
            base(TableName::Entity, 0),
            EntityType::new("person"),
            "Household person".into(),
        ))
        .await
        .unwrap()
        .base
        .id;
    let public_claim = attribute(&storage, &entity, "public-value", 0).await;
    let secret_claim = attribute(&storage, &entity, "secret-value", 5).await;
    let slot_key = format!("{entity}::has_contact");
    let slot = state
        .truth_slot_repo
        .create(TruthSlot {
            base: base(TableName::TruthSlot, 0),
            slot_key: slot_key.clone(),
            slot_type: "attribute".into(),
            subject_entity: entity.to_string(),
            predicate_id: "has_contact".into(),
            current_values: vec![current(&public_claim), current(&secret_claim)],
            conflict_group: None,
            confidence: 0.9,
            rationale: Some("both hold; secret-value is the newer one".into()),
            semantics_version: 1,
            alias_version: 1,
            stale: false,
            stale_reason: None,
            computed_at: chrono::Utc::now(),
            security_hash: "level-0".into(),
        })
        .await
        .unwrap()
        .base
        .id;
    state
        .conflict_group_repo
        .create(ConflictGroup {
            base: base(TableName::ConflictGroup, 0),
            slot_key,
            slot_type: "attribute".into(),
            claim_ids: vec![public_claim.clone(), secret_claim.clone()],
            resolved: false,
            resolution_rationale: Some("secret-value was confirmed".into()),
            detected_at: chrono::Utc::now(),
            resolved_at: None,
            adjudicated_claim_set_hash: None,
            adjudicated_at: None,
        })
        .await
        .unwrap();
    Slots {
        state,
        entity,
        slot,
        public_claim,
        secret_claim,
    }
}

async fn list(slots: &Slots, principal: AuthPrincipal) -> TruthSlotListResponse {
    list_truth_slots(
        State(slots.state.clone()),
        axum::Extension(principal),
        Query(TruthSlotQuery {
            subject_entity_id: Some(slots.entity.to_string()),
            predicate_id: None,
            stale_only: None,
            limit: 50,
            cursor: None,
        }),
    )
    .await
    .map(|Json(response)| response)
    .map_err(|(status, _)| status)
    .expect("list truth slots")
}

async fn history(slots: &Slots, principal: AuthPrincipal) -> TruthSlotHistoryResponse {
    Box::pin(get_truth_slot_history(
        State(slots.state.clone()),
        axum::Extension(principal),
        Path(slots.slot.to_string()),
    ))
    .await
    .map(|Json(response)| response)
    .map_err(|(status, _)| status)
    .expect("truth slot history")
}

fn claim_ids(slot: &TruthSlot) -> Vec<String> {
    slot.current_values
        .iter()
        .map(|value| value.claim_id.clone())
        .collect()
}

fn assert_no_secret(slots: &Slots, json: &str) {
    assert!(!json.contains(&slots.secret_claim), "{json}");
    assert!(!json.contains("secret-value"), "{json}");
}

#[tokio::test]
async fn a_listed_slot_omits_the_claims_the_reader_may_not_see() {
    let slots = fixture().await;
    let response = list(&slots, child()).await;
    assert_eq!(response.results.len(), 1, "the slot itself stays readable");
    assert_eq!(
        claim_ids(&response.results[0]),
        vec![slots.public_claim.clone()]
    );
    assert_no_secret(&slots, &serde_json::to_string(&response).unwrap());
}

#[tokio::test]
async fn slot_history_omits_the_claims_the_reader_may_not_see() {
    let slots = fixture().await;
    let response = history(&slots, child()).await;
    assert_eq!(claim_ids(&response.slot), vec![slots.public_claim.clone()]);
    let group = response.conflict_group.as_ref().expect("readable group");
    assert_eq!(group.claim_ids, vec![slots.public_claim.clone()]);
    assert_no_secret(&slots, &serde_json::to_string(&response).unwrap());
}

#[tokio::test]
async fn an_owner_still_reads_every_claim_and_rationale() {
    let slots = fixture().await;
    let both = vec![slots.public_claim.clone(), slots.secret_claim.clone()];
    let listed = list(&slots, owner()).await;
    assert_eq!(listed.results.len(), 1);
    assert_eq!(claim_ids(&listed.results[0]), both);
    assert!(listed.results[0].rationale.is_some());
    let response = history(&slots, owner()).await;
    assert_eq!(claim_ids(&response.slot), both);
    assert!(response.slot.rationale.is_some());
    let group = response.conflict_group.expect("owner reads the group");
    assert_eq!(group.claim_ids, both);
    assert!(group.resolution_rationale.is_some());
}
