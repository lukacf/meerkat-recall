//! `GET /api/v1/spaces/{space}/entities/{id}/facts` reads like the v1 routes:
//! the caller needs `read:entity`, the entity must be current for it, and a
//! truth slot or claim it may not read contributes nothing (R-D01).
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::significant_drop_tightening
)]

use super::*;
use elephant_policy::Clearance;
use elephant_types::records::attribute::{Attribute, Literal};
use elephant_types::records::entity::EntityType;
use elephant_types::records::rel::ClaimStatus;
use std::collections::HashSet;

const SPACE: &str = "household";

fn principal(subject: &str, scopes: &[&str], max_level: i32) -> AuthPrincipal {
    AuthPrincipal {
        subject: subject.into(),
        space_id: Some(SPACE.into()),
        spaces: None,
        scopes: scopes.iter().map(|scope| (*scope).to_owned()).collect(),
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

/// A child-class reader: graph read scopes, household level only.
fn child() -> AuthPrincipal {
    principal(
        "homecore-child",
        &[
            "read:doc:metadata",
            "read:doc:raw",
            "read:entity",
            "read:relationship",
            "read:assertion",
            "read:event",
            "read:predicate",
            "read:status",
        ],
        0,
    )
}

/// The ingest worker: source and document scopes only, no graph read scope.
fn worker() -> AuthPrincipal {
    principal(
        "homecore-recall",
        &[
            "read:source",
            "write:source",
            "read:doc:raw",
            "read:doc:metadata",
            "write:doc",
            "read:status",
        ],
        7,
    )
}

fn owner() -> AuthPrincipal {
    principal(
        "homecore-owner",
        &["read:entity", "read:relationship", "read:assertion"],
        5,
    )
}

fn base(table: TableName, level: i32) -> BaseFields {
    let mut base = BaseFields::new(RecordId::new_v4(table), SPACE.into(), "test".into());
    base.security.level = level;
    base.subjects_state = SubjectsState::Complete;
    base
}

struct Facts {
    state: Arc<SpaceApiState>,
    entity: RecordId,
}

pub(in crate::routes) async fn attribute_slot(
    space: &str,
    state: &SpaceApiState,
    entity: &RecordId,
    predicate: &str,
    value: &str,
    claim_level: i32,
    slot_level: i32,
) {
    let base = |table, level| {
        let mut row = base(table, level);
        row.space_id = space.to_owned();
        row
    };
    let attribute = state
        .attribute_repo
        .create(Attribute {
            base: base(TableName::Attribute, claim_level),
            subject: Link::new(entity.clone()),
            attr_type: predicate.into(),
            value: Literal::String(value.into()),
            status: ClaimStatus::Approved,
            confidence: 0.9,
            validity_window: None,
            evidence: vec![],
            temporal_audit: None,
        })
        .await
        .unwrap();
    state
        .truth_slot_repo
        .create(TruthSlot {
            base: base(TableName::TruthSlot, slot_level),
            slot_key: format!("{entity}::{predicate}"),
            slot_type: "attribute".into(),
            subject_entity: entity.to_string(),
            predicate_id: predicate.into(),
            current_values: vec![CurrentValue {
                claim_id: attribute.base.id.to_string(),
                confidence: 0.9,
                status: ClaimStatus::Approved,
                evidence: vec![],
            }],
            conflict_group: None,
            confidence: 0.9,
            rationale: Some(format!("rationale quoting {value}")),
            semantics_version: 1,
            alias_version: 1,
            stale: false,
            stale_reason: None,
            computed_at: chrono::Utc::now(),
            security_hash: format!("level-{slot_level}"),
        })
        .await
        .unwrap();
}

/// One household-level person with three attribute facts: a household one,
/// an owner-level one in an owner-level slot, and an owner-level claim held
/// in a household-level slot.
async fn fixture() -> Facts {
    let storage = StorageClient::new_embedded().await.unwrap();
    let state = Arc::new(SpaceApiState::new(
        storage,
        Arc::new(crate::authz::AuthzService::new()),
    ));
    let entity = state
        .entity_repo
        .create(Entity::new(
            base(TableName::Entity, 0),
            EntityType::new("person"),
            "Household person".into(),
        ))
        .await
        .unwrap();
    let id = entity.base.id.clone();
    attribute_slot(SPACE, &state, &id, "has_school", "public-value", 0, 0).await;
    attribute_slot(SPACE, &state, &id, "has_diagnosis", "secret-value", 5, 5).await;
    attribute_slot(
        SPACE,
        &state,
        &id,
        "has_account",
        "hidden-claim-value",
        5,
        0,
    )
    .await;
    Facts { state, entity: id }
}

async fn read(
    facts: &Facts,
    principal: AuthPrincipal,
) -> Result<Vec<serde_json::Value>, StatusCode> {
    get_entity_facts(
        State(facts.state.clone()),
        axum::Extension(principal),
        Path((SPACE.to_owned(), facts.entity.to_string())),
    )
    .await
    .map(|Json(response)| {
        response
            .facts
            .iter()
            .map(|fact| serde_json::to_value(fact).unwrap())
            .collect()
    })
    .map_err(|(status, _)| status)
}

fn values(facts: &[serde_json::Value]) -> Vec<String> {
    let mut values: Vec<String> = facts
        .iter()
        .map(|fact| fact["value"]["value"].to_string())
        .collect();
    values.sort();
    values
}

#[tokio::test]
async fn a_child_class_reader_sees_only_the_facts_its_clearance_allows() {
    let facts = fixture().await;
    let visible = read(&facts, child())
        .await
        .expect("household entity is readable");
    let shown = values(&visible);
    assert_eq!(shown, vec!["\"public-value\"".to_owned()], "{visible:?}");
}

#[tokio::test]
async fn a_token_without_read_entity_gets_no_facts() {
    let facts = fixture().await;
    match read(&facts, worker()).await {
        Err(status) => assert!(
            status == StatusCode::NOT_FOUND || status == StatusCode::FORBIDDEN,
            "{status}"
        ),
        Ok(visible) => panic!("worker token read facts: {visible:?}"),
    }
}

#[tokio::test]
async fn an_owner_still_reads_every_fact() {
    let facts = fixture().await;
    let visible = read(&facts, owner()).await.expect("owner reads the entity");
    assert_eq!(
        values(&visible),
        vec![
            "\"hidden-claim-value\"".to_owned(),
            "\"public-value\"".to_owned(),
            "\"secret-value\"".to_owned(),
        ],
        "{visible:?}"
    );
}

#[tokio::test]
async fn facts_of_an_entity_the_reader_may_not_see_are_not_found() {
    let facts = fixture().await;
    let mut hidden = facts
        .state
        .entity_repo
        .get(SPACE, &facts.entity)
        .await
        .unwrap()
        .unwrap();
    hidden.base.security.level = 5;
    facts
        .state
        .entity_repo
        .update(SPACE, &facts.entity, hidden)
        .await
        .unwrap();
    match read(&facts, child()).await {
        Err(status) => assert_eq!(status, StatusCode::NOT_FOUND),
        Ok(visible) => panic!("child read facts of an owner-level entity: {visible:?}"),
    }
}
