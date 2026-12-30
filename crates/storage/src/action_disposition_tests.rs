//! Exact owner closure through the real canonical transaction, without providers.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use crate::read_eligibility::CurrentRead;
use crate::{
    DocRepository, DocRevisionRepository, EntityRepository, EventRepository, SpaceConfigRepository,
};
use elephant_types::records::base::Security;
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::entity::EntityType;
use elephant_types::records::{BaseFields, Doc, DocRevision, Entity, Event, SpaceConfig};
use elephant_types::Link;
use sha2::{Digest, Sha256};
const SPACE: &str = "action-test";

#[allow(
    clippy::too_many_lines,
    reason = "Keep the complete ordered fixture and its failure/recovery assertions together."
)]
async fn fixture(
    embedded: bool,
) -> (
    StorageClient,
    elephant_types::records::Assertion,
    Event,
    CloseActionInput,
) {
    let storage = space_storage(embedded).await;
    let subject = Entity::new(
        base(TableName::Entity),
        EntityType::new("person"),
        "Owner".into(),
    );
    EntityRepository::new(storage.clone())
        .create(subject.clone())
        .await
        .unwrap();
    let doc = Doc {
        base: base(TableName::Doc),
        title: "Original owner statement".into(),
        text: "I am closing this action; no further follow-up.".into(),
        sidecar_text: None,
        source: None,
        media_attachments: vec![],
        rendition_key: "owner".into(),
        metadata: serde_json::json!({"recorded_by":"identity:not-authority"}),
    };
    DocRepository::new(storage.clone())
        .create(doc.clone())
        .await
        .unwrap();
    let rev = DocRevision {
        base: base(TableName::DocRevision),
        doc: Link::new(doc.base.id.clone()),
        text: doc.text.clone(),
        text_hash: format!("{:x}", Sha256::digest(doc.text.as_bytes())),
        renderer: RendererMetadata {
            name: "original".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    DocRevisionRepository::new(storage.clone())
        .create(rev.clone())
        .await
        .unwrap();
    let span = EvidenceSpan {
        revision: Link::new(rev.base.id.clone()),
        node: None,
        start: 0,
        end: u32::try_from(doc.text.len()).unwrap(),
        quote_hash: rev.text_hash.clone(),
    };
    let mut raw = serde_json::to_value(base(TableName::Assertion)).unwrap();
    raw.as_object_mut().unwrap().extend(serde_json::json!({"subject_text":"Owner","predicate_raw":"requires_action","object_text":"Original provider request","subject_entity":subject.base.id,"evidence":span,"asserted_at":Utc::now(),"observed_at":Utc::now(),"assertion_key":"original-request"}).as_object().unwrap().clone());
    let action: elephant_types::records::Assertion = serde_json::from_value(raw).unwrap();
    AssertionRepository::new(storage.clone())
        .create(action.clone())
        .await
        .unwrap();
    let event = Event::new(
        base(TableName::Event),
        "Original request timeline",
        vec![Link::new(action.base.id.clone())],
        vec![],
    )
    .unwrap();
    EventRepository::new(storage.clone())
        .create(event.clone())
        .await
        .unwrap();
    let input = CloseActionInput {
        action_id: action.base.id.clone(),
        subject_entity: subject.base.id,
        owner_statement: span,
        reason: "Closed by explicit owner disposition".into(),
        effective_at: Utc::now(),
    };
    (storage, action, event, input)
}
async fn space_storage(embedded: bool) -> StorageClient {
    let storage = if embedded {
        StorageClient::new_embedded().await.unwrap()
    } else {
        StorageClient::new_memory().await.unwrap()
    };
    if !embedded {
        storage
            .query_checked(concat!(
                include_str!("../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .unwrap();
        crate::reference_fence::install_native_reference_guards(&storage, &[])
            .await
            .unwrap();
    }
    let mut cfg = serde_json::to_value(base(TableName::SpaceConfig)).unwrap();
    cfg.as_object_mut().unwrap().extend(serde_json::json!({"embedding_provider":"fake","embedding_model":"unused","embedding_dims":8}).as_object().unwrap().clone());
    SpaceConfigRepository::new(storage.clone())
        .create(serde_json::from_value::<SpaceConfig>(cfg).unwrap())
        .await
        .unwrap();
    storage
}
fn base(table: TableName) -> BaseFields {
    BaseFields::new(
        RecordId::new_v4(table),
        SPACE.into(),
        "original-author".into(),
    )
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the same owner-action repository through replay, timeline projection and erased-parent refusal; the final assertion still uses it."
)]
async fn owner_closure_is_separate_exact_replay_and_timeline_projection_both_backends() {
    for embedded in [true, false] {
        let (storage, action, event, input) = fixture(embedded).await;
        let repository = ActionDispositionRepository::new(storage.clone());
        let result = Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "authenticated-owner",
            input.clone(),
            &|_| true,
        ))
        .await
        .unwrap();
        assert_eq!(result.actor, "authenticated-owner");
        assert_eq!(result.state, "closed_by_owner");
        let epoch = repository.begin(SPACE).await.unwrap();
        let replay = Box::pin(repository.close(
            SPACE,
            epoch.clone(),
            "authenticated-owner",
            input.clone(),
            &|_| true,
        ))
        .await
        .unwrap();
        assert_eq!(result, replay);
        assert_eq!(repository.begin(SPACE).await.unwrap(), epoch);
        assert_eq!(
            AssertionRepository::new(storage.clone())
                .get(SPACE, &action.base.id)
                .await
                .unwrap(),
            Some(action.clone())
        );
        assert_eq!(
            EventRepository::new(storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap(),
            Some(event.clone())
        );
        let mut projected = ReadEligibility::new(storage.clone())
            .project(event.clone(), &|_| true)
            .await
            .unwrap()
            .unwrap();
        projected
            .project_action_state(&ReadEligibility::new(storage.clone()), &|_| true)
            .await
            .unwrap();
        assert_eq!(projected.confidence.to_bits(), event.confidence.to_bits());
        assert_eq!(projected.status, event.status);
        assert_eq!(
            projected.metadata["recall_action_dispositions"][0]["state"],
            "closed_by_owner"
        );
        assert_eq!(
            projected.metadata["recall_action_dispositions"][0]["action_id"],
            action.base.id.to_string()
        );
        let mut changed = input.clone();
        changed.reason = "Different intent".into();
        assert!(Box::pin(repository.close(
            SPACE,
            epoch.clone(),
            "authenticated-owner",
            changed,
            &|_| true
        ))
        .await
        .is_err());
        assert!(repository
            .current(SPACE, &action.base.id, &|base| base.id
                != input.subject_entity)
            .await
            .unwrap()
            .is_none());
        assert_eq!(repository.begin(SPACE).await.unwrap(), epoch);
        // A foreign or erased parent can never leave a live closure projection.
        DocRevisionRepository::new(storage.clone())
            .delete(SPACE, input.owner_statement.revision.id())
            .await
            .unwrap();
        assert!(repository
            .current(SPACE, &action.base.id, &|_| true)
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the same repository through stale authorization, joined concurrent intents and the final winner readback."
)]
async fn owner_closure_guards_stale_authorization_concurrent_intents_and_exact_target() {
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let repository = ActionDispositionRepository::new(storage.clone());
        let epoch = repository.begin(SPACE).await.unwrap();
        EntityRepository::new(storage.clone())
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "Concurrent edit".into(),
            ))
            .await
            .unwrap();
        assert!(
            Box::pin(repository.close(SPACE, epoch, "owner", input.clone(), &|_| true))
                .await
                .is_err()
        );
        let mut wrong = input.clone();
        wrong.subject_entity = RecordId::new_v4(TableName::Entity);
        assert!(Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "owner",
            wrong,
            &|_| true
        ))
        .await
        .is_err());
        let mut forged = input.clone();
        forged.owner_statement.quote_hash = "0".repeat(64);
        assert!(Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "owner",
            forged,
            &|_| true
        ))
        .await
        .is_err());
        let epoch = repository.begin(SPACE).await.unwrap();
        let mut other = input.clone();
        other.reason = "Another intent".into();
        let (first, second) = tokio::join!(
            repository.close(SPACE, epoch.clone(), "owner", input.clone(), &|_| true),
            repository.close(SPACE, epoch, "owner", other.clone(), &|_| true)
        );
        assert_ne!(first.is_ok(), second.is_ok());
        let winner = first.or(second).unwrap();
        assert_eq!(
            repository
                .current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            Some(winner)
        );
    }
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "Keep the complete ordered fixture and its failure/recovery assertions together."
)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain original document, action and canonical readers through source-head revocation and exact unchanged-row assertions."
)]
async fn owner_closure_exact_other_action_and_source_head_revocation_both_backends() {
    use crate::source_publication::{
        control_thing, control_value, head_key, write_control_tx, HEAD_TABLE,
    };
    use crate::{SourcePublicationRepository, SourceRepository};
    use elephant_types::publication::{SourceHead, SourceVisibility};
    use elephant_types::records::{Source, SourceType};
    for embedded in [true, false] {
        let (storage, action, event, input) = fixture(embedded).await;
        let mut other = action.clone();
        other.base.id = RecordId::new_v4(TableName::Assertion);
        other.assertion_key = "other-action-same-subject".into();
        AssertionRepository::new(storage.clone())
            .create(other.clone())
            .await
            .unwrap();
        let source = SourceRepository::new(storage.clone())
            .create(Source::new(
                base(TableName::Source),
                SourceType::Manual,
                "original-owner-source".into(),
            ))
            .await
            .unwrap();
        let revision = DocRevisionRepository::new(storage.clone())
            .get(SPACE, input.owner_statement.revision.id())
            .await
            .unwrap()
            .unwrap();
        let docs = DocRepository::new(storage.clone());
        let mut doc = docs.get(SPACE, revision.doc.id()).await.unwrap().unwrap();
        doc.source = Some(Link::new(source.base.id.clone()));
        docs.update(SPACE, revision.doc.id(), doc).await.unwrap();
        // This fixture now declares source-backed evidence; its original action
        // must carry the same source edge required by ordinary read eligibility.
        let mut action = action;
        action.base.provenance.sources = vec![source.base.id.clone()];
        let action = AssertionRepository::new(storage.clone())
            .update(SPACE, &action.base.id.clone(), action)
            .await
            .unwrap();
        let repository = ActionDispositionRepository::new(storage.clone());
        Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "owner",
            input.clone(),
            &|_| true,
        ))
        .await
        .unwrap();
        assert!(repository
            .current(SPACE, &other.base.id, &|_| true)
            .await
            .unwrap()
            .is_none());
        let canonical = CanonicalRepository::new(storage.clone());
        let receipt = canonical
            .receipt_read_only(SPACE, &commit_id(SPACE, &action.base.id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.source_ids, vec![source.base.id.clone()]);
        let action_before = AssertionRepository::new(storage.clone())
            .get(SPACE, &action.base.id)
            .await
            .unwrap();
        let doc_before = docs.get(SPACE, revision.doc.id()).await.unwrap();
        // Change only publication authority. Original claim/evidence rows stay
        // byte-identical, so fingerprint-only reads would incorrectly succeed.
        let head = SourceHead {
            space_id: SPACE.into(),
            source_id: source.base.id.clone(),
            generation: "revoked".into(),
            desired_revision: None,
            published_revision: None,
            operation_id: "fixture-retraction".into(),
            lifecycle: SourceVisibility::Retracted,
            updated_at: Utc::now(),
        };
        let key = head_key(SPACE, &source.base.id);
        if let Some(store) = storage.embedded_store() {
            store
                .mutate(|tx| write_control_tx(tx, HEAD_TABLE, &key, SPACE, &source.base.id, &head))
                .await
                .unwrap();
        } else {
            storage.query_bind_checked("UPSERT $id CONTENT $value;",crate::bindings!{"id"=>control_thing(HEAD_TABLE,&key),"value"=>control_value(SPACE,&source.base.id,&head).unwrap()}).await.unwrap();
        }
        assert_eq!(
            AssertionRepository::new(storage.clone())
                .get(SPACE, &action.base.id)
                .await
                .unwrap(),
            action_before
        );
        assert_eq!(
            docs.get(SPACE, revision.doc.id()).await.unwrap(),
            doc_before
        );
        assert!(matches!(
            repository.current(SPACE, &action.base.id, &|_| true).await,
            Ok(None) | Err(_)
        ));
        assert!(SourcePublicationRepository::new(storage.clone())
            .head(SPACE, &source.base.id)
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            EventRepository::new(storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap(),
            Some(event)
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the original canonical and action repositories through receipt tampering and the final refusal."
)]
async fn owner_closure_receipt_plan_rejects_rewritten_reason_even_with_matching_input_hash() {
    use crate::source_publication::{control_thing, control_value, write_control_tx};
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let repository = ActionDispositionRepository::new(storage.clone());
        Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "owner",
            input.clone(),
            &|_| true,
        ))
        .await
        .unwrap();
        let canonical = CanonicalRepository::new(storage.clone());
        let mut receipt = canonical
            .receipt_read_only(SPACE, &commit_id(SPACE, &action.base.id))
            .await
            .unwrap()
            .unwrap();
        let mut result: ActionDisposition =
            serde_json::from_value(receipt.replay_output.clone().unwrap()).unwrap();
        let mut forged = input;
        forged.reason = "Fabricated close reason".into();
        result.reason = forged.reason.clone();
        result.request_fingerprint = request_fingerprint(SPACE, "owner", &forged).unwrap();
        receipt.input_fingerprint = result.request_fingerprint.clone();
        receipt.replay_output = Some(serde_json::to_value(result).unwrap());
        let key = stable_key(&[SPACE, &receipt.commit_id]);
        if let Some(store) = storage.embedded_store() {
            store
                .mutate(|tx| {
                    write_control_tx(
                        tx,
                        "source_commit_receipt",
                        &key,
                        SPACE,
                        &action.base.id,
                        &receipt,
                    )
                })
                .await
                .unwrap();
        } else {
            storage.query_bind_checked("UPSERT $id CONTENT $value;",crate::bindings!{"id"=>control_thing("source_commit_receipt",&key),"value"=>control_value(SPACE,&action.base.id,&receipt).unwrap()}).await.unwrap();
        }
        assert!(repository
            .current(SPACE, &action.base.id, &|_| true)
            .await
            .is_err());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain original action closure and each response reader through metadata preservation and stored-event readback assertions."
)]
async fn owner_closure_response_preserves_legacy_nonobject_event_metadata() {
    for embedded in [true, false] {
        let (storage, _, mut event, input) = fixture(embedded).await;
        let repository = ActionDispositionRepository::new(storage.clone());
        Box::pin(repository.close(
            SPACE,
            repository.begin(SPACE).await.unwrap(),
            "owner",
            input,
            &|_| true,
        ))
        .await
        .unwrap();
        for metadata in [
            serde_json::Value::Null,
            serde_json::json!(["original", 7]),
            serde_json::json!("original scalar"),
        ] {
            event.metadata = metadata.clone();
            event = EventRepository::new(storage.clone())
                .update(SPACE, &event.base.id, event.clone())
                .await
                .unwrap();
            let reader = ReadEligibility::new(storage.clone());
            let mut projected = reader
                .project(event.clone(), &|_| true)
                .await
                .unwrap()
                .unwrap();
            projected
                .project_action_state(&reader, &|_| true)
                .await
                .unwrap();
            reader.verify_current().await.unwrap();
            assert_eq!(projected.metadata["recall_original_metadata"], metadata);
            assert_eq!(
                projected.metadata["recall_action_dispositions"][0]["state"],
                "closed_by_owner"
            );
            assert_eq!(
                EventRepository::new(storage.clone())
                    .get(SPACE, &event.base.id)
                    .await
                    .unwrap(),
                Some(event.clone())
            );
        }
    }
}

const HOUSEHOLD: &str = "household-v1";
const DECLARED: &str = r#"{"from":"default","into":{"policy_id":"household-v1","level":2,"labels":["audience:owner"],"handling":["no_voice"]}}"#;

fn declared() -> LegacyPolicyJoin {
    LegacyPolicyJoin::parse(DECLARED).unwrap()
}
fn baseline() -> Security {
    base(TableName::Assertion).security
}
fn household(level: i32, labels: &[&str], handling: &[&str]) -> Security {
    Security {
        policy_id: HOUSEHOLD.into(),
        level,
        labels: labels.iter().map(ToString::to_string).collect(),
        handling: handling.iter().map(ToString::to_string).collect(),
    }
}
fn secured(table: TableName, security: &Security) -> BaseFields {
    let mut base = base(table);
    base.security = security.clone();
    base
}
/// The envelope a declared closure must carry for an adults statement.
fn owner_only_with_adults() -> Security {
    household(2, &["audience:adults", "audience:owner"], &["no_voice"])
}

async fn document(storage: &StorageClient, security: &Security, text: &str) -> EvidenceSpan {
    let doc = Doc {
        base: secured(TableName::Doc, security),
        title: "Statement".into(),
        text: text.into(),
        sidecar_text: None,
        source: None,
        media_attachments: vec![],
        rendition_key: text.into(),
        metadata: serde_json::json!({}),
    };
    DocRepository::new(storage.clone())
        .create(doc.clone())
        .await
        .unwrap();
    let rev = DocRevision {
        base: secured(TableName::DocRevision, security),
        doc: Link::new(doc.base.id.clone()),
        text: doc.text.clone(),
        text_hash: format!("{:x}", Sha256::digest(doc.text.as_bytes())),
        renderer: RendererMetadata {
            name: "original".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    DocRevisionRepository::new(storage.clone())
        .create(rev.clone())
        .await
        .unwrap();
    EvidenceSpan {
        revision: Link::new(rev.base.id.clone()),
        node: None,
        start: 0,
        end: u32::try_from(doc.text.len()).unwrap(),
        quote_hash: rev.text_hash,
    }
}

/// An action with its own subject and evidence under `action`, closed by a
/// separate owner statement under `statement`: an imported claim meeting a
/// newly published owner decision, or the mirror of that.
async fn envelope_fixture(
    embedded: bool,
    action: &Security,
    statement: &Security,
) -> (StorageClient, CloseActionInput) {
    let storage = space_storage(embedded).await;
    let subject = Entity::new(
        secured(TableName::Entity, action),
        EntityType::new("person"),
        "Owner".into(),
    );
    EntityRepository::new(storage.clone())
        .create(subject.clone())
        .await
        .unwrap();
    let evidence = document(&storage, action, "Original provider request.").await;
    let owner_statement = document(&storage, statement, "Owner decision: close this.").await;
    let mut raw = serde_json::to_value(secured(TableName::Assertion, action)).unwrap();
    raw.as_object_mut().unwrap().extend(serde_json::json!({"subject_text":"Owner","predicate_raw":"requires_action","object_text":"Original provider request","subject_entity":subject.base.id,"evidence":evidence,"asserted_at":Utc::now(),"observed_at":Utc::now(),"assertion_key":"imported-request"}).as_object().unwrap().clone());
    let target: elephant_types::records::Assertion = serde_json::from_value(raw).unwrap();
    AssertionRepository::new(storage.clone())
        .create(target.clone())
        .await
        .unwrap();
    let input = CloseActionInput {
        action_id: target.base.id,
        subject_entity: subject.base.id,
        owner_statement,
        reason: "Closed by explicit owner disposition".into(),
        effective_at: Utc::now(),
    };
    (storage, input)
}

async fn close_with(
    storage: &StorageClient,
    join: Option<LegacyPolicyJoin>,
    input: &CloseActionInput,
) -> StorageResult<ActionDisposition> {
    let repository =
        ActionDispositionRepository::new(storage.clone()).with_legacy_policy_join(join);
    let epoch = repository.begin(SPACE).await.unwrap();
    Box::pin(repository.close(SPACE, epoch, "owner", input.clone(), &|_| true)).await
}

async fn audit_security(storage: &StorageClient, result: &ActionDisposition) -> Security {
    let mut security = AuditLogRepository::new(storage.clone())
        .get(SPACE, &result.audit_id)
        .await
        .unwrap()
        .unwrap()
        .base
        .security;
    security.labels.sort();
    security.handling.sort();
    security
}

async fn audit_count(storage: &StorageClient) -> usize {
    AuditLogRepository::new(storage.clone())
        .list(SPACE, 100, None)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the repository through every closure readback on both backends."
)]
async fn declared_join_closes_imported_baseline_action_with_new_statement_both_backends() {
    for embedded in [true, false] {
        let statement = household(1, &["audience:adults"], &[]);
        let (storage, input) = envelope_fixture(embedded, &baseline(), &statement).await;
        let result = close_with(&storage, Some(declared()), &input)
            .await
            .unwrap();
        assert_eq!(result.state, "closed_by_owner");
        assert_eq!(
            audit_security(&storage, &result).await,
            owner_only_with_adults()
        );
        let repository = ActionDispositionRepository::new(storage.clone());
        let epoch = repository.begin(SPACE).await.unwrap();
        assert_eq!(
            close_with(&storage, Some(declared()), &input)
                .await
                .unwrap(),
            result
        );
        assert_eq!(repository.begin(SPACE).await.unwrap(), epoch);
        assert_eq!(
            repository
                .current(SPACE, &input.action_id, &|_| true)
                .await
                .unwrap(),
            Some(result)
        );
        assert_eq!(audit_count(&storage).await, 1);
    }
}

#[tokio::test]
async fn undeclared_join_keeps_the_exact_cross_domain_refusal_both_backends() {
    for embedded in [true, false] {
        let statement = household(1, &["audience:adults"], &[]);
        for (action, statement) in [(baseline(), statement.clone()), (statement, baseline())] {
            let (storage, input) = envelope_fixture(embedded, &action, &statement).await;
            let error = close_with(&storage, None, &input).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("derived records require one selected space and policy domain"),
                "{error}"
            );
            assert_eq!(audit_count(&storage).await, 0);
            assert!(ActionDispositionRepository::new(storage.clone())
                .current(SPACE, &input.action_id, &|_| true)
                .await
                .unwrap()
                .is_none());
        }
    }
}

#[tokio::test]
async fn declared_join_refuses_any_restricted_default_row_both_backends() {
    let mut leveled = baseline();
    leveled.level = 1;
    let mut labelled = baseline();
    labelled.labels = vec!["topic:legacy".into()];
    let mut handled = baseline();
    handled.handling = vec!["no_voice".into()];
    for embedded in [true, false] {
        for restricted in [&leveled, &labelled, &handled] {
            let statement = household(1, &["audience:adults"], &[]);
            for (action, statement) in [(restricted, &statement), (&statement, restricted)] {
                let (storage, input) = envelope_fixture(embedded, action, statement).await;
                assert!(close_with(&storage, Some(declared()), &input)
                    .await
                    .is_err());
                assert_eq!(audit_count(&storage).await, 0);
            }
        }
    }
}

#[tokio::test]
async fn declared_join_closes_the_mirror_order_both_backends() {
    for embedded in [true, false] {
        let action = household(1, &["audience:adults"], &[]);
        let (storage, input) = envelope_fixture(embedded, &action, &baseline()).await;
        let result = close_with(&storage, Some(declared()), &input)
            .await
            .unwrap();
        assert_eq!(
            audit_security(&storage, &result).await,
            owner_only_with_adults()
        );
        assert!(ActionDispositionRepository::new(storage.clone())
            .current(SPACE, &input.action_id, &|_| true)
            .await
            .unwrap()
            .is_some());
    }
}

fn clearance(
    policy: &str,
    max_level: i32,
    labels: &[&str],
    handling: &[&str],
) -> elephant_policy::Clearance {
    elephant_policy::Clearance {
        policy_id: policy.into(),
        max_level,
        labels: labels.iter().map(ToString::to_string).collect(),
        handling_allow: handling.iter().map(ToString::to_string).collect(),
    }
}
/// The real ABAC rules for one HomeCore-shaped class.
fn reader(
    clearances: Vec<elephant_policy::Clearance>,
) -> impl Fn(&BaseFields) -> bool + Send + Sync {
    let principal = elephant_policy::Principal {
        space_id: SPACE.into(),
        scopes: std::iter::once("read".to_owned()).collect(),
        clearances,
        subject_allowlist: None,
        purpose: std::collections::HashSet::new(),
    };
    move |base| {
        let record = elephant_policy::RecordAttributes {
            space_id: base.space_id.clone(),
            security: base.security.clone(),
            subjects: vec![],
            subjects_state: base.subjects_state,
        };
        matches!(
            elephant_policy::AbacEngine::new().evaluate(&principal, &record, "read"),
            elephant_policy::AccessDecision::Allow
        )
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the repository through every closure readback on both backends."
)]
async fn declared_join_audit_reads_only_for_a_class_cleared_for_every_input_both_backends() {
    let all = ["audience:household", "audience:adults", "audience:owner"];
    let owner = reader(vec![
        clearance(HOUSEHOLD, 2, &all, &["no_voice"]),
        clearance("default", 0, &[], &[]),
    ]);
    let adults = reader(vec![
        clearance(HOUSEHOLD, 1, &all[..2], &["no_voice"]),
        clearance("default", 0, &[], &[]),
    ]);
    let owner_without_legacy = reader(vec![clearance(HOUSEHOLD, 2, &all, &["no_voice"])]);
    let child = reader(vec![clearance(HOUSEHOLD, 0, &all[..1], &[])]);
    for embedded in [true, false] {
        let statement = household(1, &["audience:adults"], &[]);
        let (storage, input) = envelope_fixture(embedded, &baseline(), &statement).await;
        let result = close_with(&storage, Some(declared()), &input)
            .await
            .unwrap();
        let repository = ActionDispositionRepository::new(storage.clone());
        assert_eq!(
            repository
                .current(SPACE, &input.action_id, &owner)
                .await
                .unwrap(),
            Some(result)
        );
        // Adults read every input, yet the closure is owner-only; a class
        // without the legacy clearance never sees it through the action.
        for denied in [
            &adults as &(dyn Fn(&BaseFields) -> bool + Send + Sync),
            &owner_without_legacy,
            &child,
        ] {
            assert!(repository
                .current(SPACE, &input.action_id, denied)
                .await
                .unwrap()
                .is_none());
        }
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Retain the repository through every closure readback on both backends."
)]
async fn closed_disposition_stays_current_when_the_declaration_changes_both_backends() {
    let mut stricter = declared();
    stricter.into.level = 3;
    for embedded in [true, false] {
        let statement = household(1, &["audience:adults"], &[]);
        let (storage, input) = envelope_fixture(embedded, &baseline(), &statement).await;
        let result = close_with(&storage, Some(declared()), &input)
            .await
            .unwrap();
        for join in [None, Some(stricter.clone())] {
            let repository = ActionDispositionRepository::new(storage.clone())
                .with_legacy_policy_join(join.clone());
            assert_eq!(
                repository
                    .current(SPACE, &input.action_id, &|_| true)
                    .await
                    .unwrap(),
                Some(result.clone())
            );
            assert_eq!(close_with(&storage, join, &input).await.unwrap(), result);
        }
        assert_eq!(
            audit_security(&storage, &result).await,
            owner_only_with_adults()
        );
        assert_eq!(audit_count(&storage).await, 1);
    }
}

#[tokio::test]
async fn declared_join_refuses_other_policies_both_backends() {
    let mut other_into = declared();
    other_into.into.policy_id = "household-v2".into();
    let mut other_from = declared();
    other_from.from = "legacy".into();
    for embedded in [true, false] {
        let statement = household(1, &["audience:adults"], &[]);
        for join in [&other_into, &other_from] {
            let (storage, input) = envelope_fixture(embedded, &baseline(), &statement).await;
            assert!(close_with(&storage, Some(join.clone()), &input)
                .await
                .is_err());
            assert_eq!(audit_count(&storage).await, 0);
        }
    }
}

#[test]
fn legacy_join_declaration_parses_strictly() {
    let join = declared();
    assert_eq!(join.from, "default");
    assert_eq!(join.into, household(2, &["audience:owner"], &["no_voice"]));
    for invalid in [
        "",
        "not json",
        r#"{"from":"default"}"#,
        r#"{"from":"default","into":{"policy_id":"household-v1","level":2,"labels":[],"handling":[]},"extra":1}"#,
        r#"{"from":"","into":{"policy_id":"household-v1","level":2,"labels":[],"handling":[]}}"#,
        r#"{"from":" ","into":{"policy_id":"household-v1","level":2,"labels":[],"handling":[]}}"#,
        r#"{"from":"default","into":{"policy_id":"","level":2,"labels":[],"handling":[]}}"#,
        r#"{"from":"default","into":{"policy_id":"default","level":2,"labels":[],"handling":[]}}"#,
        r#"{"from":"default","into":{"policy_id":"household-v1","level":-1,"labels":[],"handling":[]}}"#,
    ] {
        assert!(LegacyPolicyJoin::parse(invalid).is_err(), "{invalid}");
    }
    assert!(LegacyPolicyJoin::parse(
        r#"{"from":"default","into":{"policy_id":"household-v1","level":0,"labels":[],"handling":[]}}"#
    )
    .is_ok());
}

/// An operator typo inside the declared envelope must fail the parse, never
/// drop a restriction: unknown nested fields are refused and every envelope
/// field is required. A stored record's security still decodes leniently.
#[test]
fn legacy_join_declaration_refuses_unknown_or_missing_envelope_fields() {
    for (invalid, expected) in [
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","level":2,"lables":["audience:owner"],"handling":["no_voice"]}}"#,
            "unknown field `lables`",
        ),
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","level":2,"labels":["audience:owner"],"handlng":["no_voice"],"handling":[]}}"#,
            "unknown field `handlng`",
        ),
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","level":2,"labels":["audience:owner"],"handling":["no_voice"],"note":"x"}}"#,
            "unknown field `note`",
        ),
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","level":2,"handling":["no_voice"]}}"#,
            "missing field `labels`",
        ),
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","level":2,"labels":["audience:owner"]}}"#,
            "missing field `handling`",
        ),
        (
            r#"{"from":"default","into":{"policy_id":"domain-b","labels":[],"handling":[]}}"#,
            "missing field `level`",
        ),
    ] {
        let error = LegacyPolicyJoin::parse(invalid).unwrap_err();
        assert!(error.contains(expected), "{invalid}: {error}");
        assert!(error.contains(LegacyPolicyJoin::ENV), "{error}");
    }
    // The same envelope, complete, parses to exactly what it states.
    let join = declared();
    assert_eq!(join.into.labels, ["audience:owner"]);
    assert_eq!(join.into.handling, ["no_voice"]);
    // Record decoding is not narrowed: a stored security without labels or
    // handling, or with a field this build does not know, still reads.
    let stored: Security =
        serde_json::from_str(r#"{"policy_id":"default","level":0,"future_field":1}"#).unwrap();
    assert_eq!(
        stored,
        Security {
            policy_id: "default".into(),
            level: 0,
            labels: Vec::new(),
            handling: Vec::new(),
        }
    );
}

#[test]
fn closure_join_lifts_only_security_in_either_order() {
    use elephant_types::records::base::SubjectsState;
    let mut legacy = base(TableName::Assertion);
    legacy.subjects = vec![Link::new(RecordId::new_v4(TableName::Entity))];
    legacy.subjects_state = SubjectsState::Complete;
    legacy.provenance.sources = vec![RecordId::new_v4(TableName::Source)];
    let mut current = secured(TableName::Doc, &household(1, &["audience:adults"], &[]));
    current.subjects = vec![Link::new(RecordId::new_v4(TableName::Entity))];
    current.subjects_state = SubjectsState::Complete;
    current.provenance.sources = vec![RecordId::new_v4(TableName::Source)];
    let join = declared();
    for (first, second) in [(&legacy, &current), (&current, &legacy)] {
        let mut output = first.clone();
        inherit_closure_envelope(&mut output, second, Some(&join)).unwrap();
        output.security.labels.sort();
        assert_eq!(output.security, owner_only_with_adults());
        assert_eq!(output.subjects_state, SubjectsState::Complete);
        for expected in [&legacy, &current] {
            assert!(output.subjects.contains(&expected.subjects[0]));
            assert!(output
                .provenance
                .sources
                .contains(&expected.provenance.sources[0]));
        }
        let mut refused = first.clone();
        assert!(inherit_closure_envelope(&mut refused, second, None).is_err());
        let mut foreign = second.clone();
        foreign.space_id = "foreign".into();
        let mut refused = first.clone();
        assert!(inherit_closure_envelope(&mut refused, &foreign, Some(&join)).is_err());
    }
    // Same-domain joins are untouched: two baselines stay the baseline.
    let mut output = legacy;
    inherit_closure_envelope(&mut output, &base(TableName::Entity), Some(&join)).unwrap();
    assert_eq!(output.security, baseline());
}

/// An owner close that pauses after its plan and runs `write` there, at most
/// `times` times.
fn pausing(
    storage: &StorageClient,
    times: usize,
    write: impl Fn(StorageClient) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync
        + 'static,
) -> (
    ActionDispositionRepository,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let paused = std::sync::Arc::new(AtomicUsize::new(0));
    let count = paused.clone();
    let client = storage.clone();
    let write = std::sync::Arc::new(write);
    let repository =
        ActionDispositionRepository::new(storage.clone()).with_before_commit(move || {
            let run = count.fetch_add(1, Ordering::SeqCst) < times;
            let write = write.clone();
            let client = client.clone();
            async move {
                if run {
                    write(client).await;
                }
            }
        });
    (repository, paused)
}

fn unrelated_write(
    storage: StorageClient,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        EntityRepository::new(storage)
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "Unrelated household write".into(),
            ))
            .await
            .unwrap();
    })
}

fn conflict_code(error: &crate::StorageError) -> Option<&str> {
    match error {
        crate::StorageError::Conflict(code) => Some(code),
        _ => None,
    }
}

#[tokio::test]
async fn an_unrelated_commit_during_the_close_does_not_fail_it_both_backends() {
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let (repository, paused) = pausing(&storage, 1, unrelated_write);
        let epoch = repository.begin(SPACE).await.unwrap();
        let closed = Box::pin(repository.close_replanning(
            SPACE,
            epoch,
            "owner",
            input,
            &|_| true,
            &ReplanAuthority::Token,
        ))
        .await
        .expect("an unrelated commit must not fail the close");
        assert_eq!(paused.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            repository
                .current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            Some(closed)
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Hold one entity repository across the read and the edit."
)]
async fn a_changed_dependency_during_the_close_still_fails_it_both_backends() {
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let subject = input.subject_entity.clone();
        let (repository, _) = pausing(&storage, 1, move |storage| {
            let subject = subject.clone();
            Box::pin(async move {
                let entities = EntityRepository::new(storage);
                let mut edited = entities.get(SPACE, &subject).await.unwrap().unwrap();
                edited.display_name = "Renamed owner".into();
                entities.update(SPACE, &subject, edited).await.unwrap();
            })
        });
        let epoch = repository.begin(SPACE).await.unwrap();
        let error = Box::pin(repository.close_replanning(
            SPACE,
            epoch,
            "owner",
            input,
            &|_| true,
            &ReplanAuthority::Token,
        ))
        .await
        .expect_err("a changed dependency must fail the close");
        assert_eq!(
            conflict_code(&error),
            Some("canonical_dependency_changed"),
            "{error}"
        );
        assert_eq!(
            repository
                .current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn re_planning_is_bounded_both_backends() {
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let (repository, paused) = pausing(&storage, usize::MAX, unrelated_write);
        let epoch = repository.begin(SPACE).await.unwrap();
        let error = Box::pin(repository.close_replanning(
            SPACE,
            epoch,
            "owner",
            input,
            &|_| true,
            &ReplanAuthority::Token,
        ))
        .await
        .expect_err("a space that never settles fails the close");
        assert_eq!(
            conflict_code(&error),
            Some("canonical_inputs_changed"),
            "{error}"
        );
        assert_eq!(paused.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert_eq!(
            repository
                .current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Hold the grant repository through the grant's creation."
)]
async fn a_grant_change_during_the_close_fails_it_both_backends() {
    use crate::space_grant_repository::SpaceGrantRepository;
    use elephant_types::space_grant::SpaceGrant;
    for embedded in [true, false] {
        let (storage, action, _, input) = fixture(embedded).await;
        let grants = SpaceGrantRepository::new(storage.clone());
        let grant = grants
            .replace(
                SpaceGrant {
                    space_id: SPACE.into(),
                    subject: "owner".into(),
                    generation: String::new(),
                    active: true,
                    scopes: ["manage:action".to_owned()].into(),
                    updated_by: "operator".into(),
                    updated_at: Utc::now(),
                },
                None,
            )
            .await
            .unwrap();
        let held = grant.clone();
        let (repository, _) = pausing(&storage, 1, move |storage| {
            let mut revoked = held.clone();
            Box::pin(async move {
                let generation = revoked.generation.clone();
                revoked.active = false;
                SpaceGrantRepository::new(storage.clone())
                    .replace(revoked, Some(&generation))
                    .await
                    .unwrap();
                // Not every backend moves the space epoch on a grant write.
                unrelated_write(storage).await;
            })
        });
        let epoch = repository.begin(SPACE).await.unwrap();
        let error = Box::pin(repository.close_replanning(
            SPACE,
            epoch,
            "owner",
            input,
            &|_| true,
            &ReplanAuthority::Grant {
                subject: "owner".into(),
                generation: grant.generation,
            },
        ))
        .await
        .expect_err("a revoked grant must fail the close");
        assert_eq!(
            conflict_code(&error),
            Some("canonical_inputs_changed"),
            "{error}"
        );
        assert_eq!(
            repository
                .current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn never_keeps_the_moved_epoch_refusal_both_backends() {
    for embedded in [true, false] {
        let (storage, _, _, input) = fixture(embedded).await;
        let (repository, paused) = pausing(&storage, 1, unrelated_write);
        let epoch = repository.begin(SPACE).await.unwrap();
        let error = Box::pin(repository.close_replanning(
            SPACE,
            epoch,
            "owner",
            input,
            &|_| true,
            &ReplanAuthority::Never,
        ))
        .await
        .expect_err("no re-plan without a declared authority");
        assert_eq!(
            conflict_code(&error),
            Some("canonical_inputs_changed"),
            "{error}"
        );
        assert_eq!(paused.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

#[tokio::test]
#[allow(
    clippy::significant_drop_tightening,
    reason = "Retain the same fixture and source-owned repository across all verified replays."
)]
async fn person_withdraws_only_their_own_word_and_old_retries_preserve_history() {
    for embedded in [true, false] {
        let (storage, action, _event, input) = fixture(embedded).await;
        let repo = ActionDispositionRepository::new(storage.clone());
        let original = repo
            .close(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "owner",
                input.clone(),
                &|_| true,
            )
            .await
            .unwrap();
        let mut withdrawal = input.clone();
        withdrawal.reason = "I don't know if the form was returned.".into();
        withdrawal.owner_statement = document(&storage, &baseline(), &withdrawal.reason).await;
        assert!(repo
            .change(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "someone-else",
                withdrawal.clone(),
                true,
                &original.request_fingerprint,
                &|_| true
            )
            .await
            .is_err());
        let undone = repo
            .change(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "owner",
                withdrawal.clone(),
                true,
                &original.request_fingerprint,
                &|_| true,
            )
            .await
            .unwrap();
        assert_eq!(undone.state, "withdrawn_by_owner");
        assert!(repo
            .current(SPACE, &action.base.id, &|_| true)
            .await
            .unwrap()
            .is_none());
        let retry = repo
            .close(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "owner",
                input.clone(),
                &|_| true,
            )
            .await
            .unwrap();
        assert_eq!(retry, original);
        assert_eq!(
            repo.latest_word(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            Some(undone.clone())
        );
        let closed = repo
            .change(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "owner",
                input,
                false,
                &undone.request_fingerprint,
                &|_| true,
            )
            .await
            .unwrap();
        let late = repo
            .change(
                SPACE,
                repo.begin(SPACE).await.unwrap(),
                "owner",
                withdrawal,
                true,
                &original.request_fingerprint,
                &|_| true,
            )
            .await
            .unwrap();
        assert_eq!(late, undone);
        assert_eq!(
            repo.current(SPACE, &action.base.id, &|_| true)
                .await
                .unwrap(),
            Some(closed)
        );
        assert!(repo
            .current(SPACE, &action.base.id, &|row| row.id != original.audit_id)
            .await
            .unwrap()
            .is_none());
    }
}
