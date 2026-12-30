//! Content-proof and retained-read oracles. Synthetic proof values below exercise
//! a pure comparison; they do not insert publication heads or certify a source.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::float_cmp)]

use super::*;
use chrono::Utc;
use elephant_types::records::{AssertionRetryState, EntityType, ResolutionStatus, SourceType};
use elephant_types::{Link, RecordId};

const SPACE: &str = "read-proof";

fn base(table: TableName) -> BaseFields {
    BaseFields::new(RecordId::new_v4(table), SPACE.into(), "oracle".into())
}

pub(super) fn assertion() -> Assertion {
    Assertion {
        base: base(TableName::Assertion),
        subject_text: "Ada".into(),
        predicate_raw: "role".into(),
        predicate_id: Some("role".into()),
        object_text: Some("researcher".into()),
        object_literal: None,
        evidence: EvidenceSpan {
            revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
            node: None,
            start: 0,
            end: 0,
            quote_hash: String::new(),
        },
        source_event_time: None,
        observed_at: Utc::now(),
        asserted_at: Utc::now(),
        assertion_key: uuid::Uuid::new_v4().to_string(),
        resolution_status: ResolutionStatus::Pending,
        resolution_method: None,
        resolution_confidence: None,
        retry_state: AssertionRetryState::default(),
        subject_entity: None,
        object_entity: None,
        confidence: 0.9,
        subject_entity_type: None,
        object_entity_type: None,
        significance: None,
        temporal_scope: None,
        currentness: None,
        lifecycle_tier: "active".into(),
    }
}

fn proof<T: Serialize>(base: &BaseFields, record: &T, independent: bool) -> SourceEffectSupport {
    SourceEffectSupport {
        last_commit_id: None,
        space_id: SPACE.into(),
        source_id: RecordId::new_v4(TableName::Source),
        source_revision: "pure-comparison-only".into(),
        record_id: base.id.clone(),
        historical_origin: None,
        historical_unknown: None,
        independent,
        record_fingerprint: source_support_fingerprint(record).unwrap(),
    }
}

#[test]
fn an_assertion_id_and_unchanged_quote_do_not_certify_changed_claim_content() {
    let original = assertion();
    let support = vec![proof(&original.base, &original, false)];
    assert!(support_matches_record(&original.base, &original, &support).unwrap());
    let mut changed = original.clone();
    changed.object_text = Some("invented different role".into());
    assert_eq!(changed.evidence, original.evidence);
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original.clone();
    changed.predicate_raw = "owns".into();
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original.clone();
    changed.object_literal = Some(serde_json::json!({"private":"payload"}));
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original;
    changed.evidence.revision = Link::new(RecordId::new_v4(TableName::DocRevision));
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
}

#[test]
fn content_proof_covers_security_subjects_and_source_pointers() {
    let original = assertion();
    let support = vec![proof(&original.base, &original, true)];
    let mut changed = original.clone();
    changed.base.security.labels.push("private".into());
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original.clone();
    changed
        .base
        .subjects
        .push(Link::new(RecordId::new_v4(TableName::Entity)));
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original;
    changed
        .base
        .provenance
        .sources
        .push(RecordId::new_v4(TableName::Source));
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
}

#[test]
fn independent_flag_cannot_authorize_a_changed_or_equal_named_entity() {
    let original = Entity::new(
        base(TableName::Entity),
        EntityType::new("person"),
        "Ada".into(),
    );
    let support = vec![proof(&original.base, &original, true)];
    let mut changed = original.clone();
    changed.aliases.push("private source alias".into());
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original;
    changed.base.id = RecordId::new_v4(TableName::Entity);
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
}

#[test]
fn one_matching_support_cannot_mask_another_stale_payload_proof() {
    let original = assertion();
    let current = proof(&original.base, &original, true);
    let mut stale = proof(&original.base, &original, false);
    stale.record_fingerprint = "old-proof".into();
    assert!(!support_matches_record(&original.base, &original, &[current, stale]).unwrap());
}

#[test]
fn only_updated_at_is_ignored_by_record_content_proof() {
    let original = assertion();
    let support = vec![proof(&original.base, &original, false)];
    let mut changed = original.clone();
    changed.base.updated_at += chrono::Duration::seconds(1);
    assert!(support_matches_record(&changed.base, &changed, &support).unwrap());
    changed = original;
    changed.base.created_at += chrono::Duration::seconds(1);
    assert!(!support_matches_record(&changed.base, &changed, &support).unwrap());
}

/// A manual assertion citing a readable, current, source-less revision. An
/// empty span citing an absent revision is refused.
async fn cited(client: &StorageClient) -> Assertion {
    use elephant_types::records::doc_revision::{DocRevision, RendererMetadata, RevisionStatus};
    let text = "Ada is a researcher.";
    let doc = crate::DocRepository::new(client.clone())
        .create(elephant_types::records::Doc {
            base: base(TableName::Doc),
            title: "Manual".into(),
            text: text.into(),
            sidecar_text: None,
            source: None,
            media_attachments: vec![],
            rendition_key: uuid::Uuid::new_v4().to_string(),
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
    let revision = crate::DocRevisionRepository::new(client.clone())
        .create(DocRevision {
            base: base(TableName::DocRevision),
            doc: Link::new(doc.base.id.clone()),
            text: text.into(),
            text_hash: hex::encode(sha2::Sha256::digest(text.as_bytes())),
            renderer: RendererMetadata {
                name: "manual".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: RevisionStatus::Active,
            rendered_at: Utc::now(),
        })
        .await
        .unwrap();
    let mut assertion = assertion();
    assertion.evidence.revision = Link::new(revision.base.id);
    assertion
}

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new_memory().await
    }
    .unwrap();
    if !embedded {
        client
            .query_checked(include_str!(
                "../../migrations/sql/031_source_publication.surql"
            ))
            .await
            .unwrap();
        client
            .query_checked(include_str!(
                "../../migrations/sql/046_source_support_index_fence.surql"
            ))
            .await
            .unwrap();
    }
    client
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn intrinsic_records_remain_readable_without_manufactured_source_proof() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        let original = crate::EntityRepository::new(client.clone())
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "independently authored".into(),
            ))
            .await
            .unwrap();
        let reader = ReadEligibility::new(client.clone());
        assert_eq!(
            reader.project(original.clone(), &|_| true).await.unwrap(),
            Some(original)
        );
        let original = AssertionRepository::new(client.clone())
            .create(cited(&client).await)
            .await
            .unwrap();
        assert_eq!(
            reader.project(original.clone(), &|_| true).await.unwrap(),
            Some(original)
        );
        let mut deleted = assertion();
        deleted.base.soft_delete();
        assert!(reader.project(deleted, &|_| true).await.unwrap().is_none());
    }
}

struct BatchFixture {
    client: StorageClient,
    sources: SourceRepository,
    source: Source,
    first: Entity,
    second: Assertion,
}

async fn batch_fixture(embedded: bool) -> BatchFixture {
    let client = client(embedded).await;
    let sources = SourceRepository::new(client.clone());
    let source = sources
        .create(Source::new(
            base(TableName::Source),
            SourceType::Manual,
            "observed".into(),
        ))
        .await
        .unwrap();
    let first = crate::EntityRepository::new(client.clone())
        .create(Entity::new(
            base(TableName::Entity),
            EntityType::new("person"),
            "first".into(),
        ))
        .await
        .unwrap();
    let second = AssertionRepository::new(client.clone())
        .create(cited(&client).await)
        .await
        .unwrap();
    BatchFixture {
        client,
        sources,
        source,
        first,
        second,
    }
}

async fn change_envelope(fixture: &BatchFixture) -> Source {
    let mut changed = fixture.source.clone();
    changed.uri = Some("changed during the read".into());
    changed.base.updated_at += chrono::Duration::seconds(5);
    let stored = fixture
        .sources
        .update(SPACE, &fixture.source.base.id, changed)
        .await
        .unwrap();
    assert_ne!(stored.base, fixture.source.base, "the envelope must change");
    stored
}

/// A closed batch projects every top-level record like an ordinary reader and
/// rechecks everything it observed once, at the owner's final verification: an
/// earlier source envelope changed by a later step fails there with the same
/// conflict an ordinary reader raises at its next record.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_batch_detects_a_mid_batch_change_at_its_final_verification() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let ordinary = ReadEligibility::new(f.client.clone());
        let batch = ReadEligibility::new(f.client.clone());
        for reader in [&ordinary, &batch] {
            assert!(reader.source(&f.source, &|_| true).await.unwrap());
        }
        assert_eq!(
            ordinary.project(f.first.clone(), &|_| true).await.unwrap(),
            Some(f.first.clone())
        );
        assert_eq!(
            batch
                .project_in_batch(f.first.clone(), &|_| true)
                .await
                .unwrap(),
            Some(f.first.clone())
        );
        change_envelope(&f).await;
        // The ordinary reader fails at its next record ...
        let ordinary_error = ordinary
            .project(f.second.clone(), &|_| true)
            .await
            .unwrap_err()
            .to_string();
        assert!(ordinary_error.contains("Source envelope changed during read"));
        // ... the batch projects it, then fails at the final check with the
        // same conflict, before any result is used.
        assert_eq!(
            batch
                .project_in_batch(f.second.clone(), &|_| true)
                .await
                .unwrap(),
            Some(f.second.clone())
        );
        assert_eq!(
            batch.verify_current().await.unwrap_err().to_string(),
            ordinary_error
        );
    }
}

/// A repeated observation of a changed envelope still conflicts at once in a
/// batch, and a plain projection on the batch's reader (as every nested
/// projection is) keeps its own trailing check.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn a_batch_keeps_repeat_conflicts_and_nested_trailing_checks() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let batch = ReadEligibility::new(f.client.clone());
        assert!(batch.source(&f.source, &|_| true).await.unwrap());
        assert_eq!(
            batch
                .project_in_batch(f.first.clone(), &|_| true)
                .await
                .unwrap(),
            Some(f.first.clone())
        );
        let stored = change_envelope(&f).await;
        let repeat = batch
            .source(&stored, &|_| true)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            repeat.contains("Source envelope changed during read"),
            "{repeat}"
        );
        let nested = batch
            .project(f.second.clone(), &|_| true)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            nested.contains("Source envelope changed during read"),
            "{nested}"
        );
    }
}

/// The same records over two pages give the same output, in the same order,
/// through per-record projection and through closed batches: kept, deleted,
/// denied and intrinsic records alike.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn closed_batches_return_what_per_record_projection_returns() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let denied = crate::EntityRepository::new(f.client.clone())
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "denied".into(),
            ))
            .await
            .unwrap();
        let mut deleted = assertion();
        deleted.base.soft_delete();
        let third = AssertionRepository::new(f.client.clone())
            .create(cited(&f.client).await)
            .await
            .unwrap();
        let denied_id = denied.base.id.clone();
        let authorize = move |base: &BaseFields| base.id != denied_id;
        let pages: Vec<Vec<Assertion>> = vec![vec![f.second.clone(), deleted], vec![third]];
        let entities = vec![f.first.clone(), denied];
        let ordinary = ReadEligibility::new(f.client.clone());
        let mut expected_assertions = Vec::new();
        for page in &pages {
            expected_assertions.extend(ordinary.filter(page.clone(), &authorize).await.unwrap());
        }
        let expected_entities = ordinary.filter(entities.clone(), &authorize).await.unwrap();
        let batch = ReadEligibility::new(f.client.clone());
        let mut assertions = Vec::new();
        for page in &pages {
            let mut kept = Vec::new();
            for record in page.clone() {
                if let Some(record) = batch.project_in_batch(record, &authorize).await.unwrap() {
                    kept.push(record);
                }
            }
            batch.verify_current().await.unwrap();
            assertions.extend(kept);
        }
        let mut kept_entities = Vec::new();
        for record in entities {
            if let Some(record) = batch.project_in_batch(record, &authorize).await.unwrap() {
                kept_entities.push(record);
            }
        }
        batch.verify_current().await.unwrap();
        assert_eq!(assertions, expected_assertions);
        assert_eq!(kept_entities, expected_entities);
        assert_eq!(assertions.len(), 2);
        assert_eq!(kept_entities, vec![f.first.clone()]);
    }
}

/// Boundary, stated rather than hidden: an envelope changed and then restored
/// to exactly the same bytes between capture and the final check is not
/// detected by it (as an ordinary reader would not detect it between two
/// records either).
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn an_exact_envelope_reversion_before_the_final_check_is_not_detected() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let batch = ReadEligibility::new(f.client.clone());
        assert!(batch.source(&f.source, &|_| true).await.unwrap());
        change_envelope(&f).await;
        let restored = f
            .sources
            .update(SPACE, &f.source.base.id, f.source.clone())
            .await
            .unwrap();
        assert_eq!(restored.base, f.source.base);
        batch.verify_current().await.unwrap();
    }
}

/// The enclosing response fence verifies after the inner future even when
/// that future failed, and its conflict then replaces the inner error.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn the_response_fence_still_verifies_after_an_inner_error() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let outcome = Box::pin(with_read_fence(f.client.clone(), async {
            let reader = ReadEligibility::new(f.client.clone());
            assert!(reader.source(&f.source, &|_| true).await.unwrap());
            change_envelope(&f).await;
            Err::<(), &str>("inner failure")
        }))
        .await;
        let error = outcome.unwrap_err().to_string();
        assert!(
            error.contains("Source envelope changed during read"),
            "{error}"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn source_removal_never_preserves_an_unscrubbed_shared_alias() {
    for embedded in [true, false] {
        let client = client(embedded).await;
        let sources = SourceRepository::new(client.clone());
        let first = sources
            .create(Source::new(
                base(TableName::Source),
                SourceType::Manual,
                "legacy-a".into(),
            ))
            .await
            .unwrap();
        let second = sources
            .create(Source::new(
                base(TableName::Source),
                SourceType::Manual,
                "legacy-b".into(),
            ))
            .await
            .unwrap();
        let mut entity = Entity::new(
            base(TableName::Entity),
            EntityType::new("person"),
            "shared".into(),
        );
        entity.base.provenance.sources = vec![first.base.id, second.base.id.clone()];
        entity.aliases = vec!["alias contributed by the second source".into()];
        let entity = crate::EntityRepository::new(client.clone())
            .create(entity)
            .await
            .unwrap();
        assert!(ReadEligibility::new(client.clone())
            .project(entity.clone(), &|_| true)
            .await
            .unwrap()
            .is_some());
        sources.delete(SPACE, &second.base.id).await.unwrap();
        assert!(ReadEligibility::new(client)
            .project(entity, &|_| true)
            .await
            .unwrap()
            .is_none());
        // Canonical lifecycle reconciliation owns restoring a safe independent
        // baseline. This read oracle never pretends it performed that erasure.
    }
}

#[tokio::test]
async fn event_projection_cannot_keep_text_after_dropping_a_source_reference() {
    let client = client(true).await;
    let source = SourceRepository::new(client.clone())
        .create(Source::new(
            base(TableName::Source),
            SourceType::Manual,
            "retained".into(),
        ))
        .await
        .unwrap();
    let mut event = Event::new(
        base(TableName::Event),
        "text from both inputs",
        vec![],
        vec![
            Link::new(source.base.id.clone()),
            Link::new(RecordId::new_v4(TableName::Source)),
        ],
    )
    .unwrap();
    event.base.provenance.sources = vec![source.base.id];
    let event = crate::EventRepository::new(client.clone())
        .create(event)
        .await
        .unwrap();
    assert!(ReadEligibility::new(client)
        .project(event, &|_| true)
        .await
        .unwrap()
        .is_none());
}

#[test]
fn coalesced_bundle_allows_only_the_exact_accepted_anchor_and_window() {
    use crate::source_publication_manifest::ExpectedSourceBundle;
    let revision = RecordId::new_v4(TableName::DocRevision);
    let anchor = RecordId::new_v4(TableName::DocNode);
    let later = RecordId::new_v4(TableName::DocNode);
    let bundle = ExpectedSourceBundle {
        artifact_id: RecordId::new_v4(TableName::WorkArtifact),
        node_id: anchor.clone(),
        node_ids: vec![anchor.clone(), later.clone()],
        revision_id: revision.clone(),
        span_start: 10,
        span_end: 90,
    };
    // The quote lies after the first node's physical 10..30 span. Only the
    // persisted bundle window, not the whole revision, grants this range.
    let span = EvidenceSpan {
        revision: Link::new(revision.clone()),
        node: Some(Link::new(anchor.clone())),
        start: 50,
        end: 70,
        quote_hash: "range comparison only".into(),
    };
    assert!(accepted_bundle_contains(&bundle, &revision, &anchor, &span));
    assert!(!accepted_bundle_contains(&bundle, &revision, &later, &span));
    assert!(!accepted_bundle_contains(
        &bundle,
        &RecordId::new_v4(TableName::DocRevision),
        &anchor,
        &span
    ));
    for (start, end) in [(9, 20), (80, 91), (50, 50), (70, 50)] {
        let mut invalid = span.clone();
        invalid.start = start;
        invalid.end = end;
        assert!(!accepted_bundle_contains(
            &bundle, &revision, &anchor, &invalid
        ));
    }
    // Persisted manifests sort `node_ids` by id, so the anchor may come later.
    let mut persisted = bundle.clone();
    persisted.node_ids.swap(0, 1);
    assert!(accepted_bundle_contains(
        &persisted, &revision, &anchor, &span
    ));
    let mut malformed = bundle;
    malformed.node_ids.retain(|id| *id != anchor);
    assert!(!accepted_bundle_contains(
        &malformed, &revision, &anchor, &span
    ));
}

#[test]
fn a_persisted_bundle_accepts_its_anchor_whatever_its_id_order() {
    use crate::source_publication_manifest::ExpectedSourceBundle;
    let revision = RecordId::new_v4(TableName::DocRevision);
    // The anchor's id sorts after every later node's id, so persisting the
    // bundle moves the anchor away from the front of `node_ids`.
    let anchor = RecordId::new(TableName::DocNode, uuid::Uuid::max());
    let later = RecordId::new(TableName::DocNode, uuid::Uuid::nil());
    let mut bundle = ExpectedSourceBundle {
        artifact_id: RecordId::new_v4(TableName::WorkArtifact),
        node_id: anchor.clone(),
        node_ids: vec![anchor.clone(), later.clone()],
        revision_id: revision.clone(),
        span_start: 10,
        span_end: 90,
    };
    bundle.normalize_node_ids();
    assert_eq!(bundle.node_ids, vec![later.clone(), anchor.clone()]);
    let span = EvidenceSpan {
        revision: Link::new(revision.clone()),
        node: Some(Link::new(anchor.clone())),
        start: 50,
        end: 70,
        quote_hash: "range comparison only".into(),
    };
    assert!(accepted_bundle_contains(&bundle, &revision, &anchor, &span));
    // Membership is not identity: the later node is still not the anchor.
    let mut later_span = span;
    later_span.node = Some(Link::new(later.clone()));
    assert!(!accepted_bundle_contains(
        &bundle,
        &revision,
        &later,
        &later_span
    ));
}

/// A paragraph over the tree's paragraph bound becomes adjacent Paragraph
/// pieces that coalesce into one bundle anchored on the first piece. Evidence
/// anywhere in the original paragraph, pinned to that anchor, stays readable
/// after the manifest sorts the pieces by id; a later piece is never an anchor.
#[test]
fn a_bundle_of_split_paragraph_pieces_accepts_evidence_across_all_pieces() {
    use crate::source_publication_manifest::ExpectedSourceBundle;
    let revision = RecordId::new_v4(TableName::DocRevision);
    // Piece ids sort in the reverse of their text order, so the anchor ends last.
    let pieces: Vec<_> = (0u128..3)
        .map(|index| RecordId::new(TableName::DocNode, uuid::Uuid::from_u128(u128::MAX - index)))
        .collect();
    let spans = [(100u32, 4_100u32), (4_100, 8_050), (8_050, 9_900)];
    let anchor = pieces[0].clone();
    let mut bundle = ExpectedSourceBundle {
        artifact_id: RecordId::new_v4(TableName::WorkArtifact),
        node_id: anchor.clone(),
        node_ids: pieces.clone(),
        revision_id: revision.clone(),
        span_start: spans[0].0,
        span_end: spans[2].1,
    };
    bundle.normalize_node_ids();
    assert_eq!(bundle.node_ids.last(), Some(&anchor));
    let evidence = |node: &RecordId, start: u32, end: u32| EvidenceSpan {
        revision: Link::new(revision.clone()),
        node: Some(Link::new(node.clone())),
        start,
        end,
        quote_hash: "range comparison only".into(),
    };
    for (start, end) in spans {
        let inside = evidence(&anchor, start + 10, end - 10);
        assert!(accepted_bundle_contains(
            &bundle, &revision, &anchor, &inside
        ));
    }
    // A quote that crosses a piece boundary is still inside the window.
    let across = evidence(&anchor, 4_000, 4_200);
    assert!(accepted_bundle_contains(
        &bundle, &revision, &anchor, &across
    ));
    for piece in &pieces[1..] {
        let pinned = evidence(piece, 5_000, 5_100);
        assert!(!accepted_bundle_contains(
            &bundle, &revision, piece, &pinned
        ));
    }
    let past_end = evidence(&anchor, 9_800, 9_901);
    assert!(!accepted_bundle_contains(
        &bundle, &revision, &anchor, &past_end
    ));
}

#[tokio::test]
async fn absent_manifest_keeps_physical_node_and_utf8_bounds() {
    use elephant_types::records::doc_node::TextSpan;
    use elephant_types::records::doc_revision::RendererMetadata;
    use elephant_types::records::NodeRole;
    let client = client(true).await;
    let revision = DocRevision {
        base: base(TableName::DocRevision),
        doc: Link::new(RecordId::new_v4(TableName::Doc)),
        text: "first node; later café".into(),
        text_hash: "range comparison only".into(),
        renderer: RendererMetadata {
            name: "range-oracle".into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: Utc::now(),
    };
    let node = DocNode {
        base: base(TableName::DocNode),
        revision: Link::new(revision.base.id.clone()),
        role: NodeRole::Paragraph,
        span: TextSpan::new(0, 10),
        node_key: "first".into(),
        text: None,
        parent: None,
        position: 0,
        depth: 0,
        embedding_model: None,
        collection: None,
    };
    let mut span = EvidenceSpan {
        revision: Link::new(revision.base.id.clone()),
        node: Some(Link::new(node.base.id.clone())),
        start: 0,
        end: 5,
        quote_hash: "range comparison only".into(),
    };
    assert!(
        evidence_within_accepted_window(&client, SPACE, &revision, &node, &span)
            .await
            .unwrap()
    );
    span.start = 12;
    span.end = 17;
    assert!(
        !evidence_within_accepted_window(&client, SPACE, &revision, &node, &span)
            .await
            .unwrap()
    );
    // The refusal names its step.
    assert_eq!(
        evidence_window_refusal(&client, SPACE, &revision, &node, &span)
            .await
            .unwrap(),
        Some(EvidenceWindowRefusal::OutsideNode)
    );
    span.start = 20;
    span.end = 21; // Ends inside the final UTF-8 character.
    assert!(
        !evidence_within_accepted_window(&client, SPACE, &revision, &node, &span)
            .await
            .unwrap()
    );
    // A span that splits a UTF-8 character addresses no exact text.
    span.start = 21;
    span.end = 22;
    assert_eq!(
        evidence_window_refusal(&client, SPACE, &revision, &node, &span)
            .await
            .unwrap(),
        Some(EvidenceWindowRefusal::InexactSpan)
    );
}

#[test]
fn wiki_compiler_descriptors_are_explicit_and_never_record_authority() {
    use elephant_types::records::KnowledgeDependency;
    for (record_type, role, record_id) in [
        ("model", "article_writer", "model:approved-writer"),
        ("model", "article_verifier", "model:approved-verifier"),
        ("prompt", "article_writer_prompt", "prompt:writer-v1"),
        ("prompt", "article_verifier_prompt", "prompt:verifier-v1"),
    ] {
        let descriptor = KnowledgeDependency {
            record_type: record_type.into(),
            role: role.into(),
            record_id: record_id.into(),
            observed_updated_at: None,
        };
        assert!(wiki_descriptor(&descriptor));
        let mut changed = descriptor.clone();
        changed.record_type = "entity".into();
        assert!(!wiki_descriptor(&changed));
        changed = descriptor.clone();
        changed.role = "evidence".into();
        assert!(!wiki_descriptor(&changed));
        changed = descriptor.clone();
        changed.observed_updated_at = Some(Utc::now());
        assert!(!wiki_descriptor(&changed));
        changed = descriptor;
        changed.record_id = format!("{record_type}:");
        assert!(!wiki_descriptor(&changed));
    }
}

#[test]
fn wiki_context_walk_rejects_cycles_and_excess_depth() {
    let id = RecordId::new_v4(TableName::KnowledgeViewRevision);
    assert!(!wiki_path_allows(std::slice::from_ref(&id), &id));
    let path: Vec<_> = (0..32)
        .map(|_| RecordId::new_v4(TableName::KnowledgeViewRevision))
        .collect();
    assert!(!wiki_path_allows(&path, &id));
    assert!(wiki_path_allows(&path[..31], &id));
}

fn wiki_pair(
    root: &Entity,
) -> (
    elephant_types::records::KnowledgeView,
    elephant_types::records::KnowledgeViewRevision,
) {
    use elephant_types::records::knowledge_view::*;
    use elephant_types::records::HasSecurity;
    let mut view_base = root.base.clone();
    view_base.id = RecordId::new_v4(TableName::KnowledgeView);
    view_base.subjects = root.subjects();
    view_base.subjects_state = root.subjects_state();
    let mut revision_base = view_base.clone();
    revision_base.id = RecordId::new_v4(TableName::KnowledgeViewRevision);
    let view = KnowledgeView {
        key: view_base.id.to_string(),
        base: view_base.clone(),
        kind: KnowledgeViewKind::Entity,
        surface: KnowledgeViewSurface::Inspector,
        publication_status: KnowledgeViewPublicationStatus::Published,
        root_record: root.base.id.to_string(),
        title: "context".into(),
        slug: "context".into(),
        security_fingerprint: "source-less-oracle".into(),
        current_revision: Some(revision_base.id.to_string()),
        revision_count: 1,
        state: ProjectionState::Current,
        state_reason: None,
        published_at: Some(Utc::now()),
    };
    let revision = KnowledgeViewRevision {
        base: revision_base,
        view_id: view_base.id.to_string(),
        revision: 1,
        kind: KnowledgeViewKind::Entity,
        root_record: root.base.id.to_string(),
        blocks: vec![],
        rendered_markdown: String::new(),
        citations: vec![],
        dependencies: vec![KnowledgeDependency {
            record_id: root.base.id.to_string(),
            record_type: "entity".into(),
            role: "root".into(),
            observed_updated_at: Some(root.base.updated_at),
        }],
        freshness: ProjectionFreshness {
            state: ProjectionState::Current,
            minimum_claim_score: None,
            stale_truth_slots: 0,
            unresolved_conflicts: 0,
            unsupported_claims: 0,
            expired_claims: 0,
            selection_truncated: false,
            valid_until: None,
        },
        validation: ValidationReceipt {
            citations_resolve: true,
            factual_blocks_cited: true,
            statements_supported: true,
            prose_is_structured: true,
            factual_block_count: 0,
            citation_count: 0,
            statement_count: 0,
            warnings: vec![],
        },
        compiler: CompilerReceipt {
            compiler: "read-context-oracle".into(),
            version: 1,
            dependency_hash: "source-less-oracle".into(),
            policy_fingerprint: "source-less-oracle".into(),
        },
        compiled_at: Utc::now(),
        supersedes: None,
    };
    (view, revision)
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn wiki_context_dependencies_load_real_rows_and_reject_changed_inputs() {
    use elephant_types::records::KnowledgeDependency;
    let client = client(true).await;
    crate::SpaceConfigRepository::new(client.clone())
        .create(elephant_types::records::SpaceConfig {
            base: base(TableName::SpaceConfig),
            embedding_provider: "unconfigured".into(),
            embedding_model: "unconfigured".into(),
            embedding_dims: 1,
            processing: None,
            purpose: None,
            skill: None,
        })
        .await
        .unwrap();
    let entities = crate::EntityRepository::new(client.clone());
    let root = entities
        .create(Entity::new(
            base(TableName::Entity),
            EntityType::new("person"),
            "Ada".into(),
        ))
        .await
        .unwrap();
    let (view, context) = wiki_pair(&root);
    let (view, context) = crate::KnowledgeViewRepository::new(client.clone())
        .publish(view, context)
        .await
        .unwrap();
    let (_, mut article) = wiki_pair(&root);
    article.dependencies.extend([
        KnowledgeDependency {
            record_id: view.base.id.to_string(),
            record_type: "knowledge_view".into(),
            role: "editorial_context".into(),
            observed_updated_at: Some(view.base.updated_at),
        },
        KnowledgeDependency {
            record_id: context.base.id.to_string(),
            record_type: "knowledge_view_revision".into(),
            role: "editorial_context_revision".into(),
            observed_updated_at: Some(context.base.updated_at),
        },
        KnowledgeDependency {
            record_id: "model:fixture".into(),
            record_type: "model".into(),
            role: "article_writer".into(),
            observed_updated_at: None,
        },
    ]);
    assert!(ReadEligibility::new(client.clone())
        .project(article.clone(), &|_| true)
        .await
        .unwrap()
        .is_some());
    let mut changed = root.clone();
    changed.display_name = "Changed after compilation".into();
    changed.base.updated_at += chrono::Duration::seconds(1);
    entities
        .update(SPACE, &root.base.id, changed)
        .await
        .unwrap();
    assert!(ReadEligibility::new(client)
        .project(article, &|_| true)
        .await
        .unwrap()
        .is_none());
}

#[test]
fn wiki_source_dependency_distinguishes_accepted_content_from_lifecycle_adornments() {
    use elephant_types::records::source::SourceLifecycleStatus;
    let accepted = Source::new(
        base(TableName::Source),
        SourceType::Manual,
        "accepted".into(),
    );
    let mut live = accepted.clone();
    live.base.updated_at += chrono::Duration::seconds(10);
    live.lifecycle_status = SourceLifecycleStatus::GraphReady;
    assert!(wiki_source_dependency_matches(
        Some(live.base.updated_at),
        &live,
        &accepted
    ));
    // A previously compiled accepted snapshot remains valid while new input is
    // pending. Newly observed raw content cannot borrow the older publication.
    live.metadata = serde_json::json!({"private":"new unpublished input"});
    assert!(wiki_source_dependency_matches(
        Some(accepted.base.updated_at),
        &live,
        &accepted
    ));
    assert!(!wiki_source_dependency_matches(
        Some(live.base.updated_at),
        &live,
        &accepted
    ));
    assert!(!wiki_source_dependency_matches(None, &live, &accepted));
}

#[test]
fn wiki_source_citations_keep_the_captured_published_snapshot() {
    use elephant_types::records::{CitationKind, KnowledgeCitation, KnowledgeDependency};

    let accepted = Source::new(
        base(TableName::Source),
        SourceType::Manual,
        "accepted content".into(),
    );
    let citation = KnowledgeCitation {
        id: "original-source-citation".into(),
        kind: CitationKind::GraphRecord,
        record_id: accepted.base.id.to_string(),
        assertion_id: None,
        source_id: Some(accepted.base.id.to_string()),
        evidence_span: None,
    };
    let captured = KnowledgeDependency {
        record_id: accepted.base.id.to_string(),
        record_type: "source".into(),
        role: "root".into(),
        observed_updated_at: Some(accepted.base.updated_at),
    };
    let dependency = wiki_citation_dependency(
        &citation,
        &accepted.base.id,
        std::slice::from_ref(&captured),
    );

    // Canonical metadata completion adds fields to the live Source without
    // rewriting the immutable accepted snapshot used by this source view.
    let mut live = accepted.clone();
    live.base.updated_at += chrono::Duration::seconds(10);
    live.lifecycle_status = elephant_types::records::source::SourceLifecycleStatus::GraphReady;
    live.current_ingest_mode = Some(elephant_types::records::ingest::IngestMode::Graph);
    live.metadata = serde_json::json!({"title":"Original normalized title"});
    assert!(!wiki_source_dependency_matches(None, &live, &accepted));
    assert!(wiki_source_dependency_matches(
        captured.observed_updated_at,
        &live,
        &accepted
    ));
    assert!(wiki_source_dependency_matches(
        dependency.observed_updated_at,
        &live,
        &accepted
    ));

    // The same captured publication stays readable while a successor is pending.
    // Its new desired bytes cannot become the cited source's observation.
    live.base.updated_at += chrono::Duration::seconds(10);
    live.hash = "new pending content".into();
    live.metadata = serde_json::json!({"private":"new unpublished input"});
    assert!(wiki_source_dependency_matches(
        dependency.observed_updated_at,
        &live,
        &accepted
    ));
    assert!(!wiki_source_dependency_matches(
        Some(live.base.updated_at),
        &live,
        &accepted
    ));

    let mut replacement = accepted;
    replacement.base.updated_at += chrono::Duration::seconds(30);
    replacement.hash = "different completed content".into();
    assert!(!wiki_source_dependency_matches(
        dependency.observed_updated_at,
        &replacement,
        &replacement
    ));
}

#[test]
fn wiki_source_citations_refuse_missing_conflicting_or_foreign_observations() {
    use elephant_types::records::{CitationKind, KnowledgeCitation, KnowledgeDependency};

    let accepted = Source::new(
        base(TableName::Source),
        SourceType::Manual,
        "accepted".into(),
    );
    let citation = KnowledgeCitation {
        id: "unbound-source-citation".into(),
        kind: CitationKind::GraphRecord,
        record_id: accepted.base.id.to_string(),
        assertion_id: None,
        source_id: Some(accepted.base.id.to_string()),
        evidence_span: None,
    };
    let captured = KnowledgeDependency {
        record_id: accepted.base.id.to_string(),
        record_type: "source".into(),
        role: "root".into(),
        observed_updated_at: Some(accepted.base.updated_at),
    };
    let mut live = accepted.clone();
    live.base.updated_at += chrono::Duration::seconds(10);
    live.metadata = serde_json::json!({"private":"pending source metadata"});
    let mut missing_time = captured.clone();
    missing_time.observed_updated_at = None;
    let mut conflicting = captured.clone();
    conflicting.observed_updated_at = Some(live.base.updated_at);
    let mut foreign = captured.clone();
    foreign.record_id = RecordId::new_v4(TableName::Source).to_string();
    let mut wrong_type = captured.clone();
    wrong_type.record_type = "doc".into();
    for observations in [
        vec![],
        vec![missing_time.clone()],
        vec![foreign],
        vec![wrong_type],
        vec![captured.clone(), conflicting.clone()],
        vec![conflicting, captured.clone()],
        vec![captured, missing_time],
    ] {
        let dependency = wiki_citation_dependency(&citation, &accepted.base.id, &observations);
        assert!(dependency.observed_updated_at.is_none());
        assert!(!wiki_source_dependency_matches(
            dependency.observed_updated_at,
            &live,
            &accepted
        ));
    }

    // Other record kinds retain their original unbound citation check; this
    // Source-specific snapshot binding cannot loosen their current-row checks.
    let doc_id = RecordId::new_v4(TableName::Doc);
    let mut doc_citation = citation;
    doc_citation.record_id = doc_id.to_string();
    doc_citation.source_id = None;
    let doc_observation = KnowledgeDependency {
        record_id: doc_id.to_string(),
        record_type: "doc".into(),
        role: "source_document".into(),
        observed_updated_at: Some(accepted.base.updated_at),
    };
    assert!(
        wiki_citation_dependency(&doc_citation, &doc_id, &[doc_observation])
            .observed_updated_at
            .is_none()
    );
}

#[test]
fn shared_writer_verifier_descriptors_require_every_role_to_be_known() {
    let mut descriptor = elephant_types::records::KnowledgeDependency {
        record_id: "model:shared".into(),
        record_type: "model".into(),
        role: "article_verifier+article_writer".into(),
        observed_updated_at: None,
    };
    assert!(wiki_descriptor(&descriptor));
    for role in [
        "article_writer+evidence",
        "article_writer+",
        "",
        "article_writer_prompt",
    ] {
        descriptor.role = role.into();
        assert!(!wiki_descriptor(&descriptor));
    }
}

#[test]
fn selector_descriptors_require_exact_table_role_and_absent_snapshot() {
    use elephant_types::records::KnowledgeDependency;
    for table in ["entity", "attribute", "rel"] {
        let descriptor = KnowledgeDependency {
            record_type: "selector_trigger".into(),
            record_id: format!("trigger:table:{table}"),
            role: "potential_membership_change".into(),
            observed_updated_at: None,
        };
        assert!(wiki_descriptor(&descriptor));
        for id in [
            "trigger:table:source",
            "trigger:table:entity:extra",
            "trigger:table:Entity",
            "trigger:table:",
            "entity:123",
        ] {
            let mut changed = descriptor.clone();
            changed.record_id = id.into();
            assert!(!wiki_descriptor(&changed));
        }
        for role in ["evidence", "potential_membership_change+evidence", ""] {
            let mut changed = descriptor.clone();
            changed.role = role.into();
            assert!(!wiki_descriptor(&changed));
        }
        let mut changed = descriptor.clone();
        changed.observed_updated_at = Some(Utc::now());
        assert!(!wiki_descriptor(&changed));
        changed = descriptor;
        changed.record_type = table.into();
        assert!(!wiki_descriptor(&changed));
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete ordered conformance scenario and its failure assertions together."
)]
async fn wiki_typed_dependency_root_preserves_parent_subject_requirements() {
    use elephant_types::records::base::SubjectsState;
    for embedded in [true, false] {
        let client = client(embedded).await;
        let entities = crate::EntityRepository::new(client.clone());
        let mut root = entities
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "Ada".into(),
            ))
            .await
            .unwrap();
        assert_eq!(root.base.subjects_state, SubjectsState::Unknown);
        let object = entities
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("organization"),
                "Research".into(),
            ))
            .await
            .unwrap();
        let rels = crate::RelRepository::new(client.clone());
        let mut rel = rels
            .create(Rel {
                base: base(TableName::Rel),
                subject: Link::new(root.base.id.clone()),
                object: Link::new(object.base.id.clone()),
                rel_type: "works_at".into(),
                status: elephant_types::records::ClaimStatus::Approved,
                confidence: 1.0,
                validity_window: None,
                evidence: vec![],
                temporal_audit: None,
            })
            .await
            .unwrap();
        assert_eq!(rel.base.subjects_state, SubjectsState::Unknown);
        let (_, mut revision) = wiki_pair(&root);
        revision
            .dependencies
            .push(elephant_types::records::KnowledgeDependency {
                record_id: rel.base.id.to_string(),
                record_type: "rel".into(),
                role: "relationship".into(),
                observed_updated_at: Some(rel.base.updated_at),
            });
        revision.base.subjects = vec![
            Link::new(root.base.id.clone()),
            Link::new(object.base.id.clone()),
        ];
        revision.base.subjects_state = SubjectsState::Complete;
        let output = revision.base.clone();
        let allowed = |input: &BaseFields| {
            input.subjects_state == SubjectsState::Complete
                && input
                    .subjects
                    .iter()
                    .all(|subject| output.subjects.contains(subject))
                && input.security.level <= output.security.level
                && input.security.policy_id == output.security.policy_id
        };
        assert!(ReadEligibility::new(client.clone())
            .project(revision.clone(), &allowed)
            .await
            .unwrap()
            .is_some());

        let original_rel = rel.clone();
        rel.base.security.policy_id = "different-policy".into();
        rel = rels.update(SPACE, &rel.base.id, rel.clone()).await.unwrap();
        revision.dependencies[1].observed_updated_at = Some(rel.base.updated_at);
        assert!(ReadEligibility::new(client.clone())
            .project(revision.clone(), &allowed)
            .await
            .unwrap()
            .is_none());
        rel = rels
            .update(SPACE, &rel.base.id, original_rel)
            .await
            .unwrap();
        revision.dependencies[1].observed_updated_at = Some(rel.base.updated_at);

        // A legacy actual source has no generated preview head. Its Unknown
        // scope must not be replaced by the entity's implicit Complete scope.
        let source = crate::SourceRepository::new(client.clone())
            .create(Source::new(
                base(TableName::Source),
                SourceType::Manual,
                "typed-root-parent".into(),
            ))
            .await
            .unwrap();
        root.base.provenance.sources = vec![source.base.id.clone()];
        root = entities
            .update(SPACE, &root.base.id, root.clone())
            .await
            .unwrap();
        revision.dependencies[0].observed_updated_at = Some(root.base.updated_at);
        let allowed = |input: &BaseFields| input.subjects_state == SubjectsState::Complete;
        let reader = ReadEligibility::new(client.clone());
        assert!(reader
            .project(revision.clone(), &allowed)
            .await
            .unwrap()
            .is_none());
        assert!(reader
            .project(revision.clone(), &|_| true)
            .await
            .unwrap()
            .is_some());

        // Restrictive Partial state stays Partial even though Entity supplies
        // its own implicit identity subject.
        root.base.provenance.sources.clear();
        root.base.subjects_state = SubjectsState::Partial;
        root = entities
            .update(SPACE, &root.base.id, root.clone())
            .await
            .unwrap();
        revision.dependencies[0].observed_updated_at = Some(root.base.updated_at);
        assert!(ReadEligibility::new(client)
            .project(revision, &allowed)
            .await
            .unwrap()
            .is_none());
    }
}

#[test]
fn wiki_typed_dependency_futures_keep_record_checks_out_of_traversal_state() {
    fn bytes<A, F: std::future::Future>(_: impl FnOnce(A) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    macro_rules! record_future_bytes {
        ($record:ty) => {
            bytes(
                |(reader, dependency, record, authorize): (
                    &'static ReadEligibility,
                    &'static elephant_types::records::KnowledgeDependency,
                    $record,
                    &'static ReadAuthorization<'static>,
                )| {
                    wiki_typed_dependency_is_current(reader, dependency, record, authorize)
                },
            )
        };
    }
    // Inspect the real typed children without constructing storage or polling.
    // Actual stack behavior still belongs to the unchanged Definition/erasure
    // scenarios; the async-trait box alone cannot bound its poll frame.
    for size in [
        record_future_bytes!(Entity),
        record_future_bytes!(Rel),
        record_future_bytes!(elephant_types::records::KnowledgeViewDefinition),
    ] {
        assert!(
            size <= 32 * 1024,
            "typed wiki dependency future is {size} bytes"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture resources and guards alive through the original assertions and scope cleanup."
)]
async fn wiki_typed_dependency_timestamp_refuses_before_domain_authorization() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for embedded in [true, false] {
        let storage = client(embedded).await;
        let entity = crate::EntityRepository::new(storage.clone())
            .create(Entity::new(
                base(TableName::Entity),
                EntityType::new("person"),
                "Ada".into(),
            ))
            .await
            .unwrap();
        let reader = ReadEligibility::new(storage);
        let mut dependency = elephant_types::records::KnowledgeDependency {
            record_id: entity.base.id.to_string(),
            record_type: "entity".into(),
            role: "selected_member".into(),
            observed_updated_at: Some(entity.base.updated_at - chrono::Duration::seconds(1)),
        };
        let authorizations = AtomicUsize::new(0);
        let allow = |_: &BaseFields| {
            authorizations.fetch_add(1, Ordering::SeqCst);
            true
        };
        assert!(
            !wiki_typed_dependency_is_current(&reader, &dependency, entity.clone(), &allow,)
                .await
                .unwrap()
        );
        assert_eq!(authorizations.load(Ordering::SeqCst), 0);

        dependency.observed_updated_at = Some(entity.base.updated_at);
        assert!(
            wiki_typed_dependency_is_current(&reader, &dependency, entity.clone(), &allow,)
                .await
                .unwrap()
        );
        assert!(authorizations.load(Ordering::SeqCst) > 0);
        assert!(
            !wiki_typed_dependency_is_current(&reader, &dependency, entity.clone(), &|_| false,)
                .await
                .unwrap()
        );

        // A missing timestamp retains the original optional-observation rule;
        // it does not waive current domain authorization or deleted-row refusal.
        dependency.observed_updated_at = None;
        assert!(
            wiki_typed_dependency_is_current(&reader, &dependency, entity.clone(), &allow,)
                .await
                .unwrap()
        );
        let mut deleted = entity;
        deleted.base.deleted_at = Some(Utc::now());
        assert!(
            !wiki_typed_dependency_is_current(&reader, &dependency, deleted, &allow)
                .await
                .unwrap()
        );
    }
}

/// One read deadline bounds the read AND its final fence, is never renewed
/// per step, and on expiry returns nothing the read assembled.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the storage fixture alive through every outcome checked."
)]
async fn one_read_deadline_bounds_the_read_and_its_final_fence() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    let client = client(true).await;
    let budget = Duration::from_millis(300);
    // In time: the result is returned unchanged.
    let outcome = with_bounded_read_fence(client.clone(), budget, async { "complete" }).await;
    assert_eq!(outcome.expect("in time").expect("fence"), "complete");
    // A slow read expires (and is counted); the dropped read never completes.
    let expiries = read_deadline_expiries();
    let finished = Arc::new(AtomicBool::new(false));
    let flag = finished.clone();
    let started = Instant::now();
    let outcome = with_bounded_read_fence(client.clone(), budget, async move {
        tokio::time::sleep(Duration::from_secs(10)).await;
        flag.store(true, Ordering::SeqCst);
        "partial content"
    })
    .await;
    assert!(matches!(outcome, Err(ReadDeadlineExceeded)));
    assert!(read_deadline_expiries() > expiries);
    assert!(started.elapsed() < Duration::from_secs(5));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!finished.load(Ordering::SeqCst));
    // The read finishes in time but its final fence is slow: still expired.
    let started = Instant::now();
    let outcome = with_bounded_read_fence(client.clone(), budget, async {
        delay_final_fence_for_test(Duration::from_secs(10));
        "content assembled in time"
    })
    .await;
    assert!(matches!(outcome, Err(ReadDeadlineExceeded)));
    assert!(started.elapsed() < Duration::from_secs(5));
    // Control: the same fence delay inside a larger budget completes, so the
    // delay really sits in the fence and the fence is inside the budget.
    let started = Instant::now();
    let outcome = with_bounded_read_fence(client.clone(), Duration::from_secs(30), async {
        delay_final_fence_for_test(Duration::from_millis(400));
        "complete"
    })
    .await;
    assert_eq!(outcome.expect("in time").expect("fence"), "complete");
    assert!(started.elapsed() >= Duration::from_millis(400));
    // Not renewed: four steps, each well under the budget, exceed it together.
    let steps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = steps.clone();
    let outcome = with_bounded_read_fence(client, budget, async move {
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_millis(120)).await;
            counter.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await;
    assert!(matches!(outcome, Err(ReadDeadlineExceeded)));
    assert!(steps.load(Ordering::SeqCst) < 4);
}

/// A fence conflict observed in time keeps its own outcome on both backends;
/// it is never reported as a deadline expiry.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the storage fixture alive through every outcome checked."
)]
async fn an_in_time_fence_conflict_is_not_a_deadline_expiry() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let outcome = Box::pin(with_bounded_read_fence(
            f.client.clone(),
            std::time::Duration::from_secs(30),
            async {
                let reader = ReadEligibility::new(f.client.clone());
                assert!(reader.source(&f.source, &|_| true).await.unwrap());
                change_envelope(&f).await;
                "content"
            },
        ))
        .await;
        let error = outcome.expect("in time").unwrap_err().to_string();
        assert!(
            error.contains("Source envelope changed during read"),
            "{error}"
        );
    }
}

/// A read its final fence refused is re-read fresh: the next complete attempt
/// is returned, every attempt is bounded by the attempt count, and one
/// deadline covers all attempts.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    clippy::large_futures,
    reason = "Keep the storage fixture alive through every outcome checked."
)]
async fn a_fence_refused_read_is_reread_fresh_within_one_deadline() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let edits = AtomicUsize::new(0);
        // Changes the envelope a different way each time it runs.
        let change_envelope_again = || async {
            let n = edits.fetch_add(1, Ordering::SeqCst) + 1;
            let mut changed = f
                .sources
                .get(SPACE, &f.source.base.id)
                .await
                .unwrap()
                .unwrap();
            changed.uri = Some(format!("changed during read {n}"));
            changed.base.updated_at += chrono::Duration::seconds(5);
            f.sources
                .update(SPACE, &f.source.base.id, changed)
                .await
                .unwrap();
        };
        let read = |attempt: usize, refuse_until: usize| {
            let f = &f;
            let change_envelope_again = &change_envelope_again;
            async move {
                let reader = ReadEligibility::new(f.client.clone());
                let source = f
                    .sources
                    .get(SPACE, &f.source.base.id)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(reader.source(&source, &|_| true).await.unwrap());
                if attempt < refuse_until {
                    change_envelope_again().await;
                }
                attempt
            }
        };

        // The first attempt is refused; the fresh second attempt is returned.
        let retries = read_fence_retries();
        let outcome = with_bounded_read_fence_retry(
            f.client.clone(),
            Duration::from_secs(30),
            READ_FENCE_ATTEMPTS,
            |attempt| read(attempt, 1),
        )
        .await;
        assert_eq!(outcome.expect("in time").expect("fresh re-read"), 1);
        assert!(read_fence_retries() > retries);

        // Every attempt refused: exactly READ_FENCE_ATTEMPTS reads, then the
        // last refusal itself (never content).
        let attempts = AtomicUsize::new(0);
        let outcome = with_bounded_read_fence_retry(
            f.client.clone(),
            Duration::from_secs(30),
            READ_FENCE_ATTEMPTS,
            |attempt| {
                attempts.fetch_add(1, Ordering::SeqCst);
                read(attempt, usize::MAX)
            },
        )
        .await;
        let error = outcome.expect("in time").unwrap_err().to_string();
        assert!(
            error.contains("Source envelope changed during read"),
            "{error}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), READ_FENCE_ATTEMPTS);

        // One deadline for all attempts: each attempt fits it, all do not.
        let attempts = AtomicUsize::new(0);
        let outcome = with_bounded_read_fence_retry(
            f.client.clone(),
            Duration::from_millis(500),
            READ_FENCE_ATTEMPTS,
            |attempt| {
                attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    read(attempt, usize::MAX).await
                }
            },
        )
        .await;
        assert!(matches!(outcome, Err(ReadDeadlineExceeded)));
        assert!(attempts.load(Ordering::SeqCst) < READ_FENCE_ATTEMPTS);

        // A read the fence accepts is never repeated.
        let attempts = AtomicUsize::new(0);
        let outcome = with_read_fence_retry(f.client.clone(), READ_FENCE_ATTEMPTS, |attempt| {
            attempts.fetch_add(1, Ordering::SeqCst);
            read(attempt, 0)
        })
        .await;
        assert_eq!(outcome.expect("accepted"), 0);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }
}

/// Changes the fixture source's envelope, a different way each call, so a
/// read that observed it is refused by its final fence.
async fn change_source_envelope(f: &BatchFixture, edits: &std::sync::atomic::AtomicUsize) {
    let n = edits.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
    let mut changed = f
        .sources
        .get(SPACE, &f.source.base.id)
        .await
        .unwrap()
        .unwrap();
    changed.uri = Some(format!("changed during read {n}"));
    changed.base.updated_at += chrono::Duration::seconds(5);
    f.sources
        .update(SPACE, &f.source.base.id, changed)
        .await
        .unwrap();
}

/// One attempt: observe the source, then change it while `refuse` holds.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn observe_source(
    f: &BatchFixture,
    edits: &std::sync::atomic::AtomicUsize,
    attempt: usize,
    refuse: bool,
) -> usize {
    let reader = ReadEligibility::new(f.client.clone());
    let source = f
        .sources
        .get(SPACE, &f.source.base.id)
        .await
        .unwrap()
        .unwrap();
    assert!(reader.source(&source, &|_| true).await.unwrap());
    if refuse {
        change_source_envelope(f, edits).await;
    }
    attempt
}

#[tokio::test]
async fn a_read_refused_on_every_attempt_counts_as_exhausted() {
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let edits = std::sync::atomic::AtomicUsize::new(0);
        let exhausted = read_fence_exhausted();
        let outcome = Box::pin(with_fixed_fence_backoff(
            0.0,
            with_read_fence_retry(f.client.clone(), READ_FENCE_ATTEMPTS, |attempt| {
                observe_source(&f, &edits, attempt, true)
            }),
        ))
        .await;
        assert!(outcome.is_err());
        assert!(read_fence_exhausted() > exhausted);
    }
}

/// Re-reads wait out a short write burst instead of spending every attempt
/// within milliseconds of the first refusal.
#[tokio::test]
async fn a_write_burst_does_not_spend_every_attempt_at_once() {
    use std::time::{Duration, Instant};
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let edits = std::sync::atomic::AtomicUsize::new(0);
        let burst_ends = Instant::now() + Duration::from_millis(250);
        let outcome = Box::pin(with_fixed_fence_backoff(
            1.0,
            with_read_fence_retry(f.client.clone(), READ_FENCE_ATTEMPTS, |attempt| {
                observe_source(&f, &edits, attempt, Instant::now() < burst_ends)
            }),
        ))
        .await;
        assert_eq!(outcome.expect("read after the burst"), 2);
    }
}

/// The backoff waits inside the read's one deadline: a bounded read that
/// keeps being refused expires during a wait instead of running every attempt.
#[tokio::test]
async fn backoff_stays_inside_the_read_deadline() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    for embedded in [true, false] {
        let f = batch_fixture(embedded).await;
        let edits = AtomicUsize::new(0);
        let attempts = AtomicUsize::new(0);
        let outcome = Box::pin(with_fixed_fence_backoff(
            1.0,
            with_bounded_read_fence_retry(
                f.client.clone(),
                Duration::from_millis(250),
                READ_FENCE_ATTEMPTS,
                |attempt| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    observe_source(&f, &edits, attempt, true)
                },
            ),
        ))
        .await;
        assert!(matches!(outcome, Err(ReadDeadlineExceeded)));
        assert!(attempts.load(Ordering::SeqCst) < READ_FENCE_ATTEMPTS);
    }
}
