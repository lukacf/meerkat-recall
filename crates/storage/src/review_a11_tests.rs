//! R-A11 (review, RED by design): retracting an adopted source whose
//! exclusive entity is an endpoint of a snapshot-anchor relationship.
//! Today the closure scrubs only lineage fields from the shared relationship,
//! then refuses the whole retraction on its typed endpoint
//! (source_erasure_shared_semantic_reference). Whatever the relationship's
//! outcome (selected with the retraction, or kept with a tombstoned
//! endpoint), the retraction itself must complete. Synthetic rows only.
#![allow(
    clippy::too_many_lines,
    clippy::significant_drop_tightening,
    reason = "Review repro fixtures keep the adoption, the anchor relationship and the storage owners in one ordered scope."
)]
use super::*;
use crate::read_eligibility::ReadEligibility;
use crate::source_publication::SourceMutation;
use elephant_types::records::rel::{ClaimStatus, Rel};

/// An adopted S1 whose graph is one entity `E`; with `anchored_rel`, a
/// snapshot-anchor relationship `E -> X` (X a reference-only entity).
async fn adopted_with_anchor_rel(
    embedded: bool,
    anchored_rel: bool,
) -> (
    StorageClient,
    tempfile::TempDir,
    HistoricalAdoptionReceipt,
    Entity,
    Option<Rel>,
) {
    adopted_with_anchor_rel_evidence(embedded, anchored_rel, false).await
}

/// As [`adopted_with_anchor_rel`]; with `other_evidence`, the anchor
/// relationship carries evidence of another assertion and revision.
async fn adopted_with_anchor_rel_evidence(
    embedded: bool,
    anchored_rel: bool,
    other_evidence: bool,
) -> (
    StorageClient,
    tempfile::TempDir,
    HistoricalAdoptionReceipt,
    Entity,
    Option<Rel>,
) {
    let directory = tempfile::tempdir().unwrap();
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            database: format!("review_a11_{}", uuid::Uuid::new_v4().simple()),
            ..StorageConfig::default()
        },
        None,
        Some(directory.path().join("journal")),
    )
    .await
    .unwrap();
    let (receipt, entity, rel) = storage
        .with_transfer_barrier(&"b".repeat(64), move |exclusive| async move {
            if !embedded {
                for sql in [
                    include_str!("../../migrations/sql/031_source_publication.surql"),
                    include_str!("../../migrations/sql/033_space_processing.surql"),
                    include_str!("../../migrations/sql/034_storage_durability.surql"),
                    include_str!("../../migrations/sql/035_source_publication_manifest.surql"),
                    include_str!(
                        "../../migrations/sql/037_source_publication_manifest_history.surql"
                    ),
                    include_str!("../../migrations/sql/038_source_index_visibility.surql"),
                    include_str!("../../migrations/sql/039_private_reference_fence.surql"),
                    include_str!("../../migrations/sql/043_native_read_fence.surql"),
                    include_str!("../../migrations/sql/044_source_head_semantic_epoch.surql"),
                    include_str!("../../migrations/sql/045_canonical_read_semantic_epoch.surql"),
                    include_str!("../../migrations/sql/046_source_support_index_fence.surql"),
                    include_str!("../../migrations/sql/047_historical_node_revision_lookup.surql"),
                    include_str!("../../migrations/sql/048_historical_coverage_visibility.surql"),
                ] {
                    exclusive.query_checked(sql).await?;
                }
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&"b".repeat(64), config())
                .await?;
            let base = |table, by: &str| {
                BaseFields::new(RecordId::new_v4(table), "history-test".into(), by.into())
            };
            let doc = Doc {
                base: base(TableName::Doc, "original"),
                title: "Original".into(),
                text: "Original evidence".into(),
                sidecar_text: None,
                source: None,
                media_attachments: vec![],
                rendition_key: "original".into(),
                metadata: serde_json::json!({}),
            };
            let declaration = HistoricalDocumentInput {
                legacy_doc_id: doc.base.id.clone(),
                external_source_id: "original".into(),
                original_row_sha256: "a".repeat(64),
                doc_content_sha256: original_document_content_sha256(&doc)?,
                original_text_sha256: digest(doc.text.as_bytes()),
                original_text_utf8_bytes: doc.text.len(),
                title_sha256: digest(doc.title.as_bytes()),
                security_sha256: canonical_hash(&doc.base.security),
                provenance_sha256: canonical_hash(&doc.base.provenance),
                accepted_request_fingerprint: None,
                accepted_revision: None,
            };
            let group = HistoricalSourceGroup {
                external_source_id: "original".into(),
                document_mapping_sha256: document_mapping_sha256([(
                    &declaration.legacy_doc_id,
                    declaration.original_row_sha256.as_str(),
                )])?,
                documents: vec![declaration],
            };
            let mut input = HistoricalAdoptionInput {
                source_space_id: "history-test".into(),
                space_id: "history-test".into(),
                snapshot_sha256: "b".repeat(64),
                idmap_sha256: "c".repeat(64),
                plan_id: "d".repeat(64),
                documents_sha256: jsonl_hash(
                    group
                        .documents
                        .iter()
                        .map(|d| serde_json::to_value(d).unwrap()),
                ),
                groups_sha256: jsonl_hash([serde_json::json!({
                    "external_source_id": group.external_source_id,
                    "documents": 1,
                    "document_mapping_sha256": group.document_mapping_sha256
                })]),
                groups: vec![group],
                snapshot_groups: vec![],
                quote_conversion: None,
            };
            let revision = DocRevision {
                base: base(TableName::DocRevision, "original"),
                doc: Link::new(doc.base.id.clone()),
                text: doc.text.clone(),
                text_hash: digest(doc.text.as_bytes()),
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
            let node = DocNode {
                base: base(TableName::DocNode, "original"),
                revision: Link::new(revision.base.id.clone()),
                role: NodeRole::Chunk,
                span: TextSpan::new(0, u32::try_from(doc.text.len()).unwrap()),
                node_key: "original-0".into(),
                text: None,
                parent: None,
                position: 0,
                depth: 0,
                embedding_model: None,
                collection: None,
            };
            let entity = Entity::new(
                base(TableName::Entity, "original"),
                EntityType::new("person"),
                "Only the adopted source knows this person".into(),
            );
            crate::DocRepository::new(exclusive.clone())
                .create(doc.clone())
                .await?;
            crate::DocRevisionRepository::new(exclusive.clone())
                .create(revision.clone())
                .await?;
            crate::DocNodeRepository::new(exclusive.clone())
                .create(node.clone())
                .await?;
            crate::EntityRepository::new(exclusive.clone())
                .create(entity.clone())
                .await?;
            let snapshot_row = if anchored_rel {
                let other = Entity::new(
                    base(TableName::Entity, "original-reference"),
                    EntityType::new("place"),
                    "Independent place".into(),
                );
                crate::EntityRepository::new(exclusive.clone())
                    .create(other.clone())
                    .await?;
                let rel = crate::RelRepository::new(exclusive.clone())
                    .create(Rel {
                        base: base(TableName::Rel, "retained-agent"),
                        subject: Link::new(entity.base.id.clone()),
                        object: Link::new(other.base.id.clone()),
                        rel_type: "visited".into(),
                        status: ClaimStatus::default(),
                        confidence: 0.5,
                        validity_window: None,
                        evidence: if other_evidence {
                            vec![elephant_types::records::rel::EvidenceRef {
                                assertion: Link::new(RecordId::new_v4(TableName::Assertion)),
                                span: elephant_types::records::assertion::EvidenceSpan {
                                    revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                                    node: None,
                                    start: 0,
                                    end: 1,
                                    quote_hash: digest(b"x"),
                                },
                                time_basis: elephant_types::records::rel::TimeBasis::ObservedAt,
                                time_value: Utc::now(),
                            }]
                        } else {
                            vec![]
                        },
                        temporal_audit: None,
                    })
                    .await?;
                let row = crate::historical_adoption::snapshot_graph_row(
                    CanonicalRecord::Rel(Box::new(rel)),
                    "history-test",
                )?;
                input.snapshot_groups.push(
                    crate::historical_adoption::HistoricalSnapshotGraphGroup::from_rows(
                        BTreeMap::from([(
                            row.record.base().id.clone(),
                            row.original_row_sha256.clone(),
                        )]),
                    )?,
                );
                Some(row)
            } else {
                None
            };
            let authority =
                HistoricalAdoptionRepository::new(exclusive.clone()).prepare_authority(input)?;
            let receipt = authority
                .adopt_group(
                    "original",
                    HistoricalGroupRows {
                        documents: vec![HistoricalOriginalDocument {
                            original_document: serde_json::to_value(&doc).unwrap(),
                            document: doc,
                            revision,
                            nodes: vec![node],
                            selection: None,
                            retained: vec![],
                        }],
                        original_sources: vec![],
                        graph: vec![CanonicalRecord::Entity(Box::new(entity.clone()))],
                    },
                )
                .await?;
            let rel = if let Some(row) = snapshot_row {
                let CanonicalRecord::Rel(rel) = row.record.clone() else {
                    unreachable!()
                };
                Box::pin(authority.adopt_snapshot_graph(vec![row])).await?;
                Some(*rel)
            } else {
                None
            };
            Ok((receipt, entity, rel))
        })
        .await
        .unwrap();
    (storage, directory, receipt, entity, rel)
}

async fn retract(
    storage: &StorageClient,
    source: &RecordId,
) -> StorageResult<elephant_types::publication::OperationReceipt> {
    let repository = SourcePublicationRepository::new(storage.clone());
    let head = repository
        .head("history-test", source)
        .await
        .unwrap()
        .unwrap();
    repository
        .retract(SourceMutation {
            space_id: "history-test".into(),
            source_id: source.clone(),
            expected: elephant_types::publication::SourcePrecondition::Generation(
                head.generation.clone(),
            ),
            idempotency_key: "review-a11-retract".into(),
            request_fingerprint: "review-a11-retract".into(),
            actor: "test".into(),
            authorized_document: None,
            authorized: repository
                .authorization_snapshot("history-test", source)
                .await
                .unwrap()
                .unwrap(),
        })
        .await
}

#[tokio::test]
async fn review_a11_retracting_an_adopted_source_under_an_anchor_rel_endpoint_completes() {
    Box::pin(
        review_a11_retracting_an_adopted_source_under_an_anchor_rel_endpoint_completes_scenario(),
    )
    .await;
}

async fn review_a11_retracting_an_adopted_source_under_an_anchor_rel_endpoint_completes_scenario() {
    // Both backends run before the verdict, so the report names each one.
    let mut failures = Vec::new();
    for embedded in [true, false] {
        // Control: the same adopted source without the anchor relationship.
        let (storage, _dir, receipt, _, _) = adopted_with_anchor_rel(embedded, false).await;
        let control = retract(&storage, &receipt.source_id).await;
        assert!(
            control.is_ok(),
            "R-A11 control (embedded={embedded}): the bare adopted source must retract: {:?}",
            control.err()
        );

        let (storage, _dir, receipt, entity, rel) = adopted_with_anchor_rel(embedded, true).await;
        let rel = rel.unwrap();
        assert_eq!(rel.subject.id(), &entity.base.id);
        assert!(
            Box::pin(ReadEligibility::new(storage.clone()).project(rel.clone(), &|_| true))
                .await
                .unwrap()
                .is_some(),
            "R-A11 (embedded={embedded}) precondition: the anchor relationship reads"
        );
        match retract(&storage, &receipt.source_id).await {
            Ok(receipt) => assert_eq!(
                receipt.state,
                elephant_types::publication::OperationState::Retracted
            ),
            Err(error) => failures.push(format!(
                "embedded={embedded}: retracting an adopted source whose exclusive entity is a snapshot-anchor relationship endpoint must complete; got {error:?}"
            )),
        }
    }
    assert!(failures.is_empty(), "R-A11: {failures:#?}");
}

/// The evidence-less anchor relationship follows its retracted endpoint, and
/// the recorded inverse brings both back on restore.
#[tokio::test]
async fn evidence_less_anchor_rel_follows_its_endpoint_and_restores_with_it() {
    Box::pin(evidence_less_anchor_rel_follows_its_endpoint_and_restores_with_it_scenario()).await;
}

async fn evidence_less_anchor_rel_follows_its_endpoint_and_restores_with_it_scenario() {
    for embedded in [true, false] {
        let (storage, _dir, receipt, _, rel) = adopted_with_anchor_rel(embedded, true).await;
        let rel = rel.unwrap();
        let reads = |storage: StorageClient, rel: Rel| async move {
            Box::pin(ReadEligibility::new(storage).project(rel, &|_| true))
                .await
                .unwrap()
                .is_some()
        };
        retract(&storage, &receipt.source_id).await.unwrap();
        assert!(
            !reads(storage.clone(), rel.clone()).await,
            "{embedded}: the relationship leaves with its endpoint"
        );
        let repository = SourcePublicationRepository::new(storage.clone());
        let head = repository
            .head("history-test", &receipt.source_id)
            .await
            .unwrap()
            .unwrap();
        repository
            .restore_retracted(&SourceMutation {
                space_id: "history-test".into(),
                source_id: receipt.source_id.clone(),
                expected: elephant_types::publication::SourcePrecondition::Generation(
                    head.generation,
                ),
                idempotency_key: "review-a11-restore".into(),
                request_fingerprint: "review-a11-restore".into(),
                actor: "test".into(),
                authorized_document: None,
                authorized: repository
                    .authorization_snapshot("history-test", &receipt.source_id)
                    .await
                    .unwrap()
                    .unwrap(),
            })
            .await
            .unwrap()
            .expect("recorded inverse");
        assert!(
            reads(storage.clone(), rel).await,
            "{embedded}: the relationship comes back with its endpoint"
        );
    }
}

/// Fail-closed: an anchor relationship that carries other evidence stays a
/// shared semantic dependent and still refuses the retraction.
#[tokio::test]
async fn anchor_rel_with_other_evidence_still_refuses() {
    Box::pin(anchor_rel_with_other_evidence_still_refuses_scenario()).await;
}

async fn anchor_rel_with_other_evidence_still_refuses_scenario() {
    for embedded in [true, false] {
        let (storage, _dir, receipt, _, _) =
            adopted_with_anchor_rel_evidence(embedded, true, true).await;
        let refused = retract(&storage, &receipt.source_id).await;
        assert!(
            matches!(&refused, Err(crate::StorageError::Conflict(code))
                if code == "source_erasure_shared_semantic_reference"),
            "{embedded}: {refused:?}"
        );
    }
}

/// Erasure is not changed by the relationship rule: an adopted source with
/// the anchor relationship erases, or refuses, exactly as it does without it.
/// (Both refuse today once the reservation has moved the head; see the
/// review register on erasure of imported sources.)
#[tokio::test]
async fn erasing_under_an_evidence_less_anchor_rel_matches_the_bare_source() {
    async fn erase(storage: &StorageClient, source: &RecordId) -> Result<(), String> {
        let repository = SourcePublicationRepository::new(storage.clone());
        let head = repository
            .head("history-test", source)
            .await
            .unwrap()
            .unwrap();
        repository
            .erase_live(SourceMutation {
                space_id: "history-test".into(),
                source_id: source.clone(),
                expected: elephant_types::publication::SourcePrecondition::Generation(
                    head.generation,
                ),
                idempotency_key: "review-a11-erase".into(),
                request_fingerprint: "review-a11-erase".into(),
                actor: "test".into(),
                authorized_document: None,
                authorized: repository
                    .authorization_snapshot("history-test", source)
                    .await
                    .unwrap()
                    .unwrap(),
            })
            .await
            .map(|_| ())
            .map_err(|error| format!("{error:?}"))
    }
    for embedded in [true, false] {
        let (bare, _bare_dir, bare_receipt, _, _) = adopted_with_anchor_rel(embedded, false).await;
        let expected = erase(&bare, &bare_receipt.source_id).await;
        let (storage, _dir, receipt, _, rel) = adopted_with_anchor_rel(embedded, true).await;
        let actual = erase(&storage, &receipt.source_id).await;
        eprintln!("R-A11 erase embedded={embedded} bare={expected:?} with_rel={actual:?}");
        assert_eq!(actual, expected, "{embedded}");
        if actual.is_ok() {
            assert!(crate::RelRepository::new(storage.clone())
                .get_with_deleted("history-test", &rel.unwrap().base.id)
                .await
                .unwrap()
                .is_none());
        }
    }
}

/// R-A16 layer 1: an adopted source erases completely. Its imported
/// supports are judged against the publication it had before the request
/// (the Erasing head its own reservation wrote is not that publication), so
/// the purge no longer refuses after the reservation. The same holds for a
/// retracted adopted source (the retraction's recorded head).
#[tokio::test]
async fn adopted_source_erases_completely_active_or_retracted() {
    Box::pin(adopted_source_erases_completely_active_or_retracted_scenario()).await;
}

async fn adopted_source_erases_completely_active_or_retracted_scenario() {
    async fn erase(storage: &StorageClient, source: &RecordId, key: &str) -> StorageResult<()> {
        let repository = SourcePublicationRepository::new(storage.clone());
        let head = repository
            .head("history-test", source)
            .await
            .unwrap()
            .unwrap();
        let receipt = repository
            .erase_live(SourceMutation {
                space_id: "history-test".into(),
                source_id: source.clone(),
                expected: elephant_types::publication::SourcePrecondition::Generation(
                    head.generation,
                ),
                idempotency_key: key.into(),
                request_fingerprint: key.into(),
                actor: "test".into(),
                authorized_document: None,
                authorized: repository
                    .authorization_snapshot("history-test", source)
                    .await
                    .unwrap()
                    .unwrap(),
            })
            .await?;
        assert_eq!(
            receipt.state,
            elephant_types::publication::OperationState::Erased
        );
        Ok(())
    }
    for embedded in [true, false] {
        for retracted_first in [false, true] {
            let (storage, _dir, receipt, entity, _) =
                adopted_with_anchor_rel(embedded, false).await;
            if retracted_first {
                retract(&storage, &receipt.source_id).await.unwrap();
            }
            let erased = erase(&storage, &receipt.source_id, "review-a16-erase").await;
            assert!(erased.is_ok(), "{embedded}/{retracted_first}: {erased:?}");
            assert!(storage.recovery_status().ready);
            // The adopted row goes with it, also after a retraction deleted its
            // support (the erasure starts from the support the inverse recorded).
            assert!(
                crate::EntityRepository::new(storage.clone())
                    .get_with_deleted("history-test", &entity.base.id)
                    .await
                    .unwrap()
                    .is_none(),
                "{embedded}/{retracted_first}: the adopted row is erased"
            );
            assert_eq!(
                SourcePublicationRepository::new(storage.clone())
                    .head("history-test", &receipt.source_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .lifecycle,
                elephant_types::publication::SourceVisibility::Erased
            );
        }
    }
}

/// R-A11 and R-A16 under every closure mode (see
/// `inverse_scenarios_under_every_closure_mode`).
#[tokio::test]
async fn anchor_rel_and_erasure_rules_under_every_closure_mode() {
    use crate::reference_targets::tests::with_mode;
    use crate::reference_targets::ClosureMode;
    for mode in [ClosureMode::Scan, ClosureMode::Shadow, ClosureMode::Indexed] {
        let _mode = with_mode(mode);
        Box::pin(
            review_a11_retracting_an_adopted_source_under_an_anchor_rel_endpoint_completes_scenario(
            ),
        )
        .await;
        Box::pin(evidence_less_anchor_rel_follows_its_endpoint_and_restores_with_it_scenario())
            .await;
        Box::pin(anchor_rel_with_other_evidence_still_refuses_scenario()).await;
        Box::pin(adopted_source_erases_completely_active_or_retracted_scenario()).await;
    }
}
