//! Declared legacy quote conversion at adoption, on both storage backends.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use crate::canonical_commit::CanonicalRecord;
use crate::historical_adoption::tests::{declaration, document, plan};
use crate::historical_quote_conversion::{legacy_quote_hash, LEGACY_QUOTE_CONVERSION_VERSION};
use crate::read_eligibility::ReadEligibility;
use crate::source_publication_manifest::SourcePublicationManifestRepository;
use crate::{Repository, StorageClient, StorageConfig};
use elephant_types::publication::PublicationFence;
use elephant_types::records::base::BaseFields;
use elephant_types::records::doc_node::{NodeRole, TextSpan};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::records::entity::EntityType;
use elephant_types::records::rel::{EvidenceRef, TimeBasis};
use elephant_types::records::{Assertion, Attribute, Entity};
use elephant_types::Link;

struct Outcome {
    storage: StorageClient,
    receipt: HistoricalAdoptionReceipt,
    rows: HistoricalGroupRows,
    ids: BTreeMap<&'static str, RecordId>,
    quote: String,
}

fn assertion(
    label: &str,
    revision: &DocRevision,
    node: &DocNode,
    end: usize,
    quote_hash: &str,
    entity: &Entity,
) -> Assertion {
    serde_json::from_value(serde_json::json!({
        "id": RecordId::new_v4(TableName::Assertion), "space_id":"history-test",
        "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"original-agent",
        "provenance":{},"security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
        "subject_text":"Original entity","predicate_raw":"said", "object_text":label,
        "evidence":{"revision":revision.base.id,"node":node.base.id,"start":0,"end":end,
            "quote_hash":quote_hash},
        "observed_at":Utc::now(),"asserted_at":Utc::now(),"assertion_key":label,
        "subject_entity":entity.base.id,"confidence":0.8
    }))
    .unwrap()
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn adopt(embedded: bool, root: &std::path::Path, declared: bool) -> Outcome {
    let storage = StorageClient::new_with_durability(
        StorageConfig {
            backend: if embedded {
                crate::client::StorageBackendKind::ElephantDb
            } else {
                crate::client::StorageBackendKind::SurrealDb
            },
            url: if embedded {
                "mem://".into()
            } else {
                format!("rocksdb://{}", root.join("database").display())
            },
            database: "historical_quote".into(),
            ..StorageConfig::default()
        },
        None,
        Some(root.join("journal")),
    )
    .await
    .unwrap();
    let mut original = document();
    original.base.space_id = "default".into();
    let mut input = plan(vec![declaration(&original)]);
    input.source_space_id = "default".into();
    if declared {
        input.quote_conversion = Some(LEGACY_QUOTE_CONVERSION_VERSION.into());
    }
    let digest = input.snapshot_sha256.clone();
    let bootstrap_digest = digest.clone();
    let (receipt, rows, ids, quote) = storage
        .with_transfer_barrier(&digest, move |exclusive| async move {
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
                ] {
                    exclusive.query_checked(sql).await?;
                }
            }
            exclusive.initialize_journal_identity().await?;
            HistoricalAdoptionRepository::new(exclusive.clone())
                .bootstrap_configuration(&bootstrap_digest, super::config())
                .await?;
            let raw = serde_json::to_value(&original).unwrap();
            let mut doc = original;
            doc.base.space_id = "history-test".into();
            let revision = DocRevision {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::DocRevision),
                    "history-test".into(),
                    "original-renderer".into(),
                ),
                doc: Link::new(doc.base.id.clone()),
                text: doc.text.clone(),
                text_hash: sha256(doc.text.as_bytes()),
                renderer: RendererMetadata {
                    name: "original".into(),
                    version: "legacy".into(),
                    config_hash: None,
                },
                manifest: None,
                supersedes: None,
                status: RevisionStatus::Active,
                rendered_at: Utc::now(),
            };
            let node = DocNode {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::DocNode),
                    "history-test".into(),
                    "original".into(),
                ),
                revision: Link::new(revision.base.id.clone()),
                role: NodeRole::Chunk,
                span: TextSpan::new(0, u32::try_from(doc.text.len()).unwrap()),
                node_key: "original-node".into(),
                text: None,
                parent: None,
                position: 0,
                depth: 0,
                embedding_model: None,
                collection: None,
            };
            let entity = Entity::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Entity),
                    "history-test".into(),
                    "legacy".into(),
                ),
                EntityType::new("person"),
                "Original entity".into(),
            );
            // "Original αβ": a non-ASCII quote on UTF-8 boundaries.
            let quote = doc.text.split(" evidence").next().unwrap().to_owned();
            let end = quote.len();
            let legacy = assertion(
                "legacy",
                &revision,
                &node,
                end,
                &legacy_quote_hash(&quote),
                &entity,
            );
            let modern = assertion(
                "modern",
                &revision,
                &node,
                end,
                &sha256(quote.as_bytes()),
                &entity,
            );
            let wrong = assertion(
                "wrong",
                &revision,
                &node,
                end,
                &legacy_quote_hash("Original"),
                &entity,
            );
            let attribute = Attribute {
                base: BaseFields::new(
                    RecordId::new_v4(TableName::Attribute),
                    "history-test".into(),
                    "original-agent".into(),
                ),
                subject: Link::new(entity.base.id.clone()),
                attr_type: "said".into(),
                value: elephant_types::records::attribute::Literal::String("legacy".into()),
                status: elephant_types::records::rel::ClaimStatus::default(),
                confidence: 0.8,
                validity_window: None,
                evidence: vec![EvidenceRef {
                    assertion: Link::new(legacy.base.id.clone()),
                    span: legacy.evidence.clone(),
                    time_basis: TimeBasis::ObservedAt,
                    time_value: Utc::now(),
                }],
                temporal_audit: None,
            };
            for row in [&legacy, &modern, &wrong] {
                crate::AssertionRepository::new(exclusive.clone())
                    .create(row.clone())
                    .await?;
            }
            crate::AttributeRepository::new(exclusive.clone())
                .create(attribute.clone())
                .await?;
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
            let ids = BTreeMap::from([
                ("legacy", legacy.base.id.clone()),
                ("modern", modern.base.id.clone()),
                ("wrong", wrong.base.id.clone()),
                ("attribute", attribute.base.id.clone()),
                ("entity", entity.base.id.clone()),
            ]);
            let authority =
                HistoricalAdoptionRepository::new(exclusive.clone()).prepare_authority(input)?;
            let rows = HistoricalGroupRows {
                documents: vec![HistoricalOriginalDocument {
                    document: doc,
                    original_document: raw,
                    revision,
                    nodes: vec![node],
                    selection: None,
                    retained: vec![],
                }],
                original_sources: vec![],
                graph: vec![
                    CanonicalRecord::Entity(Box::new(entity)),
                    CanonicalRecord::Assertion(Box::new(legacy)),
                    CanonicalRecord::Assertion(Box::new(modern)),
                    CanonicalRecord::Assertion(Box::new(wrong)),
                    CanonicalRecord::Attribute(Box::new(attribute)),
                ],
            };
            let receipt = authority
                .adopt_group_with_effects("hc-legacy-original", rows.clone())
                .await?
                .receipt;
            // Replay of the same group verifies the committed conversion.
            assert_eq!(
                receipt,
                authority
                    .adopt_group("hc-legacy-original", rows.clone())
                    .await?
            );
            Ok((receipt, rows, ids, quote))
        })
        .await
        .unwrap();
    Outcome {
        storage,
        receipt,
        rows,
        ids,
        quote,
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the reader through the final currentness check."
)]
#[expect(
    clippy::too_many_lines,
    reason = "Keep the complete fixture, fault controls and final assertions together."
)]
async fn check(outcome: Outcome, declared: bool) {
    let Outcome {
        storage,
        receipt,
        rows,
        ids,
        quote,
    } = outcome;
    let assertions = crate::AssertionRepository::new(storage.clone());
    let attributes = crate::AttributeRepository::new(storage.clone());
    let reader = ReadEligibility::new(storage.clone());
    let get = |label: &'static str| {
        let assertions = assertions.clone();
        let id = ids[label].clone();
        async move { assertions.get("history-test", &id).await.unwrap().unwrap() }
    };
    let original = |label: &'static str| {
        rows.graph
            .iter()
            .find_map(|record| match record {
                CanonicalRecord::Assertion(row) if row.base.id == ids[label] => {
                    Some((**row).clone())
                }
                _ => None,
            })
            .unwrap()
    };
    let converted = sha256(quote.as_bytes());
    let legacy = get("legacy").await;
    let attribute = attributes
        .get("history-test", &ids["attribute"])
        .await
        .unwrap()
        .unwrap();
    let manifest = SourcePublicationManifestRepository::new(storage.clone())
        .get(
            "history-test",
            &PublicationFence {
                source_id: receipt.source_id.clone(),
                generation: receipt.operation.source_generation.clone(),
                revision_id: receipt.accepted_revision.clone(),
                operation_id: receipt.operation.operation_id.clone(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    let proof = manifest.historical_adoption.as_ref().unwrap();
    if declared {
        // Converted in the assertion and the attribute citing it, recorded
        // with the original value, certified by the after-image fingerprint.
        assert_eq!(legacy.evidence.quote_hash, converted);
        assert_eq!(attribute.evidence[0].span, legacy.evidence);
        assert_eq!(
            proof.transformation.as_deref(),
            Some(LEGACY_QUOTE_CONVERSION_VERSION)
        );
        assert_eq!(
            proof.quote_conversions.keys().collect::<BTreeSet<_>>(),
            BTreeSet::from([&ids["legacy"], &ids["attribute"]])
        );
        assert_eq!(
            proof.quote_conversions[&ids["legacy"]][0].original,
            original("legacy").evidence.quote_hash
        );
        assert_eq!(
            proof.graph_fingerprints[&ids["legacy"]],
            CanonicalRecord::Assertion(Box::new(legacy.clone()))
                .fingerprint()
                .unwrap()
        );
        assert!(reader
            .project(legacy.clone(), &|_| true)
            .await
            .unwrap()
            .is_some());
        assert!(reader
            .project(attribute, &|_| true)
            .await
            .unwrap()
            .is_some());
        // A proof whose declaration and conversions disagree is invalid.
        let mut tampered = manifest.clone();
        tampered
            .historical_adoption
            .as_mut()
            .unwrap()
            .transformation = None;
        assert!(tampered.validate().is_err());
        let mut tampered = manifest.clone();
        tampered
            .historical_adoption
            .as_mut()
            .unwrap()
            .graph_fingerprints
            .remove(&ids["legacy"]);
        assert!(tampered.validate().is_err());
        let mut tampered = manifest.clone();
        tampered
            .historical_adoption
            .as_mut()
            .unwrap()
            .quote_conversions
            .get_mut(&ids["legacy"])
            .unwrap()[0]
            .original
            .clone_from(&converted);
        assert!(tampered.validate().is_err());
        manifest.validate().unwrap();
        // A denied evidence dependency (the revision) still refuses.
        assert!(reader
            .project(legacy.clone(), &|base: &BaseFields| {
                base.id.table() != TableName::DocRevision
            })
            .await
            .unwrap()
            .is_none());
    } else {
        // Undeclared: nothing converts at import. The read path recomputes the
        // legacy quote hash over the exact revision bytes of this historical
        // publication, so the row and the attribute citing it still read.
        assert_eq!(legacy.evidence, original("legacy").evidence);
        assert!(proof.transformation.is_none() && proof.quote_conversions.is_empty());
        assert!(reader
            .project(legacy.clone(), &|_| true)
            .await
            .unwrap()
            .is_some());
        assert!(reader
            .project(attribute, &|_| true)
            .await
            .unwrap()
            .is_some());
    }
    // Modern unchanged and current; a wrong legacy value kept and refused.
    let modern = get("modern").await;
    assert_eq!(modern.evidence, original("modern").evidence);
    assert!(reader.project(modern, &|_| true).await.unwrap().is_some());
    let wrong = get("wrong").await;
    assert_eq!(wrong.evidence, original("wrong").evidence);
    assert!(reader.project(wrong, &|_| true).await.unwrap().is_none());
    reader.verify_current().await.unwrap();
    drop(reader);
    if declared {
        // A converted row changed after adoption no longer matches its proof.
        let mut stale = legacy;
        stale.object_text = Some("changed after adoption".into());
        assert!(ReadEligibility::new(storage.clone())
            .project(stale, &|_| true)
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn declared_legacy_quote_conversion_on_the_embedded_backend() {
    for declared in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let outcome = Box::pin(adopt(true, directory.path(), declared)).await;
        Box::pin(check(outcome, declared)).await;
    }
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn declared_legacy_quote_conversion_on_the_native_backend() {
    for declared in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let outcome = Box::pin(adopt(false, directory.path(), declared)).await;
        Box::pin(check(outcome, declared)).await;
    }
}
