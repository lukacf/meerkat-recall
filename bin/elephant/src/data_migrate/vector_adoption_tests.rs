#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use crate::data_migrate::source_spool::SourceSpool;
use crate::data_migrate::streaming::integration_tests::{planner_fixture_variant, write_config};
use crate::data_migrate::streaming::TransferTuning;
use elephant_storage::canonical_extension::{NativeExtensionValue as Native, NativeQueryValue};
use elephant_storage::historical_vector_adoption::{
    self as adoption, AttestedTarget, CorpusBinding, ProducerRecipe, RecipeAttestation,
};
use elephant_storage::{StorageClient, StorageError};
use std::path::Path;

/// The fixture space with an exact-text profile for the fixture's preserved
/// vector model and dimensions.
fn write_exact_config(root: &Path) -> std::path::PathBuf {
    let path = write_config(root);
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let profile = &mut config["body"]["processing"]["profiles"]["embedding"];
    profile["model"] = "legacy-fixture".into();
    profile["preprocessing"] = "text-v1".into();
    config["body"]["processing"]["bindings"]["reindex_embedding"] =
        serde_json::json!({"id":"reindex","profile_id":"embedding","revoked":false});
    config["body"]["embedding_model"] = "legacy-fixture".into();
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    path
}

struct Transfer {
    client: StorageClient,
    report: serde_json::Value,
    plan: std::path::PathBuf,
    config: std::path::PathBuf,
}

/// The attestation the fixture corpus and its text-v1 profile satisfy.
fn fixture_attestation(corpus: CorpusBinding) -> RecipeAttestation {
    RecipeAttestation {
        format: adoption::ATTESTATION_FORMAT.into(),
        corpus,
        producer: ProducerRecipe {
            name: "fixture-producer".into(),
            versions: vec!["fixture-v1".into()],
            input: adoption::PRODUCER_INPUT_RULE.into(),
            provider: "openai".into(),
            endpoint: "https://example.test/v1".into(),
            model: "legacy-fixture".into(),
            dimensions: 3,
            max_unshortened_input_bytes: 8192,
        },
        target: AttestedTarget {
            provider: "openai".into(),
            endpoint: "https://example.test/v1".into(),
            model: "legacy-fixture".into(),
            model_version: "fixture-v1".into(),
            dimensions: 3,
            preprocessing: "text-v1".into(),
        },
        basis: "synthetic fixture".into(),
    }
}

/// Transfer the planner fixture (`node_text` on the embedded node, a
/// tombstoned preserved vector when `vector_deleted`) with the attestation
/// `attest` returns for the actual corpus.
async fn transfer_variant(
    root: &Path,
    config: &Path,
    node_text: Option<&str>,
    vector_deleted: bool,
    attest: impl FnOnce(CorpusBinding) -> Option<RecipeAttestation>,
) -> Transfer {
    let plan = planner_fixture_variant(root, "native", node_text, vector_deleted);
    transfer_plan(root, &plan, config, "", attest).await
}

/// Transfer `plan` into a fresh target; `tag` keeps the scratch, report and
/// ledger files of several transfers of one plan apart.
async fn transfer_plan(
    root: &Path,
    plan: &Path,
    config: &Path,
    tag: &str,
    attest: impl FnOnce(CorpusBinding) -> Option<RecipeAttestation>,
) -> Transfer {
    let scratch = root.join(format!("{tag}checks.sqlite"));
    let report = root.join(format!("{tag}report.json"));
    let receipts = root.join(format!("{tag}adoption.jsonl"));
    let spool = SourceSpool::open(plan, &scratch).unwrap();
    let attestation = attest(CorpusBinding {
        source_sha256: spool.source_sha256.clone(),
        plan_id: spool.plan_id.clone(),
        inventory_sha256: spool.inventory_sha256.clone(),
    });
    let adoption = crate::data_migrate::historical_adopt::prepare(
        &spool,
        plan,
        config,
        &root.join(format!("{tag}adoption.sqlite")),
    )
    .unwrap();
    let digest = spool.source_sha256.clone();
    let client = StorageClient::new_memory().await.unwrap();
    let saved = report.clone();
    let tuning = TransferTuning {
        bulk: true,
        parallelism: 3,
        vector_attestation: attestation.map(std::sync::Arc::new),
        ..TransferTuning::default()
    };
    client
        .with_transfer_barrier(&digest, move |exclusive| async move {
            Box::pin(crate::data_migrate::streaming::copy_with_proof(
                &spool, &exclusive, &scratch, &report, adoption, &receipts, None, tuning,
            ))
            .await
            .map_err(|e| StorageError::DataIntegrityError(format!("{e:#}")))
        })
        .await
        .unwrap();
    Transfer {
        client,
        report: serde_json::from_slice(&std::fs::read(saved).unwrap()).unwrap(),
        plan: plan.to_owned(),
        config: config.to_owned(),
    }
}

async fn transfer(root: &Path, config: &Path, attested: bool) -> Transfer {
    transfer_variant(root, config, None, false, |corpus| {
        attested.then(|| fixture_attestation(corpus))
    })
    .await
}

async fn rows(client: &StorageClient, table: &str) -> Vec<Native> {
    let mut response = client
        .query_checked(&format!("SELECT * FROM `{table}`"))
        .await
        .unwrap();
    let value: NativeQueryValue = response.take(0).unwrap();
    let Native::Array(rows) = value.into_inner() else {
        panic!("rows");
    };
    rows.0
}

/// Every preserved-vector (plain model) partition and its rows.
async fn legacy_rows(client: &StorageClient) -> Vec<(String, Vec<Native>)> {
    let mut out = Vec::new();
    for table in client.list_tables().await.unwrap() {
        let Ok(key) = elephant_embeddings::PartitionKey::from_table_name(&table) else {
            continue;
        };
        if !key.model.starts_with("recall:") {
            out.push((table.clone(), rows(client, &table).await));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// A refused adoption (of the whole step, or of every vector) writes nothing:
/// no governed serving partition or row, no ledger entry, an empty serving
/// section, and the legacy partitions hold exactly the rows a transfer of the
/// same plan without any attestation leaves.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn assert_nothing_adopted(transfer: &Transfer, root: &Path, case: &str) {
    let section = &transfer.report["vector_adoption"];
    assert_eq!(
        section["adopted_vectors"].as_u64().unwrap_or(0),
        0,
        "{case}"
    );
    for table in transfer.client.list_tables().await.unwrap() {
        if let Ok(key) = elephant_embeddings::PartitionKey::from_table_name(&table) {
            assert!(
                !key.model.starts_with("recall:"),
                "{case}: serving partition {table}"
            );
        }
    }
    assert!(
        section["serving_partitions"]
            .as_object()
            .is_none_or(serde_json::Map::is_empty),
        "{case}"
    );
    assert!(
        std::fs::read(root.join("report.vector-adoption.jsonl"))
            .map_or(true, |ledger| ledger.is_empty()),
        "{case}: ledger entries"
    );
    let baseline = transfer_plan(root, &transfer.plan, &transfer.config, "baseline-", |_| {
        None
    })
    .await;
    assert_eq!(baseline.report["vector_adoption"]["state"], "not_adopted");
    let legacy = legacy_rows(&transfer.client).await;
    assert!(!legacy.is_empty(), "{case}: no legacy partition");
    assert_eq!(
        legacy,
        legacy_rows(&baseline.client).await,
        "{case}: legacy rows"
    );
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn preserved_vectors_are_adopted_verified_and_found_by_governed_search() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let config = write_exact_config(root);
    let transfer = transfer(root, &config, true).await;
    let section = &transfer.report["vector_adoption"];
    assert_eq!(section["state"], "adopted_serving_vectors_verified");
    assert_eq!(section["provider_calls"], 0);
    assert_eq!(section["preserved_vectors"], 1);
    assert_eq!(section["adopted_vectors"], 1);
    assert_eq!(section["verification"]["index_verified"], 1);
    assert_eq!(section["verification"]["fields_verified"], 1);
    assert!(section["verification"]["probes"].as_u64().unwrap() >= 1);
    let cells = section["cross_tab"].as_array().unwrap();
    assert_eq!(
        cells
            .iter()
            .map(|c| c["count"].as_u64().unwrap())
            .sum::<u64>(),
        1
    );
    assert_eq!(cells[0]["outcome"], "adopted");
    assert_eq!(cells[0]["revision"], "current");
    assert_eq!(
        section["stored_configuration_at_adoption"]["partition"]["preprocessing"],
        "text-v1"
    );

    // The ledger on disk is the digest the report binds.
    let ledger = std::fs::read(root.join("report.vector-adoption.jsonl")).unwrap();
    assert_eq!(
        section["ledger"]["sha256"],
        elephant_storage::digest::sha256_hex(&ledger)
    );
    let entry: serde_json::Value = serde_json::from_slice(&ledger[..ledger.len() - 1]).unwrap();

    // The legacy row is unchanged; the serving row carries the same vector,
    // the active governed model and a provenance step naming the legacy row.
    let legacy_table = section["legacy_partitions"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let serving_table = section["serving_partitions"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let legacy = rows(&transfer.client, &legacy_table).await;
    let serving = rows(&transfer.client, &serving_table).await;
    assert_eq!((legacy.len(), serving.len()), (1, 1));
    let (Native::Object(legacy), Native::Object(serving)) = (&legacy[0], &serving[0]) else {
        panic!("objects");
    };
    assert_eq!(legacy.get("model"), Some(&Native::from("legacy-fixture")));
    assert_eq!(legacy.get("vector"), serving.get("vector"));
    assert_eq!(legacy.get("node"), serving.get("node"));
    for field in ["space_id", "dims", "vector_norm"] {
        assert_eq!(legacy.get(field), serving.get(field), "{field}");
    }
    // Base fields follow the live node, as the reindex writer copies them.
    let node = rows(&transfer.client, "doc_node")
        .await
        .into_iter()
        .find(|row| matches!(row, Native::Object(o) if o.get("id") == serving.get("node")))
        .unwrap();
    let Native::Object(node) = node else {
        panic!("node");
    };
    for field in ["security", "subjects", "subjects_state", "created_at"] {
        assert_eq!(node.get(field), serving.get(field), "{field}");
    }
    let Some(Native::Strand(model)) = serving.get("model") else {
        panic!("model");
    };
    assert!(model.0.starts_with("recall:"));
    let rendered = serving.get("provenance").unwrap().to_string();
    assert!(rendered.contains("historical_vector_adoption"));
    assert!(rendered.contains(entry["legacy"].as_str().unwrap()));

    // Governed search with the query profile's policy finds the adopted node.
    let partition: elephant_types::provider_binding::VectorPartition = serde_json::from_value(
        section["stored_configuration_after_verification"]["partition"].clone(),
    )
    .unwrap();
    let policy = elephant_embeddings::governed::policy_for_partition(&partition).unwrap();
    let keys = elephant_embeddings::discover_accessible_partition_keys(
        &transfer.client.list_tables().await.unwrap(),
        &policy,
        &[("fixture-policy".to_owned(), 0)],
        "default",
        0,
    );
    assert_eq!(
        keys.iter()
            .map(elephant_embeddings::PartitionKey::table_name)
            .collect::<Vec<_>>(),
        [serving_table]
    );
    let hits = elephant_storage::NodeEmbeddingRepository::new(
        transfer.client.clone(),
        elephant_embeddings::PartitionManager::new(),
    )
    .search_partition(
        &keys[0],
        "household",
        &[0.1_f32, -0.0_f32, f32::from_bits(1)],
        3,
        None,
        false,
    )
    .await
    .unwrap();
    assert_eq!(hits[0].node_id.to_string(), entry["node"].as_str().unwrap());
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_profile_that_does_not_embed_exact_text_adopts_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let config = write_config(root);
    let transfer = transfer(root, &config, true).await;
    let section = &transfer.report["vector_adoption"];
    assert_eq!(section["state"], "not_adopted");
    assert!(section["reason"].as_str().unwrap().contains("text-full-v2"));
    assert_nothing_adopted(&transfer, root, "text-full-v2").await;
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn without_an_attestation_nothing_is_adopted() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let config = write_exact_config(root);
    let refused = transfer(root, &config, false).await;
    let section = &refused.report["vector_adoption"];
    assert_eq!(section["state"], "not_adopted");
    assert!(section["reason"].as_str().unwrap().contains("opt-in"));
    assert!(section["attestation"].is_null());
    assert_nothing_adopted(&refused, root, "no attestation").await;
    // An adopting transfer of the same plan keeps the same legacy rows.
    let adopting = transfer_plan(root, &refused.plan, &config, "adopting-", |corpus| {
        Some(fixture_attestation(corpus))
    })
    .await;
    assert_eq!(adopting.report["vector_adoption"]["adopted_vectors"], 1);
    assert_eq!(
        legacy_rows(&refused.client).await,
        legacy_rows(&adopting.client).await
    );
}

/// Each premise of the attestation must hold; any mismatch keeps only the
/// original rows.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_mismatched_attestation_adopts_nothing() {
    type Edit = fn(&mut RecipeAttestation);
    let cases: [(&str, Edit, &str); 5] = [
        (
            "model_version",
            |a| a.target.model_version = "fixture-v2".into(),
            "another target recipe",
        ),
        (
            "recipe",
            |a| a.producer.input = "summary_text".into(),
            "unknown producer input rule",
        ),
        (
            "producer_model",
            |a| a.producer.model = "other-model".into(),
            "producer request differs",
        ),
        (
            "corpus",
            |a| a.corpus.plan_id = "0".repeat(64),
            "another corpus",
        ),
        (
            "source",
            |a| a.corpus.source_sha256 = "1".repeat(64),
            "another corpus",
        ),
    ];
    for (name, edit, reason) in cases {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let config = write_exact_config(root);
        let transfer = transfer_variant(root, &config, None, false, |corpus| {
            let mut attestation = fixture_attestation(corpus);
            edit(&mut attestation);
            Some(attestation)
        })
        .await;
        let section = &transfer.report["vector_adoption"];
        assert_eq!(section["state"], "not_adopted", "{name}");
        assert!(
            section["reason"].as_str().unwrap().contains(reason),
            "{name}: {}",
            section["reason"]
        );
        assert!(section["attestation"]["sha256"].is_string(), "{name}");
        assert_nothing_adopted(&transfer, root, name).await;
    }
}

/// A node whose own text differs from its span was embedded from that text;
/// its vector is not adopted. Equal text is adopted.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_differing_node_text_override_is_not_adopted() {
    let fixture: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../scripts/migration/fixtures/python-raw-documents-v1.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let span_text = fixture["cases"][0]["original"]["text"]
        .as_str()
        .unwrap()
        .to_owned();
    for (text, adopted) in [
        ("a different override", 0),
        ("", 0),
        (span_text.as_str(), 1),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let config = write_exact_config(root);
        let transfer = transfer_variant(root, &config, Some(text), false, |corpus| {
            Some(fixture_attestation(corpus))
        })
        .await;
        let section = &transfer.report["vector_adoption"];
        assert_eq!(section["adopted_vectors"], adopted, "{text}");
        let outcomes: Vec<_> = section["cross_tab"]
            .as_array()
            .unwrap()
            .iter()
            .map(|cell| cell["outcome"].as_str().unwrap().to_owned())
            .collect();
        let expected = if adopted == 1 {
            "adopted"
        } else {
            "input_override_differs"
        };
        assert_eq!(outcomes, [expected], "{text}");
        if adopted == 0 {
            assert_nothing_adopted(&transfer, root, text).await;
        }
    }
}

/// A tombstoned preserved vector never becomes a live serving row; the same
/// live vector is adopted. The tombstoned original row is kept unchanged.
#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_tombstoned_preserved_vector_is_never_served() {
    for deleted in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let config = write_exact_config(root);
        let transfer = transfer_variant(root, &config, None, deleted, |corpus| {
            Some(fixture_attestation(corpus))
        })
        .await;
        let section = &transfer.report["vector_adoption"];
        let cells = section["cross_tab"].as_array().unwrap();
        assert_eq!(cells.len(), 1);
        if deleted {
            assert_eq!(section["adopted_vectors"], 0);
            assert_eq!(cells[0]["outcome"], "vector_tombstoned");
            assert_eq!(
                section["remainder"]["nodes_to_embed"]["vector_tombstoned"],
                1
            );
            assert_nothing_adopted(&transfer, root, "tombstoned").await;
            let legacy = section["legacy_partitions"]
                .as_object()
                .unwrap()
                .keys()
                .next()
                .unwrap();
            let Native::Object(row) = &rows(&transfer.client, legacy).await[0] else {
                panic!("legacy row");
            };
            assert!(!matches!(row.get("deleted_at"), None | Some(Native::None)));
        } else {
            assert_eq!(section["adopted_vectors"], 1);
            assert_eq!(cells[0]["outcome"], "adopted");
        }
    }
}

fn ledger_entry(root: &Path) -> serde_json::Value {
    let ledger = std::fs::read(root.join("report.vector-adoption.jsonl")).unwrap();
    serde_json::from_slice(&ledger[..ledger.len() - 1]).unwrap()
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_rebuild_keeps_only_a_verified_adoption_row() {
    use elephant_storage::historical_vector_adoption::kept_adopted_vectors;
    use elephant_storage::Repository;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let config = write_exact_config(root);
    let transfer = transfer(root, &config, true).await;
    let section = &transfer.report["vector_adoption"];
    let model = section["stored_configuration_at_adoption"]["model"]
        .as_str()
        .unwrap()
        .to_owned();
    let adoption_id = section["adoption_id"].as_str().unwrap().to_owned();
    let entry = ledger_entry(root);
    let node_id: elephant_types::RecordId = entry["node"].as_str().unwrap().parse().unwrap();
    let node = elephant_storage::DocNodeRepository::new(transfer.client.clone())
        .get("household", &node_id)
        .await
        .unwrap()
        .unwrap();
    let revision = elephant_storage::DocRevisionRepository::new(transfer.client.clone())
        .get("household", node.revision.id())
        .await
        .unwrap()
        .unwrap();
    let text = revision.text[node.span.start as usize..node.span.end as usize].to_owned();
    let kept = kept_adopted_vectors(&transfer.client, &model, &[(node.clone(), text.clone())])
        .await
        .unwrap();
    assert_eq!(kept.get(&node.base.id), Some(&adoption_id));
    // An input over the bound, another model, or a changed serving vector is
    // not kept; the rebuild embeds that node.
    assert!(kept_adopted_vectors(
        &transfer.client,
        &model,
        &[(node.clone(), "x".repeat(8193))]
    )
    .await
    .unwrap()
    .is_empty());
    // Another input than the one the row was adopted for is not kept.
    assert!(kept_adopted_vectors(
        &transfer.client,
        &model,
        &[(node.clone(), format!("{text} "))]
    )
    .await
    .unwrap()
    .is_empty());
    // A node whose own text differs from the input is not kept.
    let mut overridden = node.clone();
    overridden.text = Some("a different override".into());
    assert!(
        kept_adopted_vectors(&transfer.client, &model, &[(overridden, text.clone())])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(kept_adopted_vectors(
        &transfer.client,
        "legacy-fixture",
        &[(node.clone(), text.clone())]
    )
    .await
    .unwrap()
    .is_empty());
    let serving = elephant_storage::canonical_extension::parse_record_identity(
        entry["serving"].as_str().unwrap(),
    )
    .unwrap();
    // The adoption identity is rejoined at reuse: another valid attestation
    // digest, a malformed digest, another adoption id (run and recipe step
    // alike), another corpus, or a missing corpus step is not kept. Each
    // tampering is undone before the next; the originals stay intact.
    let legacy_before = legacy_rows(&transfer.client).await;
    let bind = |pairs: &[(&str, Native)]| {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .chain([("id".to_owned(), Native::from(serving.clone()))])
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let original = rows(&transfer.client, &serving.tb)
        .await
        .into_iter()
        .find_map(|row| match row {
            Native::Object(row) if row.get("id") == Some(&Native::from(serving.clone())) => {
                row.get("provenance").cloned()
            }
            _ => None,
        })
        .unwrap();
    // The position of the named step in the adopted row's chain.
    let position = |step: &str| {
        let Native::Object(provenance) = &original else {
            panic!("provenance");
        };
        let Some(Native::Array(chain)) = provenance.get("chain") else {
            panic!("chain");
        };
        chain
            .iter()
            .position(|item| {
                matches!(item, Native::Object(o) if o.get("step") == Some(&Native::from(step)))
            })
            .unwrap()
    };
    let set = |step: &str, field: &str| {
        format!(
            "UPDATE $id SET provenance.chain[{}].{field} = $value",
            position(step)
        )
    };
    let value = |value: &str| bind(&[("value", Native::from(value))]);
    let other_id = "00000000-0000-5000-8000-000000000000";
    let mut another_id = value(other_id);
    another_id.insert(
        "run".to_owned(),
        Native::from(format!("{}:{other_id}", adoption::PROVENANCE_STEP).as_str()),
    );
    let tamperings: Vec<(&str, String, std::collections::BTreeMap<String, Native>)> = vec![
        (
            "another valid attestation digest",
            set(adoption::RECIPE_STEP, "input"),
            value(&format!("sha256:{}", "a".repeat(64))),
        ),
        (
            "an empty digest",
            set(adoption::RECIPE_STEP, "input"),
            value("sha256:"),
        ),
        (
            "a malformed digest",
            set(adoption::RECIPE_STEP, "input"),
            value(&format!("sha256:{}", "A".repeat(64))),
        ),
        (
            "another adoption id",
            format!(
                "{}; UPDATE $id SET provenance.run_id = $run",
                set(adoption::RECIPE_STEP, "output")
            ),
            another_id,
        ),
        (
            "another corpus",
            set(adoption::CORPUS_STEP, "output"),
            value(&format!("other-plan {}", "b".repeat(64))),
        ),
        (
            "no corpus step",
            format!(
                "UPDATE $id SET provenance.chain = array::remove(provenance.chain, {})",
                position(adoption::CORPUS_STEP)
            ),
            bind(&[]),
        ),
    ];
    for (case, query, bindings) in tamperings {
        transfer
            .client
            .query_bind_checked(&query, bindings)
            .await
            .unwrap();
        let tampered = rows(&transfer.client, &serving.tb)
            .await
            .into_iter()
            .find_map(|row| match row {
                Native::Object(row) => row.get("provenance").cloned(),
                _ => None,
            });
        assert_ne!(tampered.as_ref(), Some(&original), "{case}: not applied");
        assert!(
            kept_adopted_vectors(&transfer.client, &model, &[(node.clone(), text.clone())])
                .await
                .unwrap()
                .is_empty(),
            "{case}"
        );
        transfer
            .client
            .query_bind_checked(
                "UPDATE $id SET provenance = $original",
                bind(&[("original", original.clone())]),
            )
            .await
            .unwrap();
        assert_eq!(
            kept_adopted_vectors(&transfer.client, &model, &[(node.clone(), text.clone())])
                .await
                .unwrap()
                .get(&node.base.id),
            Some(&adoption_id),
            "{case}: restored"
        );
        assert_eq!(legacy_rows(&transfer.client).await, legacy_before, "{case}");
    }
    transfer
        .client
        .query_bind_checked(
            "UPDATE $id SET vector = [0.5f, 0.5f, 0.5f]",
            std::collections::BTreeMap::from([("id".to_owned(), Native::from(serving))]),
        )
        .await
        .unwrap();
    assert!(
        kept_adopted_vectors(&transfer.client, &model, &[(node, text)])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve original repository and guard lifetimes through the complete operation and assertions."
)]
async fn a_keep_adopted_rebuild_records_what_it_embedded_kept_and_skipped() {
    use elephant_storage::{ReindexPageCounts, SpaceConfigRepository};
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let config = write_exact_config(root);
    let transfer = transfer(root, &config, true).await;
    let adoption_id = transfer.report["vector_adoption"]["adoption_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let configs = SpaceConfigRepository::new(transfer.client.clone());
    let current = configs.get_by_space_id("household").await.unwrap().unwrap();
    let kept = ReindexPageCounts {
        embedded: 1,
        adopted: 1,
        skipped_inexact: 2,
        adoption_ids: std::collections::BTreeSet::from([adoption_id.clone()]),
        ..ReindexPageCounts::default()
    };
    // An ordinary rebuild cannot record kept vectors.
    let plain = configs
        .rebuild_active_embedding_profile(&current, "embedding")
        .await
        .unwrap();
    assert!(configs
        .record_embedding_reindex_page_counts(&plain, None, &kept, true, None)
        .await
        .is_err());
    let cancelled = configs.cancel_embedding_reindex(&plain).await.unwrap();
    let staged = configs
        .rebuild_active_embedding_profile_keeping_adopted(&cancelled, "embedding")
        .await
        .unwrap();
    let nodes = configs
        .record_embedding_reindex_page_counts(&staged, None, &kept, true, None)
        .await
        .unwrap();
    // Entities are never kept: the entity scan refuses kept counts.
    assert!(configs
        .record_embedding_reindex_page_counts(&nodes, None, &kept, true, None)
        .await
        .is_err());
    let entities = configs
        .record_embedding_reindex_page(&nodes, None, 1, true)
        .await
        .unwrap();
    let reindex_id = entities
        .processing
        .as_ref()
        .unwrap()
        .pending_reindex
        .as_ref()
        .unwrap()
        .id
        .clone();
    let activated = configs
        .activate_embedding_reindex(&entities, &reindex_id)
        .await
        .unwrap();
    let coverage = activated
        .processing
        .unwrap()
        .completed_embedding_reindex
        .unwrap()
        .coverage
        .unwrap();
    assert_eq!(
        (
            coverage.embedded_nodes,
            coverage.adopted_nodes,
            coverage.skipped_inexact_nodes,
            coverage.embedded_entities
        ),
        (1, 1, 2, 1)
    );
    assert_eq!(
        coverage.adoption_ids,
        std::collections::BTreeSet::from([adoption_id])
    );
}
