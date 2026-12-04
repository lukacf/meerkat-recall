//! R-O11: the recovery listing leaves out the historical import's operations.
//!
//! An imported operation stays Processing with one of the historical pending
//! codes until coverage is certified; recovery can never owe it work (it
//! settles at once, and republish refuses it). The listing must not return,
//! read or decode those rows on either backend, while every live recoverable
//! operation, and a row without a state object, still comes back.
#![allow(
    clippy::expect_used,
    reason = "Synthetic test setup and failure assertions intentionally abort on errors."
)]

use super::*;
use crate::{Repository, SpaceConfigRepository, StorageConfig};
use elephant_types::records::BaseFields;

const SPACE: &str = "recover-list";

async fn client(embedded: bool) -> StorageClient {
    let client = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new(StorageConfig::default()).await
    }
    .expect("backend");
    if !embedded {
        client
            .query_checked(include_str!(
                "../../migrations/sql/031_source_publication.surql"
            ))
            .await
            .expect("schema");
    }
    let config: SpaceConfig = serde_json::from_value(serde_json::json!({
        "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,
        "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test",
        "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
        "provenance":{},"subjects":[],"subjects_state":"complete",
        "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
    }))
    .expect("space");
    SpaceConfigRepository::new(client.clone())
        .create(config)
        .await
        .expect("space create");
    client
}

fn request(external: &str) -> AcceptSourceRevision {
    let mut source = Source::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Source),
            SPACE.into(),
            "test".into(),
        ),
        SourceType::Manual,
        format!("sha-{external}"),
    );
    source.external_id = Some(external.into());
    source.metadata = serde_json::json!({"_manual_doc":{"text":"synthetic"}});
    AcceptSourceRevision {
        source,
        revision_id: "r1".into(),
        expected: SourcePrecondition::Absent,
        idempotency_key: format!("accept-{external}"),
        request_fingerprint: format!("input-{external}"),
        reactivate: false,
        recreate_after_erasure: false,
        authorized: None,
        authorized_document: None,
    }
}

/// Rewrites an accepted operation's stored receipt; `stateless` stores the row
/// without its state object (the listing must still decode it to decide).
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn rewrite(
    client: &StorageClient,
    receipt: &OperationReceipt,
    state: OperationState,
    code: Option<&str>,
    stateless: bool,
) {
    let repository = SourcePublicationRepository::new(client.clone());
    let mut stored: StoredOperation = repository
        .read_control(OPERATION_TABLE, &receipt.operation_id, SPACE)
        .await
        .expect("read")
        .expect("operation");
    stored.receipt.state = state;
    stored.receipt.error_code = code.map(str::to_owned);
    let key = receipt.operation_id.clone();
    let source = receipt.source_id.clone();
    if let Some(store) = client.embedded_store() {
        store
            .mutate(|tx| {
                if stateless {
                    tx.upsert_extension_row(
                        OPERATION_TABLE,
                        serde_json::json!({
                            "id": format!("{OPERATION_TABLE}:{key}"),
                            "space_id": SPACE,
                            "source_id": source.to_string(),
                            "payload": encode_payload(&stored)?,
                        }),
                    )?;
                    Ok(())
                } else {
                    write_control_tx(tx, OPERATION_TABLE, &key, SPACE, &source, &stored)
                }
            })
            .await
            .expect("embedded rewrite");
    } else {
        let value = if stateless {
            crate::surreal::json_to_surreal(serde_json::json!({
                "space_id": SPACE,
                "source_id": source.to_string(),
                "payload": encode_payload(&stored).expect("payload"),
            }))
            .expect("value")
        } else {
            control_value(SPACE, &source, &stored).expect("value")
        };
        client
            .query_bind_checked(
                "UPSERT $id CONTENT $value;",
                crate::bindings! {"id" => control_thing(OPERATION_TABLE, &key), "value" => value},
            )
            .await
            .expect("native rewrite");
    }
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn the_recovery_listing_leaves_out_historical_import_operations() {
    for embedded in [false, true] {
        let client = client(embedded).await;
        let repository = SourcePublicationRepository::new(client.clone());
        let mut receipts = Vec::new();
        for index in 0..7 {
            receipts.push(
                repository
                    .accept(request(&format!("ext-{index}")))
                    .await
                    .expect("accept"),
            );
        }
        let historical = [
            "historical_embedding_coverage_pending",
            "historical_delta_adoption_pending",
            "historical_snapshot_graph_coverage_pending",
        ];
        for (receipt, code) in receipts.iter().zip(historical) {
            rewrite(
                &client,
                receipt,
                OperationState::Processing,
                Some(code),
                false,
            )
            .await;
        }
        rewrite(
            &client,
            &receipts[3],
            OperationState::Processing,
            None,
            false,
        )
        .await;
        rewrite(
            &client,
            &receipts[4],
            OperationState::FailedRetryable,
            Some("transient_failure"),
            false,
        )
        .await;
        rewrite(&client, &receipts[5], OperationState::Accepted, None, true).await;
        rewrite(
            &client,
            &receipts[6],
            OperationState::Completed,
            None,
            false,
        )
        .await;

        let listed = repository
            .recoverable_operation_receipts()
            .await
            .expect("listing");
        let mut expected: Vec<String> = receipts[3..6]
            .iter()
            .map(|receipt| receipt.operation_id.clone())
            .collect();
        expected.sort();
        assert_eq!(
            listed
                .receipts
                .iter()
                .map(|receipt| receipt.operation_id.clone())
                .collect::<Vec<_>>(),
            expected,
            "embedded={embedded}: live processing, failed_retryable and the stateless row only"
        );
        // Left out by the store itself, not decoded and then dropped.
        assert_eq!(listed.read, 3, "embedded={embedded}");
    }
}
