//! R-D05: the REST surface reports records a read withheld on their own
//! integrity verdicts; any other projection error still fails the read.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use axum::{body::Body, http::Request, routing::get, Router};
use elephant_storage::StorageError;
use elephant_types::{RecordId, TableName};
use tower::ServiceExt;

fn record() -> BaseFields {
    BaseFields::new(
        RecordId::new_v4(TableName::Entity),
        "withheld".into(),
        "fixture".into(),
    )
}

async fn header_after(withholds: usize) -> Option<String> {
    let app = Router::new()
        .route(
            "/",
            get(move || async move {
                for _ in 0..withholds {
                    withhold_on_integrity(
                        StorageError::DataIntegrityError(
                            elephant_storage::read_eligibility::RECORD_INTEGRITY_VERDICTS[0].into(),
                        ),
                        "rest",
                        &record(),
                    )
                    .unwrap();
                }
                "page"
            }),
        )
        .layer(axum::middleware::from_fn(integrity_withheld_header));
    let response = app
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    response
        .headers()
        .get(INTEGRITY_WITHHELD_HEADER)
        .map(|value| value.to_str().unwrap().to_owned())
}

#[tokio::test]
async fn withheld_records_are_counted_in_the_response_header() {
    assert_eq!(header_after(0).await, None);
    assert_eq!(header_after(2).await.as_deref(), Some("2"));
}

#[test]
fn only_an_integrity_verdict_is_withheld() {
    let before = elephant_storage::read_eligibility::integrity_withheld_total();
    for verdict in elephant_storage::read_eligibility::RECORD_INTEGRITY_VERDICTS {
        assert!(withhold_on_integrity(
            StorageError::DataIntegrityError(verdict.into()),
            "rest",
            &record()
        )
        .is_ok());
    }
    assert!(elephant_storage::read_eligibility::integrity_withheld_total() >= before + 3);
    // A store-wide integrity failure (a missing fence migration fails every
    // support read) is not a per-record verdict.
    for error in [
        StorageError::DataIntegrityError("source support index fence invalid".into()),
        StorageError::Conflict("fence".into()),
        StorageError::QueryError("store".into()),
    ] {
        assert!(withhold_on_integrity(error, "rest", &record()).is_err());
    }
}
