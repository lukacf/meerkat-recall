//! An accepted A -> B -> A content cycle gets a new head generation, so a
//! read fence that observed the first A fails at its final check.
#![allow(clippy::unwrap_used)]
use super::*;
use crate::read_eligibility::ReadEligibility;
use crate::Repository;

const SPACE: &str = "household";

fn with_text(source: &Source, text: &str) -> Source {
    let mut input = source.clone();
    let mut template = input.manual_doc_template().unwrap().unwrap();
    template.text = text.into();
    input.hash = format!("hash-{text}");
    input.set_manual_doc_template(&template).unwrap();
    input
}

#[tokio::test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep fixture clients and guards alive through assertions and scope teardown."
)]
async fn an_accepted_a_b_a_cycle_fails_the_final_check() {
    for embedded in [true, false] {
        let storage = Box::pin(super::tests::backend(embedded)).await;
        let first = Box::pin(PreparedSourceIntake::prepare(
            &storage,
            super::tests::source(SPACE, "A"),
            IntakeControl::default(),
        ))
        .await
        .unwrap();
        let first = Box::pin(first.accept(&storage)).await.unwrap();
        let live =
            Box::pin(SourceRepository::new(storage.clone()).get(SPACE, &first.source.base.id))
                .await
                .unwrap()
                .unwrap();
        let reader = ReadEligibility::new(storage.clone());
        // Observes the head (and envelope) of the first A.
        reader.source(&live, &|_| true).await.unwrap();
        let second = Box::pin(PreparedSourceIntake::prepare(
            &storage,
            with_text(&first.source, "B"),
            IntakeControl {
                revision_id: Some("revision-b".into()),
                idempotency_key: Some("to-b".into()),
                expected_generation: Some(first.publication.generation.clone()),
                decision: None,
            },
        ))
        .await
        .unwrap();
        let second = Box::pin(second.accept(&storage)).await.unwrap();
        let third = Box::pin(PreparedSourceIntake::prepare(
            &storage,
            first.source.clone(),
            IntakeControl {
                // The immutable revision of the first A, reused.
                revision_id: Some(first.publication.revision_id.clone()),
                idempotency_key: Some("back-to-a".into()),
                expected_generation: Some(second.publication.generation.clone()),
                decision: None,
            },
        ))
        .await
        .unwrap();
        let third = Box::pin(third.accept(&storage)).await.unwrap();
        assert_eq!(
            third.publication.revision_id, first.publication.revision_id,
            "same content as A"
        );
        assert_ne!(third.publication.generation, first.publication.generation);
        let error = reader.verify_current().await.unwrap_err().to_string();
        assert!(error.contains("changed during read"), "{error}");
    }
}
