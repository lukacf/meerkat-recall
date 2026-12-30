use super::*;
use elephant_storage::reference_targets::{closure_mode, rebuild, ClosureMode};
use elephant_storage::{EventRepository, WorkRunRepository};
use elephant_types::records::Event;

#[derive(Clone, Copy)]
enum Case {
    Retired,
    Live,
    OtherReference,
}

#[tokio::test]
async fn run_tombstones_do_not_block_a_later_audience_change() -> anyhow::Result<()> {
    for embedded in [true, false] {
        Box::pin(shared_run(embedded, Case::Retired)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn run_tombstone_exception_preserves_live_and_other_reference_refusals() -> anyhow::Result<()>
{
    for embedded in [true, false] {
        for case in [Case::Live, Case::OtherReference] {
            Box::pin(shared_run(embedded, case)).await?;
        }
    }
    Ok(())
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the fixture and its repository handles alive through all assertions"
)]
async fn shared_run(embedded: bool, case: Case) -> anyhow::Result<()> {
    const REFUSAL: &str = "source_erasure_unresolved_shared_support";
    let storage = Box::pin(fixture(embedded)).await?;
    let (notes, finalizers) = Box::pin(stage_finalizers(&storage, 2, true)).await;
    let [a, b] = notes.as_slice() else {
        unreachable!()
    };
    let mut shared = None;
    for item in finalizers {
        Box::pin(dispatch(&storage, &item)).await?;
        if elephant_pipeline::source_queue::publication_from_work(&item)?.as_ref() == Some(a) {
            let runs = WorkRunRepository::new(storage.clone())
                .find_by_work_item(&item.base.id)
                .await?;
            assert_eq!(runs.len(), 1);
            shared = Some(runs[0].base.id.clone());
        }
    }
    let run = shared.expect("A's finalizer");
    let assertions = AssertionRepository::new(storage.clone());
    let events = EventRepository::new(storage.clone());
    let sources = SourcePublicationRepository::new(storage.clone());
    let mut ids = Vec::new();
    for i in 0..3 {
        let mut claim = employment_claim();
        claim.assertion_key = format!("employment-{i}");
        claim.base.provenance.sources = vec![b.source_id.clone()];
        claim.base.provenance.run_id = Some(run.to_string());
        claim.base.provenance.work_run_id = Some(run.clone());
        let claim = assertions.create(claim).await?;
        let mut event = Event::new(
            base(TableName::Event),
            format!("Meeting {i}"),
            vec![Link::new(claim.base.id.clone())],
            vec![Link::new(b.source_id.clone())],
        )?;
        event.base.provenance = claim.base.provenance.clone();
        if i == 2 && matches!(case, Case::OtherReference) {
            event.metadata = serde_json::json!({"origin": run.to_string()});
        }
        let event = events.create(event).await?;
        ids.push((claim.base.id, event.base.id));
    }
    if !embedded && closure_mode() == ClosureMode::Indexed {
        assert!(Box::pin(rebuild(&storage)).await?.is_some());
    }
    if !matches!(case, Case::Live) {
        Box::pin(replace(&storage, b, None)).await?;
    }
    let mut before = Vec::new();
    for (claim, event) in &ids {
        let assertion = assertions.get_with_deleted(SPACE, claim).await?.unwrap();
        let event = events.get_with_deleted(SPACE, event).await?.unwrap();
        for row in [&assertion.base, &event.base] {
            assert_eq!(row.deleted_at.is_some(), !matches!(case, Case::Live));
            assert_eq!(row.provenance.work_run_id.as_ref(), Some(&run));
            assert!(sources.support_for_record(SPACE, &row.id).await?.is_empty());
        }
        before.push((assertion, event));
    }
    if matches!(case, Case::Retired) {
        // These preflight refusals must leave A available for replacement.
        let retract = lifecycle_request(&sources, &a.source_id, "retract-a").await?;
        let error = Box::pin(sources.retract(retract)).await.unwrap_err();
        assert!(error.to_string().contains(REFUSAL), "{error}");
        let erase = lifecycle_request(&sources, &a.source_id, "erase-a").await?;
        let error = Box::pin(sources.erase_live(erase)).await.unwrap_err();
        assert!(error.to_string().contains(REFUSAL), "{error}");
    }
    let refusal = (!matches!(case, Case::Retired)).then_some(REFUSAL);
    Box::pin(replace(&storage, a, refusal)).await?;
    assert!(WorkRunRepository::new(storage.clone())
        .get(SPACE, &run)
        .await?
        .is_some());
    for (claim, event) in before {
        assert_eq!(
            assertions.get_with_deleted(SPACE, &claim.base.id).await?,
            Some(claim)
        );
        assert_eq!(
            events.get_with_deleted(SPACE, &event.base.id).await?,
            Some(event)
        );
    }
    Ok(())
}
