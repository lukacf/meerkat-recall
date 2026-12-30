//! Read the original event after review and exercise the same projection with
//! a second, independently current assertion attached to the listing.
use super::*;
use elephant_storage::read_eligibility::{CurrentRead, ReadEligibility, ReadView};
use elephant_storage::{EventRepository, SearchCriteria, SearchRepository};

pub(super) async fn verify(
    storage: &StorageClient,
    dispatcher: &elephant_mcp::ToolDispatcher,
    claims: &[Assertion],
) -> anyhow::Result<()> {
    let target = &claims[0];
    let events = EventRepository::new(storage.clone())
        .search(&SearchCriteria::new().with_space_id(target.base.space_id.clone()))
        .await?;
    let mut notice = events
        .results
        .iter()
        .find(|event| {
            event
                .assertion_refs
                .iter()
                .any(|link| link.id() == &claims[3].base.id)
        })
        .context("missing notice event")?
        .clone();
    let mut listing = events
        .results
        .into_iter()
        .find(|event| {
            event
                .assertion_refs
                .iter()
                .any(|link| link.id() == &target.base.id)
        })
        .context("missing original event")?;
    let detail = Box::pin(dispatcher.execute("get_event", json!({"id": listing.base.id}))).await?;
    let event = &detail["data"];
    ensure!(
        detail["ok"] == true
            && event["id"] == json!(listing.base.id)
            && event["status"] == json!(listing.status)
            && event["assertion_refs"] == json!(listing.assertion_refs)
            && event["time_start"] == json!(target.source_event_time),
        "direct event read lost its original evidence or status: {detail}"
    );

    let reader = ReadEligibility::new(storage.clone());
    ensure!(!listing.project_for_view(&reader, &|_| true, false).await?);
    ensure!(listing.project_for_view(&reader, &|_| true, true).await?);
    let same_slot = &claims[2];
    ensure!(same_slot.source_event_time == target.source_event_time);
    listing
        .assertion_refs
        .push(Link::new(same_slot.base.id.clone()));
    ensure!(listing.project_for_view(&reader, &|_| true, false).await?);
    ensure!(
        notice
            .project_for_read(&reader, &|_| true, ReadView::Current)
            .await?
    );
    ensure!(notice.metadata["recall_occurrence_role"] == "cancellation_evidence");
    ensure!(
        !notice
            .project_for_read(&reader, &|_| true, ReadView::Upcoming)
            .await?
    );
    ensure!(
        notice
            .project_for_read(&reader, &|_| true, ReadView::History)
            .await?
    );
    ensure!(notice.metadata.get("recall_occurrence_role").is_none());
    let mut combined = notice.clone();
    combined
        .assertion_refs
        .push(Link::new(target.base.id.clone()));
    ensure!(
        !combined
            .project_for_read(&reader, &|_| true, ReadView::Upcoming)
            .await?
    );
    ensure!(
        combined
            .project_for_read(&reader, &|_| true, ReadView::Current)
            .await?
    );
    ensure!(combined.metadata["recall_occurrence_role"] == "cancellation_evidence");
    let mut different_slot = notice.clone();
    different_slot.time_start = claims[1].source_event_time;
    ensure!(different_slot.time_start != notice.time_start);
    notice
        .assertion_refs
        .push(Link::new(same_slot.base.id.clone()));
    for mut independent in [different_slot, notice] {
        independent.metadata = json!({"recall_occurrence_role":"cancellation_evidence","other":1});
        ensure!(
            independent
                .project_for_read(&reader, &|_| true, ReadView::Upcoming)
                .await?
        );
        ensure!(independent.metadata == json!({"other":1}));
    }
    reader.verify_current().await?;
    drop(reader);

    let visible = read_items(
        dispatcher,
        "search_events",
        json!({"include_candidates":true,"limit":20}),
    )
    .await?;
    ensure!(visible.len() >= 2);
    let mut upcoming = json!({"days":120,"include_candidates":true,"limit":1});
    for expected in [same_slot, &claims[1]] {
        let reply = Box::pin(dispatcher.execute("list_upcoming_events", upcoming.clone())).await?;
        let page = &reply["data"];
        ensure!(
            reply["ok"] == true
                && page["items"]
                    .as_array()
                    .is_some_and(|items| items.len() == 1)
                && page["items"][0]["assertion_refs"] == json!([expected.base.id]),
            "wrong upcoming page: {reply}"
        );
        let more = expected.base.id == same_slot.base.id;
        ensure!(page["truncated"] == more && page["next_cursor"].is_string() == more);
        upcoming["cursor"] = page["next_cursor"].clone();
    }
    let mut request = json!({"include_candidates":true,"limit":1});
    for (index, expected) in visible.iter().enumerate() {
        let reply = Box::pin(dispatcher.execute("search_events", request.clone())).await?;
        let page = &reply["data"];
        let more = index + 1 < visible.len();
        ensure!(
            reply["ok"] == true
                && page["items"]
                    .as_array()
                    .is_some_and(|items| items.len() == 1)
                && page["items"][0]["id"] == expected["id"]
                && page["has_more"] == more,
            "incomplete visible event page: {reply}"
        );
        if more {
            ensure!(page["next_cursor"] == expected["id"]);
            request["cursor"] = page["next_cursor"].clone();
        } else {
            ensure!(page["next_cursor"].is_null());
        }
    }
    Ok(())
}
