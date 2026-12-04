//! The status route on both backends: it changes only the status of a row the
//! caller can read and write, keeps the stored envelope even where a full PUT
//! is refused, and fences stale and concurrent writes.
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]
use super::super::{delete_event, update_event};
use super::*;
use chrono::Utc;
use elephant_storage::canonical_commit::source_support_fingerprint;
use elephant_storage::record_status::change_event_status;
use elephant_storage::{
    AuditLogRepository, EventRepository, Repository, SourceRepository, SpaceConfigRepository,
    StorageClient, SystemEventRepository,
};
use elephant_types::records::base::BaseFields;
use elephant_types::records::{Source, SourceType, SpaceConfig};
use elephant_types::{Link, RecordId};

const SPACE: &str = "status-space";

struct Fixture {
    state: Arc<TimelineState>,
    principal: AuthPrincipal,
    event: Event,
}

/// A stored event whose envelope is weaker than its cited source's: the
/// shape of an imported row. A full PUT re-derives the envelope and refuses.
async fn fixture(embedded: bool) -> Fixture {
    let storage = if embedded {
        StorageClient::new_embedded().await
    } else {
        StorageClient::new_memory().await
    }
    .expect("storage");
    if !embedded {
        storage
            .query_checked(concat!(
                include_str!("../../../../crates/migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!(
                    "../../../../crates/migrations/sql/046_source_support_index_fence.surql"
                )
            ))
            .await
            .expect("canonical schema");
    }
    let config: SpaceConfig = serde_json::from_value(serde_json::json!({
        "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,
        "created_at":Utc::now(),"updated_at":Utc::now(),"created_by":"test",
        "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
        "provenance":{},"subjects":[],"subjects_state":"complete",
        "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
    }))
    .expect("config");
    SpaceConfigRepository::new(storage.clone())
        .create(config)
        .await
        .expect("space");
    let mut source = Source::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Source),
            SPACE.into(),
            "test".into(),
        ),
        SourceType::Manual,
        "original-input".into(),
    );
    source.base.security.level = 4;
    SourceRepository::new(storage.clone())
        .create(source.clone())
        .await
        .expect("source");
    let mut event = Event::new(
        BaseFields::new(
            RecordId::new_v4(TableName::Event),
            SPACE.into(),
            "import".into(),
        ),
        "Planning meeting",
        Vec::new(),
        vec![Link::new(source.base.id.clone())],
    )
    .expect("event");
    event.status = EventStatus::Approved;
    event.base.security.level = 2;
    let event = Repository::create(&EventRepository::new(storage.clone()), event)
        .await
        .expect("stored event");
    let principal = AuthPrincipal {
        subject: "editor".into(),
        space_id: Some(SPACE.into()),
        security_level: 4,
        scopes: vec![
            "read:event".into(),
            "write:event".into(),
            "read:source".into(),
        ],
        ..AuthPrincipal::default()
    };
    Fixture {
        state: Arc::new(TimelineState::new(
            storage,
            Arc::new(crate::authz::AuthzService::new()),
        )),
        principal,
        event,
    }
}

fn request(status: EventStatus, expected: Option<String>) -> EventStatusRequest {
    EventStatusRequest {
        status,
        reason: "Replaced by a later confirmation".into(),
        expected_fingerprint: expected,
    }
}

async fn stored(fixture: &Fixture) -> Event {
    fixture
        .state
        .event_repo
        .get_with_deleted(SPACE, &fixture.event.base.id)
        .await
        .expect("read")
        .expect("present")
}

async fn set(
    fixture: &Fixture,
    principal: &AuthPrincipal,
    body: EventStatusRequest,
) -> Result<StatusChange, (StatusCode, String)> {
    Box::pin(set_status(
        State(fixture.state.clone()),
        axum::Extension(principal.clone()),
        Path(fixture.event.base.id.to_string()),
        Json(body),
    ))
    .await
    .map(|Json(change)| change)
    .map_err(|(status, Json(error))| (status, error.code))
}

/// Everything except status and `updated_at`, which a status change may touch.
fn without_status(event: &Event) -> serde_json::Value {
    let mut value = serde_json::to_value(event).unwrap();
    let fields = value.as_object_mut().unwrap();
    fields.remove("status");
    fields.remove("updated_at");
    value
}

#[tokio::test]
#[expect(
    clippy::panic,
    reason = "Include backend identity when a synthetic status assertion fails."
)]
async fn a_status_change_keeps_the_envelope_where_a_full_put_is_refused() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let mut put = f.event.clone();
        put.status = EventStatus::Superseded;
        let refused = Box::pin(update_event(
            State(f.state.clone()),
            axum::Extension(f.principal.clone()),
            Path(f.event.base.id.to_string()),
            Json(put),
        ))
        .await
        .expect_err("a full PUT re-derives the envelope");
        assert_eq!(refused.0, StatusCode::FORBIDDEN, "{embedded}");
        assert_eq!(stored(&f).await.status, EventStatus::Approved, "{embedded}");

        let change = set(&f, &f.principal, request(EventStatus::Superseded, None))
            .await
            .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        assert!(change.changed, "{embedded}");
        assert_eq!(
            (change.previous_status.as_str(), change.status.as_str()),
            ("approved", "superseded"),
            "{embedded}"
        );
        let after = stored(&f).await;
        assert_eq!(after.status, EventStatus::Superseded, "{embedded}");
        assert_eq!(after.base.security, f.event.base.security, "{embedded}");
        assert_eq!(after.base.subjects, f.event.base.subjects, "{embedded}");
        assert_eq!(
            without_status(&after),
            without_status(&f.event),
            "{embedded}"
        );
        assert_eq!(
            change.fingerprint,
            source_support_fingerprint(&after).unwrap(),
            "{embedded}"
        );

        // One audit row carrying the reason, and one outbox event.
        let audits = AuditLogRepository::new(f.state.storage.clone().unwrap())
            .list(SPACE, 100, None)
            .await
            .unwrap();
        assert_eq!(audits.len(), 1, "{embedded}");
        assert!(audits[0]
            .reason
            .as_deref()
            .is_some_and(|reason| reason.ends_with(": status: Replaced by a later confirmation")));
        assert_eq!(audits[0].record, f.event.base.id, "{embedded}");
        let outbox = SystemEventRepository::new(f.state.storage.clone().unwrap())
            .get_after_seq(SPACE, 0, 100)
            .await
            .unwrap();
        assert_eq!(outbox.len(), 1, "{embedded}");

        // The same request again is a no-op, and reinstatement is allowed.
        let again = set(&f, &f.principal, request(EventStatus::Superseded, None))
            .await
            .unwrap();
        assert!(!again.changed, "{embedded}");
        let reinstated = set(&f, &f.principal, request(EventStatus::Approved, None))
            .await
            .unwrap();
        assert!(reinstated.changed, "{embedded}");
        assert_eq!(stored(&f).await.status, EventStatus::Approved, "{embedded}");
    }
}

#[tokio::test]
async fn the_status_route_refuses_callers_and_requests_it_must_refuse() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        // Reader without write scope.
        let mut reader = f.principal.clone();
        reader.scopes.retain(|scope| scope != "write:event");
        assert_eq!(
            set(&f, &reader, request(EventStatus::Superseded, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "{embedded}"
        );
        // Writer whose clearance does not cover the row.
        let mut uncleared = f.principal.clone();
        uncleared.security_level = 1;
        assert_eq!(
            set(&f, &uncleared, request(EventStatus::Superseded, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "{embedded}"
        );
        // Blank reason, and a transition the route does not own.
        let mut blank = request(EventStatus::Superseded, None);
        blank.reason = "   ".into();
        assert_eq!(
            set(&f, &f.principal, blank).await.unwrap_err().0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Candidate, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        // A stale fingerprint.
        assert_eq!(
            set(
                &f,
                &f.principal,
                request(EventStatus::Superseded, Some("not-the-fingerprint".into()))
            )
            .await
            .unwrap_err(),
            (StatusCode::CONFLICT, "CONFLICT".to_string()),
            "{embedded}"
        );
        assert_eq!(stored(&f).await, f.event, "{embedded}");
        assert!(AuditLogRepository::new(f.state.storage.clone().unwrap())
            .list(SPACE, 100, None)
            .await
            .unwrap()
            .is_empty());
        // A deleted row is not found.
        delete_event(
            State(f.state.clone()),
            axum::Extension(f.principal.clone()),
            Path(f.event.base.id.to_string()),
        )
        .await
        .expect("delete");
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Superseded, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND,
            "{embedded}"
        );
    }
}

#[tokio::test]
async fn the_status_fingerprint_is_for_writers_and_fences_concurrent_writes() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let mut reader = f.principal.clone();
        reader.scopes.retain(|scope| scope != "write:event");
        let refused = get_status(
            State(f.state.clone()),
            axum::Extension(reader),
            Path(f.event.base.id.to_string()),
        )
        .await
        .expect_err("readers get no fingerprint");
        assert_eq!(refused.0, StatusCode::FORBIDDEN, "{embedded}");
        let Json(read) = get_status(
            State(f.state.clone()),
            axum::Extension(f.principal.clone()),
            Path(f.event.base.id.to_string()),
        )
        .await
        .unwrap();
        assert_eq!(read.status, "approved", "{embedded}");
        assert_eq!(
            read.fingerprint,
            source_support_fingerprint(&f.event).unwrap()
        );

        // Two writers read the same fingerprint; only the first one lands.
        let first = set(
            &f,
            &f.principal,
            request(EventStatus::Superseded, Some(read.fingerprint.clone())),
        )
        .await
        .unwrap();
        assert!(first.changed, "{embedded}");
        assert_eq!(
            set(
                &f,
                &f.principal,
                request(EventStatus::Rejected, Some(read.fingerprint.clone()))
            )
            .await
            .unwrap_err(),
            (StatusCode::CONFLICT, "CONFLICT".to_string()),
            "{embedded}"
        );

        // A true race: both mutations observed the same row before either
        // committed, so the second commit's before-image check refuses it.
        let observed = stored(&f).await;
        let storage = f.state.storage.clone().unwrap();
        let racing_a =
            elephant_storage::public_mutation::PublicMutation::begin(storage.clone(), SPACE)
                .await
                .unwrap();
        let racing_b = elephant_storage::public_mutation::PublicMutation::begin(storage, SPACE)
            .await
            .unwrap();
        change_event_status(
            racing_a,
            &observed,
            EventStatus::Approved,
            None,
            "first writer",
            "editor",
        )
        .await
        .unwrap();
        let lost = change_event_status(
            racing_b,
            &observed,
            EventStatus::Approved,
            None,
            "second writer",
            "editor",
        )
        .await;
        assert!(
            matches!(
                lost,
                Err(elephant_storage::record_status::StatusChangeError::Stale)
            ),
            "{embedded}: {lost:?}"
        );
        assert_eq!(stored(&f).await.status, EventStatus::Approved, "{embedded}");
    }
}

#[tokio::test]
async fn a_row_the_current_read_refuses_is_not_found_for_status_reads_and_writes() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        // Cleared for the event (level 2) but not for its cited source
        // (level 4): the row envelope allows it, the current read does not.
        let mut partial = f.principal.clone();
        partial.security_level = 3;
        let read = get_status(
            State(f.state.clone()),
            axum::Extension(partial.clone()),
            Path(f.event.base.id.to_string()),
        )
        .await
        .expect_err("hidden by the current read");
        assert_eq!(read.0, StatusCode::NOT_FOUND, "{embedded}");
        assert_eq!(
            set(&f, &partial, request(EventStatus::Superseded, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND,
            "{embedded}"
        );
        assert_eq!(stored(&f).await, f.event, "{embedded}");
    }
}

#[tokio::test]
async fn a_retired_event_returns_only_to_its_prior_status() {
    for embedded in [true, false] {
        // A candidate rejected here can come back as a candidate, never approved.
        let f = fixture(embedded).await;
        let storage = f.state.storage.clone().unwrap();
        let mut candidate = stored(&f).await;
        candidate.status = EventStatus::Candidate;
        Repository::update(
            &EventRepository::new(storage.clone()),
            SPACE,
            &candidate.base.id.clone(),
            candidate,
        )
        .await
        .unwrap();
        set(&f, &f.principal, request(EventStatus::Rejected, None))
            .await
            .unwrap();
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Approved, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        let back = set(&f, &f.principal, request(EventStatus::Candidate, None))
            .await
            .unwrap();
        assert_eq!(back.status, "candidate", "{embedded}");

        // A row retired before any audited change (as an import is) returns
        // only to candidate.
        let f = fixture(embedded).await;
        let mut imported = stored(&f).await;
        imported.status = EventStatus::Superseded;
        Repository::update(
            &EventRepository::new(f.state.storage.clone().unwrap()),
            SPACE,
            &imported.base.id.clone(),
            imported,
        )
        .await
        .unwrap();
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Approved, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Candidate, None))
                .await
                .unwrap()
                .status,
            "candidate",
            "{embedded}"
        );
    }
}

/// The audit trail is trusted only while it describes the stored row: a
/// change made since without an audit row leaves the prior status unknown,
/// so the event returns only to candidate.
#[tokio::test]
async fn an_unaudited_change_since_retirement_leaves_only_candidate() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        set(&f, &f.principal, request(EventStatus::Superseded, None))
            .await
            .unwrap();
        let mut changed = stored(&f).await;
        changed.title = "Retitled without an audit row".into();
        Repository::update(
            &EventRepository::new(f.state.storage.clone().unwrap()),
            SPACE,
            &changed.base.id.clone(),
            changed,
        )
        .await
        .unwrap();
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Approved, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Candidate, None))
                .await
                .unwrap()
                .status,
            "candidate",
            "{embedded}"
        );
    }
}

/// An audited write that changed nothing does not hide the prior status; an
/// audited edit made while retired leaves it unknown (candidate only).
#[tokio::test]
#[expect(
    clippy::panic,
    reason = "Include backend identity when a synthetic status assertion fails."
)]
async fn audited_writes_while_retired_skip_or_reset_the_prior_status() {
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let storage = f.state.storage.clone().unwrap();
        set(&f, &f.principal, request(EventStatus::Superseded, None))
            .await
            .unwrap();
        let retired = stored(&f).await;
        elephant_storage::public_mutation::PublicMutation::begin(storage.clone(), SPACE)
            .await
            .unwrap()
            .replace(&retired, retired.clone(), false, "editor")
            .await
            .expect("unchanged audited write");
        let back = set(&f, &f.principal, request(EventStatus::Approved, None))
            .await
            .unwrap_or_else(|error| panic!("{embedded}: {error:?}"));
        assert_eq!(back.status, "approved", "{embedded}");

        set(&f, &f.principal, request(EventStatus::Superseded, None))
            .await
            .unwrap();
        let retired = stored(&f).await;
        let mut retitled = retired.clone();
        retitled.title = "Retitled while retired".into();
        elephant_storage::public_mutation::PublicMutation::begin(storage, SPACE)
            .await
            .unwrap()
            .replace(&retired, retitled, false, "editor")
            .await
            .expect("audited edit");
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Approved, None))
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "{embedded}"
        );
        assert_eq!(
            set(&f, &f.principal, request(EventStatus::Candidate, None))
                .await
                .unwrap()
                .status,
            "candidate",
            "{embedded}"
        );
    }
}

/// Two writers that read the same approved row and supersede it with
/// different reasons: the second is a different request (its reason is part
/// of the request identity, so it is never replayed as the first) and the
/// commit's before-image check refuses it as stale.
#[tokio::test]
async fn concurrent_retirements_with_different_reasons_leave_the_second_stale() {
    use elephant_storage::public_mutation::PublicMutation;
    use elephant_storage::record_status::StatusChangeError;
    for embedded in [true, false] {
        let f = fixture(embedded).await;
        let storage = f.state.storage.clone().unwrap();
        let observed = stored(&f).await;
        let first = PublicMutation::begin(storage.clone(), SPACE).await.unwrap();
        let second = PublicMutation::begin(storage, SPACE).await.unwrap();
        let won = change_event_status(
            first,
            &observed,
            EventStatus::Superseded,
            None,
            "first reason",
            "editor",
        )
        .await
        .unwrap();
        assert!(won.changed, "{embedded}");
        let lost = change_event_status(
            second,
            &observed,
            EventStatus::Superseded,
            None,
            "second reason",
            "editor",
        )
        .await;
        assert!(
            matches!(lost, Err(StatusChangeError::Stale)),
            "{embedded}: {lost:?}"
        );
        let audits = AuditLogRepository::new(f.state.storage.clone().unwrap())
            .list(SPACE, 100, None)
            .await
            .unwrap();
        assert_eq!(audits.len(), 1, "{embedded}");
    }
}
