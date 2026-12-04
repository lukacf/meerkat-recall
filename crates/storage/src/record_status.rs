//! Status-only changes to events and assertions.
//!
//! The change keeps the stored envelope (security, subjects) and every other
//! field exactly as stored, so it never widens who can read the row and never
//! re-derives the row from its evidence. Callers authorize the stored row
//! before calling. Concurrency is fenced twice: by the fingerprint the caller
//! read, and by the canonical commit's before-image check.

use elephant_types::records::{Assertion, Event, EventStatus, ResolutionStatus};
use elephant_types::RecordId;
use serde::{Deserialize, Serialize};

use crate::canonical_commit::{source_support_fingerprint, SourceEffectSupport};
use crate::public_mutation::PublicMutation;
use crate::source_publication::SourcePublicationRepository;
use crate::{AuditLogRepository, StorageClient, StorageError};

/// Longest accepted reason, in characters.
pub const MAX_STATUS_REASON_CHARS: usize = 1024;

/// A record's current status and the fingerprint a writer passes back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordStatus {
    /// Record identity.
    pub id: RecordId,
    /// Current status (`EventStatus` or `ResolutionStatus`, snake case).
    pub status: String,
    /// Fingerprint of the stored row, ignoring `updated_at`.
    pub fingerprint: String,
}

/// Outcome of a status change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusChange {
    /// Record identity.
    pub id: RecordId,
    /// Status before the change.
    pub previous_status: String,
    /// Status after the change.
    pub status: String,
    /// Fingerprint of the stored row after the change.
    pub fingerprint: String,
    /// False when the row already had the requested status; nothing was written.
    pub changed: bool,
    /// Imported supports this change converted into native ownership.
    #[serde(default)]
    pub historical_supports_converted: usize,
    /// Imported supports this change retired.
    #[serde(default)]
    pub historical_supports_retired: usize,
}

/// Why a status change was refused.
#[derive(Debug, thiserror::Error)]
pub enum StatusChangeError {
    /// The request itself is invalid.
    #[error("{0}")]
    Invalid(&'static str),
    /// The row changed since the caller read its fingerprint, or concurrently.
    #[error("record changed since its status was read; read it again before retrying")]
    Stale,
    /// The row is imported and no support carries both its exact content and
    /// its source's publication, so a native rewrite cannot take ownership.
    #[error("imported record lineage is unresolved; the row was not changed")]
    HistoricalLineageUnresolved,
    /// Any other storage failure.
    #[error(transparent)]
    Storage(StorageError),
}

impl From<StorageError> for StatusChangeError {
    fn from(error: StorageError) -> Self {
        match &error {
            StorageError::Conflict(code)
                if matches!(
                    code.as_str(),
                    "canonical_effect_changed"
                        | "canonical_dependency_changed"
                        | "canonical_inputs_changed"
                ) =>
            {
                Self::Stale
            }
            // No support carries both the row's exact content and its
            // source's publication: the observed-input check refuses first,
            // the native-rewrite check otherwise.
            StorageError::Conflict(code)
                if matches!(
                    code.as_str(),
                    "canonical_support_content_changed"
                        | "source_write_historical_lineage_unresolved"
                ) =>
            {
                Self::HistoricalLineageUnresolved
            }
            _ => Self::Storage(error),
        }
    }
}

fn status_name<T: Serialize>(status: &T) -> Result<String, StatusChangeError> {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or(StatusChangeError::Invalid("status has no name"))
}

/// The status view of a stored event.
///
/// # Errors
/// Fails only if the row cannot be fingerprinted.
pub fn event_status(event: &Event) -> Result<RecordStatus, StatusChangeError> {
    Ok(RecordStatus {
        id: event.base.id.clone(),
        status: status_name(&event.status)?,
        fingerprint: source_support_fingerprint(event)?,
    })
}

/// The status view of a stored assertion.
///
/// # Errors
/// Fails only if the row cannot be fingerprinted.
pub fn assertion_status(assertion: &Assertion) -> Result<RecordStatus, StatusChangeError> {
    Ok(RecordStatus {
        id: assertion.base.id.clone(),
        status: status_name(&assertion.resolution_status)?,
        fingerprint: source_support_fingerprint(assertion)?,
    })
}

/// Whether the route may move an event from `from` to `to`. `prior` is the
/// status the event had before it was last retired (from its audit trail).
///
/// Approved and candidate events may be superseded or rejected. A retired
/// event may only return to its prior status, or to candidate when that is
/// unknown, so the route never promotes a candidate.
#[must_use]
pub fn event_transition_allowed(
    from: EventStatus,
    to: EventStatus,
    prior: Option<EventStatus>,
) -> bool {
    match (from, to) {
        (
            EventStatus::Approved | EventStatus::Candidate,
            EventStatus::Superseded | EventStatus::Rejected,
        ) => true,
        (
            EventStatus::Superseded | EventStatus::Rejected,
            EventStatus::Approved | EventStatus::Candidate,
        ) => to == prior.unwrap_or(EventStatus::Candidate),
        _ => false,
    }
}

/// The status the event had before it entered its current retired status,
/// from its audit trail, trusted only while the trail describes the stored
/// row (fingerprints ignore `updated_at`):
/// - Audit rows whose before- and after-image match the stored row (an
///   audited write that changed nothing) are skipped.
/// - The first other row whose after-image is the stored row gives the
///   prior status: its before-image's status, when that differs from the
///   current one (an audited edit while retired leaves it unknown).
/// - A newest row whose after-image is not the stored row means the row
///   changed without an audit row (unknown, `None`), or, when its
///   before-image is the row the caller read, that an audited change landed
///   after the read (`Stale`).
///
/// Unknown sends reinstatement to candidate only.
async fn prior_status(
    storage: &StorageClient,
    event: &Event,
) -> Result<Option<EventStatus>, StatusChangeError> {
    let observed = source_support_fingerprint(event)?;
    let mut newest = true;
    for log in AuditLogRepository::new(storage.clone())
        .find_by_record(&event.base.id)
        .await?
    {
        let (Some(before), Some(after)) = (log.before.as_ref(), log.after.as_ref()) else {
            return Ok(None);
        };
        let (before_fp, after_fp) = (
            source_support_fingerprint(before)?,
            source_support_fingerprint(after)?,
        );
        if after_fp != observed {
            if newest && before_fp == observed {
                return Err(StatusChangeError::Stale);
            }
            return Ok(None);
        }
        newest = false;
        if before_fp == after_fp {
            continue;
        }
        let prior = before
            .get("status")
            .and_then(|status| serde_json::from_value::<EventStatus>(status.clone()).ok());
        return Ok(prior.filter(|prior| *prior != event.status));
    }
    Ok(None)
}

/// Imported (historical) supports of a record, by source revision.
async fn historical_supports(
    storage: &StorageClient,
    space: &str,
    record: &RecordId,
) -> Result<Vec<SourceEffectSupport>, StatusChangeError> {
    Ok(SourcePublicationRepository::new(storage.clone())
        .support_for_record(space, record)
        .await?
        .into_iter()
        .filter(|support| support.historical_unknown.is_some())
        .collect())
}

/// How a status change on an imported row settled its historical supports:
/// a witness converts into native ownership, the rest retire.
fn settled_historical(
    before: &[SourceEffectSupport],
    after: &[SourceEffectSupport],
) -> (usize, usize) {
    let converted = before
        .iter()
        .filter(|old| {
            after.iter().any(|new| {
                new.source_id == old.source_id
                    && new.source_revision == old.source_revision
                    && new.historical_unknown.is_none()
                    && new.historical_origin.is_some()
            })
        })
        .count();
    (converted, before.len() - converted)
}

fn validate_reason(reason: &str) -> Result<(), StatusChangeError> {
    if reason.trim().is_empty() || reason.chars().count() > MAX_STATUS_REASON_CHARS {
        return Err(StatusChangeError::Invalid(
            "reason must be 1-1024 characters and not blank",
        ));
    }
    Ok(())
}

fn check_expected(
    current: &RecordStatus,
    expected_fingerprint: Option<&str>,
) -> Result<(), StatusChangeError> {
    if expected_fingerprint.is_some_and(|expected| expected != current.fingerprint) {
        return Err(StatusChangeError::Stale);
    }
    Ok(())
}

fn unchanged(current: RecordStatus) -> StatusChange {
    StatusChange {
        id: current.id,
        previous_status: current.status.clone(),
        status: current.status,
        fingerprint: current.fingerprint,
        changed: false,
        historical_supports_converted: 0,
        historical_supports_retired: 0,
    }
}

/// The audit reason: the caller's reason, plus how many imported supports the
/// change settles. A successful commit converts or retires every one of them
/// (it refuses otherwise), so the count is exact.
fn audit_reason(kind: &str, reason: &str, historical: usize) -> String {
    if historical == 0 {
        format!("{kind}: {reason}")
    } else {
        format!("{kind}: {reason} [imported row: {historical} historical supports converted or retired]")
    }
}

/// Change only an authorized event's status.
///
/// On an imported row the commit also settles its historical supports: one
/// that carries the row's exact content and its source's publication
/// converts into native ownership, the others retire. Their count is on the
/// audit reason and the split in the result.
///
/// # Errors
/// `Invalid` for a blank or long reason or a refused transition, `Stale` when
/// the row changed since it was read, `HistoricalLineageUnresolved` for an
/// imported row no support witnesses, and `Storage` otherwise.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
pub async fn change_event_status(
    mutation: PublicMutation,
    observed: &Event,
    to: EventStatus,
    expected_fingerprint: Option<&str>,
    reason: &str,
    actor: &str,
) -> Result<StatusChange, StatusChangeError> {
    validate_reason(reason)?;
    let current = event_status(observed)?;
    check_expected(&current, expected_fingerprint)?;
    if observed.status == to {
        return Ok(unchanged(current));
    }
    let storage = mutation.storage().clone();
    let prior = match observed.status {
        EventStatus::Superseded | EventStatus::Rejected => prior_status(&storage, observed).await?,
        _ => None,
    };
    if !event_transition_allowed(observed.status, to, prior) {
        return Err(StatusChangeError::Invalid(
            "approved or candidate events can be superseded or rejected; a retired event returns only to its prior status (candidate when unknown)",
        ));
    }
    let historical =
        historical_supports(&storage, &observed.base.space_id, &observed.base.id).await?;
    let mut proposed = observed.clone();
    proposed.status = to;
    let written = mutation
        .with_reason(audit_reason("status", reason, historical.len()))
        .replace(observed, proposed, false, actor)
        .await?;
    let after = event_status(&written)?;
    let (converted, retired) = if historical.is_empty() {
        (0, 0)
    } else {
        let now = SourcePublicationRepository::new(storage)
            .support_for_record(&observed.base.space_id, &observed.base.id)
            .await?;
        settled_historical(&historical, &now)
    };
    Ok(StatusChange {
        id: after.id,
        previous_status: current.status,
        status: after.status,
        fingerprint: after.fingerprint,
        changed: true,
        historical_supports_converted: converted,
        historical_supports_retired: retired,
    })
}

/// Change only an authorized assertion's resolution status.
///
/// The rationale, 1-1024 characters, is kept where the resolution route has always
/// stored it and also on the audit row; imported supports settle as for events.
///
/// # Errors
/// As [`change_event_status`], except that every resolution transition is
/// allowed and the rationale is optional.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Preserve the original client and guard lifetime through this operation and its teardown."
)]
pub async fn change_assertion_resolution(
    mutation: PublicMutation,
    observed: &Assertion,
    to: ResolutionStatus,
    expected_fingerprint: Option<&str>,
    rationale: Option<String>,
    actor: &str,
) -> Result<(StatusChange, Assertion), StatusChangeError> {
    if let Some(rationale) = &rationale {
        validate_reason(rationale)?;
    }
    let current = assertion_status(observed)?;
    check_expected(&current, expected_fingerprint)?;
    let mut proposed = observed.clone();
    proposed.resolution_status = to;
    if let Some(rationale) = &rationale {
        proposed.retry_state.abstention_reason = Some(rationale.clone());
    }
    if source_support_fingerprint(&proposed)? == current.fingerprint {
        return Ok((unchanged(current), observed.clone()));
    }
    let storage = mutation.storage().clone();
    let historical =
        historical_supports(&storage, &observed.base.space_id, &observed.base.id).await?;
    let reason = rationale.as_deref().unwrap_or("no rationale");
    let written = mutation
        .with_reason(audit_reason("resolution", reason, historical.len()))
        .replace(observed, proposed, false, actor)
        .await?;
    let after = assertion_status(&written)?;
    let (converted, retired) = if historical.is_empty() {
        (0, 0)
    } else {
        let now = SourcePublicationRepository::new(storage)
            .support_for_record(&observed.base.space_id, &observed.base.id)
            .await?;
        settled_historical(&historical, &now)
    };
    Ok((
        StatusChange {
            id: after.id,
            previous_status: current.status,
            status: after.status,
            fingerprint: after.fingerprint,
            changed: true,
            historical_supports_converted: converted,
            historical_supports_retired: retired,
        },
        written,
    ))
}
