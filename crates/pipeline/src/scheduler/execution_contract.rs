//! Retry and usage outcomes shared by normal errors, deadlines and recovery.

use elephant_storage::StorageError;
use elephant_types::records::work::WorkRunMetrics;
use serde::{Deserialize, Serialize};

use crate::PipelineError;

#[path = "preflight_failure.rs"]
mod preflight_failure;
pub use preflight_failure::{record_preflight_disposition, record_preflight_failure};

/// Machine-readable failure policy, independent of human-facing error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    /// Temporary execution failure eligible for bounded retry.
    Transient,
    /// Execution exceeded its configured deadline.
    Timeout,
    /// Execution requires a configuration or approval repair.
    ConfigurationBlocked,
    /// Required durable predecessor or publication effects are incomplete.
    PendingDependencies,
    /// Captured input must be repaired before executing again.
    StaleInput,
    /// The original worker no longer owns this attempt.
    LostLease,
    /// Failure that cannot be automatically retried.
    Terminal,
}

/// Explicit failure for dispatcher/provider boundaries.
#[derive(Debug, thiserror::Error)]
#[error("{class:?}: {message}")]
pub struct WorkFailure {
    /// Machine-readable retry and completion policy.
    pub class: FailureClass,
    /// Diagnostic detail; public source receipts use separate safe codes.
    pub message: String,
}

impl WorkFailure {
    /// Construct a typed execution deadline failure.
    #[must_use]
    pub fn timeout(seconds: u64) -> Self {
        Self {
            class: FailureClass::Timeout,
            message: format!("execution deadline exceeded after {seconds}s"),
        }
    }
}

/// Configuration blockage is polled at a bounded cadence until configuration
/// changes. Timeouts share the same finite retry budget as transient failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryAction {
    /// Retry within the finite execution-attempt budget.
    Retry {
        /// Backoff before another claim.
        delay_secs: i64,
    },
    /// Poll blocked work without consuming the execution retry budget.
    Blocked {
        /// Bounded interval before checking prerequisites again.
        delay_secs: i64,
    },
    /// Rebuild the original accepted input under a new claim.
    RepairInput,
    /// Leave completion to the current owner; never alter its lease.
    Abandon,
    /// Persist a failed outcome without automatic retry.
    Fail,
}

/// Choose bounded retry, prerequisite polling, or terminal handling.
#[must_use]
pub fn retry_action(
    class: FailureClass,
    attempt: u32,
    max_attempts: u32,
    base: i64,
    cap: i64,
) -> RetryAction {
    let base = base.max(1);
    let delay_secs = base
        .saturating_mul(1_i64 << attempt.saturating_sub(1).min(10))
        .min(cap.max(base));
    match class {
        // A local prerequisite may finish on the next worker poll. Its wait is
        // not a provider failure: using the provider backoff cap here imposed a
        // default 120-second earliest retry even after a child finished sooner.
        FailureClass::PendingDependencies => RetryAction::Blocked { delay_secs: 5 },
        FailureClass::ConfigurationBlocked => RetryAction::Blocked {
            delay_secs: cap.max(base).clamp(30, 3600),
        },
        FailureClass::Transient | FailureClass::Timeout if attempt < max_attempts => {
            RetryAction::Retry { delay_secs }
        }
        FailureClass::StaleInput if attempt < max_attempts => RetryAction::RepairInput,
        FailureClass::LostLease => RetryAction::Abandon,
        _ => RetryAction::Fail,
    }
}

/// Text parsing is confined to adapters whose dependencies lack typed errors.
/// A typed terminal/security/input error always wins over incidental words.
#[must_use]
pub fn classify_failure(error: &anyhow::Error) -> FailureClass {
    for cause in error.chain() {
        if let Some(failure) = cause.downcast_ref::<WorkFailure>() {
            return failure.class;
        }
        if let Some(error) = cause.downcast_ref::<PipelineError>() {
            return match error {
                PipelineError::ConfigError(_) | PipelineError::BudgetExceeded(_) => {
                    FailureClass::ConfigurationBlocked
                }
                PipelineError::InvalidState(message)
                    if message == "resolution decision inputs changed; reprepare"
                        || message
                            == "maintenance decision source/configuration changed; reprepare" =>
                {
                    FailureClass::StaleInput
                }
                PipelineError::InvalidState(message)
                    if message.contains("source_publication_incomplete:") =>
                {
                    FailureClass::PendingDependencies
                }
                PipelineError::GroundingRepairRequired => FailureClass::Transient,
                PipelineError::GroundingRepairExhausted => FailureClass::Terminal,
                PipelineError::LeaseConflict(_) => FailureClass::LostLease,
                PipelineError::StorageError(error) => classify_storage(error),
                PipelineError::EmbeddingError(
                    elephant_embeddings::EmbeddingError::ProviderError(message)
                    | elephant_embeddings::EmbeddingError::StorageError(message),
                ) => classify_untyped(message),
                PipelineError::InvalidInput(message) if message.starts_with("stale_input:") => {
                    FailureClass::StaleInput
                }
                PipelineError::ExtractionFailure { code, detail, .. } => {
                    // A local dispatch marker already decided this attempt's
                    // physical retry; otherwise the SDK's typed cause decides,
                    // never keywords in the provider's message.
                    if detail.contains("recall_dispatch_")
                        || detail.contains("configuration_blocked:")
                    {
                        classify_untyped(detail)
                    } else {
                        classify_extraction_code(code).unwrap_or_else(|| classify_untyped(detail))
                    }
                }
                PipelineError::ExtractionError(message)
                | PipelineError::IngestionError(message) => classify_untyped(message),
                _ => FailureClass::Terminal,
            };
        }
        if let Some(error) =
            cause.downcast_ref::<elephant_storage::space_config_repository::SpaceResolutionError>()
        {
            return match error {
                elephant_storage::space_config_repository::SpaceResolutionError::Authorization(
                    elephant_types::provider_binding::ProviderAuthorizationError::WrongSpace,
                ) => FailureClass::Terminal,
                elephant_storage::space_config_repository::SpaceResolutionError::Authorization(
                    _,
                ) => FailureClass::ConfigurationBlocked,
                elephant_storage::space_config_repository::SpaceResolutionError::Storage(error) => {
                    classify_storage(error)
                }
            };
        }
        if let Some(error) = cause.downcast_ref::<StorageError>() {
            return classify_storage(error);
        }
    }
    classify_untyped(&error.to_string())
}

/// The durable, content-free code of an extraction integrity failure in
/// `error`, if it is one.
///
/// The reason text of an integrity failure is nested under the stage that
/// met it (for example `validate_artifacts failed`), and only the outermost
/// text of an error is kept on a failed work item. This code is what is
/// kept beside the stage, so that the failure is still recognizable after a
/// restart. It comes from a fixed vocabulary and never carries document
/// text, claim text or identifiers:
///
/// - `returned_metrics`: metrics returned by the handler would change, add
///   or introduce a frozen extraction value or a seal;
/// - `run_update`: a work run update would change a seal or the format;
/// - `seal_write`: the paired seal and artifact write was refused;
/// - `seal_missing`: the run requires a seal and holds none, or sealed none;
/// - `provenance_unreadable`: the run, its format or its seal cannot be
///   read or does not belong to the artifact;
/// - `records_differ`: the staged verdict records or their requests are
///   not the sealed ones;
/// - `claims_differ`: the staged claims, receipts or occurrence decisions
///   are not the sealed ones;
/// - `candidate_differs`: any other disagreement of the candidate with its
///   seal.
#[must_use]
pub fn integrity_reason_code(error: &anyhow::Error) -> Option<&'static str> {
    // The store's own refusals, in every form the classifier recognizes:
    // bare in the chain or wrapped unconverted in a pipeline error. (The
    // converted form is an integrity failure by its text, below.)
    for cause in error.chain() {
        let storage = cause.downcast_ref::<StorageError>().or_else(|| {
            match cause.downcast_ref::<PipelineError>() {
                Some(PipelineError::StorageError(storage)) => Some(storage),
                _ => None,
            }
        });
        match storage {
            Some(storage) if crate::scheduler::verdict_seal::is_write_once_refusal(storage) => {
                return Some("run_update");
            }
            Some(StorageError::DataIntegrityError(code))
                if code == elephant_storage::work_run_repository::SEAL_CONFLICT
                    || code == elephant_storage::work_run_repository::SEALS_ON_CREATE =>
            {
                return Some("seal_write");
            }
            _ => {}
        }
    }
    let reason = error.chain().find_map(|cause| {
        cause
            .downcast_ref::<PipelineError>()
            .filter(|error| crate::scheduler::verdict_seal::is_integrity_failure(error))
            .map(ToString::to_string)
    })?;
    let has = |words: &[&str]| words.iter().any(|word| reason.contains(word));
    Some(if has(&["returned metrics"]) {
        "returned_metrics"
    } else if has(&["work run update"]) {
        "run_update"
    } else if has(&["cannot seal this artifact"]) {
        "seal_write"
    } else if has(&["sealed none", "holds none"]) {
        "seal_missing"
    } else if has(&[
        "unreadable",
        "unknown contract",
        "cannot be found",
        "another space",
        "without a frozen",
        "not one this build seals",
        "frozen settings",
    ]) {
        "provenance_unreadable"
    } else if has(&["records", "requests"]) {
        "records_differ"
    } else if has(&["claim", "receipt", "row", "occurrence"]) {
        "claims_differ"
    } else {
        "candidate_differs"
    })
}

/// The stage contexts the worker itself attaches to a failed work kind.
/// Only these exact texts are kept as the stage of an integrity failure.
pub const TRUSTED_STAGES: [&str; 11] = [
    "build_doc_tree failed",
    "commit_artifacts failed",
    "embed_doc failed",
    "extract_assertions failed",
    "ingest_metadata failed",
    "ingest_source_stub failed",
    "plan_extraction failed",
    "render_doc failed",
    "triage_source failed",
    "upgrade_ingest_mode failed",
    "validate_artifacts failed",
];

/// The text kept on a failed work item and its run for `error`.
///
/// An extraction integrity failure is kept as `extraction_integrity:` and
/// its [`integrity_reason_code`], preceded by the stage that met it when
/// the outermost text of the error is one of the [`TRUSTED_STAGES`], for
/// example `validate_artifacts failed: extraction_integrity:records_differ`.
/// Any other outermost text (a context added elsewhere, which can carry
/// caller data, or the failure's own sentence) is not kept: the code stands
/// alone. Every error that is not an integrity failure is kept as its
/// outermost text, as before.
#[must_use]
pub fn durable_failure_text(error: &anyhow::Error) -> String {
    let Some(code) = integrity_reason_code(error) else {
        return error.to_string();
    };
    let prefix = crate::scheduler::verdict_seal::INTEGRITY_FAILURE_PREFIX;
    let outermost = error.to_string();
    TRUSTED_STAGES
        .iter()
        .find(|stage| **stage == outermost)
        .map_or_else(
            || format!("{prefix}{code}"),
            |stage| format!("{stage}: {prefix}{code}"),
        )
}

/// The retry class a typed extraction cause decides by itself. A provider
/// overload, server error, reset, incomplete response, stalled stream or rate
/// limit is transient; a network or call deadline is a timeout; rejected
/// provider credentials or model hold the work until the configuration is
/// repaired; a cause in the node's own content is terminal. Every other cause
/// defers to the diagnostic text.
#[must_use]
pub fn classify_extraction_code(code: &str) -> Option<FailureClass> {
    match code {
        "first_extraction_output_invalid"
        | "provider_server_error"
        | "provider_connection_reset"
        | "provider_response_incomplete"
        | "provider_stream_stalled"
        | "provider_rate_limit" => Some(FailureClass::Transient),
        "provider_network_timeout" | "provider_call_timeout" => Some(FailureClass::Timeout),
        "provider_authentication" | "provider_model_invalid" => {
            Some(FailureClass::ConfigurationBlocked)
        }
        // The node's own content: never retried on words in the provider body.
        "extraction_output_invalid"
        | "provider_request_invalid"
        | "provider_request_too_large"
        | "provider_context_limit"
        | "content_filtered"
        | "structured_output_invalid"
        | "output_token_limit"
        | "turn_limit" => Some(FailureClass::Terminal),
        _ => None,
    }
}

fn classify_storage(error: &StorageError) -> FailureClass {
    match error {
        StorageError::Conflict(message)
            if [
                "source_configuration_changed",
                "source_embedding_profile_changed",
                "source_embedding_profile_inactive",
                "source_embedding_profile_revoked",
            ]
            .iter()
            .any(|code| message.contains(code)) =>
        {
            FailureClass::ConfigurationBlocked
        }
        StorageError::Conflict(message) if message.contains("stale_source_publication") => {
            FailureClass::StaleInput
        }
        StorageError::Conflict(message) if message.contains("stale_attempt") => {
            FailureClass::LostLease
        }
        // A paired seal-and-artifact write offered to a run that is closed:
        // the attempt was interrupted or its lease recovered while it was
        // still running. Its authority is gone, like a lost lease; the
        // recovery that closed the run decides what the work item does next.
        StorageError::Conflict(message)
            if message.contains(elephant_storage::work_run_repository::SEAL_REFUSED) =>
        {
            FailureClass::LostLease
        }
        // An update that would add or change a verdict seal or the frozen
        // verification format: an integrity failure, whichever way the
        // storage error reached this point. Retrying cannot make it right.
        error if crate::scheduler::verdict_seal::is_write_once_refusal(error) => {
            FailureClass::Terminal
        }
        StorageError::ErasureInProgress
        | StorageError::ConnectionError(_)
        | StorageError::TransactionError(_) => FailureClass::Transient,
        error if error.publication_refusal_code().is_some() => FailureClass::Terminal,
        StorageError::Conflict(_) => FailureClass::Transient,
        // The embedded standing-authority fence returns Conflict, which already
        // receives bounded retries. Preserve that policy for the two exact native
        // query shapes from preparation and vector persistence. Other authority
        // text must not become retryable merely by containing this sentinel.
        StorageError::QueryError(message)
            if matches!(
                message.as_str(),
                "An error occurred: standing_watch_authority_changed_or_missing"
                    | "DocNode embedding transaction failed: An error occurred: standing_watch_authority_changed_or_missing"
            ) =>
        {
            FailureClass::Transient
        }
        StorageError::QueryError(message) => classify_untyped(message),
        _ => FailureClass::Terminal,
    }
}

fn classify_untyped(message: &str) -> FailureClass {
    let text = message.to_ascii_lowercase();
    // The typed local resolver emitted these before an SDK erased its type.
    // Check terminal/transient first: incidental words in a storage diagnostic
    // must not turn corruption into a prerequisite refund or an infinite poll.
    if text.contains("recall_dispatch_terminal:") {
        return FailureClass::Terminal;
    }
    if text.contains("recall_dispatch_transient:") {
        return FailureClass::Transient;
    }
    if text.contains("recall_dispatch_timeout:") {
        return FailureClass::Timeout;
    }
    if text.contains("recall_dispatch_stale_input:") {
        return FailureClass::StaleInput;
    }
    if text.contains("stale_attempt") {
        return FailureClass::LostLease;
    }
    if text.contains("source_publication_incomplete:") {
        return FailureClass::PendingDependencies;
    }
    // Physical SDK authorizer failures are wrapped by the dependency, so the
    // explicit local prerequisite marker need not be the outer display prefix.
    if text.contains("configuration_blocked:") {
        return FailureClass::ConfigurationBlocked;
    }
    if ["semantic_extractor_unavailable:", "unknown extractor_id"]
        .iter()
        .any(|prefix| text.starts_with(prefix))
    {
        return FailureClass::ConfigurationBlocked;
    }
    if ["timeout", "timed out", "deadline exceeded"]
        .iter()
        .any(|term| text.contains(term))
    {
        return FailureClass::Timeout;
    }
    if [
        "read or write conflict",
        "transaction can be retried",
        "temporarily unavailable",
        "rate limit",
        "too many requests",
        "connection reset",
        "broken pipe",
        // Provider overload or gateway failure (HTTP 502/503/529).
        "overloaded",
        "service unavailable",
        "bad gateway",
    ]
    .iter()
    .any(|term| text.contains(term))
    {
        return FailureClass::Transient;
    }
    FailureClass::Terminal
}

/// Quantity provenance. A reservation is always separate from consumption.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageBasis {
    /// All dispatched physical requests have complete measured totals.
    Measured,
    /// Consumption is estimated and remains distinct from measurement.
    Estimated,
    /// At least one dispatched request has incomplete usage.
    Unknown,
    /// No physical provider request was dispatched.
    NotStarted,
}

/// Stored in WorkRunMetrics.custom["usage"]. No invented currency conversion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AttemptUsage {
    /// Provenance of the consumed-quantity fields.
    pub basis: UsageBasis,
    /// Planned token reservation, separate from measured consumption.
    pub reserved_tokens: u32,
    /// Abstract budget reservation held before dispatch.
    pub reserved_budget_units: f64,
    /// Known cumulative consumption, possibly partial when basis is Unknown.
    pub measured_tokens: Option<u64>,
    /// Explicitly estimated consumption, separate from reservation and measurement.
    pub estimated_tokens: Option<u64>,
    /// Budget policy unit, abstract unless concrete pricing is recorded.
    pub budget_unit: String,
    /// Provider identity when a single applicable identity is known.
    pub provider: Option<String>,
    /// Model identity when a single applicable identity is known.
    pub model: Option<String>,
    /// Versioned pricing basis, absent when invoice calculation is unavailable.
    pub pricing_version: Option<String>,
    /// Currency only when justified by a concrete pricing basis.
    pub currency: Option<String>,
}

impl AttemptUsage {
    /// Create an unconsumed reservation before physical dispatch.
    #[must_use]
    pub fn reserved(tokens: u32, units: f64) -> Self {
        Self {
            basis: UsageBasis::NotStarted,
            reserved_tokens: tokens,
            reserved_budget_units: units,
            measured_tokens: None,
            estimated_tokens: None,
            budget_unit: "abstract".to_string(),
            provider: None,
            model: None,
            pricing_version: None,
            currency: None,
        }
    }

    /// Dispatch without a provider receipt remains unknown, including failures
    /// and cancellations. This never turns the reservation into used tokens.
    pub fn dispatched(&mut self) {
        self.basis = UsageBasis::Unknown;
    }

    /// Record a complete measured token total.
    pub fn measured(&mut self, tokens: u64) {
        self.basis = UsageBasis::Measured;
        self.measured_tokens = Some(tokens);
    }

    /// Record estimated consumption without claiming a measurement.
    pub fn estimated(&mut self, tokens: u64) {
        self.basis = UsageBasis::Estimated;
        self.estimated_tokens = Some(tokens);
    }

    /// Persist provenance and bounded legacy counters without a fabricated EUR value.
    ///
    /// # Errors
    /// Returns a receipt serialization error.
    pub fn write_metrics(&self, metrics: &mut WorkRunMetrics) -> Result<(), serde_json::Error> {
        metrics.tokens_used = self
            .measured_tokens
            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
            .unwrap_or(0);
        // Historical field retained on the wire; never label abstract units EUR.
        metrics.estimated_cost_euros = 0.0;
        metrics
            .custom
            .insert("usage".to_string(), serde_json::to_value(self)?);
        Ok(())
    }

    /// Read typed usage while preserving absence in historical receipts.
    ///
    /// # Errors
    /// Returns an error for malformed stored usage.
    pub fn from_metrics(metrics: &WorkRunMetrics) -> Result<Option<Self>, serde_json::Error> {
        metrics
            .custom
            .get("usage")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
    }

    /// Budget policy uses explicit abstract units for measured tokens only.
    /// Unknown usage is visible but cannot fabricate a provider invoice.
    #[must_use]
    pub fn accounted_units(&self) -> f64 {
        self.measured_tokens
            .map_or(0.0, |tokens| tokens as f64 * 0.000_001)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::float_cmp)]
    use super::*;

    #[test]
    fn an_integrity_failure_is_kept_as_its_stage_and_a_content_free_code() {
        use crate::scheduler::verdict_seal::integrity_error;
        let nested = |reason: &str| {
            anyhow::Error::new(integrity_error(reason.to_string()))
                .context("validate_artifacts failed")
        };
        for (reason, code) in [
            (
                "returned metrics changed the frozen verification format",
                "returned_metrics",
            ),
            (
                "a work run update would add or change a sealed extraction reference (x)",
                "run_update",
            ),
            (
                "the producing run cannot seal this artifact (work_run_seal_conflict)",
                "seal_write",
            ),
            (
                "the run requires a seal and holds none for the artifact",
                "seal_missing",
            ),
            (
                "verdict records are present but the producing run sealed none",
                "seal_missing",
            ),
            (
                "the run's verdict seal is unreadable",
                "provenance_unreadable",
            ),
            (
                "the producing run of the artifact cannot be found",
                "provenance_unreadable",
            ),
            (
                "the staged verdict records differ from the sealed ones",
                "records_differ",
            ),
            (
                "a staged claim does not hold the sealed receipt",
                "claims_differ",
            ),
            (
                "the sealed outcome is not the one the frozen policy requires",
                "candidate_differs",
            ),
        ] {
            let error = nested(reason);
            assert_eq!(integrity_reason_code(&error), Some(code), "{reason}");
            assert_eq!(
                durable_failure_text(&error),
                format!("validate_artifacts failed: extraction_integrity:{code}")
            );
            // Without a stage only the code is kept; the sentence is not.
            let bare = anyhow::Error::new(integrity_error(reason.to_string()));
            assert_eq!(
                durable_failure_text(&bare),
                format!("extraction_integrity:{code}")
            );
        }
        // Whatever the nested reason says, nothing of it is kept; a stage
        // that is not one of the worker's own is not kept either, however
        // it is nested.
        let secret = "the staged claim \"Alice owes Bob 100\" differs from the sealed row";
        for error in [
            anyhow::Error::new(integrity_error(secret.into())).context("note:7f3a-private-id"),
            anyhow::Error::new(integrity_error(secret.into()))
                .context("validate_artifacts failed")
                .context("note:7f3a-private-id"),
            anyhow::Error::new(integrity_error(secret.into())).context("s".repeat(500)),
        ] {
            assert_eq!(
                durable_failure_text(&error),
                "extraction_integrity:claims_differ"
            );
        }
        // Every worker stage is kept exactly.
        for stage in TRUSTED_STAGES {
            let error = anyhow::Error::new(integrity_error(secret.into())).context(stage);
            assert_eq!(
                durable_failure_text(&error),
                format!("{stage}: extraction_integrity:claims_differ")
            );
        }
        // Other errors are kept as before.
        let other = anyhow::Error::new(PipelineError::ValidationError("plain".into()))
            .context("validate_artifacts failed");
        assert_eq!(integrity_reason_code(&other), None);
        assert_eq!(durable_failure_text(&other), "validate_artifacts failed");
    }

    #[test]
    fn source_replacement_refusals_stop_retries_but_moved_inputs_can_retry() {
        for error in [
            StorageError::Conflict("source_erasure_shared_semantic_reference".into()),
            StorageError::Conflict("source_support_fingerprint_changed".into()),
            StorageError::SourceHasDependents(vec!["dependent".into()]),
        ] {
            let failure = anyhow::Error::new(error).context("source replacement");
            assert_eq!(classify_failure(&failure), FailureClass::Terminal);
        }
        for code in ["canonical_epoch_changed", "canonical_inputs_changed"] {
            let failure = anyhow::Error::new(StorageError::Conflict(code.into()));
            assert_eq!(classify_failure(&failure), FailureClass::Transient);
        }
    }

    #[test]
    fn a_refused_seal_or_format_update_is_terminal_and_other_conflicts_stay_transient() {
        use crate::scheduler::verdict_seal::is_integrity_failure;
        use elephant_storage::work_run_repository::WRITE_ONCE_CONFLICT;
        let refused = || StorageError::Conflict(WRITE_ONCE_CONFLICT.into());
        // As a pipeline error it is an integrity failure by its reason.
        let converted = PipelineError::from(refused());
        assert!(is_integrity_failure(&converted), "{converted}");
        // Terminal however the storage error travelled: converted, wrapped
        // without conversion, or bare.
        // The durable text is the same code in every form, with the stage
        // only when it is one of the worker's own.
        for (error, kept) in [
            (
                anyhow::Error::new(converted),
                "extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(PipelineError::StorageError(refused())),
                "extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(refused()),
                "extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(refused()).context("settling the attempt"),
                "extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(PipelineError::StorageError(refused()))
                    .context("validate_artifacts failed"),
                "validate_artifacts failed: extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(refused()).context("commit_artifacts failed"),
                "commit_artifacts failed: extraction_integrity:run_update",
            ),
            (
                anyhow::Error::new(PipelineError::from(refused()))
                    .context("extract_assertions failed"),
                "extract_assertions failed: extraction_integrity:run_update",
            ),
        ] {
            let class = classify_failure(&error);
            assert_eq!(class, FailureClass::Terminal, "{error:#}");
            assert_eq!(retry_action(class, 1, 3, 5, 60), RetryAction::Fail);
            assert_eq!(durable_failure_text(&error), kept, "{error:#}");
        }
        // The paired write's own refusal, bare, is terminal and coded too.
        let seal_conflict = anyhow::Error::new(StorageError::DataIntegrityError(
            elephant_storage::work_run_repository::SEAL_CONFLICT.into(),
        ))
        .context("extract_assertions failed");
        assert_eq!(classify_failure(&seal_conflict), FailureClass::Terminal);
        assert_eq!(
            durable_failure_text(&seal_conflict),
            "extract_assertions failed: extraction_integrity:seal_write"
        );
        // Ordinary diagnostics are stored as before, conflicts included.
        for (error, kept) in [
            (
                anyhow::Error::new(StorageError::Conflict("any other conflict".into()))
                    .context("settling the attempt"),
                "settling the attempt".to_string(),
            ),
            (
                anyhow::Error::new(StorageError::Conflict("any other conflict".into())),
                StorageError::Conflict("any other conflict".into()).to_string(),
            ),
            (
                anyhow::Error::new(PipelineError::ValidationError("plain".into()))
                    .context("validate_artifacts failed"),
                "validate_artifacts failed".to_string(),
            ),
        ] {
            assert_eq!(integrity_reason_code(&error), None);
            assert_eq!(durable_failure_text(&error), kept);
        }
        // Every other storage conflict keeps its class, including the update
        // that lost a race with a concurrent change of the run.
        for other in [
            "work_run_changed_during_write_once_update",
            "any other conflict",
        ] {
            let error =
                anyhow::Error::new(PipelineError::from(StorageError::Conflict(other.into())));
            assert_eq!(classify_failure(&error), FailureClass::Transient, "{other}");
        }
        // A seal offered to a closed run has the disposition of a lost
        // attempt: abandoned by this worker, never retried by it.
        let closed = anyhow::Error::new(PipelineError::from(StorageError::Conflict(
            elephant_storage::work_run_repository::SEAL_REFUSED.into(),
        )));
        assert_eq!(classify_failure(&closed), FailureClass::LostLease);
        assert_eq!(
            retry_action(FailureClass::LostLease, 1, 3, 5, 60),
            RetryAction::Abandon
        );
    }

    #[test]
    fn typed_space_authorization_blocks_but_outage_remains_transient() {
        use elephant_storage::space_config_repository::SpaceResolutionError;
        use elephant_types::provider_binding::ProviderAuthorizationError;
        let denied = anyhow::Error::new(SpaceResolutionError::Authorization(
            ProviderAuthorizationError::MissingSpace,
        ));
        assert_eq!(
            classify_failure(&denied),
            FailureClass::ConfigurationBlocked
        );
        let outage = anyhow::Error::new(SpaceResolutionError::Storage(
            StorageError::ConnectionError("offline".into()),
        ));
        assert_eq!(classify_failure(&outage), FailureClass::Transient);
    }

    #[test]
    fn typed_erasure_reservation_is_transient_directly_and_through_pipeline() {
        assert_eq!(
            classify_failure(&anyhow::Error::new(StorageError::ErasureInProgress)),
            FailureClass::Transient
        );
        assert_eq!(
            classify_failure(&anyhow::Error::new(PipelineError::StorageError(
                StorageError::ErasureInProgress
            ))),
            FailureClass::Transient
        );
        assert_eq!(
            classify_failure(&anyhow::Error::new(PipelineError::InvalidInput(
                "erasure temporarily unavailable".into()
            ))),
            FailureClass::Terminal
        );
    }

    #[test]
    fn pending_dependencies_recheck_without_provider_backoff() {
        // Completed local children must become eligible for a fresh fenced
        // claim after a short bounded wait, even after repeated waits or
        // when the provider retry policy allows a long backoff.
        for attempt in [1, 3, 100, u32::MAX] {
            for (base, cap) in [
                (-1, 0),
                (1, 1),
                (10, 120),
                (120, 3600),
                (i64::MAX, i64::MAX),
            ] {
                assert_eq!(
                    retry_action(FailureClass::PendingDependencies, attempt, 3, base, cap),
                    RetryAction::Blocked { delay_secs: 5 },
                );
            }
        }
        // Configuration blocks retain their separate recovery interval; this
        // change does not accelerate outbound provider retry or renew authority.
        assert_eq!(
            retry_action(FailureClass::ConfigurationBlocked, 100, 3, 10, 120),
            RetryAction::Blocked { delay_secs: 120 },
        );
        assert_eq!(
            retry_action(FailureClass::Transient, 2, 3, 10, 120),
            RetryAction::Retry { delay_secs: 20 },
        );
        assert_eq!(
            retry_action(FailureClass::Timeout, 3, 3, 10, 120),
            RetryAction::Fail,
        );
    }

    #[test]
    fn exact_native_standing_fence_failures_keep_bounded_retry_parity() {
        let sentinel = "standing_watch_authority_changed_or_missing";
        let embedded = anyhow::Error::new(StorageError::Conflict(sentinel.into()));
        assert_eq!(classify_failure(&embedded), FailureClass::Transient);
        for message in [
            format!("An error occurred: {sentinel}"),
            format!("DocNode embedding transaction failed: An error occurred: {sentinel}"),
        ] {
            let direct = anyhow::Error::new(StorageError::QueryError(message.clone()));
            let wrapped = anyhow::Error::new(PipelineError::StorageError(
                StorageError::QueryError(message.clone()),
            ));
            for error in [&direct, &wrapped] {
                let class = classify_failure(error);
                assert_eq!(class, FailureClass::Transient);
                assert_eq!(
                    retry_action(class, 1, 3, 10, 120),
                    RetryAction::Retry { delay_secs: 10 },
                );
                assert_eq!(retry_action(class, 3, 3, 10, 120), RetryAction::Fail);
            }
            // Typed denial/corruption and incidental query text do not inherit
            // the native guard's retry policy. No source authority is renewed.
            for error in [
                anyhow::Error::new(PipelineError::SecurityViolation(message.clone())),
                anyhow::Error::new(StorageError::DataIntegrityError(message.clone())),
                anyhow::Error::new(StorageError::QueryError(format!("input: {message}"))),
                anyhow::Error::new(StorageError::QueryError(format!("{message}; denied"))),
            ] {
                assert_eq!(classify_failure(&error), FailureClass::Terminal);
            }
        }
        assert_eq!(
            classify_failure(&anyhow::Error::new(StorageError::QueryError(
                sentinel.into()
            ))),
            FailureClass::Terminal,
        );
    }

    #[test]
    fn deadline_and_transient_share_bounded_retry_policy() {
        assert_eq!(
            retry_action(FailureClass::Timeout, 1, 3, 5, 60),
            RetryAction::Retry { delay_secs: 5 }
        );
        assert_eq!(
            retry_action(FailureClass::Timeout, 3, 3, 5, 60),
            RetryAction::Fail
        );
        assert_eq!(
            retry_action(FailureClass::ConfigurationBlocked, 100, 3, 5, 60),
            RetryAction::Blocked { delay_secs: 60 }
        );
        assert_eq!(
            retry_action(FailureClass::LostLease, 1, 3, 5, 60),
            RetryAction::Abandon
        );
    }

    #[test]
    fn typed_security_error_is_not_retried_due_to_words_in_message() {
        let error = anyhow::Error::new(PipelineError::SecurityViolation(
            "timeout while checking denied scope".to_string(),
        ));
        assert_eq!(classify_failure(&error), FailureClass::Terminal);
    }

    #[test]
    fn wrapped_dispatch_budget_refusal_remains_recoverable_but_typed_denial_wins() {
        let message = "Invalid request: provider_authorization: Embedding provider error: configuration_blocked: unpriced finite job";
        let callback = anyhow::Error::new(PipelineError::ExtractionError(message.into()));
        assert_eq!(
            classify_failure(&callback),
            FailureClass::ConfigurationBlocked
        );
        let input = anyhow::Error::new(PipelineError::InvalidInput(message.into()));
        assert_eq!(classify_failure(&input), FailureClass::Terminal);
    }

    #[test]
    fn reserved_and_unknown_tokens_never_become_consumption() {
        let mut usage = AttemptUsage::reserved(400_000, 2.0);
        let mut metrics = WorkRunMetrics::default();
        usage.write_metrics(&mut metrics).expect("initial receipt");
        assert_eq!(metrics.tokens_used, 0);
        usage.dispatched();
        usage
            .write_metrics(&mut metrics)
            .expect("failed or cancelled receipt");
        assert_eq!(metrics.tokens_used, 0);
        assert_eq!(usage.basis, UsageBasis::Unknown);
        assert_eq!(usage.accounted_units(), 0.0);
        usage.measured(12);
        usage.write_metrics(&mut metrics).expect("provider receipt");
        assert_eq!(metrics.tokens_used, 12);
        assert_eq!(metrics.estimated_cost_euros, 0.0);
        assert_eq!(
            AttemptUsage::from_metrics(&metrics).expect("decode"),
            Some(usage)
        );
    }
    /// Recall review R-B01 (2026-11-05, acceptance test for the fix release).
    /// An embedding provider's 503 / overload and an untyped extraction error
    /// carrying a provider overload are transient. RED on 31f4936: the keyword
    /// list misses them and the default is Terminal, which fails the whole
    /// publication.
    #[test]
    fn review_b01_untyped_provider_overload_is_transient() {
        let cases = [
            anyhow::Error::new(PipelineError::EmbeddingError(
                elephant_embeddings::EmbeddingError::ProviderError(
                    "HTTP 503 Service Unavailable".into(),
                ),
            ))
            .context("embed_doc failed"),
            anyhow::Error::new(PipelineError::EmbeddingError(
                elephant_embeddings::EmbeddingError::ProviderError("HTTP 529: Overloaded".into()),
            ))
            .context("embed_doc failed"),
            anyhow::Error::new(PipelineError::ExtractionError(
                "Agent run failed: LLM error (anthropic): Overloaded".into(),
            ))
            .context("extract_assertions failed"),
            anyhow::Error::new(PipelineError::ExtractionError(
                "Agent run failed: LLM error (openai): 502 Bad Gateway".into(),
            ))
            .context("extract_assertions failed"),
        ];
        let not_retried: Vec<_> = cases
            .iter()
            .map(|error| (format!("{error:#}"), classify_failure(error)))
            .filter(|(_, class)| !matches!(class, FailureClass::Transient | FailureClass::Timeout))
            .collect();
        assert!(
            not_retried.is_empty(),
            "provider overloads classified as non-retryable: {not_retried:#?}"
        );
    }

    #[test]
    fn a_content_failure_is_terminal_whatever_its_provider_body_says() {
        for code in [
            "provider_request_invalid",
            "provider_request_too_large",
            "provider_context_limit",
            "content_filtered",
            "structured_output_invalid",
            "output_token_limit",
            "turn_limit",
        ] {
            let error = anyhow::Error::new(PipelineError::ExtractionFailure {
                stage: "agent_run",
                code,
                detail: "Invalid request: model is overloaded; rate limit; timeout".into(),
            });
            assert_eq!(classify_failure(&error), FailureClass::Terminal, "{code}");
        }
        let error = anyhow::Error::new(PipelineError::ExtractionFailure {
            stage: "agent_run",
            code: "provider_model_invalid",
            detail: "Model not found: overloaded".into(),
        });
        assert_eq!(classify_failure(&error), FailureClass::ConfigurationBlocked);
    }

    #[test]
    fn storage_decorated_incomplete_proof_keeps_pending_without_retry_exhaustion() {
        let error = anyhow::Error::new(PipelineError::InvalidState(
            "Conflict: source_publication_incomplete:embedding_work_pending".into(),
        ));
        let class = classify_failure(&error);
        assert_eq!(class, FailureClass::PendingDependencies);
        assert!(matches!(
            retry_action(class, 900, 3, 5, 60),
            RetryAction::Blocked { .. }
        ));
        let blocked = anyhow::Error::new(PipelineError::ConfigError("revoked binding".into()))
            .context("render_doc failed");
        assert_eq!(
            classify_failure(&blocked),
            FailureClass::ConfigurationBlocked
        );
    }
}
