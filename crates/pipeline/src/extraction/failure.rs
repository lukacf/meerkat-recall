//! Safe cause codes from typed SDK errors, separate from retry classification.

use meerkat::{AgentError, BuildAgentError};
use meerkat_core::error::{LlmFailureReason, LlmProviderErrorKind};

use crate::PipelineError;

pub(super) fn run(stage: &'static str, prefix: &str, error: &AgentError) -> PipelineError {
    PipelineError::ExtractionFailure {
        stage,
        code: run_code(error),
        detail: format!("{prefix}: {error}"),
    }
}

pub(super) fn build(stage: &'static str, prefix: &str, error: &BuildAgentError) -> PipelineError {
    let code = match error {
        BuildAgentError::UnknownProvider { .. } => "provider_model_invalid",
        BuildAgentError::LlmClient(_) => "provider_client_setup",
        BuildAgentError::McpSetup(_) => "mcp_setup",
        BuildAgentError::ToolDispatcher(_) | BuildAgentError::DeclaredToolUnknown(_) => {
            "tool_setup"
        }
        BuildAgentError::Config(_) => "agent_configuration",
        _ => "agent_build",
    };
    PipelineError::ExtractionFailure {
        stage,
        code,
        detail: format!("{prefix}: {error}"),
    }
}

fn run_code(error: &AgentError) -> &'static str {
    match error.primary_error() {
        AgentError::Llm { reason, .. } => llm_code(reason),
        AgentError::TokenBudgetExceeded { .. } => "token_budget_exceeded",
        AgentError::TimeBudgetExceeded { .. } => "time_budget_exceeded",
        AgentError::ToolCallBudgetExceeded { .. } => "tool_budget_exceeded",
        AgentError::MaxTokensReached { .. } => "output_token_limit",
        AgentError::MaxTurnsReached { .. } => "turn_limit",
        AgentError::StructuredOutputValidationFailed { .. } => "structured_output_invalid",
        AgentError::InvalidOutputSchema(_) => "output_schema_invalid",
        AgentError::McpError(_) => "mcp_transport",
        AgentError::Tool { .. } => "tool_execution",
        AgentError::AuthReauthRequired { .. } => "provider_authentication",
        AgentError::ContentFiltered { .. } => "content_filtered",
        AgentError::Cancelled => "cancelled",
        AgentError::TerminalFailure {
            cause_kind: meerkat_core::turn_execution_authority::TurnTerminalCauseKind::LlmFailure,
            message,
            ..
        } => terminal_llm_code(message).unwrap_or("provider_error"),
        AgentError::TerminalFailure { cause_kind, .. } => terminal_code(*cause_kind),
        _ => "agent_run",
    }
}

fn llm_code(reason: &LlmFailureReason) -> &'static str {
    match reason {
        LlmFailureReason::RateLimited { .. } => "provider_rate_limit",
        LlmFailureReason::ContextExceeded { .. } => "provider_context_limit",
        LlmFailureReason::AuthError => "provider_authentication",
        LlmFailureReason::InvalidModel(_) => "provider_model_invalid",
        LlmFailureReason::NetworkTimeout { .. } => "provider_network_timeout",
        LlmFailureReason::CallTimeout { .. } => "provider_call_timeout",
        LlmFailureReason::StreamStalled { .. } => "provider_stream_stalled",
        LlmFailureReason::ProviderError(error) => match error.kind {
            LlmProviderErrorKind::QuotaExhausted => "provider_quota_exhausted",
            LlmProviderErrorKind::RequestTooLarge => "provider_request_too_large",
            LlmProviderErrorKind::InvalidRequest => "provider_request_invalid",
            LlmProviderErrorKind::OperationRefused => "provider_operation_refused",
            LlmProviderErrorKind::OperationAuthorizationUnavailable => {
                "provider_authority_unavailable"
            }
            LlmProviderErrorKind::OperationObservationUnavailable => {
                "provider_observation_unavailable"
            }
            LlmProviderErrorKind::AuthorizationRouteChanged => "provider_route_changed",
            LlmProviderErrorKind::ContentFiltered => "content_filtered",
            LlmProviderErrorKind::PolicyStop => "provider_policy_stop",
            LlmProviderErrorKind::ServerError | LlmProviderErrorKind::ServerOverloaded => {
                "provider_server_error"
            }
            LlmProviderErrorKind::ConnectionReset => "provider_connection_reset",
            LlmProviderErrorKind::StreamParseError => "provider_stream_invalid",
            LlmProviderErrorKind::IncompleteResponse => "provider_response_incomplete",
            LlmProviderErrorKind::Unknown => "provider_error",
        },
        _ => "provider_error",
    }
}

/// The provider cause of an LLM-failure terminal turn. The SDK keeps only the
/// text of the failed call: "LLM failure terminal turn: LLM error (<provider>):
/// <cause>". Only that SDK-written head is read, never the provider's body.
fn terminal_llm_code(message: &str) -> Option<&'static str> {
    let rest = message.strip_prefix("LLM failure terminal turn: LLM error (")?;
    let (_, cause) = rest.split_once("): ")?;
    // Recall's own dispatch guard refused the call; its marker is Recall text.
    if cause.starts_with("Authentication failed: ")
        && cause.contains("recall_dispatch_terminal: Invalid state: repair_spend_unknown:")
    {
        return Some("repair_spend_unknown");
    }
    [
        ("Rate limited", "provider_rate_limit"),
        ("Server overloaded", "provider_server_error"),
        ("Server error: ", "provider_server_error"),
        ("Network timeout after ", "provider_network_timeout"),
        ("Connection reset", "provider_connection_reset"),
        ("Invalid request: ", "provider_request_invalid"),
        ("Request too large: ", "provider_request_too_large"),
        ("Context length exceeded: ", "provider_context_limit"),
        ("Content filtered: ", "content_filtered"),
        ("Authentication failed: ", "provider_authentication"),
        ("Invalid API key", "provider_authentication"),
        ("Model not found: ", "provider_model_invalid"),
    ]
    .into_iter()
    .find_map(|(head, code)| cause.starts_with(head).then_some(code))
}

pub(super) const fn terminal_code(
    cause: meerkat_core::turn_execution_authority::TurnTerminalCauseKind,
) -> &'static str {
    use meerkat_core::turn_execution_authority::TurnTerminalCauseKind as Cause;
    match cause {
        Cause::BudgetExhausted => "extraction_budget_exceeded",
        Cause::TimeBudgetExceeded => "time_budget_exceeded",
        Cause::TurnLimitReached => "turn_limit",
        Cause::StructuredOutputValidationFailed => "structured_output_invalid",
        Cause::RetryExhausted => "provider_retries_exhausted",
        Cause::LlmFailure => "provider_error",
        Cause::ToolFailure => "tool_execution",
        Cause::HookDenied => "hook_denied",
        Cause::HookFailure => "hook_failure",
        Cause::RuntimeApplyFailure => "runtime_apply_failure",
        Cause::FatalFailure => "agent_terminal_failure",
        Cause::Unknown => "agent_terminal_unknown",
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::panic)]
    use super::*;
    use crate::scheduler::execution_contract::classify_failure;

    #[test]
    fn provider_quota_and_build_failures_use_typed_causes_not_private_text() {
        let error = AgentError::llm(
            "test",
            LlmFailureReason::ProviderError(meerkat_core::error::LlmProviderError::non_retryable(
                LlmProviderErrorKind::QuotaExhausted,
                serde_json::json!({"private": "PRIVATE_SOURCE"}),
            )),
            "misleading timeout SYNTHETIC_SECRET",
        );
        assert_eq!(run_code(&error), "provider_quota_exhausted");
        let error = BuildAgentError::UnknownProvider {
            model: "SYNTHETIC_SECRET".into(),
        };
        assert!(matches!(
            build("agent_build", "Agent build failed", &error),
            PipelineError::ExtractionFailure {
                stage: "agent_build",
                code: "provider_model_invalid",
                ..
            }
        ));
    }

    /// Recall review R-B01 (2026-11-05, acceptance test for the fix release).
    /// A provider overload, server error, reset, incomplete response or stalled
    /// stream is transient: the stage must be retried, not fail the whole
    /// publication. The typed cause (see `llm_code`) already says so; the retry
    /// class must follow it rather than keywords in the provider's message.
    /// RED on 31f4936 and candidate-1 4f403ac: classified Terminal.
    #[test]
    fn review_b01_provider_transient_failures_are_retried_not_terminal() {
        use crate::scheduler::execution_contract::FailureClass;
        use meerkat_core::error::LlmProviderError;
        let cases = [
            (
                LlmFailureReason::ProviderError(LlmProviderError::retryable(
                    LlmProviderErrorKind::ServerOverloaded,
                    serde_json::json!({"type": "overloaded_error"}),
                )),
                "Overloaded",
            ),
            (
                LlmFailureReason::ProviderError(LlmProviderError::retryable(
                    LlmProviderErrorKind::ServerError,
                    serde_json::json!({"status": 500}),
                )),
                "The server had an error while processing your request",
            ),
            (
                LlmFailureReason::ProviderError(LlmProviderError::retryable(
                    LlmProviderErrorKind::ConnectionReset,
                    serde_json::json!({}),
                )),
                "error sending request for url",
            ),
            (
                LlmFailureReason::ProviderError(LlmProviderError::retryable(
                    LlmProviderErrorKind::IncompleteResponse,
                    serde_json::json!({}),
                )),
                "stream ended before the response completed",
            ),
            (
                LlmFailureReason::StreamStalled {
                    inactivity_ms: 60_000,
                },
                "no stream events for 60000 ms",
            ),
        ];
        let mut not_retried = Vec::new();
        for (reason, message) in cases {
            let error = AgentError::llm("openai", reason.clone(), message);
            let code = run_code(&error);
            let failure = anyhow::Error::new(run("agent_run", "Agent run failed", &error))
                .context("extract_assertions failed");
            let class = classify_failure(&failure);
            if !matches!(class, FailureClass::Transient | FailureClass::Timeout) {
                not_retried.push(format!("{code} ({message}) -> {class:?}"));
            }
        }
        assert!(
            not_retried.is_empty(),
            "transient provider failures that fail the whole publication: {not_retried:#?}"
        );
    }

    #[test]
    fn sdk_causes_survive_context_without_changing_retry_classification() {
        let cases = [
            (
                AgentError::MaxTokensReached {
                    turn: 1,
                    partial: "SYNTHETIC_SECRET".into(),
                },
                "output_token_limit",
            ),
            (
                AgentError::llm(
                    "test",
                    LlmFailureReason::ContextExceeded {
                        max: 8192,
                        requested: 9000,
                    },
                    "SYNTHETIC_SECRET",
                ),
                "provider_context_limit",
            ),
            (
                AgentError::llm(
                    "test",
                    LlmFailureReason::RateLimited { retry_after: None },
                    "rate limit SYNTHETIC_SECRET",
                ),
                "provider_rate_limit",
            ),
            (
                AgentError::TimeBudgetExceeded {
                    elapsed_secs: 301,
                    limit_secs: 300,
                },
                "time_budget_exceeded",
            ),
            (
                AgentError::StructuredOutputValidationFailed {
                    attempts: 3,
                    reason: "SYNTHETIC_SECRET".into(),
                    last_output: "PRIVATE_SOURCE".into(),
                },
                "structured_output_invalid",
            ),
        ];
        for (error, expected) in cases {
            let original = anyhow::Error::new(PipelineError::ExtractionError(format!(
                "Agent run failed: {error}"
            )))
            .context("extract_assertions failed");
            let repaired = run("agent_run", "Agent run failed", &error);
            let PipelineError::ExtractionFailure { code, stage, .. } = &repaired else {
                panic!("typed cause missing")
            };
            assert_eq!(*code, expected);
            assert_eq!(*stage, "agent_run");
            assert!(!code.contains("SYNTHETIC_SECRET"));
            let repaired = anyhow::Error::new(repaired).context("extract_assertions failed");
            assert_eq!(classify_failure(&repaired), classify_failure(&original));
        }
    }
}
