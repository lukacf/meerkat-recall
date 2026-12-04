#![allow(missing_docs)]
//! Status-only MCP tools for events and assertions.
//!
//! Implements:
//! - `get_record_status`
//! - `set_event_status`
//! - `set_assertion_resolution`
//!
//! A status change keeps the stored envelope and every other field exactly,
//! so it never widens who can read the row. The caller must already be able
//! to read and write the stored row.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};

use elephant_storage::public_mutation::PublicMutation;
use elephant_storage::record_status::{
    assertion_status, change_assertion_resolution, change_event_status, event_status,
    StatusChangeError,
};
use elephant_storage::{parse_id, AssertionRepository, EventRepository, Repository};
use elephant_types::ids::TableName;
use elephant_types::public_error::{ErrorCode, PublicError};
use elephant_types::records::{Assertion, Event, EventStatus, ResolutionStatus};

use crate::coercion::coerce_params;
use crate::error::{McpError, McpResult};
use crate::tools::ToolResponse;

use super::{ToolContext, ToolHandler};

fn public(code: ErrorCode, message: impl Into<String>) -> McpError {
    McpError::Public(PublicError::new(code, message))
}

fn status_error(error: StatusChangeError) -> McpError {
    match error {
        StatusChangeError::Invalid(message) => public(ErrorCode::InvalidRequest, message),
        StatusChangeError::Stale | StatusChangeError::HistoricalLineageUnresolved => {
            public(ErrorCode::ConflictGeneration, error.to_string())
        }
        StatusChangeError::Storage(error) => McpError::StorageError(error),
    }
}

fn success<T: serde::Serialize>(value: T) -> McpResult<Value> {
    serde_json::to_value(ToolResponse::success(value))
        .map_err(|error| McpError::ExecutionError(error.to_string()))
}

fn space(ctx: &ToolContext) -> McpResult<String> {
    if ctx.principal.space_id.is_empty() {
        return Err(public(ErrorCode::ForbiddenSpace, "missing space_id"));
    }
    Ok(ctx.principal.space_id.clone())
}

fn actor(ctx: &ToolContext) -> &str {
    ctx.verified_caller()
        .map_or("trusted:mcp", |caller| caller.claims().sub.as_str())
}

/// The live stored event, readable and writable by the caller and visible to
/// it through the current read.
async fn writable_event(ctx: &ToolContext, space_id: &str, id: &str) -> McpResult<Event> {
    let rid = parse_id(id, TableName::Event)
        .map_err(|error| McpError::InvalidParameters(error.to_string()))?;
    let event = EventRepository::new(ctx.storage.clone())
        .get(space_id, &rid)
        .await?
        .ok_or_else(|| public(ErrorCode::NotFound, "Requested record was not found"))?;
    for scope in ["read:event", "write:event"] {
        ctx.authz
            .authorize_record_write(&ctx.principal, &event, scope)
            .map_err(|_| public(ErrorCode::ForbiddenSpace, "Operation not permitted"))?;
    }
    // Not found when the current read would not show it; the stored row,
    // not its projection, is what gets changed.
    crate::current_read::require(ctx, event.clone(), "read:event").await?;
    Ok(event)
}

/// The live stored assertion, readable and writable by the caller and visible
/// to it through the current read.
async fn writable_assertion(ctx: &ToolContext, space_id: &str, id: &str) -> McpResult<Assertion> {
    let rid = parse_id(id, TableName::Assertion)
        .map_err(|error| McpError::InvalidParameters(error.to_string()))?;
    let assertion = AssertionRepository::new(ctx.storage.clone())
        .get(space_id, &rid)
        .await?
        .ok_or_else(|| public(ErrorCode::NotFound, "Requested record was not found"))?;
    for scope in ["read:assertion", "write:assertion"] {
        ctx.authz
            .authorize_record_write(&ctx.principal, &assertion, scope)
            .map_err(|_| public(ErrorCode::ForbiddenSpace, "Operation not permitted"))?;
    }
    crate::current_read::require(ctx, assertion.clone(), "read:assertion").await?;
    Ok(assertion)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetRecordStatusInput {
    id: String,
}

pub struct GetRecordStatusHandler;

#[async_trait]
impl ToolHandler for GetRecordStatusHandler {
    fn name(&self) -> &'static str {
        "get_record_status"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Get the status and fingerprint of an event or assertion you may change.\n\n",
            "Pass the fingerprint as `expected_fingerprint` to `set_event_status` or ",
            "`set_assertion_resolution`.\n\n",
            "Example:\n",
            r#"{ "id": "event:550e8400-e29b-41d4-a716-446655440000" }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["id"],
            "additionalProperties": false,
            "properties": { "id": { "type": "string" } }
        })
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let input: GetRecordStatusInput =
            serde_json::from_value(coerce_params(params, &self.input_schema()))
                .map_err(|error| McpError::InvalidParameters(error.to_string()))?;
        let space_id = space(ctx)?;
        let status = if input.id.starts_with("assertion:") {
            assertion_status(&writable_assertion(ctx, &space_id, &input.id).await?)
        } else {
            event_status(&writable_event(ctx, &space_id, &input.id).await?)
        };
        success(status.map_err(status_error)?)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetEventStatusInput {
    id: String,
    status: EventStatus,
    reason: String,
    #[serde(default)]
    expected_fingerprint: Option<String>,
}

pub struct SetEventStatusHandler;

#[async_trait]
impl ToolHandler for SetEventStatusHandler {
    fn name(&self) -> &'static str {
        "set_event_status"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Supersede, reject or reinstate an existing event without changing anything else.\n\n",
            "`superseded` or `rejected` from approved/candidate; `approved` from superseded/rejected. ",
            "The reason (1-1024 characters) goes on the audit row.\n\n",
            "Example:\n",
            r#"{ "id": "event:550e8400-e29b-41d4-a716-446655440000", "status": "superseded", "reason": "Replaced by a later confirmation" }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["id", "status", "reason"],
            "additionalProperties": false,
            "properties": {
                "id": { "type": "string" },
                "status": { "type": "string", "enum": ["approved", "superseded", "rejected"] },
                "reason": { "type": "string", "minLength": 1, "maxLength": 1024 },
                "expected_fingerprint": { "type": "string" }
            }
        })
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "The mutation fence spans authorization of the stored row and its commit."
    )]
    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let input: SetEventStatusInput =
            serde_json::from_value(coerce_params(params, &self.input_schema()))
                .map_err(|error| McpError::InvalidParameters(error.to_string()))?;
        let space_id = space(ctx)?;
        let mutation = PublicMutation::begin(ctx.storage.clone(), &space_id).await?;
        let observed = writable_event(ctx, &space_id, &input.id).await?;
        let change = change_event_status(
            mutation,
            &observed,
            input.status,
            input.expected_fingerprint.as_deref(),
            &input.reason,
            actor(ctx),
        )
        .await
        .map_err(status_error)?;
        success(change)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetAssertionResolutionInput {
    id: String,
    status: ResolutionStatus,
    #[serde(default)]
    rationale: Option<String>,
    #[serde(default)]
    expected_fingerprint: Option<String>,
}

pub struct SetAssertionResolutionHandler;

#[async_trait]
impl ToolHandler for SetAssertionResolutionHandler {
    fn name(&self) -> &'static str {
        "set_assertion_resolution"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Change only an existing assertion's resolution status, for example to `superseded`.\n\n",
            "The rationale is kept on the assertion and on the audit row.\n\n",
            "Example:\n",
            r#"{ "id": "assertion:550e8400-e29b-41d4-a716-446655440000", "status": "superseded", "rationale": "Replaced by a later confirmation" }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["id", "status"],
            "additionalProperties": false,
            "properties": {
                "id": { "type": "string" },
                "status": {
                    "type": "string",
                    "enum": ["pending", "resolved", "partial", "abstained", "failed", "superseded"]
                },
                "rationale": { "type": "string", "minLength": 1, "maxLength": 1024 },
                "expected_fingerprint": { "type": "string" }
            }
        })
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "The mutation fence spans authorization of the stored row and its commit."
    )]
    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let input: SetAssertionResolutionInput =
            serde_json::from_value(coerce_params(params, &self.input_schema()))
                .map_err(|error| McpError::InvalidParameters(error.to_string()))?;
        let space_id = space(ctx)?;
        let mutation = PublicMutation::begin(ctx.storage.clone(), &space_id).await?;
        let observed = writable_assertion(ctx, &space_id, &input.id).await?;
        let (change, _) = Box::pin(change_assertion_resolution(
            mutation,
            &observed,
            input.status,
            input.expected_fingerprint.as_deref(),
            input.rationale,
            actor(ctx),
        ))
        .await
        .map_err(status_error)?;
        success(change)
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::significant_drop_tightening
    )]

    use super::*;
    use elephant_policy::{Clearance, Principal};
    use elephant_storage::{
        EventRepository, SourceRepository, SpaceConfigRepository, StorageClient,
    };
    use elephant_types::records::base::BaseFields;
    use elephant_types::records::{Source, SourceType};
    use elephant_types::{Link, RecordId};
    use std::collections::HashSet;

    const SPACE: &str = "status-tools";

    fn principal(scopes: &[&str], max_level: i32) -> Principal {
        Principal {
            space_id: SPACE.into(),
            scopes: scopes.iter().map(|scope| (*scope).to_string()).collect(),
            clearances: vec![Clearance {
                policy_id: "default".into(),
                max_level,
                labels: HashSet::new(),
                handling_allow: HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: HashSet::new(),
        }
    }

    async fn stored_event(embedded: bool) -> (StorageClient, Event) {
        let storage = if embedded {
            StorageClient::new_embedded().await.unwrap()
        } else {
            let storage = StorageClient::new_memory().await.unwrap();
            storage
                .query_checked(concat!(
                    include_str!("../../../migrations/sql/031_source_publication.surql"),
                    "\n",
                    include_str!("../../../migrations/sql/046_source_support_index_fence.surql")
                ))
                .await
                .unwrap();
            storage
        };
        let config: elephant_types::records::SpaceConfig = serde_json::from_value(json!({
            "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":SPACE,
            "created_at":chrono::Utc::now(),"updated_at":chrono::Utc::now(),"created_by":"test",
            "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},
            "provenance":{},"subjects":[],"subjects_state":"complete",
            "embedding_provider":"fake","embedding_model":"test","embedding_dims":8
        }))
        .unwrap();
        SpaceConfigRepository::new(storage.clone())
            .create(config)
            .await
            .unwrap();
        let mut source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                SPACE.into(),
                "t".into(),
            ),
            SourceType::Manual,
            "input".into(),
        );
        source.base.security.level = 4;
        let source = SourceRepository::new(storage.clone())
            .create(source)
            .await
            .unwrap();
        let mut event = Event::new(
            BaseFields::new(RecordId::new_v4(TableName::Event), SPACE.into(), "t".into()),
            "Planning meeting",
            Vec::new(),
            vec![Link::new(source.base.id.clone())],
        )
        .unwrap();
        event.status = EventStatus::Approved;
        event.base.security.level = 3;
        let event = EventRepository::new(storage.clone())
            .create(event)
            .await
            .unwrap();
        (storage, event)
    }

    fn data(response: &Value) -> &Value {
        assert_eq!(response["ok"], true, "{response}");
        &response["data"]
    }

    #[tokio::test]
    async fn status_tools_change_only_the_status_for_a_reader_writer() {
        for embedded in [true, false] {
            let (storage, event) = stored_event(embedded).await;
            let writer = ToolContext::new(
                storage.clone(),
                principal(&["read:event", "write:event", "read:source"], 5),
            );
            let id = event.base.id.to_string();
            let read = GetRecordStatusHandler
                .execute(&writer, json!({ "id": id }))
                .await
                .unwrap();
            let fingerprint = data(&read)["fingerprint"].as_str().unwrap().to_owned();
            assert_eq!(data(&read)["status"], "approved", "{embedded}");

            let changed = SetEventStatusHandler
                .execute(
                    &writer,
                    json!({ "id": id, "status": "superseded", "reason": "Replaced",
                            "expected_fingerprint": fingerprint }),
                )
                .await
                .unwrap();
            assert_eq!(data(&changed)["changed"], true, "{embedded}");
            let after = EventRepository::new(storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after.status, EventStatus::Superseded, "{embedded}");
            assert_eq!(after.base.security, event.base.security, "{embedded}");

            let stale = SetEventStatusHandler
                .execute(
                    &writer,
                    json!({ "id": id, "status": "approved", "reason": "Reinstate",
                            "expected_fingerprint": fingerprint }),
                )
                .await;
            assert!(
                matches!(&stale, Err(McpError::Public(error)) if error.error_code == ErrorCode::ConflictGeneration),
                "{embedded}: {stale:?}"
            );
        }
    }

    #[tokio::test]
    async fn status_tools_refuse_callers_who_cannot_read_and_write_the_row() {
        for embedded in [true, false] {
            let (storage, event) = stored_event(embedded).await;
            let id = event.base.id.to_string();
            let contexts = [
                ToolContext::new(storage.clone(), principal(&["read:event"], 5)),
                ToolContext::new(
                    storage.clone(),
                    principal(&["read:event", "write:event"], 1),
                ),
            ];
            for context in contexts {
                for result in [
                    GetRecordStatusHandler
                        .execute(&context, json!({ "id": id }))
                        .await,
                    SetEventStatusHandler
                        .execute(
                            &context,
                            json!({ "id": id, "status": "superseded", "reason": "Replaced" }),
                        )
                        .await,
                ] {
                    assert!(
                        matches!(&result, Err(McpError::Public(error)) if error.error_code == ErrorCode::ForbiddenSpace),
                        "{embedded}: {result:?}"
                    );
                }
            }
            let unchanged = EventRepository::new(storage.clone())
                .get(SPACE, &event.base.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(unchanged, event, "{embedded}");
            let writer = ToolContext::new(
                storage,
                principal(&["read:event", "write:event", "read:source"], 5),
            );
            let invalid = SetEventStatusHandler
                .execute(
                    &writer,
                    json!({ "id": id, "status": "candidate", "reason": "Demote" }),
                )
                .await;
            assert!(
                matches!(&invalid, Err(McpError::Public(error)) if error.error_code == ErrorCode::InvalidRequest),
                "{embedded}: {invalid:?}"
            );
        }
    }

    #[tokio::test]
    async fn status_tools_answer_not_found_for_a_row_the_current_read_refuses() {
        for embedded in [true, false] {
            let (storage, event) = stored_event(embedded).await;
            let id = event.base.id.to_string();
            // Cleared for the event (level 3) but not for its cited source
            // (level 4): the row envelope allows it, the current read does not.
            let partial = ToolContext::new(
                storage.clone(),
                principal(&["read:event", "write:event", "read:source"], 3),
            );
            for result in [
                GetRecordStatusHandler
                    .execute(&partial, json!({ "id": id }))
                    .await,
                SetEventStatusHandler
                    .execute(
                        &partial,
                        json!({ "id": id, "status": "superseded", "reason": "Replaced" }),
                    )
                    .await,
            ] {
                assert!(
                    matches!(&result, Err(McpError::Public(error)) if error.error_code == ErrorCode::NotFound),
                    "{embedded}: {result:?}"
                );
            }
            assert_eq!(
                EventRepository::new(storage)
                    .get(SPACE, &event.base.id)
                    .await
                    .unwrap()
                    .unwrap(),
                event,
                "{embedded}"
            );
        }
    }
}
