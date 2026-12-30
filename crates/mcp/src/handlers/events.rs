#![allow(missing_docs, clippy::too_many_lines, clippy::cognitive_complexity)]
//! Domain event MCP handlers.
//!
//! Implements:
//! - `search_events`
//! - `get_event`
//! - `list_recent_events`
//! - `list_upcoming_events`
//! - `add_timeline_event`

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::str::FromStr;

use elephant_storage::canonical_commit::CanonicalRecord;
use elephant_storage::public_mutation::{inherit_public_envelope, PublicMutation};
use elephant_storage::read_eligibility::ReadView;
use elephant_storage::{
    parse_id, AssertionRepository, EntityRepository, EventRepository, Repository, SearchCriteria,
    SourceRepository, StorageClient, UpcomingAfter, DEFAULT_UPCOMING_LIMIT, UPCOMING_SCAN_LIMIT,
};
use elephant_types::ids::TableName;
use elephant_types::records::assertion::Assertion;
use elephant_types::records::base::BaseFields;
use elephant_types::records::entity::Entity;
use elephant_types::records::source::Source;
use elephant_types::records::{Event, EventStatus, TimePrecision};
use elephant_types::{Link, RecordId};

use crate::coercion::coerce_params;
use crate::error::{McpError, McpResult};
use crate::profile::ToolProfile;
use crate::tools::ToolResponse;

use super::{ToolContext, ToolHandler};

const fn default_limit() -> usize {
    50
}

const fn default_recent_limit() -> usize {
    20
}

const fn default_days() -> u32 {
    7
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchEventsInput {
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub include_deleted: bool,
    #[serde(default)]
    pub include_candidates: bool,
    #[serde(default)]
    pub statuses: Option<Vec<String>>,
    #[serde(default)]
    pub entity_ids: Option<Vec<String>>,
    #[serde(default)]
    pub mode: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchEventsOutput {
    pub items: Vec<Event>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetEventInput {
    pub id: String,
    #[serde(default)]
    pub include_deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListRecentEventsInput {
    #[serde(default = "default_recent_limit")]
    pub limit: usize,
    #[serde(default)]
    pub include_candidates: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListUpcomingEventsInput {
    #[serde(default = "default_days")]
    pub days: u32,
    #[serde(default)]
    pub include_candidates: bool,
    /// Maximum items to return; defaults to and is capped at `DEFAULT_UPCOMING_LIMIT`.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Statuses left out before authorization and paging (for example
    /// superseded and rejected). Empty by default: every status is returned.
    #[serde(default)]
    pub exclude_statuses: Vec<EventStatus>,
    /// A previous page's `next_cursor`: continue strictly after its last row.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListEventsOutput {
    pub items: Vec<Event>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListUpcomingEventsOutput {
    pub items: Vec<Event>,
    /// True when more visible upcoming events existed than were returned.
    #[serde(default)]
    pub truncated: bool,
    /// Pass back as `cursor` for the rest of the window: the last returned
    /// row's `time_start|id`. Set when `truncated` and a row was returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `time_start|id` of the last listed row: a keyset position in the
/// listing's `(time_start, id)` order. It only ever names a row the caller
/// was given.
fn upcoming_cursor(event: &Event) -> Option<String> {
    UpcomingAfter::of(event).map(|after| {
        format!(
            "{}|{}",
            after
                .time_start
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            after.id
        )
    })
}

fn parse_upcoming_cursor(cursor: &str) -> McpResult<UpcomingAfter> {
    let invalid = || McpError::InvalidParameters("invalid list_upcoming_events cursor".into());
    let (start, id) = cursor.split_once('|').ok_or_else(invalid)?;
    let time_start = chrono::DateTime::parse_from_rfc3339(start)
        .map_err(|_| invalid())?
        .with_timezone(&chrono::Utc);
    let id = parse_id(id, TableName::Event).map_err(|_| invalid())?;
    if id.table() != TableName::Event {
        return Err(invalid());
    }
    Ok(UpcomingAfter { time_start, id })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddTimelineEventInput {
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub subject_ids: Vec<String>,
    #[serde(default)]
    pub assertion_refs: Vec<String>,
    #[serde(default)]
    pub source_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_start: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_end: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_precision: Option<String>,
    #[serde(default)]
    pub confidence: Option<f32>,
    #[serde(default)]
    pub time_confidence: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default)]
    pub metadata: Option<serde_json::Value>,
}

fn parse_statuses(statuses: &[String]) -> Result<Vec<EventStatus>, McpError> {
    statuses
        .iter()
        .map(|status| {
            EventStatus::from_str(status).map_err(|e| McpError::InvalidParameters(e.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()
}

fn search_status_filter(input: &SearchEventsInput) -> Result<Option<Vec<EventStatus>>, McpError> {
    if let Some(statuses) = input.statuses.as_ref() {
        return Ok(Some(parse_statuses(statuses)?));
    }

    if input.include_candidates {
        Ok(None)
    } else {
        Ok(Some(vec![
            EventStatus::Approved,
            EventStatus::Superseded,
            EventStatus::Rejected,
        ]))
    }
}

async fn authorized_events(
    ctx: &ToolContext,
    events: Vec<Event>,
    limit: usize,
    view: ReadView,
) -> McpResult<Vec<Event>> {
    Ok(
        crate::current_read::filter_view(ctx, events, "read:event", limit, None, view)
            .await?
            .0,
    )
}

fn tool_error_value(message: impl Into<String>) -> McpResult<Value> {
    let response: ToolResponse<()> = ToolResponse::error(message.into());
    serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
}

fn expected_tool_error(err: McpError) -> McpResult<Value> {
    match err {
        McpError::InvalidParameters(message) | McpError::ExecutionError(message) => {
            tool_error_value(message)
        }
        err => Err(err),
    }
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the assertion repository through ordered evidence authorization and dependency collection."
)]
async fn resolve_assertion_links(
    ctx: &ToolContext,
    ids: &[String],
    mutation: &mut PublicMutation,
    evidence_bases: &mut Vec<BaseFields>,
) -> McpResult<Vec<Link<Assertion>>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }

    if let Err(reason) =
        crate::authz::authorize_preflight_scope(&ctx.authz, &ctx.principal, "read:assertion")
    {
        return Err(McpError::ExecutionError(reason));
    }

    let repo = AssertionRepository::new(ctx.storage.clone());
    let space_id = ctx.principal.space_id.clone();
    let mut links = Vec::with_capacity(ids.len());

    for id in ids {
        let record_id = parse_id(id, TableName::Assertion)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;
        let Some(assertion) = repo
            .get(&space_id, &record_id)
            .await
            .map_err(McpError::StorageError)?
        else {
            return Err(McpError::InvalidParameters(format!(
                "assertion reference not found in caller space: {id}"
            )));
        };
        if let Err(reason) =
            ctx.authz
                .authorize_record_read(&ctx.principal, &assertion, "read:assertion")
        {
            return Err(McpError::ExecutionError(format!("Access denied: {reason}")));
        }
        evidence_bases.push(assertion.base.clone());
        mutation.depend_on(CanonicalRecord::Assertion(Box::new(assertion)));
        links.push(Link::new(record_id));
    }

    Ok(links)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the source repository through ordered evidence authorization and dependency collection."
)]
async fn resolve_source_links(
    ctx: &ToolContext,
    ids: &[String],
    mutation: &mut PublicMutation,
    evidence_bases: &mut Vec<BaseFields>,
) -> McpResult<Vec<Link<Source>>> {
    let repo = SourceRepository::new(ctx.storage.clone());
    let space_id = ctx.principal.space_id.clone();
    let mut links = Vec::with_capacity(ids.len());

    for id in ids {
        let record_id = parse_id(id, TableName::Source)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;
        let Some(source) = repo
            .get(&space_id, &record_id)
            .await
            .map_err(McpError::StorageError)?
        else {
            return Err(McpError::InvalidParameters(format!(
                "source reference not found in caller space: {id}"
            )));
        };
        if let Err(reason) = ctx
            .authz
            .authorize_record_read(&ctx.principal, &source, "read:source")
        {
            return Err(McpError::ExecutionError(format!("Access denied: {reason}")));
        }
        evidence_bases.push(source.base.clone());
        mutation.depend_on(CanonicalRecord::Source(Box::new(source)));
        links.push(Link::new(record_id));
    }

    Ok(links)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the entity repository through ordered subject authorization and dependency collection."
)]
async fn resolve_subject_links(
    ctx: &ToolContext,
    ids: &[String],
    mutation: &mut PublicMutation,
    evidence_bases: &mut Vec<BaseFields>,
) -> McpResult<Vec<Link<Entity>>> {
    let repo = EntityRepository::new(ctx.storage.clone());
    let space_id = ctx.principal.space_id.clone();
    let mut links = Vec::with_capacity(ids.len());

    for id in ids {
        let record_id = parse_id(id, TableName::Entity)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;
        let Some(entity) = repo
            .get(&space_id, &record_id)
            .await
            .map_err(McpError::StorageError)?
        else {
            return Err(McpError::InvalidParameters(format!(
                "subject entity not found in caller space: {id}"
            )));
        };
        if let Err(reason) = ctx
            .authz
            .authorize_record_read(&ctx.principal, &entity, "read:entity")
        {
            return Err(McpError::ExecutionError(format!("Access denied: {reason}")));
        }
        evidence_bases.push(entity.base.clone());
        mutation.depend_on(CanonicalRecord::Entity(Box::new(entity)));
        links.push(Link::new(record_id));
    }

    Ok(links)
}

fn parse_time_precision(input: Option<&str>) -> McpResult<TimePrecision> {
    input.map_or(Ok(TimePrecision::Unknown), |value| {
        TimePrecision::from_str(value).map_err(|e| McpError::InvalidParameters(e.to_string()))
    })
}

fn parse_event_status(input: Option<&str>) -> McpResult<EventStatus> {
    input.map_or(Ok(EventStatus::Approved), |value| {
        EventStatus::from_str(value).map_err(|e| McpError::InvalidParameters(e.to_string()))
    })
}

pub struct AddTimelineEventHandler {}

impl AddTimelineEventHandler {
    #[must_use]
    pub fn new(_storage: StorageClient) -> Self {
        Self {}
    }
}

#[async_trait]
impl ToolHandler for AddTimelineEventHandler {
    fn name(&self) -> &'static str {
        "add_timeline_event"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Create a domain timeline event backed by explicit evidence references.\n\n",
            "At least one `assertion_refs` or `source_refs` item is required.\n\n",
            "Example:\n",
            r#"{ "title": "Quarterly planning", "source_refs": ["source:550e8400-e29b-41d4-a716-446655440000"] }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["title"],
            "properties": {
                "title": { "type": "string" },
                "summary": { "type": "string" },
                "subject_ids": {
                    "type": "array",
                    "items": { "type": "string" },
                    "default": []
                },
                "assertion_refs": {
                    "type": "array",
                    "items": { "type": "string" },
                    "default": []
                },
                "source_refs": {
                    "type": "array",
                    "items": { "type": "string" },
                    "default": []
                },
                "time_start": { "type": "string", "format": "date-time" },
                "time_end": { "type": "string", "format": "date-time" },
                "time_precision": {
                    "type": "string",
                    "enum": ["exact", "minute", "hour", "day", "month", "year", "unknown"]
                },
                "confidence": { "type": "number", "minimum": 0.0, "maximum": 1.0 },
                "time_confidence": { "type": "number", "minimum": 0.0, "maximum": 1.0 },
                "status": {
                    "type": "string",
                    "enum": ["candidate", "approved", "superseded", "rejected"]
                },
                "metadata": {
                    "type": "object",
                    "required": [],
                    "additionalProperties": true
                }
            }
        })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the event mutation plan through evidence authorization, commit and response construction."
    )]
    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: AddTimelineEventInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            return tool_error_value("Access denied: missing space_id");
        }

        if input.assertion_refs.is_empty() && input.source_refs.is_empty() {
            return tool_error_value(
                "At least one assertion_refs or source_refs evidence reference is required",
            );
        }

        let mut mutation = PublicMutation::begin(ctx.storage.clone(), &space_id).await?;
        let mut evidence_bases = Vec::new();
        let assertion_refs = match resolve_assertion_links(
            ctx,
            &input.assertion_refs,
            &mut mutation,
            &mut evidence_bases,
        )
        .await
        {
            Ok(value) => value,
            Err(err) => return expected_tool_error(err),
        };
        let source_refs =
            match resolve_source_links(ctx, &input.source_refs, &mut mutation, &mut evidence_bases)
                .await
            {
                Ok(value) => value,
                Err(err) => return expected_tool_error(err),
            };
        let subject_ids = match resolve_subject_links(
            ctx,
            &input.subject_ids,
            &mut mutation,
            &mut evidence_bases,
        )
        .await
        {
            Ok(value) => value,
            Err(err) => return expected_tool_error(err),
        };
        let time_precision = parse_time_precision(input.time_precision.as_deref())?;
        let status = parse_event_status(input.status.as_deref())?;

        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Event),
            space_id,
            "mcp_tool".to_string(),
        );
        base.subjects_state = elephant_types::records::base::SubjectsState::Complete;
        if let Some(first) = evidence_bases.first() {
            base.security = first.security.clone();
        }
        for evidence in &evidence_bases {
            inherit_public_envelope(&mut base, evidence)?;
        }
        for subject in subject_ids {
            if !base.subjects.contains(&subject) {
                base.subjects.push(subject);
            }
        }
        for source in &source_refs {
            if !base.provenance.sources.contains(source.id()) {
                base.provenance.sources.push(source.id().clone());
            }
        }

        let mut event = Event::new(base, input.title, assertion_refs, source_refs)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;
        event.summary = input.summary;
        event.status = status;
        event.time_start = input.time_start;
        event.time_end = input.time_end;
        event.time_precision = time_precision;
        if let Some(confidence) = input.confidence {
            event.confidence = confidence;
        }
        if let Some(time_confidence) = input.time_confidence {
            event.time_confidence = time_confidence;
        }
        if let Some(metadata) = input.metadata {
            event.metadata = metadata;
        }
        event
            .validate()
            .map_err(|error| McpError::InvalidParameters(error.to_string()))?;

        if let Err(reason) = ctx
            .authz
            .authorize_record_write(&ctx.principal, &event, "write:event")
        {
            return tool_error_value(format!("Access denied: {reason}"));
        }

        if let Err(reason) = ctx
            .authz
            .authorize_record_read(&ctx.principal, &event, "read:event")
        {
            return tool_error_value(format!("Access denied: {reason}"));
        }
        let actor = ctx
            .verified_caller()
            .map_or("trusted:mcp", |caller| caller.claims().sub.as_str());
        let created = mutation
            .create(event, actor)
            .await
            .map_err(McpError::StorageError)?;
        let response = ToolResponse::success(created);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

pub struct SearchEventsHandler {
    repo: EventRepository,
}

impl SearchEventsHandler {
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: EventRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for SearchEventsHandler {
    fn name(&self) -> &'static str {
        "search_events"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Search domain timeline events in the caller's space.\n\n",
            "Example:\n",
            r#"{ "query": "launch", "limit": 10, "include_candidates": false }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": [],
            "properties": {
                "query": { "type": "string" },
                "limit": { "type": "integer", "default": 50, "maximum": 100 },
                "cursor": { "type": "string" },
                "include_deleted": { "type": "boolean", "default": false },
                "include_candidates": { "type": "boolean", "default": false },
                "statuses": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": ["candidate", "approved", "superseded", "rejected"]
                    }
                },
                "entity_ids": {
                    "type": "array",
                    "items": { "type": "string" }
                },
                "mode": {
                    "type": "string",
                    "enum": ["any", "all"]
                }
            }
        })
    }

    fn profile(&self) -> ToolProfile {
        ToolProfile::Agent
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: SearchEventsInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let cursor = if let Some(cursor) = input.cursor.as_ref() {
            Some(
                parse_id(cursor, TableName::Event)
                    .map_err(|e| McpError::InvalidParameters(e.to_string()))?,
            )
        } else {
            None
        };

        let wanted = input.limit.saturating_add(1);
        let mut criteria = SearchCriteria::new()
            .with_space_id(space_id)
            .with_limit(wanted.clamp(50, 200));
        let statuses = search_status_filter(&input)?;

        if let Some(query) = input.query {
            criteria = criteria.with_query(query);
        }
        if input.include_deleted {
            criteria = criteria.include_deleted();
        }
        if let Some(cursor) = cursor {
            criteria = criteria.with_cursor(cursor.to_string());
        }
        if let Some(entity_ids) = input.entity_ids {
            criteria = criteria.with_entities(entity_ids);
        }
        if let Some(mode) = input.mode {
            criteria = criteria.with_mode(mode);
        }

        // Look ahead by one visible event, across as many storage pages as
        // needed when a reviewed listing or denied dependency fills a page.
        let mut authorized = Vec::new();
        while input.limit > 0 && authorized.len() < wanted {
            let search = self
                .repo
                .search_filtered(&criteria, statuses.as_deref())
                .await
                .map_err(|e| McpError::ExecutionError(e.to_string()))?;
            let remaining = wanted - authorized.len();
            authorized.extend(
                authorized_events(ctx, search.results, remaining, ReadView::Current).await?,
            );
            if !search.has_more || search.cursor.is_none() || search.cursor == criteria.cursor {
                break;
            }
            criteria.cursor = search.cursor;
        }
        let total = authorized.len();
        let has_more = total > input.limit;
        if has_more {
            authorized.truncate(input.limit);
        }
        let next_cursor = if has_more {
            authorized.last().map(|event| event.base.id.to_string())
        } else {
            None
        };

        let output = SearchEventsOutput {
            total,
            items: authorized,
            next_cursor,
            has_more,
        };
        let response = ToolResponse::success(output);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

pub struct GetEventHandler {
    repo: EventRepository,
}

impl GetEventHandler {
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: EventRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for GetEventHandler {
    fn name(&self) -> &'static str {
        "get_event"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Get a single domain event by id.\n\n",
            "Example:\n",
            r#"{ "id": "event:550e8400-e29b-41d4-a716-446655440000" }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["id"],
            "properties": {
                "id": { "type": "string" },
                "include_deleted": { "type": "boolean", "default": false }
            }
        })
    }

    fn profile(&self) -> ToolProfile {
        ToolProfile::Agent
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: GetEventInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let id = parse_id(&input.id, TableName::Event)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;
        let event = if input.include_deleted {
            self.repo
                .get_with_deleted(&space_id, &id)
                .await
                .map_err(|e| McpError::ExecutionError(e.to_string()))?
        } else {
            self.repo
                .get(&space_id, &id)
                .await
                .map_err(|e| McpError::ExecutionError(e.to_string()))?
        };

        let Some(event) = event else {
            let response: ToolResponse<()> =
                ToolResponse::error(format!("event not found: {}", input.id));
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        };

        if let Err(reason) = ctx
            .authz
            .authorize_record_read(&ctx.principal, &event, "read:event")
        {
            let response: ToolResponse<()> =
                ToolResponse::error(format!("Access denied: {reason}"));
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let history = self
            .repo
            .begin_historical_read(&event)
            .await
            .map_err(|error| McpError::ExecutionError(error.to_string()))?;
        let event = crate::current_read::require(ctx, event, "read:event").await?;
        let historical_participants = self
            .repo
            .historical_participants(history)
            .await
            .map_err(|error| McpError::ExecutionError(error.to_string()))?;
        let response = ToolResponse::success(elephant_storage::event_subjects::EventDetail {
            event,
            historical_participants,
        });
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

pub struct ListRecentEventsHandler {
    repo: EventRepository,
}

impl ListRecentEventsHandler {
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: EventRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for ListRecentEventsHandler {
    fn name(&self) -> &'static str {
        "list_recent_events"
    }

    fn description(&self) -> &'static str {
        concat!(
            "List recent domain events for the caller's space.\n\n",
            "Example:\n",
            r#"{ "limit": 20, "include_candidates": false }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": [],
            "properties": {
                "limit": { "type": "integer", "default": 20, "maximum": 200 },
                "include_candidates": { "type": "boolean", "default": false }
            }
        })
    }

    fn profile(&self) -> ToolProfile {
        ToolProfile::Agent
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: ListRecentEventsInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let mut events = self
            .repo
            .get_recent(&space_id, input.limit)
            .await
            .map_err(|e| McpError::ExecutionError(e.to_string()))?;
        if !input.include_candidates {
            events.retain(|event| event.status != EventStatus::Candidate);
        }
        let output = ListEventsOutput {
            items: authorized_events(ctx, events, input.limit, ReadView::Current).await?,
        };
        let response = ToolResponse::success(output);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

pub struct ListUpcomingEventsHandler {
    repo: EventRepository,
}

impl ListUpcomingEventsHandler {
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: EventRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for ListUpcomingEventsHandler {
    fn name(&self) -> &'static str {
        "list_upcoming_events"
    }

    fn description(&self) -> &'static str {
        concat!(
            "List upcoming domain events within a time window.\n\n",
            "Includes events still in progress and day-precision events dated today ",
            "(UTC-conservative: up to 24h back; filter the exact local day client-side). ",
            "Returns at most `limit` items (default and max 50); `truncated` is true when ",
            "more visible events existed, and then `next_cursor` continues the window when passed ",
            "back as `cursor`. `exclude_statuses` (e.g. [\"superseded\", \"rejected\"]) ",
            "leaves those statuses out before paging.\n\n",
            "Example:\n",
            r#"{ "days": 14, "include_candidates": false }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": [],
            "properties": {
                "days": { "type": "integer", "default": 7, "minimum": 1, "maximum": 365 },
                "include_candidates": { "type": "boolean", "default": false },
                "limit": {
                    "type": "integer",
                    "default": DEFAULT_UPCOMING_LIMIT,
                    "minimum": 1,
                    "maximum": DEFAULT_UPCOMING_LIMIT
                },
                "exclude_statuses": {
                    "type": "array",
                    "items": { "type": "string", "enum": ["candidate", "approved", "superseded", "rejected"] },
                    "default": []
                },
                "cursor": { "type": "string" }
            }
        })
    }

    fn profile(&self) -> ToolProfile {
        ToolProfile::Agent
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: ListUpcomingEventsInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let limit = input
            .limit
            .unwrap_or(DEFAULT_UPCOMING_LIMIT)
            .clamp(1, DEFAULT_UPCOMING_LIMIT);
        let after = input
            .cursor
            .as_deref()
            .map(parse_upcoming_cursor)
            .transpose()?;
        // Excluded statuses are dropped in the query, so they are neither
        // projected nor counted against the scan or the page.
        let page = self
            .repo
            .get_upcoming_page_at(
                &space_id,
                input.days,
                chrono::Utc::now(),
                UPCOMING_SCAN_LIMIT,
                &input.exclude_statuses,
                after.as_ref(),
            )
            .await
            .map_err(|e| McpError::ExecutionError(e.to_string()))?;
        // Hitting the scan ceiling means more rows may exist beyond what was read.
        let scan_exhausted = page.scan_exhausted;
        let mut events = page.events;
        if !input.include_candidates {
            events.retain(|event| event.status != EventStatus::Candidate);
        }
        // Page only after candidate and authorization filtering, so callers never get a
        // short page while more visible rows exist. Rows come in time order and the
        // answer is the first `limit` visible ones, so projection stops at `limit + 1`
        // visible rows (enough to know whether more exist) instead of projecting the
        // whole window.
        let mut items = authorized_events(ctx, events, limit + 1, ReadView::Upcoming).await?;
        let truncated = scan_exhausted || items.len() > limit;
        items.truncate(limit);
        // The cursor names the last row returned, never a hidden one; when no
        // row is visible in a whole scan there is nothing to resume after.
        let next_cursor = if truncated {
            items.last().and_then(upcoming_cursor)
        } else {
            None
        };
        let output = ListUpcomingEventsOutput {
            items,
            truncated,
            next_cursor,
        };
        let response = ToolResponse::success(output);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::too_many_lines
    )]

    use super::*;
    use elephant_policy::{Clearance, Principal};
    use elephant_types::records::assertion::{
        Assertion, AssertionRetryState, EvidenceSpan, ResolutionStatus,
    };
    use elephant_types::records::base::Security;
    use elephant_types::records::source::{Source, SourceType};
    use std::collections::HashSet;

    fn make_test_principal(space_id: &str, scopes: &[&str]) -> Principal {
        Principal {
            space_id: space_id.to_string(),
            scopes: scopes.iter().map(|scope| (*scope).to_string()).collect(),
            clearances: vec![Clearance {
                policy_id: "default".to_string(),
                max_level: 10,
                labels: HashSet::new(),
                handling_allow: HashSet::new(),
            }],
            subject_allowlist: None,
            purpose: HashSet::new(),
        }
    }

    async fn canonical_test_space(storage: &StorageClient) {
        let config: elephant_types::records::SpaceConfig = serde_json::from_value(json!({
            "id":RecordId::new_v4(TableName::SpaceConfig),"space_id":"default","created_at":chrono::Utc::now(),"updated_at":chrono::Utc::now(),"created_by":"test",
            "security":{"policy_id":"default","level":0,"labels":[],"handling":[]},"provenance":{},"subjects":[],"subjects_state":"complete","embedding_provider":"fake","embedding_model":"test","embedding_dims":8
        })).expect("space fixture");
        elephant_storage::SpaceConfigRepository::new(storage.clone())
            .create(config)
            .await
            .expect("space");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_requires_evidence_refs() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let ctx = ToolContext::new(
            storage.clone(),
            make_test_principal("default", &["write:event"]),
        );
        let handler = AddTimelineEventHandler::new(storage);

        let response = handler
            .execute(&ctx, json!({ "title": "Bare event" }))
            .await
            .expect("response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        assert!(decoded.error.unwrap_or_default().contains("evidence"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_creates_event_from_source_ref() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let source_repo = SourceRepository::new(storage.clone());
        let source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "default".to_string(),
                "tester".to_string(),
            ),
            SourceType::Manual,
            "sha256:test".to_string(),
        );
        let source = source_repo.create(source).await.expect("create source");

        let ctx = ToolContext::new(
            storage.clone(),
            make_test_principal("default", &["write:event", "read:event", "read:source"]),
        );
        let handler = AddTimelineEventHandler::new(storage.clone());

        let response = handler
            .execute(
                &ctx,
                json!({
                    "title": "Quarterly planning",
                    "source_refs": [source.base.id.to_string()],
                    "status": "approved"
                }),
            )
            .await
            .expect("response");
        let decoded: ToolResponse<Event> = serde_json::from_value(response).expect("decode");
        assert!(decoded.ok);
        let event = decoded.data.expect("event");
        assert_eq!(event.title, "Quarterly planning");
        assert_eq!(event.status, EventStatus::Approved);
        assert_eq!(event.source_refs.len(), 1);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn timeline_event_keeps_inherited_source_lineage_and_validates_final_fields() {
        for embedded in [true, false] {
            let storage = if embedded {
                StorageClient::new_embedded().await
            } else {
                StorageClient::new_memory().await
            }
            .expect("storage");
            if !embedded {
                storage
                    .query_checked(concat!(
                        include_str!("../../../migrations/sql/031_source_publication.surql"),
                        "\n",
                        include_str!(
                            "../../../migrations/sql/046_source_support_index_fence.surql"
                        )
                    ))
                    .await
                    .expect("canonical schema");
            }
            canonical_test_space(&storage).await;
            let repo = SourceRepository::new(storage.clone());
            let ancestor = Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    "default".into(),
                    "tester".into(),
                ),
                SourceType::Manual,
                "ancestor-evidence".into(),
            );
            let ancestor = repo.create(ancestor).await.expect("ancestor");
            let mut source = Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    "default".into(),
                    "tester".into(),
                ),
                SourceType::Manual,
                "direct-evidence".into(),
            );
            source.base.provenance.sources = vec![ancestor.base.id.clone()];
            let source = repo.create(source).await.expect("source");
            let ctx = ToolContext::new(
                storage.clone(),
                make_test_principal("default", &["read:event", "write:event", "read:source"]),
            );
            let handler = AddTimelineEventHandler::new(storage.clone());
            let response = handler
                .execute(
                    &ctx,
                    json!({
                        "title":"Derived event",
                        "source_refs":[source.base.id.to_string()],
                        "confidence":0.75,"time_confidence":0.5,
                        "time_start":"2026-01-01T10:00:00Z",
                        "time_end":"2026-01-01T11:00:00Z"
                    }),
                )
                .await
                .expect("event");
            let response: ToolResponse<Event> = serde_json::from_value(response).expect("decode");
            assert!(response.ok);
            let event = response.data.expect("record");
            assert_eq!(event.base.provenance.sources.len(), 2);
            assert!(event.base.provenance.sources.contains(&ancestor.base.id));
            assert!(event.base.provenance.sources.contains(&source.base.id));
            assert_eq!(event.source_refs, vec![Link::new(source.base.id.clone())]);
            assert_eq!(event.confidence.to_bits(), 0.75_f32.to_bits());
            assert_eq!(event.time_confidence.to_bits(), 0.5_f32.to_bits());
            for invalid in [
                json!({"confidence":1.5}),
                json!({"time_confidence":-0.1}),
                json!({"time_start":"2026-01-01T11:00:00Z","time_end":"2026-01-01T10:00:00Z"}),
            ] {
                let mut params = json!({
                    "title":"Invalid event",
                    "source_refs":[source.base.id.to_string()]
                });
                params
                    .as_object_mut()
                    .expect("params")
                    .extend(invalid.as_object().expect("fields").clone());
                assert!(matches!(
                    handler.execute(&ctx, params).await,
                    Err(McpError::InvalidParameters(_))
                ));
            }
            assert_eq!(
                Repository::list(&EventRepository::new(storage.clone()), "default", 100, None)
                    .await
                    .expect("events")
                    .len(),
                1
            );
            assert_eq!(
                elephant_storage::AuditLogRepository::new(storage.clone())
                    .list("default", 100, None)
                    .await
                    .expect("audits")
                    .len(),
                1
            );
            assert_eq!(
                elephant_storage::SystemEventRepository::new(storage)
                    .get_after_seq("default", 0, 100)
                    .await
                    .expect("outbox")
                    .len(),
                1
            );
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_rejects_missing_source_ref() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let ctx = ToolContext::new(
            storage.clone(),
            make_test_principal("default", &["write:event", "read:event", "read:source"]),
        );
        let handler = AddTimelineEventHandler::new(storage);

        let response = handler
            .execute(
                &ctx,
                json!({
                    "title": "Missing evidence",
                    "source_refs": ["source:550e8400-e29b-41d4-a716-446655440000"]
                }),
            )
            .await
            .expect("response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        assert!(decoded.error.unwrap_or_default().contains("not found"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_rejects_missing_subject_entity() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let source_repo = SourceRepository::new(storage.clone());
        let source = Source::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Source),
                "default".to_string(),
                "tester".to_string(),
            ),
            SourceType::Manual,
            "sha256:test".to_string(),
        );
        let source = source_repo.create(source).await.expect("create source");

        let ctx = ToolContext::new(
            storage.clone(),
            make_test_principal("default", &["write:event", "read:source", "read:entity"]),
        );
        let handler = AddTimelineEventHandler::new(storage);

        let response = handler
            .execute(
                &ctx,
                json!({
                    "title": "Quarterly planning",
                    "source_refs": [source.base.id.to_string()],
                    "subject_ids": ["entity:550e8400-e29b-41d4-a716-446655440000"]
                }),
            )
            .await
            .expect("response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        let error = decoded.error.unwrap_or_default();
        assert!(
            error.contains("subject") || error.contains("entity") || error.contains("not found"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_creates_event_from_assertion_ref() {
        use sha2::Digest;
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let repo = AssertionRepository::new(storage.clone());
        let doc = elephant_types::records::Doc {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Doc),
                "default".into(),
                "tester".into(),
            ),
            title: "Meeting note".into(),
            text: "Alice met Bob".into(),
            source: None,
            sidecar_text: None,
            media_attachments: vec![],
            rendition_key: "timeline-fixture".into(),
            metadata: json!({}),
        };
        let doc = elephant_storage::DocRepository::new(storage.clone())
            .create(doc)
            .await
            .expect("document");
        let revision = elephant_types::records::DocRevision {
            base: BaseFields::new(
                RecordId::new_v4(TableName::DocRevision),
                "default".into(),
                "tester".into(),
            ),
            doc: Link::new(doc.base.id.clone()),
            text: doc.text.clone(),
            text_hash: format!("sha256:{:x}", sha2::Sha256::digest(doc.text.as_bytes())),
            renderer: elephant_types::records::doc_revision::RendererMetadata {
                name: "fixture".into(),
                version: "1".into(),
                config_hash: None,
            },
            manifest: None,
            supersedes: None,
            status: elephant_types::records::RevisionStatus::Active,
            rendered_at: chrono::Utc::now(),
        };
        let revision = elephant_storage::DocRevisionRepository::new(storage.clone())
            .create(revision)
            .await
            .expect("immutable evidence");
        let assertion = Assertion {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Assertion),
                "default".to_string(),
                "tester".to_string(),
            ),
            subject_text: "Alice".to_string(),
            predicate_raw: "met".to_string(),
            predicate_id: None,
            object_text: Some("Bob".to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(revision.base.id.clone()),
                node: None,
                start: 0,
                end: 13,
                quote_hash: revision.text_hash.clone(),
            },
            source_event_time: None,
            observed_at: chrono::Utc::now(),
            asserted_at: chrono::Utc::now(),
            assertion_key: "assertion:alice-met-bob".to_string(),
            resolution_status: ResolutionStatus::Pending,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            temporal_scope: None,
            currentness: None,
            lifecycle_tier: "active".to_string(),
        };
        let assertion = repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage.clone(),
            make_test_principal("default", &["write:event", "read:event", "read:assertion"]),
        );
        let handler = AddTimelineEventHandler::new(storage);

        let response = handler
            .execute(
                &ctx,
                json!({
                    "title": "Alice met Bob",
                    "assertion_refs": [assertion.base.id.to_string()],
                    "time_precision": "unknown"
                }),
            )
            .await
            .expect("response");
        let decoded: ToolResponse<Event> = serde_json::from_value(response).expect("decode");
        assert!(decoded.ok);
        let event = decoded.data.expect("event");
        assert_eq!(event.assertion_refs.len(), 1);
        assert_eq!(event.time_precision, TimePrecision::Unknown);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture owners through all authorization, result and state assertions in this control."
    )]
    async fn test_add_timeline_event_rejects_assertion_ref_without_record_clearance() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        canonical_test_space(&storage).await;
        let repo = AssertionRepository::new(storage.clone());
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Assertion),
            "default".to_string(),
            "tester".to_string(),
        );
        base.security = Security {
            policy_id: "default".to_string(),
            level: 5,
            labels: Vec::new(),
            handling: Vec::new(),
        };
        let assertion = Assertion {
            base,
            subject_text: "Alice".to_string(),
            predicate_raw: "met".to_string(),
            predicate_id: None,
            object_text: Some("Bob".to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 10,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: chrono::Utc::now(),
            asserted_at: chrono::Utc::now(),
            assertion_key: "assertion:alice-met-bob-secure".to_string(),
            resolution_status: ResolutionStatus::Pending,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            temporal_scope: None,
            currentness: None,
            lifecycle_tier: "active".to_string(),
        };
        let assertion = repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage.clone(),
            Principal {
                space_id: "default".to_string(),
                scopes: ["write:event", "read:assertion"]
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
                clearances: vec![Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: HashSet::new(),
                    handling_allow: HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: HashSet::new(),
            },
        );
        let handler = AddTimelineEventHandler::new(storage);

        let response = handler
            .execute(
                &ctx,
                json!({
                    "title": "Alice met Bob",
                    "assertion_refs": [assertion.base.id.to_string()],
                }),
            )
            .await
            .expect("response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        assert!(decoded.error.unwrap_or_default().contains("Access denied"));
    }

    /// Seeds `visible` events readable at clearance level 1 and `hidden` events at level 5,
    /// all starting in the next few hours. Hidden rows come first in time order so a
    /// cap-before-filter would starve the visible page.
    async fn seed_upcoming(storage: &StorageClient, visible: usize, hidden: usize) {
        seed_upcoming_with(storage, visible + hidden, |index| index < hidden).await;
    }

    /// Seeds `count` events starting one minute apart; `is_hidden(index)` events
    /// are at clearance level 5, the rest are readable at level 1.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn seed_upcoming_with(
        storage: &StorageClient,
        count: usize,
        is_hidden: impl Fn(usize) -> bool,
    ) {
        let repo = EventRepository::new(storage.clone());
        let source = SourceRepository::new(storage.clone())
            .create(Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    "default".to_string(),
                    "tester".to_string(),
                ),
                SourceType::Manual,
                "upcoming-events-fixture".to_string(),
            ))
            .await
            .expect("create supporting source");
        let now = chrono::Utc::now();
        for index in 0..count {
            let is_hidden = is_hidden(index);
            let mut base = BaseFields::new(
                RecordId::new_v4(TableName::Event),
                "default".to_string(),
                "tester".to_string(),
            );
            base.security = Security {
                policy_id: "default".to_string(),
                level: if is_hidden { 5 } else { 0 },
                labels: Vec::new(),
                handling: Vec::new(),
            };
            let mut event = Event::new(
                base,
                format!("Event {index}"),
                Vec::new(),
                vec![Link::new(source.base.id.clone())],
            )
            .expect("event");
            event.status = EventStatus::Approved;
            let offset = i64::try_from(index).expect("index") + 1;
            event.time_start = Some(now + chrono::Duration::minutes(offset));
            event.time_precision = TimePrecision::Minute;
            repo.create(event).await.expect("create event");
        }
    }

    fn upcoming_ctx(storage: &StorageClient) -> ToolContext {
        ToolContext::new(
            storage.clone(),
            Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:event".to_string()).collect(),
                clearances: vec![Clearance {
                    policy_id: "default".to_string(),
                    max_level: 1,
                    labels: HashSet::new(),
                    handling_allow: HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: HashSet::new(),
            },
        )
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn list_upcoming(storage: &StorageClient, params: Value) -> ListUpcomingEventsOutput {
        let handler = ListUpcomingEventsHandler::new(storage.clone());
        let response = handler
            .execute(&upcoming_ctx(storage), params)
            .await
            .expect("response");
        let decoded: ToolResponse<ListUpcomingEventsOutput> =
            serde_json::from_value(response).expect("decode");
        assert!(decoded.ok, "error: {:?}", decoded.error);
        decoded.data.expect("data")
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn test_list_upcoming_caps_after_authorization() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        seed_upcoming(&storage, 40, 20).await;

        let output = list_upcoming(&storage, json!({})).await;
        assert_eq!(output.items.len(), 40);
        assert!(!output.truncated);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn test_list_upcoming_reports_truncation() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        seed_upcoming(&storage, 55, 5).await;

        let output = list_upcoming(&storage, json!({})).await;
        assert_eq!(output.items.len(), DEFAULT_UPCOMING_LIMIT);
        assert!(output.truncated);
        // Ordered by start time: the earliest visible event comes first.
        assert_eq!(output.items[0].title, "Event 5");

        let output = list_upcoming(&storage, json!({ "limit": 10 })).await;
        assert_eq!(output.items.len(), 10);
        assert!(output.truncated);

        // A limit above the maximum is clamped to the default page size.
        let output = list_upcoming(&storage, json!({ "limit": 500 })).await;
        assert_eq!(output.items.len(), DEFAULT_UPCOMING_LIMIT);
        assert!(output.truncated);
    }

    /// Projection stops at `limit + 1` visible events, and the answer is
    /// exactly the former project-every-event-then-truncate answer: the same
    /// items in the same order and the same `truncated`, with hidden events at
    /// the front, in the middle and at the end of the window.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn upcoming_early_stop_equals_project_all_then_truncate() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        let count = 70;
        let hidden = |index: usize| index < 4 || index % 3 == 1 || index >= 66;
        seed_upcoming_with(&storage, count, hidden).await;
        let ctx = upcoming_ctx(&storage);
        for limit in [1_usize, 2, 3, 5, 10, 21, 30, 50] {
            // The former path: project every scanned event, then truncate.
            let events = EventRepository::new(storage.clone())
                .get_upcoming_at("default", 30, chrono::Utc::now(), UPCOMING_SCAN_LIMIT)
                .await
                .expect("scan");
            let scan_exhausted = events.len() >= UPCOMING_SCAN_LIMIT;
            let mut expected = crate::current_read::filter(&ctx, events, "read:event")
                .await
                .expect("filter");
            let expected_truncated = scan_exhausted || expected.len() > limit;
            expected.truncate(limit);

            let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
            let before = projected();
            let output = list_upcoming(&storage, json!({ "limit": limit })).await;
            let used = projected() - before;

            let titles = |events: &[Event]| -> Vec<String> {
                events.iter().map(|event| event.title.clone()).collect()
            };
            assert_eq!(titles(&output.items), titles(&expected), "limit {limit}");
            assert_eq!(output.truncated, expected_truncated, "limit {limit}");
            // Exactly the events up to and including the (limit + 1)th visible one.
            let mut visible = 0;
            let mut through = count;
            for index in 0..count {
                if !hidden(index) {
                    visible += 1;
                    if visible == limit + 1 {
                        through = index + 1;
                        break;
                    }
                }
            }
            assert_eq!(used, through, "limit {limit}: projected {used} of {count}");
        }
    }

    /// `exclude_statuses` returns exactly the unexcluded answer with those
    /// statuses removed, then paged (items, order, truncation), for a narrow
    /// and a wide clearance, and projects fewer events to get there.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn excluded_statuses_equal_the_filtered_unexcluded_answer_with_fewer_projections() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        let count = 48;
        seed_upcoming_with(&storage, count, |index| index % 5 == 2).await;
        // Mark a spread of rows superseded or rejected, hidden ones included.
        let repo = EventRepository::new(storage.clone());
        for mut event in repo
            .get_upcoming_at("default", 30, chrono::Utc::now(), UPCOMING_SCAN_LIMIT)
            .await
            .expect("scan")
        {
            let index: usize = event.title["Event ".len()..].parse().expect("index");
            event.status = match index % 7 {
                1 | 4 => EventStatus::Superseded,
                5 => EventStatus::Rejected,
                _ => continue,
            };
            let id = event.base.id.clone();
            repo.update("default", &id, event).await.expect("status");
        }
        let dead = ["superseded", "rejected"];
        let dead_in_scan = repo
            .get_upcoming_at("default", 30, chrono::Utc::now(), UPCOMING_SCAN_LIMIT)
            .await
            .expect("scan")
            .iter()
            .filter(|event| dead.contains(&event.status.to_string().as_str()))
            .count();
        assert!(dead_in_scan > 0);
        let narrow = upcoming_ctx(&storage);
        let mut wide = upcoming_ctx(&storage);
        wide.principal.clearances[0].max_level = 5;
        let handler = ListUpcomingEventsHandler::new(storage.clone());
        let call = |ctx: ToolContext, params: Value| {
            let handler = &handler;
            async move {
                let response = handler.execute(&ctx, params).await.expect("response");
                let decoded: ToolResponse<ListUpcomingEventsOutput> =
                    serde_json::from_value(response).expect("decode");
                decoded.data.expect("data")
            }
        };
        let titles = |events: &[Event]| -> Vec<String> {
            events.iter().map(|event| event.title.clone()).collect()
        };
        let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
        for (class, ctx) in [("narrow", &narrow), ("wide", &wide)] {
            let all = call(
                ctx.clone(),
                json!({ "days": 30, "include_candidates": true }),
            )
            .await;
            assert!(!all.truncated, "{class}: the whole window fits one page");
            let live: Vec<Event> = all
                .items
                .iter()
                .filter(|event| !dead.contains(&event.status.to_string().as_str()))
                .cloned()
                .collect();
            assert!(
                live.len() < all.items.len(),
                "{class}: the fixture has dead rows"
            );
            for limit in [1_usize, 3, 10, 20, 50] {
                let before = projected();
                let excluded = call(
                    ctx.clone(),
                    json!({ "days": 30, "include_candidates": true, "limit": limit, "exclude_statuses": dead }),
                )
                .await;
                let used_excluded = projected() - before;
                let before = projected();
                let unexcluded = call(
                    ctx.clone(),
                    json!({ "days": 30, "include_candidates": true, "limit": limit }),
                )
                .await;
                let used_unexcluded = projected() - before;
                let mut expected = live.clone();
                let expected_truncated = expected.len() > limit;
                expected.truncate(limit);
                assert_eq!(
                    titles(&excluded.items),
                    titles(&expected),
                    "{class} {limit}"
                );
                assert_eq!(excluded.truncated, expected_truncated, "{class} {limit}");
                assert!(!unexcluded.items.is_empty());
                if limit == 50 {
                    // The whole window: every scanned row is projected without
                    // the exclusion, and exactly the excluded ones are not with it.
                    assert_eq!(used_unexcluded - used_excluded, dead_in_scan, "{class}");
                }
            }
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn test_list_upcoming_exact_fit_is_not_truncated() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        seed_upcoming(&storage, 12, 3).await;

        let output = list_upcoming(&storage, json!({ "limit": 12 })).await;
        assert_eq!(output.items.len(), 12);
        assert!(!output.truncated);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep original repository and handler ownership through all authorization checks."
    )]
    async fn tombstone_mcp_detail_is_authorized_placeholder_only() {
        let storage = StorageClient::new_embedded().await.unwrap();
        canonical_test_space(&storage).await;
        let entities = EntityRepository::new(storage.clone());
        let mut entity = elephant_types::records::Entity::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Entity),
                "default".into(),
                "test".into(),
            ),
            "person".into(),
            "DO_NOT_EXPOSE_NAME".into(),
        );
        entity.metadata = json!({"secret":"DO_NOT_EXPOSE_METADATA"});
        let entity = entities.create(entity).await.unwrap();
        let source = SourceRepository::new(storage.clone())
            .create(Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    "default".into(),
                    "test".into(),
                ),
                SourceType::Manual,
                "manual evidence".into(),
            ))
            .await
            .unwrap();
        let mut event = Event::new(
            BaseFields::new(
                RecordId::new_v4(TableName::Event),
                "default".into(),
                "test".into(),
            ),
            "history",
            vec![],
            vec![Link::new(source.base.id.clone())],
        )
        .unwrap();
        event.base.subjects = vec![
            Link::new(entity.base.id.clone()),
            Link::new(entity.base.id.clone()),
        ];
        let event = EventRepository::new(storage.clone())
            .create(event)
            .await
            .unwrap();
        entities.delete("default", &entity.base.id).await.unwrap();
        let handler = GetEventHandler::new(storage.clone());
        let principal = make_test_principal("default", &["read:event", "read:source"]);
        let value = handler
            .execute(
                &ToolContext::new(storage.clone(), principal.clone()),
                json!({"id":event.base.id}),
            )
            .await
            .unwrap();
        assert_eq!(value["ok"], true);
        assert_eq!(value["data"]["subjects"], json!(event.base.subjects));
        assert_eq!(
            value["data"]["historical_participants"],
            json!([
                {"subject_index":0,"id":entity.base.id,"status":"deleted"},
                {"subject_index":1,"id":entity.base.id,"status":"deleted"}
            ])
        );
        assert!(!value.to_string().contains("DO_NOT_EXPOSE"));
        let mut denied = principal.clone();
        denied.subject_allowlist = Some(HashSet::new());
        let refused = handler
            .execute(
                &ToolContext::new(storage.clone(), denied),
                json!({"id":event.base.id}),
            )
            .await
            .unwrap();
        assert_eq!(refused["ok"], false);
        assert!(refused["data"].is_null());
        let mut foreign = principal;
        foreign.space_id = "other".into();
        let absent = handler
            .execute(
                &ToolContext::new(storage.clone(), foreign),
                json!({"id":event.base.id}),
            )
            .await
            .unwrap();
        assert_eq!(absent["ok"], false);
        assert!(absent["data"].is_null());
        assert!(entities
            .get("default", &entity.base.id)
            .await
            .unwrap()
            .is_none());
        SourceRepository::new(storage.clone())
            .delete("default", &source.base.id)
            .await
            .unwrap();
        assert!(handler
            .execute(
                &ToolContext::new(
                    storage,
                    make_test_principal("default", &["read:event", "read:source"])
                ),
                json!({"id":event.base.id})
            )
            .await
            .is_err());
    }

    async fn follow_upcoming(
        storage: &StorageClient,
        limit: usize,
    ) -> Vec<ListUpcomingEventsOutput> {
        let mut pages = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..500 {
            let mut params = json!({ "limit": limit, "days": 30 });
            if let Some(cursor) = &cursor {
                params["cursor"] = json!(cursor);
            }
            let page = list_upcoming(storage, params).await;
            cursor.clone_from(&page.next_cursor);
            let done = cursor.is_none();
            pages.push(page);
            if done {
                return pages;
            }
        }
        panic!("cursor never ended");
    }

    fn titles(pages: &[ListUpcomingEventsOutput]) -> Vec<String> {
        pages
            .iter()
            .flat_map(|page| page.items.iter().map(|event| event.title.clone()))
            .collect()
    }

    /// Following `next_cursor` lists every visible event of the window once,
    /// in order, and each cursor names the last row the caller was given.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn test_list_upcoming_cursor_pages_the_whole_window() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        let count = 160;
        let hidden = |index: usize| index % 5 == 2;
        seed_upcoming_with(&storage, count, hidden).await;
        let expected: Vec<String> = (0..count)
            .filter(|index| !hidden(*index))
            .map(|index| format!("Event {index}"))
            .collect();
        for limit in [1_usize, 7, 50] {
            let pages = follow_upcoming(&storage, limit).await;
            assert_eq!(titles(&pages), expected, "limit {limit}");
            for page in &pages[..pages.len() - 1] {
                assert!(page.truncated);
                assert_eq!(page.items.len(), limit);
                let last = page.items.last().expect("a full page");
                assert_eq!(page.next_cursor, upcoming_cursor(last));
            }
            let last = pages.last().expect("pages");
            assert!(
                !last.truncated && last.next_cursor.is_none(),
                "limit {limit}"
            );
        }
    }

    /// Events sharing one start instant are split across pages by id, never
    /// repeated or skipped.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage and repository owners alive through all authorization and pagination assertions"
    )]
    async fn test_list_upcoming_cursor_splits_ties_by_id() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        let repo = EventRepository::new(storage.clone());
        let source = SourceRepository::new(storage.clone())
            .create(Source::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Source),
                    "default".to_string(),
                    "tester".to_string(),
                ),
                SourceType::Manual,
                "upcoming-ties-fixture".to_string(),
            ))
            .await
            .expect("create supporting source");
        let start = chrono::Utc::now() + chrono::Duration::days(2);
        for index in 0..12 {
            let mut event = Event::new(
                BaseFields::new(
                    RecordId::new_v4(TableName::Event),
                    "default".to_string(),
                    "tester".to_string(),
                ),
                format!("Tie {index}"),
                Vec::new(),
                vec![Link::new(source.base.id.clone())],
            )
            .expect("event");
            event.status = EventStatus::Approved;
            event.time_start = Some(start + chrono::Duration::hours(i64::from(index / 4)));
            event.time_precision = TimePrecision::Minute;
            repo.create(event).await.expect("create event");
        }
        let whole = list_upcoming(&storage, json!({ "days": 30 })).await;
        assert_eq!(whole.items.len(), 12);
        assert!(whole.next_cursor.is_none());
        let pages = follow_upcoming(&storage, 3).await;
        let listed: Vec<String> = pages
            .iter()
            .flat_map(|page| page.items.iter().map(|event| event.base.id.to_string()))
            .collect();
        let expected: Vec<String> = whole
            .items
            .iter()
            .map(|event| event.base.id.to_string())
            .collect();
        assert_eq!(listed, expected);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep fixture storage alive through every refused cursor"
    )]
    async fn test_list_upcoming_refuses_a_malformed_cursor() {
        let storage = StorageClient::new_embedded().await.expect("storage");
        let handler = ListUpcomingEventsHandler::new(storage.clone());
        let assertion = RecordId::new_v4(TableName::Assertion);
        for cursor in [
            "not-a-cursor".to_string(),
            "yesterday|event:00000000-0000-0000-0000-000000000000".to_string(),
            "2026-11-01T00:00:00Z|not-an-id".to_string(),
            format!("2026-11-01T00:00:00Z|{assertion}"),
        ] {
            let result = handler
                .execute(&upcoming_ctx(&storage), json!({ "cursor": cursor }))
                .await;
            assert!(
                matches!(result, Err(McpError::InvalidParameters(_))),
                "{cursor}: {result:?}"
            );
        }
    }
}
