#![allow(clippy::too_many_lines, clippy::cognitive_complexity)]
//! Assertion MCP tool handlers.
//!
//! Implements:
//! - `list_assertions` - List assertions with filtering
//! - `get_assertion` - Get single assertion by ID

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use tracing::warn;

use elephant_embeddings::EmbeddingProviderCache;
use elephant_storage::{
    parse_id, AssertionRepository, EntityRepository, EntityVectorCache, Repository, SearchCriteria,
    SearchRepository, SpaceConfigRepository, StorageClient,
};
use elephant_types::ids::TableName;
use elephant_types::records::assertion::{Assertion, ResolutionStatus};
use elephant_types::records::entity::Entity;
use elephant_types::{Link, RecordId};

use crate::coercion::coerce_params;
use crate::error::{McpError, McpResult};
use crate::tools::ToolResponse;

use super::{ToolContext, ToolHandler};

// ============================================================================
// Input/Output Types
// ============================================================================

/// Input for `list_assertions` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListAssertionsInput {
    /// Filter by resolution status.
    #[serde(default)]
    pub status: Option<String>,
    /// Filter by source ID.
    #[serde(default)]
    pub source_id: Option<String>,
    /// Filter by predicate (raw string).
    #[serde(default)]
    pub predicate: Option<String>,
    /// Maximum results.
    #[serde(default = "default_limit")]
    pub limit: usize,
    /// Pagination cursor.
    #[serde(default)]
    pub cursor: Option<String>,
}

const fn default_limit() -> usize {
    50
}

/// Output for `list_assertions` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListAssertionsOutput {
    /// Search results.
    pub items: Vec<Assertion>,
    /// Next page cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Whether more results exist.
    pub has_more: bool,
}

/// Input for `get_assertion` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAssertionInput {
    /// Assertion ID.
    pub id: String,
}

// ============================================================================
// Tool Handlers
// ============================================================================

/// Handler for `list_assertions` tool.
pub struct ListAssertionsHandler {
    repo: AssertionRepository,
}

impl ListAssertionsHandler {
    /// Creates a new handler.
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: AssertionRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for ListAssertionsHandler {
    fn name(&self) -> &'static str {
        "list_assertions"
    }

    fn description(&self) -> &'static str {
        concat!(
            "List assertions with optional filtering by status, source, or predicate.\n\n",
            "Example:\n",
            r#"{ "status": "pending", "limit": 10 }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": [],
            "properties": {
                "status": {
                    "type": "string",
                    "description": "Filter by resolution status (pending, resolved, failed, skipped)",
                    "enum": ["pending", "resolved", "partial", "abstained", "failed", "superseded"]
                },
                "source_id": {
                    "type": "string",
                    "description": "Filter by source ID"
                },
                "predicate": {
                    "type": "string",
                    "description": "Filter by predicate (raw string)"
                },
                "limit": {
                    "type": "integer",
                    "default": 50,
                    "maximum": 100
                },
                "cursor": {
                    "type": "string",
                    "description": "Pagination cursor"
                }
            }
        })
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: ListAssertionsInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        if let Err(message) =
            crate::authz::authorize_preflight_scope(&ctx.authz, &ctx.principal, "read:assertion")
        {
            let response: ToolResponse<()> = ToolResponse::error(message);
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        // Parse cursor if provided
        let cursor = if let Some(ref c) = input.cursor {
            Some(
                parse_id(c, TableName::Assertion)
                    .map_err(|e| McpError::InvalidParameters(e.to_string()))?,
            )
        } else {
            None
        };

        let page_limit = input.limit.min(100);
        let fetch_limit = page_limit.saturating_add(1);
        let mut scan_cursor = cursor;
        let mut filtered = Vec::new();

        loop {
            let items = self
                .repo
                .list(&space_id, fetch_limit, scan_cursor.as_ref())
                .await
                .map_err(|e| McpError::ExecutionError(e.to_string()))?;
            if items.is_empty() {
                break;
            }

            let batch_len = items.len();
            scan_cursor = items.last().map(|a| a.base.id.clone());
            // Project only stored rows that pass the list filters, and only
            // until enough visible matches are found. Projection keeps or
            // drops an assertion and never changes the fields these filters
            // read, so a row that fails them can never be listed; the exact
            // filters still run on every projected row below.
            let candidates: Vec<Assertion> = items
                .into_iter()
                .filter(|assertion| {
                    assertion_matches_list_filter(assertion, &input)
                        && !is_source_inventory_metadata_assertion(assertion)
                })
                .collect();
            let wanted = page_limit.saturating_add(1).saturating_sub(filtered.len());
            let items =
                crate::current_read::filter_first(ctx, candidates, "read:assertion", wanted)
                    .await?;

            for assertion in items {
                if !assertion_matches_list_filter(&assertion, &input) {
                    continue;
                }
                if is_source_inventory_metadata_assertion(&assertion) {
                    continue;
                }
                filtered.push(assertion);
                if filtered.len() > page_limit {
                    break;
                }
            }

            if filtered.len() > page_limit || batch_len < fetch_limit {
                break;
            }
        }

        let has_more = filtered.len() > page_limit;
        if filtered.len() > page_limit {
            filtered.truncate(page_limit);
        }
        let next_cursor = if has_more {
            filtered.last().map(|a| {
                a.base
                    .id
                    .to_string()
                    .strip_prefix("assertion:")
                    .map_or_else(|| a.base.id.to_string(), std::string::ToString::to_string)
            })
        } else {
            None
        };

        let output = ListAssertionsOutput {
            items: filtered,
            next_cursor,
            has_more,
        };

        let response = ToolResponse::success(output);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

fn assertion_matches_list_filter(assertion: &Assertion, input: &ListAssertionsInput) -> bool {
    if let Some(ref status) = input.status {
        let expected = match status.as_str() {
            "pending" => ResolutionStatus::Pending,
            "resolved" => ResolutionStatus::Resolved,
            "failed" => ResolutionStatus::Failed,
            "abstained" => ResolutionStatus::Abstained,
            "partial" => ResolutionStatus::Partial,
            "superseded" => ResolutionStatus::Superseded,
            _ => return true,
        };
        if assertion.resolution_status != expected {
            return false;
        }
    }
    if let Some(ref predicate) = input.predicate {
        if !assertion.predicate_raw.contains(predicate) {
            return false;
        }
    }
    if let Some(ref source_id) = input.source_id {
        let has_source = assertion
            .base
            .provenance
            .sources
            .iter()
            .any(|s| s.id().to_string().contains(source_id));
        if !has_source {
            return false;
        }
    }
    true
}

/// Handler for `get_assertion` tool.
pub struct GetAssertionHandler {
    repo: AssertionRepository,
}

impl GetAssertionHandler {
    /// Creates a new handler.
    #[must_use]
    pub const fn new(storage: StorageClient) -> Self {
        Self {
            repo: AssertionRepository::new(storage),
        }
    }
}

#[async_trait]
impl ToolHandler for GetAssertionHandler {
    fn name(&self) -> &'static str {
        "get_assertion"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Get a single assertion by ID with related source and predicate info.\n\n",
            "Example:\n",
            r#"{ "id": "assertion:550e8400-e29b-41d4-a716-446655440000" }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": ["id"],
            "properties": {
                "id": {
                    "type": "string",
                    "description": "Assertion ID"
                }
            }
        })
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let input: GetAssertionInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        if let Err(message) =
            crate::authz::authorize_preflight_scope(&ctx.authz, &ctx.principal, "read:assertion")
        {
            let response: ToolResponse<()> = ToolResponse::error(message);
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let rid = parse_id(&input.id, TableName::Assertion)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        match self.repo.get(&space_id, &rid).await {
            Ok(Some(assertion)) => {
                if let Err(message) =
                    ctx.authz
                        .authorize_record_read(&ctx.principal, &assertion, "read:assertion")
                {
                    let response: ToolResponse<()> = ToolResponse::error(message);
                    return serde_json::to_value(response)
                        .map_err(|e| McpError::ExecutionError(e.to_string()));
                }
                let assertion =
                    crate::current_read::require(ctx, assertion, "read:assertion").await?;
                let response = ToolResponse::success(assertion);
                serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
            }
            Ok(None) => {
                let response: ToolResponse<Assertion> =
                    ToolResponse::error(format!("Assertion not found: {}", input.id));
                serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
            }
            Err(e) => Err(McpError::ExecutionError(e.to_string())),
        }
    }
}

/// Input for `search_assertions` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchAssertionsInput {
    /// Free-text search query (searches `subject_text`, `predicate_raw`, `object_text`).
    /// Optional when `entity_id` is given.
    #[serde(default)]
    pub query: Option<String>,
    /// Return assertions whose resolved subject or object is this entity —
    /// a single indexed-style `WHERE` query instead of the bounded text scan.
    /// Callers that already know the entity (profile panels, graph views)
    /// should always prefer this: the text scan pages the assertion table in
    /// batches and is orders of magnitude slower on populated spaces.
    #[serde(default)]
    pub entity_id: Option<String>,
    /// Filter by resolution status.
    #[serde(default)]
    pub status: Option<String>,
    /// Filters.
    #[serde(default)]
    pub filters: Option<AssertionSearchFilters>,
    /// Maximum results.
    #[serde(default = "default_limit")]
    pub limit: usize,
    /// Opt-in partial validation for text queries. Default `false`: the
    /// complete path, which projects every candidate it reads.
    ///
    /// With `true`, a word query (no ASCII digit) takes the ordered indexed
    /// pass: index candidates are ordered by the final result order and only
    /// text and status matches are projected, until `limit` visible results
    /// are collected.
    /// - Stopped early: `partial_validation: true`, `total_exact: false`, and
    ///   `total` counts only the returned items (a lower bound). The items are
    ///   the leading results of the complete answer.
    /// - Not stopped (too few visible results): every text and status match
    ///   was evaluated, so this is the complete answer, with the same items
    ///   and `total` as the complete path and no markers.
    ///
    /// A query with a digit (literal-shaped), or a read whose index search
    /// failed, takes the complete text path over the index page and then the
    /// table scan. Under the opt-in, both the index page and the scan project
    /// only stored rows whose text and status match. Matches are ranked after
    /// collection, so a cut read is NOT a leading prefix of the complete
    /// answer: unprojected candidates and unscanned rows may hold
    /// higher-ranked matches. `total` then counts the matches found so far and
    /// can exceed the returned items.
    ///
    /// The validation budget is half the server read deadline (20 s without
    /// one). It is cooperative and checked at these points only:
    /// - word queries (ordered pass): between projection batches, and the
    ///   first batch always runs;
    /// - digit queries and index failures: before every projection after the
    ///   first of the index page and of each scan batch, and between scan
    ///   batches;
    /// - the semantic fill: before each anchor.
    ///
    /// So the read can still overrun the budget by the work that is not
    /// interrupted: the first batch or first projection, the index search, a
    /// scan page fetch, the store's match count where it runs, one semantic
    /// anchor, and the final response fence, which always runs in full. A cut
    /// sets three markers: `partial_validation: true`, `total_exact: false`
    /// and `validation_budget_exhausted: true`.
    ///
    /// Everything that is projected is validated and fenced as on the
    /// complete path, and its errors propagate. Rows that are not projected
    /// are not validated: text or status non-matches, candidates after the
    /// stopping point, and unscanned rows. A failure that projecting them
    /// would raise is intentionally not observed by this read; the complete
    /// path would observe it.
    ///
    /// On the ordered indexed path (word queries) the opt-in is also
    /// count-free: the store's match count is not run, so a failure of that
    /// count cannot send the read to the scan fallback. A digit query under
    /// the opt-in still uses the counted index search, as the complete path
    /// does.
    #[serde(default)]
    pub partial_validation: bool,
}

/// Search filters for assertions.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AssertionSearchFilters {
    /// Filter by attribution. Assertions carry no attribution themselves —
    /// they filter via their linked entities: an assertion passes when its
    /// resolved subject or object entity has `metadata.angel_protectees`
    /// containing this value, or has no `angel_protectees` key at all
    /// (legacy/family-wide). Assertions with no resolved entity links are
    /// unattributed and pass every filter, mirroring the entity union rule.
    #[serde(default)]
    pub attributed_to: Option<String>,
}

/// Output for `search_assertions` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchAssertionsOutput {
    /// Search results.
    pub items: Vec<Assertion>,
    /// Total matches found.
    pub total: usize,
    /// `false` only when partial validation stopped early or its budget cut
    /// the read. After an ordered-pass stop `total` counts only the returned
    /// items; after a scan cut it counts the matches found so far, which can
    /// exceed the returned items. Absent on the complete path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_exact: Option<bool>,
    /// `true` only when partial validation stopped early or its budget cut the
    /// read: candidates it did not evaluate were not validated. Absent on the
    /// complete path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_validation: Option<bool>,
    /// `true` only when the validation budget cut the read. From the ordered
    /// indexed pass, `items` are the leading results of the complete answer
    /// validated in time, possibly fewer than `limit`. From the digit or
    /// index-failure path (index page and table scan), `items` are correct,
    /// current matches from the rows projected in time only, not a ranked
    /// prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_budget_exhausted: Option<bool>,
}

/// Handler for `search_assertions` tool.
pub struct SearchAssertionsHandler {
    repo: AssertionRepository,
    entity_repo: EntityRepository,
    space_config_repo: SpaceConfigRepository,
    _provider_cache: EmbeddingProviderCache,
    entity_vectors: EntityVectorCache,
    /// Rows the fallback table scan reads at most.
    scan_window: usize,
    /// Rows the fallback table scan reads per batch.
    scan_batch: usize,
}

/// Rows the fallback table scan reads per batch.
const SCAN_BATCH: usize = 500;

/// Default bound on the fallback table scan.
const DEFAULT_SCAN_WINDOW: usize = 2_000;

/// Ranked candidates taken from the assertion search index per query.
const MAX_INDEX_CANDIDATES: usize = 500;

impl SearchAssertionsHandler {
    /// Creates a new handler.
    #[must_use]
    pub fn new(storage: StorageClient) -> Self {
        Self::with_provider_cache(storage, EmbeddingProviderCache::new())
    }

    /// Retained constructor compatibility. Query dispatch resolves the current
    /// approved space binding; cached providers do not grant model authority.
    #[must_use]
    pub fn with_provider_cache(
        storage: StorageClient,
        provider_cache: EmbeddingProviderCache,
    ) -> Self {
        Self {
            repo: AssertionRepository::new(storage.clone()),
            entity_repo: EntityRepository::new(storage.clone()),
            space_config_repo: SpaceConfigRepository::new(storage),
            _provider_cache: provider_cache,
            entity_vectors: EntityVectorCache::new(),
            scan_window: DEFAULT_SCAN_WINDOW,
            scan_batch: SCAN_BATCH,
        }
    }

    /// Bounds the fallback table scan (tests shrink it).
    #[cfg(test)]
    const fn with_scan_window(mut self, scan_window: usize) -> Self {
        self.scan_window = scan_window;
        self
    }

    /// Shrinks the fallback scan's batches (tests).
    #[cfg(test)]
    const fn with_scan_batch(mut self, scan_batch: usize) -> Self {
        self.scan_batch = scan_batch;
        self
    }

    /// Entities semantically close to the text query, best first. Assertions
    /// carry no embeddings of their own — semantic recall works through
    /// their resolved subject/object entities. Returns `None` whenever
    /// semantic ranking cannot contribute (provider unavailable or failing,
    /// no stored entity vectors), leaving the text path's behavior
    /// unchanged.
    async fn semantic_entity_anchors(
        &self,
        space_id: &str,
        query: &str,
    ) -> McpResult<Option<Vec<(RecordId, f32)>>> {
        let (policy, provider) =
            super::docs::resolve_query_embedding(&self.space_config_repo, space_id).await?;
        let vectors = match provider.embed(&[query.to_string()]).await {
            Ok(vectors) => vectors,
            Err(err) => {
                if err.to_string().contains("provider_authorization") {
                    return Err(McpError::Public(
                        elephant_types::public_error::PublicError::new(
                            elephant_types::public_error::ErrorCode::ProviderUnapproved,
                            "Approved query embedding is unavailable",
                        ),
                    ));
                }
                warn!("Semantic assertion recall unavailable (embed): {err}");
                return Ok(None);
            }
        };
        let Some(vector) = vectors.into_iter().next() else {
            return Ok(None);
        };
        let hits = match self
            .entity_repo
            .vector_search_entities_for_policy(
                &self.entity_vectors,
                space_id,
                &policy,
                &vector,
                SEMANTIC_ANCHOR_ENTITIES,
            )
            .await
        {
            Ok(hits) => hits,
            Err(err) => {
                warn!("Semantic assertion recall unavailable (vector search): {err}");
                return Ok(None);
            }
        };
        let anchors: Vec<(RecordId, f32)> = hits
            .into_iter()
            .filter(|hit| hit.score >= MIN_SEMANTIC_ANCHOR_SCORE)
            .map(|hit| (hit.entity_id, hit.score))
            .collect();
        Ok((!anchors.is_empty()).then_some(anchors))
    }
}

/// Maximum entities used as semantic anchors for assertion recall.
const SEMANTIC_ANCHOR_ENTITIES: usize = 3;
/// Minimum cosine similarity for an entity to anchor assertion recall —
/// vector search always returns the nearest neighbors whether or not they
/// are relevant.
///
/// Measured on a live household space 2026-07-30: at 0.30 this floor was low
/// enough that a deliberate nonsense query (`zzzqqqxyzzyplugh`) still returned
/// four assertions — `#general-2 | observed_at`, `Discord | has_state` and
/// similar — because an arbitrary string embeds to *something* and modern
/// embeddings put unrelated text comfortably above 0.3 cosine. The text path
/// is correctly gated on `score > 0`, so those hits arrived purely through
/// semantic anchoring, and the tool looked like it was ignoring the query
/// entirely. That is worse than returning nothing: an agent cannot tell a
/// confident wrong answer from no answer, and it made every hit count from
/// this tool untrustworthy while auditing the knowledge base.
///
/// 0.62 keeps genuine paraphrase recall ("payment due" -> "invoice deadline")
/// while rejecting unrelated neighbours. If this is ever lowered again, add a
/// test that a nonsense query returns zero results FIRST.
const MIN_SEMANTIC_ANCHOR_SCORE: f32 = 0.62;

#[async_trait]
impl ToolHandler for SearchAssertionsHandler {
    fn name(&self) -> &'static str {
        "search_assertions"
    }

    fn description(&self) -> &'static str {
        concat!(
            "Search assertions by text query across subject, predicate, and object fields, ",
            "or fetch assertions linked to a resolved entity via entity_id (much faster when ",
            "the entity is already known — prefer it over query whenever you have the id). ",
            "filters.attributed_to scopes results via the linked entities' ",
            "metadata.angel_protectees (assertions carry no attribution of their own). ",
            "Text queries also recall assertions whose linked entities match the query ",
            "semantically when entity embeddings are available; text matches rank first.\n\n",
            "Example:\n",
            r#"{ "query": "works at", "limit": 10 }"#,
            "\n",
            r#"{ "entity_id": "entity:abc123", "limit": 10, "filters": { "attributed_to": "child-a" } }"#,
        )
    }

    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "required": [],
            "properties": {
                "use_vector": { "type": "boolean", "default": true },
                "query": {
                    "type": "string",
                    "description": "Free-text search query (optional when entity_id is given)"
                },
                "entity_id": {
                    "type": "string",
                    "description": "Return assertions whose resolved subject or object is this entity — prefer this over query when the entity is known (single indexed query vs bounded table scan)"
                },
                "status": {
                    "type": "string",
                    "description": "Filter by resolution status",
                    "enum": ["pending", "resolved", "partial", "abstained", "failed", "superseded"]
                },
                "filters": {
                    "type": "object",
                    "required": [],
                    "properties": {
                        "attributed_to": {
                            "type": "string",
                            "description": "Assertions filter via their linked entities: return assertions whose resolved subject or object entity has metadata.angel_protectees containing this value; entities without an angel_protectees key — and assertions with no resolved entity links — are also included"
                        }
                    }
                },
                "limit": {
                    "type": "integer",
                    "default": 50,
                    "maximum": 100
                },
                "partial_validation": {
                    "type": "boolean",
                    "default": false,
                    "description": "true: partial validation. Word queries take an ordered indexed pass that projects only text/status matches until `limit` visible results; stopped early it returns the leading results of the complete answer with partial_validation: true and total_exact: false (total counts only the returned items); not stopped it is the complete answer. Digit (literal-shaped) queries and index failures take the index page plus a table scan, both projecting only stored text/status matches; a cut there is not a ranked prefix and total counts the matches found so far. A cooperative budget of half the server read deadline is checked between ordered-pass batches for word queries, before every projection after the first for digit queries and index failures, and before each semantic-fill anchor; the first batch or projection, the index search, scan page fetches, the match count and the final fence are not interrupted and can still overrun it. A cut adds validation_budget_exhausted: true. Rows not projected (non-matches, the unread tail, unscanned rows) are not validated, so their failures cannot fail the read. Default: the complete path."
                }
            }
        })
    }

    async fn execute(&self, ctx: &ToolContext, params: Value) -> McpResult<Value> {
        let params = coerce_params(params, &self.input_schema());
        let use_vector = params
            .get("use_vector")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let input: SearchAssertionsInput = serde_json::from_value(params)
            .map_err(|e| McpError::InvalidParameters(e.to_string()))?;

        if let Err(message) =
            crate::authz::authorize_preflight_scope(&ctx.authz, &ctx.principal, "read:assertion")
        {
            let response: ToolResponse<()> = ToolResponse::error(message);
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let space_id = ctx.principal.space_id.clone();
        if space_id.is_empty() {
            let response: ToolResponse<()> = ToolResponse::error("Access denied: missing space_id");
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let output_limit = input.limit.min(100);
        let attributed_to = input
            .filters
            .as_ref()
            .and_then(|filters| filters.attributed_to.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());

        // Fast path: the caller already knows the entity. One WHERE query on
        // resolved subject/object links — no text scan over the table.
        if let Some(entity_id_raw) = input
            .entity_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let entity_id = parse_id(entity_id_raw, TableName::Entity)
                .map_err(|e| McpError::InvalidParameters(format!("invalid entity_id: {e}")))?;
            // Over-fetch a little so status filtering can't starve the page.
            let fetch_limit = output_limit.saturating_mul(4).clamp(50, 400);
            let assertions = self
                .repo
                .find_by_resolved_entity(&space_id, &entity_id, fetch_limit)
                .await
                .map_err(|e| McpError::ExecutionError(e.to_string()))?;
            let assertions = crate::current_read::filter(ctx, assertions, "read:assertion").await?;
            let mut entity_link_cache: HashMap<RecordId, CachedEntityLink> = HashMap::new();
            let mut items = Vec::new();
            for assertion in assertions {
                if !assertion_matches_search_status(&assertion, input.status.as_deref()) {
                    continue;
                }
                let Some(assertion) = self
                    .canonicalize_and_filter_assertion(
                        &space_id,
                        assertion,
                        attributed_to,
                        &mut entity_link_cache,
                    )
                    .await?
                else {
                    continue;
                };
                items.push(assertion);
            }
            let total = items.len();
            items.truncate(output_limit);
            let output = SearchAssertionsOutput {
                items,
                total,
                total_exact: None,
                partial_validation: None,
                validation_budget_exhausted: None,
            };
            let response = ToolResponse::success(output);
            return serde_json::to_value(response)
                .map_err(|e| McpError::ExecutionError(e.to_string()));
        }

        let Some(query) = input
            .query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(McpError::InvalidParameters(
                "provide `query` (text search) or `entity_id` (assertions linked to an entity)"
                    .to_string(),
            ));
        };
        let query_lower = query.to_lowercase();
        let query_terms = assertion_search_terms(&query_lower);

        let candidate_target = output_limit.saturating_mul(10).clamp(50, 300);
        // Literal-shaped queries also scan beyond the index page, so they
        // always take the complete path.
        let partial = input.partial_validation && !query.chars().any(|ch| ch.is_ascii_digit());
        let mut stopped_early = false;
        let mut budget_exhausted = false;
        // Partial validation projects candidates only until this instant, so
        // a read with few visible matches returns what it validated instead of
        // running into the read deadline.
        // The same budget also bounds the literal scan and the semantic fill of
        // a partial-validation read whose query carries digits (those take the
        // complete text path below).
        let budget_deadline = input
            .partial_validation
            .then(|| std::time::Instant::now() + partial_validation_budget(ctx));
        let validation_deadline = if partial { budget_deadline } else { None };
        let mut scored: Vec<(usize, Assertion)> = Vec::new();
        let mut considered: HashSet<String> = HashSet::new();
        let mut entity_link_cache: HashMap<RecordId, CachedEntityLink> = HashMap::new();

        // Candidates come from the BM25 index over subject, predicate and
        // object text: one ranked page, re-scored below. Scanning the table in
        // id order capped recall at the first `scan_window` rows, so most of a
        // large space was unsearchable and every query paid for the full scan.
        // One page rather than several: the ranked query re-scores every match
        // per page and the repository adds a count query to each.
        let mut criteria = SearchCriteria::new()
            .with_query(query)
            .with_space_id(space_id.clone())
            .with_limit(MAX_INDEX_CANDIDATES);
        if partial {
            // Partial validation is also count-free: the handler never reads
            // the store's match count, so the opt-in skips that query, and a
            // failure of that count no longer sends the read to the scan
            // fallback. The complete path keeps the count and that fallback.
            criteria = criteria.without_total();
        }
        let index_failed = match self.repo.search(&criteria).await {
            Ok(page) => {
                let mut complete = Some(page.results);
                if partial {
                    let candidates = complete.clone().unwrap_or_default();
                    let collection = self
                        .collect_in_result_order(
                            ctx,
                            &space_id,
                            candidates,
                            &query_lower,
                            &query_terms,
                            input.status.as_deref(),
                            attributed_to,
                            output_limit,
                            validation_deadline,
                            &mut entity_link_cache,
                        )
                        .await?;
                    // Either way the partial pass is the text answer. When it
                    // evaluated every text and status match, that answer is
                    // complete: projecting the non-matches as well (the
                    // complete path does) cannot add a result.
                    stopped_early = collection.stopped;
                    budget_exhausted = collection.budget_exhausted;
                    scored = collection.results;
                    complete = None;
                }
                let items = match complete {
                    // A digit query under partial validation: the complete
                    // index pass, but projecting only stored text and status
                    // matches (projection never changes those fields), under
                    // the validation budget checked before every projection.
                    Some(results) if input.partial_validation => {
                        let candidates: Vec<Assertion> = results
                            .into_iter()
                            .filter(|assertion| {
                                search_assertion_score_if_match(
                                    assertion,
                                    &query_lower,
                                    &query_terms,
                                )
                                .is_some()
                                    && assertion_matches_search_status(
                                        assertion,
                                        input.status.as_deref(),
                                    )
                            })
                            .collect();
                        let (visible, cut) = crate::current_read::filter_bounded(
                            ctx,
                            candidates,
                            "read:assertion",
                            usize::MAX,
                            budget_deadline,
                        )
                        .await?;
                        if cut {
                            stopped_early = true;
                            budget_exhausted = true;
                        }
                        visible
                    }
                    Some(results) => {
                        crate::current_read::filter(ctx, results, "read:assertion").await?
                    }
                    None => Vec::new(),
                };
                // Text score and status first: they need no reads. Then load
                // every linked entity the survivors need in one batch.
                let mut matched: Vec<(usize, Assertion)> = Vec::new();
                for assertion in items {
                    if !considered.insert(assertion.base.id.to_string()) {
                        continue;
                    }
                    let Some(score) =
                        search_assertion_score_if_match(&assertion, &query_lower, &query_terms)
                    else {
                        continue;
                    };
                    if !assertion_matches_search_status(&assertion, input.status.as_deref()) {
                        continue;
                    }
                    matched.push((score, assertion));
                }
                let refs: Vec<&Assertion> =
                    matched.iter().map(|(_, assertion)| assertion).collect();
                self.prefetch_entity_links(&space_id, &refs, attributed_to, &mut entity_link_cache)
                    .await?;
                for (score, assertion) in matched {
                    if let Some(assertion) = self
                        .canonicalize_and_filter_assertion(
                            &space_id,
                            assertion,
                            attributed_to,
                            &mut entity_link_cache,
                        )
                        .await?
                    {
                        scored.push((score, assertion));
                    }
                }
                false
            }
            Err(err) => {
                // A space without the search indexes still gets the bounded
                // scan below rather than an error.
                warn!("Assertion index search failed, falling back to scan: {err}");
                true
            }
        };

        // The index does not cover `object_literal`. Literal lookups (dates,
        // amounts, phone numbers) carry digits, and their tokens often hit
        // unrelated text, so they also get the bounded scan. Word queries
        // with no index match return empty without paying for it.
        let literal_shaped = query.chars().any(|ch| ch.is_ascii_digit());
        if (index_failed || literal_shaped) && !budget_exhausted {
            let max_scan_records = self.scan_window;
            let fetch_limit = max_scan_records.clamp(1, self.scan_batch.max(1));
            let mut scan_cursor: Option<RecordId> = None;
            let mut scanned = 0usize;
            loop {
                let page = self
                    .repo
                    .list(&space_id, fetch_limit, scan_cursor.as_ref())
                    .await
                    .map_err(|e| McpError::ExecutionError(e.to_string()))?;
                if page.is_empty() {
                    break;
                }

                let batch_len = page.len();
                scanned = scanned.saturating_add(batch_len);
                scan_cursor = page.last().map(|assertion| assertion.base.id.clone());
                // Under partial validation, project only rows whose stored text
                // and status match: projection keeps or drops an assertion and
                // never changes those fields, so a non-match can never become a
                // result, and the exact checks still run on every projected
                // row below. The default path projects the whole page.
                let page = if input.partial_validation {
                    page.into_iter()
                        .filter(|assertion| {
                            !considered.contains(&assertion.base.id.to_string())
                                && search_assertion_score_if_match(
                                    assertion,
                                    &query_lower,
                                    &query_terms,
                                )
                                .is_some()
                                && assertion_matches_search_status(
                                    assertion,
                                    input.status.as_deref(),
                                )
                        })
                        .collect()
                } else {
                    page
                };
                let (items, cut) = crate::current_read::filter_bounded(
                    ctx,
                    page,
                    "read:assertion",
                    usize::MAX,
                    budget_deadline,
                )
                .await?;
                if cut {
                    stopped_early = true;
                    budget_exhausted = true;
                }

                for assertion in items {
                    if !considered.insert(assertion.base.id.to_string()) {
                        continue;
                    }
                    if let Some(hit) = self
                        .score_search_candidate(
                            &space_id,
                            assertion,
                            &query_lower,
                            &query_terms,
                            input.status.as_deref(),
                            attributed_to,
                            &mut entity_link_cache,
                        )
                        .await?
                    {
                        scored.push(hit);
                    }
                }

                if budget_exhausted
                    || batch_len < fetch_limit
                    || scanned >= max_scan_records
                    || scored.len() >= candidate_target
                {
                    break;
                }
                if budget_deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                    // The rows scanned so far, ranked: correct and current, but
                    // matches in the unscanned rows may rank higher.
                    stopped_early = true;
                    budget_exhausted = true;
                    break;
                }
            }
        }
        scored.sort_by(|(left_score, left), (right_score, right)| {
            right_score
                .cmp(left_score)
                .then_with(|| right.base.created_at.cmp(&left.base.created_at))
        });
        let mut seen = HashSet::new();
        let deduped: Vec<(usize, Assertion)> = scored
            .into_iter()
            .filter(|(_, assertion)| seen.insert(assertion_search_result_key(assertion)))
            .collect();
        let mut total = deduped.len();
        let mut items: Vec<Assertion> = deduped
            .into_iter()
            .map(|(_, assertion)| assertion)
            .take(output_limit)
            .collect();

        // Semantic recall through entity embeddings: entities close to the
        // query pull in their linked assertions via the same indexed lookup
        // the entity_id fast path uses. Text-ranked hits keep their order and
        // precedence — semantic hits only fill the remaining page, ordered by
        // entity similarity. With no stored embeddings (or provider down)
        // `semantic_entity_anchors` is None and this block is a no-op,
        // leaving today's behavior untouched.
        if use_vector && items.len() < output_limit && !budget_exhausted {
            if let Some(anchors) = self.semantic_entity_anchors(&space_id, query).await? {
                let mut present: HashSet<String> = items
                    .iter()
                    .map(|assertion| assertion.base.id.to_string())
                    .collect();
                'anchors: for (entity_id, _) in anchors {
                    if budget_deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline)
                    {
                        stopped_early = true;
                        budget_exhausted = true;
                        break;
                    }
                    let linked = match self
                        .repo
                        .find_by_resolved_entity(&space_id, &entity_id, SEMANTIC_LINK_FETCH_LIMIT)
                        .await
                    {
                        Ok(linked) => linked,
                        Err(err) => {
                            warn!("Semantic assertion recall failed for {entity_id}: {err}");
                            continue;
                        }
                    };
                    let linked = crate::current_read::filter(ctx, linked, "read:assertion").await?;
                    for assertion in linked {
                        if !present.insert(assertion.base.id.to_string()) {
                            continue;
                        }
                        if !assertion_matches_search_status(&assertion, input.status.as_deref()) {
                            continue;
                        }
                        if is_source_inventory_metadata_assertion(&assertion) {
                            continue;
                        }
                        let Some(assertion) = self
                            .canonicalize_and_filter_assertion(
                                &space_id,
                                assertion,
                                attributed_to,
                                &mut entity_link_cache,
                            )
                            .await?
                        else {
                            continue;
                        };
                        if !seen.insert(assertion_search_result_key(&assertion)) {
                            continue;
                        }
                        total += 1;
                        items.push(assertion);
                        if items.len() >= output_limit {
                            break 'anchors;
                        }
                    }
                }
            }
        }

        let output = SearchAssertionsOutput {
            items,
            total,
            total_exact: stopped_early.then_some(false),
            partial_validation: stopped_early.then_some(true),
            validation_budget_exhausted: budget_exhausted.then_some(true),
        };

        let response = ToolResponse::success(output);
        serde_json::to_value(response).map_err(|e| McpError::ExecutionError(e.to_string()))
    }
}

impl SearchAssertionsHandler {
    /// The text-match part of a search under partial validation: evaluated in
    /// final result order and stopped once `limit` visible, deduplicated results
    /// are collected.
    ///
    /// The final order is (text score desc, `created_at` desc, index-page
    /// order), and score and status depend only on fields current-source
    /// projection never changes, so the order is known before any eligibility
    /// read. Candidates are then projected in small batches; every evaluated
    /// candidate gets the same projection, authorization, entity
    /// canonicalization, result-key dedupe (a key is taken only by an eligible
    /// representative) and fences as on the complete path, and their errors
    /// propagate.
    ///
    /// Not evaluated, so not validated: text or status non-matches (the
    /// complete path projects them before matching) and every candidate after
    /// the stopping point. Returns the results in order and whether it stopped
    /// before taking every candidate.
    ///
    /// Projection also stops between batches once `deadline` passes (the
    /// first batch always runs). The results are then the leading results of
    /// the complete answer: every unevaluated candidate ranks after all of
    /// them and cannot displace a first eligible representative.
    #[expect(
        clippy::too_many_arguments,
        reason = "The complete path's own search state, passed through unchanged."
    )]
    async fn collect_in_result_order(
        &self,
        ctx: &ToolContext,
        space_id: &str,
        candidates: Vec<Assertion>,
        query_lower: &str,
        query_terms: &[String],
        status: Option<&str>,
        attributed_to: Option<&str>,
        limit: usize,
        deadline: Option<std::time::Instant>,
        entity_link_cache: &mut HashMap<RecordId, CachedEntityLink>,
    ) -> McpResult<Collection> {
        let mut ids = HashSet::new();
        let mut ranked: Vec<(usize, usize, Assertion)> = candidates
            .into_iter()
            .enumerate()
            .filter_map(|(index, assertion)| {
                if !ids.insert(assertion.base.id.to_string()) {
                    return None;
                }
                let score = search_assertion_score_if_match(&assertion, query_lower, query_terms)?;
                assertion_matches_search_status(&assertion, status)
                    .then_some((score, index, assertion))
            })
            .collect();
        ranked.sort_by(
            |(left_score, left_index, left), (right_score, right_index, right)| {
                right_score
                    .cmp(left_score)
                    .then_with(|| right.base.created_at.cmp(&left.base.created_at))
                    .then_with(|| left_index.cmp(right_index))
            },
        );
        let mut collected: Vec<(usize, Assertion)> = Vec::new();
        let mut keys = HashSet::new();
        let mut cut = false;
        let mut budget_exhausted = false;
        let mut first = true;
        let mut remaining = ranked.into_iter().peekable();
        while collected.len() < limit && remaining.peek().is_some() {
            if !first && deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                budget_exhausted = true;
                break;
            }
            first = false;
            let want = limit
                .saturating_sub(collected.len())
                .saturating_mul(2)
                .max(8);
            let batch: Vec<(usize, usize, Assertion)> = remaining.by_ref().take(want).collect();
            let scores: HashMap<String, usize> = batch
                .iter()
                .map(|(score, _, assertion)| (assertion.base.id.to_string(), *score))
                .collect();
            let records = batch
                .into_iter()
                .map(|(_, _, assertion)| assertion)
                .collect();
            let visible = crate::current_read::filter(ctx, records, "read:assertion").await?;
            let refs: Vec<&Assertion> = visible.iter().collect();
            self.prefetch_entity_links(space_id, &refs, attributed_to, entity_link_cache)
                .await?;
            let mut visible = visible.into_iter();
            while let Some(assertion) = visible.next() {
                let score = scores
                    .get(&assertion.base.id.to_string())
                    .copied()
                    .unwrap_or_default();
                let Some(assertion) = self
                    .canonicalize_and_filter_assertion(
                        space_id,
                        assertion,
                        attributed_to,
                        entity_link_cache,
                    )
                    .await?
                else {
                    continue;
                };
                if keys.insert(assertion_search_result_key(&assertion)) {
                    collected.push((score, assertion));
                    if collected.len() >= limit {
                        // Visible candidates of this batch not yet taken
                        // could still have been distinct matches.
                        cut = visible.len() > 0;
                        break;
                    }
                }
            }
        }
        let stopped = cut || remaining.peek().is_some();
        Ok(Collection {
            results: collected,
            stopped,
            budget_exhausted: budget_exhausted && stopped,
        })
    }
}

/// The partial pass's text results, in final order.
struct Collection {
    results: Vec<(usize, Assertion)>,
    /// Some text and status match was not evaluated (limit or budget).
    stopped: bool,
    /// The validation budget, not the limit, stopped it.
    budget_exhausted: bool,
}

/// Validation budget of one partial-validation search: half the read deadline
/// when one is set, leaving room for the final fence and the semantic fill.
const DEFAULT_PARTIAL_VALIDATION_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

fn partial_validation_budget(ctx: &ToolContext) -> std::time::Duration {
    ctx.read_deadline()
        .map_or(DEFAULT_PARTIAL_VALIDATION_BUDGET, |deadline| deadline / 2)
}

/// Linked assertions fetched per semantic entity anchor.
const SEMANTIC_LINK_FETCH_LIMIT: usize = 500;

/// Per-call cache entry for a resolved assertion entity link: the merge
/// redirect (if any) plus whether the canonical entity passes the requested
/// `attributed_to` filter. One entity fetch per distinct link id per call.
#[derive(Clone)]
struct CachedEntityLink {
    /// Survivor id when the linked entity is merged into a live survivor.
    redirect: Option<RecordId>,
    /// Whether the canonical (post-redirect) entity passes the
    /// `attributed_to` filter. Always `true` when no filter was requested.
    attributed: bool,
}

impl SearchAssertionsHandler {
    /// Scores one text-search candidate and applies the status, inventory,
    /// canonicalisation and `attributed_to` filters. Returns `None` when the
    /// candidate does not match or is filtered out.
    #[allow(clippy::too_many_arguments)]
    async fn score_search_candidate(
        &self,
        space_id: &str,
        assertion: Assertion,
        query_lower: &str,
        query_terms: &[String],
        status: Option<&str>,
        attributed_to: Option<&str>,
        entity_link_cache: &mut HashMap<RecordId, CachedEntityLink>,
    ) -> McpResult<Option<(usize, Assertion)>> {
        let Some(score) = search_assertion_score_if_match(&assertion, query_lower, query_terms)
        else {
            return Ok(None);
        };
        if !assertion_matches_search_status(&assertion, status) {
            return Ok(None);
        }
        Ok(self
            .canonicalize_and_filter_assertion(
                space_id,
                assertion,
                attributed_to,
                entity_link_cache,
            )
            .await?
            .map(|assertion| (score, assertion)))
    }

    /// Warms `entity_link_cache` for every entity the given assertions link
    /// to, with one query for the entities and one for merge survivors, so
    /// canonicalising a page of candidates does not read entities one at a
    /// time. Fills exactly what [`Self::resolve_entity_link`] would.
    async fn prefetch_entity_links(
        &self,
        space_id: &str,
        assertions: &[&Assertion],
        attributed_to: Option<&str>,
        entity_link_cache: &mut HashMap<RecordId, CachedEntityLink>,
    ) -> McpResult<()> {
        let mut wanted: Vec<RecordId> = Vec::new();
        let mut seen: HashSet<RecordId> = HashSet::new();
        for assertion in assertions {
            for link in [&assertion.subject_entity, &assertion.object_entity]
                .into_iter()
                .flatten()
            {
                let id = link.id();
                if !entity_link_cache.contains_key(id) && seen.insert(id.clone()) {
                    wanted.push(id.clone());
                }
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        let entities = self
            .entity_repo
            .get_many(space_id, &wanted, false)
            .await
            .map_err(|e| McpError::ExecutionError(e.to_string()))?;
        let survivor_ids: Vec<RecordId> = entities
            .iter()
            .filter(|entity| entity.is_merged())
            .filter_map(|entity| entity.redirect_to.as_ref().map(|link| link.id().clone()))
            .collect();
        let survivors: HashMap<RecordId, Entity> = self
            .entity_repo
            .get_many(space_id, &survivor_ids, false)
            .await
            .map_err(|e| McpError::ExecutionError(e.to_string()))?
            .into_iter()
            .map(|entity| (entity.base.id.clone(), entity))
            .collect();
        let found: HashMap<RecordId, Entity> = entities
            .into_iter()
            .map(|entity| (entity.base.id.clone(), entity))
            .collect();
        for id in wanted {
            let cached = found.get(&id).map_or(
                // Dangling link: visible (unattributed), as in resolve_entity_link.
                CachedEntityLink {
                    redirect: None,
                    attributed: true,
                },
                |entity| {
                    entity
                        .redirect_to
                        .as_ref()
                        .filter(|_| entity.is_merged())
                        .and_then(|link| survivors.get(link.id()))
                        .map_or_else(
                            || CachedEntityLink {
                                redirect: None,
                                attributed: entity_passes_attribution(entity, attributed_to),
                            },
                            |survivor| CachedEntityLink {
                                redirect: Some(survivor.base.id.clone()),
                                attributed: entity_passes_attribution(survivor, attributed_to),
                            },
                        )
                },
            );
            entity_link_cache.insert(id, cached);
        }
        Ok(())
    }

    /// Canonicalizes both entity links and applies the `attributed_to`
    /// filter. Returns `None` when a filter is present and no linked entity
    /// passes it. An assertion with no resolved entity links is unattributed
    /// and passes every filter — the same union semantics as an entity
    /// without an `angel_protectees` key.
    async fn canonicalize_and_filter_assertion(
        &self,
        space_id: &str,
        mut assertion: Assertion,
        attributed_to: Option<&str>,
        entity_link_cache: &mut HashMap<RecordId, CachedEntityLink>,
    ) -> McpResult<Option<Assertion>> {
        let subject = self
            .resolve_entity_link(
                space_id,
                assertion.subject_entity.as_ref(),
                attributed_to,
                entity_link_cache,
            )
            .await?;
        let object = self
            .resolve_entity_link(
                space_id,
                assertion.object_entity.as_ref(),
                attributed_to,
                entity_link_cache,
            )
            .await?;

        if attributed_to.is_some() && (subject.is_some() || object.is_some()) {
            let passes = subject.as_ref().is_some_and(|(_, attributed)| *attributed)
                || object.as_ref().is_some_and(|(_, attributed)| *attributed);
            if !passes {
                return Ok(None);
            }
        }

        assertion.subject_entity = subject.map(|(link, _)| link);
        assertion.object_entity = object.map(|(link, _)| link);
        Ok(Some(assertion))
    }

    /// Resolves a link to its canonical (post-merge) form and evaluates the
    /// `attributed_to` filter against the canonical entity.
    async fn resolve_entity_link(
        &self,
        space_id: &str,
        link: Option<&Link<Entity>>,
        attributed_to: Option<&str>,
        entity_link_cache: &mut HashMap<RecordId, CachedEntityLink>,
    ) -> McpResult<Option<(Link<Entity>, bool)>> {
        let Some(link) = link else {
            return Ok(None);
        };
        if let Some(cached) = entity_link_cache.get(link.id()) {
            let canonical = cached
                .redirect
                .as_ref()
                .map_or_else(|| link.clone(), |entity_id| Link::new(entity_id.clone()));
            return Ok(Some((canonical, cached.attributed)));
        }
        let entity = self
            .entity_repo
            .get(space_id, link.id())
            .await
            .map_err(|e| McpError::ExecutionError(e.to_string()))?;
        let Some(entity) = entity else {
            // Dangling link: nothing to evaluate attribution against, so it
            // stays visible (unattributed), matching the entity union rule.
            entity_link_cache.insert(
                link.id().clone(),
                CachedEntityLink {
                    redirect: None,
                    attributed: true,
                },
            );
            return Ok(Some((link.clone(), true)));
        };
        if entity.is_merged() {
            if let Some(redirect_to) = entity.redirect_to.as_ref() {
                if let Some(survivor_entity) = self
                    .entity_repo
                    .get(space_id, redirect_to.id())
                    .await
                    .map_err(|e| McpError::ExecutionError(e.to_string()))?
                {
                    // Attribution follows the survivor — that is the entity
                    // the returned link points at.
                    let attributed = entity_passes_attribution(&survivor_entity, attributed_to);
                    let survivor = redirect_to.id().clone();
                    entity_link_cache.insert(
                        link.id().clone(),
                        CachedEntityLink {
                            redirect: Some(survivor.clone()),
                            attributed,
                        },
                    );
                    return Ok(Some((Link::new(survivor), attributed)));
                }
            }
        }
        let attributed = entity_passes_attribution(&entity, attributed_to);
        entity_link_cache.insert(
            link.id().clone(),
            CachedEntityLink {
                redirect: None,
                attributed,
            },
        );
        Ok(Some((link.clone(), attributed)))
    }
}

/// Mirrors the storage-side entity `attributed_to` union rule: entities with
/// no `angel_protectees` metadata key are family-wide and pass every filter;
/// an explicit list must contain the id (an empty list matches none).
pub(crate) fn entity_passes_attribution(entity: &Entity, attributed_to: Option<&str>) -> bool {
    let Some(attributed_to) = attributed_to else {
        return true;
    };
    entity
        .metadata
        .get("angel_protectees")
        .and_then(serde_json::Value::as_array)
        .is_none_or(|protectees| {
            protectees
                .iter()
                .any(|value| value.as_str() == Some(attributed_to))
        })
}

fn search_assertion_score_if_match(
    assertion: &Assertion,
    query_lower: &str,
    query_terms: &[String],
) -> Option<usize> {
    if is_source_inventory_metadata_assertion(assertion) {
        return None;
    }
    // Text search across the whole assertion. Agent queries often combine
    // subject + predicate + object terms, e.g. "Ada reading homework";
    // matching field-by-field hides facts that are present but split across
    // those fields.
    let text = assertion_search_text(assertion);
    let score = assertion_search_score(&text, query_lower, query_terms);
    (score > 0).then_some(score)
}

fn assertion_search_text(assertion: &Assertion) -> String {
    let mut parts = vec![
        assertion.subject_text.as_str(),
        assertion.predicate_raw.as_str(),
    ];
    if let Some(object_text) = assertion.object_text.as_deref() {
        parts.push(object_text);
    }
    let object_literal = assertion.object_literal.as_ref().map(Value::to_string);
    if let Some(object_literal) = object_literal.as_deref() {
        parts.push(object_literal);
    }
    parts.join(" ").to_lowercase()
}

fn assertion_matches_search_status(assertion: &Assertion, status: Option<&str>) -> bool {
    let Some(status) = status else {
        return true;
    };
    let expected = match status {
        "pending" => ResolutionStatus::Pending,
        "resolved" => ResolutionStatus::Resolved,
        "failed" => ResolutionStatus::Failed,
        "abstained" => ResolutionStatus::Abstained,
        "partial" => ResolutionStatus::Partial,
        "superseded" => ResolutionStatus::Superseded,
        _ => return true,
    };
    assertion.resolution_status == expected
}

fn normalize_assertion_label(value: &str) -> String {
    value
        .trim()
        .trim_matches(|ch: char| ch.is_ascii_punctuation() || ch.is_whitespace())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn is_source_inventory_subject(subject: &str) -> bool {
    let normalized = normalize_assertion_label(subject);
    [
        "email message ",
        "mail message ",
        "calendar event ",
        "source document ",
        "source excerpt ",
        "source file ",
    ]
    .iter()
    .any(|prefix| normalized.starts_with(prefix))
}

fn is_provider_catalog_predicate(predicate: &str) -> bool {
    let normalized = normalize_assertion_label(predicate).replace('_', " ");
    matches!(
        normalized.as_str(),
        "account"
            | "collection"
            | "created"
            | "created at"
            | "created time"
            | "exported"
            | "exported at"
            | "external id"
            | "file id"
            | "id"
            | "ingested"
            | "ingested at"
            | "last modified"
            | "live search query"
            | "mime type"
            | "modified"
            | "modified at"
            | "modified time"
            | "raw metadata"
            | "received"
            | "received at"
            | "recorded"
            | "recorded at"
            | "ref"
            | "source id"
            | "source type"
            | "timestamp"
            | "title"
            | "web link"
            | "web view link"
            | "url"
    )
}

fn is_source_inventory_metadata_assertion(assertion: &Assertion) -> bool {
    is_source_inventory_subject(&assertion.subject_text)
        && is_provider_catalog_predicate(&assertion.predicate_raw)
}

fn assertion_search_terms(query: &str) -> Vec<String> {
    query
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| term.len() > 1)
        .map(str::to_string)
        .collect()
}

fn assertion_search_score(text: &str, query: &str, terms: &[String]) -> usize {
    if query.is_empty() {
        return 0;
    }
    if text.contains(query) {
        return terms.len().saturating_add(1).max(1) * 10;
    }
    terms
        .iter()
        .filter(|term| text.contains(term.as_str()))
        .count()
}

fn assertion_search_result_key(assertion: &Assertion) -> String {
    [
        assertion.subject_entity.as_ref().map_or_else(
            || normalize_assertion_label(&assertion.subject_text),
            |entity| entity.id().to_string(),
        ),
        normalize_predicate_key(
            assertion
                .predicate_id
                .as_deref()
                .unwrap_or(&assertion.predicate_raw),
        ),
        assertion
            .object_entity
            .as_ref()
            .map(|entity| entity.id().to_string())
            .or_else(|| {
                assertion
                    .object_text
                    .as_deref()
                    .map(normalize_assertion_label)
            })
            .unwrap_or_else(|| {
                assertion
                    .object_literal
                    .as_ref()
                    .map(Value::to_string)
                    .unwrap_or_default()
            }),
        format!("{:?}", assertion.resolution_status),
    ]
    .join("\u{1f}")
}

fn normalize_predicate_key(value: &str) -> String {
    normalize_assertion_label(&value.replace(['_', '-'], " "))
        .split_whitespace()
        .filter(|term| !matches!(*term, "is" | "a" | "an" | "the" | "of" | "or" | "to"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::mixed_attributes_style,
        clippy::similar_names,
        clippy::type_complexity,
        clippy::float_cmp,
        clippy::const_is_empty,
        clippy::expect_used,
        clippy::panic,
        unused_imports,
        dead_code,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    use super::*;
    use crate::retrieval_test_support::FixtureAssertions;
    use chrono::Utc;
    use elephant_types::records::assertion::{AssertionRetryState, EvidenceSpan};
    use elephant_types::records::base::{BaseFields, Provenance, Security, SubjectsState};
    use elephant_types::records::entity::{EntityStatus, EntityType};
    use elephant_types::{Link, RecordId};
    use std::str::FromStr;

    #[test]
    fn test_list_assertions_input_defaults() {
        let input: ListAssertionsInput = serde_json::from_str("{}").unwrap();
        assert_eq!(input.limit, 50);
        assert!(input.status.is_none());
        assert!(input.source_id.is_none());
    }

    #[test]
    fn test_search_assertions_input_defaults() {
        let input: SearchAssertionsInput =
            serde_json::from_str(r#"{"use_vector": false, "query": "test"}"#).unwrap();
        assert_eq!(input.limit, 50);
        assert!(input.status.is_none());
        assert!(input.entity_id.is_none());
    }

    #[test]
    fn test_search_assertions_input_entity_id_only() {
        let input: SearchAssertionsInput =
            serde_json::from_str(r#"{"entity_id": "entity:abc"}"#).unwrap();
        assert!(input.query.is_none());
        assert_eq!(input.entity_id.as_deref(), Some("entity:abc"));
        assert_eq!(input.limit, 50);
        assert!(input.filters.is_none());
    }

    #[test]
    fn test_search_assertions_input_parses_attribution_filter() {
        let input: SearchAssertionsInput = serde_json::from_str(
            r#"{"entity_id": "entity:abc", "filters": {"attributed_to": "child-a"}}"#,
        )
        .unwrap();
        assert_eq!(
            input
                .filters
                .and_then(|filters| filters.attributed_to)
                .as_deref(),
            Some("child-a")
        );
    }

    /// In-memory storage with production search indexes and source-support
    /// fences, so assertion reads validate real evidence through indexed paths.
    async fn indexed_memory_storage() -> StorageClient {
        let storage = StorageClient::new_memory().await.expect("storage");
        storage
            .query_checked(concat!(
                "DEFINE ANALYZER simple TOKENIZERS blank, class FILTERS lowercase, ascii;\n",
                include_str!("../../../migrations/sql/012_assertion_search.surql"),
                "\n",
                include_str!("../../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .expect("define assertion search and source-support indexes");
        storage
    }

    async fn create_test_assertion(
        repo: &FixtureAssertions,
        id: &str,
        subject: &str,
        predicate: &str,
        object: &str,
    ) -> Assertion {
        let id = RecordId::from_str(id).expect("valid assertion id");
        let mut base = BaseFields::new(id.clone(), "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        let assertion = Assertion {
            base,
            subject_text: subject.to_string(),
            predicate_raw: predicate.to_string(),
            predicate_id: None,
            object_text: Some(object.to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: format!("assertion-{id}"),
            resolution_status: ResolutionStatus::Resolved,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        };
        repo.create(assertion).await.expect("create assertion")
    }

    fn create_test_entity(id: &str, name: &str) -> Entity {
        let id = RecordId::from_str(id).expect("valid entity id");
        let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        Entity::new(base, EntityType::new("person"), name.to_string())
    }

    #[test]
    fn test_assertion_search_scores_matching_terms_for_person_query() {
        let terms = assertion_search_terms("riley example");

        assert!(
            assertion_search_score("morgan example owns folder", "riley example", &terms,) > 0,
            "partial matches should remain discoverable for broad agent queries"
        );
        assert!(assertion_search_score("riley example owns folder", "riley example", &terms,) > 0);
    }

    #[test]
    fn test_source_inventory_metadata_assertions_are_hidden_from_default_reads() {
        let inventory = Assertion {
            base: BaseFields::new(
                RecordId::new_v4(TableName::Assertion),
                "default".to_string(),
                "tester".to_string(),
            ),
            subject_text: "Source document Ada Example".to_string(),
            predicate_raw: "last modified".to_string(),
            predicate_id: None,
            object_text: None,
            object_literal: Some(json!("2026-05-17")),
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: "inventory".to_string(),
            resolution_status: ResolutionStatus::Resolved,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        };
        let mut ordinary = inventory.clone();
        ordinary.subject_text = "Ada Example".to_string();

        assert!(is_source_inventory_metadata_assertion(&inventory));
        assert!(!is_source_inventory_metadata_assertion(&ordinary));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_list_assertions_requires_read_assertion_scope() {
        let storage = StorageClient::new_memory().await.expect("storage");
        let handler = ListAssertionsHandler::new(storage.clone());
        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::collections::HashSet::new(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(&ctx, serde_json::json!({}))
            .await
            .expect("tool response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        assert!(decoded.error.expect("error").contains("read:assertion"));
    }

    #[tokio::test]
    #[allow(clippy::items_after_statements)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_list_assertions_filter_scans_past_first_page() {
        let storage = indexed_memory_storage().await;
        let handler = ListAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        async fn create_assertion(
            repo: &FixtureAssertions,
            id: &str,
            predicate: &str,
        ) -> Assertion {
            let id = RecordId::from_str(id).expect("valid assertion id");
            let assertion_key = format!("assertion-{predicate}-{id}");
            let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
            base.provenance = Provenance::default();
            base.subjects_state = SubjectsState::Complete;
            let assertion = Assertion {
                base,
                subject_text: "Subject".to_string(),
                predicate_raw: predicate.to_string(),
                predicate_id: None,
                object_text: Some("Object".to_string()),
                object_literal: None,
                evidence: EvidenceSpan {
                    revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                    node: None,
                    start: 0,
                    end: 1,
                    quote_hash: "hash".to_string(),
                },
                source_event_time: None,
                observed_at: Utc::now(),
                asserted_at: Utc::now(),
                assertion_key,
                resolution_status: ResolutionStatus::Resolved,
                resolution_method: None,
                resolution_confidence: None,
                retry_state: AssertionRetryState::default(),
                subject_entity: None,
                object_entity: None,
                confidence: 1.0,
                subject_entity_type: None,
                object_entity_type: None,
                significance: None,
                lifecycle_tier: "active".to_string(),
            };
            repo.create(assertion).await.expect("create assertion")
        }

        for index in 0..110 {
            create_assertion(
                &repo,
                &format!("assertion:00000000-0000-0000-0000-{index:012x}"),
                "unrelated",
            )
            .await;
        }
        create_assertion(
            &repo,
            "assertion:ffffffff-ffff-ffff-ffff-ffffffffffff",
            "depends_on",
        )
        .await;

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "predicate": "depends_on",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<ListAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.items.len(), 1);
        assert_eq!(data.items[0].predicate_raw, "depends_on");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_preserves_total_beyond_page_size() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        for subject in ["Alice", "Bob"] {
            let id = RecordId::new_v4(TableName::Assertion);
            let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
            base.provenance = Provenance::default();
            base.subjects_state = SubjectsState::Complete;
            let assertion = Assertion {
                base,
                subject_text: subject.to_string(),
                predicate_raw: "knows".to_string(),
                predicate_id: None,
                object_text: Some("Wonderland".to_string()),
                object_literal: None,
                evidence: EvidenceSpan {
                    revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                    node: None,
                    start: 0,
                    end: 1,
                    quote_hash: "hash".to_string(),
                },
                source_event_time: None,
                observed_at: Utc::now(),
                asserted_at: Utc::now(),
                assertion_key: format!("assertion-{subject}"),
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
                lifecycle_tier: "active".to_string(),
            };
            repo.create(assertion).await.expect("create assertion");
        }

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "knows",
                    "limit": 1
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.items.len(), 1);
        assert_eq!(data.total, 2);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_scans_past_first_repository_page() {
        // No search indexes here: the index query fails and the bounded scan
        // still serves the query.
        let storage = StorageClient::new_memory().await.expect("storage");
        crate::retrieval_test_support::initialize_source_support(&storage)
            .await
            .expect("source-support schema");
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        for index in 0..1000 {
            create_test_assertion(
                &repo,
                &format!("assertion:00000000-0000-0000-0000-{index:012x}"),
                &format!("Unrelated Subject {index}"),
                "mentions",
                "background fact",
            )
            .await;
        }
        create_test_assertion(
            &repo,
            "assertion:ffffffff-ffff-ffff-ffff-ffffffffffff",
            "Needle Person",
            "owns",
            "Needle Folder",
        )
        .await;

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Needle Folder",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 1);
        assert_eq!(data.items[0].subject_text, "Needle Person");
        assert_eq!(data.items[0].object_text.as_deref(), Some("Needle Folder"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_finds_matches_past_the_scan_window() {
        let storage = indexed_memory_storage().await;
        // More rows than the scan window ahead of the only match: recall
        // must come from the index, not the id-order scan.
        let handler = SearchAssertionsHandler::new(storage.clone()).with_scan_window(10);
        let repo = FixtureAssertions::new(storage.clone());

        for index in 0..30 {
            create_test_assertion(
                &repo,
                &format!("assertion:00000000-0000-0000-0000-{index:012x}"),
                &format!("Unrelated Subject {index}"),
                "mentions",
                "background fact",
            )
            .await;
        }
        create_test_assertion(
            &repo,
            "assertion:ffffffff-ffff-ffff-ffff-ffffffffffff",
            "Needle Person",
            "owns",
            "Needle Folder",
        )
        .await;

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Needle Folder",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 1);
        assert_eq!(data.items[0].subject_text, "Needle Person");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_matches_terms_across_subject_predicate_and_literal() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        let id = RecordId::new_v4(TableName::Assertion);
        let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        let assertion = Assertion {
            base,
            subject_text: "Ada".to_string(),
            predicate_raw: "has reading homework due".to_string(),
            predicate_id: None,
            object_text: None,
            object_literal: Some(serde_json::json!("kapitel 27")),
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: "assertion-ada-homework".to_string(),
            resolution_status: ResolutionStatus::Resolved,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        };
        repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Ada reading homework kapitel",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 1);
        assert_eq!(data.items[0].subject_text, "Ada");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_literal_lookup_survives_unrelated_index_hits() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        // An unrelated row whose text carries the number: the index returns
        // it, so before the literal-shaped scan the literal-only row was lost.
        create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000001",
            "Room 152",
            "is booked for",
            "Friday",
        )
        .await;

        let id = RecordId::new_v4(TableName::Assertion);
        let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        let assertion = Assertion {
            base,
            subject_text: "Ada".to_string(),
            predicate_raw: "height cm".to_string(),
            predicate_id: None,
            object_text: None,
            object_literal: Some(serde_json::json!(152)),
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: "assertion-ada-height".to_string(),
            resolution_status: ResolutionStatus::Resolved,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        };
        repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "152",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 2);
        assert!(data.items.iter().any(|item| item.subject_text == "Ada"));
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_matches_partial_agent_query_terms() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        let id = RecordId::new_v4(TableName::Assertion);
        let mut base = BaseFields::new(id, "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        let assertion = Assertion {
            base,
            subject_text: "Example Group".to_string(),
            predicate_raw: "member_of".to_string(),
            predicate_id: None,
            object_text: Some("Example Organization".to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: "assertion-example-group-organization".to_string(),
            resolution_status: ResolutionStatus::Resolved,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        };
        repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Example Organization group member",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 1);
        assert_eq!(data.items[0].subject_text, "Example Group");
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_does_not_drop_broad_discovery_queries() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000101",
            "Service A",
            "depends_on",
            "Platform B",
        )
        .await;
        create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000103",
            "Service A",
            "depends on",
            "Platform B",
        )
        .await;
        create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000102",
            "Worker C",
            "uses",
            "Queue D",
        )
        .await;

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Service Platform Worker Queue depends uses durable discovery context",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 2);
        let mut subjects = data
            .items
            .iter()
            .map(|item| item.subject_text.as_str())
            .collect::<Vec<_>>();
        subjects.sort_unstable();
        assert_eq!(subjects, vec!["Service A", "Worker C"]);
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_canonicalizes_merged_entity_links_before_dedup() {
        let storage = indexed_memory_storage().await;
        let handler = SearchAssertionsHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());
        let entity_repo = EntityRepository::new(storage.clone());

        let canonical_platform_id =
            RecordId::from_str("entity:00000000-0000-0000-0000-000000000201")
                .expect("valid canonical platform id");
        let merged_platform_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000202")
            .expect("valid merged platform id");

        let canonical_platform =
            create_test_entity(&canonical_platform_id.to_string(), "Platform B");
        let mut merged_platform = create_test_entity(&merged_platform_id.to_string(), "Platform");
        merged_platform.status = EntityStatus::Merged;
        merged_platform.redirect_to = Some(Link::new(canonical_platform_id.clone()));
        entity_repo
            .create(canonical_platform)
            .await
            .expect("create canonical platform");
        entity_repo
            .create(merged_platform)
            .await
            .expect("create merged platform");

        let mut merged_link_assertion = create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000301",
            "Service A",
            "depends_on",
            "Platform B",
        )
        .await;
        merged_link_assertion.object_entity = Some(Link::new(merged_platform_id));
        let merged_assertion_id = merged_link_assertion.base.id.clone();
        repo.update("default", &merged_assertion_id, merged_link_assertion)
            .await
            .expect("update merged assertion");

        let mut canonical_link_assertion = create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000302",
            "Service A",
            "depends on",
            "Platform B",
        )
        .await;
        canonical_link_assertion.object_entity = Some(Link::new(canonical_platform_id.clone()));
        let canonical_assertion_id = canonical_link_assertion.base.id.clone();
        repo.update("default", &canonical_assertion_id, canonical_link_assertion)
            .await
            .expect("update canonical assertion");

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(
                &ctx,
                serde_json::json!({
                    "use_vector": false, "query": "Service Platform depends",
                    "status": "resolved",
                    "limit": 10
                }),
            )
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");

        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(data.total, 1);
        assert_eq!(
            data.items[0].object_entity.as_ref().map(Link::id),
            Some(&canonical_platform_id)
        );
    }

    fn read_assertion_ctx(storage: StorageClient) -> ToolContext {
        ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        )
    }

    /// Fixture for the attribution filter tests. Entities:
    /// riley (`angel_protectees: [child-a]`), morgan (`[child-b]`),
    /// alpha (`[child-a]`), beta (`[child-b]`), club (no key = legacy).
    /// Assertions (subject → predicate → object):
    /// riley → "owns alpha" → alpha, morgan → "owns beta" → beta,
    /// riley → "member of club" → club, riley → "feeds beta" → beta,
    /// and "likes chess" with no entity links at all.
    /// Returns (storage, riley's entity id).
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn setup_attribution_fixture() -> (StorageClient, RecordId) {
        let storage = indexed_memory_storage().await;
        let repo = FixtureAssertions::new(storage.clone());
        let entity_repo = EntityRepository::new(storage.clone());

        let riley_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000401")
            .expect("valid riley id");
        let alpha_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000402")
            .expect("valid alpha id");
        let beta_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000403")
            .expect("valid beta id");
        let club_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000404")
            .expect("valid club id");
        let morgan_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000405")
            .expect("valid morgan id");

        let mut riley = create_test_entity(&riley_id.to_string(), "Riley Example");
        riley.metadata = serde_json::json!({ "angel_protectees": ["child-a"] });
        let mut morgan = create_test_entity(&morgan_id.to_string(), "Morgan Example");
        morgan.metadata = serde_json::json!({ "angel_protectees": ["child-b"] });
        let mut alpha = create_test_entity(&alpha_id.to_string(), "Goldfish Alpha");
        alpha.metadata = serde_json::json!({ "angel_protectees": ["child-a"] });
        let mut beta = create_test_entity(&beta_id.to_string(), "Goldfish Beta");
        beta.metadata = serde_json::json!({ "angel_protectees": ["child-b"] });
        // No angel_protectees key: legacy/family-wide.
        let club = create_test_entity(&club_id.to_string(), "Chess Club");
        for entity in [riley, morgan, alpha, beta, club] {
            entity_repo.create(entity).await.expect("create entity");
        }

        let specs: [(&str, &str, Option<(&RecordId, &RecordId)>); 5] = [
            (
                "assertion:00000000-0000-0000-0000-000000000501",
                "owns alpha",
                Some((&riley_id, &alpha_id)),
            ),
            (
                "assertion:00000000-0000-0000-0000-000000000502",
                "owns beta",
                Some((&morgan_id, &beta_id)),
            ),
            (
                "assertion:00000000-0000-0000-0000-000000000503",
                "member of club",
                Some((&riley_id, &club_id)),
            ),
            (
                "assertion:00000000-0000-0000-0000-000000000504",
                "feeds beta",
                Some((&riley_id, &beta_id)),
            ),
            (
                "assertion:00000000-0000-0000-0000-000000000505",
                "likes chess",
                None,
            ),
        ];
        for (assertion_id, predicate, links) in specs {
            let mut assertion = create_test_assertion(
                &repo,
                assertion_id,
                "Family Example",
                predicate,
                "attribution fixture",
            )
            .await;
            // The "likes chess" assertion keeps no entity links; the rest
            // resolve both subject and object.
            if let Some((subject_id, object_id)) = links {
                assertion.subject_entity = Some(Link::new(subject_id.clone()));
                assertion.object_entity = Some(Link::new(object_id.clone()));
                let id = assertion.base.id.clone();
                repo.update("default", &id, assertion)
                    .await
                    .expect("update assertion links");
            }
        }

        (storage, riley_id)
    }

    fn assertion_predicates(output: &SearchAssertionsOutput) -> Vec<String> {
        let mut predicates: Vec<String> = output
            .items
            .iter()
            .map(|assertion| assertion.predicate_raw.clone())
            .collect();
        predicates.sort();
        predicates
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn search_with_params(storage: StorageClient, params: Value) -> SearchAssertionsOutput {
        let handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage);
        let response = handler.execute(&ctx, params).await.expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");
        assert!(response.ok, "search should succeed: {:?}", response.error);
        response.data.expect("tool data")
    }

    #[tokio::test]
    async fn test_search_assertions_attributed_to_filters_entity_id_fast_path() {
        let (storage, riley_id) = setup_attribution_fixture().await;

        // Riley links three assertions: owns alpha, member of club, feeds
        // beta. In child-a scope all pass (riley is child-a's).
        let output = search_with_params(
            storage.clone(),
            serde_json::json!({
                "entity_id": riley_id.to_string(),
                "filters": { "attributed_to": "child-a" },
                "limit": 10
            }),
        )
        .await;
        assert_eq!(
            assertion_predicates(&output),
            vec!["feeds beta", "member of club", "owns alpha"],
            "child-a scope keeps every riley-linked assertion"
        );

        // child-b scope: "owns alpha" is excluded (riley and alpha are both
        // child-a's); "member of club" passes via the legacy club object;
        // "feeds beta" passes via the child-b object.
        let output = search_with_params(
            storage.clone(),
            serde_json::json!({
                "entity_id": riley_id.to_string(),
                "filters": { "attributed_to": "child-b" },
                "limit": 10
            }),
        )
        .await;
        assert_eq!(
            assertion_predicates(&output),
            vec!["feeds beta", "member of club"],
            "child-b scope excludes the fully child-a-scoped assertion"
        );

        // No filter: every linked assertion comes back.
        let output = search_with_params(
            storage,
            serde_json::json!({
                "entity_id": riley_id.to_string(),
                "limit": 10
            }),
        )
        .await;
        assert_eq!(output.total, 3, "unfiltered fast path returns all linked");
    }

    #[tokio::test]
    async fn test_search_assertions_attributed_to_union_keeps_mixed_assertions() {
        let (storage, _riley_id) = setup_attribution_fixture().await;

        // "feeds beta" mixes scopes (riley: child-a, beta: child-b). Under
        // the union rule it is visible in BOTH scopes — via the subject in
        // child-a's, via the object in child-b's.
        for scope in ["child-a", "child-b"] {
            let output = search_with_params(
                storage.clone(),
                serde_json::json!({
                    "use_vector": false, "query": "attribution fixture",
                    "filters": { "attributed_to": scope },
                    "limit": 10
                }),
            )
            .await;
            let predicates = assertion_predicates(&output);
            assert!(
                predicates.contains(&"feeds beta".to_string()),
                "mixed-scope assertion visible in {scope}: {predicates:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_search_assertions_attributed_to_filters_text_path() {
        let (storage, _riley_id) = setup_attribution_fixture().await;

        let output = search_with_params(
            storage,
            serde_json::json!({
                "use_vector": false, "query": "attribution fixture",
                "filters": { "attributed_to": "child-a" },
                "limit": 10
            }),
        )
        .await;
        let predicates = assertion_predicates(&output);
        assert!(
            predicates.contains(&"owns alpha".to_string()),
            "attributed assertion visible in matching scope: {predicates:?}"
        );
        assert!(
            !predicates.contains(&"owns beta".to_string()),
            "foreign-scoped entities' assertion excluded: {predicates:?}"
        );
        assert!(
            predicates.contains(&"member of club".to_string()),
            "legacy entity's assertion visible in every scope: {predicates:?}"
        );
        assert!(
            predicates.contains(&"likes chess".to_string()),
            "assertion with no entity links visible: {predicates:?}"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_get_assertion_enforces_record_security() {
        let storage = StorageClient::new_memory().await.expect("storage");
        let handler = GetAssertionHandler::new(storage.clone());
        let repo = FixtureAssertions::new(storage.clone());

        let id = RecordId::new_v4(TableName::Assertion);
        let mut base = BaseFields::new(id.clone(), "default".to_string(), "tester".to_string());
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        base.security = Security {
            policy_id: "default".to_string(),
            level: 5,
            labels: Vec::new(),
            handling: Vec::new(),
        };
        let assertion = Assertion {
            base,
            subject_text: "Alice".to_string(),
            predicate_raw: "knows".to_string(),
            predicate_id: None,
            object_text: Some("Wonderland".to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: "secure-assertion".to_string(),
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
            lifecycle_tier: "active".to_string(),
        };
        repo.create(assertion).await.expect("create assertion");

        let ctx = ToolContext::new(
            storage,
            elephant_policy::Principal {
                space_id: "default".to_string(),
                scopes: std::iter::once("read:assertion".to_string()).collect(),
                clearances: vec![elephant_policy::Clearance {
                    policy_id: "default".to_string(),
                    max_level: 0,
                    labels: std::collections::HashSet::new(),
                    handling_allow: std::collections::HashSet::new(),
                }],
                subject_allowlist: None,
                purpose: std::collections::HashSet::new(),
            },
        );

        let response = handler
            .execute(&ctx, serde_json::json!({"id": id.to_string()}))
            .await
            .expect("tool response");
        let decoded: ToolResponse<()> = serde_json::from_value(response).expect("decode");
        assert!(!decoded.ok);
        assert!(decoded.error.is_some());
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_semantic_entity_recall_without_text_match() {
        use std::sync::Arc;

        let storage = indexed_memory_storage().await;
        let fixture = crate::retrieval_test_support::QueryFixture::install(
            &storage,
            "default",
            vec![("machine learning", vec![1.0, 0.0, 0.0])],
        )
        .await;
        let repo = FixtureAssertions::new(storage.clone());
        let entity_repo = EntityRepository::new(storage.clone());

        // Riley's summary is semantically related to the query but shares no
        // substring with it — today's text scan finds nothing.
        let riley_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000601")
            .expect("valid riley id");
        let mut riley = create_test_entity(&riley_id.to_string(), "Riley Kim");
        riley.summary = Some("neural networks researcher".to_string());
        let riley_hash =
            elephant_storage::entity_profile_embedding_repository::entity_input_hash(&riley);
        entity_repo.create(riley).await.expect("create riley");
        entity_repo
            .set_name_embedding(
                "default",
                &riley_id,
                &[0.95, 0.05, 0.0],
                &fixture.policy.model,
                &riley_hash,
            )
            .await
            .expect("store embedding");

        let mut assertion = create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000601",
            "Riley",
            "owns",
            "Goldfish Alpha",
        )
        .await;
        assertion.subject_entity = Some(Link::new(riley_id.clone()));
        let assertion_id = assertion.base.id.clone();
        repo.update("default", &assertion_id, assertion)
            .await
            .expect("link assertion");

        let handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage);

        let response = fixture
            .run(handler.execute(
                &ctx,
                serde_json::json!({ "query": "machine learning", "limit": 10 }),
            ))
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");
        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert_eq!(
            data.items
                .iter()
                .map(|assertion| assertion.base.id.to_string())
                .collect::<Vec<_>>(),
            vec![assertion_id.to_string()],
            "entity-anchored assertion surfaces with zero text overlap"
        );
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_without_embeddings_matches_plain_handler() {
        use std::sync::Arc;

        let storage = indexed_memory_storage().await;
        let fixture = crate::retrieval_test_support::QueryFixture::install(
            &storage,
            "default",
            vec![("owns", vec![1.0, 0.0, 0.0])],
        )
        .await;
        let repo = FixtureAssertions::new(storage.clone());
        create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000701",
            "Riley",
            "owns",
            "Goldfish Alpha",
        )
        .await;

        // Provider present, but no entity embeddings stored anywhere: output
        // must be byte-identical to the plain handler (today's behavior).
        let blended_handler = SearchAssertionsHandler::new(storage.clone());
        let plain_handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage);

        let params = serde_json::json!({ "query": "owns", "limit": 10 });
        let blended = fixture
            .run(blended_handler.execute(&ctx, params.clone()))
            .await
            .expect("blended search");
        let plain = plain_handler
            .execute(
                &ctx,
                serde_json::json!({"query":"owns", "limit":10, "use_vector":false}),
            )
            .await
            .expect("plain search");

        assert_eq!(
            blended, plain,
            "absent embeddings: fallback must be identical to today's output"
        );
    }
    /// A weakly-similar entity must NOT anchor assertion recall.
    ///
    /// The query vector is [1,0,0] and the entity vector [0.5, 0.866, 0] — a
    /// cosine of exactly 0.5, deliberately chosen to sit ABOVE the old 0.30
    /// floor and BELOW the current one. Under 0.30 this returned the linked
    /// assertion despite zero lexical overlap, which is how a nonsense query
    /// came back with four confident-looking hits on the live household space.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the original fixture, ownership, and assertion scope intact."
    )]
    async fn test_search_assertions_rejects_weak_semantic_anchor() {
        use std::sync::Arc;

        let storage = indexed_memory_storage().await;
        let fixture = crate::retrieval_test_support::QueryFixture::install(
            &storage,
            "default",
            vec![("zzzqqqxyzzyplugh", vec![1.0, 0.0, 0.0])],
        )
        .await;
        let repo = FixtureAssertions::new(storage.clone());
        let entity_repo = EntityRepository::new(storage.clone());

        let weak_id = RecordId::from_str("entity:00000000-0000-0000-0000-000000000901")
            .expect("valid weak id");
        let mut weak = create_test_entity(&weak_id.to_string(), "Unrelated Topic");
        weak.summary = Some("nothing to do with the query".to_string());
        let weak_hash =
            elephant_storage::entity_profile_embedding_repository::entity_input_hash(&weak);
        entity_repo.create(weak).await.expect("create weak entity");
        entity_repo
            .set_name_embedding(
                "default",
                &weak_id,
                &[0.5, 0.866, 0.0],
                &fixture.policy.model,
                &weak_hash,
            )
            .await
            .expect("store embedding");

        let mut assertion = create_test_assertion(
            &repo,
            "assertion:00000000-0000-0000-0000-000000000901",
            "Unrelated Topic",
            "observed_at",
            "Somewhere",
        )
        .await;
        assertion.subject_entity = Some(Link::new(weak_id.clone()));
        let assertion_id = assertion.base.id.clone();
        repo.update("default", &assertion_id, assertion)
            .await
            .expect("link assertion");

        let handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage);

        let response = fixture
            .run(handler.execute(
                &ctx,
                serde_json::json!({ "query": "zzzqqqxyzzyplugh", "limit": 10 }),
            ))
            .await
            .expect("tool response");
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");
        assert!(response.ok);
        let data = response.data.expect("tool data");
        assert!(
            data.items.is_empty(),
            "a nonsense query must return NOTHING, not the nearest neighbour; got {:?}",
            data.items
                .iter()
                .map(|a| a.subject_text.clone())
                .collect::<Vec<_>>()
        );
    }

    fn ranked_fixture_assertion(
        subject: &str,
        object: &str,
        status: ResolutionStatus,
        level: i32,
        created_at: chrono::DateTime<Utc>,
    ) -> Assertion {
        let mut base = BaseFields::new(
            RecordId::new_v4(TableName::Assertion),
            "default".to_string(),
            "tester".to_string(),
        );
        base.provenance = Provenance::default();
        base.subjects_state = SubjectsState::Complete;
        base.security.level = level;
        base.created_at = created_at;
        Assertion {
            base,
            subject_text: subject.to_string(),
            predicate_raw: "visits".to_string(),
            predicate_id: None,
            object_text: Some(object.to_string()),
            object_literal: None,
            evidence: EvidenceSpan {
                revision: Link::new(RecordId::new_v4(TableName::DocRevision)),
                node: None,
                start: 0,
                end: 1,
                quote_hash: "hash".to_string(),
            },
            source_event_time: None,
            observed_at: Utc::now(),
            asserted_at: Utc::now(),
            assertion_key: format!("ranked-{subject}-{object}"),
            resolution_status: status,
            resolution_method: None,
            resolution_confidence: None,
            retry_state: AssertionRetryState::default(),
            subject_entity: None,
            object_entity: None,
            confidence: 1.0,
            subject_entity_type: None,
            object_entity_type: None,
            significance: None,
            lifecycle_tier: "active".to_string(),
        }
    }

    /// Thirty candidates with different text scores, ties on score and on
    /// `created_at`, roots above the caller's clearance, unsupported passages
    /// (a cited source that does not exist), the wrong status and duplicate
    /// result keys, interleaved through the result order.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn ranked_fixture(storage: &StorageClient) {
        let fixtures = FixtureAssertions::new(storage.clone());
        let epoch = Utc::now();
        let objects = ["wonder rabbit hole", "wonder rabbit", "rabbit", "wonder"];
        for index in 0..30_i64 {
            let i = usize::try_from(index).unwrap();
            let subject = if i % 6 == 5 {
                "Alice".to_string()
            } else {
                format!("Person {}", i % 11)
            };
            let status = if i % 5 == 4 {
                ResolutionStatus::Pending
            } else {
                ResolutionStatus::Resolved
            };
            let level = if i % 7 == 6 { 5 } else { 0 };
            let created_at = epoch - chrono::Duration::minutes(index / 3);
            let assertion =
                ranked_fixture_assertion(&subject, objects[i % 4], status, level, created_at);
            let source = (i % 9 == 8).then(|| RecordId::new_v4(TableName::Source));
            fixtures
                .create_with_source(assertion, source)
                .await
                .unwrap();
        }
        // A denied duplicate that leads its key: it must not take the key from
        // the eligible representative after it.
        let leading = ranked_fixture_assertion(
            "Person 0",
            objects[0],
            ResolutionStatus::Resolved,
            5,
            epoch + chrono::Duration::minutes(5),
        );
        fixtures.create(leading).await.unwrap();
        // Visible duplicates of earlier result keys, older and newer.
        for (index, minutes) in [(0_usize, 7_i64), (1, -3), (2, 2), (4, 0)] {
            let subject = format!("Person {}", index % 11);
            let assertion = ranked_fixture_assertion(
                &subject,
                objects[index % 4],
                ResolutionStatus::Resolved,
                0,
                epoch - chrono::Duration::minutes(minutes),
            );
            fixtures.create(assertion).await.unwrap();
        }
    }

    async fn ranked_search(
        storage: &StorageClient,
        limit: usize,
        partial: Option<bool>,
    ) -> McpResult<SearchAssertionsOutput> {
        ranked_query(storage, "wonder rabbit hole", limit, partial, None).await
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn ranked_query(
        storage: &StorageClient,
        query: &str,
        limit: usize,
        partial: Option<bool>,
        attributed_to: Option<&str>,
    ) -> McpResult<SearchAssertionsOutput> {
        let handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage.clone());
        let mut params = serde_json::json!({
            "use_vector": false, "query": query, "status": "resolved", "limit": limit,
        });
        if let Some(partial) = partial {
            params["partial_validation"] = partial.into();
        }
        if let Some(attributed_to) = attributed_to {
            params["filters"] = serde_json::json!({ "attributed_to": attributed_to });
        }
        let response = handler.execute(&ctx, params).await?;
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(response).expect("decode response");
        Ok(response.data.expect("tool data"))
    }

    /// Early termination returns exactly the complete path's items, byte for
    /// byte, at every limit; `total` is exact unless it stopped early.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn early_stop_returns_the_complete_paths_items() {
        let storage = indexed_memory_storage().await;
        ranked_fixture(&storage).await;
        let everything = ranked_search(&storage, 100, None).await.unwrap();
        assert!(
            everything.total > 5,
            "fixture has visible matches: {}",
            everything.total
        );
        let mut stopped = 0;
        for attributed_to in [None, Some("child-a")] {
            for limit in 1..=everything.total + 2 {
                let complete =
                    ranked_query(&storage, "wonder rabbit hole", limit, None, attributed_to)
                        .await
                        .unwrap();
                let partial = ranked_query(
                    &storage,
                    "wonder rabbit hole",
                    limit,
                    Some(true),
                    attributed_to,
                )
                .await
                .unwrap();
                assert_eq!(
                    serde_json::to_value(&partial.items).unwrap(),
                    serde_json::to_value(&complete.items).unwrap(),
                    "limit {limit}"
                );
                assert_eq!(
                    (complete.total_exact, complete.partial_validation),
                    (None, None)
                );
                if partial.partial_validation == Some(true) {
                    stopped += 1;
                    assert_eq!(partial.total_exact, Some(false));
                    assert_eq!(partial.total, partial.items.len(), "limit {limit}");
                    // A lower bound: more matches may exist, never fewer.
                    assert!(limit <= complete.total, "limit {limit}");
                } else {
                    // Too few visible results: the complete path, byte for byte.
                    assert_eq!(
                        serde_json::to_value(&partial).unwrap(),
                        serde_json::to_value(&complete).unwrap(),
                        "limit {limit}"
                    );
                }
                // partial_validation: false is the default path.
                let explicit = ranked_query(
                    &storage,
                    "wonder rabbit hole",
                    limit,
                    Some(false),
                    attributed_to,
                )
                .await
                .unwrap();
                assert_eq!(
                    serde_json::to_value(&explicit).unwrap(),
                    serde_json::to_value(&complete).unwrap()
                );
            }
        }
        assert!(stopped > 0, "some limits stop early");
    }

    /// Fewer visible matches than `limit`: one pass over the text and status
    /// matches, never a second complete pass over every candidate, and the
    /// complete path's answer exactly.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn fewer_visible_than_limit_takes_one_pass_and_the_complete_answer() {
        let storage = indexed_memory_storage().await;
        ranked_fixture(&storage).await;
        for attributed_to in [None, Some("child-a")] {
            let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
            let before = projected();
            let complete = ranked_query(&storage, "wonder rabbit hole", 100, None, attributed_to)
                .await
                .unwrap();
            let complete_projected = projected() - before;
            assert!(complete.total < 100, "fewer visible than the limit");
            let before = projected();
            let partial = ranked_query(
                &storage,
                "wonder rabbit hole",
                100,
                Some(true),
                attributed_to,
            )
            .await
            .unwrap();
            let partial_projected = projected() - before;
            // Same total semantics: the count of visible deduplicated matches
            // the complete path reports for the same request.
            assert_eq!(partial.total, complete.total);
            assert_eq!(partial.total, partial.items.len());
            assert_eq!(
                (partial.total_exact, partial.partial_validation),
                (None, None)
            );
            assert_eq!(
                serde_json::to_value(&partial).unwrap(),
                serde_json::to_value(&complete).unwrap(),
                "the complete answer, exact total, no partial markers"
            );
            // The complete path projects every index candidate; the single
            // partial pass projects only text and status matches, once.
            assert!(
                partial_projected < complete_projected,
                "{partial_projected} < {complete_projected}"
            );
        }
    }

    /// An exhausted validation budget returns the leading results of the
    /// complete answer that were validated in time, marked, instead of
    /// running on into the read deadline.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn an_exhausted_validation_budget_returns_a_marked_prefix() {
        let storage = indexed_memory_storage().await;
        ranked_fixture(&storage).await;
        // The newest top-scoring matches are all hidden from this caller, so
        // the first batches find nothing visible (a child's view of a search).
        let fixtures = FixtureAssertions::new(storage.clone());
        for minute in 0..24_i64 {
            let hidden = ranked_fixture_assertion(
                &format!("Hidden {minute}"),
                "wonder rabbit hole",
                ResolutionStatus::Resolved,
                5,
                Utc::now() + chrono::Duration::minutes(minute + 1),
            );
            fixtures.create(hidden).await.unwrap();
        }
        let handler = SearchAssertionsHandler::new(storage.clone());
        let complete = ranked_query(&storage, "wonder rabbit hole", 100, None, None)
            .await
            .unwrap();
        let mut exhausted = 0;
        for limit in [3_usize, 5, 8, 12, 20, 40] {
            // A zero deadline leaves a zero budget: only the first batch runs.
            let ctx =
                read_assertion_ctx(storage.clone()).with_read_deadline(std::time::Duration::ZERO);
            let params = serde_json::json!({
                "use_vector": false, "query": "wonder rabbit hole", "status": "resolved",
                "limit": limit, "partial_validation": true,
            });
            let response: ToolResponse<SearchAssertionsOutput> =
                serde_json::from_value(handler.execute(&ctx, params).await.unwrap()).unwrap();
            let partial = response.data.unwrap();
            let expected: Vec<_> = complete.items.iter().take(partial.items.len()).collect();
            assert_eq!(
                serde_json::to_value(&partial.items).unwrap(),
                serde_json::to_value(&expected).unwrap(),
                "limit {limit}: a prefix of the complete answer"
            );
            if partial.items.len() < limit.min(complete.items.len()) {
                assert_eq!(
                    partial.validation_budget_exhausted,
                    Some(true),
                    "limit {limit}"
                );
                assert_eq!(partial.partial_validation, Some(true));
                assert_eq!(partial.total_exact, Some(false));
                assert_eq!(partial.total, partial.items.len());
                exhausted += 1;
            } else {
                assert_eq!(partial.validation_budget_exhausted, None, "limit {limit}");
            }
        }
        assert!(exhausted > 0, "some limit needs more than the first batch");
        assert!(
            exhausted < 6,
            "the first batch always runs: limit 40 covers every candidate"
        );
        // No budget pressure (no deadline: 20 s): never marked.
        let relaxed = ranked_query(&storage, "wonder rabbit hole", 5, Some(true), None)
            .await
            .unwrap();
        assert_eq!(relaxed.validation_budget_exhausted, None);
    }

    /// A mix of assertions for the list and literal-scan controls: every
    /// seventh carries `requires_action`, every fifth is pending, every
    /// fourth is hidden from the caller (level 5), the rest are visible.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture repository alive through every read."
    )]
    async fn list_fixture(storage: &StorageClient, count: i64) {
        let fixtures = FixtureAssertions::new(storage.clone());
        let epoch = Utc::now();
        for index in 0..count {
            let i = usize::try_from(index).unwrap();
            let status = if i % 5 == 4 {
                ResolutionStatus::Pending
            } else {
                ResolutionStatus::Resolved
            };
            let level = if i % 4 == 1 { 5 } else { 0 };
            let mut assertion = ranked_fixture_assertion(
                &format!("Thing {i}"),
                if i % 3 == 0 {
                    "rabbit hole"
                } else {
                    "nothing much"
                },
                status,
                level,
                epoch - chrono::Duration::minutes(index),
            );
            if i % 7 == 0 {
                assertion.predicate_raw = "requires_action".to_string();
            }
            fixtures.create(assertion).await.unwrap();
        }
    }

    /// `list_assertions` as it was before rows were filtered before
    /// projection: project every row of each page, then filter.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture repository alive through every read."
    )]
    async fn former_list(
        storage: &StorageClient,
        ctx: &ToolContext,
        params: serde_json::Value,
    ) -> (Vec<String>, Option<String>, bool) {
        let input: ListAssertionsInput = serde_json::from_value(params).unwrap();
        let repo = AssertionRepository::new(storage.clone());
        let page_limit = input.limit.min(100);
        let fetch_limit = page_limit.saturating_add(1);
        let mut scan_cursor = input
            .cursor
            .as_ref()
            .map(|cursor| parse_id(cursor, TableName::Assertion).unwrap());
        let mut filtered: Vec<Assertion> = Vec::new();
        loop {
            let items = repo
                .list("default", fetch_limit, scan_cursor.as_ref())
                .await
                .unwrap();
            if items.is_empty() {
                break;
            }
            let batch_len = items.len();
            scan_cursor = items.last().map(|a| a.base.id.clone());
            let items = crate::current_read::filter(ctx, items, "read:assertion")
                .await
                .unwrap();
            for assertion in items {
                if !assertion_matches_list_filter(&assertion, &input)
                    || is_source_inventory_metadata_assertion(&assertion)
                {
                    continue;
                }
                filtered.push(assertion);
                if filtered.len() > page_limit {
                    break;
                }
            }
            if filtered.len() > page_limit || batch_len < fetch_limit {
                break;
            }
        }
        let has_more = filtered.len() > page_limit;
        filtered.truncate(page_limit);
        let next_cursor = has_more
            .then(|| {
                filtered.last().map(|a| {
                    let id = a.base.id.to_string();
                    id.strip_prefix("assertion:")
                        .map_or_else(|| id.clone(), str::to_string)
                })
            })
            .flatten();
        (
            filtered.iter().map(|a| a.base.id.to_string()).collect(),
            next_cursor,
            has_more,
        )
    }

    /// The projections `list_assertions` needs: stored rows passing the list
    /// filters, page by page in id order, until `limit + 1` are visible.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture repository alive through every read."
    )]
    async fn expected_list_projections(
        storage: &StorageClient,
        ctx: &ToolContext,
        params: &serde_json::Value,
    ) -> usize {
        let input: ListAssertionsInput = serde_json::from_value(params.clone()).unwrap();
        let repo = AssertionRepository::new(storage.clone());
        let everything = repo.list("default", 10_000, None).await.unwrap();
        let visible: HashSet<String> =
            crate::current_read::filter(ctx, everything, "read:assertion")
                .await
                .unwrap()
                .iter()
                .map(|a| a.base.id.to_string())
                .collect();
        let page_limit = input.limit.min(100);
        let fetch_limit = page_limit + 1;
        let (mut cursor, mut found, mut projections) = (None::<RecordId>, 0, 0);
        loop {
            let page = repo
                .list("default", fetch_limit, cursor.as_ref())
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            let batch_len = page.len();
            cursor = page.last().map(|a| a.base.id.clone());
            for row in page {
                if !assertion_matches_list_filter(&row, &input)
                    || is_source_inventory_metadata_assertion(&row)
                {
                    continue;
                }
                if found > page_limit {
                    break;
                }
                projections += 1;
                if visible.contains(&row.base.id.to_string()) {
                    found += 1;
                }
            }
            if found > page_limit || batch_len < fetch_limit {
                break;
            }
        }
        projections
    }

    /// Filtering stored rows before projection lists exactly what projecting
    /// every row then filtering listed (items, order, cursor, `has_more`, also
    /// on the next page), and projects only rows that pass the filters, up to
    /// `limit + 1` visible ones. Projection never changes the filtered
    /// fields (an assertion is only kept or dropped), so no row's projected
    /// status can differ from its stored one.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn list_filters_stored_rows_before_projection_with_the_same_pages() {
        let storage = indexed_memory_storage().await;
        list_fixture(&storage, 90).await;
        let handler = ListAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage.clone());
        let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
        let mut fewer = 0;
        for filters in [
            serde_json::json!({ "predicate": "requires_action" }),
            serde_json::json!({ "status": "resolved" }),
            serde_json::json!({ "predicate": "requires_action", "status": "resolved" }),
            serde_json::json!({}),
        ] {
            for limit in [1_usize, 2, 3, 5, 20, 100] {
                let mut params = filters.clone();
                params["limit"] = limit.into();
                let before = projected();
                let expected = former_list(&storage, &ctx, params.clone()).await;
                let former_projected = projected() - before;
                let before = projected();
                let response: ToolResponse<ListAssertionsOutput> =
                    serde_json::from_value(handler.execute(&ctx, params.clone()).await.unwrap())
                        .unwrap();
                let now_projected = projected() - before;
                let output = response.data.unwrap();
                let got = (
                    output
                        .items
                        .iter()
                        .map(|a| a.base.id.to_string())
                        .collect::<Vec<_>>(),
                    output.next_cursor.clone(),
                    output.has_more,
                );
                assert_eq!(got, expected, "{params}");
                assert!(now_projected <= former_projected, "{params}");
                if now_projected < former_projected {
                    fewer += 1;
                }
                // Exactly the stored matches, in id order, up to and including
                // the (limit + 1)th visible one on the page that reaches it.
                assert_eq!(
                    now_projected,
                    expected_list_projections(&storage, &ctx, &params).await,
                    "{params}"
                );
                // The next page is the same too.
                if let Some(cursor) = output.next_cursor {
                    params["cursor"] = cursor.into();
                    let expected = former_list(&storage, &ctx, params.clone()).await;
                    let response: ToolResponse<ListAssertionsOutput> = serde_json::from_value(
                        handler.execute(&ctx, params.clone()).await.unwrap(),
                    )
                    .unwrap();
                    let output = response.data.unwrap();
                    let got = (
                        output
                            .items
                            .iter()
                            .map(|a| a.base.id.to_string())
                            .collect::<Vec<_>>(),
                        output.next_cursor,
                        output.has_more,
                    );
                    assert_eq!(got, expected, "next page of {params}");
                }
            }
        }
        assert!(fewer > 0, "selective filters project fewer rows");
        // A selective predicate projects only its own stored matches.
        let before = projected();
        let _ = handler
            .execute(
                &ctx,
                serde_json::json!({ "predicate": "requires_action", "limit": 100 }),
            )
            .await
            .unwrap();
        assert_eq!(projected() - before, 13, "the 13 requires_action rows only");
    }

    /// A digit query scans the table; under partial validation the scan
    /// projects only stored rows whose text and status match, and returns the
    /// complete path's answer exactly.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn digit_query_scan_projects_only_stored_matches() {
        let storage = indexed_memory_storage().await;
        list_fixture(&storage, 90).await;
        let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
        for limit in [1_usize, 3, 50] {
            let before = projected();
            let complete = ranked_query(&storage, "rabbit 42", limit, None, None)
                .await
                .unwrap();
            let complete_projected = projected() - before;
            let before = projected();
            let partial = ranked_query(&storage, "rabbit 42", limit, Some(true), None)
                .await
                .unwrap();
            let partial_projected = projected() - before;
            assert_eq!(
                serde_json::to_value(&partial).unwrap(),
                serde_json::to_value(&complete).unwrap(),
                "limit {limit}"
            );
            assert!(
                partial_projected < complete_projected,
                "limit {limit}: {partial_projected} < {complete_projected}"
            );
        }
    }

    /// Under partial validation a digit query projects exactly the stored text
    /// and status matches: those of the index page, then those of the scanned
    /// rows not already taken. Nothing else is projected, and the output equals
    /// the complete path.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn a_digit_query_projects_exactly_the_stored_matches() {
        let storage = indexed_memory_storage().await;
        list_fixture(&storage, 90).await;
        let ctx = read_assertion_ctx(storage.clone());
        let query = "rabbit 42";
        let query_lower = query.to_lowercase();
        let terms = assertion_search_terms(&query_lower);
        let matches = |assertion: &Assertion| {
            search_assertion_score_if_match(assertion, &query_lower, &terms).is_some()
                && assertion_matches_search_status(assertion, Some("resolved"))
        };
        let repo = AssertionRepository::new(storage.clone());
        let index = repo
            .search(
                &SearchCriteria::new()
                    .with_query(query)
                    .with_space_id("default".to_string())
                    .with_limit(MAX_INDEX_CANDIDATES)
                    .without_total(),
            )
            .await
            .unwrap()
            .results;
        let everything = repo.list("default", 10_000, None).await.unwrap();
        let visible: HashSet<String> =
            crate::current_read::filter(&ctx, everything.clone(), "read:assertion")
                .await
                .unwrap()
                .iter()
                .map(|a| a.base.id.to_string())
                .collect();
        let index_matches: Vec<String> = index
            .iter()
            .filter(|a| matches(a))
            .map(|a| a.base.id.to_string())
            .collect();
        let taken: HashSet<&String> = index_matches
            .iter()
            .filter(|id| visible.contains(*id))
            .collect();
        let scan_matches = everything
            .iter()
            .filter(|a| matches(a) && !taken.contains(&a.base.id.to_string()))
            .count();
        let expected = index_matches.len() + scan_matches;
        let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
        let before = projected();
        let partial = ranked_query(&storage, query, 3, Some(true), None)
            .await
            .unwrap();
        assert_eq!(projected() - before, expected);
        let complete = ranked_query(&storage, query, 3, None, None).await.unwrap();
        assert_eq!(
            serde_json::to_value(&partial).unwrap(),
            serde_json::to_value(&complete).unwrap()
        );
    }

    /// The budget bounds a digit read: checked before every projection of the
    /// index pass and the scan (the first one always runs), it returns a
    /// marked result instead of running on into the read deadline.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn the_budget_bounds_a_digit_read_before_the_deadline() {
        let storage = indexed_memory_storage().await;
        list_fixture(&storage, 90).await;
        let complete = ranked_query(&storage, "rabbit 42", 100, None, None)
            .await
            .unwrap();
        let all: HashSet<String> = complete
            .items
            .iter()
            .map(|a| a.base.id.to_string())
            .collect();
        let handler = SearchAssertionsHandler::new(storage.clone());
        let ctx = read_assertion_ctx(storage.clone()).with_read_deadline(std::time::Duration::ZERO);
        let projected = || crate::current_read::PROJECTED.with(std::cell::Cell::get);
        let before = projected();
        let response: ToolResponse<SearchAssertionsOutput> = serde_json::from_value(
            handler
                .execute(
                    &ctx,
                    serde_json::json!({
                        "use_vector": false, "query": "rabbit 42", "status": "resolved",
                        "limit": 3, "partial_validation": true,
                    }),
                )
                .await
                .unwrap(),
        )
        .unwrap();
        // One projection, then the exhausted budget stops the index pass and
        // the scan never starts.
        assert_eq!(projected() - before, 1);
        let cut = response.data.unwrap();
        assert_eq!(cut.validation_budget_exhausted, Some(true));
        assert_eq!(cut.partial_validation, Some(true));
        assert_eq!(cut.total_exact, Some(false));
        assert!(cut
            .items
            .iter()
            .all(|a| all.contains(&a.base.id.to_string())));
    }

    /// The validation budget also bounds a digit query's scan: checked between
    /// batches, it returns the matches found so far, marked.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn the_budget_cuts_a_digit_query_scan_between_batches() {
        let storage = indexed_memory_storage().await;
        list_fixture(&storage, 90).await;
        let complete = ranked_query(&storage, "rabbit 42", 100, None, None)
            .await
            .unwrap();
        let handler = SearchAssertionsHandler::new(storage.clone()).with_scan_batch(10);
        let params = serde_json::json!({
            "use_vector": false, "query": "rabbit 42", "status": "resolved",
            "limit": 100, "partial_validation": true,
        });
        let ctx = read_assertion_ctx(storage.clone()).with_read_deadline(std::time::Duration::ZERO);
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(handler.execute(&ctx, params.clone()).await.unwrap()).unwrap();
        let cut = response.data.unwrap();
        assert_eq!(cut.validation_budget_exhausted, Some(true));
        assert_eq!(cut.partial_validation, Some(true));
        assert_eq!(cut.total_exact, Some(false));
        let all: HashSet<String> = complete
            .items
            .iter()
            .map(|a| a.base.id.to_string())
            .collect();
        assert!(cut
            .items
            .iter()
            .all(|a| all.contains(&a.base.id.to_string())));
        // Without budget pressure the small batches change nothing.
        let ctx = read_assertion_ctx(storage.clone());
        let response: ToolResponse<SearchAssertionsOutput> =
            serde_json::from_value(handler.execute(&ctx, params).await.unwrap()).unwrap();
        let relaxed = response.data.unwrap();
        assert_eq!(relaxed.validation_budget_exhausted, None);
        assert_eq!(
            serde_json::to_value(&relaxed.items).unwrap(),
            serde_json::to_value(&complete.items).unwrap()
        );
    }

    /// Literal-shaped queries and a failed index search take the complete path
    /// under partial validation too.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn partial_validation_keeps_the_literal_and_index_failure_paths() {
        let storage = indexed_memory_storage().await;
        ranked_fixture(&storage).await;
        for limit in [1, 3, 50] {
            let complete = ranked_query(&storage, "rabbit 42", limit, None, None)
                .await
                .unwrap();
            let partial = ranked_query(&storage, "rabbit 42", limit, Some(true), None)
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(&partial).unwrap(),
                serde_json::to_value(&complete).unwrap()
            );
        }
        // No search index: the repository search fails and both scan.
        let unindexed = StorageClient::new_memory().await.unwrap();
        unindexed
            .query_checked(concat!(
                include_str!("../../../migrations/sql/031_source_publication.surql"),
                "\n",
                include_str!("../../../migrations/sql/046_source_support_index_fence.surql")
            ))
            .await
            .unwrap();
        ranked_fixture(&unindexed).await;
        for limit in [1, 3, 50] {
            let complete = ranked_search(&unindexed, limit, None).await.unwrap();
            let partial = ranked_search(&unindexed, limit, Some(true)).await.unwrap();
            assert!(!complete.items.is_empty());
            assert_eq!(
                serde_json::to_value(&partial).unwrap(),
                serde_json::to_value(&complete).unwrap()
            );
        }
    }

    /// A source observed while evaluating the result prefix fails the response
    /// fence on both paths. A source cited only by a candidate after the
    /// stopping point, or only by a status non-match, is never read by the
    /// early path: since R-A18 B3 the fence rechecks what a read observed
    /// instead of refusing on the moved space epoch alone, so deleting that
    /// source leaves the early path's result standing. Its prefix does not
    /// depend on the source; it is the read a moment earlier.
    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the fixture stores and handlers alive through every comparison."
    )]
    async fn fence_failures_in_the_evaluated_prefix_fail_both_paths() {
        // (object, status, limit, partial path fails too):
        // - top of the result order, evaluated: both fail;
        // - weakest match, after the stopping point: never read by the early
        //   path, which stands;
        // - a status non-match with too few visible results: the single
        //   partial pass never projects a non-match (it cannot be a result),
        //   and stands too.
        for (sourced_object, status, limit, expect_early_error) in [
            ("wonder rabbit hole", ResolutionStatus::Resolved, 3, true),
            ("hole", ResolutionStatus::Resolved, 3, false),
            ("wonder rabbit hole", ResolutionStatus::Pending, 100, false),
        ] {
            for partial in [None, Some(true)] {
                let storage = indexed_memory_storage().await;
                ranked_fixture(&storage).await;
                let source = elephant_storage::Repository::create(
                    &elephant_storage::SourceRepository::new(storage.clone()),
                    elephant_types::records::Source::new(
                        BaseFields::new(
                            RecordId::new_v4(TableName::Source),
                            "default".to_string(),
                            "tester".to_string(),
                        ),
                        elephant_types::records::SourceType::Manual,
                        "fenced".to_string(),
                    ),
                )
                .await
                .unwrap();
                // Newest of the top-scoring ties, so first in result order;
                // or the weakest match, so after any early stopping point.
                let sourced = ranked_fixture_assertion(
                    "Sourced",
                    sourced_object,
                    status,
                    0,
                    Utc::now() + chrono::Duration::minutes(1),
                );
                FixtureAssertions::new(storage.clone())
                    .create_with_source(sourced, Some(source.base.id.clone()))
                    .await
                    .unwrap();
                let storage_ref = &storage;
                let source_id = source.base.id.clone();
                let outcome = Box::pin(elephant_storage::read_eligibility::with_read_fence(
                    storage.clone(),
                    async move {
                        let output = ranked_search(storage_ref, limit, partial).await;
                        elephant_storage::SourceRepository::new(storage_ref.clone())
                            .delete("default", &source_id)
                            .await
                            .unwrap();
                        output
                    },
                ))
                .await;
                let failed = outcome.is_err() || outcome.as_ref().is_ok_and(Result::is_err);
                let expected = partial.is_none() || expect_early_error;
                assert_eq!(failed, expected, "{sourced_object} partial={partial:?}");
            }
        }
    }
}
