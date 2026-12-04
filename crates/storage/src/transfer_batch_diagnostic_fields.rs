//! Fixed record-root field names. Nested open JSON never uses this list.

const AUDIT_LOG: &[&str] = &[
    "action",
    "actor",
    "record",
    "before",
    "after",
    "timestamp",
    "reason",
];

const COST_LEDGER_DAILY: &[&str] = &[
    "date",
    "mode",
    "worker_kind",
    "total_euros",
    "total_items",
    "total_tokens",
    "total_runs",
    "total_failures",
    "reserved_euros",
    "reconciled_euros",
];

const DOC: &[&str] = &[
    "title",
    "text",
    "sidecar_text",
    "source",
    "media_attachments",
    "rendition_key",
    "metadata",
];

const DOC_REVISION: &[&str] = &[
    "doc",
    "text",
    "text_hash",
    "renderer",
    "manifest",
    "supersedes",
    "status",
    "rendered_at",
];

const DOC_NODE: &[&str] = &[
    "revision",
    "role",
    "span",
    "node_key",
    "text",
    "parent",
    "position",
    "depth",
    "embedding_model",
    "collection",
];

const MEDIA_ASSET: &[&str] = &[
    "kind",
    "media_type",
    "storage_path",
    "size_bytes",
    "sha256",
    "payload_base64",
    "duration_ms",
    "label",
];

const ENTITY: &[&str] = &[
    "type",
    "display_name",
    "aliases",
    "summary",
    "handles",
    "identity_keys",
    "risk_level",
    "trust_level",
    "known_safe",
    "first_seen",
    "last_seen",
    "status",
    "redirect_to",
    "metadata",
    "name_embedding",
    "name_embedding_model",
    "name_embedding_text_hash",
    "name_embedding_dims",
];

const SOURCE: &[&str] = &[
    "type",
    "lifecycle_status",
    "current_ingest_mode",
    "latest_ingest_decision",
    "external_id",
    "uri",
    "path",
    "parent",
    "range",
    "timestamp",
    "author",
    "channel",
    "hash",
    "metadata",
];

const ENTITY_IDENTITY_KEY: &[&str] = &[
    "key",
    "entity",
    "confidence",
    "first_seen",
    "last_seen",
    "evidence",
    "status",
];

const IDENTITY_CANDIDATE: &[&str] = &[
    "entity_a",
    "entity_b",
    "signals",
    "confidence",
    "status",
    "proposed_by",
    "decided_by",
    "decided_at",
];

const ENTITY_MERGE: &[&str] = &[
    "from",
    "into",
    "strategy",
    "decided_by",
    "decided_at",
    "run_id",
];

const PREDICATE_REGISTRY: &[&str] = &[
    "predicate_id",
    "description",
    "status",
    "semantics",
    "semantics_status",
    "first_seen_at",
    "usage_count",
    "last_used_at",
];

const PREDICATE_ALIAS: &[&str] = &[
    "alias",
    "alias_type",
    "source_plugin",
    "confidence",
    "status",
    "scope",
    "predicate_id",
    "confidence_version",
    "usage_count",
];

const ASSERTION: &[&str] = &[
    "subject_text",
    "predicate_raw",
    "predicate_id",
    "object_text",
    "object_literal",
    "evidence",
    "source_event_time",
    "observed_at",
    "asserted_at",
    "assertion_key",
    "resolution_status",
    "resolution_method",
    "resolution_confidence",
    "retry_state",
    "subject_entity",
    "object_entity",
    "confidence",
    "subject_entity_type",
    "object_entity_type",
    "significance",
    "lifecycle_tier",
];

const ATTRIBUTE: &[&str] = &[
    "subject",
    "attr_type",
    "value",
    "status",
    "confidence",
    "validity_window",
    "evidence",
    "temporal_audit",
];

const REL: &[&str] = &[
    "in",
    "out",
    "rel_type",
    "status",
    "confidence",
    "validity_window",
    "evidence",
    "temporal_audit",
];

const CONFLICT_GROUP: &[&str] = &[
    "slot_key",
    "slot_type",
    "claim_ids",
    "resolved",
    "resolution_rationale",
    "detected_at",
    "resolved_at",
    "adjudicated_claim_set_hash",
    "adjudicated_at",
];

const TRUTH_SLOT: &[&str] = &[
    "slot_key",
    "slot_type",
    "subject_entity",
    "predicate_id",
    "current_values",
    "conflict_group",
    "confidence",
    "rationale",
    "semantics_version",
    "alias_version",
    "stale",
    "stale_reason",
    "computed_at",
    "security_hash",
];

const EVENT: &[&str] = &[
    "title",
    "summary",
    "status",
    "time_start",
    "time_end",
    "time_precision",
    "confidence",
    "time_confidence",
    "assertion_refs",
    "source_refs",
    "metadata",
];

const FRESHNESS: &[&str] = &[
    "target",
    "target_type",
    "decay_model",
    "score",
    "confidence",
    "rationale",
    "factors",
    "computed_at",
    "next_review_at",
    "demote",
    "demotion_threshold",
];

const REPROCESS_JOB: &[&str] = &[
    "name",
    "selection_criteria",
    "target_stages",
    "status",
    "progress",
    "priority",
    "budget_limit_euros",
    "max_sources_per_day",
    "started_at",
    "completed_at",
    "error",
    "reason",
];

const WORK_ITEM: &[&str] = &[
    "kind",
    "payload",
    "status",
    "priority",
    "idempotency_key",
    "attempts",
    "lease_expires_at",
    "leased_by",
    "run_after",
    "last_error",
];

const WORK_EDGE: &[&str] = &["from", "to", "edge_type"];

const WORK_RUN: &[&str] = &[
    "work_item",
    "attempt",
    "started_at",
    "completed_at",
    "success",
    "error",
    "metrics",
    "worker_id",
    "worker_version",
    "model_version",
    "prompt_id",
    "config_hash",
];

const WORK_ARTIFACT: &[&str] = &[
    "work_run",
    "artifact_type",
    "data",
    "status",
    "validation_errors",
    "validated_at",
    "committed_at",
];

const WORK_DEADLETTER: &[&str] = &[
    "work_item",
    "runs",
    "final_error",
    "deadlettered_at",
    "acknowledged",
    "notes",
];

const SYSTEM_EVENT: &[&str] = &["seq", "event_type", "payload"];

const INGEST_DECISION: &[&str] = &[
    "source",
    "decision",
    "reason_codes",
    "confidence",
    "estimated_cost",
    "cost_ledger_id",
    "budget_snapshot",
    "policy_version",
    "downgrade_reason",
    "original_mode",
];

const WORK_ITEM_ARCHIVE: &[&str] = &["original_id", "archived_at", "record"];

const WORK_RUN_ARCHIVE: &[&str] = &["original_id", "archived_at", "record"];

const SPACE_CONFIG: &[&str] = &[
    "embedding_provider",
    "embedding_model",
    "embedding_dims",
    "processing",
    "purpose",
    "skill",
];

const CHUNK_EMBEDDING: &[&str] = &["node", "model", "dims", "vector"];

pub(super) fn fields(table: &str) -> Option<&'static [&'static str]> {
    Some(match table {
        "audit_log" => AUDIT_LOG,
        "cost_ledger_daily" => COST_LEDGER_DAILY,
        "doc" => DOC,
        "doc_revision" => DOC_REVISION,
        "doc_node" => DOC_NODE,
        "media_asset" => MEDIA_ASSET,
        "entity" => ENTITY,
        "source" => SOURCE,
        "entity_identity_key" => ENTITY_IDENTITY_KEY,
        "identity_candidate" => IDENTITY_CANDIDATE,
        "entity_merge" => ENTITY_MERGE,
        "predicate_registry" => PREDICATE_REGISTRY,
        "predicate_alias" => PREDICATE_ALIAS,
        "assertion" => ASSERTION,
        "attribute" => ATTRIBUTE,
        "rel" => REL,
        "conflict_group" => CONFLICT_GROUP,
        "truth_slot" => TRUTH_SLOT,
        "event" => EVENT,
        "freshness" => FRESHNESS,
        "reprocess_job" => REPROCESS_JOB,
        "work_item" => WORK_ITEM,
        "work_edge" => WORK_EDGE,
        "work_run" => WORK_RUN,
        "work_artifact" => WORK_ARTIFACT,
        "work_deadletter" => WORK_DEADLETTER,
        "system_event" => SYSTEM_EVENT,
        "ingest_decision" => INGEST_DECISION,
        "work_item_archive" => WORK_ITEM_ARCHIVE,
        "work_run_archive" => WORK_RUN_ARCHIVE,
        "space_config" => SPACE_CONFIG,
        "chunk_embedding" => CHUNK_EMBEDDING,
        _ => return None,
    })
}
