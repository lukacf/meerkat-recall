-- Reverse reference index for the indexed finalize closure.
--
-- Mode-gated, NOT part of apply_schema: storage installs this file and the
-- per-table `reference_targets_index` events only when RECALL_FINALIZE_CLOSURE
-- is `shadow` or `indexed`, and removes the tables and events in `scan` mode
-- (the default), so scan mode writes exactly as before.
--
-- Privacy: every stored target is a keyed HMAC-SHA256 computed by
-- recall::reference_targets under the erasure journal's private 32-byte
-- reference key, the journal identity and the space, with the same keying
-- discipline as the erasure fence and a domain separate from identity tokens.
-- No plaintext reference key, referenced UUID, record key or payload text is
-- stored. The only identity kept is the indexed row's own record link (`row`),
-- which exists only while that row does: physical erasure deletes it in the
-- purge transaction and the maintenance sweep collects it after an ordinary
-- delete. Rows carry their payload row's `space_id`, so physical erasure's
-- native history treats each version like any scoped row (a version naming an
-- erased row is erased); the lifecycle inventory skips these tables by name.
-- The tables, the version-named indexes and the per-table events are
-- installed by storage (reference_targets.rs), which ties index names to the
-- target format version: IF NOT EXISTS would hide a changed definition.

-- Called by each covered table's event and by the rebuild. An UPDATE writes
-- only when the target set changed (most updates leave references alone). A
-- CREATE and the rebuild always write: a re-created row whose old target row
-- survives must still write that key, so it conflicts with a concurrent
-- maintenance delete of the "stale" row instead of silently losing it.
-- Ordinary deletes leave the row for the maintenance sweep. Without private
-- custody bindings the row is indexed as incomplete, which the closure always
-- reads.
DEFINE FUNCTION OVERWRITE fn::recall_reference_targets_write($postimage: object, $always: bool) {
    LET $space = $postimage.space_id;
    IF !type::is::string($space) OR $space = '' { RETURN NONE; };
    LET $id = type::thing('erasure_reference_targets', <string>$postimage.id);
    LET $computed = IF $__recall_reference_key = NONE OR $__recall_journal_identity = NONE THEN { targets: [], complete: false } ELSE recall::reference_targets($__recall_journal_identity, $space, $__recall_reference_key, ["entity", "rel", "doc", "media_asset", "doc_chunk", "chunk_embedding", "entity_identity_key", "system_event", "event", "source", "audit_log", "id_map", "identity_candidate", "rel_evidence", "entity_merge", "space_config", "doc_revision", "doc_node", "assertion", "attribute", "work_item", "work_item_archive", "work_edge", "work_run", "work_run_archive", "work_artifact", "work_deadletter", "predicate_registry", "predicate_alias", "conflict_group", "truth_slot", "ingest_decision", "cost_ledger_daily", "freshness", "reprocess_job", "knowledge_view", "knowledge_view_revision", "knowledge_view_definition", "knowledge_view_dependency", "source_watch", "source_watch_check"], $postimage) END;
    LET $existing = SELECT * FROM ONLY $id;
    IF $always OR $existing = NONE OR $existing.space_id != $space OR $existing.complete != $computed.complete OR $existing.targets != $computed.targets {
        UPSERT $id CONTENT { row: $postimage.id, space_id: $space, targets: $computed.targets, complete: $computed.complete, written_at: time::now() };
    };
    RETURN NONE;
};
