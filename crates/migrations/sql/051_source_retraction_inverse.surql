-- Exact inverse of a source retraction, one row per change it made, keyed by
-- the retracted publication. Read only by the restore that consumes it; never
-- a read surface or a lifecycle closure input. Erasure of the source (or of
-- anything a row copies) and the retention period remove it.
DEFINE TABLE IF NOT EXISTS source_retraction_inverse SCHEMALESS;
DEFINE INDEX IF NOT EXISTS source_retraction_inverse_publication ON source_retraction_inverse FIELDS space_id,operation_id;
DEFINE INDEX IF NOT EXISTS source_retraction_inverse_source ON source_retraction_inverse FIELDS space_id,source_id;
REMOVE EVENT IF EXISTS recall_erased_reference ON TABLE source_retraction_inverse;
DEFINE EVENT OVERWRITE erased_reference_fence ON TABLE source_retraction_inverse
WHEN $event IN ['CREATE','UPDATE','DELETE'] THEN {
    IF $event='DELETE' { fn::recall_reference_guard($before,false); } ELSE {
        fn::recall_reference_guard($after,true);
        IF $event='UPDATE' AND $before.space_id!=$after.space_id { fn::recall_reference_guard($before,false); };
    };
};

-- Each erasure reservation's pre-reservation head and prior operation, so a
-- purge the planner refuses after the reservation releases it exactly
-- (payload-free; deleted by the release or by the completed purge).
DEFINE TABLE IF NOT EXISTS source_erasure_release SCHEMALESS;
