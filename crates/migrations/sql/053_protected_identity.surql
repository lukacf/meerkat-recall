-- Private human decisions reference two entity records. Erasure of either
-- endpoint must cover the protected record and prohibit later reintroduction.
DEFINE TABLE IF NOT EXISTS canonical_human_identity_pair SCHEMALESS;
DEFINE EVENT IF NOT EXISTS recall_erased_reference ON TABLE canonical_human_identity_pair WHEN true THEN {
    IF $event = 'DELETE' {
        fn::recall_reference_guard($before, false);
    } ELSE {
        fn::recall_reference_guard($after, true);
        IF $event='UPDATE' AND $before.space_id != $after.space_id {
            fn::recall_reference_guard($before, false);
        };
    };
};
