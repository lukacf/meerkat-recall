-- A bounded, transactional change log for household proof inputs. No
-- document content, record ids, decisions or caller data. A wrap or gap
-- beyond a reader's retained window requires a fresh proof.
DEFINE TABLE IF NOT EXISTS household_change SCHEMALESS;
DEFINE PARAM IF NOT EXISTS $recall_household_changes_v1 VALUE true;
DEFINE FUNCTION OVERWRITE fn::household_note($row: object) {
    LET $space = $row.space_id;
    IF !type::is::string($space) OR $space = '' { RETURN false; };
    LET $clock = type::thing('household_change', [$space, -1]);
    LET $prior = SELECT * FROM ONLY $clock;
    LET $next = ($prior.seq ?? 0) + 1;
    LET $generation = $prior.generation ?? <string>rand::uuid();
    UPSERT $clock SET space_id=$space, seq=$next, generation=$generation;
    LET $slot = type::thing('household_change', [$space, $next % 8192]);
    LET $kind = meta::tb($row.id);
    LET $key = IF $kind = 'source_effect_support' { <string>$row.record_id } ELSE { type::string($row.id) };
    UPSERT $slot SET space_id=$space, seq=$next, generation=$generation,
        kind=$kind, bucket=string::slice(crypto::sha256($key),0,8);
    RETURN true;
};

DEFINE EVENT OVERWRITE household_input ON TABLE entity WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE assertion WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE doc WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE doc_revision WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE doc_node WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_head WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_revision WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_operation WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_publication_manifest WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_publication_manifest_history WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_publication_completion WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_bundle_registration WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_revision_mapping WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_document_mapping WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_commit_receipt WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_decision_receipt WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE canonical_human_identity_pair WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id) {
            fn::household_note($before);
        };
    };
};
DEFINE EVENT OVERWRITE household_input ON TABLE source_effect_support WHEN true THEN {
    IF $event = 'DELETE' { fn::household_note($before); } ELSE {
        fn::household_note($after);
        IF $event = 'UPDATE' AND ($before.space_id != $after.space_id OR $before.id != $after.id OR $before.record_id != $after.record_id) {
            fn::household_note($before);
        };
    };
};
