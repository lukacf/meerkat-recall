# Maintenance baseline proof and read-only reindex planning

These opt-in interfaces preserve the default migration/reindex behavior. A proof or plan does not authorize provider use, grant coverage, activate a profile, or establish consumer acceptance.

## Complete native companions at S0 and S1

`data-migrate` with a preservation plan, and `data-migrate-delta`, accept all three options together:

```
--native-baseline-proof /absolute/private/new-proof.jsonl
--native-baseline-proof-limits /absolute/private/limits.json
--native-baseline-proof-seconds 1800
```

The limits object has positive `rows`, `tables`, `value_nodes`, `row_value_nodes`, `output_bytes`, `ledger_bytes` and `page_rows` (1–256). Select finite budgets for the whole population; exceeding any budget refuses the complete proof and retains the partial create-only output. Counts are not truncation requests. Page and per-row budgets bound application working sets; the owner must also enforce the selected whole-process RSS, disk and invocation bounds because native decoding and database work precede tagged-value accounting. Aggregate row/byte limits are selectable for large populations. The single monotonic deadline begins before preflight/target connection and is not reset per table/page; it cannot extend the outer operation's deadline.

The output must have an absolute non-aliased private parent and be absent. It is opened exclusively with mode 0600 and no-follow semantics. The immutable closed SQLite ledger is read-only, hash-bound and checked for custody and sidecars before and after capture. The storage receipt binds the full output hash, full native inventory hash, ledger and bindings hashes, table/row counts, canonical epoch and durability-journal identity.

Capture requires an exclusive maintenance lease and a real local native background pause gate. Embedded and remote backends without that gate refuse the request. Every actual table, including empty tables and `source_erasure_membership`, is included. Each native payload is losslessly tagged using the same type adapter as snapshot inspection, preserving UUID/string domains, numeric types and floating-point bits. The receipt describes `exclusive_local_native_pause_before_outer_persist`: it is a capture point, not an independent post-close database census. The pause ends before the existing outer persist/marker-clear/close path; a later sealed delta still validates its complete current baseline before mutation.

Request S0 and S1 companions within their respective migration operations, before service/bootstrap work. Compare the complete table domains and exact records, binding only the compiled delta's explicit native effects and retaining old versions and unrelated originals. Observation effects after S1 require separate exact accounting; ordinary snapshot export omits a private membership table and cannot substitute for the companion. A recovered/no-op completion cannot manufacture a newly requested S1 proof. Full proofs contain private source payloads and IDs; return only separately reviewed safe receipts.

## Read-only eligible population and key plan

MCP `plan_embedding_reindex` and HTTP `POST /v1/spaces/{space}/processing/reindex/plan` share the same handler. Supply `space_id`, the current `expected_processing_generation`, an existing configured `target_profile_id`, `plan_seconds` (1–3600), and `plan_limits` with positive `rows`, `input_bytes`, `inventory_bytes`, and `page_rows` (1–256).

The principal must select the same space, have `read:space_config`, explicit `manage:provider` (wildcard alone does not supply it), and pass record/security authorization for the configuration, each candidate and every dependency. A denied dependency refuses the whole plan; counts never silently omit denied population. Doc, DocRevision and DocNode inputs/dependencies require the existing `read:doc:raw` capability; invented `read:doc_node`/`read:doc_revision` scopes and document metadata access do not substitute. Entity, Source, Assertion, Event and Rel use their established public read scopes. An unsupported dependency kind refuses the whole plan. Existing status-read privileges are unchanged.

The planner and the real reindex processor share eligibility and exact text construction; actual writers and the planner share destination-key derivation. The planner does not resolve a provider, initialize vector indexes/DDL, enqueue work, mutate configuration, restart progress or write vectors. It streams a private inventory of IDs, input SHA256/lengths and exact backend-specific keys with occupancy. Two complete scans share one deadline and must agree, with exact configuration, canonical epoch and per-page dependency checks. No full-population vector is retained in memory. A private sink is incomplete until success; the public adapter discards it and returns only a fully authorized summary. Occupancy is an observation, not a reservation, collision-free grant, vector-quality certificate or profile activation.

## Refuse generation drift before restarting

`reindex-continue` accepts `--expected-content-generation N` in addition to its exact configuration/reindex identities. Every invocation checks both pending content generation and the current index generation against N before the existing automatic-restart/provider/progress path. The ordinary continuation without this option retains its behavior. Configuration, target and attempt fences remain in force. This opt-in prevents this invocation from automatically restarting; a global zero-restart requirement additionally needs exclusive queue/worker/writer custody. A later concurrent mutation can still make the existing commit fences refuse work.

## Paired historical defaults

Paired preservation accepts omitted schema-declared Entity/Source defaults in the supported typed projection while retaining the exact original lexical source row. Explicit supplied values, types, nulls, deletion state, security and subject order/duplicates remain significant. Ordinary strict import is unchanged. Nullable fields accept null where the schema permits it; unknown-field changes and invalid nonnullable values are not normalized away.
