# Changelog

All notable changes to Meerkat Recall will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.9.6] - 2027-01-01

### Fixed

- Keep records backed by a published historical import readable while a newer
  revision is pending or refused. A completed replacement, retraction or erasure
  still invalidates the old evidence.
- Remove retired evidence and unsupported values from truth slots and mark
  affected slots stale for recomputation.
- Stop retrying source replacements blocked by shared semantic references,
  changed support fingerprints or dependent sources. Resolve the underlying
  conflict before submitting the replacement again.
- Let predicate maintenance finish when a retired entry still owns its name.
  The retired predicate stays retired.
- Skip redundant checks on unmerged entity links in assertion searches without
  an attribution filter. Redirects and attribution still require readable entities.
- Match every search word across event titles and summaries in any order.
  Rank matches before paging, with recent and upcoming events first, older
  events newest first and undated events last.

### Upgrade

- This patch adds no schema migration. Restart paginated event searches after
  upgrading so that each page uses the new ordering.

## [0.9.5] - 2026-12-30

### Upgrade

- Back up the store, configuration and recovery journal together before upgrading.
  Run `meerkat-recall migrate` with the same configuration as `serve`.
  Migrations 053 and 054 add protected identity decisions and change tracking
  for household reads. Restore the matching backup to roll back.
- For a new offline import, run `migrate` after the last `data-migrate` or
  `data-migrate-delta` and before starting the server. This keeps runtime
  change tracking out of the sealed transfer inventory.
- For macOS launchd installations, set `ProcessType` to `Interactive` and
  reload the job at the next restart. The server checks for a scheduling
  limit at startup and logs how to check the process with `taskinfo`.

### Review and retrieval

- Record and withdraw owner decisions, review dated claims against their
  original sources, and distinguish scheduled events from cancellations,
  relayed warnings and standing facts.
- Review identity matches across independently published records. Human
  decisions take precedence over model advice. Grouped merges apply atomically.
- Export visible assertions in pages and recheck previously disclosed entity
  and assertion pages under the reader's current access.
- Retain distinct citations during deduplication. Filter and rank candidates
  before projecting large result pages, batch support reads and reuse verified
  reviews while their evidence and authorization remain current.

### Publication and recovery

- Reject NUL in source text before reserving an operation. Retain the prior
  publication when a replacement lacks evidence for shared records, report
  the cause and stop retrying deterministic refusals.
- Bound contention between staging and finalization, retain shared predicates
  on withdrawal and invalidate stale freshness projections.
- Reduce copying during embedded snapshots, recovery and maintenance. Walk
  nested reference values iteratively and support larger publication records.

### Dependencies

- Update the HTML sanitizer `ammonia` to 4.1.11 for RUSTSEC-2026-0716.
- Pin the Meerkat SDK to 0.9.40 and update `serde_json` to 1.0.157.
  Native provider clients now use the published `meerkat-llm-core` directly.
  Both client builders leave retries of refused HTTP/2 requests to the SDK.

### Extraction

- Set `PIPELINE_SUPPORT_EVIDENCE_CONTEXT=document` to let the verifier read
  the source revision alongside each quoted passage. The default is `quote`.
- Set `PIPELINE_UNSUPPORTED_CLAIMS=drop` to publish supported claims from a
  mixed proposal when the verifier has decided every claim. If it rejects every
  claim in the first proposal, the extractor gets one repair. The default is
  `reject`. Repair and publication use the original attempt's verification settings.
- Set `EVENT_PROJECTION_REQUIRE_EVIDENCE=1` to require a verified occurrence
  before creating a timeline event. Supported standing facts remain available
  as assertions. For sources that share a time zone, `PIPELINE_SOURCE_LOCAL_TIMEZONE`
  can supply the IANA zone for times written without an offset.
- To date a document, provide an RFC 3339 timestamp and set `timestamp_basis`
  to `authored`, `sent` or `published` on the same metadata record. Extraction
  keeps observation time and the reference for relative dates separate.

### Container image

- Include the patched reblessive, rmcp and rusqlite source trees, their
  backport notes and patches, and their upstream checksums in the runtime image.

### API and providers

- Keep managed source-inventory cursors valid across requests to the same listener.
- Support republication of a terminally failed direct intake as a new operation
  after checking the current source revision and write permissions.
- Accept `include_total: false` on entity and assertion searches. Unranked
  searches can stop after the next visible row. Ranked assertion searches
  can stop projecting results once the visible page and lookahead are known.
- Use the Copilot Responses dialect on the four supported GitHub
  Copilot API roots. Requests continue through the existing provider authorizer.

### Storage

- Skip embedding-table scans for logical replacement and retraction. Physical
  erasure continues to inspect the full inventory.
- Register the source retraction inverse schema. Add native keyed references
  and transactional cleanup for the optional reverse index. Scans are the default.
- Support an explicit legacy-policy declaration and a bounded read deadline for
  the routes documented in the deployment guide.
- Serialize source finalizers across spaces within a single process. Operators can
  opt into a per-plan reference memo for lifecycle scans.
- Restore native decision and commit receipt rows with their original value types.
- Add point lookups and request-local caching for support checks on reads.

### Native archives

- Package matching macOS arm64 crash symbols with the executable digest and
  image UUID. Offline macOS builds verify the cached static ONNX runtime.

### Fixes

- Await the managed local database connection's accepted work and shutdown after
  workers and API requests drain, before the Tokio runtime exits. Retain the
  original shutdown deadline and report incomplete database close as failure.

## [0.9.2] - 2026-11-26

- Native archives include the patched reblessive, RMCP and rusqlite sources,
  licenses, exact backport patches and upstream checksum records.

### Dependencies
- Exact-pin the Meerkat SDK family to 0.9.18 and retain Rust 1.97.0 across
  development, CI, and release builds. Refresh provider provenance and bundled
  license paths for the selected SDK release.
- Select patched `url` 2.5.9 and `zip` 9.0.5; document the retained `chrono`,
  `chrono-tz` and `humantime` maintenance advisories and their review deadline.
- Remove the `unsafe-libyaml` maintenance exception after Meerkat replaced its
  skill frontmatter parser with `serde-saphyr`.
- Update `ctutils` to 0.4.4 and Tokio to 1.53.3 for their published security
  fixes; document the retained Wasm timer's `pin-utils` maintenance exception.

### Fixes
- Keep all eligible semantic subjects in wiki plans, including topics about
  storage or evidence. Return the rejected plan and validation failure to the
  planner within its existing eight-attempt limit; incomplete plans still fail.
- Preserve supporting assertion authority and source provenance in the curated
  wiki demo claims, including unknown source subjects, and use the canonical
  evidence hash encoding before guarded planning.
- Allow truth maintenance to settle live replacement claims when the same batch
  includes already-retired claims whose assertions were also retired. Retain
  exact tombstone transaction guards and full evidence checks for live effects.
- Reject provider refusals, content filtering and context-window exhaustion
  before using buffered entity-resolution text or tool calls.
- Enable the bounded HTTP collector's byte-buffer dependency for client-only
  MCP builds, including the provisioned-model release test configuration.

### Authentication and data protection
- Add operator-managed RS256 bearer verification with a bounded public-only
  keyset, fixed issuer and audience, and shared HTTP/MCP verification. Existing
  grants and ABAC remain in force. Key rotation requires an explicit restart;
  this does not add OIDC discovery, hot reload or individual-token revocation.
- Redact MCP document sidecar text and media attachments without raw-read
  authority, consistently with the REST response policy.
- Bound non-streaming RMCP JSON and error response bodies, update bundled
  SQLite while retaining Recall's rusqlite API, and refresh HTML sanitizer,
  Rustix, ZIP and certificate-root security fixes.

### Runtime and ingestion
- Retain the pending-tree cleanup owner when an unfinished tree is cancelled,
  tie async drivers to the exclusive runner borrow, release operation-scoped
  journal locks explicitly, and avoid cloning complete rows in native reference
  checks. These repairs do not establish the cause of reported allocator aborts;
  the documented independent reblessive safety limits remain.
- Preserve native rows, vectors, lexical values and archive evidence during
  historical import and catch-up without historical model re-extraction.
  Bound queue producer lookups and retain strict public literal validation.
- Add immutable summary output/thinking policies, bounded incomplete-output
  fallbacks and updated model defaults while preserving explicit overrides.
- Suppress new timeline events from documents marked as internal review and
  preserve operator-rejected events during reprocessing. The projection hint
  grants no authority and does not remove existing events.

## [0.9.1] - 2026-10-15

### Deployment and diagnostics
- Select runtime TOML explicitly with `serve --config`, `migrate --config` or
  `ELEPHANT_CONFIG`; a missing or malformed selected file fails without fallback.
- Diagnose worker MCP discovery and current named-space authority separately
  from process liveness, using existing token and grant checks.
- Prepare authenticated, digest-pinned Compose installations with persistent
  state and a paired SurrealDB server; promote qualified container archives to
  the canonical registry with explicit source and anonymous-pull checks.

### Bulk ingestion
- Inspect effective daily graph/retrieval limits, usage and reservation-aware
  headroom through an authorized, selected-space `GET /api/v1/budget`.
- Document complete-input `text-full-v2` profile selection, staged reindex
  activation and fresh revision/generation retries for terminal failed sources.
- Return typed oversized-input guidance without truncating or relabeling `text-v1`;
  retain complete-input segmentation and pooling in explicitly selected `text-full-v2`.
- Preserve safe typed extraction causes and actions in worker diagnostics and
  failed-run summaries without copying provider output into those diagnostics.
- Preserve typed per-source budget and missing-publication wait reasons, and
  increase the bounded worker transient retry default to 10 attempts.
- Persist duplicate-vector bitmap insertions and removals, and fix filtered HNSW
  candidate selection so foreign or deleted vectors do not consume eligible
  result slots. The paired server carries the same engine corrections.
- Document recovery from existing missing vector membership through original
  document intake with fresh revision/key and current-generation guards; an
  upgrade or redacted source GET response alone cannot restore missing members.

### Security
- Upgrade Rustls from 0.23.45 to 0.23.46 for RUSTSEC-2026-0346,
  RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349. Keep
  dependency auditing enabled and retain the exact Meerkat 0.9.0 SDK pins.

### CI reliability
- Use a conservative reader-prose path while preserving required check names,
  secret scanning, dependency auditing and reader-documentation validation.
- Cache the Cargo registry and build directories actually used by the repository
  wrapper, separated by feature/profile lane.
- Provision a checksum-pinned local model for the existing constructor-reuse
  regression instead of selecting it without its required fixture.

## [0.9.0] - 2026-10-14

### Meerkat 0.9 integration
- Exact-pin the published Meerkat 0.9.0 family and align Recall workspace and
  helper package versions to 0.9.0.
- Retire the three active provider HTTP backports in favor of upstream native
  redirect refusal and fail-closed client construction; preserve their historical
  source evidence and record the replacement registry checksums.

### Security and correctness
- Upgrade the Ammonia HTML sanitizer to 4.1.7. Retain the documented,
  advisory-specific `unsafe-libyaml` maintenance exception because the published
  Meerkat 0.9 SDK still depends on that unmaintained parser.
- Identity merge audit records retain the authorization restrictions of both
  the original and replacement identities, including subject references removed
  from the live row but preserved in the audit's before image.
- Scope secret-scanner fixture exceptions to both the reviewed exact value and
  its file path; different values in those paths remain subject to detection.

- Preserve original approved identity decisions across successive entity merges,
  including inherited restrictions in a single atomic merge plan.
- Pause native background writers during snapshot inventory and export so the
  captured records and exported history describe the same snapshot.

### Release tooling
- Include all six active patched dependency source trees in native and container
  distributions, including the Tokenizers and rav1e maintenance patches.
- Check helper manifest and lockfile version parity alongside Rust workspace
  packages, and require a single exact version across direct Meerkat SDK pins.

## [0.1.0] - 2026-10-13

### Runtime and licensing
- Governed Living Wiki generation, revision visibility, and durable cancellation.
- Indexed queue operations, bounded archival of terminal work history, and
  database execution deadlines to address growing-queue saturation.
- Direct budget-record reads and indexed daily ledger aggregation prevent
  budget checks from scanning the complete accounting history.
- Retention and retry transactions preserve acknowledged updates across the
  active/archive boundary. A pinned SurrealKV snapshot-publication backport
  fixes the corresponding in-process engine race; remote database servers
  require their own engine correction.
- Meerkat 0.8.51, current MCP/PDF dependencies, and stricter API authorization
  and ingestion error handling. This candidate keeps the six direct Meerkat
  family dependencies at exactly 0.8.51; it does not upgrade to a 0.9 platform
  or establish compatibility with a separately installed MobKit release.
- Dual licensing under MIT OR Apache-2.0.

### Security
- An explicitly empty `subject_allowlist` remains a restriction. Ordinary
  entity updates and batch upserts cannot change existing `Security`, `subjects`
  or `subjects_state` fields, and compare the complete authorized snapshot in
  the write to reject stale replacements.
- HTTP and MCP authentication share the token verifier and retain the verified
  legacy caller identity through dispatch. Operation-bound exchange verification
  remains separate groundwork; resource routes continue refusing exchange tokens.
- Multiword document and assertion text queries keep every term inside the
  selected space and soft-deletion filters, including their count queries.
- Assertion delete and restore routes check record write authorization.
  Restore also requires record read authorization before mutation because it
  returns the restored assertion; write-only callers cannot use it to read
  either active or deleted assertions.
- REST restore routes for documents, entities, relationships, sources, and
  timeline events, plus assertion resolution updates, now require record read
  authorization before returning existing content, in addition to write
  authorization.
- REST restores, MCP entity restore, and assertion-delete mutations compare
  the stored authorization fields and lifecycle against the authorized
  snapshot in the same write.
  Stale requests return a conflict without changing or returning the newer row.
- Assertion resolution writes only the resolution fields under the same guard,
  preserving a concurrent classification or subject restriction.
- Ordinary timeline updates cannot change `Security` fields, even when the
  caller can access both classifications. A concurrent security change causes
  a conflict instead of being overwritten by the update.
- Assertion search counts only authorized matching rows, including queries
  filtered by an entity link and requests continued with a cursor.
- Independent V1 restriction and protected dependency contracts preserve exact
  ceilings, unresolved contributors and source-local policy observations through
  ordinary derivation. Shared normalized vectors exercise this pure algebra;
  no active source, tool, provider or recipient boundary consumes it yet.
- Independent security contract compatibility negotiation refuses unknown
  versions, missing duties and profile downgrades against the shared Meerkat
  vectors. This prerequisite does not enable governed HTTP/MCP dispatch.
- Incoming MCP requests use only the caller's Authorization header; internal
  worker credentials no longer replace missing or restricted caller credentials.
- Authenticated server startup rejects missing or short signing secrets and
  unsupported JWT algorithms before starting workers or opening a listener.
- Authentication-free demos bind only to loopback.
- Secret scanning enables upstream detection rules, includes merge history, and
  limits fixture exceptions to their exact synthetic values and source paths.

### Release tooling
- The product and native command are Meerkat Recall and `meerkat-recall`.
  Archives retain an `elephant` executable alias for the 0.1 line; configuration,
  data and HTTP/MCP wire identifiers keep their existing spelling.
- `--version` identifies the package version. `status --require-ready` fails
  unless health and semantic ingestion are ready, with bounded HTTP requests
  and diagnostic JSON preserved on stdout.
- Snapshot migration preflight rejects any occupied target table, unverifiable
  metadata and unsupported source extensions before schema/data writes. Reports
  never overwrite existing files, and partial-copy failures remain explicit.
- Release candidates are built explicitly for Linux x86-64 and macOS ARM64
  with RocksDB and the default Meerkat extraction support.
- Candidate archives include license texts, source/build provenance, and flat
  checksum files; tags no longer trigger automatic binary publication.
- Releases are promoted from verified artifacts after source and checksum
  checks, preserving the exact executable selected for deployment.

### Added
- Managed runtime status and bootstrap surfaces on the default `/mcp` endpoint.
- Source-first ingestion with staged artifact validation/commit and downstream
  truth maintenance.
- MCP source-ingest tools: `ingest_source`, `ingest_source_simple`, and
  `batch_ingest_sources`.
- Embedded `elephant-db` snapshot import/export operations for local deployments.

### Changed
- Source-first ingest is the primary ontology flow for staged document/source
  ingestion.
- The active ingest/extraction path is
  `ingest source -> triage_source -> ingest_metadata -> validate_artifacts -> commit_artifacts -> upgrade_ingest_mode -> render_doc -> build_doc_tree -> plan_extraction -> extract_assertions -> validate_artifacts -> commit_artifacts -> outbox -> truth_maintenance`.
- `POST /v1/docs/ingest` now returns `source_id`, `lifecycle_status`,
  `current_ingest_mode`, and `work_item_id`.
- MCP `ingest_doc*` responses now include the persisted source link on returned
  docs.
- MCP document search filters no longer accept `content_type`; callers should
  use query/collection metadata instead.
- The legacy assertion-resolution worker path is removed from the active
  runtime and documented only as legacy/non-active behavior.

### Fixed
- Document paragraph and section spans preserve original byte offsets across
  LF and CRLF line endings, preventing misplaced evidence and UTF-8 slicing
  panics during document-tree construction.
- Fixed-size chunks and sentence-free fallback chunks keep UTF-8 characters
  intact at chunk and overlap boundaries while preserving complete coverage.
- Document semantic search uses partitioned vector candidates and blends
  lexical and semantic ranks. Assertion text search uses indexed candidates.
- Document semantic search loads vector-hit nodes, revisions, and documents
  by record ID instead of scanning their tables while assembling results.
- OpenAI embedding requests cap inputs at 24,000 characters, shorten inputs
  rejected for exceeding the model limit, and split batches rejected for their
  aggregate token count. Oversized inputs embed a prefix, not the entire text;
  stored source evidence remains intact.
- MCP entity search reuses vector snapshots per space and dimension for up to
  60 seconds and loads matching entity records in batches. Ranking can lag
  vector writes until refresh; current records still pass request authorization.
- Space ID mismatch in create handlers: body `space_id` is now overridden with
  the principal's space.

### Documentation
- Top-level docs now point readers to `docs/active-architecture.md` for active
  runtime behavior and `docs/non-active-catalog.md` for removed/planned surfaces.
- Public release docs clarify setup, contribution, security, and release
  validation expectations.

### Core capabilities
- Initial workspace structure
- Core crates: types, storage, policy, identity, pipeline, embeddings, mcp
- Unified `elephant` CLI and managed API/pipeline runtime
- Entity management and CRUD operations
- Relationship traversal
- Identity resolution and merge strategies
- Assertion storage with provenance tracking
- Document embedding pipeline
- ABAC-based policy enforcement
- MCP server integration
- Scenario-based testing framework
- SurrealDB integration with connection pooling

### Security
- JWT authentication
- Space-based tenant isolation
- Field-level redaction policies

[Unreleased]: https://github.com/lukacf/meerkat-recall/commits/main
