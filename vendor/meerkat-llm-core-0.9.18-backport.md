# Meerkat LLM core 0.9.18: provider HTTP clients never resend transparently

Recall pins this copy through the root `[patch.crates-io]` table. It changes
one function: the provider HTTP client that every Meerkat adapter builds for
a request without a prepared operation check no longer repeats a request on
its own.

## Provenance

- Registry package: `meerkat-llm-core` 0.9.18.
- Archive SHA-256: `6ac53d4c0138bdca7986181d5e165bad63d506c68a145cd9e62731e45919ad45`
  (the value recorded in [the provider record](meerkat-provider-upstream.json)).
- Upstream revision from `.cargo_vcs_info.json`:
  `6bf88f7f4ad3069c2dbda7c9bd5f8646446b36fe`, path `crates/meerkat-llm-core`.
- Repository: <https://github.com/lukacf/meerkat>.
- All 24 original archive files are retained, including `LICENSE-MIT` and
  `LICENSE-APACHE`. Original file digests are recorded in
  [the checksum manifest](meerkat-llm-core-0.9.18-upstream-sha256.json).
- Changed upstream file: `src/http.rs`. Nothing is added or removed.
- The complete source delta is recorded in
  [the backport patch](meerkat-llm-core-0.9.18-backport.patch).
- The other Meerkat crates (`meerkat`, `meerkat-core`, `meerkat-openai`,
  `meerkat-anthropic`, `meerkat-gemini`, `meerkat-copilot` and the rest) stay
  unmodified registry dependencies at 0.9.18 and resolve this copy as their
  `meerkat-llm-core`.

## Failure and repair

Recall's governed provider client authorizes and meters each provider call
and hands the request to the adapter's `stream` entry point. The adapters
select their checked HTTP client only for a request that carries a prepared
operation check; Recall's requests carry none, so the ordinary client is
used. Upstream `build_checked_http_client_for_base_url` disables redirects
and `reqwest`'s transparent retries. Upstream `build_http_client_for_base_url`,
which builds the ordinary client of the OpenAI, Anthropic and Gemini
adapters, disables redirects only and keeps `reqwest`'s default retry
policy. With HTTP/2 enabled (Recall's `reqwest` 0.12.28 build enables it),
that policy resends a request up to twice when the peer answers
`RST_STREAM(REFUSED_STREAM)` or a graceful `GOAWAY`. The resend happens below
the SDK's retry policy and its retry events and below Recall's authorization
callback: one authorized, metered provider call can be more than one physical
request, and a documented limit on physical requests cannot be kept.

`build_http_client_for_base_url` now also sets `reqwest::retry::never()` on
native targets, as the checked builder does. A refused request is returned to
the caller as the transport error it is; the SDK's own retry policy, which is
visible, bounded and counted, decides whether it is sent again.

No other behavior changes: redirects, proxy selection, timeouts, pooling and
the wasm32 path are as upstream.

## Scope

Every provider HTTP client that a Meerkat adapter builds through this
function in the Recall process: extraction, support verification,
summarization and resolution, on all three adapters. Clients that other
crates build for themselves (OAuth helpers, the Copilot runtime, MCP) are not
touched.

The effect is the same for every caller of the ordinary client, not only for
verification: a transient transport refusal that `reqwest` used to absorb
with a silent resend is now an error of that call. For an agent run it
reaches the SDK's retry policy, where it is announced, bounded and, for a
correlated verifier request, charged to the batch's allowance. A caller
without a retry policy of its own sees the failure.

## Evidence

`crates/pipeline/src/provider_http_policy_tests.rs` drives both public
builder functions against a local cleartext HTTP/2 peer that refuses the
first stream and would answer a second one. Before this change the ordinary
client delivered two streams and the call succeeded; with it, both clients
deliver exactly one stream and the call fails.

Not established by that test: TLS and ALPN negotiation with a real provider,
and which builder an adapter instance selects (a property of the adapter
sources, `meerkat-openai` `client.rs:1121`, `meerkat-anthropic`
`client.rs:257`, `meerkat-gemini` `client.rs:331` at 0.9.18).

## Removal

Drop this copy when Recall moves to a Meerkat release whose ordinary provider
client disables transparent retries, or which lets the caller select the
checked client.
