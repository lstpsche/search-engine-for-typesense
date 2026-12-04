# Changelog

## 30.9.4

- Wake deferred PostgreSQL outbox drains when the notification throttle expires, even when no further
  notification arrives. Notification bursts do not postpone the pending wakeup.
- Preserve pending listener wakeups across reconnects and enqueue failures while keeping idle polling.
- Clarify listener fallback events and retry intervals, and restore autoloaded job constants after tests.

## 30.9.3

- Preserve tenant filters and scoped clients across searches and bulk writes. Reject ambiguous literals,
  use the joined collection’s field types, and keep bound values out of parser errors.
- Honor exact offsets, fetch one hit for `find_by`, and hydrate selected hits once. Typed multi-search
  reports individual errors while raw multi-search preserves the server response.
- Stop schema cutover on incomplete imports and retain both collections after an uncertain alias write.
  Conditional rollback requires an exclusive guard shared by all alias writers.
- Fence PostgreSQL outbox acknowledgements by the active claim. Drain and restart older workers during rollout.
  Partition workers update their own entry without reading the full run.
- Preserve mapped document IDs across STI, Rails autoloading and reload. Inline hosts can load Active Job later.

## 30.9.2

- Check recent event IDs during catch-up so a returning delivery target can discover new work
  while its saved position moves through older events. Collection quotas still apply.
- Read outbox checkpoints, delivery state and row locks directly from the database on every poll,
  including when Active Record query caching is enabled on Rails 6.1 and 7.0.

## 30.9.1

- Serialize PostgreSQL delivery discovery across schedulers and workers and check delivery membership
  by event and target. Hosts can enable checkpointed scans to bound discovery on large outboxes.
- Execute advisory locks and delivery cutover polls on the database when Rails query caching is enabled.

## 30.9.0

- Qualify geo/vector search and native caching against Typesense 30.2 while keeping the gem major
  version aligned with the Typesense major version.
- Expose model-level geo/vector query methods, preserve external hybrid weights and historical query
  boundaries, and sort the active vector query with Typesense's native distance token.
- Validate finite real vectors, declared field types/dimensions and integer options before execution.
  Preserve backend vector distance on flat, grouped and multi-search hits.
- Redact scientific-notation vector components and forward single/multi-search cache options through
  the Ruby SDK's request parameters.
- Preserve caller-owned history strings and IDs, reject invalid scalar conversions consistently, and
  mask malformed vector values. Align single-search adapters, telemetry and shell-quoted cURL previews
  with GET requests and URL cache controls.
- Keep stale-deletion estimates uncached so maintenance previews observe current documents.
- Add database-free query examples and isolated Typesense 30.2 integration checks, including scoped-key
  cache isolation and opt-in model-backed search. Upgrade older servers before using scoped-key caching.

## 30.8.24

- Adopt `{typesense_major}.{gem_minor}.{gem_patch}` versioning, omitting the Typesense minor component.
- Include the same runtime fixes as 30.1.8.24; no additional runtime behavior changes.

## 30.1.8.24

- Preserve caller transactions during PostgreSQL streaming by rejecting active transactions before opening a cursor.
  Apply statement timeouts inside the streaming transaction and restore connection settings on completion or failure.
- Synchronize both record creation and updates after commit, and propagate failed custom document identity calculations.
- Propagate parallel import worker failures and timeouts instead of returning successful summaries for incomplete imports.
- Execute ID-filtered queries through normal search materialization so text filters, selection, and memoization apply.
- Use native Typesense joins without incomplete client-side key lookups. Missing references and invalid search
  configurations now raise errors instead of returning empty results. Existing joins require valid server references.
- Allow upserts to omit server-generated embeddings and preserve boolean coercions that produce false.
- Correct generated models, documented declarations, and demo collection references and timestamp mappings.

## 30.1.8.23

- Run retained-physical alias rollbacks through the same cutover guard. Rollback accepts explicit destination
  and expected-current compare-and-swap targets, validates older retained physicals, and makes legacy retries a
  conservative no-op instead of toggling the alias forward again.
- Make row-trigger notification payloads constant per source table and collection so PostgreSQL folds repeated
  notifications from one transaction into one low-latency wakeup. Durable event identity remains in the outbox
  table, which continues to be the source of truth.
- Add `replace_search_engine_outbox_trigger_function` for forward migrations that only need to refresh generated
  function bodies, without dropping triggers or taking avoidable trigger DDL locks on source tables.
- Renew target-scoped delivery leases before every dependency-ordered collection group. Deliveries whose fenced
  lease cannot be renewed are never passed to a processor, so slow earlier groups cannot consume the lease budget
  of later groups in the same claim.
- Add opt-in `postgres_outbox.clear_cache_after_write` invalidation. Enabled hosts clear Typesense's server-side
  search cache before acknowledging each processed collection group; a clear failure keeps the group retryable.

No database migration is added by this release. Existing PostgreSQL outbox delivery/slot migrations remain
compatible.

## 30.1.8.22

- Add `schema.around_rebuild`, an exact-once guard around full physical create/index/alias-swap/retention
  lifecycles. In-place schema updates remain outside the guard, while guard and indexing failures propagate
  without leaking interrupted physical collections.
- Add PostgreSQL delivery-target cutover locks. Full rebuilds can pause new claims, wait for acknowledged
  processing deliveries, and exclude cooperating direct Typesense writers with one deterministic target key.
  Locks are session-safe, timeout-bounded, and automatically released when the database session dies.
- Gate every delivery claim before target row work. Timed-out leases are reclaimed only for the bounded rows
  actually selected; unselected rows remain `processing`, and stale older operations are settled before newer
  siblings so delete/recreation ordering cannot reverse.
- Pin built-in outbox upserts and deletes to one resolved physical collection for the claimed operation, so a
  delayed stale HTTP request cannot follow a logical alias onto a replacement collection after cutover.
- Reject standalone `reset_stale_processing!` in delivery mode because reset without same-transaction reclaim
  can create false quiescence. Single-target event mode is unchanged.
- Make forced cascade rebuild failures propagate instead of downgrading to live partition imports.
- Mark `search_engine:index:rebuild` and `search_engine:index:rebuild_partition` as live-maintenance paths. When
  `schema.around_rebuild` is configured, they now require explicit `ALLOW_LIVE_INDEX_MAINTENANCE=true` after
  operators pause outbox consumers and direct writers. `search_engine:schema:apply` accepts
  `FORCE_REBUILD=true` as the explicit guarded full-data rebuild path.

No database migration is added by this release. Existing PostgreSQL outbox delivery/slot migrations remain
compatible.

## 30.1.8.21

- Bound PostgreSQL outbox claim ranking and harden delivery coalescing with parent-first locking, fenced
  delivery leases, lock-order-safe stale resets, and per-event processing failure isolation.
- Add explicit, audited, idempotent delivery-target retirement with a required dry-run/apply decision. Target
  retirement never infers intent from configuration removal and does not alter drain slots.
- Add strict ordered Typesense import response parsing and `upsert_bulk(..., on_failure: :return)` for stable
  row-level outcomes. Malformed, ambiguous, short, and long responses now fail closed.
- Remove raw Typesense `response` data from bulk upsert result/error metadata because it can contain submitted
  documents. Callers that used `result[:response]` must migrate to `row_results` and aggregate counters.
- Preserve safe structured error metadata while recursively redacting secrets and payload-bearing fields.
- Reject unsupported dispatch configuration/overrides instead of silently falling back to inline execution.
- Make partial async partition imports retryable and observable. Custom partition run stores must add
  `record_attempt(run_id:, partition_key:, summary:, error:)` as a non-terminal transition.

No database migration is added by this release. Existing PostgreSQL outbox delivery/slot migrations remain
compatible.
