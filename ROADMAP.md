# Verdigris — Product-Readiness Roadmap

> What stands between the current codebase and something a customer would trust to
> hold their production logs. Each item references the relevant source files.
>
> **See also the [parity scorecard (#34)](https://github.com/explise/verdigris/issues/34)**
> — the living companion: capability gaps against established log platforms, each
> defined by the tests that would prove it. (It supersedes the old `DEMO_ROADMAP.md`.)

---

## Status snapshot

Reviewed 2026-11-30 against merged `main`, the published benchmarks, and
[the product parity scorecard](https://github.com/explise/verdigris/issues/34).
Verdigris is an alpha self-hosted log engine. One `vdg` binary can ingest events,
write Parquet to a local filesystem or object store, and serve SQL, HTTP, and a
browser UI. The Helm chart also supports one ingest writer and multiple query
replicas. See the [live homepage and docs](https://explise.github.io/verdigris/)
and the [frontend status](web/STATUS.md).

| Area | Available on main | Remaining |
| --- | --- | --- |
| Ingest | HTTP JSON/NDJSON and OTLP/HTTP JSON, request limits, backpressure, and acknowledgement after Parquet and manifest commit. | The ten-minute ingest and visibility acceptance gate, and multi-writer HA. [#21](https://github.com/explise/verdigris/issues/21) · [#19](https://github.com/explise/verdigris/issues/19) |
| Storage | Content-addressed Parquet, conditional manifest commits, severity routing, and background compaction with delayed reclamation. | Regional S3 calibration, Glacier restore coverage, orphan GC, and catalog scale. [#11](https://github.com/explise/verdigris/issues/11) · [#50](https://github.com/explise/verdigris/issues/50) · [#18](https://github.com/explise/verdigris/issues/18) |
| Query | DataFusion SQL and log search, JSON and Arrow IPC, trace lookup, tier-aware estimates and execution, rows-first explorer, and live tail. | Measured 20M latency and mixed-load targets, broader live-tail guarantees, general rollups, typed attributes, and OTLP span ingest. [#22](https://github.com/explise/verdigris/issues/22) · [#26](https://github.com/explise/verdigris/issues/26) · [#82](https://github.com/explise/verdigris/issues/82) · [#62](https://github.com/explise/verdigris/issues/62) · [#24](https://github.com/explise/verdigris/issues/24) |
| Access and operations | Revocable role-based tokens, persisted query history, SQL alerts with webhooks, Prometheus service metrics, and a Grafana datasource. | Tenant isolation, OIDC, reliable alert delivery, daily spend history, and actual latency for the dashboard p99 tile. [#33](https://github.com/explise/verdigris/issues/33) [#28](https://github.com/explise/verdigris/issues/28) · [#27](https://github.com/explise/verdigris/issues/27) |
| Adoption | Public homepage and guides, source builds, Dockerfile and Helm deployment, reproducible 1M and 20M comparison reports. | Versioned packages, release and upgrade process, and measured onboarding. [#4](https://github.com/explise/verdigris/issues/4) |

Two merged features are **opt-in**. Exact minute summaries cover a specific
aggregation in the JSON API and fall back to Parquet when coverage is incomplete.
Dashboard snapshot reuse shares exact aggregates for an unchanged manifest
snapshot. General metrics-from-logs and the default mixed-load gate are still
open. [Minute summaries](https://github.com/explise/verdigris/pull/93) ·
[Dashboard reuse](https://github.com/explise/verdigris/pull/91)

The CI matrix runs offline, DataFusion, and serve checks, 256 DST seeds on PRs,
and a separate disk-backed MinIO CAS lane. [Verification commands](AGENTS.md) ·
[MinIO gate](https://github.com/explise/verdigris/pull/97)

---

## Milestones

Ordered by what a customer needs before they'd trust their logs to it. Effort is
rough (S ≈ days, M ≈ 1–2 weeks, L ≈ weeks-plus). Priority is P0 (adoption blocker) →
P2 (polish).

### M1 — Correctness & scale core

**M1.1 — Real Apache Iceberg (or equivalent) instead of a single JSON manifest.**
*Problem:* the "catalog" is one `manifest.json` per table — a flat file list with
per-file stats, committed via optimistic CAS (`crates/core/src/manifest.rs`,
`crates/ingest/src/lib.rs`; ADR-0002 is explicit that this is an Iceberg *stand-in*).
Every read and every commit rewrites/reloads the whole file, so it doesn't scale to
millions of files and offers no snapshots, hidden partitioning, or time-travel.
*Why it matters:* at real log volumes the single manifest becomes the bottleneck and
the CAS retry loop degrades; partitions are what make large-table pruning cheap.
*Acceptance:*
- Table metadata is a manifest-list structure (or real Iceberg via `iceberg-rust`),
  not one monolithic JSON blob.
- Partition pruning on `ts` (and ideally `service`) happens at plan time from
  partition metadata, not by registering every file.
- Snapshot isolation: a reader sees a consistent snapshot while a writer commits.
- Existing JSON-manifest tables migrate or are read compatibly.
*Effort: L · Priority: P1 (scale unlock; can trail auth/search).*

**M1.2 — Fast text search over columnar Parquet. ✅ DONE (2026-07-06) — equality path; substring file-pruning added 2026-07-05; row-group pruning added 2026-07-19.**
Shipped: Parquet is now written with **bloom filters** on `trace_id`, `service`, `level`,
`message` (`crates/ingest/src/encode.rs` `writer_props`, used by both ingest AND compaction),
and the query engine enables `bloom_filter_on_read` + `pushdown_filters` + `reorder_filters`
(`crates/query/src/engine.rs`). So an equality lookup — `trace_id = '…'` (the "find this
trace" path the DSL already emits), `service = 'auth'`, `level = 'ERROR'` — skips row groups
whose bloom filter rejects the value instead of scanning every row. Verified: a unit test
asserts the bloom filters are physically present on the lookup columns (and absent on ts/status);
a `trace_id` equality lookup returns correct rows (no bloom false-negative).
*Substring grep (2026-07-05):* free-text terms (`message ILIKE '%…%'`) now prune at the
**file level** via per-file **character-trigram sets** in the manifest
(`crates/core/src/text.rs`; `DataFile.message_trigrams`): a file missing any trigram of
the term provably has no match and is skipped before Parquet is opened — no false
negatives by construction, and the estimator prices the pruned set (same `select_files`).
Trigrams (not word tokens) because ILIKE is substring: `auth` must match
`authentication`. Recorded at ingest, recomputed from merged rows at compaction; legacy
files without the stat are never pruned.
*Row-group grep (2026-07-19, [#23](https://github.com/explise/verdigris/issues/23)):* the
same trigram idea one level down. `MergeWriter` cuts row groups at a pinned 128Ki rows
(`encode::ROWS_PER_ROW_GROUP`) and folds one trigram set per group as it writes, so a file
that survives file-level pruning still skips the row groups a term provably cannot be in.
The sets ride the existing sidecar (`TrigramIndex.row_groups_by_path`) and reach DataFusion
as a per-file `ParquetAccessPlan` via `IndexedParquetTable`
(`crates/query/src/index.rs`) — `ListingTable` offers no hook for an external index.
Safety is the same contract as `may_match`: an index is applied only when its length agrees
with the row-group count recorded in the manifest, so a stale or mismatched sidecar degrades
to a full scan rather than skipping into the wrong file. Verified: pruned and unpruned
queries return byte-identical rows across common/rare/absent/in-word/case-mismatched terms
(`crates/query/tests/row_group_pruning.rs`), every substring of every message is admitted by
its own row group's set (`crates/ingest/tests/row_group_index.rs`), a rare term reads < 5% of
row groups, and the index costs < 1% of data bytes.
*Still deferred:* `attrs_json` matches don't prune, and there is no ranking or phrase
search — this is a skip index, not an inverted index.
*Effort: L · Priority: P0.*

**M1.3 — Finish the DST harness (madsim, DataFusion-in-sim, calibration). Partial.**
*Problem:* the seams and a *hand-driven* sim exist (`SimObjectStore`, `SimClock`, 4
scenario tests advancing the clock manually in `crates/storage/tests/dst.rs`). CI now sweeps seeds with injected faults. The remaining parts of
`docs/dst-architecture.md` are madsim scheduling
the whole control plane, deterministic single-partition **DataFusion under the
`ScanExecutor` seam** (the engine comment in `crates/query/src/engine.rs` calls this a
"later experiment"), and a **calibration harness** that fits `ModeledExecutor`
throughput from real DataFusion-on-S3 runs.
*Why it matters:* `CLAUDE.md` treats DST as a core constraint, not a test add-on; the
"trillion-row query in seconds" claim and truthful cost/latency modeling both depend
on it. Without calibration the modeled `scan_ms` is uncalibrated (`estimate.rs`
comment admits it's "only as good as its calibration").
*Acceptance:*
- madsim drives at least one multi-writer/concurrency scenario deterministically
  (seed reproduces the interleaving and the outcome).
- DataFusion runs single-partition-deterministic behind `ScanExecutor` in sim, OR the
  seam swaps in `ModeledExecutor` and the boundary is documented + tested.
- A calibration run emits absolute GB/s numbers that feed `ModeledExecutor`/`scan_ms`;
  the estimator's modeled scan time is validated against a real run.
*Effort: L · Priority: P1.*

### M2 — Multi-tenancy, auth & security

**M2.1 — Real authn/authz beyond one shared bearer token. ✅ DONE (2026-07-06) — per-user tokens + RBAC; OIDC deferred.**
Shipped: `crates/core/src/auth.rs` (pure `Role` {ReadOnly<ReadWrite<Admin}, `ApiToken`,
`TokensDoc`, SHA-256 `hash_token`, `authenticate` — unit-tested). Per-user API tokens are
**issued/revoked at runtime** via `POST/GET/DELETE /v1/auth/tokens` (admin-only), persisted as
`_auth/tokens.json` storing **hashes only** (verified: raw secret never hits the store), cached
in memory with a 20s refresh so revocations propagate across replicas. `[auth].token` /
`VERDIGRIS_API_TOKEN` becomes the **bootstrap admin** secret. **RBAC** is enforced by
`require_auth` mapping (method, path) → required role: 401 missing/invalid/revoked, 403 valid
but under-privileged (verified end-to-end: no-token 401, readonly can query but ingest→403 and
token-create→403, revoke→instant 401). **SSE** authenticates via `?access_token=` (EventSource
can't set headers). Rotation is issue-new + revoke-old, no restart.
*Deferred:* OIDC/SSO federation (this is the "at minimum: issued revocable per-user tokens"
path); per-token scoping to tables/tenants (pairs with M2.2); a `web/` login UI.
*Effort: L · Priority: P0.*

**M2.2 — Real tenant isolation (reconcile flat backend vs `/:org/:env` UI).**
*Problem:* the backend is single-tenant and flat — `/config.json` pins `mode:"onprem"`
with one org/env derived from the served table (`serve.rs` `h_config`), while the
`web/` app routes `/:org/:env/:page` and its transport carries tenancy segments
(`web/src/lib/transport.ts`, `web/STATUS.md`). The two don't meet; there's no enforced
per-tenant data boundary.
*Why it matters:* multi-team/multi-customer deployments need guaranteed isolation
(one tenant can't read another's bucket/prefix/table). Today that's structurally
absent.
*Acceptance:*
- A tenant maps to an isolated bucket/prefix (or table namespace), enforced on every
  read/write path, not just in UI routing.
- Auth identity resolves to a tenant; cross-tenant access is denied server-side.
- The `web/` cloud multi-org path is wired to a backend that honors it.
*Effort: L · Priority: P1 (P0 if selling multi-tenant/SaaS-style; single-tenant
on-prem can ship without it).*

**M2.3 — Audit log / query history. Shipped with follow-ups.**
Recent records persist across replicas and restarts, populate `expensiveQueries`,
and are available through the admin audit endpoint. Executed HTTP queries wait
within a bounded 250 ms audit budget. Timeouts and write failures are counted and
queries can still return a result. Export and retention beyond the bounded history
remain open. [Recovery and saturation evidence](https://github.com/explise/verdigris/issues/72)

### M3 — Operations & durability

**M3.1 — SQL alerting and webhooks. Shipped with follow-ups.**
Shipped: `crates/core/src/alert.rs` (pure rule model + firing/OK state machine, unit-tested),
persisted as `alerts.json` in the object store; `vdg serve` runs a 15s scheduler evaluating
each rule's SQL via the query engine, fires a webhook on OK↔Firing transitions, and exposes
`GET/POST/DELETE /v1/alerts` (create validates the SQL + evaluates immediately). Two example
rules seeded. Wired end to end into BOTH the `frontend/` prototype and the `web/` production
Alerts pages (create form, delete, real state). Commits `4b0b132`, `d5aae36`.
*Follow-ups:* CAS persistence for the alerts doc — **done (2026-07-05)**, all four write
sites commit under optimistic CAS and evaluation webhooks fire only after the transition
is committed (no double-notify on conflict). Still deferred: first-class time-window field
(today the window is whatever `WHERE ts…` you put in the SQL); Slack/PagerDuty channels
(thin wrappers on the webhook). Restart-safe delivery, retry guarantees, and
silences remain open under [#28](https://github.com/explise/verdigris/issues/28).

**M3.2 — Self-observability (Prometheus `/metrics`). ✅ DONE (2026-07-06) — /metrics + real latency; OTel tracing deferred.**
Shipped: a dependency-free `GET /metrics` in Prometheus text format (`serve.rs` `HttpMetrics` +
`track_metrics` middleware, open like `/healthz`) exposing `verdigris_http_requests_total{class}`,
a **real request-latency histogram** `verdigris_http_request_duration_seconds` (sum/count/buckets —
operators compute real p99 via `histogram_quantile`), and domain counters
`verdigris_ingest_records_total` / `verdigris_queries_total`. Verified live: real counts + latency.
This replaces "no service metrics / modeled p99" with real, scrapeable observability.
*Deferred:* OpenTelemetry **tracing** spans across ingest/query; wiring the real latency into the
`/v1/metrics` UI-tile p99 (that tile is a business metric of the *logs*, still modeled — separate
from the service's real request latency now in `/metrics`).
*Effort: M · Priority: P1.*

**M3.3 — Ingest durability & backpressure. ✅ DONE (2026-07-06) — bounded memory + backpressure. The sustained-load gate remains open.**
*Durability, on inspection, was already there:* `h_ingest` writes the Parquet files to the
object store AND commits the manifest (`Ingestor::ingest` → `append_files`, optimistic CAS)
**synchronously before returning 200** — so the object store *is* the write-ahead log; acked
data survives a crash, and a crash mid-request just means the client retries (at-least-once).
The real gap was unbounded *memory*, now fixed:
- **Bounded request bodies** — `DefaultBodyLimit::max(ingest.max_body_bytes)` (default 16 MiB)
  rejects oversized payloads with **413** before buffering (verified). Prevents a single huge
  POST OOMing the process.
- **Backpressure** — an ingest **semaphore** (`ingest.max_inflight`, default 32) caps concurrent
  in-flight ingests; a flood sheds **429** ("back off and retry") instead of piling parsed
  bodies in memory (verified a 30-request burst stays up).
- New `[ingest]` config section (`crates/core/src/config.rs`).
*Deferred:* an **async-WAL fast-ack** path (ack after a local fsync'd WAL, flush to Parquet in
the background) — a *latency* optimization, not a durability fix, since acked data is already
durable. Per-source (vs global) rate limiting is also a follow-up. See
[#21](https://github.com/explise/verdigris/issues/21) for sustained-load acceptance.
*Effort: L · Priority: P0.*

**M3.4 — Retention & orphan GC.**
*Problem:* S3 lifecycle expiry is generated, and compaction reclaims retired inputs after a
grace window. General orphan-file collection is open. Compaction explicitly leaves failed-commit files as "harmless
orphans" and never sweeps them (`crates/ingest/src/lib.rs` `compact`); the SimStore
similarly leaves stale class metadata for deleted keys.
*Why it matters:* orphans accumulate as silent S3 cost — directly against the "make
cost legible / no surprise bills" principle.
*Acceptance:*
- A GC job reconciles bucket objects against the manifest and deletes unreferenced
  files (with a safety window).
- App-level retention enforcement independent of the S3 lifecycle rule.
- Orphan bytes reported so cost stays legible.
*Effort: M · Priority: P2.*

### M4 — Query & UX polish

**M4.1 — Tier-filtered scans and shared planning. Shipped.**
Row queries, the separate activity endpoint, and estimates honor the selected
tiers through the same file planner. The Logs explorer can render rows before
requesting the activity histogram. [Shared plan](https://github.com/explise/verdigris/pull/66) ·
[Rows-first query stack](https://github.com/explise/verdigris/pull/89)

**M4.2 — Predicate/column-stats pruning beyond the time window. ✅ DONE (2026-07-05) — file-level service/level pruning; substring/attr pruning deferred.**
Shipped: `DataFile` now records **per-file distinct `service` and `level` values**
(`crates/core/src/manifest.rs`), populated at ingest from the actual rows
(`crates/ingest/src/encode.rs` `FileStats`) and **recomputed from merged rows at
compaction** (`distinct_strings`, so a compacted file still prunes even if inputs
predate the stat). `DataFile::may_match` skips a file only when it has recorded values
for a column **and** the wanted value is absent — a legacy file with no stats is never
pruned, so pruning can't drop a real match. The DSL's `service:`/`level:` equality is
extracted by `search::stat_predicates` (equality-only — ranges/`!=`/free-text/attrs
never prune) and fed to `estimate::select_files`, the **single pruning function shared
by the estimate and the executed scan** — so quote and scan provably read the same
files. Verified live end-to-end: `service:auth` estimated `filesTouched=1/2416B` and
the executed query scanned exactly `files=1/2416B` returning only auth rows;
`service:search` (absent) → 0 files / 0 rows on both; `level:error` → both files. Also
tested: unit (`may_match`, `stat_predicates`, `value_predicate_prunes`) + ingest e2e
(real stats prune; compaction recomputes the union).
*Also (criterion 2, row-group pruning): already met by M1.2* — bloom filters on
`service`/`level`/`trace_id`/`message` + `pushdown_filters`/`reorder_filters`
(`crates/query/src/engine.rs`) let DataFusion skip row groups within a wide compacted
file, and Parquet `ts` min/max stats still time-prune inside it. The new file-level
stats add the coarse pre-DataFusion skip on top.
*Update (2026-07-05):* substring (`message ILIKE '%…%'`) pruning is now covered at the
file level by the M1.2 trigram stats (same `select_files` path). Still deferred:
`attrs_json` matches don't prune, and the estimator prices whole surviving files
(conservative — never *under*-quotes a row-group-pruned scan).
*Effort: M · Priority: P1.*

**M4.3 — Saved queries and user-defined dashboards. Open.**
SQL alert rules already persist. User-created saved queries and dashboards still
need server-side storage and sharing. Dashboard snapshot reuse optimizes the
built-in aggregates.
*Why it matters:* teams live in saved views and shared dashboards; without persistence
the UI is a stateless viewer.
*Acceptance:*
- Saved queries and dashboards persisted per tenant/user and reloadable.
- Shareable within a tenant.
*Effort: M · Priority: P2.*

**M4.4 — Feed charts directly from Arrow columns.**
*Problem:* the Arrow round-trip is wired, but uPlot is fed materialized JS arrays
rather than Arrow columns directly (`web/STATUS.md` items 5/65; `web/src/lib/arrow.ts`).
*Why it matters:* the direct-column path is the real scale win for large result sets.
*Acceptance:*
- uPlot consumes `x[]`/`y[]` straight from Arrow columns, no full materialization.
- Measurable render/memory improvement on a large result set.
*Effort: S–M · Priority: P2.*

### M5 — Packaging & adoption

**M5.1 — Publish artifacts (image, chart, crate).**
*Problem:* every crate is `publish = false` (`crates/*/Cargo.toml`); the Helm image is
a bare local `repository: verdigris` with an empty tag (`deploy/helm/verdigris/values.yaml`);
the `vdg` crate name is unverified on crates.io (`CLAUDE.md`).
Nothing is pushed anywhere.
*Why it matters:* "one `helm install`, done" isn't real until the image and chart are
pullable from a registry a customer can reach.
*Acceptance:*
- Container image published to a registry (GHCR/ECR) with versioned tags.
- Helm chart published to a chart repo; `values.yaml` points at the real image.
- `vdg` name confirmed/reserved on crates.io if publishing the CLI.
*Effort: M · Priority: P1.*

**M5.2 — Versioned releases + changelog.**
*Problem:* workspace is pinned at `0.0.1` (`Cargo.toml`); history is a handful of
commits with no tags, no `CHANGELOG.md`, no release process
(`git log`).
*Why it matters:* customers pin versions and read changelogs before upgrading.
*Acceptance:*
- Semver tags + GitHub releases with artifacts.
- A maintained `CHANGELOG.md`.
- A documented release/versioning process.
*Effort: S · Priority: P2.*

**M5.3 — Public benchmarks and product docs. Published.**
The [product site](https://explise.github.io/verdigris/) includes the architecture
walkthrough, benchmark evidence, Quickstart, and operational guides.
The [comparison report](bench/compare/logs/README.md) publishes matched 1M and
20M runs against ClickHouse and VictoriaLogs. Regional S3 calibration and
performance acceptance remain tracked separately.

---

## Recommended sequencing

Keep the live performance criteria in the [integration epic #81](https://github.com/explise/verdigris/issues/81)
and [execution scorecard #82](https://github.com/explise/verdigris/issues/82).

1. **Sustained ingest.** Correlate slow object-store writes with server request
   timings, then run the reference-host gate at at least 200,000 durably committed
   rows/s for 600 seconds, at most 1 s receipt-to-visible p95, exact restart
   recovery, and stable backlog. The 40,000 rows/s two-minute run is a diagnostic.
   [#21](https://github.com/explise/verdigris/issues/21)
2. **Interactive search and trace latency.** Measure the single-pass recent-search
   path and continue trace profiling with exact results and the audit contract
   intact. Treat opt-in summaries as their own workload. [#84](https://github.com/explise/verdigris/issues/84) · [#86](https://github.com/explise/verdigris/issues/86)
3. **Calibration and adoption.** Run budgeted regional S3 calibration, validate
   Glacier restore separately, and publish installable versioned artifacts for a
   reproducible onboarding path. [#11](https://github.com/explise/verdigris/issues/11) ·
   [#50](https://github.com/explise/verdigris/issues/50) · [#4](https://github.com/explise/verdigris/issues/4)

Range caching, an audit journal, deferred trigram publication, and distributed
query execution remain gated by measured need or reproducible acceptance evidence.
Catalog replacement and tenant isolation remain longer-term milestones.

---

## Explicitly out of scope / non-goals (per `CLAUDE.md` principles)

- **A proprietary query DSL.** SQL is the interface on purpose ("SQL, not a
  proprietary query DSL. Portability is a feature"). The search DSL only compiles *to*
  SQL and must stay a convenience, never the sole interface.
- **Pricing or routing by log severity.** Severity decides *placement* only, never
  cost ("Never price by log level"). Any tiering/estimator work must preserve this.
- **Becoming a data toll booth.** The customer's own bucket stays the source of truth;
  no design should route customer bytes through a vendor account or add per-GB
  ingestion margin.
- **DuckDB / native-C++ engines in the hot path.** Ruled out by ADR-001 because native
  code is opaque to the simulator; DataFusion stays the engine. (DuckDB-Wasm in the
  *browser* for client-side re-aggregation is a separate, allowed phase-2 idea.)
- **Silent cold scans.** The pre-scan cost gate is a product feature, not an optional
  guardrail — any query path added must keep the estimate honest (see M4.1).
