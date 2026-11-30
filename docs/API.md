# Verdigris HTTP API

The API served by `vdg serve` (feature `serve`). All bodies are JSON unless noted.
Shapes below were verified against the running server; the web UI renders exactly these
(the client contract lives in `web/src/lib/types.ts`).

- Base path: `/v1/*` for the API; `/` serves the web UI; `/config.json` and `/healthz` are
  unversioned operational endpoints.
- CORS is permissive (`access-control-allow-origin: *`).
- Errors use `{ "error": "<message>" }` with an appropriate 4xx/5xx status.

## Roles

`vdg serve --role {all,ingest,query}` selects which surface a node exposes
(see [ADR-0003](adr/0003-ingest-query-role-split.md)):

| Endpoint group | `all` | `ingest` | `query` |
|---|:--:|:--:|:--:|
| Writes (`/v1/ingest`, `/v1/otlp/logs`) | ✅ | ✅ | **405** |
| Reads (`/v1/query`, metrics, tail, …) + UI + `/config.json` | ✅ | 404 | ✅ |
| `/healthz` | ✅ | ✅ | ✅ |

In the `query` role the write endpoints deliberately answer **405** (not 404) so a
misrouted writer gets a clear method error.

## Authentication

Optional bearer-token auth, off by default. Enable via config:

```toml
[auth]
enabled = true
token   = "your-secret"   # or set VERDIGRIS_API_TOKEN (env overrides config)
```

When enabled, every `/v1/*` request must carry `Authorization: Bearer <token>`; a
missing/incorrect token returns **401**. `/healthz` and `/config.json` stay **open** so
the UI (and kubelet probes) can boot before auth. `vdg serve` refuses to start if
`[auth].enabled` is set but no token resolves.

---

## Operational endpoints

### `GET /healthz`
Liveness/readiness probe. Available in **every** role, never gated by auth.
→ `200 { "status": "ok" }`. Kubernetes probes target this (the ingest role serves no `/`).

### `GET /config.json`
Runtime deployment config the `web/` SPA reads at boot. Pins the UI to this backend:
```json
{ "mode": "onprem", "apiBaseUrl": "", "useMocks": false, "wire": "json",
  "auth": { "kind": "none" },
  "orgs": [ { "id": "local", "name": "Verdigris" } ],
  "environments": [ { "id": "<table>", "label": "<table>", "region": "<region>", "bucket": "<bucket>" } ] }
```

---

## Query

### `POST /v1/query`  *(read role)*
Run a query and get a page of rows, a time histogram, and stats in one envelope.

Request:
```json
{ "sql": "SELECT * FROM logs LIMIT 200", "tiers": ["hot"], "histogram": true }
```
`sql` accepts **either** raw SQL (DataFusion) **or** the search DSL
(`service:auth status>=500 | last 1h`), which is compiled to SQL. `tiers` is optional
(empty/omitted = all tiers). `histogram` defaults to `true`; set it to `false` for a
rows-only caller and the server skips the second scan that builds the severity strip.
A malformed query returns **400** `{ "error": ... }` (so the client distinguishes a
broken query from zero matches).

Response:
```json
{
  "rows": [
    { "ts": "2026-07-04T12:37:23.403", "level": "ERROR", "service": "auth",
      "status": 503, "message": "…", "trace_id": "abc123", "attrs_json": "{…}" }
  ],
  "stats": { "events": 60000, "eventsExact": true, "scannedBytes": 787601, "elapsedMs": 6,
             "manifestMs": 0, "planMs": 0,
             "engine": "datafusion", "files": 3 },
  "histogram": [ { "total": 807, "errors": 331 }, … ]   // ~60 buckets over the table's time range
}
```
`stats.events` is the **total matched count** (histogram sum), not the returned row page,
and `stats.eventsExact` says so. With `"histogram": false` no second scan runs, `histogram`
is empty, and `events` is the returned row count instead (`eventsExact: false`).
`elapsedMs` measures execution. `manifestMs`, `planMs`, and `auditMs` report
separate phases, and `totalMs` measures the server request up to completion of
the audit wait. An executed query waits up to 250 ms for the audit path. An audit
timeout or persistence failure is recorded in metrics and the query still returns
its result.

Eligible [minute-summary queries](querying.md#exact-minute-summaries) keep
`scannedBytes` at the planned Parquet scope. On a hit, the response adds
`execution: "minute_summary"`, `minuteSummaryBytesUpperBound`, and
`parquetDataBytesRead: 0` to `stats`.
Rows carry attributes as the `attrs_json` string (schema-evolution escape hatch); the UI
parses it into an `attrs` object.

**Wire negotiation (Arrow).** Send `Accept: application/vnd.apache.arrow.stream` to get the
rows as a columnar **Arrow IPC stream** in the body, with `stats` and `histogram` returned
as JSON in the `x-verdigris-stats` and `x-verdigris-histogram` response headers (still one
round-trip). Any other `Accept` yields the JSON envelope above. The web UI negotiates Arrow
(config `wire: "arrow"`) and falls back to JSON transparently. Note: `ts` is a Timestamp
column, so the Arrow wire delivers it as epoch-ms; the client normalizes it to the same ISO
string the JSON wire sends.

**Admission.** Queries run under a node-wide admission limit. Heavy queries
queue for up to `query.admission_wait_ms`; if no slot frees they return **429**
with `Retry-After: 1` and `queueDepth` in the body. Small planned scans
can use a reserved lane. On larger scans, only a parsed single-table
exact trace lookup with a bounded top-level limit and no histogram qualifies.
A plan larger than `query.max_scan_gib` is refused **before
execution** with **413** and the scan estimate attached (`scanBytes`, `scanGB`,
`costUsd`, `maxScanGB`).

### `POST /v1/query/activity`  *(read role)*
Aggregation-only companion to `/v1/query`: returns the same severity histogram
without running the row query. The Logs explorer loads rows first with
`"histogram": false`, then requests this strip separately.

Request: `{ "sql": "service:auth | last 1h", "tiers": ["hot","warm"] }`

Response: `{ "histogram": [ { "total": 807, "errors": 331 }, … ],
"stats": { "events": 807, "files": 3, "elapsedMs": 4, "engine": "datafusion" } }`

It builds the same scan plan and selects the same files as the row query, so the
chart and the estimate stay aligned.

### `POST /v1/query/estimate`  *(read role)*
Pre-query scan-size + dollar estimate — powers the cold-scan confirm gate.

Request: `{ "tiers": ["hot","warm","cold"], "sql": "… | last 1h" }` (`sql` optional; when
present, prunes by the query's time window). Empty/omitted `tiers` means **all tiers** —
the same normalization execution uses — so a quote never prices zero files while the query
scans everything. The estimator and executor build one shared scan plan, so the quote
covers the exact file set the query reads.

Response:
```json
{ "scanGB": 0.00008, "scanBytes": 87656, "costUsd": 0.0000008, "coldRestore": true,
  "restoreMs": 18000000, "scanMs": 3, "filesTouched": 1, "filesTotal": 3,
  "perTier": [ { "tier": "cold", "gb": 0.00008, "costUsd": 0.0000008 } ] }
```
`costUsd = scanGB × per-tier retrieval rate` (hot `$0`, warm ≈ `$0.03/GB` Glacier Instant,
cold ≈ `$0.01/GB` Glacier Flexible standard).

### `GET /v1/tail`  *(read role, SSE)*
Server-Sent Events stream of recent log rows. `Content-Type: text/event-stream`; each event
is `data: {json}` where json is one row `{ ts, level, service, message, trace_id?, status?,
attrs_json? }`, plus keepalive comments. Each newly published ingest file is delivered
once, in full, so bursts spanning several files and rows that share a millisecond are not
dropped; compaction rewrites of already-streamed rows are skipped.
The web UI consumes this via `EventSource` (note: `EventSource` cannot send an
`Authorization` header — front a token via query param or ingress auth if `[auth]` is on).

---

## Ingest  *(write role)*

### `POST /v1/ingest`
Accepts **NDJSON** (one JSON object per line — Vector's HTTP sink), a single JSON object,
or a JSON array. Wire schema: `ts_millis, level, service, message` (required) + optional
`status, trace_id, attrs`. `level` is case-insensitive (`error`/`ERROR`/`warning`/…).
Malformed lines are skipped and counted, not fatal.

Response: `{ "ingested": 1, "skipped": 0, "filesWritten": 1, "bytesWritten": 2281 }`.
Empty/all-malformed body → **400**.

### `POST /v1/otlp/logs`
Native OpenTelemetry logs receiver — OTLP/**HTTP JSON** (`application/json`). Point an OTel
Collector's `otlphttp` logs exporter here. The mapping: `timeUnixNano`→ts,
`severityText`/`severityNumber`→level, `body.stringValue`→message,
resource `service.name`→service, `http.status_code` (or `status`)→status, remaining
resource/record attributes→`attrs`. Reuses the same write path + per-process write lock as
`/v1/ingest`.

Response: `{ "ingested": 1, "filesWritten": 1, "bytesWritten": 2433 }`.

---

## Dashboards & operations  *(read role)*

All return `200` with the shapes the UI renders (see `web/src/lib/types.ts`). Figures are
computed from the manifest + cost model; a few series that require subsystems not yet built
(alerting, query history, per-request latency) return shape-correct empties.

| Endpoint | Returns |
|---|---|
| `GET /v1/metrics` | `{ ingestRate[], errorRate[], p99, p99Source, serviceLatency{}, volumeByService[], tiles{}, dashboardSnapshotHits, queryCache{}, audit{}, admission{}, compaction{} }` — series time-bucketed from the data; Log-event `p99` and `tiles.p99` are null with `p99Source: "unavailable"` until a measured duration source exists. `serviceLatency` covers all response handlers on this process since startup, up to return of the response headers. Its `p99UpperMs` is the inclusive histogram bucket bound. Null means empty when `samples` is zero, otherwise the p99 exceeds `overflowAboveMs`. `audit` exposes queue depth, saturation/failure/timeout counters and last wait. |
| `GET /v1/storage/tiers` | `{ tiers[], lifecycle[], compaction{}, totalGB, totalPerMonth }` — real per-tier bytes/objects/cost + compaction generation. |
| `GET /v1/cost?days=N` | `{ rangeDays, monthToDate, projected, lastMonth, breakdown[], spendSeries[], spendDaysUtcMs[], vsHosted{}, expensiveQueries[] }` — `days` (default 30, clamped to 1–3650) sets the projection horizon; `expensiveQueries` comes from the query-history audit doc; `spendSeries` and `spendDaysUtcMs` pair each recorded estimate with UTC midnight in ascending order. A writer samples active manifest storage once per UTC day at the shared tier rates divided by 30. The value also includes retrieval estimates for durably audited queries on that date. Unobserved days are omitted. History covers up to 90 days; audit entries evicted before upgrade, failed audit writes, request charges, retired objects and compute costs are outside coverage. Upgrade every audit-writing replica to preserve the new daily evicted totals. |
| `GET /v1/pipelines` | `{ sources[], transforms[], throughput[], dropRate, ingestLag, parquetRolls }` — lag/rolls derived from the manifest. |
| `GET /v1/settings` | `{ bucket, region, retentionDays, queryCompute, confirmColdScans, routing[] }` — from live config. |
| `GET /metrics` | Prometheus text. `verdigris_alert_evaluations_total` counts rule outcomes (`completed`, `shed`, `failed`, `disabled`) in committed background passes. `verdigris_alert_evaluation_pass_failures_total` counts passes that stopped before committing. Alert creation has its own HTTP outcome. |
| `GET /v1/alerts` | Persisted SQL rules and their latest state, last successful evaluation time in epoch milliseconds (null before sampling), and staleness after three missed cadences. |
| `PATCH /v1/alerts/{id}` | Update `silence_until_ms` (epoch ms, zero clears) or `renotify_interval_ms` (minimum time between queued notifications). Requires write access. |
| `POST /v1/alerts` / `DELETE /v1/alerts/{id}` | Create or delete SQL alert rules. Both require the write role. |

---

## Status codes

| Code | Meaning |
|---|---|
| `200` | Success. |
| `400` | Malformed query (`/v1/query`) or ingest body (`/v1/ingest`, `/v1/otlp/logs`). |
| `401` | Auth enabled and token missing/incorrect. |
| `404` | Read endpoint requested on an `ingest`-role node. |
| `405` | Write endpoint requested on a `query`-role node. |
| `500` | Internal error (storage/engine). |


### Alert delivery

The writer commits a webhook event with its alert transition. A separate worker
retries non-2xx responses and transport failures with capped exponential backoff.
Receivers can deduplicate retries using the stable `Idempotency-Key` header.
A crash between a successful POST and its durable acknowledgement can cause a
repeat delivery. Silences and renotify intervals apply when queuing new events.
Events already committed remain deliverable. Once a suppressed transition is
eligible, the next successful evaluation queues its current value. A receiver
that stays unavailable retains pending events in the table's alerts document.
