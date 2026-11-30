# Verdigris Architecture

This document describes how Verdigris is put together: the crates, the four seams, the
write and read paths, tiering, compaction, the cost model, and the split-role deployment
topology. For the *why* behind specific decisions, see [`adr/`](adr/). For the testing
philosophy that shapes all of it, see [`dst-architecture.md`](dst-architecture.md).

## Design goals

1. **The customer's bucket is the source of truth.** Verdigris never becomes a data toll
   booth on its own users; data stays in the customer's account and is queried in place.
2. **Storage cheap, compute provisioned.** Bytes in S3 are the storage cost; query speed
   is a separately provisioned dial. Severity decides *placement*, never *price*.
3. **Make cost legible.** A scan's size and dollar cost are estimated before it runs, and
   the estimate provably covers the same files the scan reads.
4. **One binary, one chart.** A single `vdg` binary behind one Helm chart runs ingest,
   query, UI, and tiering.
5. **Deterministic by construction.** Nondeterminism lives only behind seams; the control
   plane is sans-I/O so scale is testable in simulation, not just in production.

## Crate map

Verdigris is a Cargo workspace of five crates. The default build is offline and
dependency-light; DataFusion and the HTTP server are behind feature flags.

| Crate | Role |
|---|---|
| `crates/core` | **Sans-I/O control plane.** Pure logic + seam traits. No tokio/I/O. Modules: `batch`, `clock`, `config`, `cost`, `estimate`, `lifecycle`, `manifest`, `model`, `rng`, `search`. |
| `crates/storage` | The `ObjectStore` seam. `build(&StorageConfig)` → local fs / in-memory / S3-or-MinIO, plus `SimObjectStore` for tests. |
| `crates/query` | The `ScanExecutor` seam. `ModeledExecutor` (default) + a DataFusion `engine` (feature `datafusion`). |
| `crates/ingest` | The write path: records → Arrow → Parquet → store; manifest writes; severity routing; compaction; the OTLP mapping; a synthetic generator. |
| `crates/vdg` | The CLI + HTTP shell: config loading, all commands, and `serve` (feature `serve`). All real I/O lives here — including, today, direct wall-clock reads: the shell is not yet wired through the `Clock` seam ([#31](https://github.com/explise/verdigris/issues/31)). |

## The four seams

Every component is written against these seams from v1; they cannot be retrofitted.

<figure class="vdg-diagram">
  <figcaption>Deterministic control plane</figcaption>
  <ol class="vdg-flow">
    <li><small>Model</small><strong>Core logic</strong><span>State + event → state + effects</span></li>
    <li><small>Boundary</small><strong>Four seams</strong><span>Store, clock, executor, RNG</span></li>
    <li><small>Runtime</small><strong>Production or simulation</strong><span>Real or deterministic implementations</span></li>
  </ol>
</figure>

- **`ObjectStore`** — the `object_store` crate's trait. Production is `AmazonS3` (or local
  fs / in-memory); the simulator is `SimObjectStore`, which layers modeled latency (off the
  sim clock), per-object storage class, Glacier-restore semantics, and fault injection on
  top of an in-memory store. Crucially, `SimObjectStore`'s latency/cost model and the
  user-facing **cost estimator share the same `core::cost` code** — so the simulation can
  never lie about what production bills.
- **`Clock`** — real wall-clock in production; madsim logical time in simulation. Nothing
  in `core` calls `SystemTime::now()`.
- **`ScanExecutor`** — the boundary between orchestration and query execution. Production is
  a DataFusion executor over real bytes; simulation is a `ModeledExecutor` returning
  synthetic stats + calibrated latency. DST tests orchestration/timing; separate
  **calibration** runs supply absolute GB/s. Never one without the other.
- **`Rng`** — seeded in tests so a single seed reproduces an entire run.

## The write path (ingest)

<figure class="vdg-diagram">
  <figcaption>Durable ingest</figcaption>
  <ol class="vdg-flow">
    <li><small>Collect</small><strong>Batch records</strong><span>Group and route by tier</span></li>
    <li><small>Encode</small><strong>Write Parquet</strong><span>Arrow batches compressed with Zstandard</span></li>
    <li><small>Publish</small><strong>Commit manifest</strong><span>Register written files and statistics</span></li>
  </ol>
</figure>

1. **Sources.** Logs arrive via `POST /v1/ingest` (NDJSON, a single JSON object, or a JSON
   array — the shape Vector's HTTP sink emits) or `POST /v1/otlp/logs` (OTLP/HTTP JSON from
   an OpenTelemetry Collector). Both map to a common `LogRecord`. A synthetic generator and
   NDJSON-file ingest exist for local use.
2. **Schema.** The Arrow schema is `ts, level, service, status, message, trace_id,
   attrs_json`. Known fields are typed; `attrs_json` is the schema-evolution escape hatch
   for arbitrary structured fields.
3. **Batching.** A sans-I/O `Batcher` applies a rolling policy (size/row/time bounds) to
   decide when to flush a Parquet file, so files don't grow unbounded or stay tiny forever.
4. **Routing.** Each record is routed to a tier by severity (`RoutingConfig`: e.g.
   ERROR→hot, WARN/INFO→warm, DEBUG→cold). Files land under `<table>/<tier>/`. Routing is
   deterministic and is *placement only*.
5. **Catalog.** Each written file is appended to the **manifest** with per-file stats:
   byte size, row count, min/max timestamp, tier, and compaction generation.

Within a process, ingest writes are serialized by a mutex — the manifest is
read-modify-written and concurrent writes must not interleave. Across processes/replicas,
the single-writer role (below) provides that guarantee until Iceberg commits land.

## The catalog (manifest)

The catalog is a **JSON manifest** — a deliberate stand-in for Apache Iceberg (see
[ADR-0002](adr/0002-manifest-as-iceberg-standin.md)). It lists every file with the stats
above, which is enough to drive:

- **manifest-driven query registration** — the engine registers exactly the files in the
  catalog, not a directory scan;
- **time-range pruning** in both the planner and the cost estimator (via per-file min/max
  ts);
- **tier accounting** for the storage and cost pages;
- **compaction bookkeeping** (which files are small, which generation).

Real Iceberg (snapshots, partitions, concurrent-commit safety) is the future replacement.

## The read path (query in place)

<figure class="vdg-diagram">
  <figcaption>Shared scan planning</figcaption>
  <ol class="vdg-flow">
    <li><small>Request</small><strong>SQL or search</strong><span>Compile and normalize filters</span></li>
    <li><small>Plan</small><strong>Select files</strong><span>Prune using the manifest</span></li>
    <li class="vdg-flow__outputs">
      <div><strong>Estimate</strong><span>Price the selected files</span></div>
      <div><strong>Execute</strong><span>Scan them in DataFusion</span></div>
    </li>
  </ol>
</figure>

1. **Query language.** SQL (via DataFusion) is the portable interface. A concise **search
   DSL** (`service:auth status>=500 | last 1h`) compiles to SQL in `core::search`; raw SQL
   passes through. `status` is a first-class column.
2. **Planning.** `core::scan::plan_scan` builds one value — compiled SQL, normalized tiers,
   time window, prunable predicates, selected files — and both `/v1/query/estimate` and
   `/v1/query` consume it. The quote therefore prices exactly the file set execution
   registers.
3. **Execution.** DataFusion reads available Parquet objects directly from object
   storage. Glacier classes that require restoration must make objects readable
   before DataFusion can scan them. The server shares an object-store client and
   a bounded Parquet metadata cache across requests. Each query has its own
   execution memory pool.
4. **Response.** `/v1/query` returns `{ rows, stats, histogram }` in one envelope:
   a page of rows, a `~60`-bucket time histogram (total vs errors) tied to the table's time
   range, and stats (total matched events, scanned bytes, elapsed ms, engine, files).
   A rows-only caller sets `"histogram": false` and skips the second scan over the same
   files; `stats.events` then reports the returned page size rather than a total.

Executed HTTP queries enqueue an audit record and wait for the persistence
acknowledgement within a 250 ms budget. The worker can batch records into one
conditional append. Timeouts and write failures are reported in metrics and leave
query results available.

An [opt-in minute-summary path](querying.md#exact-minute-summaries) merges exact
per-file counts stored in the same manifest snapshot. The planner retains the
raw scan scope for admission and estimates, so missing coverage can fall back
to the ordinary Parquet read.

## Tiering & lifecycle

Two mechanisms, working together:

- **Write-time routing** places a log into a hot/warm/cold prefix by severity
  (above) and sets an initial S3 storage class on the data-file PUT: `STANDARD`
  for hot and cold, `GLACIER_IR` for warm. Cold starts Standard so day-zero
  compaction/query works; the lifecycle rule below moves it to Glacier. The
  manifest and trigram sidecars stay `STANDARD` so reads never need a restore.
- **Per-prefix S3 lifecycle rules** age data within each tier and expire it
  (`hot → warm → cold → expire`). The rules are scoped to `{table}/hot/`,
  `{table}/warm/` and `{table}/cold/`; `{table}/_metadata/` is deliberately
  excluded. `core::lifecycle` generates the
  `PutBucketLifecycleConfiguration` JSON; `vdg lifecycle --apply` pushes it to
  the bucket (the Helm chart runs this automatically as a post-install hook).

## Compaction

Streaming logs produce millions of tiny Parquet files, which destroy scan speed and waste
money on Glacier's per-object metadata tax. Compaction is **core, not optional**:
`Ingestor::compact(target_bytes)` merges each tier's small files into ~target-sized files
(100 MB–1 GB) and rewrites the manifest. Output keys are content-addressed
(`c<gen>-<seq>-<digest>.parquet`), so concurrent attempts that observed the same generation
cannot overwrite the file the winning manifest references. Old files move to the manifest's
`retired` list. The reclaimer uses `compaction.retired_grace_secs` (default 1 h).
A reader or tail cursor that keeps a snapshot beyond this grace can still lose
access to an old file ([#59](https://github.com/explise/verdigris/issues/59)).

New ingest parts live under `<table>/<tier>/g<compaction_gen>/part-<digest>.parquet`.
Each writer process reads the upload layout once at first use and refreshes it
from the manifest reads already required for publication. A compaction racing
a staged upload can cause an object copy into the current generation. If the
source has already expired the write fails before acknowledgement and the
client can send the payload again. An exact replay of a still-live part retains
that part's existing path. Readers continue to resolve older flat paths from
the manifest. Drain old writer and compactor processes before enabling writes
with this layout, including outstanding CLI commands. Older binaries can still
publish flat paths and delete objects using the earlier retirement protocol.

In the scheduled background path, compaction prepares replacement Parquet
outside the ingest commit lock. It then publishes against the current manifest
under the lock, preserving concurrent appends and retirement state. If a newer
compaction generation makes the preparation stale, the scheduler can retry on a
later pass.

## The cost model & estimator

Glacier bills retrieval by scanned-GB, so one careless cold query can produce a four-figure
bill. The estimator (`core::estimate`) makes this legible **before** a scan:

- It prunes the manifest by the selected tiers and the query's time window, sums the bytes
  those files hold, and computes `costUsd = scanGB × per-tier retrieval rate` plus modeled
  restore/scan times.
- The web UI turns this into a pre-query confirm gate on cold-tier scans ("this will scan
  ~X GB from Glacier and cost ~$Y, continue?").
- Because the estimator shares `core::cost` with `SimObjectStore`, simulation tests can
  assert the estimate matches what the (modeled) store actually billed.

## Deployment topology (split roles)

`vdg serve --role {all,ingest,query}` selects the HTTP surface a node exposes, so a
production install can separate the single manifest **writer** from the stateless
**readers** (see [ADR-0003](adr/0003-ingest-query-role-split.md)):

<figure class="vdg-diagram">
  <figcaption>Deployment with split roles</figcaption>
  <ol class="vdg-flow">
    <li><small>Write</small><strong>One ingest replica</strong><span>Writes Parquet and manifest</span></li>
    <li><small>Store</small><strong>S3 bucket</strong><span>Shared catalog and data</span></li>
    <li><small>Read</small><strong>Query replicas</strong><span>Serve SQL, API, and the web UI</span></li>
  </ol>
</figure>

- **`all`** — every endpoint on one node (the local demo / single-pod default).
- **`ingest`** — only the write endpoints; run exactly one as the manifest writer.
- **`query`** — read/UI endpoints + the static web UI; the write endpoints answer `405` so
  a misrouted writer gets a clear error. Scale `replicaCount` freely.

The Helm chart renders this automatically for the S3 backend and keeps a single `--role
all` pod for the local demo. Optional bearer-token auth gates the `/v1/*` surface; the
static UI and `/config.json` stay open so the UI can boot. See
[`deploy/README.md`](https://github.com/explise/verdigris/blob/main/deploy/README.md).

## HTTP API

The full endpoint reference (methods, request/response shapes, roles, auth) is in
[`API.md`](API.md).
