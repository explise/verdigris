//! `vdg serve` — the HTTP shell. Hosts the static frontend AND the `/v1/*` API
//! that `frontend/api.js` calls when `USE_MOCKS = false`.
//!
//! Endpoints backed by REAL data: /v1/ingest and /v1/otlp/logs (write logs to the
//! store), /v1/query, /v1/query/estimate, /v1/storage/tiers, /v1/settings,
//! /v1/tail (live SSE), and the volume/cost figures in /v1/metrics and /v1/cost
//! (computed from the manifest + cost model). Endpoints we can't back yet
//! (alerts, pipelines, time-series metrics) return shape-correct placeholders so
//! the dashboards render — each marked `placeholder: true`.
//!
//! The router is built per `--role`: `all` (everything), `ingest` (only the write
//! endpoints, so exactly ONE node is the manifest writer), or `query` (read/UI
//! endpoints; write endpoints answer 405). Optional bearer-token auth (config
//! `[auth]`) gates the `/v1/*` surface; the static frontend and `/config.json`
//! stay open so the UI can boot pre-auth.

mod spend;

use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Query, Request, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;

use axum::extract::Path as AxPath;
use axum::routing::delete;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use verdigris_core::alert::{
    self, Alert, AlertRule, AlertStatus, AlertsDoc, Comparator, State as AlertState, Transition,
};
use verdigris_core::auth::{self, ApiToken, Role as AuthRole, TokensDoc};
use verdigris_core::batch::LogRecord;
use verdigris_core::clock::Clock;
use verdigris_core::config::{Config, StorageConfig};
use verdigris_core::cost::{self, RetrievalMode};
use verdigris_core::manifest::Manifest;
use verdigris_core::model::Tier;
use verdigris_ingest::phases::{IngestPhase, IngestPhaseMetrics, PhaseTimer};
use verdigris_ingest::wire::JsonLog;
use verdigris_query::engine::{QueryCache, QueryLimits, ResultTooLarge};
use verdigris_query::index::IndexedFile;
use verdigris_query::serving::{DataFusionExecutor, ServingExecutor, SqlRequest};
use verdigris_storage::Store;

/// Which HTTP surface this node exposes (from `vdg serve --role`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Everything: read + write endpoints + static frontend.
    All,
    /// Only the write endpoints (`/v1/ingest`, `/v1/otlp/logs`). Run exactly one
    /// of these as the single manifest writer.
    Ingest,
    /// Read/UI endpoints + static frontend; write endpoints return 405. Run N of
    /// these as stateless readers.
    Query,
}

impl From<crate::RoleArg> for Role {
    fn from(r: crate::RoleArg) -> Self {
        match r {
            crate::RoleArg::All => Role::All,
            crate::RoleArg::Ingest => Role::Ingest,
            crate::RoleArg::Query => Role::Query,
        }
    }
}

impl Role {
    fn serves_reads(self) -> bool {
        matches!(self, Role::All | Role::Query)
    }
    fn serves_writes(self) -> bool {
        matches!(self, Role::All | Role::Ingest)
    }
}

#[derive(Clone)]
struct AppState {
    cfg: Arc<Config>,
    table: Arc<String>,
    /// Serializes ingest writes within this process. The manifest is read-
    /// modify-written, so concurrent `POST /v1/ingest` calls (e.g. a Vector
    /// DaemonSet fanning in) must not interleave. Cross-process/replica
    /// concurrency still needs Iceberg commits — a known, documented gap.
    ingest_lock: Arc<tokio::sync::Mutex<()>>,
    ingest_phases: Option<Arc<IngestPhaseMetrics>>,
    /// Serializes writes to the alerts doc — a scheduler tick and a concurrent
    /// create/delete must not clobber each other's read-modify-write.
    alerts_lock: Arc<tokio::sync::Mutex<()>>,
    /// Monotonic suffix for generated alert ids within this process.
    alert_seq: Arc<AtomicU64>,
    /// Replica-unique prefix for audit ids. Two containers must never mint the
    /// same record id, or the writer's idempotent dedupe would drop one.
    audit_replica: Arc<str>,
    /// Monotonic suffix for generated audit-record ids within this process.
    audit_seq: Arc<AtomicU64>,
    /// Durable audit writer state and counters.
    audit: Arc<AuditMetrics>,
    /// Node-local query admission (issue #29).
    admission: Arc<Admission>,
    /// Backpressure: caps concurrent in-flight ingest requests so a flood sheds
    /// (429) instead of piling parsed bodies up in memory.
    ingest_sem: Arc<tokio::sync::Semaphore>,
    /// In-memory cache of the persisted API-token catalog. Auth checks read this
    /// (not the store) per request; issue/revoke write through + a refresh task
    /// reloads it so revocations propagate across replicas.
    tokens: Arc<tokio::sync::RwLock<TokensDoc>>,
    /// Self-observability counters/histogram for the service itself, exposed at
    /// `/metrics` in Prometheus text format.
    metrics: Arc<HttpMetrics>,
    /// Bounded in-memory ring of recent queries — powers `expensiveQueries`.
    /// Loaded from the persisted audit doc at boot; every recorded query is also
    /// written through to `{table}/_audit/query-history.json` under optimistic
    /// CAS, so the audit trail survives restarts (the audit endpoint reads the
    /// persisted doc, which collects records from all replicas).
    query_history: Arc<tokio::sync::Mutex<VecDeque<QueryRecord>>>,
    spend_cache: Arc<tokio::sync::Mutex<spend::Samples>>,
    /// Observability for the background auto-compaction scheduler. Updated by the
    /// scheduler task; read (with a live pending count) by `/v1/metrics`.
    compaction: Arc<CompactionMetrics>,
    /// The `Clock` seam (ADR-001). Every time read in this service goes through
    /// here — never `SystemTime::now()` directly — so a test can substitute
    /// `SimClock` and drive the service in logical time. `RealClock` in prod.
    clock: Arc<dyn Clock>,
    /// One object-store client for the process. Building an S3 client per
    /// request pays TLS/config setup on every query; the client is stateless
    /// apart from that configuration, so it is shared.
    store: Store,
    /// Shared, bounded Parquet metadata + schema cache. Scoped to this store and
    /// table; per-query execution memory remains isolated in the engine.
    query_cache: Arc<QueryCache>,
    executor: Arc<dyn ServingExecutor>,
    dashboard_cache: Option<Arc<DashboardCache>>,
    /// Audit records are persisted by one background writer. Handlers enqueue a
    /// job and wait (bounded) for its acknowledgement, so a healthy store makes
    /// the record durable before the response is released. The queue bounds
    /// memory; a full queue falls back to a direct append.
    audit_tx: tokio::sync::mpsc::Sender<AuditJob>,
}

#[derive(Default)]
struct DashboardCache {
    latest: tokio::sync::Mutex<Option<DashboardSnapshot>>,
    hits: AtomicU64,
}

struct DashboardSnapshot {
    files: Vec<Box<str>>,
    span: (i64, i64),
    aggregates: Arc<DashboardAggregates>,
}

#[derive(Default)]
struct DashboardAggregates {
    services: Vec<Value>,
    histogram: Vec<Value>,
}

impl DashboardSnapshot {
    fn accepts(manifest: &Manifest) -> bool {
        manifest.files.len() <= 1024
            && manifest.files.iter().all(|file| {
                file.tier != Tier::Cold && file.path.len() <= 256 && file.is_immutable_key()
            })
    }

    fn matches(&self, manifest: &Manifest, span: (i64, i64)) -> bool {
        self.span == span
            && self
                .files
                .iter()
                .map(Box::as_ref)
                .eq(manifest.files.iter().map(|f| f.path.as_str()))
    }
}

impl AppState {
    fn ingest_phase_timer(&self, phase: IngestPhase) -> Option<PhaseTimer<'_>> {
        self.ingest_phases
            .as_ref()
            .map(|metrics| metrics.timer(self.clock.as_ref(), phase))
    }
}

/// Counters for background auto-compaction. The live "pending files" figure is
/// computed on demand from the manifest (see [`h_metrics`]); these track history.
struct CompactionMetrics {
    /// Clock time (epoch ms) at which the last merging run finished — a
    /// timestamp, not a duration (0 = never). Read through the `Clock` seam, so
    /// under simulation this is logical time.
    last_run_ms: AtomicU64,
    /// Scheduler runs that actually merged files.
    runs_total: AtomicU64,
    /// Files merged across all runs.
    files_merged_total: AtomicU64,
}

impl CompactionMetrics {
    fn new() -> Self {
        Self {
            last_run_ms: AtomicU64::new(0),
            runs_total: AtomicU64::new(0),
            files_merged_total: AtomicU64::new(0),
        }
    }
}

/// The authenticated caller, stashed in request extensions by `require_auth` and
/// read by handlers that record who did what. Absent when auth is off.
#[derive(Clone)]
struct Identity(String);

/// One recorded query kept in the audit ring and the persisted audit doc.
#[derive(Clone, Serialize, Deserialize)]
struct QueryRecord {
    /// Unique record id. Used to make retried/batched audit appends idempotent
    /// across CAS conflicts and replica handoffs. Empty on records written before
    /// ids existed; those are never deduplicated (and are never rewritten).
    #[serde(default)]
    id: String,
    ts_millis: i64,
    user: String,
    sql: String,
    scanned_bytes: u64,
    cost_usd: f64,
    /// Coldest tier the scan touched ("hot"/"warm"/"cold").
    tier: String,
}

/// Observability for the durable audit writer.
#[derive(Default)]
struct AuditMetrics {
    /// Records waiting for the worker (approximate under concurrency).
    queued: AtomicU64,
    /// Enqueues that found the bounded queue full.
    saturated: AtomicU64,
    /// Batches that could not be persisted after retries.
    failed: AtomicU64,
    /// Handler waits that exceeded the acknowledgement deadline (the record may
    /// still land later; the response was already released fail-open).
    timed_out: AtomicU64,
    /// Records persisted and acknowledged.
    acked: AtomicU64,
    /// Last handler wait, microseconds.
    last_wait_us: AtomicU64,
}

/// One queued record plus the channel used to tell the handler when it is durable.
struct AuditJob {
    rec: QueryRecord,
    ack: tokio::sync::oneshot::Sender<Result<(), String>>,
    audit_started_us: u64,
}

/// Counters for query admission (issue #29).
#[derive(Default)]
struct AdmissionMetrics {
    admitted: AtomicU64,
    cheap: AtomicU64,
    queued: AtomicU64,
    shed: AtomicU64,
    /// Last wait for a heavy permit, microseconds.
    last_wait_us: AtomicU64,
}

/// Node-local query admission. Heavy queries share `heavy`; one permit is
/// reserved for cheap (small LIMIT / small scan) traffic so a dashboard query
/// cannot starve behind full-scan aggregates.
struct Admission {
    heavy: Arc<tokio::sync::Semaphore>,
    /// Empty when `max == 1`: the single permit is shared, not duplicated.
    cheap: Arc<tokio::sync::Semaphore>,
    cheap_lane: bool,
    max: usize,
    clock: Arc<dyn Clock>,
    metrics: AdmissionMetrics,
}

#[derive(Debug)]
struct AdmissionPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
}

/// Queue-depth accounting that is released even when the waiting request is
/// cancelled. A plain fetch_sub after `timeout` leaks the gauge on cancellation.
struct QueueDepthGuard<'a> {
    metrics: &'a AdmissionMetrics,
}

impl Drop for QueueDepthGuard<'_> {
    fn drop(&mut self) {
        self.metrics.queued.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Admission {
    fn new(max_concurrent: usize, cheap_permits: usize, clock: Arc<dyn Clock>) -> Self {
        let max = max_concurrent.max(1);
        // One slot is reserved for cheap traffic only when there is more than
        // one slot. At max=1 there is exactly one permit in total; cheap and
        // heavy share it rather than creating a second, over-budget permit.
        let cheap = cheap_permits.min(max - 1);
        let heavy = max - cheap;
        Self {
            heavy: Arc::new(tokio::sync::Semaphore::new(heavy)),
            cheap: Arc::new(tokio::sync::Semaphore::new(cheap)),
            cheap_lane: cheap > 0,
            max,
            clock,
            metrics: AdmissionMetrics::default(),
        }
    }

    fn depth(&self) -> usize {
        self.max
            .saturating_sub(self.heavy.available_permits() + self.cheap.available_permits())
    }

    async fn admit(&self, cheap: bool, wait: Duration) -> Result<AdmissionPermit, usize> {
        let started = self.clock.monotonic_micros();
        if cheap {
            if self.cheap_lane {
                if let Ok(permit) = self.cheap.clone().try_acquire_owned() {
                    self.metrics.cheap.fetch_add(1, Ordering::Relaxed);
                    self.metrics.admitted.fetch_add(1, Ordering::Relaxed);
                    return Ok(AdmissionPermit { _permit: permit });
                }
            }
            if let Ok(permit) = self.heavy.clone().try_acquire_owned() {
                self.metrics.cheap.fetch_add(1, Ordering::Relaxed);
                self.metrics.admitted.fetch_add(1, Ordering::Relaxed);
                return Ok(AdmissionPermit { _permit: permit });
            }
        }

        // Cheap traffic queues on its reserved lane when one exists; with
        // max=1 it shares the heavy queue rather than inventing a permit.
        let use_cheap_lane = cheap && self.cheap_lane;
        let queue = if use_cheap_lane {
            self.cheap.clone()
        } else {
            self.heavy.clone()
        };
        let queue_wait = if use_cheap_lane {
            CHEAP_LANE_WAIT.max(wait)
        } else {
            wait
        };
        let _queued = QueueDepthGuard {
            metrics: &self.metrics,
        };
        self.metrics.queued.fetch_add(1, Ordering::Relaxed);
        let acquired = tokio::time::timeout(queue_wait, queue.acquire_owned()).await;
        self.metrics.last_wait_us.store(
            self.clock.monotonic_micros().saturating_sub(started),
            Ordering::Relaxed,
        );
        match acquired {
            Ok(Ok(permit)) => {
                self.metrics.admitted.fetch_add(1, Ordering::Relaxed);
                if cheap {
                    self.metrics.cheap.fetch_add(1, Ordering::Relaxed);
                }
                Ok(AdmissionPermit { _permit: permit })
            }
            _ => {
                self.metrics.shed.fetch_add(1, Ordering::Relaxed);
                Err(self.depth())
            }
        }
    }
}

const QUERY_HISTORY_CAP: usize = 500;

/// Bounded audit queue. A full queue triggers a short wait, then a direct
/// append fallback rather than dropping the record.
const AUDIT_QUEUE_CAPACITY: usize = 1024;
/// Max records coalesced into one conditional append.
const AUDIT_BATCH_MAX: usize = 64;
/// One end-to-end fail-open deadline for enqueue, acknowledgement, and the
/// direct-append fallback. Generous relative to a healthy local PUT, short
/// enough that a sick store cannot hold a query.
const AUDIT_DEADLINE: Duration = Duration::from_millis(250);
/// Cheap queries queue on their reserved lane for up to this long. Keeps a
/// dashboard LIMIT query from being shed just because two arrived at once.
const CHEAP_LANE_WAIT: Duration = Duration::from_secs(1);
/// How long shutdown may spend draining queued audit records.
const AUDIT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// The persisted audit trail: `{table}/_audit/query-history.json`, oldest first,
/// trimmed to [`QUERY_HISTORY_CAP`]. Appended under optimistic CAS (same
/// discipline as the manifest) so concurrent reader replicas don't clobber each
/// other's records.
#[derive(Default, Clone, Serialize, Deserialize)]
struct AuditDoc {
    queries: Vec<QueryRecord>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    evicted_retrieval_usd: std::collections::BTreeMap<u64, f64>,
}

fn audit_path(table: &str) -> ObjPath {
    ObjPath::from(format!("{table}/_audit/query-history.json"))
}

/// Missing → empty. Keep the version of any existing object so the append
/// can repair invalid JSON with a conditional write.
async fn read_audit(
    s: &Store,
    table: &str,
) -> anyhow::Result<(bytes::Bytes, Option<UpdateVersion>)> {
    match s.get(&audit_path(table)).await {
        Ok(res) => {
            let version = Some(UpdateVersion {
                e_tag: res.meta.e_tag.clone(),
                version: res.meta.version.clone(),
            });
            let bytes = res.bytes().await.context("reading audit doc")?;
            Ok((bytes, version))
        }
        Err(object_store::Error::NotFound { .. }) => Ok((bytes::Bytes::new(), None)),
        Err(e) => Err(e).context("loading audit doc"),
    }
}

async fn load_audit(s: &Store, table: &str) -> anyhow::Result<(AuditDoc, Option<UpdateVersion>)> {
    let (bytes, version) = read_audit(s, table).await?;
    Ok((serde_json::from_slice(&bytes).unwrap_or_default(), version))
}

/// Append one record to the persisted audit doc under optimistic CAS: reload,
/// append, trim, conditional put; retry on conflict (another replica appended
/// first). Backends without conditional puts fall back to a plain put — correct
/// under the single-writer deployment model.
async fn append_audit(s: &Store, table: &str, rec: QueryRecord) -> anyhow::Result<()> {
    for _ in 0..4 {
        let (mut doc, version) = load_audit(s, table).await?;
        append_records_to_doc(&mut doc, vec![rec.clone()]);
        let bytes = serde_json::to_vec(&doc).context("serializing audit doc")?;
        let mode = match version {
            Some(v) => PutMode::Update(v),
            None => PutMode::Create,
        };
        match s
            .put_opts(
                &audit_path(table),
                bytes.clone().into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => continue,
            Err(object_store::Error::NotImplemented { .. }) => {
                s.put(&audit_path(table), bytes.into())
                    .await
                    .context("writing audit doc (no-CAS fallback)")?;
                return Ok(());
            }
            Err(e) => return Err(e).context("committing audit doc"),
        }
    }
    anyhow::bail!("audit append failed after retries under contention")
}

/// In-process view of the audit doc, so a healthy append is one conditional PUT
/// instead of a GET + PUT. A CAS conflict discards it and reloads.
struct AuditCache {
    doc: AuditDoc,
    version: Option<UpdateVersion>,
    /// Store does not implement conditional puts; use last-write-wins.
    no_cas: bool,
}

/// Append records, de-duplicating by record id. Ids are unique per process and
/// monotonic; empty ids are legacy records and are never matched against.
fn append_records_to_doc(doc: &mut AuditDoc, records: Vec<QueryRecord>) {
    let mut known: std::collections::HashSet<String> = doc
        .queries
        .iter()
        .filter(|r| !r.id.is_empty())
        .map(|r| r.id.clone())
        .collect();
    for rec in records {
        if rec.id.is_empty() || known.insert(rec.id.clone()) {
            doc.queries.push(rec);
        }
    }
    if doc.queries.len() > QUERY_HISTORY_CAP {
        let excess = doc.queries.len() - QUERY_HISTORY_CAP;
        for old in doc.queries.drain(..excess) {
            spend::retire_cost(&mut doc.evicted_retrieval_usd, &old);
        }
    }
}

#[derive(Default)]
struct AuditBatchTiming {
    read_us: u64,
    decode_us: u64,
    prepare_us: u64,
    conditional_put_us: u64,
    plain_put_us: u64,
    backoff_us: u64,
    attempts: u32,
}

async fn commit_audit_batch(
    s: &Store,
    table: &str,
    cache: &mut Option<AuditCache>,
    records: Vec<QueryRecord>,
    clock: &dyn Clock,
    timing: &mut AuditBatchTiming,
) -> anyhow::Result<()> {
    let now = || clock.monotonic_micros();
    for attempt in 0..8 {
        timing.attempts += 1;
        if cache.is_none() {
            let read_start = now();
            let loaded = read_audit(s, table).await;
            let decode_start = now();
            timing.read_us += decode_start.saturating_sub(read_start);
            let (bytes, version) = loaded?;
            let doc = serde_json::from_slice(&bytes).unwrap_or_default();
            timing.decode_us += now().saturating_sub(decode_start);
            *cache = Some(AuditCache {
                doc,
                version,
                no_cas: false,
            });
        }
        let entry = cache.as_mut().expect("just loaded");
        let prepare_start = now();
        let mut doc = entry.doc.clone();
        append_records_to_doc(&mut doc, records.clone());
        let serialized = serde_json::to_vec(&doc);
        timing.prepare_us += now().saturating_sub(prepare_start);
        let bytes = serialized.context("serializing audit doc")?;
        if entry.no_cas {
            let put_start = now();
            let written = s.put(&audit_path(table), bytes.into()).await;
            timing.plain_put_us += now().saturating_sub(put_start);
            written.context("writing audit doc (no-CAS fallback)")?;
            entry.doc = doc;
            return Ok(());
        }
        let mode = match &entry.version {
            Some(v) => PutMode::Update(v.clone()),
            None => PutMode::Create,
        };
        let put_start = now();
        let written = s
            .put_opts(
                &audit_path(table),
                bytes.clone().into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await;
        timing.conditional_put_us += now().saturating_sub(put_start);
        match written {
            Ok(res) => {
                entry.doc = doc;
                entry.version = match (res.e_tag, res.version) {
                    (None, None) => {
                        // No usable version token: degrade this cache entry to a
                        // plain put rather than looping on Create.
                        entry.no_cas = true;
                        None
                    }
                    (e_tag, version) => Some(UpdateVersion { e_tag, version }),
                };
                return Ok(());
            }
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => {
                *cache = None; // stale; reload and retry
            }
            Err(object_store::Error::NotImplemented { .. }) => {
                entry.no_cas = true;
                let put_start = now();
                let written = s.put(&audit_path(table), bytes.into()).await;
                timing.plain_put_us += now().saturating_sub(put_start);
                written.context("writing audit doc (no-CAS fallback)")?;
                entry.doc = doc;
                entry.version = None;
                return Ok(());
            }
            Err(e) => {
                // A transient store error is not a conflict: retry the same
                // cached doc a few times before releasing the handler fail-open.
                if attempt < 3 {
                    let backoff_start = now();
                    tokio::time::sleep(Duration::from_millis(10 * (attempt as u64 + 1))).await;
                    timing.backoff_us += now().saturating_sub(backoff_start);
                    continue;
                }
                return Err(e).context("committing audit doc");
            }
        }
    }
    anyhow::bail!("audit append failed after retries under contention")
}

/// One durable-audit worker. It coalesces whatever is already queued into one
/// conditional append, then acknowledges every record in that batch. A failed
/// batch is reported to its waiters and counted; the query itself stays
/// fail-open.
async fn audit_worker(
    s: Store,
    table: String,
    clock: Arc<dyn Clock>,
    mut rx: tokio::sync::mpsc::Receiver<AuditJob>,
    metrics: Arc<AuditMetrics>,
) {
    let mut cache: Option<AuditCache> = None;
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        while batch.len() < AUDIT_BATCH_MAX {
            match rx.try_recv() {
                Ok(job) => batch.push(job),
                Err(_) => break,
            }
        }
        let batch_started_us = clock.monotonic_micros();
        let records: Vec<QueryRecord> = batch.iter().map(|j| j.rec.clone()).collect();
        let mut timing = AuditBatchTiming::default();
        let result =
            commit_audit_batch(&s, &table, &mut cache, records, clock.as_ref(), &mut timing)
                .await
                .map_err(|e| format!("{e:#}"));
        let batch_elapsed_us = clock.monotonic_micros().saturating_sub(batch_started_us);
        match &result {
            Ok(()) => {
                metrics
                    .acked
                    .fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
            Err(_) => {
                metrics.failed.fetch_add(1, Ordering::Relaxed);
            }
        }
        let batch_size = batch.len();
        for job in batch {
            let _ = metrics
                .queued
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    Some(n.saturating_sub(1))
                });
            if job.ack.send(result.clone()).is_err() {
                tracing::warn!(
                    batch_size,
                    before_batch_us = batch_started_us.saturating_sub(job.audit_started_us),
                    batch_elapsed_us,
                    persisted = result.is_ok(),
                    audit_read_us = timing.read_us,
                    audit_decode_us = timing.decode_us,
                    audit_prepare_us = timing.prepare_us,
                    audit_conditional_put_us = timing.conditional_put_us,
                    audit_plain_put_us = timing.plain_put_us,
                    audit_backoff_us = timing.backoff_us,
                    audit_attempts = timing.attempts,
                    "audit acknowledgement receiver closed before worker reply"
                );
            }
        }
    }
}

/// Enqueue one audit record and wait for durability under one end-to-end
/// deadline. A full queue gets whatever budget remains, then a direct append.
/// Any failure/timeout is counted and the query proceeds fail-open.
async fn persist_audit(st: &AppState, rec: QueryRecord) {
    persist_audit_with(st, rec, AUDIT_DEADLINE).await
}

/// Remaining time against an absolute monotonic deadline.
fn remaining_us(deadline_us: u64, now_us: u64) -> Option<Duration> {
    (deadline_us > now_us).then(|| Duration::from_micros(deadline_us - now_us))
}

async fn persist_audit_with(st: &AppState, rec: QueryRecord, deadline: Duration) {
    let started = st.clock.monotonic_micros();
    let deadline_us = started.saturating_add(deadline.as_micros() as u64);
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
    let job = AuditJob {
        rec: rec.clone(),
        ack: ack_tx,
        audit_started_us: started,
    };
    st.audit.queued.fetch_add(1, Ordering::Relaxed);

    let queued = match st.audit_tx.try_send(job) {
        Ok(()) => true,
        Err(tokio::sync::mpsc::error::TrySendError::Full(job)) => {
            st.audit.saturated.fetch_add(1, Ordering::Relaxed);
            match remaining_us(deadline_us, st.clock.monotonic_micros()) {
                Some(left) => matches!(
                    tokio::time::timeout(left, st.audit_tx.send(job)).await,
                    Ok(Ok(()))
                ),
                None => false,
            }
        }
        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
    };

    if queued {
        match remaining_us(deadline_us, st.clock.monotonic_micros()) {
            Some(left) => match tokio::time::timeout(left, ack_rx).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => {
                    tracing::warn!(error = %e, "audit persistence failed; query remains fail-open");
                }
                Ok(Err(_)) => {
                    st.audit.failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!("audit worker dropped an acknowledgement");
                }
                Err(_) => {
                    st.audit.timed_out.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!("audit acknowledgement timed out; query remains fail-open");
                }
            },
            None => {
                st.audit.timed_out.fetch_add(1, Ordering::Relaxed);
            }
        }
    } else {
        st.audit.queued.fetch_sub(1, Ordering::Relaxed);
        // Saturated or worker gone: do the CAS append ourselves, still inside
        // the same request deadline. A stalled append cannot outlive it.
        match remaining_us(deadline_us, st.clock.monotonic_micros()) {
            Some(left) => {
                match tokio::time::timeout(left, append_audit(&st.store, st.table.as_str(), rec))
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        st.audit.failed.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(error = %e, "direct audit append failed; query remains fail-open");
                    }
                    Err(_) => {
                        st.audit.timed_out.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            "direct audit append deadline exceeded; query remains fail-open"
                        );
                    }
                }
            }
            None => {
                st.audit.timed_out.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    st.audit.last_wait_us.store(
        st.clock.monotonic_micros().saturating_sub(started),
        Ordering::Relaxed,
    );
}

/// The replica prefix makes ids unique even when two replicas observe the same
/// clock reading and both local counters start at zero.
fn next_audit_id(st: &AppState) -> String {
    format!(
        "{}-{}",
        st.audit_replica,
        st.audit_seq.fetch_add(1, Ordering::Relaxed)
    )
}

/// Minimal, dependency-free Prometheus metrics for the service: request counts by
/// status class and a real request-latency histogram. Recorded by the
/// `track_metrics` middleware, rendered at `GET /metrics`.
struct HttpMetrics {
    /// Requests bucketed by status class: [2xx, 4xx, 5xx, other].
    by_class: [AtomicU64; 4],
    /// Non-cumulative latency-bucket counts, aligned to `LATENCY_BUCKETS_MS`
    /// (last slot is the +Inf overflow).
    latency: [AtomicU64; 12],
    latency_sum_ms: AtomicU64,
    latency_count: AtomicU64,
    /// Domain counters.
    ingest_records: AtomicU64,
    queries: AtomicU64,
    alert_completed: AtomicU64,
    alert_shed: AtomicU64,
    alert_failed: AtomicU64,
    alert_disabled: AtomicU64,
    alert_pass_failed: AtomicU64,
}

/// Upper bounds (ms) for the latency histogram; a trailing +Inf bucket is implied.
const LATENCY_BUCKETS_MS: [f64; 11] = [
    5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0,
];

impl HttpMetrics {
    fn new() -> Self {
        Self {
            by_class: Default::default(),
            latency: Default::default(),
            latency_sum_ms: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
            ingest_records: AtomicU64::new(0),
            queries: AtomicU64::new(0),
            alert_completed: AtomicU64::new(0),
            alert_shed: AtomicU64::new(0),
            alert_failed: AtomicU64::new(0),
            alert_disabled: AtomicU64::new(0),
            alert_pass_failed: AtomicU64::new(0),
        }
    }

    fn observe(&self, latency_ms: f64, status: u16) {
        let class = match status {
            200..=299 => 0,
            400..=499 => 1,
            500..=599 => 2,
            _ => 3,
        };
        self.by_class[class].fetch_add(1, Ordering::Relaxed);
        let idx = LATENCY_BUCKETS_MS
            .iter()
            .position(|&b| latency_ms <= b)
            .unwrap_or(LATENCY_BUCKETS_MS.len()); // +Inf overflow slot
        self.latency[idx].fetch_add(1, Ordering::Relaxed);
        self.latency_sum_ms
            .fetch_add(latency_ms as u64, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Finite upper bound of the nearest-rank p99 across completed HTTP handlers.
    /// The extra counter contains durations above the largest finite bucket.
    fn http_latency(&self) -> Value {
        let counts = self
            .latency
            .each_ref()
            .map(|bucket| bucket.load(Ordering::Relaxed));
        let samples: u64 = counts.iter().sum();
        let rank = samples - samples / 100;
        let mut cumulative = 0;
        let upper_ms = LATENCY_BUCKETS_MS
            .iter()
            .zip(counts)
            .find_map(|(&bound, count)| {
                cumulative += count;
                (rank > 0 && cumulative >= rank).then_some(bound)
            });
        json!({
            "samples": samples,
            "p99UpperMs": upper_ms,
            "overflowAboveMs": LATENCY_BUCKETS_MS.last(),
            "population": "all_http_handlers",
            "window": "since_process_start",
        })
    }

    /// Render Prometheus text exposition format.
    fn render(&self) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut out = String::new();
        out.push_str("# HELP verdigris_http_requests_total HTTP requests by status class.\n");
        out.push_str("# TYPE verdigris_http_requests_total counter\n");
        for (i, class) in ["2xx", "4xx", "5xx", "other"].iter().enumerate() {
            out.push_str(&format!(
                "verdigris_http_requests_total{{class=\"{class}\"}} {}\n",
                g(&self.by_class[i])
            ));
        }
        out.push_str("# HELP verdigris_http_request_duration_seconds Request latency.\n");
        out.push_str("# TYPE verdigris_http_request_duration_seconds histogram\n");
        let mut cumulative = 0u64;
        for (i, &bound) in LATENCY_BUCKETS_MS.iter().enumerate() {
            cumulative += g(&self.latency[i]);
            out.push_str(&format!(
                "verdigris_http_request_duration_seconds_bucket{{le=\"{}\"}} {cumulative}\n",
                bound / 1000.0
            ));
        }
        cumulative += g(&self.latency[LATENCY_BUCKETS_MS.len()]);
        out.push_str(&format!(
            "verdigris_http_request_duration_seconds_bucket{{le=\"+Inf\"}} {cumulative}\n"
        ));
        out.push_str(&format!(
            "verdigris_http_request_duration_seconds_sum {}\n",
            g(&self.latency_sum_ms) as f64 / 1000.0
        ));
        out.push_str(&format!(
            "verdigris_http_request_duration_seconds_count {}\n",
            g(&self.latency_count)
        ));
        out.push_str("# HELP verdigris_ingest_records_total Log records accepted by ingest.\n");
        out.push_str("# TYPE verdigris_ingest_records_total counter\n");
        out.push_str(&format!(
            "verdigris_ingest_records_total {}\n",
            g(&self.ingest_records)
        ));
        out.push_str("# HELP verdigris_queries_total Queries executed.\n");
        out.push_str("# TYPE verdigris_queries_total counter\n");
        out.push_str(&format!("verdigris_queries_total {}\n", g(&self.queries)));
        out.push_str("# HELP verdigris_alert_evaluations_total Rules by outcome in committed background passes.\n");
        out.push_str("# TYPE verdigris_alert_evaluations_total counter\n");
        for (outcome, counter) in [
            ("completed", &self.alert_completed),
            ("shed", &self.alert_shed),
            ("failed", &self.alert_failed),
            ("disabled", &self.alert_disabled),
        ] {
            out.push_str(&format!(
                "verdigris_alert_evaluations_total{{outcome=\"{outcome}\"}} {}\n",
                g(counter)
            ));
        }
        out.push_str("# HELP verdigris_alert_evaluation_pass_failures_total Uncommitted background evaluation passes.\n");
        out.push_str("# TYPE verdigris_alert_evaluation_pass_failures_total counter\n");
        out.push_str(&format!(
            "verdigris_alert_evaluation_pass_failures_total {}\n",
            g(&self.alert_pass_failed)
        ));
        out
    }
}

/// What the metrics middleware needs. A named struct rather than a tuple so the
/// fields are self-describing and a future addition is a one-line change here
/// instead of an edit at both the handler signature and the layer call — and so
/// two same-shaped `Arc` fields cannot be silently swapped.
#[derive(Clone)]
struct MetricsCtx {
    metrics: Arc<HttpMetrics>,
    clock: Arc<dyn Clock>,
}

/// Middleware: time every request and record its status + latency.
async fn track_metrics(
    State(MetricsCtx { metrics, clock }): State<MetricsCtx>,
    req: Request,
    next: Next,
) -> Response {
    // Durations come from the monotonic reading, never from `now_millis`: wall
    // time can step (NTP) and its millisecond resolution would round every
    // sub-millisecond request to zero, flattening the p50 of fast endpoints.
    let start = clock.monotonic_micros();
    let res = next.run(req).await;
    let micros = clock.monotonic_micros().saturating_sub(start);
    metrics.observe(micros as f64 / 1000.0, res.status().as_u16());
    res
}

/// `GET /metrics` — Prometheus text exposition for the service itself. Open (no
/// auth), like `/healthz`, so a scraper can always reach it.
async fn h_prometheus(State(st): State<AppState>) -> Response {
    let mut body = st.metrics.render();
    if let Some(metrics) = &st.ingest_phases {
        body.push_str(concat!(
            "# TYPE verdigris_ingest_phase_observations_total counter\n",
            "# TYPE verdigris_ingest_phase_microseconds_total counter\n",
            "# TYPE verdigris_ingest_phase_microseconds_max gauge\n",
        ));
        let (payload_bytes, conflicts) = metrics.manifest_totals();
        let _ = write!(
            body,
            concat!(
                "# TYPE verdigris_ingest_manifest_payload_bytes_total counter\n",
                "verdigris_ingest_manifest_payload_bytes_total {}\n",
                "# TYPE verdigris_ingest_manifest_cas_conflicts_total counter\n",
                "verdigris_ingest_manifest_cas_conflicts_total {}\n",
            ),
            payload_bytes, conflicts
        );
        for phase in IngestPhase::ALL {
            let (total_us, max_us, count) = metrics.totals(phase);
            let phase = phase.label();
            let _ = write!(
                body,
                concat!(
                    "verdigris_ingest_phase_observations_total{{phase=\"{0}\"}} {1}\n",
                    "verdigris_ingest_phase_microseconds_total{{phase=\"{0}\"}} {2}\n",
                    "verdigris_ingest_phase_microseconds_max{{phase=\"{0}\"}} {3}\n",
                ),
                phase, count, total_us, max_us,
            );
        }
    }
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}

/// An error response: a status code + a JSON `{ "error": ... }` body. Defaults to
/// 500; query/parse failures use 400 so the client can tell a broken query from
/// zero matches.
struct AppError {
    status: StatusCode,
    message: String,
    retry_after_s: Option<u64>,
    extra: Option<Value>,
}

impl AppError {
    fn bad_request(e: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: e.to_string(),
            retry_after_s: None,
            extra: None,
        }
    }

    fn with_status(status: StatusCode, e: impl std::fmt::Display) -> Self {
        Self {
            status,
            message: e.to_string(),
            retry_after_s: None,
            extra: None,
        }
    }

    /// Admission shed: 429 with the current queue depth and a retry hint.
    fn overloaded(depth: usize, retry_after_s: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            message: format!(
                "query admission queue is full (depth {depth}); retry in {retry_after_s}s"
            ),
            retry_after_s: Some(retry_after_s),
            extra: Some(json!({ "queueDepth": depth })),
        }
    }

    /// Cost/admission gate: the scan is larger than the configured budget.
    fn scan_over_budget(estimate: &verdigris_core::estimate::QueryEstimate, max_gib: f64) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: format!(
                "query would scan {:.2} GiB, over the {:.2} GiB admission budget",
                estimate.scan_gib, max_gib
            ),
            retry_after_s: None,
            extra: Some(json!({
                "scanBytes": estimate.scan_bytes,
                "scanGB": estimate.scan_gib,
                "costUsd": estimate.cost_usd,
                "filesTouched": estimate.files_touched,
                "filesTotal": estimate.files_total,
                "maxScanGB": max_gib
            })),
        }
    }

    /// Map a query-engine failure to a status the client can act on.
    ///
    /// An oversized result is 413, not 400 or 500: the query was valid and the
    /// server is healthy — the client simply asked for more than it is allowed to
    /// receive, and the message says how to ask for less. Everything else (parse
    /// errors, unknown columns) stays 400, as query failures always have.
    fn from_query(e: anyhow::Error) -> Self {
        match e.downcast_ref::<ResultTooLarge>() {
            Some(too_large) => Self::with_status(StatusCode::PAYLOAD_TOO_LARGE, too_large),
            None => Self::bad_request(e),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let mut body = json!({ "error": self.message });
        if let (Some(extra), Some(obj)) = (self.extra, body.as_object_mut()) {
            if let Some(extra) = extra.as_object() {
                for (k, v) in extra {
                    obj.insert(k.clone(), v.clone());
                }
            }
        }
        let mut res = (self.status, Json(body)).into_response();
        if let Some(secs) = self.retry_after_s {
            res.headers_mut()
                .insert(RETRY_AFTER, secs.to_string().parse().expect("header value"));
        }
        res
    }
}

impl<E: Into<anyhow::Error>> From<E> for AppError {
    fn from(e: E) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.into().to_string(),
            retry_after_s: None,
            extra: None,
        }
    }
}

type ApiResult = Result<Json<Value>, AppError>;

/// The query memory ceilings for this deployment (issue #2). Cheap to build, so
/// it's derived per call rather than cached on `AppState`.
fn limits(st: &AppState) -> QueryLimits {
    QueryLimits::from_config(&st.cfg.query)
}

fn store(st: &AppState) -> anyhow::Result<Store> {
    Ok(st.store.clone())
}

fn check_scan_budget(
    cfg: &verdigris_core::config::QueryConfig,
    scan_bytes: u64,
) -> Result<(), AppError> {
    let max_scan_gib = cfg.max_scan_gib;
    if max_scan_gib > 0.0 {
        let max_bytes = (max_scan_gib * cost::GIB) as u64;
        if scan_bytes > max_bytes {
            let throughput = cfg.modeled_mibps_per_core * cfg.cores as f64 * 1024.0 * 1024.0;
            let est = verdigris_core::estimate::QueryEstimate {
                scan_bytes,
                scan_gib: scan_bytes as f64 / cost::GIB,
                cost_usd: 0.0,
                restore_ms: 0,
                scan_ms: (scan_bytes as f64 / throughput * 1000.0) as u64,
                cold_restore: false,
                files_touched: 0,
                files_total: 0,
                per_tier: Vec::new(),
            };
            return Err(AppError::scan_over_budget(&est, max_scan_gib));
        }
    }
    Ok(())
}

/// Apply the cost gate and acquire a node admission permit. The permit is held
/// for the whole request (rows and any optional histogram), then released on
/// drop. Cheap traffic gets the reserved lane.
async fn admit_scan_with(
    admission: &Admission,
    cfg: &verdigris_core::config::QueryConfig,
    scan_bytes: u64,
    cheap: bool,
    wait: Duration,
) -> Result<AdmissionPermit, AppError> {
    check_scan_budget(cfg, scan_bytes)?;
    admission
        .admit(cheap, wait)
        .await
        .map_err(|depth| AppError::overloaded(depth, 1))
}

async fn admit_query(
    st: &AppState,
    plan: &verdigris_core::scan::ScanPlan<'_>,
    allow_point_lookup: bool,
) -> Result<AdmissionPermit, AppError> {
    let scan_bytes = plan.scanned_bytes();
    let max_scan_gib = st.cfg.query.max_scan_gib;
    if max_scan_gib > 0.0 {
        let max_bytes = (max_scan_gib * cost::GIB) as u64;
        if scan_bytes > max_bytes {
            let throughput =
                st.cfg.query.modeled_mibps_per_core * st.cfg.query.cores as f64 * 1024.0 * 1024.0;
            let est =
                verdigris_core::estimate::estimate_plan(plan, throughput, RetrievalMode::Standard);
            return Err(AppError::scan_over_budget(&est, max_scan_gib));
        }
    }
    let cheap = verdigris_query::admission::is_cheap_query(
        &plan.sql,
        st.table.as_str(),
        scan_bytes,
        &st.cfg.query,
        allow_point_lookup,
    );
    admit_scan_with(
        &st.admission,
        &st.cfg.query,
        scan_bytes,
        cheap,
        Duration::from_millis(st.cfg.query.admission_wait_ms),
    )
    .await
}

async fn manifest(st: &AppState) -> anyhow::Result<(Store, Manifest)> {
    let s = store(st)?;
    let m = verdigris_ingest::Ingestor::new(s.clone(), st.table.as_str())
        .load_manifest()
        .await?;
    Ok((s, m))
}

/// Like [`manifest`], but fetches the trigram sidecar when `preds` can use it.
///
/// Query paths take this so a plain `service:`/`level:`/time query never pays to
/// load trigrams it will not consult.
async fn manifest_for(
    st: &AppState,
    preds: &[verdigris_core::manifest::Predicate],
) -> anyhow::Result<(Store, Manifest)> {
    let s = store(st)?;
    let m = verdigris_ingest::Ingestor::new(s.clone(), st.table.as_str())
        .load_manifest_for(preds)
        .await?;
    Ok((s, m))
}

// ───────────────────────── alerting ─────────────────────────

fn alerts_path(table: &str) -> ObjPath {
    ObjPath::from(format!("{table}/_metadata/alerts.json"))
}

async fn load_alerts(s: &Store, table: &str) -> anyhow::Result<AlertsDoc> {
    Ok(load_alerts_versioned(s, table).await?.0)
}

/// Load the alerts doc plus its store version, for a CAS write-back.
async fn load_alerts_versioned(
    s: &Store,
    table: &str,
) -> anyhow::Result<(AlertsDoc, Option<UpdateVersion>)> {
    match s.get(&alerts_path(table)).await {
        Ok(res) => {
            let version = Some(UpdateVersion {
                e_tag: res.meta.e_tag.clone(),
                version: res.meta.version.clone(),
            });
            let bytes = res.bytes().await?;
            let doc = serde_json::from_slice(&bytes).context("parsing alerts.json")?;
            Ok((doc, version))
        }
        Err(object_store::Error::NotFound { .. }) => Ok((AlertsDoc::default(), None)),
        Err(e) => Err(e.into()),
    }
}

/// Save the alerts doc under optimistic CAS against the version it was loaded
/// at — the same commit discipline as the manifest, so a scheduler tick and a
/// create/delete on another replica can't clobber each other's read-modify-
/// write. `Ok(false)` = conflict: reload and redo. Backends without conditional
/// puts fall back to a plain put (correct under the single-writer model).
async fn save_alerts_cas(
    s: &Store,
    table: &str,
    doc: &AlertsDoc,
    base: Option<UpdateVersion>,
) -> anyhow::Result<bool> {
    let bytes = serde_json::to_vec_pretty(doc).context("serializing alerts.json")?;
    let mode = match base {
        Some(v) => PutMode::Update(v),
        None => PutMode::Create,
    };
    match s
        .put_opts(
            &alerts_path(table),
            bytes.clone().into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(true),
        Err(object_store::Error::Precondition { .. })
        | Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(object_store::Error::NotImplemented { .. }) => {
            s.put(&alerts_path(table), bytes.into())
                .await
                .context("writing alerts.json (no-CAS fallback)")?;
            Ok(true)
        }
        Err(e) => Err(e).context("committing alerts.json"),
    }
}

/// Retry budget for alert-doc CAS commits under contention.
const ALERTS_CAS_RETRIES: usize = 4;
const ALERT_CADENCE_MS: u64 = 15_000;

async fn admit_alert_query(
    admission: &Admission,
    cfg: &verdigris_core::config::QueryConfig,
    files: &[IndexedFile],
    wait_ms: u64,
) -> Result<AdmissionPermit, AppError> {
    let scan_bytes = files.iter().map(|f| f.bytes).sum();
    admit_scan_with(
        admission,
        cfg,
        scan_bytes,
        false,
        Duration::from_millis(wait_ms),
    )
    .await
}

/// Run a rule's SQL and pull out its single numeric result — the `v` column if
/// present, else the first numeric column of the first row.
async fn measure(
    executor: &dyn ServingExecutor,
    s: &Store,
    table: &str,
    files: &[IndexedFile],
    sql: &str,
    limits: &QueryLimits,
    _permit: AdmissionPermit,
) -> Result<f64, AppError> {
    let rows = executor
        .json(SqlRequest {
            store: s.clone(),
            table,
            files,
            sql,
            limits,
            cache: None,
            profile: None,
        })
        .await
        .map_err(AppError::from_query)?;
    let Some(Value::Object(row)) = rows.into_iter().next() else {
        return Ok(0.0);
    };
    if let Some(v) = row.get("v").and_then(Value::as_f64) {
        return Ok(v);
    }
    for val in row.values() {
        if let Some(n) = val.as_f64() {
            return Ok(n);
        }
    }
    Ok(0.0)
}

struct AlertEvaluator {
    executor: Arc<dyn ServingExecutor>,
    store: Store,
    table: Arc<String>,
    alerts_lock: Arc<tokio::sync::Mutex<()>>,
    limits: QueryLimits,
    clock: Arc<dyn Clock>,
    admission: Arc<Admission>,
    query: verdigris_core::config::QueryConfig,
    metrics: Arc<HttpMetrics>,
}

async fn evaluate_all(st: &AlertEvaluator) {
    if let Err(e) = evaluate_alert_pass(st).await {
        st.metrics.alert_pass_failed.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(error = %e, "alert scheduler pass failed");
    }
}

/// One evaluation pass over every enabled rule: measure, advance state, persist
/// under CAS, and only then fire webhooks — a notification goes out only for a
/// transition that was actually committed, so a save conflict can't double-fire.
/// The alert lock serializes this against concurrent create/delete within the process;
/// the CAS covers other replicas.
async fn evaluate_alert_pass(st: &AlertEvaluator) -> anyhow::Result<()> {
    let s = &st.store;
    let table = st.table.as_str();
    let _g = st.alerts_lock.lock().await;
    for _ in 0..ALERTS_CAS_RETRIES {
        let (mut doc, base) = load_alerts_versioned(s, table).await?;
        if doc.alerts.is_empty() {
            return Ok(());
        }
        let m = verdigris_ingest::Ingestor::new(s.clone(), table)
            .load_manifest()
            .await?;
        let files: Vec<IndexedFile> = m.files.iter().map(IndexedFile::whole).collect();
        let now = st.clock.now_millis();
        let (mut completed, mut shed, mut failed, mut disabled) = (0, 0, 0, 0);

        for a in doc.alerts.iter_mut() {
            if !a.rule.enabled {
                disabled += 1;
                continue;
            }
            let result = match admit_alert_query(
                &st.admission,
                &st.query,
                &files,
                st.query.scheduled_alert_wait_ms,
            )
            .await
            {
                Ok(permit) => {
                    measure(
                        st.executor.as_ref(),
                        s,
                        table,
                        &files,
                        &a.rule.sql,
                        &st.limits,
                        permit,
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            let value = match result {
                Ok(v) => v,
                Err(e) => {
                    if e.status == StatusCode::TOO_MANY_REQUESTS {
                        shed += 1;
                    } else {
                        failed += 1;
                    }
                    tracing::warn!(rule = %a.rule.name, error = %e.message, "alert eval failed");
                    continue;
                }
            };
            let (next, transition) = alert::evaluate(&a.rule, &a.status, value, now);
            a.status = next;
            completed += 1;
            if a.rule.webhook.is_some()
                && a.notifications
                    .should_queue(transition != Transition::Unchanged, now)
            {
                tracing::info!(rule = %a.rule.name, ?transition, value, "alert transition");
                if let Some(url) = a.rule.webhook.clone() {
                    let firing = next.state == AlertState::Firing;
                    doc.delivery_sequence = doc
                        .delivery_sequence
                        .checked_add(1)
                        .context("alert delivery sequence exhausted")?;
                    doc.pending_deliveries.push(alert::WebhookDelivery {
                        sequence: doc.delivery_sequence,
                        rule_id: a.rule.id.clone(),
                        url,
                        attempts: 0,
                        retry_at_ms: now,
                        payload: json!({
                            "alert": a.rule.name,
                            "severity": a.rule.severity,
                            "state": if firing { "firing" } else { "resolved" },
                            "value": value,
                            "threshold": a.rule.threshold,
                        }),
                    });
                }
            }
        }
        if !save_alerts_cas(s, table, &doc, base).await? {
            // Someone else committed meanwhile (create/delete/another tick):
            // redo against the fresh doc; the collected notifications describe
            // a state that never landed, so they are dropped, not sent.
            continue;
        }
        st.metrics
            .alert_completed
            .fetch_add(completed, Ordering::Relaxed);
        st.metrics.alert_shed.fetch_add(shed, Ordering::Relaxed);
        st.metrics.alert_failed.fetch_add(failed, Ordering::Relaxed);
        st.metrics
            .alert_disabled
            .fetch_add(disabled, Ordering::Relaxed);
        return Ok(());
    }
    anyhow::bail!("alert evaluation commit failed after retries under contention")
}

/// Send committed transitions in order for each rule. Retries of one failing
/// destination leave other rules eligible. A crash after POST and before CAS
/// resends the same idempotency key on the next pass.
async fn deliver_webhooks(
    s: &Store,
    table: &str,
    clock: &dyn Clock,
    client: &reqwest::Client,
) -> anyhow::Result<()> {
    let doc = load_alerts(s, table).await?;
    let mut seen = std::collections::HashSet::new();
    let now = clock.now_millis();
    for delivery in doc
        .pending_deliveries
        .iter()
        .filter(|d| seen.insert(d.rule_id.as_str()) && d.retry_at_ms <= now)
        .take(32)
    {
        let key = format!("vdg-{}-{}", auth::hash_token(table), delivery.sequence);
        let response = client
            .post(&delivery.url)
            .header("Idempotency-Key", key)
            .json(&delivery.payload)
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        let delivered = response.is_ok_and(|r| r.status().is_success());
        record_webhook_result(s, table, delivery, delivered, clock.now_millis()).await?;
    }
    Ok(())
}

async fn record_webhook_result(
    s: &Store,
    table: &str,
    delivery: &alert::WebhookDelivery,
    delivered: bool,
    now: u64,
) -> anyhow::Result<()> {
    for _ in 0..ALERTS_CAS_RETRIES {
        let (mut doc, base) = load_alerts_versioned(s, table).await?;
        let Some(i) = doc
            .pending_deliveries
            .iter()
            .position(|d| d.sequence == delivery.sequence)
        else {
            return Ok(());
        };
        if delivered {
            doc.pending_deliveries.remove(i);
        } else if doc.pending_deliveries[i].attempts == delivery.attempts {
            doc.pending_deliveries[i].retry_after_failure(now);
        } else {
            return Ok(());
        }
        if save_alerts_cas(s, table, &doc, base).await? {
            return Ok(());
        }
    }
    anyhow::bail!("alert delivery result could not be committed after retries")
}

/// One compaction-scheduler tick. Reads the manifest, and if any single tier has
/// at least `trigger` files pending a merge, runs a compaction pass and records
/// what it merged. Cheap when nothing is pending (no data is touched). Holds the
/// ingest lock across the pass to avoid CAS thrash with local ingests (cross-
/// replica writers are still resolved by the manifest CAS inside `compact`).
#[allow(clippy::too_many_arguments)]
async fn scheduled_compaction_tick(
    s: &Store,
    table: &str,
    ingest_lock: &tokio::sync::Mutex<()>,
    clock: &Arc<dyn Clock>,
    cfg: &verdigris_core::config::CompactionConfig,
    minute_summaries: bool,
    metrics: &CompactionMetrics,
    phases: Option<&IngestPhaseMetrics>,
) -> anyhow::Result<()> {
    clock
        .sleep(cfg.interval_secs.max(1).saturating_mul(1_000))
        .await;
    let target_bytes = cfg.target_bytes();
    let retired_grace_ms = cfg.retired_grace_ms();
    let ingestor = verdigris_ingest::Ingestor::new(s.clone(), table)
        .with_clock(clock.clone())
        .with_retired_grace_ms(retired_grace_ms)
        .with_minute_summaries(minute_summaries);
    // Reclaim expired tombstones even when there is no merge work this tick:
    // otherwise the last compaction's old files would stay forever once the
    // backlog falls below the trigger.
    if let Err(e) = ingestor.reclaim_retired(retired_grace_ms).await {
        tracing::warn!(error = %e, "retired-file reclamation failed");
    }
    let manifest = ingestor.load_manifest().await?;
    let max_tier_pending = verdigris_ingest::pending_compaction(&manifest, target_bytes)
        .iter()
        .map(|(_, n)| *n)
        .max()
        .unwrap_or(0);
    if max_tier_pending < cfg.trigger_pending_files {
        return Ok(()); // not enough small files yet to be worth a rewrite
    }

    // Encode and upload immutable outputs without blocking foreground commits.
    let mut total_merged = 0usize;
    let mut passes = 0usize;
    for _ in 0..10_000 {
        let prepared = ingestor
            .prepare_compaction(target_bytes, cfg.max_merge_files_per_pass)
            .await?;
        let guard = {
            let _timer =
                phases.map(|metrics| metrics.timer(clock.as_ref(), IngestPhase::CompactLockWait));
            ingest_lock.lock().await
        };
        let outcome = {
            let _timer =
                phases.map(|metrics| metrics.timer(clock.as_ref(), IngestPhase::CompactPass));
            ingestor.publish_compaction(prepared).await?
        };
        drop(guard);
        // An overlapping compaction invalidated this snapshot. Try again on
        // the next scheduled tick with a fresh snapshot.
        let Some((reports, more)) = outcome else {
            break;
        };
        passes += 1;
        total_merged += reports.iter().map(|r| r.files_merged).sum::<usize>();
        if !more {
            break;
        }
        tokio::task::yield_now().await;
    }
    if total_merged > 0 {
        metrics
            .files_merged_total
            .fetch_add(total_merged as u64, Ordering::Relaxed);
        metrics.runs_total.fetch_add(1, Ordering::Relaxed);
        metrics
            .last_run_ms
            .store(clock.now_millis(), Ordering::Relaxed);
        tracing::info!(files_merged = total_merged, passes, "auto-compaction ran");
    }
    Ok(())
}

/// Seed two illustrative rules the first time a table is served, so the Alerts
/// page shows a real firing + OK example instead of an empty screen. No-op once
/// any rule exists.
async fn seed_example_alerts(
    s: &Store,
    table: &str,
    lock: &tokio::sync::Mutex<()>,
    clock: &Arc<dyn Clock>,
) -> anyhow::Result<()> {
    let _g = lock.lock().await;
    let (mut existing, base) = load_alerts_versioned(s, table).await?;
    if !existing.alerts.is_empty() {
        return Ok(());
    }
    let now = clock.now_millis();
    let mk =
        |id: &str, name: &str, sql: String, cmp: Comparator, threshold: f64, sev: &str| Alert {
            rule: AlertRule {
                id: id.to_string(),
                name: name.to_string(),
                sql,
                comparator: cmp,
                threshold,
                severity: sev.to_string(),
                webhook: None,
                enabled: true,
            },
            status: AlertStatus::initial(now),
            notifications: Default::default(),
        };
    existing.alerts = vec![
        mk(
            "seed-error-volume",
            "High error volume",
            format!("SELECT count(*) AS v FROM {table} WHERE level = 'ERROR'"),
            Comparator::Gt,
            1000.0,
            "critical",
        ),
        mk(
            "seed-auth-5xx",
            "Auth 5xx surge",
            format!("SELECT count(*) AS v FROM {table} WHERE service = 'auth' AND status >= 500"),
            Comparator::Gt,
            100_000.0,
            "warning",
        ),
    ];
    // CAS with the loaded (empty/absent) version: if another replica seeded
    // first, the conflict is a no-op — their seed stands.
    save_alerts_cas(s, table, &existing, base).await?;
    Ok(())
}

fn humanize_ms(ms: u64) -> String {
    let secs = ms / 1000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86_400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86_400)
    }
}

fn fmt_num(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v:.2}")
    }
}

fn webhook_host(url: &str) -> String {
    url.split("://")
        .nth(1)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or(url)
        .to_string()
}

fn parse_tier(s: &str) -> Option<Tier> {
    match s {
        "hot" => Some(Tier::Hot),
        "warm" => Some(Tier::Warm),
        "cold" => Some(Tier::Cold),
        _ => None,
    }
}

pub async fn serve(
    cfg: Config,
    table: String,
    port: u16,
    frontend: PathBuf,
    role: Role,
) -> anyhow::Result<()> {
    serve_with_clock(
        cfg,
        table,
        port,
        frontend,
        role,
        Arc::new(crate::realclock::RealClock::new()),
    )
    .await
}

// The benchmark server uses a process-lifetime executor so asynchronous
// shutdown never drops a Tokio runtime from inside another runtime.
fn minio_benchmark_io(
    cfg: &verdigris_core::config::StorageConfig,
) -> anyhow::Result<Option<tokio::runtime::Handle>> {
    use verdigris_core::config::StorageConfig;

    if std::env::var("VDG_BENCH_ISOLATE_S3_IO").as_deref() != Ok("1") {
        return Ok(None);
    }
    anyhow::ensure!(
        matches!(cfg, StorageConfig::S3 { endpoint: Some(endpoint), .. }
            if endpoint == "http://minio:9000"),
        "VDG_BENCH_ISOLATE_S3_IO requires the http://minio:9000 benchmark fixture"
    );

    static IO_RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    if IO_RUNTIME.get().is_none() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("vdg-bench-s3-io")
            .enable_all()
            .build()
            .context("building benchmark I/O runtime")?;
        if let Err(unused) = IO_RUNTIME.set(runtime) {
            unused.shutdown_background();
        }
    }
    Ok(IO_RUNTIME.get().map(|runtime| runtime.handle().clone()))
}

/// `serve` with the `Clock` seam supplied by the caller.
///
/// This is the injection point ADR-001 requires: production passes `RealClock`,
/// a simulation passes `SimClock` and drives the whole service — schedulers
/// included — in logical time. Without it the seam is threaded but unreachable,
/// which is the failure mode this seam exists to prevent.
pub async fn serve_with_clock(
    cfg: Config,
    table: String,
    port: u16,
    frontend: PathBuf,
    role: Role,
    clock: Arc<dyn Clock>,
) -> anyhow::Result<()> {
    // Auth setup (BEFORE cfg moves into the shared state). `[auth].token` (or
    // VERDIGRIS_API_TOKEN), when set, is the BOOTSTRAP ADMIN secret — use it to
    // issue per-user tokens via POST /v1/auth/tokens; those persist in the store
    // and can be revoked without a restart. We keep only its hash.
    let auth_enabled = cfg.auth.enabled;
    let bootstrap_admin_hash: Option<Arc<String>> = if auth_enabled {
        match cfg.resolved_auth_token() {
            Some(t) => Some(Arc::new(auth::hash_token(&t))),
            None => anyhow::bail!(
                "[auth].enabled is true but no bootstrap token is set — set auth.token or VERDIGRIS_API_TOKEN (it becomes the admin token)"
            ),
        }
    } else {
        None
    };

    // Ingest memory bounds (read before `cfg` moves into the shared state).
    let max_body = cfg.ingest.max_body_bytes;
    let max_inflight = cfg.ingest.max_inflight.max(1);

    // One object-store client and one bounded query cache for the process.
    // Building either per request pays TLS/client setup and re-reads Parquet
    // footers that cannot have changed (files are immutable).
    let s3_io = minio_benchmark_io(&cfg.storage)?;
    let query_store = verdigris_storage::build_with_s3_io(&cfg.storage, s3_io)
        .context("building object store")?;
    let query_cache = Arc::new(QueryCache::from_config(&cfg.query));
    let admission = Arc::new(Admission::new(
        cfg.query.max_concurrent,
        cfg.query.cheap_permits,
        clock.clone(),
    ));
    // Replica-unique audit prefix from the same OS entropy used for API tokens.
    // A local counter alone is not unique across containers.
    let audit_replica: Arc<str> = Arc::from(gen_replica_id());

    // Durable audit writer: batch queued records into one conditional append,
    // acknowledge each waiter, and keep a cached doc/version so a healthy append
    // is one PUT. The queue bounds memory; saturation falls back to a direct CAS
    // append rather than dropping a completed query.
    let audit_metrics = Arc::new(AuditMetrics::default());
    let (audit_tx, audit_rx) = tokio::sync::mpsc::channel::<AuditJob>(AUDIT_QUEUE_CAPACITY);
    let audit_shutdown_tx = audit_tx.clone();
    let audit_handle = {
        let audit_store = query_store.clone();
        let audit_table = table.clone();
        let audit_metrics = audit_metrics.clone();
        let audit_clock = clock.clone();
        tokio::spawn(async move {
            audit_worker(
                audit_store,
                audit_table,
                audit_clock,
                audit_rx,
                audit_metrics,
            )
            .await;
        })
    };

    // Load the persisted token catalog into the in-memory cache.
    let boot_store = Some(query_store.clone());
    let tokens_doc = match &boot_store {
        Some(s) => load_tokens(s).await.unwrap_or_default(),
        None => TokensDoc::default(),
    };

    // Load the persisted audit trail so query history survives restarts.
    let boot_history: VecDeque<QueryRecord> = match &boot_store {
        Some(s) => load_audit(s, &table)
            .await
            .map(|(doc, _)| doc.queries.into())
            .unwrap_or_default(),
        None => VecDeque::new(),
    };

    let state = AppState {
        dashboard_cache: cfg
            .query
            .dashboard_snapshot_cache
            .then(|| Arc::new(DashboardCache::default())),
        ingest_phases: cfg
            .ingest
            .profile_phases
            .then(|| Arc::new(IngestPhaseMetrics::default())),
        cfg: Arc::new(cfg),
        table: Arc::new(table),
        ingest_lock: Arc::new(tokio::sync::Mutex::new(())),
        alerts_lock: Arc::new(tokio::sync::Mutex::new(())),
        alert_seq: Arc::new(AtomicU64::new(0)),
        audit_replica,
        audit_seq: Arc::new(AtomicU64::new(0)),
        audit: audit_metrics,
        admission,
        ingest_sem: Arc::new(tokio::sync::Semaphore::new(max_inflight)),
        tokens: Arc::new(tokio::sync::RwLock::new(tokens_doc)),
        metrics: Arc::new(HttpMetrics::new()),
        query_history: Arc::new(tokio::sync::Mutex::new(boot_history)),
        spend_cache: Default::default(),
        compaction: Arc::new(CompactionMetrics::new()),
        clock,
        store: query_store,
        query_cache,
        executor: Arc::new(DataFusionExecutor),
        audit_tx,
    };

    if role.serves_writes() {
        tokio::spawn(spend::writer(
            state.store.clone(),
            state.table.clone(),
            state.clock.clone(),
        ));
    }

    // Alert evaluator. On a writer role (the single manifest writer owns alert
    // state), seed illustrative rules the first time, evaluate once immediately
    // so the first GET has real state, then re-evaluate on a fixed cadence.
    if role.serves_writes() {
        let _ = seed_example_alerts(
            &state.store,
            state.table.as_str(),
            &state.alerts_lock,
            &state.clock,
        )
        .await;
        let evaluator = AlertEvaluator {
            executor: state.executor.clone(),
            store: state.store.clone(),
            table: state.table.clone(),
            alerts_lock: state.alerts_lock.clone(),
            limits: limits(&state),
            clock: state.clock.clone(),
            admission: state.admission.clone(),
            query: state.cfg.query.clone(),
            metrics: state.metrics.clone(),
        };
        let delivery_store = state.store.clone();
        let delivery_table = state.table.clone();
        let delivery_clock = state.clock.clone();
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            loop {
                if let Err(e) = deliver_webhooks(
                    &delivery_store,
                    &delivery_table,
                    delivery_clock.as_ref(),
                    &client,
                )
                .await
                {
                    tracing::warn!(error = %e, "alert delivery pass failed");
                }
                delivery_clock.sleep(ALERT_CADENCE_MS).await;
            }
        });
        evaluate_all(&evaluator).await;
        tokio::spawn(async move {
            loop {
                evaluator.clock.sleep(15_000).await;
                evaluate_all(&evaluator).await;
            }
        });
    }

    // Background auto-compaction. Only the writer role compacts (it owns the
    // manifest). Each tick is cheap when nothing is pending (a manifest read +
    // arithmetic); it only rewrites files once a tier crosses the trigger.
    if role.serves_writes() && state.cfg.compaction.enabled {
        if let Ok(s) = store(&state) {
            let table = state.table.clone();
            let cm = state.compaction.clone();
            let phases = state.ingest_phases.clone();
            let lock = state.ingest_lock.clone();
            let ccfg = state.cfg.compaction.clone();
            let minute_summaries = state.cfg.ingest.minute_summaries;
            let clock = state.clock.clone();
            tokio::spawn(async move {
                loop {
                    if let Err(e) = scheduled_compaction_tick(
                        &s,
                        table.as_str(),
                        &lock,
                        &clock,
                        &ccfg,
                        minute_summaries,
                        &cm,
                        phases.as_deref(),
                    )
                    .await
                    {
                        tracing::warn!(error = %e, "compaction scheduler tick failed");
                    }
                }
            });
        }
    }

    // Refresh the token cache periodically so an issue/revoke (persisted by the
    // writer) propagates to reader replicas within the interval.
    if auth_enabled {
        if let Ok(s) = store(&state) {
            let tokens = state.tokens.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(20)).await;
                    if let Ok(doc) = load_tokens(&s).await {
                        *tokens.write().await = doc;
                    }
                }
            });
        }
    }

    // Build the `/v1/*` surface for this role. Auth (if enabled) wraps ONLY this
    // sub-router, so the static frontend and /config.json below stay open.
    let mut api = Router::new();
    if role.serves_writes() {
        api = api
            .route("/v1/ingest", post(h_ingest))
            .route("/v1/otlp/logs", post(h_otlp));
    } else {
        // query-role: the write endpoints exist but are disabled (405), so a
        // misrouted writer gets a clear method error, not a 404.
        api = api
            .route("/v1/ingest", post(write_disabled))
            .route("/v1/otlp/logs", post(write_disabled));
    }
    if role.serves_reads() {
        api = api
            .route("/v1/query", post(h_query))
            .route("/v1/query/activity", post(h_activity))
            .route("/v1/query/estimate", post(h_estimate))
            .route("/v1/metrics", get(h_metrics))
            .route("/v1/alerts", get(h_alerts).post(h_alert_create))
            .route(
                "/v1/alerts/{id}",
                delete(h_alert_delete).patch(h_alert_notifications),
            )
            .route("/v1/storage/tiers", get(h_storage))
            .route("/v1/cost", get(h_cost))
            .route("/v1/pipelines", get(h_pipelines))
            .route("/v1/settings", get(h_settings))
            .route("/v1/tail", get(h_tail))
            .route("/v1/audit/queries", get(h_audit_queries));
    }
    // Token management (issue/list/revoke) — admin-only, enforced by
    // `required_role`. Only mounted when auth is on; otherwise there's no
    // identity and it would be an open door.
    if role.serves_reads() && auth_enabled {
        api = api
            .route("/v1/auth/tokens", get(h_token_list).post(h_token_create))
            .route("/v1/auth/tokens/{id}", delete(h_token_revoke));
    }
    if auth_enabled {
        let auth_state = AuthState {
            tokens: state.tokens.clone(),
            bootstrap_admin_hash: bootstrap_admin_hash.clone(),
        };
        api = api.layer(middleware::from_fn_with_state(auth_state, require_auth));
    }

    // Static frontend + pre-auth config are added AFTER the auth layer so they are
    // never gated (the UI must load them to render a login state at all).
    let mut app = api;
    // Liveness/readiness probe: 200 in EVERY role and OUTSIDE the auth layer
    // (kubelet carries no token). The ingest role serves no web root, so k8s
    // probes must target this endpoint rather than `/`.
    app = app
        .route("/healthz", get(h_healthz))
        // Prometheus scrape endpoint for the SERVICE (open, like /healthz).
        .route("/metrics", get(h_prometheus));
    if role.serves_reads() {
        app = app
            // Runtime deployment config the `web/` SPA reads at boot. Pins it to
            // this backend: live (no mocks), JSON wire, single-tenant on-prem so
            // transport talks to the flat /v1/* surface. The vanilla `frontend/`
            // ignores it.
            .route("/config.json", get(h_config))
            // Static frontend + SPA fallback. A request matching no real file
            // serves index.html so the path-routed SPA (`/:org/:env/logs` on
            // refresh / deep link) boots and routes client-side. `ServeDir` forces
            // that fallback to a 404 status; `flip_404_to_200` (scoped to this
            // static sub-router only, so API status codes are untouched) rewrites
            // it to 200. The hash-routed vanilla frontend is unaffected.
            .fallback_service(static_frontend(&frontend));
    }
    // Cap every request body so an oversized ingest payload can't OOM the
    // process — it's rejected (413) before being buffered into memory. The
    // metrics layer is outermost so it times the full request.
    let metrics = state.metrics.clone();
    let metrics_clock = state.clock.clone();
    let app = app
        .layer(DefaultBodyLimit::max(max_body))
        .layer(CorsLayer::permissive())
        .layer(middleware::from_fn_with_state(
            MetricsCtx {
                metrics,
                clock: metrics_clock,
            },
            track_metrics,
        ))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .with_context(|| format!("binding port {port}"))?;
    println!(
        "verdigris serving on http://localhost:{port} (role: {})",
        role_name(role)
    );
    if role.serves_reads() {
        println!("  frontend: {}", frontend.display());
        println!("  api:      http://localhost:{port}/v1/query");
        println!("  tail:     GET  http://localhost:{port}/v1/tail  (SSE)");
    }
    if role.serves_writes() {
        println!("  ingest:   POST http://localhost:{port}/v1/ingest    (NDJSON logs)");
        println!("  otlp:     POST http://localhost:{port}/v1/otlp/logs (OTLP/JSON logs)");
    }
    if auth_enabled {
        println!("  auth:     bearer-token required on /v1/*");
    }
    println!("  remember to set USE_MOCKS = false in frontend/api.js");
    let server = axum::serve(listener, app).with_graceful_shutdown(shutdown_signal());
    server.await.context("http server")?;

    // Every handler has returned; drop the last sender so the audit worker sees
    // the channel close, then give it a bounded deadline to flush what is queued.
    drop(audit_shutdown_tx);
    match tokio::time::timeout(AUDIT_DRAIN_TIMEOUT, audit_handle).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(error = %e, "audit worker join failed during shutdown"),
        Err(_) => tracing::warn!(
            timeout_s = AUDIT_DRAIN_TIMEOUT.as_secs(),
            "audit drain deadline exceeded at shutdown"
        ),
    }
    Ok(())
}

/// Resolve on SIGINT or SIGTERM so the HTTP server stops accepting requests and
/// the audit writer can drain before the process exits.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::All => "all",
        Role::Ingest => "ingest",
        Role::Query => "query",
    }
}

/// Liveness/readiness probe: always 200, no auth, in every role. k8s probes and
/// health checks target this (the ingest role serves no web root to hit).
async fn h_healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

/// Placeholder handler for write endpoints on a query-role node: 405 with the
/// standard `{"error":...}` body.
async fn write_disabled() -> AppError {
    AppError::with_status(
        StatusCode::METHOD_NOT_ALLOWED,
        "write endpoints are disabled on a query-role node (run an ingest/all-role node to write)",
    )
}

// ───────────────────────── authn / authz ─────────────────────────

/// Middleware state for [`require_auth`].
#[derive(Clone)]
struct AuthState {
    tokens: Arc<tokio::sync::RwLock<TokensDoc>>,
    /// SHA-256 of the bootstrap admin secret (`[auth].token`), if configured.
    bootstrap_admin_hash: Option<Arc<String>>,
}

/// The role a request requires. Reads (including the POST-bodied `/v1/query`
/// and `/v1/query/estimate`) need ReadOnly; writes (ingest/OTLP, alert
/// create/delete) need ReadWrite; token management needs Admin.
fn required_role(method: &Method, path: &str) -> AuthRole {
    if path.starts_with("/v1/auth/") || path.starts_with("/v1/audit/") {
        return AuthRole::Admin;
    }
    match *method {
        Method::POST if path == "/v1/ingest" || path == "/v1/otlp/logs" || path == "/v1/alerts" => {
            AuthRole::ReadWrite
        }
        Method::PATCH | Method::DELETE if path.starts_with("/v1/alerts/") => AuthRole::ReadWrite,
        _ => AuthRole::ReadOnly,
    }
}

/// The presented secret: `Authorization: Bearer …`, or — for streams the
/// browser's `EventSource` opens (which can't set headers) — `?access_token=…`.
fn presented_secret(req: &Request) -> Option<String> {
    if let Some(t) = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
    {
        return Some(t.trim().to_string());
    }
    req.uri().query().and_then(|q| {
        q.split('&')
            .find_map(|kv| kv.strip_prefix("access_token="))
            .map(|v| v.to_string())
    })
}

/// Authenticate the token to a [`Role`], then authorize against the route's
/// [`required_role`]. 401 for missing/invalid/revoked; 403 for a valid token
/// without sufficient role.
async fn require_auth(State(auth): State<AuthState>, mut req: Request, next: Next) -> Response {
    let Some(secret) = presented_secret(&req) else {
        return AppError::with_status(StatusCode::UNAUTHORIZED, "missing bearer token")
            .into_response();
    };
    let (role, user) = {
        let hash = auth::hash_token(&secret);
        if auth
            .bootstrap_admin_hash
            .as_deref()
            .is_some_and(|b| b.as_str() == hash)
        {
            (Some(AuthRole::Admin), "bootstrap-admin".to_string())
        } else {
            match auth.tokens.read().await.authenticate(&secret) {
                Some(t) => (Some(t.role), t.name.clone()),
                None => (None, String::new()),
            }
        }
    };
    let Some(role) = role else {
        return AppError::with_status(StatusCode::UNAUTHORIZED, "invalid or revoked token")
            .into_response();
    };
    let required = required_role(req.method(), req.uri().path());
    if !role.permits(required) {
        return AppError::with_status(
            StatusCode::FORBIDDEN,
            format!(
                "this endpoint requires the '{}' role (your token is '{}')",
                required.as_str(),
                role.as_str()
            ),
        )
        .into_response();
    }
    // Record who's calling so handlers can log it (audit / query history).
    req.extensions_mut().insert(Identity(user));
    next.run(req).await
}

fn tokens_path() -> ObjPath {
    ObjPath::from("_auth/tokens.json")
}

async fn load_tokens(s: &Store) -> anyhow::Result<TokensDoc> {
    match s.get(&tokens_path()).await {
        Ok(res) => {
            let bytes = res.bytes().await?;
            serde_json::from_slice(&bytes).context("parsing tokens.json")
        }
        Err(object_store::Error::NotFound { .. }) => Ok(TokensDoc::default()),
        Err(e) => Err(e.into()),
    }
}

async fn save_tokens(s: &Store, doc: &TokensDoc) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec_pretty(doc).context("serializing tokens.json")?;
    s.put(&tokens_path(), bytes.into()).await?;
    Ok(())
}

/// A fresh 256-bit token secret as hex. Returned to the caller once; only its
/// hash is ever stored.
fn gen_secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A replica-unique id. `gen_secret` draws 256 bits from OS entropy; two
/// containers cannot practically collide, unlike pid+millisecond+counter.
fn gen_replica_id() -> String {
    gen_secret()
}

fn default_role() -> AuthRole {
    AuthRole::ReadOnly
}

#[derive(Deserialize)]
struct NewToken {
    name: String,
    #[serde(default = "default_role")]
    role: AuthRole,
}

async fn h_token_create(
    State(st): State<AppState>,
    Json(req): Json<NewToken>,
) -> Result<Response, AppError> {
    if req.name.trim().is_empty() {
        return Err(AppError::bad_request("name is required"));
    }
    let secret = gen_secret();
    let now = st.clock.now_millis();
    let seq = st.alert_seq.fetch_add(1, Ordering::Relaxed);
    let token = ApiToken {
        id: format!("tok-{now}-{seq}"),
        name: req.name,
        role: req.role,
        hash: auth::hash_token(&secret),
        created_ms: now,
        revoked: false,
    };
    let id = token.id.clone();
    let s = store(&st)?;
    {
        let mut doc = st.tokens.write().await;
        doc.tokens.push(token);
        save_tokens(&s, &doc).await?;
    }
    // The secret is shown ONCE — only its hash is persisted.
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id,
            "token": secret,
            "note": "store this now — it is not shown again",
        })),
    )
        .into_response())
}

async fn h_token_list(State(st): State<AppState>) -> ApiResult {
    let doc = st.tokens.read().await;
    let out: Vec<Value> = doc
        .tokens
        .iter()
        .map(|t| {
            json!({
                "id": t.id, "name": t.name, "role": t.role,
                "createdMs": t.created_ms, "revoked": t.revoked,
            })
        })
        .collect();
    Ok(Json(Value::Array(out)))
}

async fn h_token_revoke(State(st): State<AppState>, AxPath(id): AxPath<String>) -> ApiResult {
    let s = store(&st)?;
    let mut doc = st.tokens.write().await;
    let mut revoked = false;
    for t in doc.tokens.iter_mut() {
        if t.id == id && !t.revoked {
            t.revoked = true;
            revoked = true;
        }
    }
    if revoked {
        save_tokens(&s, &doc).await?;
    }
    Ok(Json(json!({ "revoked": revoked })))
}

/// `GET /v1/audit/queries` — recent query history (who/when/sql/scanned/cost),
/// newest first. Admin-only (enforced by `required_role`). Reads the persisted
/// audit doc — durable across restarts and complete across replicas; the
/// in-memory ring is only the fallback if the store is unreachable.
async fn h_audit_queries(State(st): State<AppState>) -> ApiResult {
    let persisted: Option<Vec<QueryRecord>> = match store(&st) {
        Ok(s) => load_audit(&s, st.table.as_str())
            .await
            .ok()
            .map(|(d, _)| d.queries),
        Err(_) => None,
    };
    let hist: Vec<QueryRecord> = match persisted {
        Some(q) => q,
        None => st.query_history.lock().await.iter().cloned().collect(),
    };
    let now = st.clock.now_millis() as i64;
    let out: Vec<Value> = hist
        .iter()
        .rev()
        .map(|r| {
            json!({
                "ts": r.ts_millis,
                "user": r.user,
                "sql": r.sql,
                "scannedBytes": r.scanned_bytes,
                "costUsd": r.cost_usd,
                "tier": r.tier,
                "when": format!("{} ago", humanize_ms((now - r.ts_millis).max(0) as u64)),
            })
        })
        .collect();
    Ok(Json(Value::Array(out)))
}

/// The static-frontend service: real files from `frontend`, else index.html for
/// SPA client-side routing. Isolated in its own `Router` so the 404→200 rewrite
/// (see below) applies ONLY here, never to the `/v1/*` API status codes.
fn static_frontend(frontend: &PathBuf) -> Router {
    let index = frontend.join("index.html");
    Router::new()
        .fallback_service(
            ServeDir::new(frontend).not_found_service(get(move || spa_index(index.clone()))),
        )
        .layer(axum::middleware::map_response(flip_404_to_200))
}

/// SPA fallback: serve index.html for any path that isn't a real static file, so
/// client-side routes survive a hard refresh / deep link.
async fn spa_index(index: PathBuf) -> Response {
    match tokio::fs::read_to_string(&index).await {
        Ok(html) => axum::response::Html(html).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "index.html not found").into_response(),
    }
}

/// `ServeDir` pins its not-found fallback to a 404; for an SPA the fallback IS a
/// valid page (index.html boots the router), so rewrite 404→200. Scoped to the
/// static sub-router, so it can't mask a real API 4xx.
async fn flip_404_to_200(mut res: Response) -> Response {
    if res.status() == StatusCode::NOT_FOUND {
        *res.status_mut() = StatusCode::OK;
    }
    res
}

// ───────────────────────── real endpoints ─────────────────────────

#[derive(Deserialize)]
struct QueryReq {
    sql: String,
    /// Tiers the scan is scoped to (`hot`/`warm`/`cold`). Empty/omitted = all
    /// tiers. The executed scan registers exactly the files in these tiers — the
    /// same set the cost estimate prices — so a hot-only quote can't silently
    /// scan cold.
    #[serde(default)]
    tiers: Vec<String>,
    /// Return the severity histogram (and its exact matched-event total).
    /// Defaults to `true` for the UI. A rows-only caller can set this to `false`
    /// and skip a second full scan of the same files.
    #[serde(default = "default_true")]
    histogram: bool,
}

fn default_true() -> bool {
    true
}

/// True when the client's `Accept` header asks for the Arrow stream wire. The UI
/// negotiates this (config `wire: "arrow"`); anything else gets the JSON envelope.
fn wants_arrow(headers: &HeaderMap) -> bool {
    headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("application/vnd.apache.arrow"))
}

async fn h_query(
    State(st): State<AppState>,
    headers: HeaderMap,
    identity: Option<Extension<Identity>>,
    Json(req): Json<QueryReq>,
) -> Result<Response, AppError> {
    let arrow = wants_arrow(&headers);
    st.metrics.queries.fetch_add(1, Ordering::Relaxed);
    let t_request = st.clock.monotonic_micros();
    let mut profile = match headers
        .get("x-vdg-query-profile")
        .and_then(|v| v.to_str().ok())
    {
        Some(mode @ ("1" | "plan")) => Some(verdigris_query::profile::QueryProfile::new(
            st.clock.clone(),
            t_request,
            mode == "plan",
        )),
        _ => None,
    };
    // Predicates first: they decide whether the trigram sidecar is worth
    // fetching, so the manifest load can skip it for non-text queries.
    let preds = verdigris_core::search::stat_predicates(&req.sql);
    let (s, m) = manifest_for(&st, &preds).await?;
    if let Some(profile) = &mut profile {
        profile.mark("manifest");
    }
    let manifest_us = st.clock.monotonic_micros().saturating_sub(t_request);

    // Build ONE scan plan, the same call `POST /v1/query/estimate` makes. It
    // compiles the DSL (or passes SQL through), normalizes the tier selection
    // (empty = all tiers), and selects the files tier + time window + prunable
    // predicates admit. The quote prices this file set; execution registers it.
    let tiers: Vec<Tier> = req.tiers.iter().filter_map(|t| parse_tier(t)).collect();
    let plan = verdigris_core::scan::plan_scan(
        &m,
        &req.sql,
        st.table.as_str(),
        &tiers,
        st.clock.now_millis() as i64,
        verdigris_core::scan::DEFAULT_QUERY_LIMIT,
    )
    .map_err(AppError::bad_request)?;
    if let Some(profile) = &mut profile {
        profile.mark("scan_plan");
    }
    let plan_us = st
        .clock
        .monotonic_micros()
        .saturating_sub(t_request)
        .saturating_sub(manifest_us);
    let selected = &plan.files;
    if selected.is_empty() {
        let stats = json!({ "events": 0, "scannedBytes": 0, "elapsedMs": 0, "engine": "datafusion", "files": 0 });
        return Ok(profile_response(
            query_response(arrow, Vec::new(), &stats, &[]),
            profile,
        ));
    }
    let _admission = admit_query(&st, &plan, !req.histogram).await?;
    if let Some(profile) = &mut profile {
        profile.mark("admission");
    }
    let scanned_bytes: u64 = plan.scanned_bytes();
    // Same predicates again, one level down: `select_files` decided which files to
    // open, this decides which row groups inside them to read. A file kept because
    // the term's trigrams appear *somewhere* in it can still skip most of itself.
    let files: Vec<IndexedFile> = selected
        .iter()
        .map(|f| IndexedFile::plan(f, &preds))
        .collect();

    // A malformed query is a 400, not a 200-with-empty-rows, so the client can
    // tell a broken query from zero matches. The plan already compiled it.
    let sql = plan.sql.clone();

    // Run the query once, in the negotiated wire (never both).
    let t0 = st.clock.monotonic_micros();
    let summary =
        if st.cfg.query.minute_summaries && !arrow && !req.histogram && req.tiers.is_empty() {
            verdigris_query::engine::minute_summary_json(&plan, st.table.as_str(), &limits(&st))
                .map_err(AppError::from_query)?
        } else {
            None
        };
    let minute_summary_bytes = summary.as_ref().map(|(_, bytes)| *bytes);
    let (arrow_body, json_rows, rows_returned) = if let Some((rows, _)) = summary {
        if let Some(profile) = &mut profile {
            profile.mark("execute");
        }
        let n = rows.len();
        (Vec::new(), Value::Array(rows), n)
    } else if arrow {
        let out = st
            .executor
            .arrow(SqlRequest {
                store: s.clone(),
                table: st.table.as_str(),
                files: &files,
                sql: &sql,
                limits: &limits(&st),
                cache: Some(&st.query_cache),
                profile: profile.as_mut(),
            })
            .await
            .map_err(AppError::from_query)?;
        (out.bytes, Value::Null, out.rows)
    } else {
        let rows = st
            .executor
            .json(SqlRequest {
                store: s.clone(),
                table: st.table.as_str(),
                files: &files,
                sql: &sql,
                limits: &limits(&st),
                cache: Some(&st.query_cache),
                profile: profile.as_mut(),
            })
            .await
            .map_err(AppError::from_query)?;
        let n = rows.len();
        (Vec::new(), Value::Array(rows), n)
    };
    let elapsed = st.clock.monotonic_micros().saturating_sub(t0) / 1_000;

    // Only callers that actually render the strip pay for the second scan over
    // the same files. A rows-only caller (`"histogram": false`) gets the rows and
    // a row count from the scan it already ran.
    let histogram = if req.histogram {
        let (min_ts, max_ts) = time_range(&m);
        histogram(&st, &s, st.table.as_str(), &files, min_ts, max_ts)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    if let Some(profile) = &mut profile {
        profile.mark("histogram");
    }
    // With a histogram, `events` is the exact total matched count (histogram
    // sum). Without one, it is the page of rows this response actually carries —
    // no second scan is spent inferring a total the caller did not ask for.
    let events: i64 = if req.histogram {
        histogram
            .iter()
            .filter_map(|b| b.get("total").and_then(Value::as_i64))
            .sum()
    } else {
        rows_returned as i64
    };
    // What the row-group text index actually saved, over the files that carry one.
    // `scannedBytes` is charged at file granularity (that is what the estimate
    // quoted, and what a cold-tier GET really costs), so without this a free-text
    // search that skipped 98% of a file's row groups looks identical to one that
    // read all of it. Both zero when no file in the scan is indexed.
    let (rg_scanned, rg_total) = files
        .iter()
        .filter_map(|f| f.scanned_row_groups())
        .fold((0usize, 0usize), |(s, t), (fs, ft)| (s + fs, t + ft));
    let mut stats = json!({
        "events": events,
        // False when the caller opted out of the histogram: `events` is then the
        // returned row count, not the total match count.
        "eventsExact": req.histogram,
        "scannedBytes": scanned_bytes,
        "elapsedMs": elapsed,
        // Phase split for diagnosing warm latency. `elapsedMs` is engine time
        // only; these are the inputs before it and are not double-counted.
        "manifestMs": manifest_us / 1_000,
        "planMs": plan_us / 1_000,
        "engine": "datafusion",
        "files": files.len(),
        "rowGroupsScanned": rg_scanned,
        "rowGroupsTotal": rg_total,
    });

    // Audit / expensiveQueries: record who ran what, and what it scanned/cost.
    let user = identity
        .map(|Extension(id)| id.0)
        .unwrap_or_else(|| "anonymous".to_string());
    let (cost_usd, cold_tier) = selected.iter().fold((0.0f64, Tier::Hot), |(c, ct), f| {
        let usd = f.bytes as f64 / cost::GIB
            * cost::retrieval_usd_per_gib(f.tier.default_class(), RetrievalMode::Standard);
        (
            c + usd,
            if f.tier.index() > ct.index() {
                f.tier
            } else {
                ct
            },
        )
    });
    let rec = QueryRecord {
        id: next_audit_id(&st),
        ts_millis: st.clock.now_millis() as i64,
        user,
        sql: req.sql.clone(),
        scanned_bytes,
        cost_usd,
        tier: cold_tier.as_str().to_string(),
    };
    {
        let mut hist = st.query_history.lock().await;
        if hist.len() >= QUERY_HISTORY_CAP {
            hist.pop_front();
        }
        hist.push_back(rec.clone());
    }
    // Persist before releasing the response. The writer batches concurrent
    // records into one conditional append and acknowledges each waiter, so a
    // healthy store makes the record immediately visible to other replicas.
    // Persistence errors are counted and remain fail-open.
    let audit_start = st.clock.monotonic_micros();
    if let Some(profile) = &mut profile {
        profile.mark("audit_prepare");
    }
    persist_audit(&st, rec).await;
    if let Some(profile) = &mut profile {
        profile.mark("audit_wait");
    }
    let audit_us = st.clock.monotonic_micros().saturating_sub(audit_start);
    let total_us = st.clock.monotonic_micros().saturating_sub(t_request);
    if let Some(obj) = stats.as_object_mut() {
        if let Some(bytes) = minute_summary_bytes {
            obj.insert("execution".into(), json!("minute_summary"));
            obj.insert("minuteSummaryBytesUpperBound".into(), json!(bytes));
            obj.insert("parquetDataBytesRead".into(), json!(0));
        }
        obj.insert("auditMs".into(), json!(audit_us / 1_000));
        obj.insert("totalMs".into(), json!(total_us / 1_000));
    }

    let response = if arrow {
        query_response(true, arrow_body, &stats, &histogram)
    } else {
        Json(json!({ "rows": json_rows, "stats": stats, "histogram": histogram })).into_response()
    };
    Ok(profile_response(response, profile))
}

fn profile_response(
    mut response: Response,
    profile: Option<verdigris_query::profile::QueryProfile>,
) -> Response {
    if let Some(mut profile) = profile {
        profile.mark("encode_response");
        if let Ok(value) = axum::http::HeaderValue::from_str(&profile.finish().to_string()) {
            response.headers_mut().insert("x-vdg-query-profile", value);
        }
    }
    response
}

/// `POST /v1/query/activity` — the severity histogram only.
///
/// The browser loads rows first (`histogram:false`) and requests this strip
/// separately, so the row response pays for one scan and the chart pays for only
/// its aggregation. It reuses the same scan plan, tier selection and file set as
/// `/v1/query` and `/v1/query/estimate`.
#[derive(Deserialize)]
struct ActivityReq {
    sql: String,
    #[serde(default)]
    tiers: Vec<String>,
}

async fn h_activity(State(st): State<AppState>, Json(req): Json<ActivityReq>) -> ApiResult {
    let t0 = st.clock.monotonic_micros();
    let preds = verdigris_core::search::stat_predicates(&req.sql);
    let (s, m) = manifest_for(&st, &preds).await?;
    let tiers: Vec<Tier> = req.tiers.iter().filter_map(|t| parse_tier(t)).collect();
    let plan = verdigris_core::scan::plan_scan(
        &m,
        &req.sql,
        st.table.as_str(),
        &tiers,
        st.clock.now_millis() as i64,
        verdigris_core::scan::DEFAULT_QUERY_LIMIT,
    )
    .map_err(AppError::bad_request)?;

    let files: Vec<IndexedFile> = plan
        .files
        .iter()
        .map(|f| IndexedFile::plan(f, &preds))
        .collect();
    let _admission = if files.is_empty() {
        None
    } else {
        Some(admit_query(&st, &plan, false).await?)
    };
    let histogram = if files.is_empty() {
        Vec::new()
    } else {
        let (min_ts, max_ts) = time_range(&m);
        histogram(&st, &s, st.table.as_str(), &files, min_ts, max_ts).await?
    };
    let events: i64 = histogram
        .iter()
        .filter_map(|b| b.get("total").and_then(Value::as_i64))
        .sum();
    let elapsed_ms = st.clock.monotonic_micros().saturating_sub(t0) / 1_000;
    Ok(Json(json!({
        "histogram": histogram,
        "stats": {
            "events": events,
            "files": files.len(),
            "elapsedMs": elapsed_ms,
            "engine": "datafusion",
        }
    })))
}

/// Build a `/v1/query` response in the requested wire. Arrow: the rows are the
/// Arrow-IPC body and `stats`/`histogram` (small JSON) ride in response headers,
/// so the whole envelope is still one round-trip. JSON: the usual body envelope.
/// Same-origin (UI + API on one binary) means the client can read the custom
/// headers without CORS `Access-Control-Expose-Headers`.
fn query_response(
    arrow: bool,
    arrow_body: Vec<u8>,
    stats: &Value,
    histogram: &[Value],
) -> Response {
    if !arrow {
        return Json(json!({ "rows": [], "stats": stats, "histogram": histogram })).into_response();
    }
    let hist = Value::Array(histogram.to_vec());
    Response::builder()
        .header(CONTENT_TYPE, "application/vnd.apache.arrow.stream")
        .header("x-verdigris-stats", stats.to_string())
        .header("x-verdigris-histogram", hist.to_string())
        .body(Body::from(arrow_body))
        .expect("building arrow response")
}

fn time_range(m: &Manifest) -> (i64, i64) {
    let min = m.files.iter().map(|f| f.min_ts).min().unwrap_or(0);
    let max = m.files.iter().map(|f| f.max_ts).max().unwrap_or(0);
    (min, max)
}

/// Time-bucketed histogram (total vs error counts), bucketed into ~60 bins tied
/// to the table's time range so the strip is stable across queries.
async fn histogram(
    st: &AppState,
    s: &Store,
    table: &str,
    files: &[IndexedFile],
    min_ts: i64,
    max_ts: i64,
) -> anyhow::Result<Vec<Value>> {
    let range_ms = (max_ts - min_ts).max(1);
    let interval_secs = (range_ms / 60 / 1000).max(1);
    let bin = format!(
        "date_bin(INTERVAL '{interval_secs} seconds', ts, TIMESTAMP '1970-01-01T00:00:00')"
    );
    let sql = format!(
        "SELECT count(*) AS total, \
                count(*) FILTER (WHERE level = 'ERROR') AS errors \
         FROM {table} GROUP BY {bin} ORDER BY {bin}"
    );
    let rows = st
        .executor
        .json(SqlRequest {
            store: s.clone(),
            table,
            files,
            sql: &sql,
            limits: &limits(st),
            cache: Some(&st.query_cache),
            profile: None,
        })
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            json!({
                "total": r.get("total").and_then(Value::as_i64).unwrap_or(0),
                "errors": r.get("errors").and_then(Value::as_i64).unwrap_or(0),
            })
        })
        .collect())
}

// ───────────────────────── ingest ─────────────────────────

/// Parse an ingest request body into records. Accepts three shapes so any
/// sender works: NDJSON (one JSON object per line — what Vector's http sink
/// emits), a single JSON object, or a JSON array of objects. Malformed lines
/// are skipped and counted rather than failing the whole batch — a log shipper
/// shouldn't lose 999 good lines to one bad one. Returns
/// `(records, skipped, first_error)`.
fn parse_ingest_body(body: &str) -> (Vec<LogRecord>, usize, Option<String>) {
    let trimmed = body.trim_start();
    let mut records = Vec::new();
    let mut skipped = 0usize;
    let mut first_err: Option<String> = None;

    if trimmed.starts_with('[') {
        // A single JSON array of records.
        match serde_json::from_str::<Vec<JsonLog>>(trimmed) {
            Ok(logs) => records.extend(logs.into_iter().map(LogRecord::from)),
            Err(e) => {
                skipped += 1;
                first_err = Some(e.to_string());
            }
        }
    } else {
        // NDJSON (or a single object, which is just one line).
        for (i, line) in body.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            match serde_json::from_str::<JsonLog>(line) {
                Ok(j) => records.push(j.into()),
                Err(e) => {
                    skipped += 1;
                    if first_err.is_none() {
                        first_err = Some(format!("line {}: {e}", i + 1));
                    }
                }
            }
        }
    }
    (records, skipped, first_err)
}

/// `POST /v1/ingest` — accept logs and write them to the store (routing each by
/// severity to a tier, batching to Parquet, updating the manifest). This is the
/// real ingestion path the Vector/Fluent-Bit DaemonSet ships to.
/// Backpressure gate for the write path: grab an in-flight permit or shed with
/// 429. The permit is held for the request, so at most `ingest.max_inflight`
/// ingests do the parse+write work at once — a flood is rejected, not buffered.
fn ingest_permit(st: &AppState) -> Result<tokio::sync::OwnedSemaphorePermit, AppError> {
    st.ingest_sem.clone().try_acquire_owned().map_err(|_| {
        AppError::with_status(
            StatusCode::TOO_MANY_REQUESTS,
            "ingest at capacity — back off and retry",
        )
    })
}

/// The write path shared by `/v1/ingest` and `/v1/otlp/logs`: encode and PUT
/// concurrently, then serialize only the manifest commit.
///
/// The lock scope is the point. It previously wrapped the whole of
/// `Ingestor::ingest`, which made every request wait out the *encode* of the one
/// ahead of it — and encode is the expensive half. Measured on a 16-core host,
/// that pinned ingest at ~43 MiB/s with the node using 0.84 of its 8 cores:
/// throughput was flat from concurrency 1 to 32 while p50 latency scaled linearly
/// (107 -> 3023 ms), the signature of a one-at-a-time server. See
/// `docs/load-test.md`.
///
/// Only `commit_files` needs mutual exclusion — it read-modify-writes a single
/// `manifest.json`. Encoding and PUTting outside the lock is safe because data
/// files are content-addressed, so concurrent writers cannot collide on a path.
/// Concurrency stays bounded by the `ingest_sem` permit the caller already holds,
/// which is what keeps in-flight bodies from piling up in memory.
async fn ingest_write_then_commit(
    st: &AppState,
    records: Vec<LogRecord>,
) -> Result<Vec<verdigris_core::manifest::DataFile>, AppError> {
    let mut ingestor = verdigris_ingest::Ingestor::new(store(st)?, st.table.as_str())
        .with_minute_summaries(st.cfg.ingest.minute_summaries);
    if let Some(metrics) = &st.ingest_phases {
        ingestor = ingestor
            .with_clock(st.clock.clone())
            .with_phase_metrics(metrics.clone());
    }
    let written = ingestor
        .write_batches(records, &st.cfg.routing, st.cfg.ingest.batch_policy())
        .await?;

    if !written.is_empty() {
        let _guard = {
            let _timer = st.ingest_phase_timer(IngestPhase::LockWait);
            st.ingest_lock.lock().await
        };
        ingestor.commit_files(&written).await?;
    }
    Ok(written)
}

async fn h_ingest(State(st): State<AppState>, body: String) -> ApiResult {
    let _permit = ingest_permit(&st)?;
    let (records, skipped, first_err) = {
        let _timer = st.ingest_phase_timer(IngestPhase::Parse);
        parse_ingest_body(&body)
    };
    if records.is_empty() {
        return Err(AppError::bad_request(first_err.unwrap_or_else(|| {
            "no valid log records in request body (expected NDJSON, a JSON object, or a JSON array)"
                .to_string()
        })));
    }
    let ingested = records.len();

    let written = ingest_write_then_commit(&st, records).await?;
    let bytes: u64 = written.iter().map(|f| f.bytes).sum();
    st.metrics
        .ingest_records
        .fetch_add(ingested as u64, Ordering::Relaxed);

    Ok(Json(json!({
        "ingested": ingested,
        "skipped": skipped,
        "filesWritten": written.len(),
        "bytesWritten": bytes,
    })))
}

/// `POST /v1/otlp/logs` — a native OTLP/HTTP JSON logs receiver. Maps the OTel
/// LogRecords onto the same canonical `LogRecord` shape and reuses the exact
/// ingest write path (routing + BatchPolicy) and per-process `ingest_lock` as
/// `/v1/ingest`. OTLP/JSON only (no protobuf/gRPC) to keep deps light.
async fn h_otlp(State(st): State<AppState>, body: String) -> ApiResult {
    let _permit = ingest_permit(&st)?;
    let records = {
        let _timer = st.ingest_phase_timer(IngestPhase::Parse);
        verdigris_ingest::otlp::parse_otlp_json(&body).map_err(AppError::bad_request)?
    };
    if records.is_empty() {
        return Err(AppError::bad_request(
            "no log records in OTLP request (expected resourceLogs[].scopeLogs[].logRecords[])",
        ));
    }
    let ingested = records.len();

    let written = ingest_write_then_commit(&st, records).await?;
    let bytes: u64 = written.iter().map(|f| f.bytes).sum();
    st.metrics
        .ingest_records
        .fetch_add(ingested as u64, Ordering::Relaxed);

    Ok(Json(json!({
        "ingested": ingested,
        "filesWritten": written.len(),
        "bytesWritten": bytes,
    })))
}

#[derive(Deserialize)]
struct EstimateReq {
    #[serde(default)]
    tiers: Vec<String>,
    /// The query being estimated (DSL or SQL); used to prune by time range.
    #[serde(default)]
    sql: Option<String>,
}

async fn h_estimate(State(st): State<AppState>, Json(req): Json<EstimateReq>) -> ApiResult {
    let input = req.sql.as_deref().unwrap_or("");
    let preds = verdigris_core::search::stat_predicates(input);
    let (_s, m) = manifest_for(&st, &preds).await?;
    let tiers: Vec<Tier> = req.tiers.iter().filter_map(|t| parse_tier(t)).collect();

    // The exact plan `/v1/query` will execute: same compiled SQL, same
    // normalized tiers (empty = all), same window + predicates, same file set.
    let plan = verdigris_core::scan::plan_scan(
        &m,
        input,
        st.table.as_str(),
        &tiers,
        st.clock.now_millis() as i64,
        verdigris_core::scan::DEFAULT_QUERY_LIMIT,
    )
    .map_err(AppError::bad_request)?;

    // Price that file set. Provisioned throughput = cores × per-core rate (the
    // storage/compute dial).
    let throughput =
        st.cfg.query.modeled_mibps_per_core * st.cfg.query.cores as f64 * 1024.0 * 1024.0;
    let est = verdigris_core::estimate::estimate_plan(&plan, throughput, RetrievalMode::Standard);

    let per_tier: Vec<Value> = est
        .per_tier
        .iter()
        .map(|t| json!({ "tier": t.tier.as_str(), "gb": t.gib, "costUsd": t.cost_usd }))
        .collect();

    Ok(Json(json!({
        "scanGB": est.scan_gib,
        "scanBytes": est.scan_bytes,
        "costUsd": est.cost_usd,
        "coldRestore": est.cold_restore,
        "restoreMs": est.restore_ms,
        "scanMs": est.scan_ms,
        "filesTouched": est.files_touched,
        "filesTotal": est.files_total,
        "perTier": per_tier,
    })))
}

async fn h_storage(State(st): State<AppState>) -> ApiResult {
    let (_s, m) = manifest(&st).await?;
    let total_bytes = m.total_bytes().max(1);

    let mut tiers = Vec::new();
    let mut total_per_month = 0.0;
    for (tier, name, class) in [
        (Tier::Hot, "Hot", "S3 Standard"),
        (Tier::Warm, "Warm", "Glacier Instant"),
        (Tier::Cold, "Cold", "Glacier Flexible"),
    ] {
        let bytes: u64 = m
            .files
            .iter()
            .filter(|f| f.tier == tier)
            .map(|f| f.bytes)
            .sum();
        let objects = m.files.iter().filter(|f| f.tier == tier).count();
        let gib = bytes as f64 / cost::GIB;
        let per_month = gib * cost::storage_usd_per_gib_month(tier.default_class());
        total_per_month += per_month;
        tiers.push(json!({
            "id": format!("{tier:?}").to_lowercase(),
            "name": name,
            "class": class,
            "bytesGB": gib,
            "objects": objects,
            "perMonth": per_month,
            "pct": (bytes as f64 / total_bytes as f64 * 100.0).round(),
        }));
    }

    Ok(Json(json!({
        "tiers": tiers,
        "lifecycle": [
            { "at": format!("after {} days", st.cfg.lifecycle.hot_to_warm_days),  "action": "transition Hot -> Warm (Glacier Instant)" },
            { "at": format!("after {} days", st.cfg.lifecycle.warm_to_cold_days), "action": "transition Warm -> Cold (Glacier Flexible)" },
            { "at": format!("after {} days", st.cfg.lifecycle.expire_days),       "action": "expire (delete)" },
        ],
        // Compaction is implemented (on-demand `vdg compact`): report the real
        // small-file count, how many files are compacted, and the generation.
        "compaction": {
            "smallFiles": m.files.iter().filter(|f| f.path.rsplit('/').next().is_some_and(|n| n.starts_with("part-"))).count(),
            "compacted": m.files.iter().filter(|f| f.path.rsplit('/').next().is_some_and(|n| n.starts_with('c'))).count(),
            "generation": m.compaction_gen,
            "targetSize": "256 MB",
            // Merged-away files still inside the retirement grace window: no
            // longer queryable through this manifest, still readable by a query
            // that loaded the previous one.
            "retiredFiles": m.retired.len(),
            "status": if m.compaction_gen > 0 { "compacted" } else { "idle" },
        },
        "totalGB": m.total_bytes() as f64 / cost::GIB,
        "totalPerMonth": total_per_month,
    })))
}

async fn h_settings(State(st): State<AppState>) -> ApiResult {
    let (bucket, region) = match &st.cfg.storage {
        StorageConfig::S3 { bucket, region, .. } => {
            (bucket.clone(), region.clone().unwrap_or_default())
        }
        StorageConfig::Local { path } => (format!("local://{}", path.display()), String::new()),
        StorageConfig::Memory => ("memory://".to_string(), String::new()),
        StorageConfig::Gcs { bucket, .. } => (bucket.clone(), String::new()),
    };

    Ok(Json(json!({
        "bucket": bucket,
        "region": region,
        "retentionDays": 400,
        "queryCompute": st.cfg.query.cores,
        "confirmColdScans": true,
        "routing": [
            { "match": "level = 'ERROR'", "tier": st.cfg.routing.error.as_str() },
            { "match": "level = 'WARN'",  "tier": st.cfg.routing.warn.as_str() },
            { "match": "level = 'INFO'",  "tier": st.cfg.routing.info.as_str() },
            { "match": "level = 'DEBUG'", "tier": st.cfg.routing.debug.as_str() },
        ],
    })))
}

/// `GET /config.json` — runtime deployment config for the `web/` SPA. Only the
/// fields that differ from the app's baked-in defaults need be sent; the client
/// deep-merges over `DEFAULT_CONFIG` (see `web/src/config/runtime.ts`). We pin it
/// to THIS backend: live data, JSON wire, single-tenant on-prem (flat `/v1/*`),
/// with one org/env derived from the served table + storage bucket.
async fn h_config(State(st): State<AppState>) -> ApiResult {
    let (bucket, region) = match &st.cfg.storage {
        StorageConfig::S3 { bucket, region, .. } => {
            (format!("s3://{bucket}"), region.clone().unwrap_or_default())
        }
        StorageConfig::Local { path } => {
            (format!("local://{}", path.display()), "local".to_string())
        }
        StorageConfig::Memory => ("memory://".to_string(), "local".to_string()),
        StorageConfig::Gcs { bucket, .. } => (format!("gs://{bucket}"), String::new()),
    };
    let table = st.table.as_str();

    Ok(Json(json!({
        "mode": "onprem",
        "apiBaseUrl": "",
        "useMocks": false,
        // Query rows travel as Arrow IPC (columnar); the client transparently
        // falls back to the JSON envelope if a response isn't Arrow.
        "wire": "arrow",
        // Tell the SPA whether it must present a bearer token; the actual token
        // is never in this file — the user supplies it (token gate) and the app
        // stores it client-side.
        "auth": { "kind": if st.cfg.auth.enabled { "token" } else { "none" } },
        "orgs": [ { "id": "local", "name": "Verdigris" } ],
        "environments": [ {
            "id": table,
            "label": table,
            "region": region,
            "bucket": bucket,
        } ],
    })))
}

// ──────────────────── partial / placeholder endpoints ────────────────────

async fn dashboard_aggregates(
    st: &AppState,
    s: &Store,
    manifest: &Manifest,
) -> Result<(Arc<DashboardAggregates>, Option<AdmissionPermit>), AppError> {
    if manifest.files.is_empty() {
        return Ok((Arc::new(DashboardAggregates::default()), None));
    }

    let span = time_range(manifest);
    let cache = st
        .dashboard_cache
        .as_ref()
        .filter(|_| DashboardSnapshot::accepts(manifest));
    // Let a contended request use the normal admission path. A fill never
    // creates a second request queue outside the query admission limits.
    let slot = cache.and_then(|cache| cache.latest.try_lock().ok());
    if let Some(snapshot) = slot
        .as_deref()
        .and_then(Option::as_ref)
        .filter(|snapshot| snapshot.matches(manifest, span))
    {
        check_scan_budget(&st.cfg.query, manifest.total_bytes())?;
        if let Some(cache) = cache {
            cache.hits.fetch_add(1, Ordering::Relaxed);
        }
        return Ok((snapshot.aggregates.clone(), None));
    }

    let files: Vec<IndexedFile> = manifest.files.iter().map(IndexedFile::whole).collect();
    let scan_bytes = files.iter().map(|f| f.bytes).sum();
    let admission = admit_scan_with(
        &st.admission,
        &st.cfg.query,
        scan_bytes,
        false,
        Duration::from_millis(st.cfg.query.admission_wait_ms),
    )
    .await?;
    let table = st.table.as_str();
    let sql =
        format!("SELECT service, count(*) AS n FROM {table} GROUP BY service ORDER BY n DESC");
    let services = st
        .executor
        .json(SqlRequest {
            store: s.clone(),
            table,
            files: &files,
            sql: &sql,
            limits: &limits(st),
            cache: None,
            profile: None,
        })
        .await;
    let buckets = histogram(st, s, table, &files, span.0, span.1).await;
    if let Err(error) = &services {
        tracing::warn!(%error, "dashboard service aggregate failed");
    }
    if let Err(error) = &buckets {
        tracing::warn!(%error, "dashboard histogram failed");
    }
    let complete = services.is_ok() && buckets.is_ok();
    let aggregates = Arc::new(DashboardAggregates {
        services: services.unwrap_or_default(),
        histogram: buckets.unwrap_or_default(),
    });

    // A single bounded entry. Keep the existing partial response behavior on
    // scan failures, while allowing the next request to retry the failed scan.
    if let Some(mut slot) = slot.filter(|_| {
        complete
            && aggregates.services.len() <= 1024
            && aggregates.services.iter().all(|row| {
                row.get("service")
                    .and_then(Value::as_str)
                    .is_none_or(|name| name.len() <= 256)
            })
            && aggregates.histogram.len() <= 128
    }) {
        *slot = Some(DashboardSnapshot {
            files: manifest
                .files
                .iter()
                .map(|f| f.path.as_str().into())
                .collect(),
            span,
            aggregates: aggregates.clone(),
        });
    }
    Ok((aggregates, Some(admission)))
}

async fn h_metrics(State(st): State<AppState>) -> ApiResult {
    let (s, m) = manifest(&st).await?;
    let total_gib = m.total_bytes() as f64 / cost::GIB;
    let (aggregates, _admission) = dashboard_aggregates(&st, &s, &m).await?;
    let total_rows = m.total_rows().max(1) as f64;
    let volume_by_service: Vec<Value> = aggregates
        .services
        .iter()
        .map(|r| {
            let n = r.get("n").and_then(Value::as_i64).unwrap_or(0) as f64;
            json!({
                "name": r.get("service").and_then(Value::as_str).unwrap_or("?"),
                "gb": (n / total_rows) * total_gib,
            })
        })
        .collect();

    let (min_ts, max_ts) = time_range(&m);
    let interval_secs = ((max_ts - min_ts).max(1) / 60 / 1000).max(1) as f64;
    let mut ingest_rate: Vec<f64> = Vec::new();
    let mut error_rate: Vec<f64> = Vec::new();
    let mut total_events = 0i64;
    let mut total_errors = 0i64;
    for b in &aggregates.histogram {
        let total = b.get("total").and_then(Value::as_i64).unwrap_or(0);
        let errors = b.get("errors").and_then(Value::as_i64).unwrap_or(0);
        total_events += total;
        total_errors += errors;
        ingest_rate.push(total as f64 / interval_secs);
        let er = if total > 0 {
            errors as f64 / total as f64 * 100.0
        } else {
            0.0
        };
        error_rate.push(er);
    }

    let avg = |v: &[f64]| {
        if v.is_empty() {
            0.0
        } else {
            v.iter().sum::<f64>() / v.len() as f64
        }
    };
    let overall_err = if total_events > 0 {
        total_errors as f64 / total_events as f64 * 100.0
    } else {
        0.0
    };

    // Compaction health: live pending count from the manifest + scheduler history.
    let target_bytes = st.cfg.compaction.target_bytes();
    let pending_files = verdigris_ingest::pending_compaction_total(&m, target_bytes);
    let last_run = st.compaction.last_run_ms.load(Ordering::Relaxed);
    let (cache_entries, cache_bytes, cache_hits) = st.query_cache.metadata_stats();

    Ok(Json(json!({
        "ingestRate": ingest_rate,
        "errorRate": error_rate,
        "p99": null,
        "p99Source": "unavailable",
        "serviceLatency": st.metrics.http_latency(),
        "volumeByService": volume_by_service,
        "tiles": {
            "stored": { "value": format!("{total_gib:.2}"), "unit": "GB", "delta": 0.0 },
            "ingest": { "value": format!("{:.0}", avg(&ingest_rate)), "unit": "ev/s", "delta": 0.0 },
            "errors": { "value": format!("{overall_err:.1}"), "unit": "%", "delta": 0.0 },
            "p99": null,
        },
        "dashboardSnapshotHits": st.dashboard_cache.as_ref()
            .map_or(0, |cache| cache.hits.load(Ordering::Relaxed)),
        "queryCache": {
            "metadataEntries": cache_entries,
            "metadataBytes": cache_bytes,
            "metadataHits": cache_hits,
        },
        "audit": {
            "queued": st.audit.queued.load(Ordering::Relaxed),
            "saturatedTotal": st.audit.saturated.load(Ordering::Relaxed),
            "failedTotal": st.audit.failed.load(Ordering::Relaxed),
            "timedOutTotal": st.audit.timed_out.load(Ordering::Relaxed),
            "ackedTotal": st.audit.acked.load(Ordering::Relaxed),
            "lastWaitMs": st.audit.last_wait_us.load(Ordering::Relaxed) / 1_000,
        },
        "admission": {
            "maxConcurrent": st.admission.max,
            "queueDepth": st.admission.depth(),
            "admittedTotal": st.admission.metrics.admitted.load(Ordering::Relaxed),
            "cheapTotal": st.admission.metrics.cheap.load(Ordering::Relaxed),
            "queuedTotal": st.admission.metrics.queued.load(Ordering::Relaxed),
            "shedTotal": st.admission.metrics.shed.load(Ordering::Relaxed),
            "lastWaitMs": st.admission.metrics.last_wait_us.load(Ordering::Relaxed) / 1_000,
        },
        "compaction": {
            "enabled": st.cfg.compaction.enabled,
            "targetMib": st.cfg.compaction.target_mib,
            "totalFiles": m.files.len(),
            "pendingFiles": pending_files,
            "retiredFiles": m.retired.len(),
            "filesMergedTotal": st.compaction.files_merged_total.load(Ordering::Relaxed),
            "runsTotal": st.compaction.runs_total.load(Ordering::Relaxed),
            "lastRunMs": if last_run == 0 { Value::Null } else { json!(last_run) },
        },
    })))
}

/// Query params for `/v1/cost`. `days` selects the projection horizon (the
/// 7d/30d/90d toggle in the UI): storage is billed as a monthly rate, so the
/// projected spend over a window is `monthly_rate * days / 30`.
#[derive(Deserialize)]
struct CostQuery {
    days: Option<u32>,
}

async fn h_cost(State(st): State<AppState>, Query(q): Query<CostQuery>) -> ApiResult {
    let days = q.days.unwrap_or(30).clamp(1, 3650);
    let (s, m) = manifest(&st).await?;
    let by_tier = spend::monthly_by_tier(&m);
    let mut breakdown = Vec::new();
    let mut total = 0.0;
    for (tier, label) in [
        (Tier::Hot, "Hot storage (S3 Standard)"),
        (Tier::Warm, "Warm storage (Glacier IR)"),
        (Tier::Cold, "Cold storage (Glacier Flex)"),
    ] {
        let usd = by_tier[tier.index()];
        total += usd;
        breakdown.push(json!({ "label": label, "usd": usd }));
    }
    let total_gib = m.total_bytes() as f64 / cost::GIB;
    // Illustrative comparison: a hosted SaaS log service bills ingest + indexed
    // retention at roughly ~$2.50/GB-month-equivalent, vs our object-storage cost.
    let hosted = total_gib * 2.50;

    // Top recent queries by scanned bytes, from the audit ring.
    let expensive: Vec<Value> = {
        let hist = st.query_history.lock().await;
        let now = st.clock.now_millis() as i64;
        let mut recs: Vec<&QueryRecord> = hist.iter().collect();
        recs.sort_by_key(|r| std::cmp::Reverse(r.scanned_bytes));
        recs.into_iter()
            .take(5)
            .map(|r| {
                json!({
                    "q": r.sql,
                    "tier": r.tier,
                    "scanGB": r.scanned_bytes as f64 / cost::GIB,
                    "usd": r.cost_usd,
                    "user": r.user,
                    "when": format!("{} ago", humanize_ms((now - r.ts_millis).max(0) as u64)),
                })
            })
            .collect()
    };

    // Storage is a monthly rate; project it over the selected window.
    let projected = total * days as f64 / 30.0;
    let (spend_series, spend_days) =
        spend::history(&s, &st.table, st.clock.now_millis(), days, &st.spend_cache).await?;
    Ok(Json(json!({
        "rangeDays": days,
        "monthToDate": total,
        "projected": projected,
        "lastMonth": total * 0.92,
        "breakdown": breakdown,
        "spendSeries": spend_series,
        "spendDaysUtcMs": spend_days,
        "vsHosted": { "ours": total, "hosted": hosted },
        "expensiveQueries": expensive,
    })))
}

async fn h_alerts(State(st): State<AppState>) -> ApiResult {
    let s = store(&st)?;
    let doc = load_alerts(&s, st.table.as_str()).await?;
    let now = st.clock.now_millis();
    let out: Vec<Value> = doc
        .alerts
        .iter()
        .map(|a| {
            let firing = matches!(a.status.state, AlertState::Firing);
            let since = if firing && a.status.last_eval_ms != 0 {
                humanize_ms(now.saturating_sub(a.status.since_ms))
            } else {
                "—".to_string()
            };
            let channel = a
                .rule
                .webhook
                .as_deref()
                .map(webhook_host)
                .unwrap_or_else(|| "—".to_string());
            json!({
                "id": a.rule.id,
                "name": a.rule.name,
                "state": if firing { "firing" } else { "ok" },
                "severity": a.rule.severity,
                "cond": format!("{}  {} {}", a.rule.sql, a.rule.comparator.symbol(), fmt_num(a.rule.threshold)),
                "value": fmt_num(a.status.value),
                "since": since,
                "silence_until_ms": a.notifications.silence_until_ms,
                "renotify_interval_ms": a.notifications.renotify_interval_ms,
                "last_eval_at": (a.status.last_eval_ms != 0).then_some(a.status.last_eval_ms),
                "stale": a.rule.enabled && now.saturating_sub(if a.status.last_eval_ms == 0 { a.status.since_ms } else { a.status.last_eval_ms }) > 3 * ALERT_CADENCE_MS,
                "channel": channel,
                "enabled": a.rule.enabled,
            })
        })
        .collect();
    Ok(Json(Value::Array(out)))
}

fn default_comparator() -> Comparator {
    Comparator::Gt
}
fn default_alert_severity() -> String {
    "warning".to_string()
}

#[derive(Deserialize)]
struct NewAlert {
    name: String,
    /// SQL returning one number (its `v` column, or first numeric column).
    sql: String,
    #[serde(default = "default_comparator")]
    comparator: Comparator,
    threshold: f64,
    #[serde(default = "default_alert_severity")]
    severity: String,
    #[serde(default)]
    webhook: Option<String>,
}

async fn h_alert_create(
    State(st): State<AppState>,
    Json(req): Json<NewAlert>,
) -> Result<Response, AppError> {
    if req.name.trim().is_empty() || req.sql.trim().is_empty() {
        return Err(AppError::bad_request("name and sql are required"));
    }
    let s = store(&st)?;
    let _g = st.alerts_lock.lock().await;
    let now = st.clock.now_millis();
    let seq = st.alert_seq.fetch_add(1, Ordering::Relaxed);
    let rule = AlertRule {
        id: format!("alert-{now}-{seq}"),
        name: req.name,
        sql: req.sql,
        comparator: req.comparator,
        threshold: req.threshold,
        severity: req.severity,
        webhook: req.webhook.filter(|w| !w.trim().is_empty()),
        enabled: true,
    };
    // Evaluate once now — this both validates the SQL (a broken query → 400) and
    // seeds the rule's initial firing/OK state so the UI shows it immediately.
    let m = verdigris_ingest::Ingestor::new(s.clone(), st.table.as_str())
        .load_manifest()
        .await?;
    let files: Vec<IndexedFile> = m.files.iter().map(IndexedFile::whole).collect();
    // Interactive validation keeps its existing admission wait. The longer
    // background wait only applies to the scheduler.
    let permit = admit_alert_query(&st.admission, &st.cfg.query, &files, 50).await?;
    let value = measure(
        st.executor.as_ref(),
        &s,
        st.table.as_str(),
        &files,
        &rule.sql,
        &limits(&st),
        permit,
    )
    .await?;
    let (status, _t) = alert::evaluate(&rule, &AlertStatus::initial(now), value, now);
    let id = rule.id.clone();
    for _ in 0..ALERTS_CAS_RETRIES {
        let (mut doc, base) = load_alerts_versioned(&s, st.table.as_str()).await?;
        doc.alerts.push(Alert {
            rule: rule.clone(),
            status,
            notifications: alert::NotificationPolicy::default(),
        });
        if save_alerts_cas(&s, st.table.as_str(), &doc, base).await? {
            return Ok((StatusCode::CREATED, Json(json!({ "id": id }))).into_response());
        }
    }
    Err(anyhow::anyhow!("alert create failed after retries under contention").into())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NotificationPatch {
    silence_until_ms: Option<u64>,
    renotify_interval_ms: Option<u64>,
}

async fn h_alert_notifications(
    State(st): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(patch): Json<NotificationPatch>,
) -> ApiResult {
    let s = store(&st)?;
    let _guard = st.alerts_lock.lock().await;
    for _ in 0..ALERTS_CAS_RETRIES {
        let (mut doc, base) = load_alerts_versioned(&s, st.table.as_str()).await?;
        let Some(a) = doc.alerts.iter_mut().find(|a| a.rule.id == id) else {
            return Err(AppError::with_status(
                StatusCode::NOT_FOUND,
                "unknown alert",
            ));
        };
        if let Some(until) = patch.silence_until_ms {
            a.notifications.silence_until_ms = until;
        }
        if let Some(interval) = patch.renotify_interval_ms {
            a.notifications.renotify_interval_ms = interval;
        }
        if save_alerts_cas(&s, st.table.as_str(), &doc, base).await? {
            return Ok(Json(json!({ "id": id })));
        }
    }
    Err(anyhow::anyhow!("alert update failed after retries under contention").into())
}

async fn h_alert_delete(State(st): State<AppState>, AxPath(id): AxPath<String>) -> ApiResult {
    let s = store(&st)?;
    let _g = st.alerts_lock.lock().await;
    for _ in 0..ALERTS_CAS_RETRIES {
        let (mut doc, base) = load_alerts_versioned(&s, st.table.as_str()).await?;
        let before = doc.alerts.len();
        doc.alerts.retain(|a| a.rule.id != id);
        let removed = doc.alerts.len() != before;
        if save_alerts_cas(&s, st.table.as_str(), &doc, base).await? {
            return Ok(Json(json!({ "removed": removed })));
        }
    }
    Err(anyhow::anyhow!("alert delete failed after retries under contention").into())
}

async fn h_pipelines(State(st): State<AppState>) -> ApiResult {
    let (_s, m) = manifest(&st).await?;
    let (_min_ts, max_ts) = time_range(&m);
    // Ingest lag = how stale the newest record is.
    let lag_secs = ((st.clock.now_millis() as i64 - max_ts).max(0)) / 1000;
    // Parquet roll cadence ≈ table time-span / file count.
    let (min_ts, _mx) = time_range(&m);
    let span_secs = ((max_ts - min_ts).max(0)) / 1000;
    let rolls = if m.files.len() > 1 {
        format!("1 / {}s", (span_secs / m.files.len() as i64).max(1))
    } else {
        "—".to_string()
    };

    Ok(Json(json!({
        "sources": [],
        "transforms": [],
        "throughput": [],
        "dropRate": 0.0,            // no drop/filter pipeline yet (the "Tarnish" stage)
        "ingestLag": format!("{lag_secs}s"),
        "parquetRolls": rolls,
    })))
}

// ───────────────────────── live tail (SSE) ─────────────────────────

/// Interval between manifest polls for the live tail.
const TAIL_POLL: Duration = Duration::from_secs(1);

/// One newly published file awaiting emission.
#[derive(Debug, Clone)]
struct TailFile {
    path: String,
    bytes: u64,
    min_ts: i64,
    immutable: bool,
}

/// Cursor over append-only ingest files, carried across `unfold` steps.
///
/// A timestamp watermark (`ts > last_ts`) is not a cursor: it drops every row
/// that shares the last emitted millisecond, and it cannot represent "the first
/// 100 of this file's 1,000 same-timestamp rows". Since ingest files are
/// immutable and every file is published once, the file path *is* a stable
/// cursor. This tracks which paths have been delivered and queues newly
/// published ones, so a burst across several files is drained completely and
/// equal timestamps are ordinary data.
struct TailCursor {
    executor: Arc<dyn ServingExecutor>,
    /// `None` only when the configured store could not be built; the stream then
    /// stays alive with keepalives instead of failing the connection.
    store: Option<Store>,
    table: String,
    limits: QueryLimits,
    /// Every path already delivered *or* already present when the cursor was
    /// seeded. Compaction outputs are added here without being emitted.
    known: HashSet<String>,
    /// New ingest files, oldest first, each emitted exactly once.
    pending: VecDeque<TailFile>,
    /// Rows fetched but not yet emitted (one SSE event each).
    queue: VecDeque<Value>,
    /// False until a manifest snapshot has seeded `known`. Until then, existing
    /// rows are backlog, not new events.
    initialized: bool,
}

impl TailCursor {
    async fn new(st: &AppState) -> Self {
        match store(st) {
            Ok(s) => {
                Self::with_store(
                    s,
                    st.table.as_str().to_string(),
                    limits(st),
                    st.executor.clone(),
                )
                .await
            }
            Err(e) => {
                tracing::warn!(error = %e, "live tail cannot build store");
                Self {
                    executor: st.executor.clone(),
                    store: None,
                    table: st.table.as_str().to_string(),
                    limits: limits(st),
                    known: HashSet::new(),
                    pending: VecDeque::new(),
                    queue: VecDeque::new(),
                    initialized: false,
                }
            }
        }
    }

    async fn with_store(
        store: Store,
        table: String,
        limits: QueryLimits,
        executor: Arc<dyn ServingExecutor>,
    ) -> Self {
        let mut c = Self {
            executor,
            store: Some(store),
            table,
            limits,
            known: HashSet::new(),
            pending: VecDeque::new(),
            queue: VecDeque::new(),
            initialized: false,
        };
        // Baseline failure is not fatal: retry on the first poll.
        let _ = c.seed_baseline().await;
        c
    }

    /// Snapshot the manifest and treat everything in it as already seen, so a
    /// fresh connection streams only logs that arrive after it connected.
    async fn seed_baseline(&mut self) -> anyhow::Result<()> {
        let Some(store) = self.store.clone() else {
            anyhow::bail!("tail store unavailable");
        };
        let m = verdigris_ingest::Ingestor::new(store, self.table.clone())
            .load_manifest()
            .await?;
        self.known = m.files.iter().map(|f| f.path.clone()).collect();
        self.initialized = true;
        Ok(())
    }

    /// Discover files published since the last poll. Only ingest `part-` files
    /// carry new events; a compaction output republishes rows that have already
    /// been streamed and would otherwise appear twice.
    async fn discover(&mut self) -> anyhow::Result<()> {
        let Some(store) = self.store.clone() else {
            anyhow::bail!("tail store unavailable");
        };
        let m = verdigris_ingest::Ingestor::new(store, self.table.clone())
            .load_manifest()
            .await?;

        let mut new: Vec<TailFile> = m
            .files
            .iter()
            .filter(|f| f.is_ingest_part() && f.rows > 0 && !self.known.contains(&f.path))
            .map(|f| TailFile {
                path: f.path.clone(),
                bytes: f.bytes,
                min_ts: f.min_ts,
                immutable: f.is_immutable_key(),
            })
            .collect();
        // Mark every current path known — including compaction outputs — so the
        // manifest is not re-walked for the same retired/rewritten names forever.
        self.known.extend(m.files.iter().map(|f| f.path.clone()));
        // Deterministic delivery order for a burst spanning several files.
        new.sort_by(|a, b| a.min_ts.cmp(&b.min_ts).then_with(|| a.path.cmp(&b.path)));
        self.pending.extend(new);
        Ok(())
    }

    /// Read one whole file. Files are immutable and bounded by the ingest batch
    /// policy, and fetching the file as one result set means pagination can never
    /// skip a row that shares a timestamp with the page boundary.
    async fn fetch(&self, file: &TailFile) -> anyhow::Result<Vec<Value>> {
        let Some(store) = self.store.clone() else {
            anyhow::bail!("tail store unavailable");
        };
        let files = vec![IndexedFile {
            path: file.path.clone(),
            bytes: file.bytes,
            row_groups: None,
            immutable: file.immutable,
        }];
        // `arrow_cast(ts, 'Int64')` keeps the internal epoch-millis helper out of
        // the public row contract while still letting `ORDER BY ts` use the
        // timestamp column.
        let sql = format!(
            "SELECT arrow_cast(ts, 'Int64') AS ts_millis, \
                    ts, level, service, status, message, trace_id, attrs_json \
             FROM {} ORDER BY ts ASC",
            self.table
        );
        let mut rows = self
            .executor
            .json(SqlRequest {
                store,
                table: &self.table,
                files: &files,
                sql: &sql,
                limits: &self.limits,
                cache: None,
                profile: None,
            })
            .await?;
        for r in &mut rows {
            // Drop the internal helper column so the emitted contract is clean.
            if let Some(obj) = r.as_object_mut() {
                obj.remove("ts_millis");
            }
        }
        Ok(rows)
    }

    /// Advance the cursor: emit queued rows, fetch the next pending file, or
    /// sleep and poll for newly published files.
    async fn fill(&mut self) -> anyhow::Result<()> {
        if !self.queue.is_empty() {
            return Ok(());
        }
        if let Some(file) = self.pending.front().cloned() {
            let rows = self.fetch(&file).await?;
            drop(file);
            self.pending.pop_front();
            self.queue.extend(rows);
            return Ok(());
        }

        tokio::time::sleep(TAIL_POLL).await;
        if !self.initialized {
            self.seed_baseline().await?;
        } else {
            self.discover().await?;
        }
        Ok(())
    }
}

/// `GET /v1/tail` — a live tail as `text/event-stream`. Each `data:` line is one
/// JSON log row (`{ts, level, service, message, trace_id, status, attrs_json}`).
/// It polls the manifest every second for newly published ingest files; each
/// file is delivered once, in full, so bursts and rows sharing a timestamp are
/// never dropped.
async fn h_tail(State(st): State<AppState>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let init = TailCursor::new(&st).await;

    let stream = futures::stream::unfold(init, |mut s| async move {
        loop {
            // Drain already-fetched rows one event at a time.
            if let Some(row) = s.queue.pop_front() {
                let ev = Event::default().data(row.to_string());
                return Some((Ok::<Event, Infallible>(ev), s));
            }
            // Otherwise advance the cursor (this may sleep for the poll interval).
            if let Err(e) = s.fill().await {
                // Transient (e.g. manifest mid-write): retry next tick. Sleep
                // explicitly — a failing fetch leaves its file pending, and
                // looping immediately would hammer the store once per event.
                tracing::debug!(error = %e, "live tail poll failed");
                tokio::time::sleep(TAIL_POLL).await;
            }
            if s.queue.is_empty() && s.pending.is_empty() {
                // Nothing new: emit a comment so the connection stays warm and the
                // loop yields back to the client.
                let ev = Event::default().comment("keepalive");
                return Some((Ok::<Event, Infallible>(ev), s));
            }
        }
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use verdigris_core::batch::BatchPolicy;
    use verdigris_core::model::Level;

    #[test]
    fn query_request_defaults_to_histogram_and_allows_opt_out() {
        let req: QueryReq = serde_json::from_str(r#"{"sql":"service:auth"}"#).unwrap();
        assert!(
            req.histogram,
            "the UI's existing body must keep the histogram"
        );
        let req: QueryReq =
            serde_json::from_str(r#"{"sql":"service:auth","histogram":false}"#).unwrap();
        assert!(!req.histogram);
    }

    #[test]
    fn ndjson_parses_and_skips_bad_lines() {
        let body = "{\"ts_millis\":1,\"level\":\"error\",\"service\":\"auth\",\"message\":\"boom\"}\n\
                    not json\n\
                    {\"ts_millis\":2,\"level\":\"INFO\",\"service\":\"api\",\"status\":200,\"message\":\"ok\"}";
        let (recs, skipped, err) = parse_ingest_body(body);
        assert_eq!(recs.len(), 2);
        assert_eq!(skipped, 1);
        assert!(err.unwrap().starts_with("line 2:"));
        assert_eq!(recs[0].level, Level::Error);
        assert_eq!(recs[1].status, Some(200));
    }

    #[test]
    fn json_array_parses() {
        let body = "[{\"ts_millis\":1,\"level\":\"debug\",\"service\":\"x\",\"message\":\"a\"},\
                     {\"ts_millis\":2,\"level\":\"warn\",\"service\":\"y\",\"message\":\"b\"}]";
        let (recs, skipped, _) = parse_ingest_body(body);
        assert_eq!(recs.len(), 2);
        assert_eq!(skipped, 0);
        assert_eq!(recs[0].level, Level::Debug);
    }

    #[test]
    fn single_object_parses() {
        let (recs, skipped, _) =
            parse_ingest_body("{\"ts_millis\":1,\"service\":\"x\",\"message\":\"m\"}");
        assert_eq!(recs.len(), 1);
        assert_eq!(skipped, 0);
        assert_eq!(recs[0].level, Level::Info); // defaulted
    }

    #[test]
    fn empty_body_yields_no_records() {
        let (recs, _, _) = parse_ingest_body("   \n  \n");
        assert!(recs.is_empty());
    }

    #[tokio::test]
    async fn live_tail_delivers_bursts_and_equal_timestamps_without_dropping() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let ing = verdigris_ingest::Ingestor::new(store.clone(), "logs");
        let routing = verdigris_core::config::RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };

        // Baseline before any data: a fresh connection streams only what arrives
        // after it connects.
        let mut tail = TailCursor::with_store(
            store.clone(),
            "logs".into(),
            QueryLimits::default(),
            Arc::new(DataFusionExecutor),
        )
        .await;

        // 250 rows that all share one millisecond, rolled into three files. The
        // old `ts > last_ts` watermark returned at most the first 100 and then
        // stalled forever; file-cursor delivery must return all 250 exactly once.
        let ts = 1_700_000_000_000i64;
        let recs: Vec<LogRecord> = (0..250)
            .map(|i| LogRecord {
                ts_millis: ts,
                level: Level::Info,
                service: "burst".into(),
                status: Some(200),
                message: format!("burst-{i}"),
                trace_id: Some(format!("trace-{i}")),
                attrs: Default::default(),
            })
            .collect();
        ing.ingest(recs, &routing, policy).await.unwrap();

        tail.discover().await.unwrap();
        assert_eq!(tail.pending.len(), 3, "three rolled files in the burst");
        let mut got = Vec::new();
        loop {
            if tail.queue.is_empty() {
                if tail.pending.is_empty() {
                    break;
                }
                tail.fill().await.unwrap();
            }
            while let Some(v) = tail.queue.pop_front() {
                got.push(v);
            }
        }

        let mut messages: Vec<String> = got
            .iter()
            .map(|v| v["message"].as_str().unwrap().to_string())
            .collect();
        messages.sort();
        let mut expected: Vec<String> = (0..250).map(|i| format!("burst-{i}")).collect();
        expected.sort();
        assert_eq!(messages.len(), 250, "no burst row may be dropped");
        assert_eq!(messages, expected, "every row exactly once");
        // Discovery marked all three files, so another poll emits nothing.
        tail.discover().await.unwrap();
        assert!(tail.pending.is_empty());
    }

    #[tokio::test]
    async fn live_tail_skips_compaction_rewrites() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let ing = verdigris_ingest::Ingestor::new(store.clone(), "logs");
        let routing = verdigris_core::config::RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        for i in 0u64..4 {
            ing.ingest(
                verdigris_ingest::generate::generate(100, i, (i as i64) * 1_000),
                &routing,
                policy,
            )
            .await
            .unwrap();
        }

        let mut tail = TailCursor::with_store(
            store,
            "logs".into(),
            QueryLimits::default(),
            Arc::new(DataFusionExecutor),
        )
        .await;
        ing.compact(u64::MAX).await.unwrap();

        // Compaction publishes new paths, but they contain rows the stream has
        // already seen (or baseline backlog). Nothing should be re-emitted.
        tail.discover().await.unwrap();
        assert!(
            tail.pending.is_empty(),
            "compaction output is not new traffic"
        );
    }

    #[tokio::test]
    async fn auto_compaction_triggers_below_and_above_threshold() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let ing = verdigris_ingest::Ingestor::new(s.clone(), "logs");
        let routing = verdigris_core::config::RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        // Many small ingests -> many small files (the streaming reality).
        for i in 0u64..10 {
            let recs = verdigris_ingest::generate::generate(100, i, (i as i64) * 1_000_000);
            ing.ingest(recs, &routing, policy).await.unwrap();
        }
        let before = ing.load_manifest().await.unwrap().files.len();
        assert!(before > 3, "expected many small files, got {before}");

        let lock = tokio::sync::Mutex::new(());
        let metrics = CompactionMetrics::new();
        let mut cfg = verdigris_core::config::CompactionConfig {
            interval_secs: 12 * 3600,
            trigger_pending_files: 10_000,
            target_mib: 10,
            max_merge_files_per_pass: 2,
            ..Default::default()
        };
        let target = cfg.target_bytes();
        // Drive the production scheduler with `SimClock`, not the wall clock —
        // this is the point of the seam. A fixed non-zero start stands in for a
        // real epoch so `last_run_ms` is distinguishable from "never ran" (0).
        let clock: Arc<dyn Clock> =
            Arc::new(verdigris_core::clock::SimClock::new(1_700_000_000_000));

        // Trigger far above pending -> no-op; files and counters untouched.
        scheduled_compaction_tick(&s, "logs", &lock, &clock, &cfg, false, &metrics, None)
            .await
            .unwrap();
        assert_eq!(metrics.runs_total.load(Ordering::Relaxed), 0);
        assert_eq!(
            ing.load_manifest().await.unwrap().files.len(),
            before,
            "must not compact below the trigger"
        );

        cfg.trigger_pending_files = 2;
        // Low trigger + tiny per-pass budget -> multiple bounded passes drain the
        // backlog fully; files shrink and metrics record one run.
        scheduled_compaction_tick(&s, "logs", &lock, &clock, &cfg, false, &metrics, None)
            .await
            .unwrap();
        let after = ing.load_manifest().await.unwrap().files.len();
        assert!(
            after < before,
            "auto-compaction should reduce files ({before} -> {after})"
        );
        assert_eq!(metrics.runs_total.load(Ordering::Relaxed), 1);
        assert!(metrics.files_merged_total.load(Ordering::Relaxed) > 0);
        assert_eq!(
            metrics.last_run_ms.load(Ordering::Relaxed),
            1_700_000_000_000 + 86_400_000
        );
        // Fully drained: nothing left pending.
        assert_eq!(
            verdigris_ingest::pending_compaction_total(&ing.load_manifest().await.unwrap(), target),
            0,
            "bounded passes should drain the backlog"
        );
    }

    #[tokio::test]
    async fn same_seed_replays_ingest_compaction_and_query() {
        async fn transcript(seed: u64) -> Vec<u8> {
            let clock: Arc<dyn Clock> = Arc::new(verdigris_core::clock::SimClock::new(1000));
            let s: Store = Arc::new(
                verdigris_storage::sim::SimObjectStore::new(clock.clone()).with_seed(seed),
            );
            let ing = verdigris_ingest::Ingestor::new(s.clone(), "logs").with_clock(clock.clone());
            let mut events = Vec::new();
            for i in 0..4 {
                let written = ing
                    .ingest(
                        verdigris_ingest::generate::generate(20, seed + i, (i * 100_000) as i64),
                        &Default::default(),
                        BatchPolicy {
                            max_rows: 20,
                            max_bytes: usize::MAX,
                        },
                    )
                    .await
                    .unwrap();
                events.push(json!([
                    "ingest",
                    written.iter().map(|f| &f.path).collect::<Vec<_>>()
                ]));
            }
            let cfg = verdigris_core::config::CompactionConfig {
                trigger_pending_files: 2,
                ..Default::default()
            };
            let metrics = CompactionMetrics::new();
            scheduled_compaction_tick(
                &s,
                "logs",
                &tokio::sync::Mutex::new(()),
                &clock,
                &cfg,
                false,
                &metrics,
                None,
            )
            .await
            .unwrap();
            assert_eq!(metrics.runs_total.load(Ordering::Relaxed), 1);
            let manifest = ing.load_manifest().await.unwrap();
            events.push(json!([
                "compact",
                manifest.compaction_gen,
                manifest.files.iter().map(|f| &f.path).collect::<Vec<_>>()
            ]));
            let files = manifest
                .files
                .iter()
                .map(IndexedFile::whole)
                .collect::<Vec<_>>();
            let rows = verdigris_query::engine::query_table_json(
                s,
                "logs",
                &files,
                "SELECT service, count(*) AS n FROM logs GROUP BY service ORDER BY service",
                &QueryLimits::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                rows.iter().map(|r| r["n"].as_u64().unwrap()).sum::<u64>(),
                80
            );
            events.push(json!(["query", rows]));
            serde_json::to_vec(&events).unwrap()
        }
        let first = transcript(7).await;
        assert_eq!(first, transcript(7).await);
        assert_ne!(first, transcript(8).await);
    }

    #[tokio::test]
    async fn serving_query_uses_injected_executor_for_rows_histogram_and_arrow() {
        use verdigris_query::{
            serving::{ArrowScan, JsonScan},
            ScanExecutor,
        };
        #[derive(Default)]
        struct Counting {
            json: AtomicU64,
            arrow: AtomicU64,
        }
        #[async_trait::async_trait]
        impl ScanExecutor<JsonScan> for Counting {
            async fn scan(&self, request: SqlRequest<'_>) -> anyhow::Result<Vec<Value>> {
                assert!(!request.files.is_empty());
                self.json.fetch_add(1, Ordering::Relaxed);
                Ok(vec![json!({"total": 1, "errors": 0})])
            }
        }
        #[async_trait::async_trait]
        impl ScanExecutor<ArrowScan> for Counting {
            async fn scan(
                &self,
                _: SqlRequest<'_>,
            ) -> anyhow::Result<verdigris_query::engine::ArrowOutput> {
                self.arrow.fetch_add(1, Ordering::Relaxed);
                Ok(verdigris_query::engine::ArrowOutput {
                    bytes: vec![],
                    rows: 1,
                })
            }
        }
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let mut st = audit_test_state(s.clone(), tx);
        let counter = Arc::new(Counting::default());
        st.executor = counter.clone();
        verdigris_ingest::Ingestor::new(s, st.table.as_str())
            .ingest(
                verdigris_ingest::generate::generate(5, 1, 0),
                &st.cfg.routing,
                st.cfg.ingest.batch_policy(),
            )
            .await
            .unwrap();
        for arrow in [false, true] {
            let mut h = HeaderMap::new();
            if arrow {
                h.insert(
                    ACCEPT,
                    "application/vnd.apache.arrow.stream".parse().unwrap(),
                );
            }
            let req = QueryReq {
                sql: "SELECT * FROM t".into(),
                tiers: vec![],
                histogram: true,
            };
            assert!(h_query(State(st.clone()), h, None, Json(req)).await.is_ok());
        }
        assert_eq!(counter.json.load(Ordering::Relaxed), 3);
        assert_eq!(counter.arrow.load(Ordering::Relaxed), 1);
    }

    fn audit_rec(i: i64) -> QueryRecord {
        QueryRecord {
            id: format!("audit-{i}"),
            ts_millis: i,
            user: "u".into(),
            sql: "select 1".into(),
            scanned_bytes: i as u64,
            cost_usd: 0.0,
            tier: "hot".into(),
        }
    }

    #[tokio::test]
    async fn audit_appends_persist_and_trim_to_cap() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        // Fresh store → empty history, no version.
        let (doc, v) = load_audit(&s, "t").await.unwrap();
        assert!(doc.queries.is_empty() && v.is_none());

        let n = QUERY_HISTORY_CAP + 10;
        for i in 0..n {
            append_audit(&s, "t", audit_rec(i as i64)).await.unwrap();
        }
        // A "restarted" process (fresh load) sees the newest CAP records, oldest
        // first — the 10 earliest were trimmed.
        let (doc, v) = load_audit(&s, "t").await.unwrap();
        assert!(v.is_some());
        assert_eq!(doc.queries.len(), QUERY_HISTORY_CAP);
        assert_eq!(doc.queries.first().unwrap().ts_millis, 10);
        assert_eq!(doc.queries.last().unwrap().ts_millis, (n - 1) as i64);
    }

    #[tokio::test]
    async fn webhook_retries_keep_the_committed_key_across_restart() {
        use axum::extract::State;
        use verdigris_core::clock::SimClock;
        type Attempts = Arc<tokio::sync::Mutex<Vec<String>>>;
        async fn receiver(State(keys): State<Attempts>, h: HeaderMap) -> StatusCode {
            let mut keys = keys.lock().await;
            keys.push(h["Idempotency-Key"].to_str().unwrap().to_owned());
            if keys.len() <= 3 {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::NO_CONTENT
            }
        }
        let keys = Attempts::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/", post(receiver))
            .with_state(keys.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let clock = SimClock::new(100);
        let client = reqwest::Client::new();
        let delivery = alert::WebhookDelivery {
            sequence: 1,
            rule_id: "r".into(),
            url,
            attempts: 0,
            retry_at_ms: 100,
            payload: json!({"state":"firing"}),
        };
        let doc = AlertsDoc {
            delivery_sequence: 1,
            pending_deliveries: vec![delivery],
            ..Default::default()
        };
        deliver_webhooks(&s, "logs", &clock, &client).await.unwrap();
        assert!(keys.lock().await.is_empty());
        assert!(save_alerts_cas(&s, "logs", &doc, None).await.unwrap());
        for attempts in 1..=3 {
            deliver_webhooks(&s, "logs", &clock, &client).await.unwrap();
            let reloaded = load_alerts(&s, "logs").await.unwrap();
            let event = &reloaded.pending_deliveries[0];
            assert_eq!(event.attempts, attempts);
            deliver_webhooks(&s, "logs", &clock, &client).await.unwrap();
            assert_eq!(keys.lock().await.len(), attempts as usize);
            clock.advance(event.retry_at_ms - clock.now_millis());
        }
        // The receiver gets a 2xx, but the worker crashes before saving its
        // acknowledgement. A fresh worker reads the same key from storage.
        let outstanding = load_alerts(&s, "logs")
            .await
            .unwrap()
            .pending_deliveries
            .remove(0);
        let first_key = keys.lock().await[0].clone();
        assert!(client
            .post(&outstanding.url)
            .header("Idempotency-Key", first_key)
            .json(&outstanding.payload)
            .send()
            .await
            .unwrap()
            .status()
            .is_success());
        deliver_webhooks(&s, "logs", &clock, &client).await.unwrap();
        assert!(load_alerts(&s, "logs")
            .await
            .unwrap()
            .pending_deliveries
            .is_empty());
        let keys = keys.lock().await;
        assert_eq!(keys.len(), 5);
        assert!(keys.iter().all(|key| key == &keys[0]));
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires the hosted MinIO fixture"]
    async fn minio_alert_transitions_survive_restart_and_cas_conflict() {
        let cfg = StorageConfig::S3 {
            bucket: std::env::var("VERDIGRIS_S3_BUCKET").unwrap(),
            endpoint: Some(std::env::var("VERDIGRIS_S3_ENDPOINT").unwrap()),
            region: Some("us-east-1".into()),
            allow_http: true,
            access_key_id: Some(std::env::var("VERDIGRIS_S3_ACCESS_KEY").unwrap()),
            secret_access_key: Some(std::env::var("VERDIGRIS_S3_SECRET_KEY").unwrap()),
            prefix: None,
        };
        let table = "parity_alerts";
        let store = verdigris_storage::build(&cfg).unwrap();
        let clock = Arc::new(verdigris_core::clock::SimClock::new(1000));
        let evaluator = || {
            let (tx, _) = tokio::sync::mpsc::channel(1);
            let state = audit_test_state(verdigris_storage::build(&cfg).unwrap(), tx);
            AlertEvaluator {
                executor: state.executor.clone(),
                store: state.store.clone(),
                table: Arc::new(table.into()),
                alerts_lock: state.alerts_lock.clone(),
                limits: limits(&state),
                clock: clock.clone(),
                admission: state.admission.clone(),
                query: state.cfg.query.clone(),
                metrics: state.metrics.clone(),
            }
        };
        let ing = verdigris_ingest::Ingestor::new(store.clone(), table);
        let append = |seed| {
            let records = verdigris_ingest::generate::generate(10, seed, 0);
            let ing = &ing;
            async move {
                ing.ingest(records, &Default::default(), BatchPolicy::default())
                    .await
                    .unwrap();
            }
        };
        append(1).await;
        // A document written by an older process has no outbox or policy fields.
        let legacy: AlertsDoc = serde_json::from_value(json!({"alerts":[{"rule":{
            "id":"r", "name":"volume", "sql":"SELECT count(*) AS v FROM parity_alerts",
            "comparator":"lt", "threshold":15, "webhook":"http://127.0.0.1/unused"},
            "status": AlertStatus::initial(1000)}]}))
        .unwrap();
        assert!(save_alerts_cas(&store, table, &legacy, None).await.unwrap());
        let (stale, version) = load_alerts_versioned(&store, table).await.unwrap();
        evaluate_alert_pass(&evaluator()).await.unwrap();
        assert!(!save_alerts_cas(&store, table, &stale, version)
            .await
            .unwrap());
        clock.advance(86_400_000);
        evaluate_alert_pass(&evaluator()).await.unwrap();
        let fired = load_alerts(&store, table).await.unwrap();
        assert_eq!(fired.pending_deliveries.len(), 1);
        assert_eq!(fired.pending_deliveries[0].payload["state"], "firing");
        append(2).await;
        clock.advance(6 * 86_400_000);
        evaluate_alert_pass(&evaluator()).await.unwrap();
        evaluate_alert_pass(&evaluator()).await.unwrap();
        let recovered = load_alerts(&store, table).await.unwrap();
        assert_eq!(recovered.alerts[0].status.state, AlertState::Ok);
        assert_eq!(recovered.pending_deliveries.len(), 2);
        assert_eq!(recovered.pending_deliveries[1].payload["state"], "resolved");
        assert_eq!(recovered.delivery_sequence, 2);
    }

    #[tokio::test]
    async fn alerts_cas_rejects_stale_writers() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let doc = AlertsDoc::default();
        // First create wins; a second create (another replica seeding) conflicts.
        assert!(save_alerts_cas(&s, "t", &doc, None).await.unwrap());
        assert!(!save_alerts_cas(&s, "t", &doc, None).await.unwrap());
        // Two writers load the same version; the second commit is stale → rejected.
        let (_a, va) = load_alerts_versioned(&s, "t").await.unwrap();
        let (_b, vb) = load_alerts_versioned(&s, "t").await.unwrap();
        assert!(save_alerts_cas(&s, "t", &doc, va).await.unwrap());
        assert!(!save_alerts_cas(&s, "t", &doc, vb).await.unwrap());
        // Reload → fresh version → commit lands.
        let (_b2, vb2) = load_alerts_versioned(&s, "t").await.unwrap();
        assert!(save_alerts_cas(&s, "t", &doc, vb2).await.unwrap());
    }

    #[tokio::test]
    async fn corrupt_audit_doc_reads_empty_and_is_repaired_by_append() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        s.put(
            &audit_path("t"),
            bytes::Bytes::from_static(b"{ not json").into(),
        )
        .await
        .unwrap();
        // Corrupt → empty history (queries must not fail), version preserved.
        let (doc, v) = load_audit(&s, "t").await.unwrap();
        assert!(doc.queries.is_empty());
        assert!(
            v.is_some(),
            "version kept so the next append repairs the doc"
        );
        // The next append overwrites the corrupt doc under CAS.
        append_audit(&s, "t", audit_rec(1)).await.unwrap();
        let (doc, _) = load_audit(&s, "t").await.unwrap();
        assert_eq!(doc.queries.len(), 1);
    }

    #[derive(Debug)]
    struct FlakyStore {
        inner: Store,
        failures: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for FlakyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FlakyStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FlakyStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            options: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self
                .failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok_and(|n| n > 0)
            {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "transient audit store failure".into(),
                });
            }
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A store whose writes never complete. Used to prove the direct-append
    /// fallback is bounded by the same deadline as the queue/ack path.
    #[derive(Debug)]
    struct HangingPutStore {
        inner: Store,
    }

    impl std::fmt::Display for HangingPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HangingPutStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for HangingPutStore {
        async fn put_opts(
            &self,
            _location: &ObjPath,
            _payload: object_store::PutPayload,
            _options: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            std::future::pending::<()>().await;
            unreachable!("pending never returns")
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn audit_test_state(store: Store, tx: tokio::sync::mpsc::Sender<AuditJob>) -> AppState {
        AppState {
            cfg: Arc::new(Config::default()),
            table: Arc::new("t".into()),
            ingest_lock: Arc::new(tokio::sync::Mutex::new(())),
            ingest_phases: None,
            alerts_lock: Arc::new(tokio::sync::Mutex::new(())),
            alert_seq: Arc::new(AtomicU64::new(0)),
            audit_replica: Arc::from("test-replica"),
            audit_seq: Arc::new(AtomicU64::new(0)),
            audit: Arc::new(AuditMetrics::default()),
            admission: Arc::new(Admission::new(
                4,
                1,
                Arc::new(verdigris_core::clock::SimClock::new(0)),
            )),
            ingest_sem: Arc::new(tokio::sync::Semaphore::new(1)),
            tokens: Arc::new(tokio::sync::RwLock::new(TokensDoc::default())),
            metrics: Arc::new(HttpMetrics::new()),
            query_history: Arc::new(tokio::sync::Mutex::new(VecDeque::new())),
            spend_cache: Default::default(),
            compaction: Arc::new(CompactionMetrics::new()),
            clock: Arc::new(verdigris_core::clock::SimClock::new(1_700_000_000_000)),
            store,
            query_cache: Arc::new(QueryCache::new(1024 * 1024)),
            dashboard_cache: None,
            executor: Arc::new(DataFusionExecutor),
            audit_tx: tx,
        }
    }

    #[test]
    fn service_p99_uses_measured_buckets_and_reports_overflow() {
        let m = HttpMetrics::new();
        assert!(m.http_latency()["p99UpperMs"].is_null());
        for _ in 0..99 {
            m.observe(8.0, 200);
        }
        m.observe(11_000.0, 503);
        let measured = m.http_latency();
        assert_eq!(measured["samples"], 100);
        assert_eq!(measured["p99UpperMs"], 10.0);
        m.observe(12_000.0, 200);
        let overflow = m.http_latency();
        assert_eq!(overflow["samples"], 101);
        assert!(overflow["p99UpperMs"].is_null());
        assert_eq!(overflow["overflowAboveMs"], 10_000.0);
    }

    #[tokio::test]
    async fn dashboard_snapshot_refreshes_after_ingest_and_compaction() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let (tx, _) = tokio::sync::mpsc::channel(1);
        let mut st = audit_test_state(store.clone(), tx);
        // Route this fixture to readable tiers. Cold-file eligibility is
        // tested separately below to preserve the archive restore policy.
        Arc::make_mut(&mut st.cfg).routing.debug = Tier::Warm;
        st.dashboard_cache = Some(Arc::new(DashboardCache::default()));
        let ingestor = verdigris_ingest::Ingestor::new(store, st.table.as_str());
        let before = verdigris_ingest::generate::generate(20, 0, 0);
        ingest_write_then_commit(&st, before)
            .await
            .unwrap_or_else(|e| panic!("{}", e.message));

        async fn metrics(st: &AppState) -> Value {
            h_metrics(State(st.clone()))
                .await
                .unwrap_or_else(|e| panic!("{}", e.message))
                .0
        }

        let first = metrics(&st).await;
        assert_eq!(first["dashboardSnapshotHits"], 0);
        assert_eq!(first["p99Source"], "unavailable");
        assert_eq!(first.get("p99"), Some(&Value::Null));
        assert_eq!(first["tiles"].get("p99"), Some(&Value::Null));
        assert_eq!(first["serviceLatency"]["samples"], 0);
        let hit = metrics(&st).await;
        assert_eq!(hit["dashboardSnapshotHits"], 1);
        assert_eq!(first["ingestRate"], hit["ingestRate"]);

        let after = verdigris_ingest::generate::generate(20, 1, 0);
        ingest_write_then_commit(&st, after)
            .await
            .unwrap_or_else(|e| panic!("{}", e.message));
        let fresh = metrics(&st).await;
        assert_eq!(fresh["dashboardSnapshotHits"], 1);
        assert_ne!(first["ingestRate"], fresh["ingestRate"]);
        assert_eq!(metrics(&st).await["dashboardSnapshotHits"], 2);

        let compacted = ingestor.compact(1024 * 1024).await.unwrap();
        assert!(!compacted.is_empty());
        let rebuilt = metrics(&st).await;
        assert_eq!(rebuilt["dashboardSnapshotHits"], 2);
        assert_eq!(rebuilt["ingestRate"], fresh["ingestRate"]);
        assert_eq!(metrics(&st).await["dashboardSnapshotHits"], 3);
        Arc::make_mut(&mut st.cfg).query.max_scan_gib = 1e-10;
        let rejected = h_metrics(State(st.clone())).await.err().unwrap();
        assert_eq!(rejected.status, StatusCode::PAYLOAD_TOO_LARGE);

        let mut manifest = ingestor.load_manifest().await.unwrap();
        let tier = manifest.files[0].tier;
        manifest.files[0].tier = Tier::Cold;
        assert!(!DashboardSnapshot::accepts(&manifest));
        manifest.files[0].tier = tier;
        manifest.files[0].path = "logs/hot/part-00001.parquet".into();
        assert!(!DashboardSnapshot::accepts(&manifest));
    }

    #[tokio::test]
    async fn background_alert_metrics_record_persisted_outcomes() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let (tx, _) = tokio::sync::mpsc::channel(1);
        let st = audit_test_state(store.clone(), tx);
        let table = st.table.as_str();
        verdigris_ingest::Ingestor::new(store.clone(), table)
            .ingest(
                verdigris_ingest::generate::generate(10, 0, 0),
                &st.cfg.routing,
                st.cfg.ingest.batch_policy(),
            )
            .await
            .unwrap();
        let doc = AlertsDoc {
            alerts: [
                ("complete", "SELECT count(*) AS v FROM t", true),
                ("invalid", "SELECT absent AS v FROM t", true),
                ("disabled", "SELECT count(*) AS v FROM t", false),
            ]
            .into_iter()
            .map(|(name, sql, enabled)| Alert {
                rule: AlertRule {
                    id: name.into(),
                    name: name.into(),
                    sql: sql.into(),
                    comparator: Comparator::Gt,
                    threshold: 100.0,
                    severity: "info".into(),
                    webhook: None,
                    enabled,
                },
                status: AlertStatus::initial(0),
                notifications: Default::default(),
            })
            .collect(),
            ..Default::default()
        };
        assert!(save_alerts_cas(&store, table, &doc, None).await.unwrap());
        let evaluator = AlertEvaluator {
            executor: st.executor.clone(),
            store: store.clone(),
            table: st.table.clone(),
            alerts_lock: st.alerts_lock.clone(),
            limits: limits(&st),
            clock: st.clock.clone(),
            admission: Arc::new(Admission::new(1, 1, st.clock.clone())),
            query: st.cfg.query.clone(),
            metrics: st.metrics.clone(),
        };
        evaluate_all(&evaluator).await;
        assert_eq!(
            load_alerts(&store, table).await.unwrap().alerts[0]
                .status
                .value,
            10.0
        );
        let permit = evaluator
            .admission
            .admit(false, Duration::ZERO)
            .await
            .unwrap();
        evaluate_all(&evaluator).await;
        drop(permit);
        let rendered = st.metrics.render();
        for (outcome, count) in [
            ("completed", 1),
            ("shed", 2),
            ("failed", 1),
            ("disabled", 2),
        ] {
            assert!(rendered.contains(&format!(
                "verdigris_alert_evaluations_total{{outcome=\"{outcome}\"}} {count}\n"
            )));
        }
        assert!(rendered.contains("verdigris_alert_evaluation_pass_failures_total 0\n"));
    }

    #[tokio::test]
    async fn audit_worker_batches_acknowledges_and_drains_on_shutdown() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let metrics = Arc::new(AuditMetrics::default());
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let handle = tokio::spawn(audit_worker(
            s.clone(),
            "t".into(),
            Arc::new(verdigris_core::clock::SimClock::new(0)),
            rx,
            metrics.clone(),
        ));

        let mut acks = Vec::new();
        for i in 0..20 {
            let (ack, ack_rx) = tokio::sync::oneshot::channel();
            tx.send(AuditJob {
                rec: audit_rec(i),
                ack,
                audit_started_us: 0,
            })
            .await
            .unwrap();
            acks.push(ack_rx);
        }
        drop(tx); // orderly shutdown: channel closes, worker drains, then exits.
        handle.await.unwrap();

        for ack in acks {
            assert!(ack.await.unwrap().is_ok(), "every record must be acked");
        }
        let (doc, _) = load_audit(&s, "t").await.unwrap();
        assert_eq!(doc.queries.len(), 20);
        let unique: std::collections::HashSet<&str> =
            doc.queries.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(unique.len(), 20, "retries must not duplicate records");
        assert_eq!(metrics.acked.load(Ordering::Relaxed), 20);
        assert_eq!(metrics.queued.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn audit_batch_retries_transient_errors() {
        let inner: Store = Arc::new(object_store::memory::InMemory::new());
        let store: Store = Arc::new(FlakyStore {
            inner: inner.clone(),
            failures: std::sync::atomic::AtomicUsize::new(1),
        });
        let mut cache = None;
        let mut timing = AuditBatchTiming::default();
        commit_audit_batch(
            &store,
            "t",
            &mut cache,
            vec![audit_rec(1)],
            &verdigris_core::clock::SimClock::new(0),
            &mut timing,
        )
        .await
        .unwrap();
        assert_eq!(timing.attempts, 2);
        let (doc, _) = load_audit(&inner, "t").await.unwrap();
        assert_eq!(doc.queries.len(), 1);
        assert_eq!(doc.queries[0].id, "audit-1");
    }

    #[tokio::test]
    async fn audit_batch_reloads_after_stale_etag() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let table = "test-audit-stale-update";
        let path = audit_path(table);
        match store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => panic!("clearing test audit object: {error}"),
        }
        append_audit(&store, table, audit_rec(0)).await.unwrap();
        let (established, version) = load_audit(&store, table).await.unwrap();
        let version = version.unwrap();
        let initial_etag = version.e_tag.clone().expect("CAS requires an ETag");
        // Establish the same cached version in both replicas before either writes.
        let mut first = Some(AuditCache {
            doc: established.clone(),
            version: Some(version.clone()),
            no_cas: false,
        });
        let mut stale = Some(AuditCache {
            doc: established,
            version: Some(version),
            no_cas: false,
        });
        commit_audit_batch(
            &store,
            table,
            &mut first,
            vec![audit_rec(1)],
            &verdigris_core::clock::SimClock::new(0),
            &mut AuditBatchTiming::default(),
        )
        .await
        .unwrap();
        let (_, written_version) = load_audit(&store, table).await.unwrap();
        assert_ne!(
            written_version.unwrap().e_tag.as_deref(),
            Some(initial_etag.as_str())
        );
        assert_eq!(
            stale
                .as_ref()
                .unwrap()
                .version
                .as_ref()
                .unwrap()
                .e_tag
                .as_deref(),
            Some(initial_etag.as_str()),
        );
        let mut timing = AuditBatchTiming::default();
        commit_audit_batch(
            &store,
            table,
            &mut stale,
            vec![audit_rec(2)],
            &verdigris_core::clock::SimClock::new(0),
            &mut timing,
        )
        .await
        .unwrap();
        assert_eq!(timing.attempts, 2);
        let (durable, _) = load_audit(&store, table).await.unwrap();
        let ids: Vec<_> = durable
            .queries
            .iter()
            .map(|record| record.id.as_str())
            .collect();
        assert_eq!(ids, ["audit-0", "audit-1", "audit-2"]);
        assert!(!stale.unwrap().no_cas);
    }

    #[tokio::test]
    async fn same_clock_and_counter_replicas_keep_both_records() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let clock: Arc<dyn Clock> =
            Arc::new(verdigris_core::clock::SimClock::new(1_700_000_000_000));
        // Both replicas start with counter 0 and read the same clock. Only the
        // replica prefix can keep their record ids distinct.
        let (tx_a, _rx_a) = tokio::sync::mpsc::channel(1);
        let (tx_b, _rx_b) = tokio::sync::mpsc::channel(1);
        let mut a = audit_test_state(s.clone(), tx_a);
        let mut b = audit_test_state(s.clone(), tx_b);
        a.clock = clock.clone();
        b.clock = clock.clone();
        a.audit_replica = Arc::from("replica-a");
        b.audit_replica = Arc::from("replica-b");
        let rec_a = QueryRecord {
            id: next_audit_id(&a),
            ts_millis: clock.now_millis() as i64,
            ..audit_rec(1)
        };
        let rec_b = QueryRecord {
            id: next_audit_id(&b),
            ts_millis: clock.now_millis() as i64,
            ..audit_rec(2)
        };
        assert_eq!(rec_a.ts_millis, rec_b.ts_millis);
        assert!(rec_a.id.ends_with("-0") && rec_b.id.ends_with("-0"));
        assert_ne!(rec_a.id, rec_b.id);
        let (mut ca, mut cb) = (None, None);
        let mut timing_a = AuditBatchTiming::default();
        let mut timing_b = AuditBatchTiming::default();
        let (ra, rb) = tokio::join!(
            commit_audit_batch(
                &s,
                "t",
                &mut ca,
                vec![rec_a.clone()],
                clock.as_ref(),
                &mut timing_a
            ),
            commit_audit_batch(
                &s,
                "t",
                &mut cb,
                vec![rec_b.clone()],
                clock.as_ref(),
                &mut timing_b
            ),
        );
        ra.unwrap();
        rb.unwrap();
        let (doc, _) = load_audit(&s, "t").await.unwrap();
        let mut ids: Vec<&str> = doc.queries.iter().map(|r| r.id.as_str()).collect();
        ids.sort();
        let mut want = vec![rec_a.id.as_str(), rec_b.id.as_str()];
        want.sort();
        assert_eq!(ids, want);
    }

    #[tokio::test]
    async fn audit_saturation_falls_back_and_increments_metric() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        // Capacity one, receiver kept alive but no worker: the second record
        // must fall back to a direct append rather than being dropped.
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let st = audit_test_state(s.clone(), tx.clone());
        let (ack, _) = tokio::sync::oneshot::channel();
        tx.try_send(AuditJob {
            rec: audit_rec(99),
            ack,
            audit_started_us: st.clock.monotonic_micros(),
        })
        .unwrap();
        persist_audit_with(&st, audit_rec(1), Duration::from_millis(20)).await;
        let (doc, _) = load_audit(&s, "t").await.unwrap();
        assert!(doc.queries.iter().any(|r| r.id == "audit-1"));
        assert_eq!(st.audit.saturated.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn audit_persistence_failure_increments_metric_and_remains_fail_open() {
        let inner: Store = Arc::new(object_store::memory::InMemory::new());
        let store: Store = Arc::new(FlakyStore {
            inner,
            failures: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx); // worker gone: force the direct fallback
        let st = audit_test_state(store, tx);
        // Must return normally (fail-open) despite the store failure.
        persist_audit_with(&st, audit_rec(1), Duration::from_millis(20)).await;
        assert_eq!(st.audit.failed.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn admission_sheds_heavy_but_reserves_cheap_lane() {
        let clock: Arc<dyn Clock> = Arc::new(verdigris_core::clock::SimClock::new(0));
        let admission = Admission::new(4, 1, clock);
        let _a = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect("first heavy permit");
        let _b = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect("second heavy permit");
        let _c = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect("third heavy permit");
        let err = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect_err("fourth heavy must shed");
        assert_eq!(err, 3);
        // The reserved lane still admits a cheap query.
        let _cheap = admission
            .admit(true, Duration::from_millis(5))
            .await
            .expect("cheap lane must be reserved");
        assert_eq!(admission.metrics.shed.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn reserved_permits_share_one_node_cap() {
        let clock: Arc<dyn Clock> = Arc::new(verdigris_core::clock::SimClock::new(0));
        for (max, requested, heavy, cheap) in
            [(4, 1, 3, 1), (4, 2, 2, 2), (4, 9, 1, 3), (1, 2, 1, 0)]
        {
            let gate = Admission::new(max, requested, clock.clone());
            assert_eq!(gate.heavy.available_permits(), heavy);
            assert_eq!(gate.cheap.available_permits(), cheap);
            assert_eq!(heavy + cheap, max);
            assert_eq!(gate.cheap_lane, cheap > 0);
        }
    }

    #[tokio::test]
    async fn max_concurrent_one_has_exactly_one_permit() {
        let clock: Arc<dyn Clock> = Arc::new(verdigris_core::clock::SimClock::new(0));
        let admission = Admission::new(1, 1, clock);
        // The first (cheap or heavy) request gets the one permit.
        let _one = admission
            .admit(true, Duration::from_millis(5))
            .await
            .expect("single permit");
        // Nothing else can be admitted; the old code created a second permit.
        assert!(admission
            .admit(false, Duration::from_millis(5))
            .await
            .is_err());
        assert!(admission
            .admit(true, Duration::from_millis(5))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn cancelled_waiter_releases_queue_accounting() {
        let clock: Arc<dyn Clock> = Arc::new(verdigris_core::clock::SimClock::new(0));
        let admission = Arc::new(Admission::new(2, 1, clock));
        let _heavy = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect("heavy permit");
        let _cheap = admission
            .admit(true, Duration::from_millis(5))
            .await
            .expect("cheap permit");
        let waiting = admission.clone();
        let task = tokio::spawn(async move {
            waiting
                .admit(false, Duration::from_secs(30))
                .await
                .map(|_| ())
        });
        for _ in 0..100 {
            if admission.metrics.queued.load(Ordering::Relaxed) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(admission.metrics.queued.load(Ordering::Relaxed), 1);
        task.abort();
        let _ = task.await;
        assert_eq!(
            admission.metrics.queued.load(Ordering::Relaxed),
            0,
            "cancelled waiter must not leak queue depth"
        );
        drop(_heavy);
        let _again = admission
            .admit(false, Duration::from_millis(5))
            .await
            .expect("cancelled waiter must not consume a permit");
    }

    #[test]
    fn shed_response_carries_retry_after_and_depth() {
        let res = AppError::overloaded(3, 1).into_response();
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            res.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok()),
            Some("1")
        );
    }

    #[test]
    fn scan_budget_error_attaches_the_estimate() {
        let est = verdigris_core::estimate::QueryEstimate {
            scan_bytes: 10 * 1024 * 1024,
            scan_gib: 10.0 / 1024.0,
            cost_usd: 0.01,
            restore_ms: 0,
            scan_ms: 10,
            cold_restore: false,
            files_touched: 2,
            files_total: 4,
            per_tier: Vec::new(),
        };
        let err = AppError::scan_over_budget(&est, 0.001);
        let res = err.into_response();
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn stalled_direct_append_is_bounded_by_end_to_end_deadline() {
        let inner: Store = Arc::new(object_store::memory::InMemory::new());
        let store: Store = Arc::new(HangingPutStore { inner });
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx); // force the direct fallback
        let st = audit_test_state(store, tx);
        tokio::time::timeout(
            Duration::from_millis(250),
            persist_audit_with(&st, audit_rec(1), Duration::from_millis(30)),
        )
        .await
        .expect("audit fallback must honour its deadline");
        assert_eq!(st.audit.timed_out.load(Ordering::Relaxed), 1);
        assert_eq!(st.audit.queued.load(Ordering::Relaxed), 0);
    }
}
